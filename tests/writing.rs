//! Writing drives, without JS.
use std::{io, pin::Pin, task::Poll, time::Duration};

use anyhow::Result;
use corestore::Corestore;
use futures::future::{try_join, try_join_all};
use futures_lite::{AsyncRead, AsyncReadExt, StreamExt, future::poll_once};
use hyperblobs::GetOptions;
use hyperdrive::{Difference, Entry, Error, Hyperdrive, PutOptions};

async fn contents(drive: &Hyperdrive, path: &str) -> Result<Option<Vec<u8>>, Error> {
    drive.get(path, &GetOptions::default()).await
}

#[tokio::test]
async fn a_drive_stays_writable_after_reopening_its_store() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let options = PutOptions::default();
    let key = {
        let store = Corestore::new_disk(dir.path()).await?;
        let drive = Hyperdrive::open_writable(&store).await?;
        drive.put("/first", b"1", &options).await?;
        drive.key()
    };
    // By name, then by key, which finds the stored key pair.
    for (open_by_key, path) in [(false, "/second"), (true, "/third")] {
        let store = Corestore::new_disk(dir.path()).await?;
        let drive = if open_by_key {
            Hyperdrive::open(&store, &key).await?
        } else {
            Hyperdrive::open_writable(&store).await?
        };
        assert_eq!(drive.key(), key);
        assert!(drive.is_writable());
        drive.put(path, path.as_bytes(), &options).await?;
        assert_eq!(contents(&drive, "/first").await?, Some(b"1".to_vec()));
        assert_eq!(contents(&drive, path).await?, Some(path.into()));
    }
    Ok(())
}

/// On disk, where a change to the tree pauses part way for the others to run.
#[tokio::test]
async fn changes_at_the_same_time_all_succeed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Corestore::new_disk(dir.path()).await?;
    let drive = &Hyperdrive::open_writable(&store).await?;
    let options = &PutOptions::default();
    let files: Vec<String> = (0..20).map(|i| format!("/file/{i:02}")).collect();
    let links: Vec<String> = (0..20).map(|i| format!("/link/{i:02}")).collect();
    try_join(
        try_join_all(
            files
                .iter()
                .map(|path| drive.put(path, path.as_bytes(), options)),
        ),
        try_join_all(links.iter().map(|path| drive.symlink(path, "/file/00"))),
    )
    .await?;

    let listed: Vec<String> = drive
        .list("/")
        .await?
        .map(|entry| entry.map(|entry| entry.path))
        .try_collect()
        .await?;
    assert_eq!(listed, [&files[..], &links].concat());
    for path in &files {
        assert_eq!(contents(drive, path).await?, Some(path.clone().into()));
    }
    Ok(())
}

/// Including an empty one, whose header never comes.
#[tokio::test]
async fn changing_a_read_only_drive_fails_without_waiting() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open(&store, &[7; 32]).await?;
    assert!(!drive.is_writable());
    tokio::time::timeout(Duration::from_secs(5), async {
        let put = drive.put("/a", b"a", &PutOptions::default()).await;
        assert!(matches!(put, Err(Error::ReadOnly)));
        assert!(matches!(
            drive.symlink("/a", "/b").await,
            Err(Error::ReadOnly)
        ));
        assert!(matches!(drive.del("/a").await, Err(Error::ReadOnly)));
        assert!(matches!(drive.batch(), Err(Error::ReadOnly)));
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn a_put_that_fails_part_way_leaves_the_old_file() -> Result<()> {
    struct Fails;
    impl AsyncRead for Fails {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::other("the disk is on fire")))
        }
    }

    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    let options = PutOptions::default();
    drive.put("/file", b"old", &options).await?;
    let new_contents = [1; 100].chain(Fails);
    let failed = drive.put_reader("/file", new_contents, &options).await;
    assert!(matches!(failed, Err(Error::Hyperblobs(_))));
    assert_eq!(contents(&drive, "/file").await?, Some(b"old".to_vec()));
    Ok(())
}

#[tokio::test]
async fn deleting_says_whether_there_was_an_entry() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    assert!(!drive.del("/file").await?);
    drive.put("/file", b"", &PutOptions::default()).await?;
    assert!(drive.del("/file").await?);
    assert!(!drive.del("/file").await?);
    assert!(drive.entry("/file").await?.is_none());
    Ok(())
}

/// The list is of the drive as it was when asked for, whatever changes while it is read.
#[tokio::test]
async fn changes_do_not_affect_a_list_already_started() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    let path = |i: u32| format!("/{i:03}");
    for i in (0..200).step_by(2) {
        drive.symlink(&path(i), "/old").await?;
    }
    let mut entries = Box::pin(drive.list("/").await?);
    let mut listed = vec![];
    for i in 0..100 {
        let entry = entries.next().await.expect("an entry is missing")?;
        assert_eq!(entry.linkname.as_deref(), Some("/old"), "{}", entry.path);
        listed.push(entry.path);
        drive.symlink(&path(199 - i), "/new").await?;
        drive.del(&path(i + 1)).await?;
    }
    assert!(entries.next().await.is_none());
    assert_eq!(listed, (0..200).step_by(2).map(path).collect::<Vec<_>>());
    Ok(())
}

async fn names(drive: &Hyperdrive, folder: &str) -> Result<Vec<String>> {
    Ok(drive.readdir(folder)?.try_collect().await?)
}

#[tokio::test]
async fn readdir_gives_each_name_in_a_folder_once() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    assert!(names(&drive, "/").await?.is_empty());
    for path in [
        "/a", "/b", "/b.txt", "/b/c", "/b/d", "/b/d/e", "/b/d/f", "/b0", "/b0/x", "/b1", "/z/y/x",
        "/é/ü",
    ] {
        drive.symlink(path, "/a").await?;
    }
    for (folder, expected) in [
        ("/", &["a", "b", "b.txt", "b0", "b1", "z", "é"][..]),
        ("b/", &["c", "d"]),
        ("/b/d", &["e", "f"]),
        ("/z", &["y"]),
        ("/é", &["ü"]),
        ("/a", &[]),
        ("/missing", &[]),
    ] {
        assert_eq!(names(&drive, folder).await?, expected, "{folder}");
    }
    Ok(())
}

#[tokio::test]
async fn a_batch_changes_nothing_until_it_is_committed() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    let options = PutOptions::default();
    for path in ["/replaced", "/deleted"] {
        drive.put(path, b"old", &options).await?;
    }
    let length = drive.db().core().info().length;

    for commit in [false, true] {
        let mut batch = drive.batch()?;
        batch.put("/added", b"new", &options).await?;
        batch.put("/replaced", b"newer", &options).await?;
        batch.put("/replaced", b"newest", &options).await?;
        batch.symlink("/link", "/added")?;
        batch.del("/deleted")?;
        batch.del("/missing")?;
        assert_eq!(drive.db().core().info().length, length);
        if commit {
            batch.commit().await?;
        }
    }
    assert_eq!(names(&drive, "/").await?, ["added", "link", "replaced"]);
    assert_eq!(contents(&drive, "/added").await?, Some(b"new".to_vec()));
    assert_eq!(
        contents(&drive, "/replaced").await?,
        Some(b"newest".to_vec())
    );
    Ok(())
}

/// Nothing lands in the middle of a batch, which would fail it, nor does an open one hold up others.
#[tokio::test]
async fn batches_and_other_changes_at_the_same_time_all_succeed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Corestore::new_disk(dir.path()).await?;
    let drive = &Hyperdrive::open_writable(&store).await?;
    let options = &PutOptions::default();
    let mut open_batch = drive.batch()?;
    open_batch.put("/open", b"", options).await?;
    let batches = (0..10).map(|i| async move {
        let mut batch = drive.batch()?;
        for j in 0..5 {
            batch.put(&format!("/{i}/{j}"), b"", options).await?;
        }
        batch.commit().await
    });
    let links = (0..20).map(|i| async move { drive.symlink(&format!("/link{i}"), "/0/0").await });
    try_join(try_join_all(batches), try_join_all(links)).await?;
    open_batch.commit().await?;
    assert_eq!(drive.list("/").await?.count().await, 10 * 5 + 20 + 1);
    Ok(())
}

#[tokio::test]
async fn a_checkout_is_the_drive_as_it_was_and_read_only() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    let options = PutOptions::default();
    let empty = drive.checkout(drive.version());
    drive.put("/file", b"old", &options).await?;
    let old = drive.checkout(drive.version());
    drive.put("/file", b"new", &options).await?;
    drive.put("/folder/added", b"", &options).await?;
    let before_deleting = drive.checkout(drive.version());
    drive.del("/file").await?;

    assert!(names(&empty, "/").await?.is_empty());
    assert_eq!(names(&old, "/").await?, ["file"]);
    assert_eq!(contents(&old, "/file").await?, Some(b"old".to_vec()));
    assert_eq!(names(&before_deleting, "/").await?, ["file", "folder"]);
    assert_eq!(
        contents(&before_deleting, "/file").await?,
        Some(b"new".to_vec())
    );
    assert_eq!(names(&drive, "/").await?, ["folder"]);

    let version = drive.version();
    assert!(!old.is_writable());
    assert!(matches!(
        old.put("/file", b"", &options).await,
        Err(Error::ReadOnly)
    ));
    assert!(matches!(old.del("/file").await, Err(Error::ReadOnly)));
    assert!(matches!(old.batch(), Err(Error::ReadOnly)));
    assert_eq!(drive.version(), version);
    Ok(())
}

#[tokio::test]
async fn diff_is_what_changed_in_a_folder_since_a_version() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    let options = PutOptions::default();
    for path in ["/folder/deleted", "/folder/replaced", "/folder/same"] {
        drive.put(path, b"old", &options).await?;
    }
    let version_before = drive.version();
    drive.put("/folder/replaced", b"new", &options).await?;
    drive.put("/folder/added", b"new", &options).await?;
    drive.put("/folder.txt", b"elsewhere", &options).await?;
    drive.del("/folder/deleted").await?;

    let differences = drive.diff(version_before, "/folder")?;
    // Not part of the differences, as these have started.
    drive.put("/folder/later", b"", &options).await?;
    let differences: Vec<Difference> = differences.try_collect().await?;
    let path = |entry: &Option<Entry>| entry.as_ref().map(|entry| entry.path.clone());
    let paths: Vec<_> = differences
        .iter()
        .map(|difference| (path(&difference.before), path(&difference.after)))
        .collect();
    let [added, deleted, replaced] =
        ["added", "deleted", "replaced"].map(|name| Some(format!("/folder/{name}")));
    assert_eq!(
        paths,
        [(None, added), (deleted, None), (replaced.clone(), replaced),]
    );
    Ok(())
}

#[tokio::test]
async fn watch_waits_for_a_change_in_the_folder() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    let options = PutOptions::default();
    let mut changes = Box::pin(drive.watch("/folder")?);
    drive.put("/folder.txt", b"elsewhere", &options).await?;
    assert!(poll_once(changes.next()).await.is_none());

    let mut batch = drive.batch()?;
    batch.put("/folder/a", b"", &options).await?;
    batch.put("/folder/nested/b", b"", &options).await?;
    assert!(poll_once(changes.next()).await.is_none());
    batch.commit().await?;
    let change = changes.next().await.unwrap()?;
    assert_eq!(change.after, drive.version());
    let differences: Vec<Difference> = drive
        .checkout(change.after)
        .diff(change.before, "/folder")?
        .try_collect()
        .await?;
    assert_eq!(differences.len(), 2);

    assert!(drive.checkout(change.after).watch("/folder").is_err());
    Ok(())
}

/// A drive in a store of its own, with a key of its own, with these files.
async fn drive_with(files: &[(&str, &[u8])]) -> Result<Hyperdrive> {
    let drive = Hyperdrive::open_writable(&Corestore::new_mem().await).await?;
    for (path, contents) in files {
        drive.put(path, contents, &PutOptions::default()).await?;
    }
    Ok(drive)
}

/// The same files give the same key wherever they are copied from, and no one can change them.
#[tokio::test]
async fn an_immutable_copy_has_a_key_that_follows_from_its_files() -> Result<()> {
    let files: [(&str, &[u8]); 2] = [("/a.txt", b"a"), ("/folder/b", &[7; 200_000])];
    let first = drive_with(&files).await?;
    let second = drive_with(&files).await?;
    assert_ne!(first.key(), second.key());

    let store = Corestore::new_mem().await;
    let copy = first.immutable_copy(&store).await?;
    assert_eq!(copy.key(), second.immutable_copy(&store).await?.key());
    assert!(!copy.is_writable());
    assert!(matches!(
        copy.put("/c", b"c", &PutOptions::default()).await,
        Err(Error::ReadOnly)
    ));
    for (path, expected) in files {
        assert_eq!(contents(&copy, path).await?.as_deref(), Some(expected));
    }

    let other = drive_with(&[("/a.txt", b"A"), ("/folder/b", &[7; 200_000])]).await?;
    assert_ne!(other.immutable_copy(&store).await?.key(), copy.key());
    Ok(())
}
