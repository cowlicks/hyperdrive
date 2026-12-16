//! Writing drives, without JS.
use std::{io, pin::Pin, task::Poll, time::Duration};

use anyhow::Result;
use corestore::Corestore;
use futures::future::{try_join, try_join_all};
use futures_lite::{AsyncRead, AsyncReadExt, StreamExt};
use hyperblobs::GetOptions;
use hyperdrive::{Error, Hyperdrive, PutOptions};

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
