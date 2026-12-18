/*!
A peer-to-peer file system built on [`hypercore`]: the Rust implementation of the
[JavaScript `hyperdrive`](https://github.com/holepunchto/hyperdrive), compatible with version 13.

A drive is two cores. Its key is the key of the first, a [`Hyperbee`] that maps each file's path to
an [`Entry`]. The second, a [`Hyperblobs`], holds the files' contents, and its key is derived from
the first core's manifest. Both live in a [`Corestore`], so replicating that replicates the drive.

Each store has a drive of its own to write to, or one in every [`Corestore::namespace`]:

```
use corestore::Corestore;
use hyperblobs::GetOptions;
use hyperdrive::{Hyperdrive, PutOptions};

# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let store = Corestore::new_mem().await;
let drive = Hyperdrive::open_writable(&store).await?;
drive.put("/hello.txt", b"hello world", &PutOptions::default()).await?;
let contents = drive.get("/hello.txt", &GetOptions::default()).await?;
assert_eq!(contents.as_deref(), Some(&b"hello world"[..]));
# Ok(())
# }
```

Anyone with a drive's key can read it:

```no_run
use corestore::Corestore;
use futures_lite::StreamExt;
use hyperblobs::GetOptions;
use hypercore::{hypercore_handshake::CipherTrait, replication::UpdateOptions};
use hyperdrive::Hyperdrive;

# async fn example(
#     drive_key: [u8; 32],
#     stream_to_a_peer: impl CipherTrait + 'static,
# ) -> Result<(), Box<dyn std::error::Error>> {
let store = Corestore::new_disk("./my-store").await?;
let drive = Hyperdrive::open(&store, &drive_key).await?;

// Something must poll the connection for anything to be downloaded.
let connection = store.replicate(stream_to_a_peer);
let read = async {
    drive.db().core().update(UpdateOptions::default()).await?;

    let mut entries = Box::pin(drive.list("/").await?);
    while let Some(entry) = entries.next().await {
        println!("{}", entry?.path);
    }
    let readme = drive.get("/README.md", &GetOptions::default()).await?;
    # let _ = readme;
    Ok(())
};
futures_lite::future::or(read, async {
    connection.await?;
    Err("the peer went away".into())
})
.await
# }
```
*/
#![warn(
    unreachable_pub,
    missing_debug_implementations,
    missing_docs,
    redundant_lifetimes,
    unsafe_code,
    non_local_definitions,
    clippy::needless_pass_by_value,
    clippy::needless_pass_by_ref_mut,
    clippy::enum_glob_use
)]

mod batch;
mod content_manifest;
mod entry;
mod error;
mod path;

use std::{
    ops::Range,
    sync::{Arc, OnceLock},
};

use corestore::Corestore;
use futures_lite::{AsyncRead, Stream, StreamExt};
use hyperbee::{
    Hyperbee, Metadata,
    prefixed::{Prefixed, PrefixedConfig},
    traverse::{LimitValue, TraverseConfig},
};
use hyperblobs::{GetOptions, Hyperblobs, HyperblobsBuilder};
use hypercore::{Hypercore, Manifest, Prologue};

use content_manifest::content_manifest;
use path::{normalize, normalize_file_path, resolve_symlink};

pub use batch::Batch;
use entry::EntryValue;
pub use entry::{Difference, Entry, PutOptions};
pub use error::Error;
pub use hyperbee::VersionChange;

type Result<T> = std::result::Result<T, Error>;

/// The [`Hyperbee`] sub-tree the entries are in. JS `new SubEncoder('files', 'utf-8')`.
const FILES_PREFIX: &[u8] = b"files";

/// The name in its store of the core of a writable drive, as in JS.
const DRIVE_CORE_NAME: &str = "db";

/// How many entries [`Hyperdrive::entry_following_symlinks`] looks at before giving up, as in JS.
const MAX_ENTRIES_FOLLOWED: usize = 16;

/// A file system in a [`Corestore`], see the [crate docs](crate).
///
/// Changes wait for each other, so any number can run at once. That holds within one `Hyperdrive`:
/// write to a drive through only one at a time, or a file's blocks could be mixed with another's.
#[derive(Debug)]
pub struct Hyperdrive {
    store: Corestore,
    db: Hyperbee,
    /// Set once the blobs core's key is known, which takes the drive's header and manifest. Shared
    /// with checkouts.
    blobs: Arc<OnceLock<Hyperblobs>>,
    /// Held while changing `db`, so that nothing else changes it while a batch is committed.
    db_write_lock: async_lock::Mutex<()>,
}

impl Hyperdrive {
    /// Open the drive with this key. Nothing is known of a drive that is new to `store` until it
    /// has replicated: wait for that with `drive.db().core().update(..)`, or the drive reads as
    /// empty. JS `new Hyperdrive(store, key)`.
    pub async fn open(store: &Corestore, key: &[u8; 32]) -> Result<Self> {
        Self::from_core(store, store.get_from_key(key).await?)
    }

    /// Open the drive that belongs to `store`'s namespace, creating it if it does not exist. The
    /// same store and namespace always give the same drive, the one JS gives for the same primary
    /// key. JS `new Hyperdrive(store)`.
    pub async fn open_writable(store: &Corestore) -> Result<Self> {
        Self::from_core(store, store.get_from_name(DRIVE_CORE_NAME).await?)
    }

    fn from_core(store: &Corestore, core: Hypercore) -> Result<Self> {
        Ok(Self {
            store: store.clone(),
            db: Hyperbee::from_hypercore(core)?,
            blobs: Arc::default(),
            db_write_lock: async_lock::Mutex::new(()),
        })
    }

    /// A copy of the drive in `store` that no one can change, not even this drive's writer. Its key
    /// follows from its contents alone, so the same contents give the same key on any computer.
    ///
    /// Each of its two cores has a manifest with a [`Prologue`], the hash of everything in it,
    /// and no signer. Its header names its blobs core, so JS hyperdrive 13 reads it too. The
    /// contents are this drive's entries as they are now, in a new tree, and all of this drive's
    /// blobs core, including blobs no entry uses any more.
    pub async fn immutable_copy(&self, store: &Corestore) -> Result<Hyperdrive> {
        let blobs_core = copy_into_core_without_a_signer(store, self.blobs().await?.core()).await?;
        // A tree written anywhere would do: only its blocks are copied.
        let scratch = Corestore::new_mem().await;
        let entries = Hyperbee::from_hypercore(scratch.get_from_name(DRIVE_CORE_NAME).await?)?;
        let metadata = Metadata {
            content_feed: Some(blobs_core.key().to_vec()),
            user_data: None,
        };
        entries.create_header(Some(metadata)).await?;
        let mut key_values = Box::pin(self.db.traverse(TraverseConfig::default()).await?);
        while let Some(key_value) = key_values.next().await {
            let key_value = key_value?;
            entries
                .put(&key_value.key, key_value.value.as_deref())
                .await?;
        }
        let db_core = copy_into_core_without_a_signer(store, entries.core()).await?;
        Self::from_core(store, db_core)
    }

    /// The drive's key, which is all another peer needs to read it. JS `drive.key`.
    pub fn key(&self) -> [u8; 32] {
        self.db.core().key()
    }

    /// Whether the drive can be changed: this store has its secret key, and this is not a
    /// [checkout](Hyperdrive::checkout). JS `drive.writable`.
    pub fn is_writable(&self) -> bool {
        self.db.is_writable()
    }

    /// The version the drive is at, which each change increases. JS `drive.version`.
    pub fn version(&self) -> u64 {
        self.db.version()
    }

    /// The drive as it was at `version`, what [`Hyperdrive::version`] returned then. It reads like
    /// any other and cannot be changed. JS `drive.checkout(version)`.
    ///
    /// Reading a version that has not been written yet, or not replicated, waits for it.
    ///
    /// A [`Batch`] makes one version, however much that increases the number. Reading a version in
    /// between, such as from the [`seq`](Entry::seq) of one of its entries, is an error or finds
    /// only some of the entries.
    pub fn checkout(&self, version: u64) -> Hyperdrive {
        Self {
            store: self.store.clone(),
            db: self.db.checkout(version),
            blobs: self.blobs.clone(),
            db_write_lock: async_lock::Mutex::new(()),
        }
    }

    /// The tree of the drive's entries. JS `drive.db`.
    pub fn db(&self) -> &Hyperbee {
        &self.db
    }

    /// The store of the files' contents. To read a file in chunks, give its [`Entry::blob`] to
    /// [`Hyperblobs::read_stream`].
    ///
    /// The first call waits for the drive's header if it is not stored locally, so for a drive that
    /// is not writable it waits until something is written to it. JS `drive.getBlobs()`.
    pub async fn blobs(&self) -> Result<&Hyperblobs> {
        if let Some(blobs) = self.blobs.get() {
            return Ok(blobs);
        }
        let blobs = HyperblobsBuilder::default()
            .core(self.open_blobs_core().await?)
            .build()
            .expect("the core is the only field without a default");
        Ok(self.blobs.get_or_init(|| blobs))
    }

    /// A compat drive, whose key is its signer's public key as was usual on hypercore 10, names its
    /// blobs core in its header. The blobs core of any other has a manifest derived from the
    /// drive's.
    async fn open_blobs_core(&self) -> Result<Hypercore> {
        let core = self.db.core();
        // A new drive gets its header with its first entry, which is written after its first blob.
        let info = core.info();
        let is_new = info.writeable && info.length == 0;
        if !is_new && let Some(blobs_key) = self.blobs_key_in_header().await? {
            return Ok(self.store.get_from_key(&blobs_key).await?);
        }
        // Stored before the header, which could not be verified without it.
        let manifest = core.manifest().ok_or(Error::NoBlobsKey)?;
        let blobs_manifest = content_manifest(&manifest, &self.key()).ok_or(Error::NoBlobsKey)?;
        // The drive's signer also signs the blobs.
        let key_pair = core.key_pair();
        Ok(self
            .store
            .get_from_manifest(blobs_manifest, key_pair)
            .await?)
    }

    async fn blobs_key_in_header(&self) -> Result<Option<[u8; 32]>> {
        let metadata = self.db.get_header().await?.metadata;
        let Some(content_feed) = metadata.and_then(|metadata| metadata.content_feed) else {
            return Ok(None);
        };
        let blobs_key = content_feed.first_chunk().ok_or(Error::NoBlobsKey)?;
        Ok(Some(*blobs_key))
    }

    fn files(&self) -> Prefixed {
        self.db.sub(FILES_PREFIX, PrefixedConfig::default())
    }

    /// The entry at `path`, or `None` if there is none. Symlinks are not followed. JS
    /// `drive.entry(path)`.
    #[tracing::instrument(skip(self))]
    pub async fn entry(&self, path: &str) -> Result<Option<Entry>> {
        let path = normalize_file_path(path)?;
        let Some((seq, value)) = self.files().get(path.as_bytes()).await? else {
            return Ok(None);
        };
        Entry::decode(seq, path, value.as_deref()).map(Some)
    }

    /// The entry at `path`, or if that is a symlink, the one it leads to, whose
    /// [`path`](Entry::path) can then be given to [`Hyperdrive::get`]. `None` if a symlink leads
    /// nowhere. JS `drive.entry(path, { follow: true })`.
    ///
    /// As in JS, and unlike in a file system, a relative target starts from the symlink itself
    /// rather than the folder it is in: `../b` at `/folder/a` leads to `/folder/b`. Only a symlink
    /// at the end of a path is followed, not one that stands for a folder in it.
    #[tracing::instrument(skip(self))]
    pub async fn entry_following_symlinks(&self, path: &str) -> Result<Option<Entry>> {
        let mut next_path = path.to_string();
        for _ in 0..MAX_ENTRIES_FOLLOWED {
            let Some(entry) = self.entry(&next_path).await? else {
                return Ok(None);
            };
            let Some(target) = &entry.linkname else {
                return Ok(Some(entry));
            };
            next_path = resolve_symlink(&entry.path, target)?;
        }
        Err(Error::TooManySymlinks(path.into()))
    }

    /// The contents of the file at `path`, or the byte range of them that `options` selects.
    /// `None` if there is no entry, or it has no contents, as a symlink has none. JS
    /// `drive.get(path)`.
    ///
    /// `options` applies to reading the contents. Finding the entry always waits for the blocks it
    /// needs.
    #[tracing::instrument(skip(self))]
    pub async fn get(&self, path: &str, options: &GetOptions) -> Result<Option<Vec<u8>>> {
        let Some(entry) = self.entry(path).await? else {
            return Ok(None);
        };
        let Some(blob) = entry.blob else {
            return Ok(None);
        };
        Ok(Some(self.blobs().await?.get(&blob, options).await?))
    }

    /// The entries in `folder` and every folder below it, ordered by path, as the drive is now:
    /// later changes do not affect the stream. `"/"` lists the whole drive. JS
    /// `drive.list(folder)`.
    #[tracing::instrument(skip(self))]
    pub async fn list(
        &self,
        folder: &str,
    ) -> Result<impl Stream<Item = Result<Entry>> + Send + use<>> {
        let folder = normalize(folder)?;
        let range = paths_in_folder_from(&folder, &format!("{folder}/"));
        let key_values = self.files().traverse(&range).await?;
        Ok(key_values.map(|key_value| Entry::from_key_value(key_value?)))
    }

    /// What changed in `folder` and every folder below it, from the drive as it was at
    /// `version_before` to as it is now, ordered by path. A file put again counts as changed, even
    /// with the same contents. JS `drive.diff(version, folder)`, where `left` is after and `right`
    /// before.
    ///
    /// This does not go through the whole drive, so it is fast when little changed. Later changes
    /// do not affect the stream. To compare with a version other than the latest, use its
    /// [checkout](Hyperdrive::checkout), which also says which versions there are.
    ///
    /// The contents of a file as it was are read from the checkout of `version_before`.
    pub fn diff(
        &self,
        version_before: u64,
        folder: &str,
    ) -> Result<impl Stream<Item = Result<Difference>> + Send + use<>> {
        let folder = normalize(folder)?;
        let differences = self.files().diff(version_before, whole_folder(&folder));
        Ok(differences.map(|difference| {
            let hyperbee::Difference { before, after } = difference?;
            Ok(Difference {
                before: before.map(Entry::from_key_value).transpose()?,
                after: after.map(Entry::from_key_value).transpose()?,
            })
        }))
    }

    /// The names of the files, symlinks and folders directly in `folder`, in order. Only what is
    /// needed for that is read, not everything in the folders below. Empty if there is no such
    /// folder. JS `drive.readdir(folder)`.
    ///
    /// Each name is found when the stream gets to it, so changes made meanwhile may show.
    ///
    /// A name that is both a file and a folder, which a drive can have, comes once, where JS can
    /// repeat it. JS also leaves out `name0` if there is a folder `name`.
    pub fn readdir(&self, folder: &str) -> Result<impl Stream<Item = Result<String>> + Send + '_> {
        let folder = normalize(folder)?;
        let first_path = format!("{folder}/");
        Ok(futures_lite::stream::try_unfold(
            first_path,
            move |next_path| {
                let folder = folder.clone();
                async move { self.next_name_in_folder(&folder, next_path).await }
            },
        ))
    }

    /// The first name in `folder` from `next_path` on, and the path to look for the next one from.
    async fn next_name_in_folder(
        &self,
        folder: &str,
        mut next_path: String,
    ) -> Result<Option<(String, String)>> {
        loop {
            let range = paths_in_folder_from(folder, &next_path);
            let mut key_values = Box::pin(self.files().traverse(&range).await?);
            let Some(key_value) = key_values.next().await else {
                return Ok(None);
            };
            let path = String::from_utf8(key_value?.key).map_err(Error::PathNotUtf8)?;
            let path_in_folder = &path[folder.len() + 1..];
            let Some((name, _)) = path_in_folder.split_once('/') else {
                // '\0' makes the very next path.
                return Ok(Some((path_in_folder.into(), format!("{path}\0"))));
            };
            // Past everything in the folder `name`, as '0' is the character after '/'.
            next_path = format!("{folder}/{name}0");
            let path_of_name = format!("{folder}/{name}");
            let is_also_a_file = self.files().get(path_of_name.as_bytes()).await?.is_some();
            if !is_also_a_file {
                return Ok(Some((name.into(), next_path)));
            }
        }
    }

    /// Wait for something in `folder` or the folders below it to change, from now on. Each time it
    /// has, the stream yields the versions before and after. JS `drive.watch(folder)`, which yields
    /// checkouts of the two.
    ///
    /// For what changed, use `drive.checkout(change.after).diff(change.before, folder)`.
    ///
    /// Changes made since the stream was last polled come as one, and not at all if they cancel
    /// out. A drive written elsewhere is seen to change when it is replicated, for which something
    /// must poll the connection. The stream ends after an error.
    ///
    /// Fails for a [checkout](Hyperdrive::checkout), which never changes.
    pub fn watch(
        &self,
        folder: &str,
    ) -> Result<impl Stream<Item = Result<VersionChange>> + Send + use<>> {
        let folder = normalize(folder)?;
        let changes = self.files().watch(whole_folder(&folder))?;
        Ok(changes.map(|change| Ok(change?)))
    }

    /// Wait until what is at `path` is stored locally, fetching what is not from peers, so that it
    /// can be read without a connection: the file there, and every file in the folder there and
    /// the folders below it. `"/"` downloads the whole drive. JS `drive.download(path)`.
    ///
    /// This is of the drive as it is now. Do it again for later changes, which fetches only those.
    /// What a symlink leads to is not downloaded, and finding nothing at `path` is not an error.
    ///
    /// Fetching lasts as long as the returned future, and what arrived before it is dropped is
    /// kept. It waits for a peer that has the files, and something must poll the connection.
    #[tracing::instrument(skip(self))]
    pub async fn download(&self, path: &str) -> Result<()> {
        let now = self.checkout(self.version());
        let mut entries = vec![];
        if !normalize(path)?.is_empty() {
            entries.extend(now.entry(path).await?);
        }
        let in_folder: Vec<Entry> = now.list(path).await?.try_collect().await?;
        for entry in &in_folder {
            // Finding an entry by its path can take blocks of the tree that listing it did not.
            now.entry(&entry.path).await?;
        }
        entries.extend(in_folder);
        let blobs: Vec<_> = entries
            .iter()
            .filter_map(|entry| entry.blob.as_ref())
            .collect();
        if blobs.is_empty() {
            return Ok(());
        }
        self.blobs().await?.download(blobs).await?;
        Ok(())
    }

    /// Store a file at `path`, replacing what is there. JS `drive.put(path, contents)`.
    #[tracing::instrument(skip(self, contents), fields(contents_len = contents.len()))]
    pub async fn put(&self, path: &str, contents: &[u8], options: &PutOptions) -> Result<()> {
        self.put_reader(path, contents, options).await
    }

    /// [`Hyperdrive::put`] of everything `contents` yields, holding only some of it in memory, so a
    /// file of any size can be stored. The file appears in the drive once it is complete. JS
    /// `drive.createWriteStream(path)`.
    ///
    /// # Errors
    /// If reading `contents` fails, the drive's files are unchanged, but what was read stays in the
    /// blobs core, belonging to no file.
    #[tracing::instrument(skip(self, contents))]
    pub async fn put_reader(
        &self,
        path: &str,
        contents: impl AsyncRead + Unpin,
        options: &PutOptions,
    ) -> Result<()> {
        self.check_writable()?;
        let path = normalize_file_path(path)?;
        let value = self.store_file(contents, options).await?;
        self.put_entry(&path, &value).await
    }

    /// Store a file's contents, returning the entry to put in the tree for it.
    async fn store_file(
        &self,
        contents: impl AsyncRead + Unpin,
        options: &PutOptions,
    ) -> Result<EntryValue> {
        let blob = self
            .blobs()
            .await?
            .put_reader(contents, &hyperblobs::PutOptions::default())
            .await?;
        Ok(EntryValue {
            executable: options.executable,
            linkname: None,
            blob: Some(blob),
            metadata: options.metadata.clone(),
        })
    }

    /// Make `path` a symlink to `target`, replacing what is there. `target` is stored as it is, and
    /// does not have to exist. JS `drive.symlink(path, target)`.
    #[tracing::instrument(skip(self))]
    pub async fn symlink(&self, path: &str, target: &str) -> Result<()> {
        self.check_writable()?;
        let path = normalize_file_path(path)?;
        self.put_entry(&path, &EntryValue::symlink(target)).await
    }

    /// Delete the entry at `path`, returning whether there was one. A file's contents stay in the
    /// blobs core. JS `drive.del(path)`.
    #[tracing::instrument(skip(self))]
    pub async fn del(&self, path: &str) -> Result<bool> {
        self.check_writable()?;
        let path = normalize_file_path(path)?;
        let _writing = self.db_write_lock.lock().await;
        Ok(self.files().del(path.as_bytes()).await?.is_some())
    }

    /// Start a [`Batch`] of changes to make all at once with [`Batch::commit`]. Fails if the drive
    /// is read-only. JS `drive.batch()`.
    pub fn batch(&self) -> Result<Batch<'_>> {
        self.check_writable()?;
        Ok(Batch::new(self))
    }

    async fn put_entry(&self, path: &str, value: &EntryValue) -> Result<()> {
        let _writing = self.db_write_lock.lock().await;
        self.files()
            .put(path.as_bytes(), Some(&value.encode()))
            .await?;
        Ok(())
    }

    /// Checked before a change does anything else, which could be to wait for a header.
    fn check_writable(&self) -> Result<()> {
        if !self.is_writable() {
            return Err(Error::ReadOnly);
        }
        Ok(())
    }
}

/// A core in `store` that holds `source`'s blocks as they are now, and that no one can change.
async fn copy_into_core_without_a_signer(
    store: &Corestore,
    source: &Hypercore,
) -> Result<Hypercore> {
    let manifest = Manifest {
        quorum: 0,
        signers: vec![],
        prologue: Some(Prologue {
            hash: source.tree_hash(),
            length: source.info().length,
        }),
        ..Manifest::default_signer([0; 32])
    };
    let core = store.get_from_manifest(manifest, None).await?;
    core.copy_prologue(source).await?;
    Ok(core)
}

/// Every path in `folder` and the folders below it, from `first_path` on.
fn paths_in_folder_from(folder: &str, first_path: &str) -> TraverseConfig {
    TraverseConfig {
        min_value: LimitValue::Finite(first_path.into()),
        min_inclusive: true,
        max_value: LimitValue::Finite(end_of_folder(folder)),
        max_inclusive: false,
        reversed: false,
    }
}

/// Everything in `folder` and the folders below it.
fn whole_folder(folder: &str) -> Range<Vec<u8>> {
    format!("{folder}/").into_bytes()..end_of_folder(folder)
}

/// The first path after everything in `folder`, all of which starts with `{folder}/`: '0' is the
/// character after '/'.
fn end_of_folder(folder: &str) -> Vec<u8> {
    format!("{folder}0").into_bytes()
}
