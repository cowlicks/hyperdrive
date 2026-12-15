/*!
A peer-to-peer file system built on [`hypercore`]: the Rust implementation of the
[JavaScript `hyperdrive`](https://github.com/holepunchto/hyperdrive), compatible with version 13.
Drives are read-only for now.

A drive is two cores. Its key is the key of the first, a [`Hyperbee`] that maps each file's path to
an [`Entry`]. The second, a [`Hyperblobs`], holds the files' contents, and its key is derived from
the first core's manifest. Both live in a [`Corestore`], so replicating that replicates the drive.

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

mod content_manifest;
mod entry;
mod error;
mod path;

use std::sync::OnceLock;

use corestore::Corestore;
use futures_lite::{Stream, StreamExt};
use hyperbee::{
    Hyperbee,
    prefixed::{Prefixed, PrefixedConfig},
    traverse::{LimitValue, TraverseConfig},
};
use hyperblobs::{GetOptions, Hyperblobs, HyperblobsBuilder};
use hypercore::Hypercore;

use content_manifest::content_manifest;
use path::{normalize, normalize_file_path};

pub use entry::{Blob, Entry};
pub use error::Error;

type Result<T> = std::result::Result<T, Error>;

/// The [`Hyperbee`] sub-tree the entries are in. JS `new SubEncoder('files', 'utf-8')`.
const FILES_PREFIX: &[u8] = b"files";

/// A file system in a [`Corestore`], see the [crate docs](crate).
#[derive(Debug)]
pub struct Hyperdrive {
    store: Corestore,
    db: Hyperbee,
    /// Set once the blobs core's key is known, which takes the drive's header and manifest.
    blobs: OnceLock<Hyperblobs>,
}

impl Hyperdrive {
    /// Open the drive with this key. Nothing is known of a drive that is new to `store` until it
    /// has replicated: wait for that with `drive.db().core().update(..)`, or the drive reads as
    /// empty. JS `new Hyperdrive(store, key)`.
    pub async fn open(store: &Corestore, key: &[u8; 32]) -> Result<Self> {
        let core = store.get_from_key(key).await?;
        Ok(Self {
            store: store.clone(),
            db: Hyperbee::from_hypercore(core)?,
            blobs: OnceLock::new(),
        })
    }

    /// The drive's key, which is all another peer needs to read it. JS `drive.key`.
    pub fn key(&self) -> [u8; 32] {
        self.db.core().key()
    }

    /// The tree of the drive's entries. JS `drive.db`.
    pub fn db(&self) -> &Hyperbee {
        &self.db
    }

    /// The store of the files' contents. To read a file in chunks, give its [`Blob::id`] to
    /// [`Hyperblobs::read_stream`].
    ///
    /// The first call waits for the drive's header if it is not stored locally. JS
    /// `drive.getBlobs()`.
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
        let metadata = self.db.get_header().await?.metadata;
        if let Some(content_feed) = metadata.and_then(|metadata| metadata.content_feed) {
            let blobs_key = content_feed.first_chunk().ok_or(Error::NoBlobsKey)?;
            return Ok(self.store.get_from_key(blobs_key).await?);
        }
        // Stored before the header, which could not be verified without it.
        let manifest = self.db.core().manifest().ok_or(Error::NoBlobsKey)?;
        let blobs_manifest = content_manifest(&manifest, &self.key()).ok_or(Error::NoBlobsKey)?;
        Ok(self.store.get_from_manifest(blobs_manifest, None).await?)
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
        if blob.block_map {
            return Err(Error::DeduplicatedBlob(entry.path));
        }
        Ok(Some(self.blobs().await?.get(&blob.id, options).await?))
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
        // Everything starting with `{folder}/`, as '0' is the character after '/'.
        let range = TraverseConfig {
            min_value: LimitValue::Finite(format!("{folder}/").into_bytes()),
            min_inclusive: false,
            max_value: LimitValue::Finite(format!("{folder}0").into_bytes()),
            max_inclusive: false,
            reversed: false,
        };
        let key_values = self.files().traverse(&range).await?;
        Ok(key_values.map(|key_value| {
            let key_value = key_value?;
            let path = String::from_utf8(key_value.key).map_err(Error::PathNotUtf8)?;
            Entry::decode(key_value.seq, path, key_value.value.as_deref())
        }))
    }
}
