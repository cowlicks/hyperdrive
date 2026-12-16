//! Changes to a drive made all at once.
use futures_lite::AsyncRead;
use hyperbee::prefixed::DEFAULT_PREFIXED_SEPERATOR;

use crate::{
    FILES_PREFIX, Hyperdrive, PutOptions, Result, entry::EntryValue, path::normalize_file_path,
};

/// Changes to a [`Hyperdrive`] that readers see all of or none of, once [`Batch::commit`] makes
/// them. Start one with [`Hyperdrive::batch`]. JS `drive.batch()`.
///
/// Until then only the batch knows of them, and dropping it discards them. The contents of files
/// are stored as they are put, so they do not have to fit in memory, and stay in the blobs core if
/// the batch is discarded.
///
/// Unlike in JS, a batch does not keep others from changing the drive while it is open. What it
/// changes is decided by the commit: it replaces and deletes whatever is there by then.
#[derive(Debug)]
pub struct Batch<'drive> {
    drive: &'drive Hyperdrive,
    /// In order. `None` deletes the path.
    changes: Vec<(String, Option<EntryValue>)>,
}

impl<'drive> Batch<'drive> {
    pub(crate) fn new(drive: &'drive Hyperdrive) -> Self {
        Self {
            drive,
            changes: vec![],
        }
    }

    /// Like [`Hyperdrive::put`].
    pub async fn put(&mut self, path: &str, contents: &[u8], options: &PutOptions) -> Result<()> {
        self.put_reader(path, contents, options).await
    }

    /// Like [`Hyperdrive::put_reader`].
    pub async fn put_reader(
        &mut self,
        path: &str,
        contents: impl AsyncRead + Unpin,
        options: &PutOptions,
    ) -> Result<()> {
        let path = normalize_file_path(path)?;
        let value = self.drive.store_file(contents, options).await?;
        self.changes.push((path, Some(value)));
        Ok(())
    }

    /// Like [`Hyperdrive::symlink`].
    pub fn symlink(&mut self, path: &str, target: &str) -> Result<()> {
        let path = normalize_file_path(path)?;
        self.changes.push((path, Some(EntryValue::symlink(target))));
        Ok(())
    }

    /// Like [`Hyperdrive::del`]. Deleting a path that has no entry does nothing.
    pub fn del(&mut self, path: &str) -> Result<()> {
        let path = normalize_file_path(path)?;
        self.changes.push((path, None));
        Ok(())
    }

    /// Make every change, in one atomic append to the drive's core. JS `batch.flush()`.
    ///
    /// Other changes through this [`Hyperdrive`] wait for it.
    ///
    /// # Errors
    /// If this fails, none of the changes were made.
    #[tracing::instrument(skip(self), fields(change_count = self.changes.len()))]
    pub async fn commit(self) -> Result<()> {
        // A change of the drive's own between these would fail the commit.
        let _writing = self.drive.db_write_lock.lock().await;
        let mut batch = self.drive.db.batch();
        for (path, value) in self.changes {
            let key = [FILES_PREFIX, DEFAULT_PREFIXED_SEPERATOR, path.as_bytes()].concat();
            match value {
                Some(value) => {
                    batch.put(&key, Some(&value.encode())).await?;
                }
                None => {
                    batch.del(&key).await?;
                }
            }
        }
        Ok(batch.commit().await?)
    }
}
