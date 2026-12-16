//! What a drive stores for each path.
use hyperblobs::PutBlob;
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// A file or symlink in a drive. JS's `{ seq, key, value }`, with `value`'s fields alongside.
#[derive(Debug, Clone)]
pub struct Entry {
    /// The index in the drive's core of the block that stores this entry.
    pub seq: u64,
    /// The absolute path, such as `/folder/file.txt`. JS `entry.key`.
    pub path: String,
    /// Whether the file is executable.
    pub executable: bool,
    /// What a symlink points to. `None` for a file.
    pub linkname: Option<String>,
    /// Where the file's contents are in the drive's [`Hyperblobs`](hyperblobs::Hyperblobs). `None`
    /// for a symlink. Its `byte_length` is the file's size, unless its
    /// [`block_map`](PutBlob::block_map) is set.
    pub blob: Option<PutBlob>,
    /// Whatever JSON the writer stored with the file.
    pub metadata: Option<serde_json::Value>,
}

/// Options for [`Hyperdrive::put`](crate::Hyperdrive::put).
#[derive(Debug, Clone, Default)]
pub struct PutOptions {
    /// Mark the file as executable.
    pub executable: bool,
    /// Any JSON to store with the file.
    pub metadata: Option<serde_json::Value>,
}

/// An entry's value in the tree, as JSON.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct EntryValue {
    pub(crate) executable: bool,
    pub(crate) linkname: Option<String>,
    pub(crate) blob: Option<PutBlob>,
    pub(crate) metadata: Option<serde_json::Value>,
}

impl EntryValue {
    pub(crate) fn symlink(target: &str) -> Self {
        Self {
            executable: false,
            linkname: Some(target.into()),
            blob: None,
            metadata: None,
        }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("an entry has only string keys, so it is valid JSON")
    }
}

impl Entry {
    pub(crate) fn decode(seq: u64, path: String, value: Option<&[u8]>) -> Result<Self> {
        match serde_json::from_slice(value.unwrap_or_default()) {
            Ok(EntryValue {
                executable,
                linkname,
                blob,
                metadata,
            }) => Ok(Self {
                seq,
                path,
                executable,
                linkname,
                blob,
                metadata,
            }),
            Err(source) => Err(Error::InvalidEntry { path, source }),
        }
    }
}
