/// Errors from a [`Hyperdrive`](crate::Hyperdrive).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Opening one of the drive's cores failed.
    #[error("error from corestore: {0}")]
    Corestore(#[from] corestore::Error),
    /// Reading the drive's entries failed.
    #[error("error from hyperbee: {0}")]
    Hyperbee(#[from] hyperbee::HyperbeeError),
    /// Reading a file's contents failed.
    #[error("error from hyperblobs: {0}")]
    Hyperblobs(#[from] hyperblobs::Error),
    /// Copying one of the drive's cores failed.
    #[error("error from hypercore: {0}")]
    Hypercore(#[from] hypercore::HypercoreError),
    /// Only whoever has the drive's secret key can change it, and nobody can change a
    /// [checkout](crate::Hyperdrive::checkout).
    #[error("the drive is read-only")]
    ReadOnly,
    /// A path has more `..`s than folders to leave.
    #[error("the path {0:?} is outside the drive")]
    PathOutsideDrive(String),
    /// A file's path is needed, and this one is the root.
    #[error("the root of the drive is not a file")]
    RootIsNotAFile,
    /// The drive has an entry whose path is not UTF-8, which no hyperdrive writes.
    #[error("an entry's path is not UTF-8: {0}")]
    PathNotUtf8(#[source] std::string::FromUtf8Error),
    /// The value stored for a path is not what a hyperdrive stores.
    #[error("the entry at {path:?} is invalid: {source}")]
    InvalidEntry {
        /// The entry's path.
        path: String,
        /// What is wrong with it.
        source: serde_json::Error,
    },
    /// Following a symlink led to another, and so on, more times than JS allows. They probably
    /// point to each other.
    #[error("too many symlinks to follow from {0:?}")]
    TooManySymlinks(String),
    /// Neither the drive's header nor its manifest says which core its files' contents are in, so
    /// it is probably not a drive.
    #[error("the drive does not say which core its files' contents are in")]
    NoBlobsKey,
}
