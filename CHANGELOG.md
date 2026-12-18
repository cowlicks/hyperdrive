# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

- `Hyperdrive::immutable_copy`: a copy of a drive that no one can change, whose key follows from its
  contents alone. Both its cores have a manifest with only a prologue, and its header names its
  blobs core, so JS hyperdrive 13 reads it too.
- `Hyperdrive::open` opens a drive in a `Corestore` by its key, to read it with `entry`,
  `get` and `list`. Reads drives written by JS hyperdrive 13, both those whose key is a manifest's
  hash and compat ones, including files written with `dedup: true`.
- `Hyperdrive::entry_following_symlinks`. A relative target starts from the symlink itself, as in
  JS.
- `Hyperdrive::download` fetches a file or folder, to read it offline later.
- `Hyperdrive::watch` waits for something in a folder to change.
- `Hyperdrive::diff` streams what changed in a folder since an earlier version.
- `Hyperdrive::checkout` reads the drive as it was at an earlier `Hyperdrive::version`.
- `Hyperdrive::readdir` names what is directly in a folder.
- `Hyperdrive::batch` starts a `Batch` of changes that `Batch::commit` makes all at once.
- `Hyperdrive::open_writable` opens or creates the drive of a store's namespace, the same one JS
  does for the same primary key. Change it with `put`, `put_reader`, `symlink` and `del`, any
  number of them at once. JS hyperdrive 13 reads the result.

### Changed

### Removed

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/hyperdrive/compare/v0.1.0...HEAD
