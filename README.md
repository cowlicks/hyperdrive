# hyperdrive

A peer-to-peer file system built on [Hypercore](https://crates.io/crates/hypercore). The Rust
counterpart of JavaScript's [hyperdrive](https://github.com/holepunchto/hyperdrive), compatible
with version 13.

Each `Corestore` (or namespace of one) has a drive of its own to write to:

```rust,ignore
let drive = Hyperdrive::open_writable(&store).await?;
drive.put("/hello.txt", b"hello world", &PutOptions::default()).await?;
```

Anyone can read it given its key, `drive.key()`, and a connection to a peer that has it:

```rust,ignore
let store = Corestore::new_disk("./my-store").await?;
let drive = Hyperdrive::open(&store, &drive_key).await?;

// Poll this alongside the reads below: nothing is downloaded otherwise.
let connection = store.replicate(stream_to_a_peer);

drive.db().core().update(UpdateOptions::default()).await?;
let mut entries = Box::pin(drive.list("/").await?);
while let Some(entry) = entries.next().await {
    println!("{}", entry?.path);
}
let readme = drive.get("/README.md", &GetOptions::default()).await?;
```

`put_reader` stores a file too large for memory, `batch` changes several files at once,
`checkout` reads the drive as it was at an earlier version, `diff` finds what changed since,
`watch` waits for something to change, and `download` fetches a folder to read offline. The crate docs have complete examples.

Not supported yet: writing with `dedup: true` (reading such files works) and
encrypted drives.

# Development

Until the crates it depends on are released, this one is built against checkouts of them in the
directories next to it: `bee`, `blobs`, `core`, `protocol`, `schema` and `store`, each on its
`manifests` branch. CI needs the releases.

Building needs `protoc`, and the tests in `tests/js_hyperdrive.rs` need Node.js and npm.
