# hyperdrive

A peer-to-peer file system built on [Hypercore](https://crates.io/crates/hypercore). The Rust
counterpart of JavaScript's [hyperdrive](https://github.com/holepunchto/hyperdrive), compatible
with version 13.

Drives are read-only for now: open one by its key, replicate it, and read its files.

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

The crate docs have a complete example.

Not supported yet: writing, files that JS wrote with `dedup: true`, older versions of a drive
(`checkout`, `diff`), `watch`, and encrypted drives.

# Development

Until the crates it depends on are released, this one is built against checkouts of them in the
directories next to it: `bee`, `blobs`, `core`, `protocol`, `schema` and `store`, each on its
`manifests` branch. CI needs the releases.

Building needs `protoc`, and the tests in `tests/js_hyperdrive.rs` need Node.js and npm.
