//! Reading drives that JS hyperdrive 13 (`tests/js`) writes, and JS reading ours, over TCP.
//!
//! Needs Node.js and npm; the first run installs `tests/js`'s packages if they are missing.
//!
//! Unix only: `rusty_nodejs_repl` starts Node.js through `sh` and stops it with `kill`.
#![cfg(unix)]

use std::{path::Path, process::Command, sync::Once, time::Duration};

use anyhow::{Context, Result};
use corestore::{Corestore, CorestoreConnection};
use data_encoding::HEXLOWER;
use futures_lite::StreamExt;
use hyperblobs::GetOptions;
use hypercore::{
    hypercore_handshake::{Cipher, state_machine::SecStream},
    replication::UpdateOptions,
};
use hyperdrive::{Difference, Entry, Error, Hyperdrive, PutOptions};
use rusty_nodejs_repl::{Config, Repl};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_util::compat::TokioAsyncReadCompatExt;
use uint24le_framing::Uint24LELengthPrefixedFraming;

/// How long any one wait for the other side may take before the test fails instead of hanging.
const PATIENCE: Duration = Duration::from_secs(10);

static INSTALL: Once = Once::new();

fn node_modules() -> String {
    let js_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/js");
    let node_modules = format!("{js_dir}/node_modules");
    INSTALL.call_once(|| {
        if Path::new(&node_modules).join("hyperdrive").exists() {
            return;
        }
        let status = Command::new("npm")
            .current_dir(js_dir)
            .arg("install")
            .status()
            .expect("could not run npm install");
        assert!(status.success(), "npm install failed");
    });
    node_modules
}

/// A JS hyperdrive in a Node.js REPL, as `drive`.
struct JsDrive {
    repl: Repl,
    key: [u8; 32],
    _storage: TempDir,
}

impl JsDrive {
    /// A new drive.
    async fn start() -> Result<Self> {
        Self::start_with("drive = new Hyperdrive(store);").await
    }

    /// `make_drive` is the JS that sets `drive`, given the corestore `store`.
    async fn start_with(make_drive: &str) -> Result<Self> {
        let storage = TempDir::new()?;
        let mut config = Config::build()?;
        config.imports.push(
            "Corestore = require('corestore'); Hyperdrive = require('hyperdrive'); net = require('net');"
                .into(),
        );
        config.after.push(
            "if (globalThis.peerSocket) peerSocket.destroy();
if (globalThis.drive) await drive.close();"
                .into(),
        );
        config.path_to_node_modules = Some(node_modules());
        let mut repl = config.start().await?;
        let key = repl
            .str_run(format!(
                "store = new Corestore({:?});
{make_drive}
await drive.ready();
output(drive.key.toString('hex'));",
                storage.path().display().to_string(),
            ))
            .await?;
        Ok(Self {
            repl,
            key: HEXLOWER
                .decode(key.as_bytes())?
                .try_into()
                .expect("a drive key is 32 bytes"),
            _storage: storage,
        })
    }

    /// Run `code` and return the JSON it passes to the REPL's `output`.
    async fn json(&mut self, code: &str) -> Result<serde_json::Value> {
        let output = tokio::time::timeout(PATIENCE, self.repl.str_run(code))
            .await
            .with_context(|| format!("JS did not finish in time: {code}"))??;
        serde_json::from_str(&output).with_context(|| format!("not JSON: {output}"))
    }

    async fn run(&mut self, code: &str) -> Result<()> {
        tokio::time::timeout(PATIENCE, self.repl.run(code))
            .await
            .with_context(|| format!("JS did not finish in time: {code}"))??;
        Ok(())
    }

    /// Replicate the drive with `store`. The connection does nothing unless polled.
    async fn connect(&mut self, store: &Corestore) -> Result<CorestoreConnection> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        self.run(&format!(
            "peerSocket = net.connect({port}, '127.0.0.1');
peerSocket.pipe(drive.replicate(false)).pipe(peerSocket);"
        ))
        .await?;
        let (socket, _) = tokio::time::timeout(PATIENCE, listener.accept()).await??;
        // Otherwise each small message waits about 40 ms for the one before to be acknowledged.
        socket.set_nodelay(true)?;
        let framed = Uint24LELengthPrefixedFraming::new(socket.compat());
        let cipher = Cipher::new(
            Some(Box::new(framed)),
            SecStream::new_initiator_xx(&[])?.into(),
        );
        Ok(store.replicate(cipher))
    }
}

/// Run `test` while `connection` replicates, failing if either takes too long or the connection
/// ends first.
async fn while_connected(
    connection: CorestoreConnection,
    test: impl Future<Output = Result<()>>,
) -> Result<()> {
    tokio::select! {
        result = tokio::time::timeout(PATIENCE, test) => result.context("the test timed out")?,
        ended = connection => anyhow::bail!("the connection ended: {ended:?}"),
    }
}

async fn update(drive: &Hyperdrive) -> Result<bool> {
    Ok(drive.db().core().update(UpdateOptions::default()).await?)
}

async fn contents(drive: &Hyperdrive, path: &str) -> Result<Option<Vec<u8>>, Error> {
    drive.get(path, &GetOptions::default()).await
}

async fn paths(drive: &Hyperdrive, folder: &str) -> Result<Vec<String>> {
    Ok(drive
        .list(folder)
        .await?
        .map(|entry| entry.map(|entry| entry.path))
        .try_collect()
        .await?)
}

/// Several blocks of contents, the same as JS's `Buffer.alloc(200000, 'hyperdrive')`.
fn large_file() -> Vec<u8> {
    b"hyperdrive"
        .iter()
        .copied()
        .cycle()
        .take(200_000)
        .collect()
}

const WRITE_FILES: &str = "
await drive.put('/readme.md', 'hello from js');
await drive.put('/bin/run.sh', '#!/bin/sh', { executable: true, metadata: { tags: ['a', 1] } });
await drive.put('/bin/nested/deep.txt', 'deep');
await drive.put('/binary', 'a sibling whose name starts with bin');
await drive.put('/large', Buffer.alloc(200000, 'hyperdrive'));
await drive.put('/empty', Buffer.alloc(0));
await drive.put('/ünïcode/文件', 'non-ascii');
await drive.symlink('/link', '/readme.md');
await drive.put('/replaced', 'old');
await drive.put('/replaced', 'new');
await drive.put('/deleted', 'gone');
await drive.del('/deleted');";

async fn check_files(drive: &Hyperdrive) -> Result<()> {
    assert_eq!(
        paths(drive, "/").await?,
        [
            "/bin/nested/deep.txt",
            "/bin/run.sh",
            "/binary",
            "/empty",
            "/large",
            "/link",
            "/readme.md",
            "/replaced",
            "/ünïcode/文件",
        ]
    );
    assert_eq!(
        paths(drive, "bin/").await?,
        ["/bin/nested/deep.txt", "/bin/run.sh"]
    );
    assert!(paths(drive, "/missing").await?.is_empty());

    for (path, expected) in [
        ("readme.md", &b"hello from js"[..]),
        ("/bin/nested/deep.txt", b"deep"),
        ("/large", &large_file()),
        ("/empty", b""),
        ("/ünïcode/文件", b"non-ascii"),
        ("/replaced", b"new"),
    ] {
        let read = contents(drive, path).await?;
        assert!(read.as_deref() == Some(expected), "{path} differs");
    }
    let range = GetOptions {
        start: Some(65_530),
        length: Some(20),
        ..Default::default()
    };
    assert_eq!(
        drive.get("/large", &range).await?.as_deref(),
        Some(&large_file()[65_530..65_550])
    );

    let script = drive.entry("/bin/run.sh").await?.context("no script")?;
    assert!(script.executable);
    assert_eq!(
        script.metadata,
        Some(serde_json::json!({ "tags": ["a", 1] }))
    );
    let link = drive.entry("/link").await?.context("no link")?;
    assert_eq!(link.linkname.as_deref(), Some("/readme.md"));
    assert_eq!(contents(drive, "/link").await?, None);

    for path in ["/deleted", "/missing", "/bin"] {
        assert!(drive.entry(path).await?.is_none(), "{path} exists");
        assert_eq!(contents(drive, path).await?, None, "{path}");
    }
    Ok(())
}

/// The drive's key is all the reader starts with: the blobs core's comes from the manifest that
/// JS sends. What was read can still be read without a connection, after reopening the store.
#[tokio::test]
async fn reads_a_js_drive_then_again_offline() -> Result<()> {
    let mut js = JsDrive::start().await?;
    js.run(WRITE_FILES).await?;
    let dir = TempDir::new()?;
    {
        let store = Corestore::new_disk(dir.path()).await?;
        let connection = js.connect(&store).await?;
        let drive = Hyperdrive::open(&store, &js.key).await?;
        while_connected(connection, async {
            assert!(update(&drive).await?);
            check_files(&drive).await
        })
        .await?;
    }
    js.repl.stop().await?;

    let store = Corestore::new_disk(dir.path()).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    tokio::time::timeout(PATIENCE, check_files(&drive)).await??;
    Ok(())
}

/// A compat drive, whose key is its signer's public key as with every drive made on hypercore 10,
/// names its blobs core in its header.
#[tokio::test]
async fn reads_a_compat_js_drive() -> Result<()> {
    let mut js = JsDrive::start_with(
        "keyPair = await store.createKeyPair('compat');
await store.get({ key: keyPair.publicKey, keyPair }).ready();
drive = new Hyperdrive(store, keyPair.publicKey);",
    )
    .await?;
    js.run(WRITE_FILES).await?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    while_connected(connection, async {
        assert!(update(&drive).await?);
        let metadata = drive.db().get_header().await?.metadata;
        assert!(metadata.is_some_and(|metadata| metadata.content_feed.is_some()));
        check_files(&drive).await
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}

/// Files written once both sides are connected, the first of them to an empty drive.
#[tokio::test]
async fn sees_files_js_writes_while_connected() -> Result<()> {
    let mut js = JsDrive::start().await?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    while_connected(connection, async {
        assert!(paths(&drive, "/").await?.is_empty());
        for path in ["/first", "/second"] {
            js.run(&format!("await drive.put('{path}', 'contents of {path}');"))
                .await?;
            while drive.entry(path).await?.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                contents(&drive, path).await?,
                Some(format!("contents of {path}").into_bytes())
            );
        }
        Ok(())
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}

/// Two versions of a file that share blocks with each other, and repeat their own.
#[tokio::test]
async fn reads_deduplicated_files() -> Result<()> {
    let mut js = JsDrive::start().await?;
    js.run(
        "const writeVersion = (letters) => new Promise((resolve, reject) => {
  const stream = drive.createWriteStream('/dedup', { dedup: true });
  stream.on('close', resolve).on('error', reject);
  for (const letter of letters) stream.write(Buffer.alloc(1000, letter));
  stream.end();
});
await writeVersion('abac');
await writeVersion('dacca');
await drive.put('/plain', 'plain');",
    )
    .await?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    let expected: Vec<u8> = b"dacca".iter().flat_map(|&byte| [byte; 1000]).collect();
    while_connected(connection, async {
        update(&drive).await?;
        let blob = drive.entry("/dedup").await?.and_then(|entry| entry.blob);
        assert!(blob.is_some_and(|blob| blob.block_map));
        for (start, length) in [(0, 5000), (999, 2), (1500, 3000), (4999, 100)] {
            let range = GetOptions {
                start: Some(start),
                length: Some(length),
                ..Default::default()
            };
            let end = (start + length).min(5000) as usize;
            assert!(
                drive.get("/dedup", &range).await?.as_deref()
                    == Some(&expected[start as usize..end]),
                "{start}, {length}"
            );
        }
        assert_eq!(contents(&drive, "/plain").await?, Some(b"plain".to_vec()));
        Ok(())
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}

/// Every version of a JS drive, opened from its key alone, has the files and contents it has in JS.
#[tokio::test]
async fn checks_out_the_versions_js_does() -> Result<()> {
    let mut js = JsDrive::start().await?;
    js.run(WRITE_FILES).await?;
    js.run(
        "const batch = drive.batch();
for (let i = 0; i < 20; i++) await batch.put('/batch/' + i, 'in a batch');
await batch.flush();
await drive.del('/batch/7');",
    )
    .await?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    while_connected(connection, async {
        update(&drive).await?;
        // Every one but those inside the batch.
        let after_the_batch = drive.version() - 1;
        let before_the_batch = after_the_batch - 20;
        for version in (0..=before_the_batch).chain([after_the_batch, drive.version()]) {
            let in_js = js
                .json(&format!(
                    "const files = {{}};
const checkout = drive.checkout({version});
for await (const {{ key }} of checkout.list('/')) {{
  files[key] = (await checkout.get(key))?.toString() ?? null;
}}
await checkout.close();
output(JSON.stringify(files));"
                ))
                .await?;
            let checkout = drive.checkout(version);
            let mut files = serde_json::Map::new();
            for path in paths(&checkout, "/").await? {
                let contents = contents(&checkout, &path).await?;
                files.insert(path, contents.map(String::from_utf8).transpose()?.into());
            }
            assert!(in_js == serde_json::Value::Object(files), "{version}");
        }
        Ok(())
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}

/// A reader is told of what JS writes without asking for updates.
#[tokio::test]
async fn watches_a_folder_js_changes() -> Result<()> {
    let mut js = JsDrive::start().await?;
    js.run("await drive.put('/folder/old', 'old');").await?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    while_connected(connection, async {
        update(&drive).await?;
        let mut changes = Box::pin(drive.watch("/folder")?);
        for path in ["/folder/first", "/folder/second"] {
            let write = format!(
                "await drive.put('/elsewhere', 'not watched');
await drive.put('{path}', 'contents of {path}');"
            );
            let (change, written) = tokio::join!(changes.next(), js.run(&write));
            written?;
            let change = change.context("the stream ended")??;
            let differences: Vec<Difference> = drive
                .checkout(change.after)
                .diff(change.before, "/folder")?
                .try_collect()
                .await?;
            let added: Vec<String> = differences
                .into_iter()
                .filter_map(|difference| difference.after)
                .map(|entry| entry.path)
                .collect();
            assert_eq!(added, [path]);
            assert_eq!(
                contents(&drive, path).await?,
                Some(format!("contents of {path}").into_bytes())
            );
        }
        Ok(())
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}

/// Everything in the folder can be read without the connection, and nothing else was fetched.
#[tokio::test]
async fn downloads_a_folder_to_read_offline() -> Result<()> {
    const FILES: usize = 60;
    let mut js = JsDrive::start().await?;
    js.run(&format!(
        "const writeDeduplicated = (path, letters) => new Promise((resolve, reject) => {{
  const stream = drive.createWriteStream(path, {{ dedup: true }});
  stream.on('close', resolve).on('error', reject);
  for (const letter of letters) stream.write(Buffer.alloc(1000, letter));
  stream.end();
}});
await writeDeduplicated('/elsewhere/dedup', 'abac');
// Spread over the tree, with files elsewhere in between.
for (let i = 0; i < {FILES}; i++) {{
  const n = (i * 37) % {FILES};
  await drive.put('/folder/' + n, 'contents of ' + n);
  for (const folder of ['a', 'elsewhere', 'z']) await drive.put('/' + folder + '/' + n, folder);
}}
await writeDeduplicated('/folder/nested/dedup', 'dacca');
await drive.put('/folder/large', Buffer.alloc(200000, 'hyperdrive'));
await drive.put('/folder/empty', Buffer.alloc(0));
await drive.symlink('/folder/link', '/elsewhere/0');"
    ))
    .await?;
    // From JS, as looking them up here would fetch more of the drive than the download did.
    let blocks_elsewhere: Vec<u64> = serde_json::from_value(
        js.json(
            "const blocks = [];
for (const path of ['/elsewhere/0', '/elsewhere/59', '/a/7', '/z/7']) {
  blocks.push((await drive.entry(path)).value.blob.blockOffset);
}
output(JSON.stringify(blocks));",
        )
        .await?,
    )?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    while_connected(connection, async {
        update(&drive).await?;
        drive.download("/folder").await?;
        let blobs = drive.blobs().await?.core();
        assert!(!blocks_elsewhere.iter().any(|block| blobs.has(*block)));
        Ok(())
    })
    .await?;
    js.repl.stop().await?;

    let offline = async {
        for n in 0..FILES {
            let expected = format!("contents of {n}").into_bytes();
            let path = format!("/folder/{n}");
            let found = tokio::time::timeout(Duration::from_secs(1), contents(&drive, &path));
            assert_eq!(found.await.context(path)??, Some(expected));
        }
        let deduplicated: Vec<u8> = b"dacca".iter().flat_map(|&byte| [byte; 1000]).collect();
        assert!(contents(&drive, "/folder/nested/dedup").await? == Some(deduplicated));
        assert!(contents(&drive, "/folder/large").await? == Some(large_file()));
        assert_eq!(contents(&drive, "/folder/empty").await?, Some(vec![]));
        assert_eq!(paths(&drive, "/folder").await?.len(), FILES + 4);
        // All there already, so this does not need a peer.
        drive.download("/folder").await?;
        drive.download("/folder/large").await?;
        anyhow::Ok(())
    };
    tokio::time::timeout(PATIENCE, offline).await?
}

/// Finding a file compares its path with others, which can be outside the folder downloaded.
#[tokio::test]
async fn finds_every_file_of_a_downloaded_folder_offline() -> Result<()> {
    const FOLDERS: usize = 20;
    const FILES: usize = 40;
    let mut js = JsDrive::start().await?;
    js.run(&format!(
        "const batch = drive.batch();
for (let i = 0; i < {FOLDERS} * {FILES}; i++) {{
  const n = (i * 337) % ({FOLDERS} * {FILES});
  await batch.put('/' + (n % {FOLDERS}) + '/' + n, '');
}}
await batch.flush();"
    ))
    .await?;
    let mut offline_drives = vec![];
    for folder in 0..FOLDERS {
        let store = Corestore::new_mem().await;
        let connection = js.connect(&store).await?;
        let drive = Hyperdrive::open(&store, &js.key).await?;
        while_connected(connection, async {
            update(&drive).await?;
            Ok(drive.download(&format!("/{folder}")).await?)
        })
        .await?;
        offline_drives.push(drive);
    }
    js.repl.stop().await?;

    for (folder, drive) in offline_drives.iter().enumerate() {
        for n in (folder..FOLDERS * FILES).step_by(FOLDERS) {
            let path = format!("/{folder}/{n}");
            let entry = tokio::time::timeout(Duration::from_secs(1), drive.entry(&path));
            assert!(entry.await.context(path)??.is_some());
        }
    }
    Ok(())
}

/// Between any two versions of a JS drive, in either direction, the same entries differ as in JS.
#[tokio::test]
async fn finds_the_differences_js_does() -> Result<()> {
    let mut js = JsDrive::start().await?;
    js.run(WRITE_FILES).await?;
    js.run(
        "globalThis.versions = [0];
for (let version = 1; version <= drive.version; version++) versions.push(version);
for (let round = 0; round < 3; round++) {
  const batch = drive.batch();
  for (let i = round; i < 40; i += round + 1) await batch.put('/batch/' + i, 'round ' + round);
  await batch.flush();
  versions.push(drive.version);
  for (let i = round; i < 40; i += 4) {
    await drive.del('/batch/' + i);
    versions.push(drive.version);
  }
}",
    )
    .await?;
    let versions: Vec<u64> =
        serde_json::from_value(js.json("output(JSON.stringify(versions));").await?)?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    while_connected(connection, async {
        update(&drive).await?;
        for folder in ["/", "/bin", "/batch", "/missing"] {
            let in_js = js
                .json(&format!(
                    "const all = [];
const seq = (entry) => entry && [entry.key, entry.seq];
for (const after of versions) {{
  const checkout = drive.checkout(after);
  for (const before of versions) {{
    const differences = [];
    for await (const {{ left, right }} of checkout.diff(before, '{folder}')) {{
      differences.push([seq(right), seq(left)]);
    }}
    all.push(differences);
  }}
  await checkout.close();
}}
output(JSON.stringify(all));"
                ))
                .await?;
            let mut in_js = in_js.as_array().context("not an array")?.iter();
            for &after in &versions {
                let checkout = drive.checkout(after);
                for &before in &versions {
                    let differences: Vec<Difference> =
                        checkout.diff(before, folder)?.try_collect().await?;
                    let seq = |entry: Option<Entry>| entry.map(|entry| (entry.path, entry.seq));
                    let differences: Vec<_> = differences
                        .into_iter()
                        .map(|difference| (seq(difference.before), seq(difference.after)))
                        .collect();
                    assert_eq!(
                        Some(&serde_json::to_value(differences)?),
                        in_js.next(),
                        "{before} to {after} in {folder}"
                    );
                }
            }
        }
        Ok(())
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}

/// Every symlink leads to the same entry, or the same failure, as in JS.
#[tokio::test]
async fn follows_symlinks_as_js_does() -> Result<()> {
    let mut js = JsDrive::start().await?;
    js.run(
        "await drive.put('/folder/file', 'contents');
await drive.symlink('/absolute', '/folder/file');
await drive.symlink('/folder/relative', '../file');
await drive.symlink('/folder/from-its-folder', 'file');
await drive.symlink('/to-a-link', 'x/../../folder/relative');
await drive.symlink('/nowhere', '/missing');
await drive.symlink('/loop', '/loop');
await drive.symlink('/outside', '../../x');
await drive.symlink('/chain/0', '/folder/file');
for (let i = 1; i < 17; i++) await drive.symlink('/chain/' + i, '/chain/' + (i - 1));",
    )
    .await?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    while_connected(connection, async {
        update(&drive).await?;
        for (path, expected) in [
            ("/folder/file", Some("/folder/file")),
            ("/absolute", Some("/folder/file")),
            ("/folder/relative", Some("/folder/file")),
            ("/folder/from-its-folder", None),
            ("/to-a-link", Some("/folder/file")),
            ("/nowhere", None),
            ("/missing", None),
            ("/loop", Some("failed")),
            ("/outside", Some("failed")),
            // The file is the 16th entry looked at, and then the 17th.
            ("/chain/14", Some("/folder/file")),
            ("/chain/15", Some("failed")),
        ] {
            let in_js = js
                .json(&format!(
                    "const found = await drive.entry('{path}', {{ follow: true }})
  .then((entry) => entry && entry.key, () => 'failed');
output(JSON.stringify(found));"
                ))
                .await?;
            assert_eq!(in_js, serde_json::json!(expected), "{path} in JS");
            let followed = match drive.entry_following_symlinks(path).await {
                Ok(entry) => entry.map(|entry| entry.path),
                Err(Error::TooManySymlinks(_) | Error::PathOutsideDrive(_)) => {
                    Some("failed".into())
                }
                Err(error) => return Err(error.into()),
            };
            assert_eq!(followed.as_deref(), expected, "{path}");
        }
        Ok(())
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}

/// The same changes as [`WRITE_FILES`].
async fn write_files(drive: &Hyperdrive) -> Result<()> {
    let plain = PutOptions::default();
    let script = PutOptions {
        executable: true,
        metadata: Some(serde_json::json!({ "tags": ["a", 1] })),
    };
    drive.put("/readme.md", b"hello from js", &plain).await?;
    drive.put("/bin/run.sh", b"#!/bin/sh", &script).await?;
    drive.put("/bin/nested/deep.txt", b"deep", &plain).await?;
    drive
        .put("/binary", b"a sibling whose name starts with bin", &plain)
        .await?;
    drive.put("/large", &large_file(), &plain).await?;
    drive.put("/empty", b"", &plain).await?;
    drive.put("/ünïcode/文件", b"non-ascii", &plain).await?;
    drive.symlink("/link", "/readme.md").await?;
    drive.put("/replaced", b"old", &plain).await?;
    drive.put("/replaced", b"new", &plain).await?;
    drive.put("/deleted", b"gone", &plain).await?;
    assert!(drive.del("/deleted").await?);
    Ok(())
}

/// With the same primary key, the same changes make the same drive: its key, and every block of
/// both its cores after the header, but for the order of two fields in an entry's JSON.
#[tokio::test]
async fn writes_the_same_blocks_as_js() -> Result<()> {
    let primary_key = [42; 32];
    let mut js = JsDrive::start_with(&format!(
        "await store.close();
store = new Corestore(store.storage.path + '-keyed', {{ primaryKey: Buffer.from('{}', 'hex'), unsafe: true }});
drive = new Hyperdrive(store.namespace('a drive'));",
        HEXLOWER.encode(&primary_key)
    ))
    .await?;
    js.run(WRITE_FILES).await?;

    let dir = TempDir::new()?;
    std::fs::write(dir.path().join("primary-key"), primary_key)?;
    let store = Corestore::new_disk(dir.path())
        .await?
        .namespace("a drive")?;
    let drive = Hyperdrive::open_writable(&store).await?;
    write_files(&drive).await?;
    assert_eq!(drive.key(), js.key);

    for (name, core, first_block) in [
        ("drive.core", drive.db().core(), 1),
        ("drive.blobs.core", drive.blobs().await?.core(), 0),
    ] {
        let js_blocks = js
            .json(&format!(
                "const blocks = [];
for (let i = 0; i < {name}.length; i++) {{
  const block = (await {name}.get(i)).toString('latin1');
  const reordered = block.replace(/(\"blockOffset\":\\d+),(\"byteOffset\":\\d+)/, '$2,$1');
  blocks.push(Buffer.from(reordered, 'latin1').toString('hex'));
}}
output(JSON.stringify({{ key: {name}.key.toString('hex'), blocks }}));"
            ))
            .await?;
        assert_eq!(js_blocks["key"], HEXLOWER.encode(&core.key()), "{name}");
        let js_blocks = js_blocks["blocks"].as_array().context("no blocks")?;
        assert_eq!(js_blocks.len() as u64, core.info().length, "{name}");
        for index in first_block..core.info().length {
            let block = core.get(index).await?.context("no block")?;
            assert!(
                js_blocks[index as usize] == HEXLOWER.encode(&block),
                "{name} block {index} differs"
            );
        }
    }
    js.repl.stop().await?;
    Ok(())
}

/// JS reads every file of a drive that [`write_files`] wrote, and finds what it wrote.
async fn js_reads_what_write_files_writes(js: &mut JsDrive) -> Result<()> {
    let read = js
        .json(
            "while (!(await drive.entry('/replaced'))) await new Promise((r) => setTimeout(r, 10));
const files = {};
for await (const { key, value } of drive.list('/')) {
  const contents = await drive.get(key);
  files[key] = [contents && contents.toString(), value.executable, value.linkname, value.metadata];
}
output(JSON.stringify(files));",
        )
        .await?;
    let large = String::from_utf8(large_file())?;
    assert!(
        read == serde_json::json!({
            "/bin/nested/deep.txt": ["deep", false, null, null],
            "/bin/run.sh": ["#!/bin/sh", true, null, { "tags": ["a", 1] }],
            "/binary": ["a sibling whose name starts with bin", false, null, null],
            "/empty": ["", false, null, null],
            "/large": [large, false, null, null],
            "/link": [null, false, "/readme.md", null],
            "/readme.md": ["hello from js", false, null, null],
            "/replaced": ["new", false, null, null],
            "/ünïcode/文件": ["non-ascii", false, null, null],
        }),
        "JS read something else"
    );
    Ok(())
}

/// JS starts with nothing but the key of a drive in a Rust store, and sees later changes too.
#[tokio::test]
async fn js_reads_a_rust_drive() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    write_files(&drive).await?;

    let mut js = JsDrive::start_with(&format!(
        "drive = new Hyperdrive(store, Buffer.from('{}', 'hex'));",
        HEXLOWER.encode(&drive.key())
    ))
    .await?;
    let connection = js.connect(&store).await?;
    while_connected(connection, async {
        js_reads_what_write_files_writes(&mut js).await?;

        drive
            .put("/later", b"written while connected", &PutOptions::default())
            .await?;
        let mut batch = drive.batch()?;
        for path in ["/batch/a", "/batch/b", "/batch/folder/c"] {
            batch
                .put(path, path.as_bytes(), &PutOptions::default())
                .await?;
        }
        batch.del("/replaced")?;
        batch.commit().await?;
        let after_batch = js
            .json(
                "while (await drive.entry('/replaced')) await new Promise((r) => setTimeout(r, 10));
const names = [];
for await (const name of drive.readdir('/batch')) names.push(name);
output(JSON.stringify([names, (await drive.get('/batch/folder/c')).toString()]));",
            )
            .await?;
        assert_eq!(
            after_batch,
            serde_json::json!([["a", "b", "folder"], "/batch/folder/c"])
        );
        let names: Vec<String> = drive.readdir("/batch")?.try_collect().await?;
        assert_eq!(names, ["a", "b", "folder"]);

        let later = js
            .json(
                "while (!(await drive.entry('/later'))) await new Promise((r) => setTimeout(r, 10));
output(JSON.stringify((await drive.get('/later')).toString()));",
            )
            .await?;
        assert_eq!(later, "written while connected");
        Ok(())
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}

/// An immutable copy of a Rust drive, with a key no one can write to, reads in JS like any other.
#[tokio::test]
async fn js_reads_an_immutable_rust_drive() -> Result<()> {
    let store = Corestore::new_mem().await;
    let drive = Hyperdrive::open_writable(&store).await?;
    write_files(&drive).await?;
    let copy = drive.immutable_copy(&store).await?;

    let mut js = JsDrive::start_with(&format!(
        "drive = new Hyperdrive(store, Buffer.from('{}', 'hex'));",
        HEXLOWER.encode(&copy.key())
    ))
    .await?;
    let connection = js.connect(&store).await?;
    while_connected(connection, js_reads_what_write_files_writes(&mut js)).await?;
    js.repl.stop().await?;
    Ok(())
}
