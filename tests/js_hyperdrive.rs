//! Reading drives that JS hyperdrive 13 (`tests/js`) writes, replicated over TCP.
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
use hyperdrive::{Error, Hyperdrive};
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

/// The blocks a deduplicated file's entry points to are not its contents, so reading it fails
/// rather than returning them. It does not get in the way of the drive's other files.
#[tokio::test]
async fn a_deduplicated_file_is_an_error() -> Result<()> {
    let mut js = JsDrive::start().await?;
    js.run(
        "await new Promise((resolve, reject) => {
const stream = drive.createWriteStream('/dedup', { dedup: true });
stream.on('close', resolve).on('error', reject);
stream.end(Buffer.alloc(200000, 'hyperdrive'));
});
await drive.put('/plain', 'plain');",
    )
    .await?;
    let store = Corestore::new_mem().await;
    let connection = js.connect(&store).await?;
    let drive = Hyperdrive::open(&store, &js.key).await?;
    while_connected(connection, async {
        update(&drive).await?;
        assert_eq!(paths(&drive, "/").await?, ["/dedup", "/plain"]);
        assert!(matches!(
            contents(&drive, "/dedup").await,
            Err(Error::DeduplicatedBlob(path)) if path == "/dedup"
        ));
        assert_eq!(contents(&drive, "/plain").await?, Some(b"plain".to_vec()));
        Ok(())
    })
    .await?;
    js.repl.stop().await?;
    Ok(())
}
