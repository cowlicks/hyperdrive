//! The API the page reads drives through, called without a window.

use std::{convert::Infallible, future::pending, net::SocketAddr, sync::Arc};

use anyhow::Result;
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use corestore::Corestore;
use futures::StreamExt;
use hyperdht::adht::Dht;
use hyperdrive::{Hyperdrive, PutOptions};
use hyperdrive_app::api::{self, AppState, NetworkState};
use hyperdrive_network::{DriveKey, Network, Role};
use hyperswarm::DhtConfig;
use serde_json::{Value, json};
use tokio::sync::watch;
use tower::ServiceExt;

/// `GET path` from the API, with its status and body as text.
async fn get(router: axum::Router, path: &str) -> Result<(StatusCode, String)> {
    let request = Request::get(path).body(Body::empty())?;
    let response = router.oneshot(request).await?;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
    Ok((status, String::from_utf8(body.to_vec())?))
}

/// A drive with a file at its root and one in a folder.
async fn drive_with_files(store: &Corestore) -> Result<Hyperdrive> {
    let drive = Hyperdrive::open_writable(store).await?;
    drive
        .put("/hello.txt", b"hello", &PutOptions::default())
        .await?;
    let notes = b"some notes";
    drive
        .put("/docs/notes.md", notes, &PutOptions::default())
        .await?;
    Ok(drive)
}

fn root_listing() -> Value {
    json!([
        { "name": "docs", "kind": "folder", "size": null },
        { "name": "hello.txt", "kind": "file", "size": 5 },
    ])
}

/// The API on `store`, with a network that could not be joined.
fn offline_api(store: Corestore) -> axum::Router {
    let unreachable = NetworkState::Unreachable("offline".to_string());
    api::router(AppState::new(store, watch::channel(unreachable).1))
}

#[tokio::test]
async fn a_stored_drive_is_listed_without_the_network() -> Result<()> {
    let store = Corestore::new_mem().await;
    let key = DriveKey(drive_with_files(&store).await?.key());
    let api = offline_api(store);

    let (status, body) = get(api.clone(), &format!("/drives/{key}/entries/")).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(serde_json::from_str::<Value>(&body)?, root_listing());

    let (status, body) = get(api, &format!("/drives/{key}/entries/docs")).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let docs = json!([{ "name": "notes.md", "kind": "file", "size": 10 }]);
    assert_eq!(serde_json::from_str::<Value>(&body)?, docs);
    Ok(())
}

#[tokio::test]
async fn what_is_not_a_key_is_a_bad_request() -> Result<()> {
    let api = offline_api(Corestore::new_mem().await);
    let (status, body) = get(api, "/drives/hello/entries/").await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("is not a key"), "{body}");
    Ok(())
}

#[tokio::test]
async fn the_page_is_served() -> Result<()> {
    let api = offline_api(Corestore::new_mem().await);
    for path in ["/", "/app.js", "/style.css"] {
        let (status, _) = get(api.clone(), path).await?;
        assert_eq!(status, StatusCode::OK, "{path}");
    }
    Ok(())
}

/// A DHT node on loopback for the test's peers to find each other through.
async fn local_dht() -> Result<SocketAddr> {
    let mut dht = Dht::with_config(
        DhtConfig::default()
            .empty_bootstrap_nodes()
            .set_address("127.0.0.1:0".parse()?)
            .bind("127.0.0.1:0")?,
    )
    .await?;
    let address = dht.local_addr()?;
    // Ends with the test's runtime.
    tokio::spawn(async move { while dht.next().await.is_some() {} });
    Ok(address)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drive_shared_by_a_peer_is_listed() -> Result<()> {
    let bootstrap = local_dht().await?;
    let sharer_store = Corestore::new_mem().await;
    let key = DriveKey(drive_with_files(&sharer_store).await?.key());
    let sharer_network = Network::connect(Some(bootstrap)).await?;
    sharer_network.join(&key, Role::Share);
    sharer_network.joined().await?;

    let app_store = Corestore::new_mem().await;
    let app_network = Arc::new(Network::connect(Some(bootstrap)).await?);
    let connected = NetworkState::Connected(app_network.clone());
    let api = api::router(AppState::new(
        app_store.clone(),
        watch::channel(connected).1,
    ));

    let forever = || pending::<Result<Infallible, hyperdrive_network::Error>>();
    let root = format!("/drives/{key}/entries/");
    let (status, body) = tokio::select! {
        response = get(api, &root) => response?,
        result = sharer_network.replicate_during(&sharer_store, forever()) => match result? {},
        result = app_network.replicate_during(&app_store, forever()) => match result? {},
    };
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(serde_json::from_str::<Value>(&body)?, root_listing());
    Ok(())
}
