//! The page, and the API it reads drives through.
//!
//! - `GET /` and the page's files.
//! - `GET /drives/{key}/entries/{folder}`: what is in a folder of the drive with that key, as JSON
//!   `[{"name", "kind", "size"}]`. The first request for a drive opens it and looks for its peers.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use corestore::Corestore;
use futures::TryStreamExt;
use hypercore::replication::UpdateOptions;
use hyperdrive::Hyperdrive;
use hyperdrive_network::{DriveKey, Network, Role};
use serde::Serialize;
use tokio::sync::watch;

/// How long to wait for a drive's peers to send what a listing needs, before saying none was found.
/// Not a limit on the drive: looking for peers goes on, and asking again may then work.
const WAIT_FOR_PEERS: Duration = Duration::from_secs(30);

/// Where joining the DHT is at.
#[derive(Clone)]
pub enum NetworkState {
    Connecting,
    Connected(Arc<Network>),
    /// Drives already stored can still be read.
    Unreachable(String),
}

/// What the API's handlers share.
#[derive(Clone)]
pub struct AppState {
    store: Corestore,
    network: watch::Receiver<NetworkState>,
    open_drives: Arc<Mutex<HashMap<DriveKey, Arc<Hyperdrive>>>>,
}

impl AppState {
    pub fn new(store: Corestore, network: watch::Receiver<NetworkState>) -> Self {
        Self {
            store,
            network,
            open_drives: Arc::default(),
        }
    }

    /// The drive with `key`, opened and looking for its peers the first time it is asked for.
    async fn drive(&self, key: DriveKey) -> Result<Arc<Hyperdrive>, ApiError> {
        if let Some(drive) = self.open_drives().get(&key) {
            return Ok(drive.clone());
        }
        let drive = Arc::new(Hyperdrive::open(&self.store, &key.0).await?);
        let mut network = self.network.clone();
        let network = network
            .wait_for(|state| !matches!(state, NetworkState::Connecting))
            .await
            .expect("the network's state is kept for as long as the app runs")
            .clone();
        match network {
            NetworkState::Connected(network) => network.join(&key, Role::Download),
            NetworkState::Unreachable(error) => {
                tracing::warn!(%key, %error, "opened a drive without the network")
            }
            NetworkState::Connecting => unreachable!("waited for it to change"),
        }
        // Another request may have opened it meanwhile. Either copy reads the same cores.
        Ok(self.open_drives().entry(key).or_insert(drive).clone())
    }

    fn open_drives(&self) -> std::sync::MutexGuard<'_, HashMap<DriveKey, Arc<Hyperdrive>>> {
        self.open_drives
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(page))
        .route("/app.js", get(script))
        .route("/style.css", get(style))
        .route("/drives/{key}/entries/", get(root_folder))
        .route("/drives/{key}/entries/{*folder}", get(folder))
        .with_state(state)
}

async fn page() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            // Names in a drive are anyone's, so the page runs only its own script.
            (header::CONTENT_SECURITY_POLICY, "default-src 'self'"),
        ],
        include_str!("../page/index.html"),
    )
        .into_response()
}

async fn script() -> Response {
    let content_type = "text/javascript; charset=utf-8";
    (
        [(header::CONTENT_TYPE, content_type)],
        include_str!("../page/app.js"),
    )
        .into_response()
}

async fn style() -> Response {
    let content_type = "text/css; charset=utf-8";
    (
        [(header::CONTENT_TYPE, content_type)],
        include_str!("../page/style.css"),
    )
        .into_response()
}

/// One name in a folder.
#[derive(Debug, Serialize)]
struct FolderItem {
    name: String,
    kind: ItemKind,
    /// In bytes, for a file. `None` for the rest, or a file whose size needs its block map read.
    size: Option<u64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
enum ItemKind {
    File,
    Folder,
    Symlink,
}

async fn root_folder(
    state: State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<Vec<FolderItem>>, ApiError> {
    list_folder(state, key, "/".to_string()).await
}

async fn folder(
    state: State<AppState>,
    Path((key, folder)): Path<(String, String)>,
) -> Result<Json<Vec<FolderItem>>, ApiError> {
    list_folder(state, key, format!("/{folder}")).await
}

async fn list_folder(
    State(state): State<AppState>,
    key: String,
    folder: String,
) -> Result<Json<Vec<FolderItem>>, ApiError> {
    let key: DriveKey = key
        .parse()
        .map_err(|error| ApiError(StatusCode::BAD_REQUEST, format!("{error}")))?;
    let drive = state.drive(key).await?;
    let listing = async {
        let core = drive.db().core();
        if core.info().length == 0 {
            core.update(UpdateOptions::default()).await?;
        }
        folder_items(&drive, &folder).await
    };
    match tokio::time::timeout(WAIT_FOR_PEERS, listing).await {
        Ok(items) => Ok(Json(items?)),
        Err(_elapsed) => Err(ApiError(
            StatusCode::GATEWAY_TIMEOUT,
            "No one who has this drive was found yet. They may be offline.".to_string(),
        )),
    }
}

/// What is in `folder`, in name order. A drive stores only files and symlinks, so a name with no
/// entry of its own is a folder.
async fn folder_items(drive: &Hyperdrive, folder: &str) -> Result<Vec<FolderItem>, ApiError> {
    let names: Vec<String> = drive.readdir(folder)?.try_collect().await?;
    let mut items = Vec::with_capacity(names.len());
    for name in names {
        let path = format!("{}/{name}", folder.trim_end_matches('/'));
        let (kind, size) = match drive.entry(&path).await? {
            None => (ItemKind::Folder, None),
            Some(entry) if entry.linkname.is_some() => (ItemKind::Symlink, None),
            Some(entry) => {
                let size = entry.blob.filter(|blob| !blob.block_map);
                (ItemKind::File, size.map(|blob| blob.byte_length))
            }
        };
        items.push(FolderItem { name, kind, size });
    }
    Ok(items)
}

/// An error, as the page shows it.
#[derive(Debug)]
struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, self.1).into_response()
    }
}

impl<E: Into<hyperdrive::Error>> From<E> for ApiError {
    fn from(error: E) -> Self {
        let error = error.into();
        tracing::warn!(%error, "a request failed");
        Self(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
    }
}
