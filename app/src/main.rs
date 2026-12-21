//! Browse hyperdrives in a desktop window.
//!
//! ```sh
//! cargo run -p hyperdrive-app -- [--storage <dir>] [--bootstrap <ip:port>]
//! ```
//!
//! Keeps drives in the platform's app data folder (on Linux, `~/.local/share/org.hyperdrive.app`),
//! or in `--storage`, and logs to `hyperdrive-app.log` there. Finds peers on the public DHT, or
//! through `--bootstrap`. Everything runs on one thread of its own, driven by one future, and
//! closing the window ends it.

use std::{
    error::Error,
    fs::File,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

use corestore::Corestore;
use futures::channel::mpsc;
use hyperdrive_app::{
    SCHEME, SchemeRequest,
    api::{self, AppState, NetworkState},
    scheme_origin, serve_scheme_requests,
};
use hyperdrive_network::Network;
use tauri::{Manager, WebviewUrl, WebviewWindowBuilder};
use tokio::sync::watch;

const USAGE: &str = "usage: hyperdrive-app [--storage <dir>] [--bootstrap <ip:port>]";

struct Arguments {
    storage_dir: Option<PathBuf>,
    bootstrap: Option<SocketAddr>,
}

fn parse_arguments() -> Result<Arguments, String> {
    let mut arguments = Arguments {
        storage_dir: None,
        bootstrap: None,
    };
    let mut argv = std::env::args().skip(1);
    while let Some(argument) = argv.next() {
        let mut value = || {
            argv.next()
                .ok_or(format!("{argument} needs a value\n{USAGE}"))
        };
        match argument.as_str() {
            "--storage" => arguments.storage_dir = Some(PathBuf::from(value()?)),
            "--bootstrap" => {
                let value = value()?;
                let address = value
                    .parse()
                    .map_err(|_| format!("{value:?} is not an ip:port"))?;
                arguments.bootstrap = Some(address);
            }
            _ => return Err(USAGE.to_string()),
        }
    }
    Ok(arguments)
}

fn main() {
    let arguments = parse_arguments().unwrap_or_else(|message| {
        eprintln!("{message}");
        std::process::exit(2);
    });
    let (scheme_requests, scheme_request_receiver) = mpsc::unbounded::<SchemeRequest>();

    tauri::Builder::default()
        .register_asynchronous_uri_scheme_protocol(SCHEME, move |_context, request, responder| {
            let scheme_request = SchemeRequest {
                request,
                respond: Box::new(move |response| responder.respond(response)),
            };
            // Requests made while the app starts wait in the channel. It only closes if the app's
            // thread has ended, which only a panic does.
            if scheme_requests.unbounded_send(scheme_request).is_err() {
                tracing::error!("a request arrived after the app's thread ended");
            }
        })
        .setup(move |app| {
            let storage_dir = match arguments.storage_dir {
                Some(storage_dir) => storage_dir,
                None => app.path().app_data_dir()?,
            };
            std::fs::create_dir_all(&storage_dir)?;
            start_logging(&storage_dir)?;
            let bootstrap = arguments.bootstrap;
            std::thread::Builder::new()
                .name("hyperdrive-app".to_string())
                .spawn(move || run_app(&storage_dir, bootstrap, scheme_request_receiver))?;
            let page = WebviewUrl::CustomProtocol(format!("{}/", scheme_origin()).parse()?);
            WebviewWindowBuilder::new(app, "main", page)
                .title("Hyperdrive")
                .inner_size(900.0, 700.0)
                .build()?;
            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("the Tauri app failed");
}

/// Log to `hyperdrive-app.log` in `storage_dir`, at `RUST_LOG`'s levels (default `info`).
fn start_logging(storage_dir: &Path) -> Result<(), Box<dyn Error>> {
    let log_path = storage_dir.join("hyperdrive-app.log");
    let log_file = File::options().create(true).append(true).open(&log_path)?;
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .with_writer(Arc::new(log_file))
        .init();
    eprintln!("logging to {}", log_path.display());
    Ok(())
}

/// The app's thread: answer the webview's requests, and join the DHT and replicate meanwhile.
fn run_app(
    storage_dir: &Path,
    bootstrap: Option<SocketAddr>,
    scheme_requests: mpsc::UnboundedReceiver<SchemeRequest>,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime can be built");
    runtime.block_on(async {
        // Held until the app ends: two apps writing to one store would corrupt it.
        let (store, _lock) = match open_store(storage_dir).await {
            Ok(opened) => opened,
            Err(error) => {
                tracing::error!(%error, "could not open the store");
                let message = format!("Hyperdrive could not open its storage: {error}");
                let router = axum::Router::new().fallback(move || async move { message });
                return serve_scheme_requests(router, scheme_requests).await;
            }
        };
        let (network_state, network_receiver) = watch::channel(NetworkState::Connecting);
        let router = api::router(AppState::new(store.clone(), network_receiver));
        let connect_and_replicate = async {
            let network = match Network::connect(bootstrap).await {
                Ok(network) => Arc::new(network),
                Err(error) => {
                    tracing::error!(%error, "could not join the DHT");
                    network_state.send_replace(NetworkState::Unreachable(error.to_string()));
                    return;
                }
            };
            tracing::info!("joined the DHT");
            network_state.send_replace(NetworkState::Connected(network.clone()));
            let forever = futures::future::pending::<Result<(), hyperdrive_network::Error>>();
            if let Err(error) = network.replicate_during(&store, forever).await {
                tracing::error!(%error, "replicating stopped");
            }
        };
        futures::join!(
            serve_scheme_requests(router, scheme_requests),
            connect_and_replicate
        );
    });
}

/// The store in `storage_dir`, and the lock that keeps other apps out of it.
async fn open_store(storage_dir: &Path) -> Result<(Corestore, File), Box<dyn Error>> {
    let lock = File::create(storage_dir.join("lock"))?;
    if lock.try_lock().is_err() {
        return Err("another Hyperdrive app is already using this storage".into());
    }
    let store = Corestore::new_disk(storage_dir.join("drives")).await?;
    Ok((store, lock))
}
