//! Browse hyperdrives in a desktop window.
//!
//! The window shows a page from the `hyperdrive:` scheme, which the webview hands to Rust in this
//! process: [`serve_scheme_requests`] answers each request with the [`api`] router, so no socket is
//! opened and nothing outside the app can reach the API. Tauri's responder takes a whole body, so
//! each response is buffered, which is fine for the page and folder listings. Files will need a
//! loopback port, as in `hrss/desktop`, to stream.

pub mod api;

use axum::{Router, body::Body, http::Response};
use futures::{Stream, StreamExt};
use tower::ServiceExt;

/// The custom URL scheme the page is served on.
pub const SCHEME: &str = "hyperdrive";

/// The origin the page is served at: the scheme as Tauri maps it on this platform.
pub fn scheme_origin() -> &'static str {
    if cfg!(windows) {
        "http://hyperdrive.localhost"
    } else {
        "hyperdrive://localhost"
    }
}

/// One request from the webview, and how to answer it.
pub struct SchemeRequest {
    /// The request, with the body the webview sent.
    pub request: axum::http::Request<Vec<u8>>,
    /// Sends the response to the webview.
    pub respond: Box<dyn FnOnce(Response<Vec<u8>>) + Send>,
}

/// Answer every request from `requests` with `router`, concurrently, until `requests` ends.
pub async fn serve_scheme_requests(router: Router, requests: impl Stream<Item = SchemeRequest>) {
    requests
        .for_each_concurrent(None, |scheme_request| {
            let router = router.clone();
            async move {
                let response = respond_with_router(router, scheme_request.request).await;
                (scheme_request.respond)(response);
            }
        })
        .await;
}

/// `request`'s response from `router`, with its body read in full.
async fn respond_with_router(
    router: Router,
    request: axum::http::Request<Vec<u8>>,
) -> Response<Vec<u8>> {
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let response = router
        .oneshot(request.map(Body::from))
        .await
        .unwrap_or_else(|infallible| match infallible {});
    let (parts, body) = response.into_parts();
    // The API's bodies are all in memory already, so reading them cannot fail.
    let bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .expect("a buffered body can be read");
    tracing::debug!(%method, path, status = parts.status.as_u16(), "answered the webview");
    Response::from_parts(parts, bytes.to_vec())
}
