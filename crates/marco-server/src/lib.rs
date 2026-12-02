//! marco's server. The API listener serves marco.v1.Graph and the docs at
//! /docs. The admin listener (loopback by default) serves Graph too,
//! marco.v1.Admin, the ops routes (/metrics, /debug/pprof/*, /debug/tracing),
//! the console at /admin and the docs. Every listener stops through
//! [`App::drain`]: `/readyz` goes 503 first, then the listeners stop
//! accepting and close their connections gracefully.

pub mod admin_svc;
pub mod app;
pub mod auth;
pub mod export;
pub mod fast;
pub mod graph_svc;
pub mod h2c;
pub mod ingest;
pub mod liststats;
pub mod memory;
pub mod metrics;
pub mod peer;
pub mod pool;
pub mod series;
pub mod synth;
pub mod sys;
pub mod ui;
pub mod writer;

use std::net::SocketAddr;
use std::sync::Arc;

use std::future::IntoFuture;

use anyhow::{Context, Result};
use marco_proto::connect::marco::v1::{AdminExt, GraphExt};

use crate::app::App;
use crate::auth::Listener;
use crate::peer::{Peer, PeerListener};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const COMMIT: &str = match option_env!("MARCO_COMMIT") {
    Some(c) => c,
    None => "dev",
};

fn connect(app: &Arc<App>, admin: bool) -> axum::Router {
    let mut r = Arc::new(graph_svc::GraphApi(app.clone(), !admin)).register(connectrpc::Router::new());
    if admin {
        r = Arc::new(admin_svc::AdminApi(app.clone())).register(r);
    }
    let policy = connectrpc::CompressionPolicy::default().with_min_size(app.cfg.compress_min_bytes);
    let svc = connectrpc::ConnectRpcService::new(r).with_compression_policy(policy);
    let mut router = axum::Router::new().route_service("/marco.v1.Graph/{*method}", svc.clone());
    if !admin && app.cfg.api_read_only {
        // connectrpc looks a procedure up by its exact path, so these two
        // shadow the only paths that reach a write.
        for path in auth::GRAPH_WRITES {
            router = router.route(path, axum::routing::any(|| async { http::StatusCode::NOT_FOUND }));
        }
    }
    if admin {
        router = router.route_service("/marco.v1.Admin/{*method}", svc);
    }
    router
}

/// 200 once every expected source has caught up since start and reads
/// aren't failing across the disk, else 503 and why. 503 for good once the
/// drain has begun, while the listeners still serve.
async fn readyz(axum::extract::State(app): axum::extract::State<Arc<App>>) -> (http::StatusCode, String) {
    if app.drain.draining() {
        return (http::StatusCode::SERVICE_UNAVAILABLE, "shutting down\n".into());
    }
    match app.ready_status() {
        (true, _) => (http::StatusCode::OK, "ready\n".into()),
        (false, why) => (http::StatusCode::SERVICE_UNAVAILABLE, format!("{why}\n")),
    }
}

pub fn api_router(app: &Arc<App>) -> axum::Router {
    connect(app, false)
        .route("/healthz", axum::routing::get(|| async { "ok\n" }))
        .route("/readyz", axum::routing::get(readyz).with_state(app.clone()))
        .layer(axum::middleware::from_fn_with_state((app.clone(), Listener::Api), auth::gate))
        .layer(axum::middleware::from_fn(metrics::time_rpcs))
}

pub fn admin_router(app: &Arc<App>, ui: Arc<ui::Ui>) -> axum::Router {
    let refresh = {
        let app = app.clone();
        Arc::new(move || app.graph().refresh_gauges()) as marco_ops::Refresh
    };
    connect(app, true)
        .merge(marco_ops::router(Some(refresh)))
        .merge(export::routes(app, export::Export::new(&app.cfg.snapshot)))
        .merge(ui::routes(ui))
        .route("/healthz", axum::routing::get(|| async { "ok\n" }))
        .route("/readyz", axum::routing::get(readyz).with_state(app.clone()))
        .layer(axum::middleware::from_fn_with_state((app.clone(), Listener::Admin), auth::gate))
        .layer(axum::middleware::from_fn(metrics::time_rpcs))
}

/// The ops listener (`--ops-listen`), if set: /metrics and the pprof GETs,
/// open, for a scraper that can't send the admin token. Bind it privately.
pub async fn serve_ops(app: &Arc<App>) -> Result<Option<SocketAddr>> {
    let Some(addr) = &app.cfg.ops_listen else { return Ok(None) };
    let l = tokio::net::TcpListener::bind(addr).await.with_context(|| format!("bind --ops-listen {addr}"))?;
    let local = l.local_addr()?;
    let refresh = {
        let app = app.clone();
        Arc::new(move || app.graph().refresh_gauges()) as marco_ops::Refresh
    };
    let r = marco_ops::read_router(Some(refresh)).route("/healthz", axum::routing::get(|| async { "ok\n" }));
    let r = closing(app, r);
    app.drain.spawn(axum::serve(l, r).with_graceful_shutdown(app.drain.stopped()));
    Ok(Some(local))
}

/// `r` with [`marco_ops::drain::close_http1`] on every route.
fn closing(app: &Arc<App>, r: axum::Router) -> axum::Router {
    r.layer(axum::middleware::from_fn_with_state(app.drain.clone(), marco_ops::drain::close_http1))
}

/// The server's runtime: `threads` workers (one per core by default),
/// each marked so a blocking read on one panics in debug builds
/// ([`marco_core::read::mark_async_thread`]). Only workers park, so the
/// park hooks mark them and leave the blocking pool's threads alone; the
/// RPC middleware marks a worker that hasn't parked yet.
pub fn runtime(threads: Option<usize>) -> std::io::Result<tokio::runtime::Runtime> {
    let mut b = tokio::runtime::Builder::new_multi_thread();
    if let Some(n) = threads {
        b.worker_threads(n);
    }
    b.enable_all()
        .on_thread_park(marco_core::read::mark_async_thread)
        .on_thread_unpark(marco_core::read::mark_async_thread)
        .build()
}

/// Serves `l`'s connections on a thread of its own with a single-threaded
/// runtime (`--api-threads`): each connection's requests stay on the core
/// that took it, with no work stealing between them. [`App::drain`] stops it
/// with the rest.
fn serve_on_thread(
    name: String,
    l: peer::CoreListener,
    r: fast::MakeFast,
    d: &marco_ops::drain::Drain,
    h2c: Option<h2c::conn::Limits>,
) -> Result<()> {
    let (done, finished) = tokio::sync::oneshot::channel::<()>();
    d.spawn(async move {
        let _ = finished.await;
        Ok::<(), std::io::Error>(())
    });
    let drain = d.clone();
    std::thread::Builder::new().name(name).spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("an API thread's runtime");
        marco_core::read::mark_async_thread();
        let _ = match h2c {
            Some(lim) => rt.block_on(h2c::serve_listener(l, r, lim, drain)),
            None => rt.block_on(axum::serve(l, r).with_graceful_shutdown(drain.stopped()).into_future()),
        };
        drop(done);
    })?;
    Ok(())
}

/// Binds both listeners and serves them on the current runtime, until
/// [`App::drain`] stops them.
pub async fn serve(app: Arc<App>, ui: Arc<ui::Ui>) -> Result<(SocketAddr, SocketAddr)> {
    metrics::init(VERSION, COMMIT);
    metrics::watch(&app);
    let api = tokio::net::TcpListener::bind(&app.cfg.api_listen)
        .await
        .with_context(|| format!("bind --listen {}", app.cfg.api_listen))?;
    let admin = tokio::net::TcpListener::bind(&app.cfg.admin_listen)
        .await
        .with_context(|| format!("bind --admin-listen {}", app.cfg.admin_listen))?;
    let (a1, a2) = (api.local_addr()?, admin.local_addr()?);
    let api_routes = || closing(&app, api_router(&app).merge(ui::docs_routes(ui.clone(), false)));
    let fast = fast::Fast::new(app.clone());
    let r1 = fast::MakeFast::new(fast.clone(), api_routes());
    let r2 = closing(&app, admin_router(&app, ui.clone())).into_make_service_with_connect_info::<Peer>();
    let from = &app.cfg.auth.proxy_protocol_from;
    let (api, admin) = (PeerListener::new(api, from.clone())?, PeerListener::new(admin, from.clone())?);
    let d = &app.drain;
    // threads named for their listener, as top and profiles show them
    let serve_api = |name: &str, l: PeerListener, r: fast::MakeFast| -> Result<()> {
        let h2c = app.cfg.h2c.then(h2c::conn::Limits::default);
        match (app.cfg.api_threads, h2c) {
            (0, None) => d.spawn(axum::serve(l, r).with_graceful_shutdown(d.stopped())),
            (0, Some(lim)) => d.spawn(h2c::serve_listener(l, r, lim, d.clone())),
            (n, h2c) => {
                for (i, l) in l.split(n).into_iter().enumerate() {
                    serve_on_thread(format!("{name}-{i}"), l, r.clone(), d, h2c)?;
                }
            }
        }
        Ok(())
    };
    if let Some(addr) = &app.cfg.api_listen_extra {
        let l = tokio::net::TcpListener::bind(addr).await.with_context(|| format!("bind --listen-extra {addr}"))?;
        let extra = PeerListener::new(l, from.clone())?;
        serve_api("marco-extra", extra, fast::MakeFast::new(fast.clone(), api_routes()))?;
    }
    serve_api("marco-api", api, r1)?;
    d.spawn(axum::serve(admin, r2).with_graceful_shutdown(d.stopped()));
    series::spawn(app);
    Ok((a1, a2))
}
