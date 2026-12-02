//! seek: actor typeahead for atproto. `seek serve` is the pod; `seek builder`
//! keeps the names and publishes the artifact pods serve.
//!
//! ```text
//! seek serve   --source URL|DIR [--marco URL] [--jetstream URL]     the pod
//! seek builder --dir DIR [--bootstrap FILE --cursor-us T] [--ranks URL|DIR]   the builder
//! seek build   --state FILE --out DIR [--ranks FILE]                one artifact from a saved state
//! seek inspect --artifact FILE [--query Q]                          an artifact's meta, sizes and a query
//! ```
//!
//! Every flag has an env var (`SEEK_*`). docs/seek.md has them all, the metrics and the alerts.

use seek_server::serve::nodelay;
use seek_server::{bench, builder, eval, jetstream, marco, metrics, serve, store, verify};

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use marco_ops::drain::Drain;
use tokio::sync::mpsc;

marco_ops::jemalloc!();

#[derive(Parser)]
#[command(version, about = "seek: actor typeahead for atproto")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(clap::Args)]
struct Common {
    /// /metrics, /debug/pprof/{profile,heap} and /debug/tracing (the trace switch). Bind it privately.
    #[arg(long, env = "SEEK_OPS_LISTEN", default_value = "127.0.0.1:7311")]
    ops_listen: String,
    /// The share of queries (or builder steps) traced, 0 to 1; /debug/tracing changes it live.
    #[arg(long, env = "SEEK_TRACE_RATIO", default_value_t = 0.0)]
    trace_ratio: f64,
    /// An OTLP/HTTP collector's base URL for traces.
    #[arg(long, env = "SEEK_OTLP")]
    otlp: Option<String>,
    /// Log format: json or text.
    #[arg(long, env = "SEEK_LOG_FORMAT", default_value = "json")]
    log_format: String,
    /// On SIGTERM or Ctrl-C, /readyz answers 503 and every listener keeps serving this many
    /// seconds, so a load balancer takes the process out first (0: stop at once; a second signal
    /// cuts it short).
    #[arg(long, env = "SEEK_SHUTDOWN_DRAIN_SECS", default_value_t = 10.0)]
    shutdown_drain_secs: f64,
    /// Then the listeners stop accepting, HTTP/2 connections get a GOAWAY, and the requests in flight
    /// have this many seconds to finish.
    #[arg(long, env = "SEEK_SHUTDOWN_GRACE_SECS", default_value_t = 10.0)]
    shutdown_grace_secs: f64,
}

impl Common {
    /// (drain, grace).
    fn shutdown(&self) -> Result<(Duration, Duration)> {
        Ok((
            marco_ops::drain::secs("--shutdown-drain-secs", self.shutdown_drain_secs)?,
            marco_ops::drain::secs("--shutdown-grace-secs", self.shutdown_grace_secs)?,
        ))
    }
}

#[derive(clap::Args)]
struct Ingest {
    /// Jetstream's base URL, or several comma-separated: a cursor one instance is stuck at goes to
    /// the next.
    #[arg(long, env = "SEEK_JETSTREAM", default_value = "wss://jetstream2.us-east.bsky.network")]
    jetstream: String,
    /// PLC directory for handle verification.
    #[arg(long, env = "SEEK_PLC", default_value = "https://plc.directory")]
    plc: String,
    /// PLC directory reads a second.
    #[arg(long, env = "SEEK_PLC_RATE", default_value_t = 10.0)]
    plc_rate: f64,
    /// Handle lookups a second (DNS TXT and HTTPS well-known, to hosts the handles name).
    #[arg(long, env = "SEEK_VERIFY_RATE", default_value_t = 10.0)]
    verify_rate: f64,
    #[arg(long, env = "SEEK_VERIFY_WORKERS", default_value_t = 8)]
    verify_workers: usize,
    /// Allow http and private addresses in verification (tests only).
    #[arg(long, env = "SEEK_INSECURE", hide = true)]
    insecure: bool,
    /// Verify no handles: every handle change leaves the actor with no handle until the builder's
    /// next artifact (tests, and pods that leave verification to the builder).
    #[arg(long, env = "SEEK_NO_VERIFY")]
    no_verify: bool,
}

#[derive(clap::Args)]
struct S3 {
    #[arg(long, env = "SEEK_S3_ENDPOINT")]
    s3_endpoint: Option<String>,
    #[arg(long, env = "SEEK_S3_REGION", default_value = "auto")]
    s3_region: String,
    /// A JSON file: {"access_key_id": …, "secret_access_key": …}.
    #[arg(long, env = "SEEK_S3_CREDENTIALS")]
    s3_credentials: Option<PathBuf>,
}

#[derive(Subcommand)]
enum Cmd {
    /// The pod: serve bsky.Service/SearchActorsTypeahead.
    Serve {
        /// The API listener: Connect, gRPC and gRPC-Web over HTTP/1.1 and h2c, /healthz, /readyz.
        #[arg(long, env = "SEEK_LISTEN", default_value = "0.0.0.0:7310")]
        listen: String,
        /// Where artifacts come from: the builder (http://…/artifact/latest), s3://bucket/prefix,
        /// or a local file or directory.
        #[arg(long, env = "SEEK_SOURCE")]
        source: String,
        /// Where downloaded artifacts live while mapped (two at a swap).
        #[arg(long, env = "SEEK_DATA", default_value = "/var/lib/seek")]
        data: PathBuf,
        #[arg(long, env = "SEEK_POLL_SECONDS", default_value_t = 30)]
        poll_seconds: u64,
        /// marco's API for logged-in queries; without it every query is logged out.
        #[arg(long, env = "SEEK_MARCO")]
        marco: Option<String>,
        /// h2 connections to marco, calls spread round-robin (one tops out at ~43k Filters/s).
        #[arg(long, env = "SEEK_MARCO_CONNECTIONS", default_value_t = 4)]
        marco_connections: usize,
        #[arg(long, env = "SEEK_MARCO_TIMEOUT_MS", default_value_t = 500)]
        marco_timeout_ms: u64,
        /// A viewer following more accounts than this gets no follows first (their queries are
        /// still filtered by blocks): one marco Counts call decides, and the cache keeps the
        /// verdict. 5,000 is past the 95th percentile of accounts that post mentions (4,241
        /// follows). The 4.3% past it are mostly bots and hold 60% of the sample's follows
        /// (docs/seek.md).
        #[arg(long, env = "SEEK_MAX_FOLLOWS", default_value_t = 5_000)]
        max_follows: usize,
        /// The viewer cache's weighed size. About 13 KB a viewer on average (21 B a follow): 1 GiB
        /// holds every account that posted a mention in two days, with room to spare (docs/seek.md).
        #[arg(long, env = "SEEK_VIEWER_CACHE_MB", default_value_t = 1024)]
        viewer_cache_mb: u64,
        /// A viewer's entry goes this long after its last query (or when Jetstream shows them
        /// follow or unfollow). Half of mention sessions are a viewer back within two days, and
        /// more than half of those come back after ten minutes, so the cache keeps them a day.
        #[arg(long, env = "SEEK_VIEWER_IDLE_SECONDS", default_value_t = 86_400)]
        viewer_idle_seconds: u64,
        /// Follows first: `wall` (every follow ahead of every stranger) or a boost in nats.
        #[arg(long, env = "SEEK_FOLLOWS", default_value = "wall")]
        follows: String,
        /// Jetstream's replay window: an artifact whose cursor is older can't be caught up.
        #[arg(long, env = "SEEK_REPLAY_WINDOW_HOURS", default_value_t = 24.0)]
        replay_window_hours: f64,
        /// Not ready once Jetstream is this many seconds behind, or silent this long.
        #[arg(long, env = "SEEK_MAX_LAG_SECONDS", default_value_t = 300)]
        max_lag_seconds: u64,
        /// A viewer's follows and mutuals from marco, every page, within this; 0 turns follows first off
        /// (logged-in queries are still filtered by blocks).
        #[arg(long, env = "SEEK_VIEWER_DEADLINE_MS", default_value_t = 2000)]
        viewer_deadline_ms: u64,
        /// How far marco's follows may trail Jetstream's (marco applies 99% of events within 1.1 s
        /// and trailed seek's Jetstream by at most 2.4 s in a day). A build whose marco read starts
        /// within this of a follow event isn't cached, and the entry is dropped again at twice this.
        #[arg(long, env = "SEEK_MARCO_LAG_MS", default_value_t = 5000)]
        marco_lag_ms: u64,
        /// Read follow records too, so a viewer's follow or unfollow drops their cache entry.
        #[arg(long, env = "SEEK_FOLLOW_EVENTS", default_value_t = true, action = clap::ArgAction::Set)]
        follow_events: bool,
        #[command(flatten)]
        ingest: Ingest,
        #[command(flatten)]
        s3: S3,
        #[command(flatten)]
        common: Common,
    },
    /// The builder: names state, Jetstream, handle verification, an artifact every interval.
    Builder {
        /// The state, the artifacts and the ranks it pulled.
        #[arg(long, env = "SEEK_BUILDER_DIR")]
        dir: PathBuf,
        /// `/artifact/latest` and health.
        #[arg(long, env = "SEEK_LISTEN", default_value = "0.0.0.0:7320")]
        listen: String,
        /// The first state, when DIR has none: the archive export (JSON lines, zstd).
        #[arg(long, env = "SEEK_BOOTSTRAP")]
        bootstrap: Option<PathBuf>,
        /// The Jetstream time the bootstrap is consistent with.
        #[arg(long, env = "SEEK_BOOTSTRAP_CURSOR_US")]
        cursor_us: Option<u64>,
        /// Ranks: a ranks file or directory, or an HTTP URL serving one (with --ranks-token-file).
        /// Unset with --marco-admin: DIR/ranks, which the builder's own PageRank writes.
        #[arg(long, env = "SEEK_RANKS")]
        ranks: Option<String>,
        /// marco's admin token, for --ranks over HTTP.
        #[arg(long, env = "SEEK_RANKS_TOKEN_FILE")]
        ranks_token_file: Option<PathBuf>,
        #[arg(long, env = "SEEK_INTERVAL_SECONDS", default_value_t = 900)]
        interval_seconds: u64,
        #[arg(long, env = "SEEK_KEEP", default_value_t = 4)]
        keep: usize,
        #[arg(long, env = "SEEK_INDEX", value_enum, default_value = "profiles")]
        index: builder::IndexSet,
        /// Save the state every this many cycles (and on the first).
        #[arg(long, env = "SEEK_STATE_EVERY", default_value_t = 4)]
        state_every: u32,
        #[arg(long, env = "SEEK_VERIFY_PER_CYCLE", default_value_t = 9000)]
        verify_per_cycle: usize,
        #[arg(long, env = "SEEK_RECHECK_DAYS", default_value_t = 30)]
        recheck_days: u64,
        /// marco's admin listener: on each new checkpoint, mirror it into DIR/mirror and run PageRank
        /// on the mirror into DIR/ranks, which is then the ranks source.
        #[arg(long, env = "SEEK_MARCO_ADMIN")]
        marco_admin: Option<String>,
        #[arg(long, env = "SEEK_MARCO_TOKEN_FILE")]
        marco_token_file: Option<PathBuf>,
        #[arg(long, env = "SEEK_MARCO_LOAD", default_value = "marco-load")]
        marco_load: PathBuf,
        /// PageRank's source: inset (iterates over the mirror's in sets, ~10 GB peak on the whole
        /// network) or csr-inset (an in-edge CSR first: about twice as fast, ~27 GB peak, so a ~45 GB
        /// builder).
        #[arg(long, env = "SEEK_PAGERANK_SOURCE", default_value = "inset")]
        pagerank_source: String,
        /// PageRank's snapshot cache (MARCO_MEMORY).
        #[arg(long, env = "SEEK_PAGERANK_MEMORY", default_value = "16GiB")]
        pagerank_memory: String,
        /// Also upload each artifact here (s3://bucket/prefix).
        #[arg(long, env = "SEEK_BUCKET")]
        bucket: Option<String>,
        /// Build once and exit (benchmarks, tests).
        #[arg(long)]
        once: bool,
        /// Publish without ranks: every rank 0, and takedowns only from Jetstream (tests).
        #[arg(long)]
        without_ranks: bool,
        #[command(flatten)]
        ingest: Ingest,
        #[command(flatten)]
        s3: S3,
        #[command(flatten)]
        common: Common,
    },
    /// Query latency through a running pod, logged out and in, at each trace ratio; or throughput (--mode closed|open).
    Bench(bench::Args),
    /// Ranking quality on recorded mentions, searched as their author: the follows-first sweep and second degree.
    Eval(eval::Args),
    /// An artifact's meta and section sizes, and optionally a query against it.
    Inspect {
        #[arg(long)]
        artifact: PathBuf,
        #[arg(long)]
        query: Vec<String>,
    },
}

fn init_logs(c: &Common, service: &str) -> Result<Option<opentelemetry_sdk::trace::SdkTracerProvider>> {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Layer;
    marco_ops::set_trace_ratio(c.trace_ratio);
    let filter = tracing_subscriber::EnvFilter::try_from_env("SEEK_LOG").unwrap_or_else(|_| "info".into());
    let fmt = if c.log_format == "text" {
        tracing_subscriber::fmt::layer().with_target(false).boxed()
    } else {
        tracing_subscriber::fmt::layer()
            .json()
            .flatten_event(true)
            .with_current_span(false)
            .with_span_list(false)
            .boxed()
    };
    let (otel, provider) = match &c.otlp {
        Some(ep) => {
            let (l, p) = otel_layer(ep, service)?;
            (Some(l), Some(p))
        }
        None => (None, None),
    };
    let sub = tracing_subscriber::registry().with(otel).with(fmt.with_filter(filter));
    tracing::subscriber::set_global_default(sub).context("a tracing subscriber is already set")?;
    Ok(provider)
}

type OtelLayer =
    tracing_opentelemetry::OpenTelemetryLayer<tracing_subscriber::Registry, opentelemetry_sdk::trace::Tracer>;

/// Spans out as OTLP/HTTP protobuf, batched on the SDK's own thread with a bounded queue (a slow
/// collector drops spans, never holds a query), as marco exports them.
fn otel_layer(endpoint: &str, service: &str) -> Result<(OtelLayer, opentelemetry_sdk::trace::SdkTracerProvider)> {
    use opentelemetry::trace::TracerProvider;
    use opentelemetry_otlp::WithExportConfig;
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
        .with_endpoint(format!("{}/v1/traces", endpoint.trim_end_matches('/')))
        .with_timeout(Duration::from_secs(5))
        .build()?;
    let batch = opentelemetry_sdk::trace::BatchSpanProcessor::builder(exporter)
        .with_batch_config(opentelemetry_sdk::trace::BatchConfigBuilder::default().with_max_queue_size(65_536).build())
        .build();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_resource(opentelemetry_sdk::Resource::builder().with_service_name(service.to_string()).build())
        .with_sampler(opentelemetry_sdk::trace::Sampler::AlwaysOn)
        .with_span_processor(batch)
        .build();
    let tracer = provider.tracer("seek");
    Ok((tracing_opentelemetry::layer().with_tracer(tracer), provider))
}

fn ops(addr: &str, refresh: marco_ops::Refresh, drain: &Drain) -> Result<SocketAddr> {
    let l = std::net::TcpListener::bind(addr).with_context(|| format!("bind --ops-listen {addr}"))?;
    l.set_nonblocking(true)?;
    let local = l.local_addr()?;
    let l = tokio::net::TcpListener::from_std(l)?;
    let r = marco_ops::router(Some(refresh))
        .layer(axum::middleware::from_fn_with_state(drain.clone(), marco_ops::drain::close_http1));
    drain.spawn(axum::serve(l, r).with_graceful_shutdown(drain.stopped()));
    Ok(local)
}

/// Once SIGTERM or Ctrl-C has come: `/readyz` 503 for the drain, then the listeners stop and the
/// requests in flight get the grace.
async fn stop(drain: &Drain, (d, grace): (Duration, Duration)) {
    tracing::info!(
        drain_secs = d.as_secs_f64(),
        grace_secs = grace.as_secs_f64(),
        "stopping: /readyz is 503 and the listeners serve until the drain ends (another signal cuts it short)"
    );
    if !drain.run(d, grace).await {
        tracing::warn!("requests still in flight past --shutdown-grace-secs: stopping anyway");
    }
}

fn verifier(i: &Ingest) -> (Option<verify::Queue>, mpsc::Receiver<verify::Verification>) {
    let (tx, rx) = mpsc::channel(10_000);
    if i.no_verify {
        return (None, rx);
    }
    let v = Arc::new(verify::Verifier::new(&i.plc, i.plc_rate, i.verify_rate, i.insecure));
    (Some(verify::Queue::start(v, i.verify_workers, tx)), rx)
}

fn follows_policy(s: &str) -> Result<seek_core::query::FollowPolicy> {
    Ok(match s {
        "wall" => seek_core::query::FollowPolicy::Wall,
        n => seek_core::query::FollowPolicy::Boost(
            (n.parse::<f64>().with_context(|| format!("--follows {n:?}: wall or nats"))? * seek_core::index::NAT as f64)
                as i32,
        ),
    })
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    vlatproto::http::set_user_agent(concat!("seek/", env!("CARGO_PKG_VERSION")));
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    let r = rt.block_on(run(cli));
    // A builder's build or state save may still hold a thread. Neither waits: each file lands
    // whole by rename or not at all.
    rt.shutdown_timeout(Duration::from_secs(1));
    r
}

async fn run(cli: Cli) -> Result<()> {
    match cli.cmd {
        Cmd::Serve {
            listen,
            source,
            data,
            poll_seconds,
            marco,
            marco_connections,
            marco_timeout_ms,
            max_follows,
            viewer_cache_mb,
            viewer_idle_seconds,
            follows,
            replay_window_hours,
            max_lag_seconds,
            viewer_deadline_ms,
            marco_lag_ms,
            follow_events,
            ingest,
            s3,
            common,
        } => {
            let _p = init_logs(&common, "seek")?;
            let shutdown = common.shutdown()?;
            metrics::init();
            std::fs::create_dir_all(&data).with_context(|| format!("create {}", data.display()))?;
            let local = std::path::Path::new(source.strip_prefix("file://").unwrap_or(&source));
            if !source.contains("://") || source.starts_with("file://") {
                let (d, l) = (std::fs::canonicalize(&data)?, std::fs::canonicalize(local).unwrap_or_default());
                if l == d || l.parent() == Some(d.as_path()) {
                    anyhow::bail!(
                        "--data {} holds --source's files: give the pod a directory of its own",
                        data.display()
                    );
                }
            }
            let found = store::on_disk(&data, &source)?;
            let marco = marco
                .map(|u| marco::Marco::new(&u, marco_connections, Duration::from_millis(marco_timeout_ms), max_follows))
                .transpose()?;
            let cfg = serve::Config {
                params: seek_core::query::Params { policy: follows_policy(&follows)?, ..Default::default() },
                replay_window: Duration::from_secs_f64(replay_window_hours * 3600.0),
                viewer_cache_bytes: viewer_cache_mb << 20,
                viewer_idle: Duration::from_secs(viewer_idle_seconds),
                replay_keep: Duration::from_secs(6 * 3600),
                max_lag: Duration::from_secs(max_lag_seconds),
                viewer_deadline: Duration::from_millis(viewer_deadline_ms),
                marco_lag: Duration::from_millis(marco_lag_ms),
            };
            let pod = serve::Pod::new(cfg, marco);
            let p = pod.clone();
            let oa = ops(&common.ops_listen, Arc::new(move || p.refresh_gauges()), &pod.drain)?;
            let l = tokio::net::TcpListener::bind(&listen).await.with_context(|| format!("bind --listen {listen}"))?;
            let la = l.local_addr()?;
            let r = serve::api_router(&pod);
            pod.drain.spawn(axum::serve(nodelay(l), r).with_graceful_shutdown(pod.drain.stopped()));
            tracing::info!(listen = %la, ops = %oa, "seek serving");

            let src =
                store::Source::parse(&source, s3.s3_endpoint.as_deref(), &s3.s3_region, s3.s3_credentials.as_deref())?;
            let (art_tx, art_rx) = mpsc::channel(1);
            let (js_tx, js_rx) = mpsc::channel(200_000);
            let (queue, vrx) = verifier(&ingest);
            let (start_tx, start_rx) = tokio::sync::oneshot::channel();
            let ingest_task = tokio::spawn(pod.clone().run_ingest(art_rx, js_rx, vrx, queue, start_tx));
            let p = pod.clone();
            tokio::spawn(async move {
                let have = serve::resume(&p, &art_tx, found).await;
                store::follow(src, data, have, Duration::from_secs(poll_seconds), art_tx).await
            });
            let js = ingest.jetstream.clone();
            tokio::spawn(async move {
                if let Ok(cursor) = start_rx.await {
                    jetstream::run(js, cursor, follow_events, js_tx).await;
                }
            });
            tokio::select! {
                _ = marco_ops::drain::signal() => stop(&pod.drain, shutdown).await,
                _ = ingest_task => {}
            }
            Ok(())
        }
        Cmd::Builder {
            dir,
            listen,
            bootstrap,
            cursor_us,
            ranks,
            ranks_token_file,
            interval_seconds,
            keep,
            index,
            state_every,
            verify_per_cycle,
            recheck_days,
            bucket,
            once,
            without_ranks,
            marco_admin,
            marco_token_file,
            marco_load,
            pagerank_source,
            pagerank_memory,
            ingest,
            s3,
            common,
        } => {
            let _p = init_logs(&common, "seek-builder")?;
            let shutdown = common.shutdown()?;
            metrics::init();
            std::fs::create_dir_all(&dir)?;
            let sp = dir.join("state.seekstate");
            let t = std::time::Instant::now();
            let st = if sp.exists() {
                tokio::task::block_in_place(|| builder::State::load(&sp))?
            } else {
                let b = bootstrap.context("no state in --dir: --bootstrap FILE --cursor-us T makes the first")?;
                let c = cursor_us.context("--bootstrap needs --cursor-us")?;
                tokio::task::block_in_place(|| builder::State::bootstrap(&b, c))?
            };
            tracing::info!(
                actors = st.len(),
                cursor_us = st.cursor_us,
                secs = t.elapsed().as_secs_f64(),
                "state loaded"
            );
            let cfg = builder::Config {
                dir: dir.clone(),
                interval: Duration::from_secs(interval_seconds),
                keep,
                set: index,
                state_every,
                verify_per_cycle,
                recheck: Duration::from_secs(recheck_days * 86400),
                bucket: bucket
                    .map(|b| {
                        store::Bucket::open(&b, s3.s3_endpoint.as_deref(), &s3.s3_region, s3.s3_credentials.as_deref())
                    })
                    .transpose()?,
                ranks: match (&ranks, &marco_admin) {
                    (Some(r), _) => Some(builder::RanksSource::parse(r, ranks_token_file.as_deref())?),
                    (None, Some(_)) => Some(builder::RanksSource::Path(dir.join("ranks"))),
                    (None, None) => None,
                },
                pagerank: marco_admin.map(|u| {
                    Arc::new(builder::Pagerank {
                        marco_admin: u,
                        token_file: marco_token_file,
                        marco_load,
                        mirror: dir.join("mirror"),
                        ranks_dir: dir.join("ranks"),
                        source: pagerank_source,
                        memory: pagerank_memory,
                        running: Default::default(),
                    })
                }),
                without_ranks,
            };
            if once {
                return builder::build_once(cfg, st).await;
            }
            let published = Arc::new(Mutex::new(builder::Published::default()));
            let drain = Drain::new();
            let oa = ops(&common.ops_listen, Arc::new(|| {}), &drain)?;
            let l = tokio::net::TcpListener::bind(&listen).await.with_context(|| format!("bind --listen {listen}"))?;
            let r = builder::router(published.clone(), &drain);
            drain.spawn(axum::serve(nodelay(l), r).with_graceful_shutdown(drain.stopped()));
            tracing::info!(listen = %listen, ops = %oa, "seek builder");
            let (js_tx, js_rx) = mpsc::channel(500_000);
            let js = ingest.jetstream.clone();
            let cursor = st.cursor_us;
            tokio::spawn(async move { jetstream::run(js, cursor, false, js_tx).await });
            let (tx, vrx) = mpsc::channel(10_000);
            let v = Arc::new(verify::Verifier::new(&ingest.plc, ingest.plc_rate, ingest.verify_rate, ingest.insecure));
            let queue = verify::Queue::start(v, ingest.verify_workers, tx);
            // its own task: a build blocks its thread, and the signal mustn't wait for it
            let cycles = tokio::spawn(builder::run(cfg, st, js_rx, vrx, queue, published));
            tokio::select! {
                r = cycles => r.context("the builder's cycle loop panicked")?,
                _ = marco_ops::drain::signal() => {
                    stop(&drain, shutdown).await;
                    Ok(())
                }
            }
        }
        Cmd::Eval(a) => {
            println!("{}", serde_json::to_string_pretty(&eval::run(a).await?)?);
            Ok(())
        }
        Cmd::Bench(a) => {
            println!("{}", serde_json::to_string_pretty(&bench::run(a).await?)?);
            Ok(())
        }
        Cmd::Inspect { artifact, query } => {
            let t = std::time::Instant::now();
            let ix = seek_core::index::Index::open(&artifact, true)?;
            let open_s = t.elapsed().as_secs_f64();
            let sections: Vec<serde_json::Value> =
                ix.artifact().sections.iter().map(|s| serde_json::json!({"name": s.name, "bytes": s.len})).collect();
            let ov = seek_core::overlay::Overlay::new(&ix);
            let p = seek_core::query::Params::default();
            let mut qs = serde_json::Map::new();
            for q in &query {
                let hits = seek_core::query::search(&ix, &ov, None, q, 10, &p);
                qs.insert(q.clone(), hits.iter().map(|h| serde_json::json!([ix.did(h.id), h.score])).collect());
            }
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &serde_json::json!({"meta": ix.meta, "bytes": ix.artifact().len(), "open_verify_secs": open_s, "sections": sections, "queries": qs})
                )?
            );
            Ok(())
        }
    }
}
