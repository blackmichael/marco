//! The API listener's hot Graph reads, answered before the router: a POST
//! to Has, Relationships, BlockPairs, ListOut, ListIn, Counts, Intersect or
//! Filter in Connect's or gRPC's proto framing, its body uncompressed and
//! no Authorization header. The request is read in place, each DID looked
//! up once, and the response written into one buffer; the bytes are the
//! router's. Everything else goes to the router as it came, and so does a
//! request whose names the router would refuse, that needs vias or list
//! relationships, or that arrives before marco is ready or while it drains:
//! their errors and counts stay the router's.

pub mod answer;
pub mod req;
pub mod wire;

use std::cell::Cell;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::connect_info::{ConnectInfo, Connected};
use axum::serve::IncomingStream;
use bytes::{Bytes, BytesMut};
use connectrpc::{CompressionRegistry, ConnectError};
use futures::FutureExt;
use http::header::{ACCEPT_ENCODING, AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Version};
use http_body::Frame;
use http_body_util::BodyExt;
use marco_core::read::{Hold, Misses, Source};
use tower::{Layer, Service, ServiceExt};

use self::answer::{Answer, HEAD};
use crate::app::App;
use crate::metrics::Rpc;
use crate::peer::Peer;

/// Request bodies the fast path reads whole; a bigger one goes to the router.
pub const MAX_BODY: usize = 256 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method8 {
    Has,
    Relationships,
    BlockPairs,
    ListOut,
    ListIn,
    Counts,
    Intersect,
    Filter,
}

impl Method8 {
    pub fn of(path: &str) -> Option<Method8> {
        Some(match path.strip_prefix("/marco.v1.Graph/")? {
            "Has" => Method8::Has,
            "Relationships" => Method8::Relationships,
            "BlockPairs" => Method8::BlockPairs,
            "ListOut" => Method8::ListOut,
            "ListIn" => Method8::ListIn,
            "Counts" => Method8::Counts,
            "Intersect" => Method8::Intersect,
            "Filter" => Method8::Filter,
            _ => return None,
        })
    }

    fn rpc(self) -> &'static str {
        match self {
            Method8::Has => "Graph/Has",
            Method8::Relationships => "Graph/Relationships",
            Method8::BlockPairs => "Graph/BlockPairs",
            Method8::ListOut => "Graph/ListOut",
            Method8::ListIn => "Graph/ListIn",
            Method8::Counts => "Graph/Counts",
            Method8::Intersect => "Graph/Intersect",
            Method8::Filter => "Graph/Filter",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wire {
    /// Connect unary, `application/proto`.
    Connect,
    /// gRPC, `application/grpc` or `application/grpc+proto`.
    Grpc,
}

static GRPC_ENCODING: HeaderName = HeaderName::from_static("grpc-encoding");
static GRPC_ACCEPT_ENCODING: HeaderName = HeaderName::from_static("grpc-accept-encoding");
static GRPC_STATUS: HeaderName = HeaderName::from_static("grpc-status");
static CONNECT_VERSION: HeaderName = HeaderName::from_static("connect-protocol-version");

thread_local! {
    static SERVED: Cell<u64> = const { Cell::new(0) };
}

/// Requests the fast path answered on this thread: how a test tells which
/// path a request took.
pub fn served_here() -> u64 {
    SERVED.with(|c| c.get())
}

pub(crate) fn served() {
    SERVED.with(|c| c.set(c.get() + 1));
}

pub struct Fast {
    app: Arc<App>,
    compression: CompressionRegistry,
    /// What the router advertises in (grpc-)accept-encoding.
    accept: HeaderValue,
    /// Answers at least this big are compressed when the client accepts it.
    compress_min: usize,
    rpcs: [&'static Rpc; 8],
}

impl Fast {
    pub fn new(app: Arc<App>) -> Arc<Fast> {
        let compression = CompressionRegistry::default();
        let accept = HeaderValue::from_str(compression.accept_encoding_header()).expect("accept-encoding");
        let rpc = |m: Method8| crate::metrics::rpc(m.rpc()).expect("a Graph method's metrics");
        let compress_min = app.cfg.compress_min_bytes;
        Arc::new(Fast {
            app,
            compression,
            accept,
            compress_min,
            rpcs: [
                Method8::Has,
                Method8::Relationships,
                Method8::BlockPairs,
                Method8::ListOut,
                Method8::ListIn,
                Method8::Counts,
                Method8::Intersect,
                Method8::Filter,
            ]
            .map(rpc),
        })
    }

    /// The method and framing of a request the fast path may answer.
    pub fn classify<B>(&self, req: &Request<B>) -> Option<(Method8, Wire)> {
        if req.method() != Method::POST {
            return None;
        }
        let m = Method8::of(req.uri().path())?;
        let h = req.headers();
        let wire = match h.get(CONTENT_TYPE)?.as_bytes() {
            b"application/proto" => Wire::Connect,
            b"application/grpc" | b"application/grpc+proto" => Wire::Grpc,
            _ => return None,
        };
        if h.contains_key(AUTHORIZATION) {
            return None;
        }
        let plain = match wire {
            Wire::Connect => {
                !h.contains_key(CONTENT_ENCODING) && h.get(&CONNECT_VERSION).is_none_or(|v| v.as_bytes() == b"1")
            }
            Wire::Grpc => !h.contains_key(&GRPC_ENCODING),
        };
        // a draining listener closes HTTP/1 connections, as the router's layer does
        // (HTTP/2 ones get their GOAWAY at the stop): those go to the router
        let closing = req.version() < Version::HTTP_2 && self.app.drain.draining();
        (plain && !closing).then_some((m, wire))
    }

    /// Answers a request [`Fast::classify`] took, or hands it to `router`.
    pub async fn serve<S>(self: Arc<Self>, m: Method8, wire: Wire, req: Request<Body>, router: S) -> Response<Body>
    where
        S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>,
    {
        marco_core::read::mark_async_thread();
        let t = Instant::now();
        let (parts, body) = req.into_parts();
        let deadline = timeout(&parts.headers, wire).and_then(|d| t.checked_add(d));
        let body = match read_body(body, deadline).await {
            Read::Whole(b) => b,
            Read::Rest(rest) => return pass(router, Request::from_parts(parts, rest)).await,
            Read::Late => {
                // the router answers a body that outlasts the deadline so, before any read
                let res = ConnectError::deadline_exceeded("request timeout").into_http_response(&parts.headers);
                let res = res.map(Body::new);
                let rpc = self.rpcs[m as usize];
                rpc.seconds("fast").observe(t.elapsed().as_secs_f64());
                if let Some(status) = crate::metrics::failed(&res) {
                    rpc.error(status.as_str());
                }
                return self.sent(parts.version, res);
            }
        };
        let msg = match wire {
            Wire::Connect => Some(body.clone()),
            Wire::Grpc => unframe(&body),
        };
        let answered = match msg {
            Some(msg) if self.app.is_ready() => self.answer(m, wire, &parts.headers, msg, t, deadline).await,
            _ => None,
        };
        match answered {
            Some(res) => self.sent(parts.version, res),
            None => pass(router, Request::from_parts(parts, Body::from(body))).await,
        }
    }

    /// A fast answer on its way out: on HTTP/1 it closes the connection if
    /// the drain began while it was read, as the router's layer would.
    fn sent(&self, version: Version, mut res: Response<Body>) -> Response<Body> {
        served();
        if version < Version::HTTP_2 && self.app.drain.draining() {
            res.headers_mut().insert(http::header::CONNECTION, HeaderValue::from_static("close"));
        }
        res
    }

    async fn answer(
        &self,
        m: Method8,
        wire: Wire,
        headers: &HeaderMap,
        msg: Bytes,
        t: Instant,
        deadline: Option<Instant>,
    ) -> Option<Response<Body>> {
        let (q, g) = self.prepare(m, msg)?;
        let rpc = self.rpcs[m as usize];
        let (r, path) = match self.first(&*q, g, rpc) {
            Ok(r) => (r, "fast"),
            Err(miss) => (self.pool(q, miss, rpc, deadline).await, "pool"),
        };
        let res = match r {
            Ok(msg) => self.respond(wire, headers, msg),
            Err(e) => e.into_http_response(headers).map(Body::new),
        };
        rpc.seconds(path).observe(t.elapsed().as_secs_f64());
        if let Some(status) = crate::metrics::failed(&res) {
            rpc.error(status.as_str());
        }
        Some(res)
    }

    pub fn app(&self) -> &Arc<App> {
        &self.app
    }

    /// Method `m`'s handles.
    pub fn rpc(&self, m: Method8) -> &'static Rpc {
        self.rpcs[m as usize]
    }

    /// The query `msg` asks for, its names resolved on the published copy,
    /// which comes back to run the first pass on; None for the router.
    pub fn prepare(&self, m: Method8, msg: Bytes) -> Option<(Arc<dyn Answer>, Published)> {
        use self::answer as a;
        let app = &self.app;
        let g = app.graph();
        let q: Arc<dyn Answer> = match m {
            Method8::Has => Arc::new(a::Has::new(&g, msg)?),
            Method8::Relationships => Arc::new(a::Relationships::new(app, &g, msg)?),
            Method8::BlockPairs => Arc::new(a::BlockPairs::new(app, &g, msg)?),
            Method8::ListOut => Arc::new(a::ListOut::new(&g, msg)?),
            Method8::ListIn => Arc::new(a::ListIn::new(&g, msg)?),
            Method8::Counts => Arc::new(a::Counts::new(&g, msg)?),
            Method8::Intersect => Arc::new(a::Intersect::new(&g, msg)?),
            Method8::Filter => Arc::new(a::Filter::new(app, &g, msg)?),
        };
        Some((q, g))
    }

    /// `q`'s first pass on this worker, as graph_svc::run's: the answer, or
    /// what it missed for [`Fast::pool`].
    pub fn first(
        &self,
        q: &dyn Answer,
        g: Published,
        rpc: &'static Rpc,
    ) -> Result<Result<Vec<u8>, ConnectError>, Misses> {
        let r = self.app.engine.pass(&mut Hold::none().source(Source::Request), |cx| q.answer(&g, cx))?;
        crate::graph_svc::observe(rpc.name, 0, 0);
        Ok(r)
    }

    /// `q`'s passes on the miss pool after a first that missed, within the
    /// request's deadline.
    pub async fn pool(
        &self,
        q: Arc<dyn Answer>,
        miss: Misses,
        rpc: &'static Rpc,
        deadline: Option<Instant>,
    ) -> Result<Vec<u8>, ConnectError> {
        let remaining = deadline.map(|d| d.saturating_duration_since(Instant::now()));
        let f = move |g: &marco_core::Graph, cx: &marco_core::read::ReadCx<'_>| q.answer(g, cx);
        let pool = crate::graph_svc::on_pool(&self.app, remaining, rpc.name, false, Some(miss), f);
        let r = match deadline {
            Some(d) => match tokio::time::timeout_at(d.into(), pool).await {
                Ok(r) => r,
                Err(_) => Err(ConnectError::deadline_exceeded("request timeout")),
            },
            None => pool.await,
        };
        r.and_then(|r| r)
    }

    /// Message `out` (after [`HEAD`] bytes) as the router sends it: Connect's
    /// body, or gRPC's frame, compressed as it would compress it. `accept`
    /// is the request's accept-encoding (gRPC: grpc-accept-encoding).
    pub fn encode(&self, wire: Wire, accept: Option<&str>, mut out: Vec<u8>) -> Encoded {
        let n = out.len() - HEAD;
        let enc = self.compression.negotiate_encoding(accept, None);
        match wire {
            Wire::Connect => {
                let msg = Bytes::from(out).slice(HEAD..);
                match enc.filter(|_| n >= self.compress_min) {
                    Some(e) => match self.compression.compress(e, &msg) {
                        Ok(c) => Encoded { body: c, encoding: Some(e) },
                        Err(_) => Encoded { body: msg, encoding: None },
                    },
                    None => Encoded { body: msg, encoding: None },
                }
            }
            Wire::Grpc => {
                let framed = enc.filter(|_| n >= self.compress_min).and_then(|e| {
                    self.compression.compress(e, &out[HEAD..]).ok().map(|c| {
                        let mut f = BytesMut::with_capacity(HEAD + c.len());
                        f.extend_from_slice(&[1]);
                        f.extend_from_slice(&(c.len() as u32).to_be_bytes());
                        f.extend_from_slice(&c);
                        f.freeze()
                    })
                });
                let body = framed.unwrap_or_else(|| {
                    out[0] = 0;
                    out[1..HEAD].copy_from_slice(&(n as u32).to_be_bytes());
                    Bytes::from(out)
                });
                // gRPC names the encoding it negotiated, compressed or not
                Encoded { body, encoding: enc }
            }
        }
    }

    /// What the router advertises in (grpc-)accept-encoding.
    pub fn accept_encoding(&self) -> &HeaderValue {
        &self.accept
    }

    /// The response the router writes for message `out` (after [`HEAD`]
    /// bytes).
    fn respond(&self, wire: Wire, headers: &HeaderMap, out: Vec<u8>) -> Response<Body> {
        let accept = |h: &HeaderName| headers.get(h).and_then(|v| v.to_str().ok());
        let mut res = Response::new(Body::empty());
        *res.status_mut() = StatusCode::OK;
        let h = res.headers_mut();
        let body = match wire {
            Wire::Connect => {
                h.insert(CONTENT_TYPE, HeaderValue::from_static("application/proto"));
                let e = self.encode(wire, accept(&ACCEPT_ENCODING), out);
                if let Some(enc) = e.encoding {
                    h.insert(CONTENT_ENCODING, HeaderValue::from_static(enc));
                }
                if !self.accept.is_empty() {
                    h.insert(ACCEPT_ENCODING, self.accept.clone());
                }
                Once { data: Some(e.body), trailers: None }
            }
            Wire::Grpc => {
                h.insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc+proto"));
                let e = self.encode(wire, accept(&GRPC_ACCEPT_ENCODING), out);
                if let Some(enc) = e.encoding {
                    h.insert(&GRPC_ENCODING, HeaderValue::from_static(enc));
                }
                if !self.accept.is_empty() {
                    h.insert(&GRPC_ACCEPT_ENCODING, self.accept.clone());
                }
                let mut trailers = HeaderMap::with_capacity(1);
                trailers.insert(&GRPC_STATUS, HeaderValue::from_static("0"));
                Once { data: Some(e.body), trailers: Some(trailers) }
            }
        };
        *res.body_mut() = Body::new(body);
        res
    }
}

/// The published copy of the graph a request's names were resolved on.
pub type Published = arc_swap::Guard<Arc<marco_core::Graph>>;

/// An answer's body as it goes out, and its encoding header: Connect's
/// content-encoding when compressed, gRPC's grpc-encoding when negotiated.
pub struct Encoded {
    pub body: Bytes,
    pub encoding: Option<&'static str>,
}

/// The request's deadline as the router reads it: `connect-timeout-ms`, or
/// `grpc-timeout`'s digits and unit.
pub(crate) fn timeout(h: &HeaderMap, wire: Wire) -> Option<Duration> {
    let s = match wire {
        Wire::Connect => h.get("connect-timeout-ms"),
        Wire::Grpc => h.get("grpc-timeout"),
    }?
    .to_str()
    .ok()?;
    match wire {
        Wire::Connect => {
            if s.is_empty() || s.len() > 10 {
                return None;
            }
            Some(Duration::from_millis(s.parse().ok()?))
        }
        Wire::Grpc => {
            if s.is_empty() || !s.is_ascii() {
                return None;
            }
            let (digits, unit) = s.split_at(s.len() - 1);
            if digits.is_empty() || digits.len() > 8 {
                return None;
            }
            let v: u64 = digits.parse().ok()?;
            match unit {
                "H" => v.checked_mul(3600).map(Duration::from_secs),
                "M" => v.checked_mul(60).map(Duration::from_secs),
                "S" => Some(Duration::from_secs(v)),
                "m" => Some(Duration::from_millis(v)),
                "u" => Some(Duration::from_micros(v)),
                "n" => Some(Duration::from_nanos(v)),
                _ => None,
            }
        }
    }
}

/// A gRPC request's one uncompressed message, or None for the router.
pub(crate) fn unframe(body: &Bytes) -> Option<Bytes> {
    let (head, rest) = body.split_at_checked(HEAD)?;
    let n = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
    (head[0] == 0 && n == rest.len()).then(|| body.slice(HEAD..))
}

enum Read {
    Whole(Bytes),
    /// What was read and then the rest, for the router: past [`MAX_BODY`],
    /// at trailers or an error.
    Rest(Body),
    /// The deadline passed before the body's end.
    Late,
}

async fn read_body(mut body: Body, deadline: Option<Instant>) -> Read {
    let mut got: Option<Bytes> = None;
    let mut more: Option<BytesMut> = None;
    let have = |got: &Option<Bytes>, more: &Option<BytesMut>| match more {
        Some(m) => m.len(),
        None => got.as_ref().map_or(0, Bytes::len),
    };
    let taken = |got: Option<Bytes>, more: Option<BytesMut>| match more {
        Some(m) => m.freeze(),
        None => got.unwrap_or_default(),
    };
    loop {
        let frame = match body.frame().now_or_never() {
            Some(f) => f,
            None => match deadline {
                Some(d) => match tokio::time::timeout_at(d.into(), body.frame()).await {
                    Ok(f) => f,
                    Err(_) => return Read::Late,
                },
                None => body.frame().await,
            },
        };
        match frame {
            None => return Read::Whole(taken(got, more)),
            Some(Ok(f)) => match f.into_data() {
                Ok(d) => {
                    if have(&got, &more) + d.len() > MAX_BODY {
                        let mut all = BytesMut::from(taken(got, more));
                        all.extend_from_slice(&d);
                        return Read::Rest(Body::new(Replay::new(all.freeze(), None, body)));
                    }
                    match (&mut got, &mut more) {
                        (None, _) => got = Some(d),
                        (Some(g), None) => {
                            let mut m = BytesMut::with_capacity(g.len() + d.len());
                            m.extend_from_slice(g);
                            m.extend_from_slice(&d);
                            more = Some(m);
                        }
                        (Some(_), Some(m)) => m.extend_from_slice(&d),
                    }
                }
                Err(f) => {
                    let trailers = f.into_trailers().ok();
                    return Read::Rest(Body::new(Replay::new(taken(got, more), trailers, body)));
                }
            },
            Some(Err(e)) => {
                return Read::Rest(Body::new(Replay {
                    data: Some(taken(got, more)),
                    trailers: None,
                    rest: Err(Some(e)),
                }))
            }
        }
    }
}

async fn pass<S>(router: S, req: Request<Body>) -> Response<Body>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>,
{
    match router.oneshot(req).await {
        Ok(r) => r,
        Err(e) => match e {},
    }
}

/// A body of one data frame and maybe trailers. No size hint, as the
/// router's bodies give none; no frame for empty data, as HTTP/2 clients
/// take a run of empty frames for a flood and close the connection.
struct Once {
    data: Option<Bytes>,
    trailers: Option<HeaderMap>,
}

impl http_body::Body for Once {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let me = self.get_mut();
        if let Some(d) = me.data.take().filter(|d| !d.is_empty()) {
            return Poll::Ready(Some(Ok(Frame::data(d))));
        }
        Poll::Ready(me.trailers.take().map(|t| Ok(Frame::trailers(t))))
    }
}

/// What the fast path read of a body, then the rest of it.
struct Replay {
    data: Option<Bytes>,
    trailers: Option<HeaderMap>,
    rest: Result<Body, Option<axum::Error>>,
}

impl Replay {
    fn new(data: Bytes, trailers: Option<HeaderMap>, rest: Body) -> Replay {
        let rest = if trailers.is_some() { Ok(Body::empty()) } else { Ok(rest) };
        Replay { data: Some(data).filter(|d| !d.is_empty()), trailers, rest }
    }
}

impl http_body::Body for Replay {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let me = self.get_mut();
        if let Some(d) = me.data.take() {
            return Poll::Ready(Some(Ok(Frame::data(d))));
        }
        if let Some(t) = me.trailers.take() {
            return Poll::Ready(Some(Ok(Frame::trailers(t))));
        }
        match &mut me.rest {
            Ok(b) => Pin::new(b).poll_frame(cx),
            Err(e) => Poll::Ready(e.take().map(Err)),
        }
    }
}

// ------------------------------------------------------------ the service

/// A connection's service: the fast path in front of `inner` (the router).
#[derive(Clone)]
pub struct FastSvc<S> {
    inner: S,
    fast: Arc<Fast>,
}

impl<S> FastSvc<S> {
    pub fn new(fast: Arc<Fast>, inner: S) -> FastSvc<S> {
        FastSvc { inner, fast }
    }
}

type BoxFut = Pin<Box<dyn Future<Output = Result<Response<Body>, Infallible>> + Send>>;

impl<S> Service<Request<Body>> for FastSvc<S>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = BoxFut;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<Body>) -> BoxFut {
        match self.fast.classify(&req) {
            None => Box::pin(self.inner.call(req)),
            Some((m, wire)) => {
                let (fast, inner) = (self.fast.clone(), self.inner.clone());
                Box::pin(async move { Ok(fast.serve(m, wire, req, inner).await) })
            }
        }
    }
}

/// `router`'s make-service with the caller's [`Peer`] (as
/// `into_make_service_with_connect_info` gives it) and the fast path in
/// front.
#[derive(Clone)]
pub struct MakeFast {
    router: axum::Router,
    fast: Arc<Fast>,
}

impl MakeFast {
    pub fn new(fast: Arc<Fast>, router: axum::Router) -> MakeFast {
        MakeFast { router, fast }
    }

    pub fn parts(&self) -> (Arc<Fast>, axum::Router) {
        (self.fast.clone(), self.router.clone())
    }
}

type WithPeer = axum::middleware::AddExtension<axum::Router, ConnectInfo<Peer>>;

impl<'a, L> Service<IncomingStream<'a, L>> for MakeFast
where
    L: axum::serve::Listener,
    Peer: Connected<IncomingStream<'a, L>>,
{
    type Response = FastSvc<WithPeer>;
    type Error = Infallible;
    type Future = std::future::Ready<Result<FastSvc<WithPeer>, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, s: IncomingStream<'a, L>) -> Self::Future {
        let peer = ConnectInfo(Peer::connect_info(s));
        let inner = axum::Extension(peer).layer(self.router.clone());
        std::future::ready(Ok(FastSvc::new(self.fast.clone(), inner)))
    }
}
