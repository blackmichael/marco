//! One HTTP/2 connection (h2c, prior knowledge), served by one task: each
//! turn reads what the socket has, handles every frame in it, and writes
//! everything that's ready in one write. The fast path's requests are
//! answered inline, with no task, channel or HeaderMap of their own; a miss
//! goes to the miss pool on a task. Every other request becomes an
//! http::Request for the router on its own task, its body and its answer
//! carried by channels.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::ConnectInfo;
use bytes::{Bytes, BytesMut};
use connectrpc::ConnectError;
use http::{HeaderMap, HeaderValue, Request, Response};
use http_body::Frame as BodyFrame;
use http_body_util::BodyExt;
use rustc_hash::FxHashMap;
use tokio::io::Interest;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tower::ServiceExt;

use super::frame::{self as f, Code, Error as FrameError, Frame};
use super::hpack::{self, Classify, Decoder, Encoder};
use crate::fast::{Fast, Method8, Wire};
use crate::metrics::Rpc;
use crate::peer::Peer;

/// What a connection allows its client.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_streams: u32,
    /// SETTINGS_MAX_HEADER_LIST_SIZE, and the most a header block (HEADERS
    /// and its CONTINUATIONs) may be on the wire.
    pub max_header_list: usize,
    /// A request body the fast path holds whole; past it the request goes
    /// to the router, streamed.
    pub max_body: usize,
    /// Output queued past this stops the reads until the client takes it.
    pub max_queued: usize,
    /// Each stream's receive window (SETTINGS_INITIAL_WINDOW_SIZE), and the
    /// connection's.
    pub stream_window: u32,
    pub conn_window: u32,
    /// How long the client has to send its preface and to acknowledge
    /// this end's settings.
    pub handshake: Duration,
    /// Stream resets, the client's and this end's, a connection may run to
    /// in [`RESET_WINDOW`] before it's closed with ENHANCE_YOUR_CALM (the
    /// rapid-reset attacks).
    pub max_resets: u32,
}

pub const RESET_WINDOW: Duration = Duration::from_secs(10);

/// A router answer's body the connection holds unsent, at most, per stream:
/// the task reading it waits past this for the client to take some.
pub const RESPONSE_CREDIT: usize = 256 << 10;

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            max_streams: 256,
            max_header_list: 16 << 10,
            max_body: crate::fast::MAX_BODY,
            max_queued: 4 << 20,
            stream_window: 1 << 20,
            conn_window: 16 << 20,
            handshake: Duration::from_secs(10),
            max_resets: 1000,
        }
    }
}

#[cfg(test)]
thread_local! {
    /// The unit tests' hook: the inline path panics on this thread.
    static INLINE_PANIC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Fast requests whose lists run past this go to the router on a task, so
/// a long read doesn't hold the connection's other streams.
pub const INLINE_LIST: usize = 8 << 10;

// ------------------------------------------------------------ headers

/// A header as the connection reads it, worked out once per table entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    MethodPost,
    MethodOther,
    Path(Option<Method8>),
    Scheme,
    Authority,
    /// A pseudo-header requests don't have.
    BadPseudo,
    ContentType(Option<Wire>),
    Authorization,
    ContentEncoding,
    GrpcEncoding,
    ConnectVersion(bool),
    Te(bool),
    AcceptEncoding,
    GrpcAcceptEncoding,
    ConnectTimeout,
    GrpcTimeout,
    ContentLength,
    /// Connection-specific, or not lower case: a malformed request (§8.2).
    Malformed,
    Other,
}

impl Classify for Class {
    fn classify(name: &[u8], value: &[u8]) -> Class {
        match name {
            b":method" if value == b"POST" => Class::MethodPost,
            b":method" => Class::MethodOther,
            b":path" => Class::Path(std::str::from_utf8(value).ok().and_then(Method8::of)),
            b":scheme" => Class::Scheme,
            b":authority" => Class::Authority,
            n if n.first() == Some(&b':') => Class::BadPseudo,
            b"content-type" => Class::ContentType(match value {
                b"application/proto" => Some(Wire::Connect),
                b"application/grpc" | b"application/grpc+proto" => Some(Wire::Grpc),
                _ => None,
            }),
            b"authorization" => Class::Authorization,
            b"content-encoding" => Class::ContentEncoding,
            b"grpc-encoding" => Class::GrpcEncoding,
            b"connect-protocol-version" => Class::ConnectVersion(value == b"1"),
            b"te" => Class::Te(value == b"trailers"),
            b"accept-encoding" => Class::AcceptEncoding,
            b"grpc-accept-encoding" => Class::GrpcAcceptEncoding,
            b"connect-timeout-ms" => Class::ConnectTimeout,
            b"grpc-timeout" => Class::GrpcTimeout,
            b"content-length" => Class::ContentLength,
            b"connection" | b"keep-alive" | b"proxy-connection" | b"transfer-encoding" | b"upgrade" => Class::Malformed,
            n if n.iter().any(|c| c.is_ascii_uppercase()) || n.is_empty() => Class::Malformed,
            _ => Class::Other,
        }
    }
}

/// A request's header block, read: what the fast path asks of it, and every
/// field's bytes in one arena for a request the router gets.
#[derive(Default)]
struct Head {
    post: bool,
    method: Option<(u32, u32)>,
    path: Option<(u32, u32)>,
    fast: Option<Method8>,
    scheme: bool,
    authority: Option<(u32, u32)>,
    wire: Option<Wire>,
    /// Anything that keeps the request off the fast path.
    slow: bool,
    malformed: bool,
    accept: Option<(u32, u32)>,
    grpc_accept: Option<(u32, u32)>,
    connect_timeout: Option<(u32, u32)>,
    grpc_timeout: Option<(u32, u32)>,
    content_length: Option<u64>,
    regular: bool,
    /// Any pseudo-header: trailers can't have one (§8.1).
    pseudo: bool,
    arena: Vec<u8>,
    /// (name, value) spans of the regular fields, for the router.
    fields: Vec<((u32, u32), (u32, u32))>,
}

impl Head {
    fn span(&mut self, b: &[u8]) -> (u32, u32) {
        let at = self.arena.len() as u32;
        self.arena.extend_from_slice(b);
        (at, b.len() as u32)
    }

    fn get(&self, s: (u32, u32)) -> &[u8] {
        &self.arena[s.0 as usize..(s.0 + s.1) as usize]
    }

    fn str(&self, s: Option<(u32, u32)>) -> Option<&str> {
        s.and_then(|s| std::str::from_utf8(self.get(s)).ok())
    }

    fn field(&mut self, name: &[u8], value: &[u8], class: Class) {
        let pseudo = name.first() == Some(&b':');
        if pseudo && self.regular {
            self.malformed = true;
        }
        self.pseudo |= pseudo;
        let once = |slot: &mut Option<(u32, u32)>, s: (u32, u32), bad: &mut bool| {
            if slot.replace(s).is_some() {
                *bad = true;
            }
        };
        match class {
            Class::MethodPost | Class::MethodOther => {
                self.post = class == Class::MethodPost;
                let s = self.span(value);
                once(&mut self.method, s, &mut self.malformed);
            }
            Class::Path(m) => {
                self.malformed |= !value.starts_with(b"/");
                self.fast = m;
                let s = self.span(value);
                once(&mut self.path, s, &mut self.malformed);
            }
            Class::Scheme => {
                if self.scheme {
                    self.malformed = true;
                }
                self.scheme = true;
            }
            Class::Authority => {
                let s = self.span(value);
                once(&mut self.authority, s, &mut self.malformed);
            }
            Class::BadPseudo | Class::Malformed => self.malformed = true,
            Class::Te(ok) => self.malformed |= !ok,
            _ => {}
        }
        if pseudo {
            return;
        }
        self.regular = true;
        match class {
            Class::ContentType(w) => {
                // a second content-type is the router's to judge
                self.slow |= self.wire.is_some();
                self.wire = w;
            }
            Class::Authorization | Class::ContentEncoding | Class::GrpcEncoding => self.slow = true,
            Class::ConnectVersion(ok) => self.slow |= !ok,
            _ => {}
        }
        let (n, v) = (self.span(name), self.span(value));
        match class {
            Class::AcceptEncoding if self.accept.is_none() => self.accept = Some(v),
            Class::GrpcAcceptEncoding if self.grpc_accept.is_none() => self.grpc_accept = Some(v),
            Class::ConnectTimeout if self.connect_timeout.is_none() => self.connect_timeout = Some(v),
            Class::GrpcTimeout if self.grpc_timeout.is_none() => self.grpc_timeout = Some(v),
            Class::ContentLength => match std::str::from_utf8(value).ok().and_then(|x| x.parse().ok()) {
                Some(l) if self.content_length.is_none_or(|c| c == l) => self.content_length = Some(l),
                _ => self.malformed = true,
            },
            _ => {}
        }
        self.fields.push((n, v));
    }

    /// The fast path's method and framing, if the request is one it answers.
    fn fast(&self) -> Option<(Method8, Wire)> {
        if self.slow || !self.post {
            return None;
        }
        Some((self.fast?, self.wire?))
    }

    fn deadline(&self, wire: Wire, t: Instant) -> Option<Instant> {
        let s = match wire {
            Wire::Connect => self.str(self.connect_timeout)?,
            Wire::Grpc => self.str(self.grpc_timeout)?,
        };
        let mut h = HeaderMap::with_capacity(1);
        let name = match wire {
            Wire::Connect => "connect-timeout-ms",
            Wire::Grpc => "grpc-timeout",
        };
        h.insert(name, HeaderValue::from_str(s).ok()?);
        crate::fast::timeout(&h, wire).and_then(|d| t.checked_add(d))
    }

    /// The headers as the router gets them.
    fn header_map(&self) -> HeaderMap {
        let mut h = HeaderMap::with_capacity(self.fields.len());
        for &(n, v) in &self.fields {
            if let (Ok(n), Ok(v)) = (http::HeaderName::from_bytes(self.get(n)), HeaderValue::from_bytes(self.get(v))) {
                h.append(n, v);
            }
        }
        h
    }
}

// ------------------------------------------------------------ streams

/// What tasks tell the connection about their streams.
enum Event {
    /// A fast request's answer from the miss pool.
    Answer {
        stream: u32,
        r: Result<Vec<u8>, ConnectError>,
        rpc: &'static Rpc,
        wire: Wire,
        accept: Option<String>,
        t: Instant,
    },
    /// The router's answer: its head, then its body's frames, then End.
    Head {
        stream: u32,
        parts: http::response::Parts,
    },
    Data {
        stream: u32,
        data: Bytes,
    },
    Trailers {
        stream: u32,
        trailers: HeaderMap,
    },
    End {
        stream: u32,
    },
    /// The router read this much of a request body: the client may send more.
    Released {
        stream: u32,
        n: u32,
    },
    /// The router dropped the request's body: whatever comes is let go.
    Dropped {
        stream: u32,
    },
    /// The task answering the stream ended without an answer (a panic).
    Abort {
        stream: u32,
    },
}

/// Tells the connection when a task answering `stream` ends without
/// finishing, by a panic or anything else.
struct Finish {
    tx: mpsc::UnboundedSender<Event>,
    stream: u32,
    done: bool,
}

impl Drop for Finish {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.tx.send(Event::Abort { stream: self.stream });
        }
    }
}

/// A stream's request side.
enum Recv {
    /// Held whole for the fast path until its END_STREAM.
    Inline { head: Box<Head>, body: BytesMut, deadline: Option<Instant> },
    /// Streamed to the router's task.
    Router { tx: mpsc::UnboundedSender<Result<BodyFrame<Bytes>, axum::Error>> },
    /// The router dropped the body: what's left is read and let go.
    Discard,
    /// The request is all here.
    Done,
}

/// A header block as it waits its turn: encoded only when it's written, so
/// the blocks reach the wire in the order the client's table sees them.
enum Fields {
    /// A fast answer's head: its framing, and its encoding header.
    Fast {
        wire: Wire,
        encoding: Option<&'static str>,
    },
    /// gRPC's success trailer.
    GrpcOk,
    /// The router's head.
    Head {
        status: http::StatusCode,
        headers: HeaderMap,
    },
    Trailers(HeaderMap),
}

/// Output a stream has queued, in order: header blocks go when their turn
/// comes, data as the windows allow.
enum Out {
    Headers { fields: Fields, end: bool },
    Data { data: Bytes, end: bool },
}

struct Stream {
    recv: Recv,
    /// Request bytes received, against the request's content-length.
    received: u64,
    length: Option<u64>,
    recv_window: i64,
    send_window: i64,
    out: VecDeque<Out>,
    /// The response has ended (END_STREAM queued).
    sent_end: bool,
    task: Option<tokio::task::AbortHandle>,
    /// Request bytes handed to the router and not yet read: the connection's
    /// window waits on them, and gets them back when the stream goes.
    routed: u32,
    /// In the connection's ready queue.
    queued: bool,
    /// The response has begun: its head is queued or out.
    answered: bool,
    /// For a router answer: the room its body's task may fill.
    credit: Option<Arc<tokio::sync::Semaphore>>,
}

impl Drop for Stream {
    fn drop(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
        }
    }
}

// ------------------------------------------------------------ the connection

struct Conn {
    fast: Arc<Fast>,
    router: axum::Router,
    peer: Peer,
    lim: Limits,
    dec: Decoder<Class>,
    enc: Encoder,
    streams: FxHashMap<u32, Stream>,
    /// Streams with output waiting on a window, in arrival order.
    ready: VecDeque<u32>,
    last_stream: u32,
    /// The client's settings this end sends by.
    max_frame: u32,
    initial_window: i64,
    send_window: i64,
    /// Received bytes not yet given back with a WINDOW_UPDATE.
    unreleased: u32,
    recv_window: i64,
    /// A HEADERS block still waiting for its CONTINUATIONs: (stream, end_stream, block).
    partial: Option<(u32, bool, Vec<u8>)>,
    wbuf: Vec<u8>,
    settings_sent: Option<Instant>,
    goaway: bool,
    closing: bool,
    tx: mpsc::UnboundedSender<Event>,
    /// Resets in the current [`RESET_WINDOW`]: (when it began, how many).
    resets: (Instant, u32),
    /// Streams this end reset lately: frames still in flight on them are let go.
    reset_lately: VecDeque<u32>,
}

/// Serves one connection whose preface (`prefix`, read already) said
/// HTTP/2, until it closes, fails, or the drain's `stop` closes it.
pub async fn serve(
    io: TcpStream,
    prefix: Vec<u8>,
    peer: Peer,
    fast: Arc<Fast>,
    router: axum::Router,
    lim: Limits,
    mut stop: impl std::future::Future<Output = ()> + Unpin,
) {
    let (mut c, mut rx) = Conn::new(fast, router, peer, lim);
    let mut rbuf = BytesMut::with_capacity(64 << 10);
    rbuf.extend_from_slice(&prefix);
    let mut preface = false;
    let mut stopped = false;
    let started = Instant::now();
    loop {
        // everything read so far
        if !preface && rbuf.len() >= f::PREFACE.len() {
            if &rbuf[..f::PREFACE.len()] != f::PREFACE {
                return;
            }
            let _ = rbuf.split_to(f::PREFACE.len());
            preface = true;
        }
        if preface && !c.closing {
            let used = c.frames(&rbuf);
            let _ = rbuf.split_to(used);
        }
        c.flush_streams();
        if c.closing && c.wbuf.is_empty() {
            return;
        }
        if c.goaway && c.streams.is_empty() && c.wbuf.is_empty() && c.partial.is_none() {
            return;
        }
        let want_read = !c.closing && c.wbuf.len() < c.lim.max_queued;
        let interest = match (want_read, !c.wbuf.is_empty()) {
            (true, true) => Interest::READABLE | Interest::WRITABLE,
            (true, false) => Interest::READABLE,
            (false, true) => Interest::WRITABLE,
            (false, false) => Interest::READABLE,
        };
        let handshake =
            if !preface { Some(started + c.lim.handshake) } else { c.settings_sent.map(|t| t + c.lim.handshake) };
        let deadline = c.next_deadline().into_iter().chain(handshake).min();
        let sleep = async {
            match deadline {
                Some(d) => tokio::time::sleep_until(d.into()).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            r = io.ready(interest) => {
                let Ok(r) = r else { return };
                if r.is_readable() && want_read {
                    rbuf.reserve(32 << 10);
                    match io.try_read_buf(&mut rbuf) {
                        Ok(0) => return,
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                        Err(_) => return,
                    }
                }
                if r.is_writable() && !c.wbuf.is_empty() {
                    match io.try_write(&c.wbuf) {
                        Ok(n) => {
                            c.wbuf.drain(..n);
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                        Err(_) => return,
                    }
                }
            }
            Some(ev) = rx.recv() => {
                c.event(ev);
                while let Ok(ev) = rx.try_recv() {
                    c.event(ev);
                }
            }
            _ = &mut stop, if !stopped => {
                stopped = true;
                c.start_goaway(Code::NoError);
            }
            _ = sleep => {
                let now = Instant::now();
                if !preface && now >= started + c.lim.handshake {
                    return;
                }
                if c.settings_sent.is_some_and(|t| now >= t + c.lim.handshake) {
                    c.fail(Code::SettingsTimeout);
                }
                c.expire(now);
            }
        }
        // write what's ready before reading more: one write a turn
        if !c.wbuf.is_empty() {
            match io.try_write(&c.wbuf) {
                Ok(n) => {
                    c.wbuf.drain(..n);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(_) => return,
            }
        }
    }
}

impl Conn {
    fn new(fast: Arc<Fast>, router: axum::Router, peer: Peer, lim: Limits) -> (Conn, mpsc::UnboundedReceiver<Event>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut c = Conn {
            fast,
            router,
            peer,
            lim,
            dec: Decoder::new(4096),
            enc: Encoder::default(),
            streams: FxHashMap::default(),
            ready: VecDeque::new(),
            last_stream: 0,
            max_frame: f::MIN_MAX_FRAME,
            initial_window: 65_535,
            send_window: 65_535,
            unreleased: 0,
            recv_window: lim.conn_window as i64,
            partial: None,
            wbuf: Vec::with_capacity(64 << 10),
            settings_sent: Some(Instant::now()),
            goaway: false,
            closing: false,
            tx,
            resets: (Instant::now(), 0),
            reset_lately: VecDeque::new(),
        };
        f::put_settings(
            &mut c.wbuf,
            &[
                (f::SETTINGS_MAX_CONCURRENT_STREAMS, lim.max_streams),
                (f::SETTINGS_INITIAL_WINDOW_SIZE, lim.stream_window),
                (f::SETTINGS_MAX_HEADER_LIST_SIZE, lim.max_header_list as u32),
            ],
        );
        if lim.conn_window > 65_535 {
            f::put_window_update(&mut c.wbuf, 0, lim.conn_window - 65_535);
        }
        (c, rx)
    }

    /// Puts `id` on the ready queue, once.
    fn wake(&mut self, id: u32) {
        if let Some(s) = self.streams.get_mut(&id) {
            if !s.queued {
                s.queued = true;
                self.ready.push_back(id);
            }
        }
    }

    fn wake_all(&mut self) {
        let ids: Vec<u32> =
            self.streams.iter().filter(|(_, s)| !s.queued && !s.out.is_empty()).map(|(&id, _)| id).collect();
        for id in ids {
            self.wake(id);
        }
    }

    /// Takes a stream out: what it held of the connection's window comes
    /// back, and a router reading its body sees it end in an error.
    fn remove(&mut self, id: u32) -> Option<Stream> {
        let s = self.streams.remove(&id)?;
        if let Recv::Router { tx } = &s.recv {
            let _ = tx.send(Err(axum::Error::new("the stream was reset")));
        }
        if s.routed > 0 {
            self.release(s.routed);
        }
        Some(s)
    }

    /// Counts a reset against the connection's budget: a client's reset of
    /// a stream it gave no time to answer, or this end's reset of a stream
    /// the client broke. Past the budget the connection takes no new streams
    /// and closes once the open ones finish.
    fn count_reset(&mut self) {
        let now = Instant::now();
        if now.duration_since(self.resets.0) > RESET_WINDOW {
            self.resets = (now, 0);
        }
        self.resets.1 += 1;
        if self.resets.1 > self.lim.max_resets {
            self.start_goaway(Code::EnhanceYourCalm);
        }
    }

    fn reset_lately(&self, id: u32) -> bool {
        self.reset_lately.contains(&id)
    }

    /// Handles every whole frame in `b`; returns the bytes it used.
    fn frames(&mut self, b: &[u8]) -> usize {
        let mut at = 0;
        while let Some(h) = f::head(&b[at..]) {
            if h.len > f::MIN_MAX_FRAME {
                self.fail(Code::FrameSize);
                return b.len();
            }
            let end = at + f::HEAD + h.len as usize;
            if end > b.len() {
                break;
            }
            let p = &b[at + f::HEAD..end];
            at = end;
            // nothing but CONTINUATION may come between a HEADERS and its end (§6.10)
            if self.partial.is_some() && h.kind != f::CONTINUATION {
                self.fail(Code::Protocol);
                return b.len();
            }
            match f::parse(&h, p, f::MIN_MAX_FRAME) {
                Ok(fr) => self.frame(fr),
                Err(FrameError::Conn(code)) => self.fail(code),
                Err(FrameError::Stream(s, code)) => self.reset(s, code),
            }
            if self.closing {
                return b.len();
            }
        }
        at
    }

    fn frame(&mut self, fr: Frame<'_>) {
        match fr {
            Frame::Settings { ack: true, .. } => self.settings_sent = None,
            Frame::Settings { ack: false, params } => {
                for (id, v) in f::settings(params) {
                    match id {
                        f::SETTINGS_HEADER_TABLE_SIZE => self.enc.set_max(v as usize),
                        f::SETTINGS_INITIAL_WINDOW_SIZE => {
                            let delta = v as i64 - self.initial_window;
                            self.initial_window = v as i64;
                            let mut over = false;
                            for s in self.streams.values_mut() {
                                s.send_window += delta;
                                over |= s.send_window > f::MAX_WINDOW as i64;
                            }
                            if over {
                                return self.fail(Code::FlowControl);
                            }
                        }
                        f::SETTINGS_MAX_FRAME_SIZE => self.max_frame = v,
                        _ => {}
                    }
                }
                f::put_settings_ack(&mut self.wbuf);
                self.wake_all();
            }
            Frame::Ping { ack, data } => {
                if !ack {
                    f::put_ping_ack(&mut self.wbuf, &data);
                }
            }
            Frame::GoAway { .. } => self.start_goaway(Code::NoError),
            Frame::WindowUpdate { stream: 0, increment } => {
                self.send_window += increment as i64;
                if self.send_window > f::MAX_WINDOW as i64 {
                    self.fail(Code::FlowControl);
                    return;
                }
                self.wake_all();
            }
            Frame::WindowUpdate { stream, increment } => {
                if stream > self.last_stream {
                    return self.fail(Code::Protocol);
                }
                if let Some(s) = self.streams.get_mut(&stream) {
                    s.send_window += increment as i64;
                    if s.send_window > f::MAX_WINDOW as i64 {
                        self.reset(stream, Code::FlowControl);
                        return;
                    }
                    self.wake(stream);
                }
            }
            Frame::RstStream { stream, .. } => {
                if stream > self.last_stream {
                    return self.fail(Code::Protocol);
                }
                // a cancel after the answer began is a client's deadline, not an attack
                let unanswered = self.streams.get(&stream).is_some_and(|s| !s.answered);
                self.remove(stream);
                if unanswered {
                    self.count_reset();
                }
            }
            Frame::Priority { .. } | Frame::Unknown => {}
            Frame::Headers { stream, end_stream, end_headers, block } => {
                if end_headers {
                    self.headers(stream, end_stream, block);
                } else if block.len() > self.lim.max_header_list {
                    self.fail(Code::EnhanceYourCalm);
                } else {
                    self.partial = Some((stream, end_stream, block.to_vec()));
                }
            }
            Frame::Continuation { stream, end_headers, block } => {
                let Some((s, end_stream, mut b)) = self.partial.take() else {
                    return self.fail(Code::Protocol);
                };
                if s != stream {
                    return self.fail(Code::Protocol);
                }
                b.extend_from_slice(block);
                if b.len() > self.lim.max_header_list {
                    return self.fail(Code::EnhanceYourCalm);
                }
                if end_headers {
                    self.headers(s, end_stream, &b);
                } else {
                    self.partial = Some((s, end_stream, b));
                }
            }
            Frame::Data { stream, end_stream, data, flow } => self.data(stream, end_stream, data, flow),
        }
    }

    /// A whole header block for `stream`: a new request, or a request's trailers.
    fn headers(&mut self, stream: u32, end_stream: bool, block: &[u8]) {
        let t = Instant::now();
        let mut head = Box::<Head>::default();
        let max = self.lim.max_header_list;
        let over = match self.dec.decode(block, max, |fd| head.field(fd.name, fd.value, *fd.class)) {
            Ok(over) => over,
            Err(_) => return self.fail(Code::Compression),
        };
        if let Some(s) = self.streams.get_mut(&stream) {
            if matches!(s.recv, Recv::Done) {
                return self.reset(stream, Code::StreamClosed);
            }
            // trailers: they end the request
            if !end_stream || head.pseudo || head.malformed {
                return self.reset(stream, Code::Protocol);
            }
            match std::mem::replace(&mut s.recv, Recv::Done) {
                Recv::Router { tx } => {
                    let _ = tx.send(Ok(BodyFrame::trailers(head.header_map())));
                }
                Recv::Discard => {}
                Recv::Inline { head: req, body, .. } => {
                    // a fast request with trailers is the router's
                    let trailers = head.header_map();
                    self.route(stream, req, Some(body.freeze()), Some(trailers), true);
                }
                Recv::Done => return self.reset(stream, Code::StreamClosed),
            }
            return;
        }
        if !stream.is_multiple_of(2) && stream <= self.last_stream && self.reset_lately(stream) {
            // trailers in flight when this end reset the stream: let go, unless
            // they're malformed, which is still the stream's error (§8.1)
            if !end_stream || head.pseudo || head.malformed {
                f::put_rst_stream(&mut self.wbuf, stream, Code::Protocol);
            }
            return;
        }
        if stream.is_multiple_of(2) || stream <= self.last_stream {
            return self.fail(if stream.is_multiple_of(2) { Code::Protocol } else { Code::StreamClosed });
        }
        self.last_stream = stream;
        if self.goaway {
            return;
        }
        if over {
            // the list is past what this end announced: 431, as hyper answers it
            let mut block = Vec::with_capacity(8);
            self.enc.begin(&mut block);
            self.enc.literal_named(&mut block, 8, b":status", b"431");
            put_block(&mut self.wbuf, stream, &block, true, self.max_frame);
            if !end_stream {
                self.reset(stream, Code::NoError);
            }
            return;
        }
        if self.streams.len() >= self.lim.max_streams as usize {
            return self.reset(stream, Code::RefusedStream);
        }
        if head.malformed || head.method.is_none() || head.path.is_none() || !head.scheme {
            return self.reset(stream, Code::Protocol);
        }
        self.streams.insert(
            stream,
            Stream {
                recv: Recv::Done,
                received: 0,
                length: head.content_length,
                recv_window: self.lim.stream_window as i64,
                send_window: self.initial_window,
                out: VecDeque::new(),
                sent_end: false,
                task: None,
                routed: 0,
                queued: false,
                answered: false,
                credit: None,
            },
        );
        match head.fast() {
            Some((_, wire)) => {
                let deadline = head.deadline(wire, t);
                if end_stream {
                    if self.length_ok(stream, &head) {
                        self.answer(stream, head, Bytes::new(), t);
                    }
                } else {
                    let s = self.streams.get_mut(&stream).unwrap();
                    s.recv = Recv::Inline { head, body: BytesMut::new(), deadline };
                }
            }
            None => {
                if end_stream && !self.length_ok(stream, &head) {
                    return;
                }
                self.route(stream, head, None, None, end_stream)
            }
        }
    }

    fn data(&mut self, stream: u32, end_stream: bool, data: &[u8], flow: u32) {
        if stream > self.last_stream {
            return self.fail(Code::Protocol);
        }
        self.recv_window -= flow as i64;
        if self.recv_window < 0 {
            return self.fail(Code::FlowControl);
        }
        // data the router hasn't read yet holds the connection's window: the
        // rest (held whole, dropped, padding) is given back now
        let routed = self.streams.get(&stream).is_some_and(|s| matches!(s.recv, Recv::Router { .. }));
        self.release(if routed { flow - data.len() as u32 } else { flow });
        let Some(s) = self.streams.get_mut(&stream) else {
            if self.reset_lately(stream) {
                return;
            }
            return self.reset(stream, Code::StreamClosed);
        };
        s.recv_window -= flow as i64;
        if s.recv_window < 0 {
            return self.reset(stream, Code::FlowControl);
        }
        s.received += data.len() as u64;
        // more than the content-length, or less by the end, is malformed (§8.1.1)
        if s.length.is_some_and(|l| s.received > l || (end_stream && s.received != l)) {
            return self.reset(stream, Code::Protocol);
        }
        let pad = flow - data.len() as u32;
        match &mut s.recv {
            Recv::Done => self.reset(stream, Code::StreamClosed),
            Recv::Router { tx } => {
                if pad > 0 {
                    s.recv_window += pad as i64;
                    f::put_window_update(&mut self.wbuf, stream, pad);
                }
                if !data.is_empty() {
                    s.routed += data.len() as u32;
                    let _ = tx.send(Ok(BodyFrame::data(Bytes::copy_from_slice(data))));
                }
                if end_stream {
                    s.recv = Recv::Done;
                }
            }
            Recv::Discard => {
                // let go: the stream's window back too
                s.recv_window += flow as i64;
                if !end_stream && flow > 0 {
                    f::put_window_update(&mut self.wbuf, stream, flow);
                }
                if end_stream {
                    s.recv = Recv::Done;
                }
            }
            Recv::Inline { body, .. } => {
                body.extend_from_slice(data);
                // held here, so the window comes back at once
                s.recv_window += flow as i64;
                let over = body.len() > self.lim.max_body;
                if !end_stream && !over && s.recv_window < self.lim.stream_window as i64 / 2 {
                    let n = self.lim.stream_window as i64 - s.recv_window;
                    s.recv_window += n;
                    f::put_window_update(&mut self.wbuf, stream, n as u32);
                }
                if end_stream || over {
                    let Recv::Inline { head, body, .. } = std::mem::replace(&mut s.recv, Recv::Done) else {
                        unreachable!()
                    };
                    if over {
                        self.route(stream, head, Some(body.freeze()), None, end_stream);
                    } else if self.length_ok(stream, &head) {
                        self.answer(stream, head, body.freeze(), Instant::now());
                    }
                }
            }
        }
    }

    /// A request whose content-length its data doesn't match is malformed
    /// (§8.1.1): reset.
    fn length_ok(&mut self, stream: u32, head: &Head) -> bool {
        let got = self.streams.get(&stream).map_or(0, |s| s.received);
        if head.content_length.is_some_and(|l| l != got) {
            self.reset(stream, Code::Protocol);
            return false;
        }
        true
    }

    /// Gives `n` received bytes back to the connection's window, in batches.
    fn release(&mut self, n: u32) {
        self.unreleased += n;
        if self.unreleased >= self.lim.conn_window / 4 {
            f::put_window_update(&mut self.wbuf, 0, self.unreleased);
            self.recv_window += self.unreleased as i64;
            self.unreleased = 0;
        }
    }

    /// A fast request, all here: answered now, or after the miss pool, or
    /// by the router.
    fn answer(&mut self, stream: u32, head: Box<Head>, body: Bytes, t: Instant) {
        let Some((m, wire)) = head.fast() else { return self.route(stream, head, Some(body), None, true) };
        let msg = match wire {
            Wire::Connect => Some(body.clone()),
            Wire::Grpc => crate::fast::unframe(&body),
        };
        let app = self.fast.app();
        let ready = app.is_ready();
        let rpc = self.fast.rpc(m);
        // a request's panic resets its stream, as a hyper service's does, and leaves the rest
        let fast = self.fast.clone();
        let tried = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let (q, g) = match msg {
                Some(msg) if ready => fast.prepare(m, msg),
                _ => None,
            }
            .filter(|(q, _)| q.list_len() <= INLINE_LIST)?;
            #[cfg(test)]
            if INLINE_PANIC.with(|p| p.get()) {
                panic!("a test's panic in the inline path");
            }
            let first = fast.first(&*q, g, rpc);
            Some((q, first))
        }));
        let (q, first) = match tried {
            Ok(Some(x)) => x,
            Ok(None) => return self.route(stream, head, Some(body), None, true),
            Err(_) => return self.reset(stream, Code::Internal),
        };
        crate::fast::served();
        let accept = match wire {
            Wire::Connect => head.str(head.accept),
            Wire::Grpc => head.str(head.grpc_accept),
        };
        match first {
            Ok(r) => self.respond(stream, r, rpc, "fast", wire, accept.map(str::to_string).as_deref(), t),
            Err(miss) => {
                let deadline = head.deadline(wire, t);
                let (fast, tx, accept) = (self.fast.clone(), self.tx.clone(), accept.map(str::to_string));
                let task = tokio::spawn(async move {
                    let mut finish = Finish { tx: tx.clone(), stream, done: false };
                    let r = fast.pool(q, miss, rpc, deadline).await;
                    finish.done = true;
                    let _ = tx.send(Event::Answer { stream, r, rpc, wire, accept, t });
                });
                if let Some(s) = self.streams.get_mut(&stream) {
                    s.task = Some(task.abort_handle());
                }
            }
        }
    }

    /// A fast answer (or its error) into the stream's output, counted as
    /// the hyper path counts it.
    #[allow(clippy::too_many_arguments)]
    fn respond(
        &mut self,
        stream: u32,
        r: Result<Vec<u8>, ConnectError>,
        rpc: &'static Rpc,
        path: &str,
        wire: Wire,
        accept: Option<&str>,
        t: Instant,
    ) {
        let msg = match r {
            Ok(msg) => msg,
            Err(e) => {
                let mut h = HeaderMap::with_capacity(1);
                let ct = match wire {
                    Wire::Connect => "application/proto",
                    Wire::Grpc => "application/grpc",
                };
                h.insert(http::header::CONTENT_TYPE, HeaderValue::from_static(ct));
                let res = e.into_http_response(&h).map(Body::new);
                rpc.seconds(path).observe(t.elapsed().as_secs_f64());
                if let Some(status) = crate::metrics::failed(&res) {
                    rpc.error(status.as_str());
                }
                return self.spawn_response(stream, async move { res });
            }
        };
        let e = self.fast.encode(wire, accept, msg);
        let Some(s) = self.streams.get_mut(&stream) else { return };
        let empty = e.body.is_empty();
        let fields = Fields::Fast { wire, encoding: e.encoding };
        s.answered = true;
        s.out.push_back(Out::Headers { fields, end: wire == Wire::Connect && empty });
        if !empty {
            s.out.push_back(Out::Data { data: e.body, end: wire == Wire::Connect });
        }
        if wire == Wire::Grpc {
            s.out.push_back(Out::Headers { fields: Fields::GrpcOk, end: true });
        }
        self.wake(stream);
        rpc.seconds(path).observe(t.elapsed().as_secs_f64());
    }

    /// Hands a request to the router on a task: its head, what of its body
    /// the connection read, and a channel for the rest.
    #[allow(clippy::boxed_local)]
    fn route(&mut self, stream: u32, head: Box<Head>, body: Option<Bytes>, trailers: Option<HeaderMap>, end: bool) {
        let mut req = Request::new(Body::empty());
        let method = head.str(head.method).and_then(|m| http::Method::from_bytes(m.as_bytes()).ok());
        let path = head.str(head.path).unwrap_or("/");
        let uri = match head.str(head.authority) {
            Some(a) => format!("http://{a}{path}").parse::<http::Uri>(),
            None => path.parse::<http::Uri>(),
        };
        let (Some(method), Ok(uri)) = (method, uri) else { return self.reset(stream, Code::Protocol) };
        *req.method_mut() = method;
        *req.uri_mut() = uri;
        *req.version_mut() = http::Version::HTTP_2;
        *req.headers_mut() = head.header_map();
        req.extensions_mut().insert(ConnectInfo(self.peer.clone()));
        let (btx, brx) = mpsc::unbounded_channel();
        // what the loop read already was given back to the client's windows when it came
        let mut pre = VecDeque::new();
        if let Some(b) = body.filter(|b| !b.is_empty()) {
            pre.push_back(BodyFrame::data(b));
        }
        if let Some(t) = trailers {
            pre.push_back(BodyFrame::trailers(t));
        }
        *req.body_mut() = Body::new(ChanBody { pre, rx: brx, stream, tx: self.tx.clone() });
        let Some(s) = self.streams.get_mut(&stream) else { return };
        s.recv = if end { Recv::Done } else { Recv::Router { tx: btx } };
        let router = self.router.clone();
        self.spawn_response(stream, async move {
            match router.oneshot(req).await {
                Ok(r) => r,
                Err(e) => match e {},
            }
        });
    }

    /// Runs `res` on a task, its head and body coming back as events; the
    /// body is read no further ahead of the client than [`RESPONSE_CREDIT`].
    fn spawn_response(&mut self, stream: u32, res: impl std::future::Future<Output = Response<Body>> + Send + 'static) {
        let tx = self.tx.clone();
        let credit = Arc::new(tokio::sync::Semaphore::new(RESPONSE_CREDIT));
        let room = credit.clone();
        let task = tokio::spawn(async move {
            let mut finish = Finish { tx: tx.clone(), stream, done: false };
            let (parts, mut body) = res.await.into_parts();
            if tx.send(Event::Head { stream, parts }).is_err() {
                finish.done = true;
                return;
            }
            while let Some(fr) = body.frame().await {
                let fr = match fr {
                    Ok(fr) => fr,
                    Err(_) => break,
                };
                match fr.into_data() {
                    Ok(mut data) => {
                        while !data.is_empty() {
                            let chunk = data.split_to(data.len().min(RESPONSE_CREDIT));
                            let Ok(p) = room.acquire_many(chunk.len() as u32).await else { return };
                            p.forget();
                            if tx.send(Event::Data { stream, data: chunk }).is_err() {
                                finish.done = true;
                                return;
                            }
                        }
                    }
                    Err(fr) => {
                        if let Ok(trailers) = fr.into_trailers() {
                            if tx.send(Event::Trailers { stream, trailers }).is_err() {
                                finish.done = true;
                                return;
                            }
                        }
                    }
                }
            }
            finish.done = true;
            let _ = tx.send(Event::End { stream });
        });
        if let Some(s) = self.streams.get_mut(&stream) {
            s.task = Some(task.abort_handle());
            s.credit = Some(credit);
        }
    }

    fn event(&mut self, ev: Event) {
        match ev {
            Event::Answer { stream, r, rpc, wire, accept, t } => {
                if let Some(s) = self.streams.get_mut(&stream) {
                    s.task = None;
                }
                self.respond(stream, r, rpc, "pool", wire, accept.as_deref(), t)
            }
            Event::Head { stream, parts } => {
                if let Some(s) = self.streams.get_mut(&stream) {
                    let fields = Fields::Head { status: parts.status, headers: parts.headers };
                    s.answered = true;
                    s.out.push_back(Out::Headers { fields, end: false });
                    self.wake(stream);
                }
            }
            Event::Data { stream, data } => {
                if let Some(s) = self.streams.get_mut(&stream) {
                    s.out.push_back(Out::Data { data, end: false });
                    self.wake(stream);
                }
            }
            Event::Trailers { stream, trailers } => {
                if let Some(s) = self.streams.get_mut(&stream) {
                    s.out.push_back(Out::Headers { fields: Fields::Trailers(trailers), end: true });
                    self.wake(stream);
                }
            }
            Event::End { stream } => {
                if let Some(s) = self.streams.get_mut(&stream) {
                    s.task = None;
                    let ended = s.out.iter().any(|o| matches!(o, Out::Headers { end: true, .. }));
                    if !ended && !s.sent_end {
                        s.out.push_back(Out::Data { data: Bytes::new(), end: true });
                    }
                    self.wake(stream);
                }
            }
            Event::Released { stream, n } => {
                // a stream that's gone gave back what it held when it went
                let Some(s) = self.streams.get_mut(&stream) else { return };
                let n = n.min(s.routed);
                s.routed -= n;
                let open = !matches!(s.recv, Recv::Done);
                if open {
                    s.recv_window += n as i64;
                    f::put_window_update(&mut self.wbuf, stream, n);
                }
                self.release(n);
            }
            Event::Dropped { stream } => {
                let Some(s) = self.streams.get_mut(&stream) else { return };
                let held = std::mem::take(&mut s.routed);
                if matches!(s.recv, Recv::Router { .. }) {
                    s.recv = Recv::Discard;
                    s.recv_window += held as i64;
                    if held > 0 {
                        f::put_window_update(&mut self.wbuf, stream, held);
                    }
                }
                self.release(held);
            }
            Event::Abort { stream } => {
                if self.streams.contains_key(&stream) {
                    self.reset(stream, Code::Internal);
                }
            }
        }
    }

    /// Moves streams' queued output into the write buffer as the windows
    /// and the queue's cap allow, header blocks encoded as they go in; a
    /// stream whose response is all out and whose request ended closes.
    fn flush_streams(&mut self) {
        let mut n = self.ready.len();
        while n > 0 && self.wbuf.len() < self.lim.max_queued {
            n -= 1;
            let Some(id) = self.ready.pop_front() else { break };
            let Some(s) = self.streams.get_mut(&id) else { continue };
            s.queued = false;
            let mut requeue = false;
            while let Some(o) = s.out.front_mut() {
                match o {
                    Out::Headers { fields, end } => {
                        let block = encode(&mut self.enc, &self.fast, fields);
                        put_block(&mut self.wbuf, id, &block, *end, self.max_frame);
                        s.sent_end |= *end;
                        s.out.pop_front();
                    }
                    Out::Data { data, end } => {
                        if data.is_empty() {
                            f::put_head(&mut self.wbuf, 0, f::DATA, if *end { f::END_STREAM } else { 0 }, id);
                            s.sent_end |= *end;
                            s.out.pop_front();
                            continue;
                        }
                        let room = self.send_window.min(s.send_window).min(self.max_frame as i64);
                        if room <= 0 {
                            break;
                        }
                        let k = (room as usize).min(data.len());
                        let last = k == data.len();
                        let flags = if last && *end { f::END_STREAM } else { 0 };
                        f::put_head(&mut self.wbuf, k, f::DATA, flags, id);
                        self.wbuf.extend_from_slice(&data[..k]);
                        self.send_window -= k as i64;
                        s.send_window -= k as i64;
                        if let Some(c) = &s.credit {
                            c.add_permits(k);
                        }
                        if last {
                            s.sent_end |= *end;
                            s.out.pop_front();
                        } else {
                            let _ = data.split_to(k);
                            if self.wbuf.len() >= self.lim.max_queued {
                                requeue = true;
                                break;
                            }
                        }
                    }
                }
            }
            let done = s.sent_end && s.out.is_empty();
            let request_done = matches!(s.recv, Recv::Done);
            if done {
                self.remove(id);
                if !request_done {
                    // the response is done before the request: the rest isn't wanted (§8.1)
                    f::put_rst_stream(&mut self.wbuf, id, Code::NoError);
                    self.note_reset(id);
                }
            } else if requeue {
                self.wake(id);
            }
        }
    }

    /// Remembers a stream this end reset, for the frames already on their way.
    fn note_reset(&mut self, id: u32) {
        if self.reset_lately.len() == 1024 {
            self.reset_lately.pop_front();
        }
        self.reset_lately.push_back(id);
    }

    fn reset(&mut self, stream: u32, code: Code) {
        self.remove(stream);
        f::put_rst_stream(&mut self.wbuf, stream, code);
        self.note_reset(stream);
        // the client's breakage, not this end's own trouble
        if !matches!(code, Code::NoError | Code::Internal) {
            self.count_reset();
        }
    }

    /// A connection error: GOAWAY, and close once it's written.
    fn fail(&mut self, code: Code) {
        if self.closing {
            return;
        }
        f::put_goaway(&mut self.wbuf, self.last_stream, code);
        self.streams.clear();
        self.ready.clear();
        self.closing = true;
    }

    /// No new streams; the ones open finish.
    fn start_goaway(&mut self, code: Code) {
        if !self.goaway && !self.closing {
            f::put_goaway(&mut self.wbuf, self.last_stream, code);
            self.goaway = true;
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.streams
            .values()
            .filter_map(|s| match &s.recv {
                Recv::Inline { deadline, .. } => *deadline,
                _ => None,
            })
            .min()
    }

    /// Fast requests whose body is still arriving at their deadline get the
    /// router's deadline_exceeded.
    fn expire(&mut self, now: Instant) {
        let late: Vec<u32> = self
            .streams
            .iter()
            .filter(|(_, s)| matches!(&s.recv, Recv::Inline { deadline: Some(d), .. } if *d <= now))
            .map(|(&id, _)| id)
            .collect();
        for id in late {
            let Some(s) = self.streams.get_mut(&id) else { continue };
            let Recv::Inline { head, .. } = std::mem::replace(&mut s.recv, Recv::Done) else { continue };
            let Some((m, wire)) = head.fast() else { continue };
            let rpc = self.fast.rpc(m);
            crate::fast::served();
            let err = ConnectError::deadline_exceeded("request timeout");
            self.respond(id, Err(err), rpc, "fast", wire, None, now);
        }
    }
}

/// A queued block's fields, encoded now: the table's inserts happen in the
/// order the blocks go out.
fn encode(enc: &mut Encoder, fast: &Fast, fields: &Fields) -> Vec<u8> {
    let mut block = Vec::with_capacity(64);
    enc.begin(&mut block);
    match fields {
        Fields::Fast { wire, encoding } => {
            enc.indexed(&mut block, 8);
            let accept = fast.accept_encoding().as_bytes();
            match wire {
                Wire::Connect => {
                    enc.kept(&mut block, 31, b"content-type", b"application/proto");
                    if let Some(e) = encoding {
                        enc.kept(&mut block, 26, b"content-encoding", e.as_bytes());
                    }
                    if !accept.is_empty() {
                        enc.kept(&mut block, 16, b"accept-encoding", accept);
                    }
                }
                Wire::Grpc => {
                    enc.kept(&mut block, 31, b"content-type", b"application/grpc+proto");
                    if let Some(e) = encoding {
                        enc.kept_new(&mut block, b"grpc-encoding", e.as_bytes());
                    }
                    if !accept.is_empty() {
                        enc.kept_new(&mut block, b"grpc-accept-encoding", accept);
                    }
                }
            }
            enc.literal_named(&mut block, 33, b"date", date().as_bytes());
        }
        Fields::GrpcOk => enc.kept_new(&mut block, b"grpc-status", b"0"),
        Fields::Head { status, headers } => {
            match [200, 204, 206, 304, 400, 404, 500].iter().position(|&x| x == status.as_u16()) {
                Some(i) => enc.indexed(&mut block, 8 + i),
                None => enc.literal_named(&mut block, 8, b":status", status.as_str().as_bytes()),
            }
            put_headers(enc, &mut block, headers);
            enc.literal_named(&mut block, 33, b"date", date().as_bytes());
        }
        Fields::Trailers(h) => put_headers(enc, &mut block, h),
    }
    block
}

/// A header block as HEADERS and as many CONTINUATIONs as the frame size needs.
fn put_block(out: &mut Vec<u8>, stream: u32, block: &[u8], end_stream: bool, max_frame: u32) {
    let max = max_frame as usize;
    let mut chunks = block.chunks(max).peekable();
    let first = chunks.next().unwrap_or(&[]);
    let mut flags = if end_stream { f::END_STREAM } else { 0 };
    if chunks.peek().is_none() {
        flags |= f::END_HEADERS;
    }
    f::put_head(out, first.len(), f::HEADERS, flags, stream);
    out.extend_from_slice(first);
    while let Some(c) = chunks.next() {
        let flags = if chunks.peek().is_none() { f::END_HEADERS } else { 0 };
        f::put_head(out, c.len(), f::CONTINUATION, flags, stream);
        out.extend_from_slice(c);
    }
}

/// A response's headers, connection-specific ones left out (§8.2.2).
fn put_headers(enc: &mut Encoder, out: &mut Vec<u8>, h: &HeaderMap) {
    for (name, value) in h {
        let n = name.as_str();
        if matches!(n, "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "upgrade") {
            continue;
        }
        match hpack::STATIC.iter().position(|(sn, _)| *sn == n) {
            Some(i) => enc.literal_named(out, i + 1, n.as_bytes(), value.as_bytes()),
            None => enc.literal_named(out, 0, n.as_bytes(), value.as_bytes()),
        }
    }
}

/// The date header's value, made once a second as hyper makes it.
fn date() -> std::sync::Arc<str> {
    use std::sync::Mutex;
    static CACHED: Mutex<Option<(u64, std::sync::Arc<str>)>> = Mutex::new(None);
    thread_local! {
        static LOCAL: std::cell::RefCell<Option<(u64, std::sync::Arc<str>)>> = const { std::cell::RefCell::new(None) };
    }
    let now = std::time::SystemTime::now();
    let secs = now.duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    LOCAL.with(|l| {
        if let Some((s, v)) = &*l.borrow() {
            if *s == secs {
                return v.clone();
            }
        }
        let mut c = CACHED.lock().unwrap();
        let v = match &*c {
            Some((s, v)) if *s == secs => v.clone(),
            _ => {
                let v: std::sync::Arc<str> = httpdate::fmt_http_date(now).into();
                *c = Some((secs, v.clone()));
                v
            }
        };
        *l.borrow_mut() = Some((secs, v.clone()));
        v
    })
}

/// A router request's body: what the connection reads off its stream,
/// handed over a channel; each chunk the router takes is given back to the
/// client's window.
struct ChanBody {
    pre: VecDeque<BodyFrame<Bytes>>,
    rx: mpsc::UnboundedReceiver<Result<BodyFrame<Bytes>, axum::Error>>,
    stream: u32,
    tx: mpsc::UnboundedSender<Event>,
}

impl Drop for ChanBody {
    fn drop(&mut self) {
        let _ = self.tx.send(Event::Dropped { stream: self.stream });
    }
}

impl http_body::Body for ChanBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<BodyFrame<Bytes>, axum::Error>>> {
        if let Some(fr) = self.pre.pop_front() {
            return Poll::Ready(Some(Ok(fr)));
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(Ok(fr))) => {
                if let Some(d) = fr.data_ref() {
                    if !d.is_empty() {
                        let _ = self.tx.send(Event::Released { stream: self.stream, n: d.len() as u32 });
                    }
                }
                Poll::Ready(Some(Ok(fr)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use buffa::Message;

    fn frame(kind: u8, flags: u8, stream: u32, p: &[u8]) -> Vec<u8> {
        let mut b = Vec::new();
        f::put_head(&mut b, p.len(), kind, flags, stream);
        b.extend_from_slice(p);
        b
    }

    fn grpc_has(stream: u32, to: u32) -> Vec<u8> {
        let path = b"/marco.v1.Graph/Has";
        let mut block = vec![0x83, 0x86, 0x04, path.len() as u8];
        block.extend_from_slice(path);
        block.extend_from_slice(&[0x0f, 0x10, 16]);
        block.extend_from_slice(b"application/grpc");
        let mut b = frame(f::HEADERS, f::END_HEADERS, stream, &block);
        let m = marco_proto::v1::HasRequest {
            rel: "follow".into(),
            from: crate::synth::did(0),
            to: crate::synth::did(to),
            ..Default::default()
        }
        .encode_to_vec();
        let mut d = vec![0];
        d.extend_from_slice(&(m.len() as u32).to_be_bytes());
        d.extend_from_slice(&m);
        b.extend(frame(f::DATA, f::END_STREAM, stream, &d));
        b
    }

    /// The frames in `b`: (type, stream, the first four payload bytes).
    fn written(b: &[u8]) -> Vec<(u8, u32, u32)> {
        let mut v = Vec::new();
        let mut at = 0;
        while let Some(h) = f::head(&b[at..]) {
            let p = &b[at + f::HEAD..at + f::HEAD + h.len as usize];
            v.push((h.kind, h.stream, p.get(..4).map_or(0, |x| u32::from_be_bytes(x.try_into().unwrap()))));
            at += f::HEAD + h.len as usize;
        }
        v
    }

    /// A panic in the inline path resets its own stream with INTERNAL_ERROR;
    /// the next request on the connection is answered.
    #[tokio::test(flavor = "current_thread")]
    async fn an_inline_panic_resets_its_stream() {
        let dir = tempfile::tempdir().unwrap();
        let snap = dir.path().join("snap");
        crate::synth::write(&snap, 300, 4).unwrap();
        let app = crate::app::App::open(crate::app::Config::new(snap)).unwrap();
        let peer = Peer::from(std::net::SocketAddr::from(([127, 0, 0, 1], 1)));
        let (mut c, _rx) = Conn::new(Fast::new(app.clone()), crate::api_router(&app), peer, Limits::default());
        c.wbuf.clear();
        INLINE_PANIC.with(|p| p.set(true));
        c.frames(&grpc_has(1, 5));
        INLINE_PANIC.with(|p| p.set(false));
        c.frames(&grpc_has(3, 5));
        c.flush_streams();
        let w = written(&c.wbuf);
        assert!(w.contains(&(f::RST_STREAM, 1, Code::Internal as u32)), "{w:?}");
        assert!(w.iter().any(|x| x.0 == f::DATA && x.1 == 3), "{w:?}");
        assert!(!w.iter().any(|x| x.0 == f::GOAWAY), "{w:?}");
        drop(app);
    }

    /// A flood of WINDOW_UPDATEs and SETTINGS puts each waiting stream on
    /// the ready queue once, not once a frame.
    #[tokio::test(flavor = "current_thread")]
    async fn window_floods_queue_each_stream_once() {
        let dir = tempfile::tempdir().unwrap();
        let snap = dir.path().join("snap");
        crate::synth::write(&snap, 300, 4).unwrap();
        let app = crate::app::App::open(crate::app::Config::new(snap)).unwrap();
        let peer = Peer::from(std::net::SocketAddr::from(([127, 0, 0, 1], 1)));
        let (mut c, _rx) = Conn::new(Fast::new(app.clone()), crate::api_router(&app), peer, Limits::default());
        let mut b = Vec::new();
        f::put_settings(&mut b, &[(f::SETTINGS_INITIAL_WINDOW_SIZE, 0)]);
        let path = b"/marco.v1.Graph/Has";
        for i in 0..20u32 {
            let mut block = vec![0x83, 0x86, 0x04, path.len() as u8];
            block.extend_from_slice(path);
            block.extend_from_slice(&[0x0f, 0x10, 16]);
            block.extend_from_slice(b"application/grpc");
            b.extend(frame(f::HEADERS, f::END_HEADERS, 1 + 2 * i, &block));
            let m = marco_proto::v1::HasRequest {
                rel: "follow".into(),
                from: crate::synth::did(0),
                to: crate::synth::did(1 + i),
                ..Default::default()
            }
            .encode_to_vec();
            let mut d = vec![0];
            d.extend_from_slice(&(m.len() as u32).to_be_bytes());
            d.extend_from_slice(&m);
            b.extend(frame(f::DATA, f::END_STREAM, 1 + 2 * i, &d));
        }
        c.frames(&b);
        c.flush_streams();
        let waiting = c.streams.len();
        assert_eq!(waiting, 20, "answered, their data held by the window");
        let mut flood = Vec::new();
        for _ in 0..5000 {
            flood.extend(frame(f::WINDOW_UPDATE, 0, 0, &1u32.to_be_bytes()));
            flood.extend(frame(f::SETTINGS, 0, 0, &[]));
        }
        c.frames(&flood);
        assert!(c.ready.len() <= waiting, "{} queued for {waiting} streams", c.ready.len());
        drop(app);
    }
}
