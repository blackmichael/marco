//! `--h2c`, marco's own HTTP/2 loop, against hyper's: the same requests
//! over HTTP/2 to a listener on each, answered alike (status, headers but
//! the date, body, trailers) in Connect and gRPC, fast or the router's;
//! HTTP/1 on the h2c listener still served; and frames that break HTTP/2
//! answered with the GOAWAY or RST_STREAM RFC 9113 asks for.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use marco_core::Status;
use marco_proto::v1::*;
use marco_server::app::{App, Config};
use marco_server::fast::{Fast, MakeFast};
use marco_server::h2c::frame::{self as f, Code};
use marco_server::peer::PeerListener;
use marco_server::synth::did;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const N: u32 = 2000;

struct Env {
    app: Arc<App>,
    hyper: SocketAddr,
    h2c: SocketAddr,
    _dir: tempfile::TempDir,
}

async fn start() -> Env {
    start_with(axum::Router::new()).await
}

/// `start`, `extra`'s routes added to the h2c listener's router.
async fn start_with(extra: axum::Router) -> Env {
    let dir = tempfile::tempdir().unwrap();
    let snap = dir.path().join("snap");
    let mut g = marco_server::synth::graph(N, 4).unwrap();
    for i in [3, 7, 11] {
        g.set_status(&did(i), Some(Status::Takendown), 1).unwrap();
    }
    g.write_snapshot(&snap).unwrap();
    let app = App::open(Config { compress_min_bytes: 256, ..Config::new(snap) }).unwrap();
    let ui = Arc::new(marco_server::ui::Ui::load(None).unwrap());
    let (hyper, _) = marco_server::serve(app.clone(), ui).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2c = l.local_addr().unwrap();
    let make = MakeFast::new(Fast::new(app.clone()), marco_server::api_router(&app).merge(extra));
    let lim = marco_server::h2c::conn::Limits::default();
    tokio::spawn(marco_server::h2c::serve_listener(
        PeerListener::new(l, Vec::new()).unwrap(),
        make,
        lim,
        app.drain.clone(),
    ));
    Env { app, hyper, h2c, _dir: dir }
}

type Send = hyper::client::conn::http2::SendRequest<Full<Bytes>>;

async fn client(addr: SocketAddr) -> Send {
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    let (send, conn) = hyper::client::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
        .handshake(hyper_util::rt::TokioIo::new(tcp))
        .await
        .unwrap();
    tokio::spawn(conn);
    send
}

#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    trailers: Vec<(String, String)>,
}

fn pairs(h: &http::HeaderMap) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = h
        .iter()
        .filter(|(k, _)| k.as_str() != "date")
        .map(|(k, v)| (k.to_string(), String::from_utf8_lossy(v.as_bytes()).into_owned()))
        .collect();
    v.sort();
    v
}

async fn call(c: &mut Send, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Answer {
    let mut r = http::Request::builder().method(method).uri(format!("http://marco.local{path}"));
    for (k, v) in headers {
        r = r.header(*k, *v);
    }
    let res = c.send_request(r.body(Full::new(Bytes::copy_from_slice(body))).unwrap()).await.unwrap();
    let (parts, body) = res.into_parts();
    let got = body.collect().await.unwrap();
    let trailers = got.trailers().map(pairs).unwrap_or_default();
    Answer { status: parts.status.as_u16(), headers: pairs(&parts.headers), body: got.to_bytes().to_vec(), trailers }
}

fn framed(m: &[u8]) -> Vec<u8> {
    let mut b = vec![0];
    b.extend_from_slice(&(m.len() as u32).to_be_bytes());
    b.extend_from_slice(m);
    b
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n.max(1)
    }
}

fn actor(r: &mut Rng) -> String {
    match r.below(10) {
        0 => did(0),
        1 => did(1),
        2 => did([3, 7, 11][r.below(3) as usize]),
        3 => did(N + 5 + r.below(9) as u32),
        _ => did(r.below(N as u64) as u32),
    }
}

/// (method, body) for every fast method, and some the router answers.
fn mix(r: &mut Rng) -> Vec<(&'static str, Vec<u8>)> {
    let others = |r: &mut Rng, n| (0..n).map(|_| actor(r)).collect::<Vec<_>>();
    let rels = |r: &mut Rng| -> Vec<String> {
        match r.below(4) {
            0 => vec![],
            1 => vec!["nope".into()],
            _ => vec!["follow".into(), "block".into()],
        }
    };
    let n = r.below(40) as usize;
    vec![
        (
            "Has",
            HasRequest { rel: "follow".into(), from: actor(r), to: actor(r), ..Default::default() }.encode_to_vec(),
        ),
        (
            "Relationships",
            RelationshipsRequest { actor: actor(r), others: others(r, n), rels: rels(r), ..Default::default() }
                .encode_to_vec(),
        ),
        (
            "BlockPairs",
            BlockPairsRequest {
                pairs: (0..n).map(|_| BlockPair { a: actor(r), b: actor(r), ..Default::default() }).collect(),
                rels: vec!["block".into()],
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        (
            "ListOut",
            ListOutRequest {
                rel: "follow".into(),
                actor: actor(r),
                limit: [0, 10, 1000][r.below(3) as usize],
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        (
            "ListIn",
            ListInRequest { rel: "follow".into(), subject: actor(r), limit: 50, ..Default::default() }.encode_to_vec(),
        ),
        ("Counts", CountsRequest { actors: others(r, n.min(20)), ..Default::default() }.encode_to_vec()),
        (
            "Intersect",
            IntersectRequest {
                a: ListSide { rel: "follow".into(), dir: 1.into(), actor: actor(r), ..Default::default() }.into(),
                b: ListSide { rel: "follow".into(), dir: 2.into(), actor: actor(r), ..Default::default() }.into(),
                limit: [5, 100, 9000][r.below(3) as usize],
                count: true,
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        (
            "Filter",
            FilterRequest {
                viewer: actor(r),
                actors: others(r, n),
                drop: vec![FilterDrop { rel: "block".into(), dir: 1.into(), ..Default::default() }],
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        ("EdgesAmong", EdgesAmongRequest { actors: others(r, 5), ..Default::default() }.encode_to_vec()),
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn the_mix_answers_alike_on_both_loops() {
    let e = start().await;
    let (mut hy, mut hc) = (client(e.hyper).await, client(e.h2c).await);
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut n, mut inline) = (0, 0);
    for round in 0..120 {
        for (m, body) in mix(&mut r) {
            let path = format!("/marco.v1.Graph/{m}");
            let gz: &[(&str, &str)] =
                if round % 3 == 0 { &[("accept-encoding", "gzip"), ("grpc-accept-encoding", "gzip")] } else { &[] };
            let connect = [&[("content-type", "application/proto")][..], gz].concat();
            let grpc = [&[("content-type", "application/grpc"), ("te", "trailers")][..], gz].concat();
            for (h, b) in [(connect, body.clone()), (grpc, framed(&body))] {
                let a = call(&mut hy, "POST", &path, &h, &b).await;
                let before = marco_server::fast::served_here();
                let b2 = call(&mut hc, "POST", &path, &h, &b).await;
                inline += (marco_server::fast::served_here() > before) as u32;
                assert_eq!(a, b2, "round {round} {m} {h:?}");
                n += 1;
            }
        }
    }
    // the router's: JSON, a GET, an unknown method, the docs, readyz
    for (method, path, h, b) in [
        ("POST", "/marco.v1.Graph/Has", vec![("content-type", "application/json")], br#"{"rel":"follow"}"#.to_vec()),
        ("GET", "/marco.v1.Graph/Has?encoding=proto&message=", vec![], vec![]),
        ("POST", "/marco.v1.Graph/Nope", vec![("content-type", "application/proto")], vec![]),
        (
            "POST",
            "/marco.v1.Graph/Has",
            vec![("content-type", "application/proto"), ("authorization", "Bearer x")],
            vec![],
        ),
        ("GET", "/readyz", vec![], vec![]),
        ("GET", "/healthz", vec![], vec![]),
    ] {
        let (a, b2) = (call(&mut hy, method, path, &h, &b).await, call(&mut hc, method, path, &h, &b).await);
        assert_eq!(a, b2, "{method} {path}");
    }
    // the hyper side counts its fast answers too: each h2c call adds one at most
    eprintln!("{n} calls, {inline} answered by the fast path on the h2c loop");
    assert!(n > 2000 && inline > 1000, "{n} {inline}");
    // a big body, streamed to the router past what the loop holds
    let big = RelationshipsRequest {
        actor: did(0),
        others: (0..200).map(|_| "x".repeat(2000)).collect(),
        ..Default::default()
    };
    let h = [("content-type", "application/proto")];
    let (a, b2) = (
        call(&mut hy, "POST", "/marco.v1.Graph/Relationships", &h, &big.encode_to_vec()).await,
        call(&mut hc, "POST", "/marco.v1.Graph/Relationships", &h, &big.encode_to_vec()).await,
    );
    assert_eq!(a, b2, "a 400 KB body");
    drop(e.app);
}

/// HTTP/1 on the h2c listener goes to hyper, the fast path in front.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http1_still_served() {
    let e = start().await;
    let c = reqwest::Client::builder().http1_only().build().unwrap();
    let body = HasRequest { rel: "follow".into(), from: did(0), to: did(5), ..Default::default() }.encode_to_vec();
    let mut got = Vec::new();
    for addr in [e.hyper, e.h2c] {
        let r = c
            .post(format!("http://{addr}/marco.v1.Graph/Has"))
            .header("content-type", "application/proto")
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        got.push(r.bytes().await.unwrap());
        assert_eq!(c.get(format!("http://{addr}/healthz")).send().await.unwrap().status(), 200);
    }
    assert_eq!(got[0], got[1]);
}

/// A raw connection: the preface and our SETTINGS, then `frames`; the
/// frames the server sends back, until it closes or goes quiet.
async fn raw(addr: SocketAddr, frames: &[u8]) -> Vec<(u8, u8, u32, Vec<u8>)> {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut out = f::PREFACE.to_vec();
    f::put_settings(&mut out, &[]);
    out.extend_from_slice(frames);
    s.write_all(&out).await.unwrap();
    let mut buf = Vec::new();
    let mut b = [0u8; 4096];
    loop {
        match tokio::time::timeout(Duration::from_millis(500), s.read(&mut b)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
            Ok(Ok(n)) => buf.extend_from_slice(&b[..n]),
        }
    }
    let mut v = Vec::new();
    let mut at = 0;
    while let Some(h) = f::head(&buf[at..]) {
        let end = at + f::HEAD + h.len as usize;
        if end > buf.len() {
            break;
        }
        v.push((h.kind, h.flags, h.stream, buf[at + f::HEAD..end].to_vec()));
        at = end;
    }
    v
}

fn frame(kind: u8, flags: u8, stream: u32, p: &[u8]) -> Vec<u8> {
    let mut b = Vec::new();
    f::put_head(&mut b, p.len(), kind, flags, stream);
    b.extend_from_slice(p);
    b
}

fn goaway(got: &[(u8, u8, u32, Vec<u8>)]) -> Option<u32> {
    got.iter().find(|x| x.0 == f::GOAWAY).map(|x| u32::from_be_bytes(x.3[4..8].try_into().unwrap()))
}

fn rst(got: &[(u8, u8, u32, Vec<u8>)], stream: u32) -> Option<u32> {
    got.iter().find(|x| x.0 == f::RST_STREAM && x.2 == stream).map(|x| u32::from_be_bytes(x.3[..4].try_into().unwrap()))
}

/// `:method GET`, `:scheme http`, `:path` (a literal), then `extra` fields.
fn request_block(path: &str, extra: &[u8]) -> Vec<u8> {
    let mut b = vec![0x82, 0x86, 0x04, path.len() as u8];
    b.extend_from_slice(path.as_bytes());
    b.extend_from_slice(extra);
    b
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broken_frames_get_the_rfcs_errors() {
    let e = start().await;
    let a = e.h2c;
    let code = |c: Code| Some(c as u32);
    assert_eq!(goaway(&raw(a, &frame(f::DATA, 0, 0, b"x")).await), code(Code::Protocol), "DATA on stream 0");
    assert_eq!(
        goaway(&raw(a, &frame(f::CONTINUATION, f::END_HEADERS, 1, &[0x82])).await),
        code(Code::Protocol),
        "a lone CONTINUATION"
    );
    assert_eq!(goaway(&raw(a, &frame(f::PING, 0, 0, &[0; 7])).await), code(Code::FrameSize), "a short PING");
    assert_eq!(
        goaway(&raw(a, &frame(f::DATA, 0, 1, &vec![0; 20_000])).await),
        code(Code::FrameSize),
        "past the frame size"
    );
    assert_eq!(
        goaway(&raw(a, &frame(f::HEADERS, f::END_HEADERS, 1, &[0xff, 0xff, 0xff, 0xff])).await),
        code(Code::Compression)
    );
    assert_eq!(
        goaway(&raw(a, &frame(f::HEADERS, f::END_HEADERS, 2, &request_block("/", &[]))).await),
        code(Code::Protocol),
        "an even stream"
    );
    let mut two = frame(f::HEADERS, 0, 1, &request_block("/healthz", &[]));
    two.extend(frame(f::PING, 0, 0, &[0; 8]));
    assert_eq!(goaway(&raw(a, &two).await), code(Code::Protocol), "a frame between HEADERS and CONTINUATION");
    // a ping is answered, an unknown frame ignored
    let mut ok = frame(0x77, 0, 0, b"skip me");
    ok.extend(frame(f::PING, 0, 0, b"12345678"));
    let got = raw(a, &ok).await;
    assert!(got.iter().any(|x| x.0 == f::PING && x.1 == f::ACK && x.3 == b"12345678"));
    assert_eq!(goaway(&got), None);
    // a malformed request: a stream error
    let upper = request_block("/healthz", &[0x00, 0x01, b'X', 0x01, b'y']);
    assert_eq!(
        rst(&raw(a, &frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 1, &upper)).await, 1),
        code(Code::Protocol)
    );
    let conn = request_block(
        "/healthz",
        &[0x00, 0x0a, b'c', b'o', b'n', b'n', b'e', b'c', b't', b'i', b'o', b'n', 0x01, b'x'],
    );
    assert_eq!(
        rst(&raw(a, &frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 1, &conn)).await, 1),
        code(Code::Protocol)
    );
    // a request answered over the raw connection, split across CONTINUATION
    let block = request_block("/healthz", &[]);
    let mut split = frame(f::HEADERS, f::END_STREAM, 1, &block[..2]);
    split.extend(frame(f::CONTINUATION, f::END_HEADERS, 1, &block[2..]));
    let got = raw(a, &split).await;
    assert!(got.iter().any(|x| x.0 == f::HEADERS && x.2 == 1), "{got:?}");
    assert!(got.iter().any(|x| x.0 == f::DATA && x.2 == 1 && x.3 == b"ok\n"), "{got:?}");
    drop(e.app);
}

// ------------------------------------------------------------ review fixes

/// A connection held open: frames in, frames out.
struct Raw {
    s: tokio::net::TcpStream,
    buf: Vec<u8>,
}

impl Raw {
    async fn open(addr: SocketAddr, settings: &[(u16, u32)]) -> Raw {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut out = f::PREFACE.to_vec();
        f::put_settings(&mut out, settings);
        // the server's settings are taken as they come
        f::put_settings_ack(&mut out);
        s.write_all(&out).await.unwrap();
        Raw { s, buf: Vec::new() }
    }

    async fn send(&mut self, b: &[u8]) {
        self.s.write_all(b).await.unwrap();
    }

    /// The frames that come within `wait` of quiet.
    async fn frames(&mut self, wait: Duration) -> Vec<(u8, u8, u32, Vec<u8>)> {
        let mut b = [0u8; 65536];
        loop {
            match tokio::time::timeout(wait, self.s.read(&mut b)).await {
                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                Ok(Ok(n)) => self.buf.extend_from_slice(&b[..n]),
            }
        }
        let mut v = Vec::new();
        let mut at = 0;
        while let Some(h) = f::head(&self.buf[at..]) {
            let end = at + f::HEAD + h.len as usize;
            if end > self.buf.len() {
                break;
            }
            v.push((h.kind, h.flags, h.stream, self.buf[at + f::HEAD..end].to_vec()));
            at = end;
        }
        self.buf.drain(..at);
        v
    }
}

/// (name, value)
type Field = (String, String);

/// A gRPC Has call's HEADERS and DATA on `stream`.
fn grpc_has(stream: u32, to: u32) -> Vec<u8> {
    let path = "/marco.v1.Graph/Has";
    let mut block = vec![0x83, 0x86, 0x04, path.len() as u8];
    block.extend_from_slice(path.as_bytes());
    block.extend_from_slice(&[0x0f, 0x10, 16]);
    block.extend_from_slice(b"application/grpc");
    let mut b = frame(f::HEADERS, f::END_HEADERS, stream, &block);
    let m = HasRequest { rel: "follow".into(), from: did(0), to: did(to), ..Default::default() }.encode_to_vec();
    b.extend(frame(f::DATA, f::END_STREAM, stream, &framed(&m)));
    b
}

/// Every HEADERS block in `got`, decoded in wire order through one table.
fn decode_all(
    d: &mut marco_server::h2c::hpack::Decoder<()>,
    got: &[(u8, u8, u32, Vec<u8>)],
) -> Result<Vec<(u32, Vec<Field>)>, marco_server::h2c::hpack::Error> {
    let mut v = Vec::new();
    for x in got.iter().filter(|x| x.0 == f::HEADERS) {
        let mut fields = Vec::new();
        d.decode(&x.3, 1 << 16, |fd| {
            fields.push((String::from_utf8_lossy(fd.name).into_owned(), String::from_utf8_lossy(fd.value).into_owned()))
        })?;
        v.push((x.2, fields));
    }
    Ok(v)
}

/// With no window, the answers' heads go out and their data waits: every
/// block must still decode in the order it reaches the wire, gRPC's
/// trailers (which add grpc-status to the table) included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn header_blocks_decode_in_wire_order_under_small_windows() {
    let e = start().await;
    let mut c = Raw::open(e.h2c, &[(f::SETTINGS_INITIAL_WINDOW_SIZE, 0)]).await;
    let mut d = marco_server::h2c::hpack::Decoder::<()>::new(4096);
    for (k, stream) in [1u32, 3, 5].iter().enumerate() {
        c.send(&grpc_has(*stream, 1 + k as u32)).await;
    }
    let first = c.frames(Duration::from_millis(300)).await;
    let heads = decode_all(&mut d, &first).expect("the heads decode in wire order");
    assert_eq!(heads.len(), 3, "{first:?}");
    // the windows open: the data and the trailers follow
    let mut open = Vec::new();
    for s in [1u32, 3, 5] {
        open.extend(frame(f::WINDOW_UPDATE, 0, s, &1_000_000u32.to_be_bytes()));
    }
    c.send(&open).await;
    let rest = c.frames(Duration::from_millis(300)).await;
    let trailers = decode_all(&mut d, &rest).expect("the trailers decode in wire order");
    assert_eq!(trailers.len(), 3);
    for (_, t) in &trailers {
        assert_eq!(t, &vec![("grpc-status".to_string(), "0".to_string())]);
    }
    drop(e.app);
}

/// hyper with an 8-byte stream window and 8 Counts calls at once: every
/// answer as the hyper path gives it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_calls_with_tiny_windows_answer_alike() {
    let e = start().await;
    let tiny = |addr| async move {
        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (send, conn) = hyper::client::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
            .initial_stream_window_size(8)
            .handshake::<_, Full<Bytes>>(hyper_util::rt::TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(conn);
        send
    };
    let (hy, hc) = (tiny(e.hyper).await, tiny(e.h2c).await);
    let body = |i: u32| {
        CountsRequest { actors: (0..40).map(|k| did(i * 40 + k)).collect(), ..Default::default() }.encode_to_vec()
    };
    for wire in ["application/proto", "application/grpc"] {
        let calls = (0..8u32).map(|i| {
            let (mut a, mut b) = (hy.clone(), hc.clone());
            let m = if wire == "application/grpc" { framed(&body(i)) } else { body(i) };
            async move {
                let h = [("content-type", wire), ("te", "trailers")];
                let x = tokio::time::timeout(
                    Duration::from_secs(10),
                    call(&mut a, "POST", "/marco.v1.Graph/Counts", &h, &m),
                );
                let y = tokio::time::timeout(
                    Duration::from_secs(10),
                    call(&mut b, "POST", "/marco.v1.Graph/Counts", &h, &m),
                );
                (x.await.expect("hyper answers"), y.await.expect("h2c answers"))
            }
        });
        for (x, y) in futures::future::join_all(calls).await {
            assert_eq!(x, y, "{wire}");
        }
    }
    drop(e.app);
}

/// Bodies the router never reads give their window back: 1,100 calls with
/// 16 KB bodies, all here before a handler answers without reading them,
/// one after another on one connection: past the connection's 16 MiB with
/// no GOAWAY.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unread_bodies_give_their_window_back() {
    let unread = axum::Router::new().route(
        "/unread",
        axum::routing::post(|| async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            "no thanks"
        }),
    );
    let e = start_with(unread).await;
    let mut c = Raw::open(e.h2c, &[]).await;
    let mut post = vec![0x83, 0x86, 0x04, 7];
    post.extend_from_slice(b"/unread");
    let body = vec![7u8; 16 << 10];
    for i in 0..1100u32 {
        let s = 1 + 2 * i;
        let mut b = frame(f::HEADERS, f::END_HEADERS, s, &post);
        b.extend(frame(f::DATA, f::END_STREAM, s, &body));
        c.send(&b).await;
        let done = |got: &[(u8, u8, u32, Vec<u8>)]| {
            got.iter().any(|x| x.2 == s && (x.1 & f::END_STREAM != 0 || x.0 == f::RST_STREAM)) || goaway(got).is_some()
        };
        let (mut got, mut quiet) = (Vec::new(), 0);
        while !done(&got) {
            let more = c.frames(Duration::from_millis(2)).await;
            quiet = if more.is_empty() { quiet + 1 } else { 0 };
            assert!(quiet < 1000, "call {i}: no answer");
            got.extend(more);
        }
        assert_eq!(goaway(&got), None, "call {i}: {:?}", got.iter().filter(|x| x.0 == f::GOAWAY).collect::<Vec<_>>());
    }
    drop(e.app);
}

/// A router handler's panic resets its stream; the connection serves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_router_panic_resets_its_stream() {
    let panics = axum::Router::new().route("/panic", axum::routing::get(|| async { panic!("a test's panic") }));
    let e = start_with(panics).await;
    let mut c = client(e.h2c).await;
    let r = c.send_request(http::Request::get("http://marco.local/panic").body(Full::new(Bytes::new())).unwrap());
    let r = tokio::time::timeout(Duration::from_secs(5), r).await.expect("the stream doesn't hang");
    assert!(r.is_err(), "reset: {r:?}");
    let ok = call(&mut c, "GET", "/healthz", &[], &[]).await;
    assert_eq!(ok.status, 200, "the connection still serves");
    drop(e.app);
}

/// A router answer whose client takes nothing is read no further ahead
/// than the response credit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_the_client_doesnt_take_isnt_read_ahead() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static MADE: AtomicUsize = AtomicUsize::new(0);
    let chunk = Bytes::from(vec![1u8; 64 << 10]);
    let big = axum::Router::new().route(
        "/big",
        axum::routing::get(move || {
            let chunk = chunk.clone();
            async move {
                let s = futures::stream::repeat_with(move || {
                    MADE.fetch_add(chunk.len(), Ordering::Relaxed);
                    Ok::<_, std::io::Error>(chunk.clone())
                });
                axum::body::Body::from_stream(s)
            }
        }),
    );
    let e = start_with(big).await;
    let mut c = Raw::open(e.h2c, &[(f::SETTINGS_INITIAL_WINDOW_SIZE, 0)]).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 1, &request_block("/big", &[]))).await;
    c.frames(Duration::from_millis(800)).await;
    let made = MADE.load(Ordering::Relaxed);
    let credit = marco_server::h2c::conn::RESPONSE_CREDIT;
    assert!(made <= credit + (256 << 10), "{made} bytes made for a client that took none");
    drop(e.app);
}

/// Resets past the budget (rapid reset) close the connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rapid_resets_close_the_connection() {
    let e = start().await;
    let mut c = Raw::open(e.h2c, &[]).await;
    let mut b = Vec::new();
    for i in 0..1100u32 {
        let s = 1 + 2 * i;
        b.extend(frame(f::HEADERS, f::END_HEADERS, s, &request_block("/healthz", &[])));
        b.extend(frame(f::RST_STREAM, 0, s, &(Code::Cancel as u32).to_be_bytes()));
    }
    c.send(&b).await;
    let got = c.frames(Duration::from_millis(500)).await;
    assert_eq!(goaway(&got), Some(Code::EnhanceYourCalm as u32));
    drop(e.app);
}

/// Calls cancelled after their answers began (a client's deadlines in a
/// storage stall) don't count against the reset budget: 2,000 in a burst,
/// and the connection serves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancels_after_the_answer_began_dont_trip_the_budget() {
    let e = start().await;
    let mut c = Raw::open(e.h2c, &[(f::SETTINGS_INITIAL_WINDOW_SIZE, 0)]).await;
    let mut b = Vec::new();
    for i in 0..2000u32 {
        let s = 1 + 2 * i;
        b.extend(grpc_has(s, 1 + i % 100));
        b.extend(frame(f::RST_STREAM, 0, s, &(Code::Cancel as u32).to_be_bytes()));
    }
    c.send(&b).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 4001, &request_block("/healthz", &[]))).await;
    c.send(&frame(f::WINDOW_UPDATE, 0, 4001, &1_000_000u32.to_be_bytes())).await;
    let got = c.frames(Duration::from_millis(500)).await;
    assert_eq!(goaway(&got), None);
    assert!(got.iter().any(|x| x.0 == f::DATA && x.2 == 4001 && x.3 == b"ok\n"), "served after the cancels");
    drop(e.app);
}

/// An answer done before its request ends the stream and resets it with
/// NO_ERROR (§8.1); trailers already on their way are let go, but ones with
/// a pseudo-header are still the stream's PROTOCOL_ERROR (h2spec
/// 8.1.2.1/3). The connection serves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trailers_after_an_early_answer() {
    let e = start().await;
    let post = {
        let mut b = vec![0x83, 0x86, 0x04, 8];
        b.extend_from_slice(b"/healthz");
        b
    };
    let ended = |got: &[(u8, u8, u32, Vec<u8>)], s: u32| got.iter().any(|x| x.2 == s && x.1 & f::END_STREAM != 0);
    let mut c = Raw::open(e.h2c, &[]).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS, 1, &post)).await;
    let got = c.frames(Duration::from_millis(300)).await;
    assert!(ended(&got, 1), "the answer ends the stream: {got:?}");
    assert_eq!(rst(&got, 1), Some(Code::NoError as u32), "{got:?}");
    let trailers = [0x00, 0x03, b'x', b'-', b't', 0x01, b'1'];
    c.send(&frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 1, &trailers)).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 3, &request_block("/healthz", &[]))).await;
    let got = c.frames(Duration::from_millis(300)).await;
    assert_eq!(goaway(&got), None, "{got:?}");
    assert_eq!(rst(&got, 1), None, "well-formed trailers are let go: {got:?}");
    assert!(got.iter().any(|x| x.0 == f::HEADERS && x.2 == 3));
    // a pseudo-header in the trailers: the stream's PROTOCOL_ERROR, the connection fine
    let mut c = Raw::open(e.h2c, &[]).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS, 1, &post)).await;
    c.frames(Duration::from_millis(200)).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 1, &[0x82])).await;
    let got = c.frames(Duration::from_millis(300)).await;
    assert_eq!(rst(&got, 1), Some(Code::Protocol as u32), "{got:?}");
    assert_eq!(goaway(&got), None, "{got:?}");
    // a second HEADERS without END_STREAM isn't trailers: the same
    let mut c = Raw::open(e.h2c, &[]).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS, 1, &post)).await;
    c.frames(Duration::from_millis(200)).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS, 1, &trailers)).await;
    let got = c.frames(Duration::from_millis(300)).await;
    assert_eq!(rst(&got, 1), Some(Code::Protocol as u32), "{got:?}");
    drop(e.app);
}

/// A :path that doesn't start with '/' is malformed: it can't turn into
/// another authority.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_path_without_its_slash_is_malformed() {
    let e = start().await;
    // with an :authority, "http://{authority}{path}" would read as userinfo and another host
    let mut b = vec![0x82, 0x86, 0x01, 11];
    b.extend_from_slice(b"marco.local");
    b.extend_from_slice(&[0x04, 13]);
    b.extend_from_slice(b"@evil/healthz");
    let got = raw(e.h2c, &frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 1, &b)).await;
    assert_eq!(rst(&got, 1), Some(Code::Protocol as u32), "{got:?}");
    drop(e.app);
}

/// A header list past what the connection announced gets 431, and the
/// connection's table stays in step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_header_list_gets_431() {
    let e = start().await;
    let mut c = Raw::open(e.h2c, &[]).await;
    // one big entry indexed, then sent five times by its index: a small block, a long list
    let mut b = request_block("/healthz", &[0x40, 0x03, b'x', b'-', b'b', 0x7f, 0xa1, 0x1e]);
    b.extend(vec![b'v'; 4000]);
    b.extend([0xbe; 5]);
    let mut d = marco_server::h2c::hpack::Decoder::<()>::new(4096);
    c.send(&frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 1, &b)).await;
    c.send(&frame(f::HEADERS, f::END_HEADERS | f::END_STREAM, 3, &request_block("/healthz", &[]))).await;
    let got = c.frames(Duration::from_millis(300)).await;
    assert_eq!(goaway(&got), None, "{got:?}");
    let heads = decode_all(&mut d, &got).unwrap();
    let status = |s: u32| {
        heads.iter().find(|h| h.0 == s).and_then(|h| h.1.iter().find(|f| f.0 == ":status")).map(|f| f.1.clone())
    };
    assert_eq!(status(1).as_deref(), Some("431"));
    assert_eq!(status(3).as_deref(), Some("200"));
    drop(e.app);
}
