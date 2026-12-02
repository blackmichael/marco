//! The fast path answers byte for byte as the router does. A replayed mix
//! of every fast method, and the requests it must leave to the router, go
//! through both (the router alone, and the fast path in front of it), in
//! Connect's and gRPC's framing, and their statuses, headers, bodies and
//! trailers are compared.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::ConnectInfo;
use buffa::Message;
use futures::StreamExt;
use http::{Request, Response, StatusCode};
use http_body_util::BodyExt;
use marco_core::Status;
use marco_proto::v1::*;
use marco_server::app::{App, Config, SourceReport};
use marco_server::fast::{self, Fast, FastSvc};
use marco_server::peer::Peer;
use marco_server::synth::{did, list_uri, tid, uri, BLOCK, FOLLOW, LISTITEM};
use tower::ServiceExt;

const N: u32 = 2000;

/// follow and block as shipped, a private relationship among the defaults,
/// and block_by_list, which the fast path leaves to the router.
const RELATIONSHIPS: &str = r#"
[[relationship]]
name = "follow"
kind = "direct"
relation = "follow"

[[relationship]]
name = "block"
kind = "direct"
relation = "block"
blocks = true

[[relationship]]
name = "followed_privately"
kind = "direct"
relation = "follow"
private = true
"#;

const WITH_LISTS: &str = r#"
[[relationship]]
name = "block_by_list"
kind = "list"
subscription = "listblock"
membership = "listitem"
list_filter = "modlist"
blocks = true
"#;

struct Env {
    app: Arc<App>,
    _dir: tempfile::TempDir,
}

/// DIDs whose accounts are taken down: in the snapshot, and after open.
fn taken_down() -> Vec<String> {
    vec![did(3), did(7), did(11), did(2)]
}

/// bsky's relations with a list subscription (`listblock`) and a list's
/// purpose (`modlist`).
const RELATIONS: &str = r#"
[[relation]]
name = "follow"
collection = "app.bsky.graph.follow"
subject = "subject"

[[relation]]
name = "block"
collection = "app.bsky.graph.block"
subject = "subject"

[[relation]]
name = "listitem"
collection = "app.bsky.graph.listitem"
subject = "subject"
list = "list"

[[relation]]
name = "listblock"
collection = "app.bsky.graph.listblock"
subject = "subject"
subject_collection = "app.bsky.graph.list"

[[relation]]
name = "modlist"
collection = "app.bsky.graph.list"
subject = "$self"
when = { purpose = "app.bsky.graph.defs#modlist" }
"#;

/// synth's graph (long-tailed follows, 0 following everyone and everyone
/// following 1, some blocks, lists on every 8th actor), with list blocks
/// and mod lists.
fn graph() -> marco_core::Graph {
    let mut g = marco_core::Graph::new(marco_core::Relations::parse_toml(RELATIONS).unwrap());
    g.shards = 4;
    let mut r = Rng(0x2545_f491_4f6c_dd1d);
    let mut t = 0u64;
    let mut key = || {
        t += 1;
        tid(t, 0)
    };
    for a in 0..N {
        let ad = did(a);
        let deg = if a == 0 { N as u64 - 1 } else { (4000 / (r.below(1000) + 1)).min(N as u64 - 1) };
        for j in 0..deg {
            let s = if a == 0 { j as u32 + 1 } else { r.below(N as u64) as u32 };
            if s != a {
                g.add(&uri(&ad, FOLLOW, &key()), &did(s)).unwrap();
            }
        }
        if a != 1 {
            g.add(&uri(&ad, FOLLOW, &key()), &did(1)).unwrap();
        }
        if r.below(8) == 0 {
            g.add(&uri(&ad, BLOCK, &key()), &did(r.below(N as u64) as u32)).unwrap();
        }
        if a % 8 == 2 {
            for l in 0..2 {
                let lu = list_uri(&ad, l);
                for _ in 0..1 + r.below(30) {
                    g.add_rec(&uri(&ad, LISTITEM, &key()), &did(r.below(N as u64) as u32), Some(&lu), 0).unwrap();
                }
                if l == 0 {
                    g.add(&lu, &lu).unwrap();
                }
            }
        }
        if a % 13 == 5 {
            let owner = 2 + 8 * r.below(N as u64 / 8) as u32;
            g.add(&uri(&ad, "app.bsky.graph.listblock", &key()), &list_uri(&did(owner), 0)).unwrap();
        }
    }
    g
}

fn open(relationships: &str) -> Env {
    open_with(relationships, 256)
}

/// `open`, answers of `compress_min` bytes and more compressed.
fn open_with(relationships: &str, compress_min: usize) -> Env {
    open_on(relationships, compress_min, 0)
}

/// `open_with`, the API served on `api_threads` threads of its own.
fn open_on(relationships: &str, compress_min: usize, api_threads: usize) -> Env {
    let dir = tempfile::tempdir().unwrap();
    let snap = dir.path().join("snap");
    let mut g = graph();
    for d in &taken_down()[..3] {
        g.set_status(d, Some(Status::Takendown), 1).unwrap();
    }
    g.write_snapshot(&snap).unwrap();
    let app = App::open(Config {
        relationships: Some(relationships.into()),
        compress_min_bytes: compress_min,
        api_threads,
        ..Config::new(snap)
    })
    .unwrap();
    Env { app, _dir: dir }
}

#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: StatusCode,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    trailers: Vec<(String, String)>,
}

fn pairs(h: &http::HeaderMap) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> =
        h.iter().map(|(k, v)| (k.to_string(), String::from_utf8_lossy(v.as_bytes()).into_owned())).collect();
    v.sort();
    v
}

async fn collect(res: Response<Body>) -> Answer {
    let (parts, mut body) = res.into_parts();
    let mut out = Vec::new();
    let mut trailers = Vec::new();
    while let Some(f) = body.frame().await {
        let f = f.unwrap();
        match f.into_data() {
            Ok(d) => out.extend_from_slice(&d),
            Err(f) => trailers = pairs(&f.into_trailers().unwrap()),
        }
    }
    Answer { status: parts.status, headers: pairs(&parts.headers), body: out, trailers }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord)]
enum Wire {
    Connect,
    Grpc,
}

struct Call {
    method: &'static str,
    body: Vec<u8>,
    headers: Vec<(&'static str, String)>,
    /// The request as sent, framing and all, when it isn't `body` framed.
    raw: Option<(Vec<u8>, &'static str)>,
}

impl Call {
    fn new(method: &'static str, body: Vec<u8>) -> Call {
        Call { method, body, headers: Vec::new(), raw: None }
    }

    fn header(mut self, k: &'static str, v: &str) -> Call {
        self.headers.push((k, v.into()));
        self
    }

    fn request(&self, wire: Wire) -> Request<Body> {
        let (body, ct) = match (&self.raw, wire) {
            (Some((b, ct)), _) => (b.clone(), *ct),
            (None, Wire::Connect) => (self.body.clone(), "application/proto"),
            (None, Wire::Grpc) => {
                let mut b = vec![0];
                b.extend_from_slice(&(self.body.len() as u32).to_be_bytes());
                b.extend_from_slice(&self.body);
                (b, "application/grpc")
            }
        };
        let mut r = Request::post(format!("http://marco.local/marco.v1.Graph/{}", self.method))
            .header(http::header::CONTENT_TYPE, ct);
        if wire == Wire::Grpc {
            r = r.header("te", "trailers");
        }
        for (k, v) in &self.headers {
            r = r.header(*k, v);
        }
        r.body(Body::from(body)).unwrap()
    }
}

struct Paths {
    router: axum::Router,
    fast: FastSvc<axum::Router>,
}

impl Paths {
    fn new(app: &Arc<App>) -> Paths {
        let peer = ConnectInfo(Peer::from(SocketAddr::from(([127, 0, 0, 1], 1))));
        let router = marco_server::api_router(app).layer(axum::Extension(peer));
        Paths { fast: FastSvc::new(Fast::new(app.clone()), router.clone()), router }
    }

    /// Both paths' answers, and whether the fast path answered it.
    async fn both(&self, c: &Call, wire: Wire) -> (Answer, Answer, bool) {
        let slow = collect(self.router.clone().oneshot(c.request(wire)).await.unwrap()).await;
        let before = fast::served_here();
        let quick = collect(self.fast.clone().oneshot(c.request(wire)).await.unwrap()).await;
        (slow, quick, fast::served_here() > before)
    }

    /// Asserts both paths answer `c` alike in both framings; returns
    /// whether the fast path answered each.
    async fn same(&self, what: &str, c: &Call) -> [bool; 2] {
        let mut took = [false; 2];
        for (i, wire) in [Wire::Connect, Wire::Grpc].into_iter().enumerate() {
            let (slow, quick, f) = self.both(c, wire).await;
            assert_eq!(slow, quick, "{what} ({wire:?}): the paths differ");
            took[i] = f;
        }
        took
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
        &v[self.below(v.len() as u64) as usize]
    }
}

/// A DID or URI the mix asks about: mostly known accounts, the hot two
/// (0 follows everyone, everyone follows 1), taken-down accounts, lists,
/// and some the graph doesn't hold.
fn actor(r: &mut Rng) -> String {
    match r.below(20) {
        0 => did(0),
        1 => did(1),
        2 => r.pick(&taken_down()).clone(),
        3 => did(N + 1 + r.below(50) as u32),
        4 => list_uri(&did(2), 0),
        5 => list_uri(&did(10 + 8 * r.below(20) as u32), 0),
        6 if r.below(4) == 0 => "not a did".into(),
        6 => String::new(),
        _ => did(r.below(N as u64) as u32),
    }
}

fn rels(r: &mut Rng, choices: &[&[&str]]) -> Vec<String> {
    r.pick(choices).iter().map(|s| s.to_string()).collect()
}

fn side(r: &mut Rng) -> ListSide {
    let rel = *r.pick(&["follow", "follow", "block", "listitem", "listblock", "nope"]);
    ListSide { rel: rel.into(), dir: (r.below(3) as i32).into(), actor: actor(r), ..Default::default() }
}

/// One random request of each method, `i` picking the variant.
fn mix(r: &mut Rng) -> Vec<(&'static str, Vec<u8>)> {
    let n = |r: &mut Rng, max: u64| r.below(max + 1) as usize;
    let mut v = Vec::new();
    let has = HasRequest {
        rel: r.pick(&["follow", "follow", "block", "listitem", "listblock", "modlist", "", "nope"]).to_string(),
        from: actor(r),
        to: actor(r),
        ..Default::default()
    };
    v.push(("Has", has.encode_to_vec()));
    // a real hit
    let a = r.below(N as u64) as u32;
    let hit = HasRequest { rel: "follow".into(), from: did(0), to: did(a), ..Default::default() };
    v.push(("Has", hit.encode_to_vec()));
    let mut rq = RelationshipsRequest {
        actor: actor(r),
        others: (0..n(r, 40)).map(|_| actor(r)).collect(),
        rels: rels(
            r,
            &[
                &["follow", "block"],
                &["follow", "block"],
                &[],
                &["follow"],
                &["followed_privately", "block"],
                &["block_by_list"],
                &["nope"],
            ],
        ),
        ..Default::default()
    };
    if r.below(10) == 0 {
        rq.others.extend((0..60).map(|_| actor(r)));
    }
    if r.below(15) == 0 {
        rq.via.push(Via {
            source: Some(marco_proto::v1::__buffa::oneof::via::Source::Rel("listblock".into())),
            members: "listitem".into(),
            dir: marco_proto::v1::Dir::DIR_OUT.into(),
            ..Default::default()
        });
    }
    v.push(("Relationships", rq.encode_to_vec()));
    // the hot actor's view of others it follows
    let fol = RelationshipsRequest {
        actor: did(0),
        others: (0..n(r, 30)).map(|_| did(r.below(N as u64) as u32)).collect(),
        rels: vec!["follow".into(), "block".into()],
        ..Default::default()
    };
    v.push(("Relationships", fol.encode_to_vec()));
    let bp = BlockPairsRequest {
        pairs: (0..n(r, 30)).map(|_| BlockPair { a: actor(r), b: actor(r), ..Default::default() }).collect(),
        rels: rels(r, &[&["block"], &["block"], &[], &["follow"], &["listitem"], &["listblock"], &["block_by_list"]]),
        uris: r.below(3) == 0,
        ..Default::default()
    };
    v.push(("BlockPairs", bp.encode_to_vec()));
    let lo = ListOutRequest {
        rel: r.pick(&["follow", "follow", "block", "listitem", "listblock", "nope"]).to_string(),
        actor: actor(r),
        limit: *r.pick(&[0, 1, 5, 10, 50, 2000]),
        distinct: r.below(3) == 0,
        cursor: if r.below(4) == 0 { "3jzfcijpj2z2a".into() } else { String::new() },
        ..Default::default()
    };
    v.push(("ListOut", lo.encode_to_vec()));
    let li = ListInRequest {
        rel: r.pick(&["follow", "follow", "block", "nope"]).to_string(),
        subject: actor(r),
        limit: *r.pick(&[0, 1, 5, 10, 50, 2000]),
        cursor: if r.below(4) == 0 { actor(r) } else { String::new() },
        ..Default::default()
    };
    v.push(("ListIn", li.encode_to_vec()));
    let co = CountsRequest {
        actors: (0..n(r, 8)).map(|_| actor(r)).collect(),
        rels: rels(r, &[&["follow"], &[], &["follow", "block"], &["listblock", "modlist"], &["nope"]]),
        ..Default::default()
    };
    v.push(("Counts", co.encode_to_vec()));
    let is = IntersectRequest {
        a: side(r).into(),
        b: side(r).into(),
        limit: *r.pick(&[0, 1, 5, 100]),
        op: (*r.pick(&[0i32, 1, 1, 2, 9])).into(),
        cursor: match r.below(6) {
            0 => actor(r),
            1 => did(N + 77),
            _ => String::new(),
        },
        count: r.below(2) == 0,
        count_limit: *r.pick(&[0, 0, 3, 50000]),
        ..Default::default()
    };
    v.push(("Intersect", is.encode_to_vec()));
    let drop = |r: &mut Rng| match r.below(8) {
        0 => FilterDrop { member_of: side(r).into(), ..Default::default() },
        1 => {
            FilterDrop { rel: "block_by_list".into(), dir: marco_proto::v1::Dir::DIR_OUT.into(), ..Default::default() }
        }
        2 => FilterDrop { rel: "follow".into(), dir: (r.below(3) as i32).into(), ..Default::default() },
        _ => FilterDrop { rel: "block".into(), dir: (1 + r.below(2) as i32).into(), ..Default::default() },
    };
    let fi = FilterRequest {
        viewer: actor(r),
        actors: (0..n(r, 60)).map(|_| actor(r)).collect(),
        drop: (0..n(r, 3)).map(|_| drop(r)).collect(),
        ..Default::default()
    };
    v.push(("Filter", fi.encode_to_vec()));
    v
}

/// Unknown fields after a body: a varint, a fixed64, a fixed32 and a
/// length-delimited field, all of numbers no request uses.
fn with_unknown(mut b: Vec<u8>) -> Vec<u8> {
    b.extend_from_slice(&[(20 << 3) as u8 | 0x80, 1, 0x96, 0x01]);
    b.extend_from_slice(&[(21 << 3) as u8 | 1 | 0x80, 1, 1, 2, 3, 4, 5, 6, 7, 8]);
    b.extend_from_slice(&[(22 << 3) as u8 | 5 | 0x80, 1, 9, 9, 9, 9]);
    b.extend_from_slice(&[(23 << 3) as u8 | 2 | 0x80, 1, 3, b'x', b'y', b'z']);
    b
}

#[tokio::test(flavor = "current_thread")]
async fn the_mix_answers_alike_on_both_paths() {
    // every answer compressed when the caller accepts it, then from 256 bytes
    for (config, label, min) in
        [(RELATIONSHIPS.to_string(), "direct", 0), (format!("{RELATIONSHIPS}{WITH_LISTS}"), "lists", 256)]
    {
        let env = open_with(&config, min);
        // a status set live, on top of the snapshot's
        env.app.set_status(&taken_down()[3], Some(Status::Takendown)).await.unwrap();
        let p = Paths::new(&env.app);
        let mut r = Rng(0x9e37_79b9_7f4a_7c15);
        // (method, wire) → (fast, router)
        let mut took: BTreeMap<(&str, Wire), (u32, u32)> = BTreeMap::new();
        for round in 0..150 {
            for (m, body) in mix(&mut r) {
                let mut calls = vec![Call::new(m, body.clone())];
                if round % 5 == 0 {
                    calls.push(Call::new(m, with_unknown(body.clone())));
                }
                if round % 3 == 0 {
                    calls.push(
                        Call::new(m, body.clone())
                            .header("accept-encoding", "gzip")
                            .header("grpc-accept-encoding", "gzip"),
                    );
                }
                for c in calls {
                    let t = p.same(&format!("{label} round {round} {m}"), &c).await;
                    for (wire, f) in [(Wire::Connect, t[0]), (Wire::Grpc, t[1])] {
                        let e = took.entry((m, wire)).or_default();
                        if f {
                            e.0 += 1;
                        } else {
                            e.1 += 1;
                        }
                    }
                }
            }
        }
        eprintln!("{label}: (method, framing): fast, router");
        for ((m, w), (f, s)) in &took {
            eprintln!("  {m:14} {w:?}: {f:5} {s:5}");
            assert!(*f > 0, "{label}: the fast path never answered {m} over {w:?}");
        }
    }
}

/// Pages walked by their cursors on both paths: ListOut by rkey, ListIn
/// and Intersect by DID.
#[tokio::test(flavor = "current_thread")]
async fn cursors_page_alike() {
    let env = open(RELATIONSHIPS);
    let p = Paths::new(&env.app);
    let mut cursor = String::new();
    for _ in 0..5 {
        let q = ListOutRequest {
            rel: "follow".into(),
            actor: did(0),
            limit: 37,
            cursor: cursor.clone(),
            ..Default::default()
        };
        let c = Call::new("ListOut", q.encode_to_vec());
        assert_eq!(p.same("ListOut page", &c).await, [true, true]);
        let (slow, _, _) = p.both(&c, Wire::Connect).await;
        cursor = ListOutResponse::decode(&mut &slow.body[..]).unwrap().cursor;
        assert!(!cursor.is_empty());
    }
    let mut cursor = String::new();
    for _ in 0..5 {
        let q = ListInRequest {
            rel: "follow".into(),
            subject: did(1),
            limit: 41,
            cursor: cursor.clone(),
            ..Default::default()
        };
        let c = Call::new("ListIn", q.encode_to_vec());
        assert_eq!(p.same("ListIn page", &c).await, [true, true]);
        let (slow, _, _) = p.both(&c, Wire::Connect).await;
        cursor = ListInResponse::decode(&mut &slow.body[..]).unwrap().cursor;
        assert!(!cursor.is_empty());
    }
    let mut cursor = String::new();
    let s = |dir: marco_proto::v1::Dir, a: String| ListSide {
        rel: "follow".into(),
        dir: dir.into(),
        actor: a,
        ..Default::default()
    };
    for _ in 0..3 {
        let q = IntersectRequest {
            a: s(marco_proto::v1::Dir::DIR_OUT, did(0)).into(),
            b: s(marco_proto::v1::Dir::DIR_IN, did(1)).into(),
            limit: 20,
            cursor: cursor.clone(),
            count: true,
            ..Default::default()
        };
        let c = Call::new("Intersect", q.encode_to_vec());
        assert_eq!(p.same("Intersect page", &c).await, [true, true]);
        let (slow, _, _) = p.both(&c, Wire::Connect).await;
        cursor = IntersectResponse::decode(&mut &slow.body[..]).unwrap().cursor;
        assert!(!cursor.is_empty());
    }
}

/// The requests the fast path must leave to the router, and the edges it
/// answers: which path each takes, and that the answers match.
#[tokio::test(flavor = "current_thread")]
async fn edges_take_the_right_path() {
    let env = open(&format!("{RELATIONSHIPS}{WITH_LISTS}"));
    let p = Paths::new(&env.app);
    let has = HasRequest { rel: "follow".into(), from: did(0), to: did(5), ..Default::default() }.encode_to_vec();
    let gz = {
        use std::io::Write;
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        e.write_all(&has).unwrap();
        e.finish().unwrap()
    };
    let json = br#"{"rel":"follow","from":"did:plc:x","to":"did:plc:y"}"#.to_vec();
    let rels = |names: &[&str]| RelationshipsRequest {
        actor: did(4),
        others: vec![did(5), did(3), did(6)],
        rels: names.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    };
    let mut grpc_gz = vec![1];
    grpc_gz.extend_from_slice(&(gz.len() as u32).to_be_bytes());
    grpc_gz.extend_from_slice(&gz);
    let mut dup_side = IntersectRequest {
        a: ListSide {
            rel: "follow".into(),
            dir: marco_proto::v1::Dir::DIR_OUT.into(),
            actor: did(0),
            ..Default::default()
        }
        .into(),
        b: ListSide {
            rel: "follow".into(),
            dir: marco_proto::v1::Dir::DIR_IN.into(),
            actor: did(1),
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
    .encode_to_vec();
    // `a` again: the two merge, which the router reads
    dup_side.extend_from_slice(&[0x0a, 0x02, 0x10, 0x02]);
    // (what, call, fast over Connect, fast over gRPC); None: either, as long as they match
    let (y, n) = (Some(true), Some(false));
    let cases: Vec<(&str, Call, [Option<bool>; 2])> = vec![
        ("plain Has", Call::new("Has", has.clone()), [y, y]),
        ("unknown fields", Call::new("Has", with_unknown(has.clone())), [y, y]),
        ("empty body", Call::new("Has", Vec::new()), [n, n]),
        ("truncated", Call::new("Has", has[..has.len() - 3].to_vec()), [n, n]),
        ("a field's wire type wrong", Call::new("Has", vec![0x08, 0x01]), [n, n]),
        ("a group", Call::new("Has", vec![0x0b, 0x0c]), [n, n]),
        ("bad UTF-8", Call::new("Has", vec![0x12, 0x02, 0xff, 0xfe]), [n, n]),
        ("non-minimal varint", Call::new("Has", vec![0x12, 0x81, 0x00, b'x']), [n, n]),
        (
            "taken-down from",
            Call::new(
                "Has",
                HasRequest { rel: "follow".into(), from: did(3), to: did(5), ..Default::default() }.encode_to_vec(),
            ),
            [y, y],
        ),
        (
            "taken-down list owner",
            Call::new(
                "Has",
                HasRequest { rel: "listitem".into(), from: list_uri(&did(2), 0), to: did(5), ..Default::default() }
                    .encode_to_vec(),
            ),
            [y, y],
        ),
        (
            "unknown rel",
            Call::new("Has", HasRequest { rel: "nope".into(), ..Default::default() }.encode_to_vec()),
            [n, n],
        ),
        ("empty others", Call::new("Relationships", rels(&["follow"]).encode_to_vec()), [y, y]),
        ("default relationships, a list one among them", Call::new("Relationships", rels(&[]).encode_to_vec()), [n, n]),
        (
            "a private relationship",
            Call::new("Relationships", rels(&["followed_privately", "block"]).encode_to_vec()),
            [y, y],
        ),
        (
            "101 others",
            Call::new(
                "Relationships",
                RelationshipsRequest { actor: did(4), others: (0..101).map(did).collect(), ..Default::default() }
                    .encode_to_vec(),
            ),
            [n, n],
        ),
        (
            "empty pairs",
            Call::new(
                "BlockPairs",
                BlockPairsRequest { rels: vec!["block".into()], ..Default::default() }.encode_to_vec(),
            ),
            [y, y],
        ),
        ("blocks by list by default", Call::new("BlockPairs", BlockPairsRequest::default().encode_to_vec()), [n, n]),
        ("empty Counts", Call::new("Counts", CountsRequest::default().encode_to_vec()), [y, y]),
        (
            "an unknown cursor (the read's error)",
            Call::new(
                "Intersect",
                IntersectRequest {
                    a: ListSide {
                        rel: "follow".into(),
                        dir: marco_proto::v1::Dir::DIR_OUT.into(),
                        actor: did(0),
                        ..Default::default()
                    }
                    .into(),
                    b: ListSide {
                        rel: "follow".into(),
                        dir: marco_proto::v1::Dir::DIR_IN.into(),
                        actor: did(1),
                        ..Default::default()
                    }
                    .into(),
                    cursor: did(N + 9),
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            [y, y],
        ),
        ("a side twice", Call::new("Intersect", dup_side), [n, n]),
        ("empty Filter", Call::new("Filter", FilterRequest::default().encode_to_vec()), [y, y]),
        ("Authorization", Call::new("Has", has.clone()).header("authorization", "Bearer nope"), [n, n]),
        ("Authorization, empty", Call::new("Has", has.clone()).header("authorization", ""), [n, n]),
        ("connect-protocol-version 2", Call::new("Has", has.clone()).header("connect-protocol-version", "2"), [n, y]),
        (
            "a deadline",
            Call::new("Has", has.clone()).header("connect-timeout-ms", "5000").header("grpc-timeout", "5S"),
            [y, y],
        ),
        (
            "gzip accepted",
            Call::new("Has", has.clone()).header("accept-encoding", "gzip").header("grpc-accept-encoding", "gzip"),
            [y, y],
        ),
        (
            "zstd, then gzip, accepted",
            Call::new("Has", has.clone())
                .header("accept-encoding", "zstd, gzip")
                .header("grpc-accept-encoding", "zstd,gzip"),
            [y, y],
        ),
        ("a gzip body", Call::new("Has", gz.clone()).header("content-encoding", "gzip"), [n, None]),
        (
            "a gzip message",
            Call {
                raw: Some((grpc_gz, "application/grpc")),
                ..Call::new("Has", Vec::new()).header("grpc-encoding", "gzip")
            },
            [n, n],
        ),
        ("JSON", Call { raw: Some((json, "application/json")), ..Call::new("Has", Vec::new()) }, [n, n]),
        (
            "grpc+proto",
            Call {
                raw: Some((
                    {
                        let mut b = vec![0];
                        b.extend_from_slice(&(has.len() as u32).to_be_bytes());
                        b.extend_from_slice(&has);
                        b
                    },
                    "application/grpc+proto",
                )),
                ..Call::new("Has", Vec::new())
            },
            [y, y],
        ),
        (
            "a gRPC frame that lies about its length",
            Call { raw: Some((vec![0, 0, 0, 0, 9, 1], "application/grpc")), ..Call::new("Has", Vec::new()) },
            [n, n],
        ),
        (
            "EdgesAmong",
            Call::new(
                "EdgesAmong",
                EdgesAmongRequest { actors: vec![did(0), did(1)], ..Default::default() }.encode_to_vec(),
            ),
            [n, n],
        ),
    ];
    for (what, c, want) in &cases {
        let got = p.same(what, c).await;
        eprintln!("{what:48} connect: {:6} grpc: {}", path(got[0]), path(got[1]));
        for (g, w) in got.iter().zip(want) {
            assert!(w.is_none_or(|w| w == *g), "{what}: (Connect, gRPC) fast: {got:?}, want {want:?}");
        }
    }

    // a GET for the idempotent methods stays the router's
    let get =
        Request::get("http://marco.local/marco.v1.Graph/Has?encoding=proto&message=").body(Body::empty()).unwrap();
    let before = fast::served_here();
    let a = collect(p.fast.clone().oneshot(get).await.unwrap()).await;
    assert_eq!(fast::served_here(), before);
    let get =
        Request::get("http://marco.local/marco.v1.Graph/Has?encoding=proto&message=").body(Body::empty()).unwrap();
    assert_eq!(a, collect(p.router.clone().oneshot(get).await.unwrap()).await);

    // before ready: the router's refusal, counted as it counts it
    env.app.expect_source("feed");
    let c = Call::new("Has", has.clone());
    let reads = env.app.reads_before_ready.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(p.same("not ready", &c).await, [false, false]);
    let (slow, _, _) = p.both(&c, Wire::Connect).await;
    assert_eq!(slow.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(env.app.reads_before_ready.load(std::sync::atomic::Ordering::Relaxed), reads + 6);
    env.app.report_source("feed", SourceReport::default());
    assert_eq!(p.same("ready again", &c).await, [true, true]);
}

/// Through the drain, HTTP/2 stays on the fast path until its GOAWAY, and
/// HTTP/1 goes to the router, whose layer closes the connection. An HTTP/1
/// request the fast path took before the drain closes its connection too.
#[tokio::test(flavor = "current_thread")]
async fn the_drain_leaves_http2_fast() {
    let env = open(RELATIONSHIPS);
    let p = Paths::new(&env.app);
    let c = Call::new("Counts", CountsRequest { actors: vec![did(4)], ..Default::default() }.encode_to_vec());
    let with = |wire, v: http::Version| {
        let mut r = c.request(wire);
        *r.version_mut() = v;
        r
    };
    // a body that arrives in two parts, the drain starting between them
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<bytes::Bytes, std::io::Error>>();
    let body = c.body.clone();
    tx.send(Ok(body[..3].to_vec().into())).unwrap();
    let r = Request::post("http://marco.local/marco.v1.Graph/Counts")
        .header(http::header::CONTENT_TYPE, "application/proto")
        .version(http::Version::HTTP_11)
        .body(Body::from_stream(tokio_stream_of(rx)))
        .unwrap();
    let before = fast::served_here();
    let pending = tokio::spawn(p.fast.clone().oneshot(r));
    tokio::task::yield_now().await;
    env.app.drain.lame_duck();
    tx.send(Ok(body[3..].to_vec().into())).unwrap();
    drop(tx);
    let late = collect(pending.await.unwrap().unwrap()).await;
    assert_eq!(fast::served_here(), before + 1, "taken before the drain");
    assert!(late.headers.contains(&("connection".into(), "close".into())), "{:?}", late.headers);
    for wire in [Wire::Connect, Wire::Grpc] {
        let before = fast::served_here();
        let quick = collect(p.fast.clone().oneshot(with(wire, http::Version::HTTP_2)).await.unwrap()).await;
        assert_eq!(fast::served_here(), before + 1, "{wire:?}: HTTP/2 stays fast through the drain");
        assert_eq!(quick, collect(p.router.clone().oneshot(with(wire, http::Version::HTTP_2)).await.unwrap()).await);
        quick.headers.iter().for_each(|h| assert_ne!(h.0, "connection"));
        let before = fast::served_here();
        let slow = collect(p.fast.clone().oneshot(with(wire, http::Version::HTTP_11)).await.unwrap()).await;
        assert_eq!(fast::served_here(), before, "{wire:?}: HTTP/1 goes to the router while draining");
        assert_eq!(slow, collect(p.router.clone().oneshot(with(wire, http::Version::HTTP_11)).await.unwrap()).await);
    }
}

fn tokio_stream_of(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<Result<bytes::Bytes, std::io::Error>>,
) -> impl futures::Stream<Item = Result<bytes::Bytes, std::io::Error>> {
    futures::stream::poll_fn(move |cx| rx.poll_recv(cx))
}

/// A body still arriving at the deadline is the router's deadline_exceeded,
/// in both framings, answered without handing the request on.
#[tokio::test(flavor = "current_thread")]
async fn a_body_past_its_deadline_times_out_alike() {
    let env = open(RELATIONSHIPS);
    let p = Paths::new(&env.app);
    let has = HasRequest { rel: "follow".into(), from: did(0), to: did(5), ..Default::default() }.encode_to_vec();
    for (wire, ct, header, timeout) in [
        (Wire::Connect, "application/proto", "connect-timeout-ms", "50"),
        (Wire::Grpc, "application/grpc", "grpc-timeout", "50m"),
    ] {
        let stalled = || {
            let first = if wire == Wire::Grpc {
                let mut b = vec![0];
                b.extend_from_slice(&(has.len() as u32).to_be_bytes());
                b.extend_from_slice(&has[..2]);
                b
            } else {
                has[..2].to_vec()
            };
            let s = futures::stream::iter([Ok::<_, std::io::Error>(bytes::Bytes::from(first))])
                .chain(futures::stream::pending());
            Request::post("http://marco.local/marco.v1.Graph/Has")
                .header(http::header::CONTENT_TYPE, ct)
                .header(header, timeout)
                .body(Body::from_stream(s))
                .unwrap()
        };
        let slow = collect(p.router.clone().oneshot(stalled()).await.unwrap()).await;
        let before = fast::served_here();
        let quick = collect(p.fast.clone().oneshot(stalled()).await.unwrap()).await;
        assert_eq!(fast::served_here(), before + 1, "{wire:?}: answered on the fast path");
        assert_eq!(slow, quick, "{wire:?}");
        let failed = slow.status != StatusCode::OK || slow.headers.iter().any(|(k, v)| k == "grpc-status" && v == "4");
        assert!(failed, "{wire:?}: deadline_exceeded: {slow:?}");
    }
}

fn path(fast: bool) -> &'static str {
    if fast {
        "fast"
    } else {
        "router"
    }
}

/// Fast answers count in the RPC histograms as the router's do.
#[tokio::test(flavor = "current_thread")]
async fn fast_answers_are_counted() {
    let env = open(RELATIONSHIPS);
    let p = Paths::new(&env.app);
    let rpc = marco_server::metrics::RPC_SECONDS.with_label_values(&["Graph/Counts", "fast"]);
    let pages = marco_server::metrics::REQUEST_PAGES.with_label_values(&["Graph/Counts"]);
    let (n, m) = (rpc.get_sample_count(), pages.get_sample_count());
    let c = Call::new("Counts", CountsRequest { actors: vec![did(0)], ..Default::default() }.encode_to_vec());
    let before = fast::served_here();
    let res = p.fast.clone().oneshot(c.request(Wire::Grpc)).await.unwrap();
    collect(res).await;
    assert_eq!(fast::served_here(), before + 1);
    // other tests in this process count Counts too
    assert!(rpc.get_sample_count() > n);
    assert!(pages.get_sample_count() > m);
    let text = {
        let mut buf = Vec::new();
        prometheus::Encoder::encode(&prometheus::TextEncoder::new(), &prometheus::gather(), &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    };
    assert!(text.contains(r#"marco_rpc_seconds_bucket{path="fast",rpc="Graph/Counts",le="0.000001"}"#), "{text}");
    assert!(text.contains(r#"marco_store_request_rounds_count{rpc="Graph/Counts"}"#));
    assert!(text.contains(r#"marco_op_seconds_count{op="counts",rel="follow"}"#));
}

/// Over a socket, HTTP/2 and HTTP/1.1: a run of answers on one connection,
/// empty messages among them (a miss's Has), each as the router writes it.
/// More than a connection's 200 streams: a stream the server never closes
/// shows as refused ones. On the shared runtime and on `--api-threads`, which
/// the drain stops like any listener.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answers_cross_a_socket() {
    for threads in [0, 3] {
        let env = open_on(RELATIONSHIPS, 256, threads);
        let app = env.app.clone();
        let ui = Arc::new(marco_server::ui::Ui::load(None).unwrap());
        let (api, _) = marco_server::serve(app.clone(), ui).await.unwrap();
        let p = Paths::new(&app);
        let h2 = reqwest::Client::builder().http2_prior_knowledge().build().unwrap();
        let h1 = reqwest::Client::builder().http1_only().build().unwrap();
        for (i, c) in [h2, h1].iter().enumerate() {
            for k in 0..300u32 {
                // misses (an empty message) and hits, alternating
                let to = if k % 2 == 0 { did(N + 3 + k) } else { did(1 + k) };
                let call = Call::new(
                    "Has",
                    HasRequest { rel: "follow".into(), from: did(0), to, ..Default::default() }.encode_to_vec(),
                );
                for wire in [Wire::Connect, Wire::Grpc] {
                    let r = call.request(wire);
                    let mut req = c.post(format!("http://{api}{}", r.uri().path()));
                    for (k, v) in r.headers() {
                        req = req.header(k, v);
                    }
                    let body = r.into_body().collect().await.unwrap().to_bytes();
                    let res = req
                        .body(body)
                        .send()
                        .await
                        .unwrap_or_else(|e| panic!("{threads} threads, client {i}, call {k}, {wire:?}: {e:?}"));
                    assert_eq!(res.status(), StatusCode::OK);
                    let got = res.bytes().await.unwrap();
                    let want = collect(p.router.clone().oneshot(call.request(wire)).await.unwrap()).await;
                    assert_eq!(got[..], want.body[..], "{threads} threads, client {i}, call {k}, {wire:?}");
                }
            }
        }
        assert!(app.drain.stop(std::time::Duration::from_secs(5)).await, "{threads} threads: stopped in time");
        let refused = async {
            while tokio::net::TcpStream::connect(api).await.is_ok() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), refused)
            .await
            .unwrap_or_else(|_| panic!("{threads} threads: the listener still takes connections after the stop"));
    }
}
