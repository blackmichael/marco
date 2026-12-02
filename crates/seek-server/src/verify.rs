//! Handle verification: a handle is indexed only when it resolves back to
//! the DID that claims it, both ways, as the reference AppView checks before
//! it shows a handle. The DID's document (PLC, or did:web's) names the handle
//! in `alsoKnownAs`, and the handle names the DID by DNS TXT
//! `_atproto.<handle>` or `https://<handle>/.well-known/atproto-did` (DNS
//! wins when both answer). Every check is rate-limited: PLC directory reads
//! on their own limit, and the handle lookups, which reach hosts the handles'
//! owners chose, on another.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use hickory_resolver::proto::rr::RData;
use seek_core::did::{key_of, DidKey};
use tokio::sync::Mutex;
use vlatproto::did_resolver::{DidResolver, ResolveError};

use crate::metrics::*;

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_WELL_KNOWN: usize = 2048;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The DID's current handle, verified both ways.
    Valid(String),
    /// No handle that resolves back: index the actor with none.
    Invalid,
    /// Couldn't tell (a timeout, a host down): keep what was there, try again later.
    Unknown,
}

/// Spaces calls `rate` a second apart, shared by every caller.
pub struct Limiter {
    every: Duration,
    next: Mutex<Instant>,
}

impl Limiter {
    pub fn new(rate: f64) -> Limiter {
        Limiter { every: Duration::from_secs_f64(1.0 / rate.max(0.001)), next: Mutex::new(Instant::now()) }
    }

    pub async fn wait(&self) {
        let at = {
            let mut n = self.next.lock().await;
            let now = Instant::now();
            let at = (*n).max(now);
            *n = at + self.every;
            at
        };
        tokio::time::sleep_until(at.into()).await;
    }
}

pub struct Verifier {
    docs: DidResolver,
    dns: Option<hickory_resolver::TokioResolver>,
    plc: Limiter,
    lookups: Limiter,
    insecure: bool,
}

impl Verifier {
    /// `insecure` allows http and private addresses (tests only).
    pub fn new(plc_url: &str, plc_rate: f64, lookup_rate: f64, insecure: bool) -> Verifier {
        Verifier {
            docs: DidResolver::new(plc_url, insecure),
            dns: hickory_resolver::TokioResolver::builder_tokio().and_then(|b| b.build()).ok(),
            plc: Limiter::new(plc_rate),
            lookups: Limiter::new(lookup_rate),
            insecure,
        }
    }

    /// The DID's verified handle now.
    pub async fn check(&self, did: &str) -> Outcome {
        let t = Instant::now();
        if did.starts_with("did:plc:") {
            self.plc.wait().await;
        } else {
            self.lookups.wait().await;
        }
        self.docs.invalidate(did);
        let doc = match self.docs.resolve(did).await {
            Ok(d) => d,
            Err(ResolveError::NotFound(_)) | Err(ResolveError::BadDid(_)) => {
                count("mismatch", "did_doc", t);
                return Outcome::Invalid;
            }
            Err(ResolveError::Failed(..)) => {
                count("error", "did_doc", t);
                return Outcome::Unknown;
            }
        };
        count("ok", "did_doc", t);
        let claimed = doc
            .get("alsoKnownAs")
            .and_then(|a| a.as_array())
            .and_then(|a| a.iter().filter_map(|v| v.as_str()).find_map(|s| s.strip_prefix("at://")))
            .map(|h| h.to_ascii_lowercase());
        let Some(handle) = claimed.filter(|h| seek_core::did::valid_handle(h)) else {
            return Outcome::Invalid;
        };
        self.lookups.wait().await;
        let t = Instant::now();
        let (dns, https) = tokio::join!(txt_did(&handle, self.dns.as_ref()), self.well_known(&handle));
        let res = |got: &Lookup| match got {
            Ok(Some(d)) if d == did => "ok",
            Ok(_) => "mismatch",
            Err(()) => "error",
        };
        count(res(&dns), "dns", t);
        if !matches!(&dns, Ok(Some(_))) {
            count(res(&https), "well_known", t);
        }
        check_handle(did, handle, dns, https)
    }

    async fn well_known(&self, handle: &str) -> Lookup {
        let req = vlatproto::http::guarded(self.insecure)
            .get(&format!("https://{handle}/.well-known/atproto-did"))
            .map_err(|_| ())?;
        let resp = match tokio::time::timeout(TIMEOUT, req.send()).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(_)) | Err(_) => return self.failed_well_known(handle).await,
        };
        if resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            VERIFY_CHECKS.with_label_values(&["rate_limited", "well_known"]).inc();
            return Err(());
        }
        if resp.status().is_server_error() || resp.status() == reqwest::StatusCode::REQUEST_TIMEOUT {
            return Err(());
        }
        if !resp.status().is_success() {
            return Ok(None);
        }
        let Some(body) = tokio::time::timeout(TIMEOUT, read_capped(resp, MAX_WELL_KNOWN)).await.map_err(|_| ())??
        else {
            return Ok(None);
        };
        let Ok(s) = String::from_utf8(body) else { return Ok(None) };
        let line = s.lines().next().unwrap_or("").trim();
        Ok(line.starts_with("did:").then(|| line.to_owned()))
    }

    async fn failed_well_known(&self, handle: &str) -> Lookup {
        let resolver = self.dns.as_ref().ok_or(())?;
        // Absence of _atproto TXT does not prove that the hostname is missing.
        // NXDOMAIN for the hostname does; missing A records alone do not (it can be IPv6-only).
        match tokio::time::timeout(TIMEOUT, resolver.ipv4_lookup(format!("{handle}."))).await {
            Ok(Err(e)) if e.is_nx_domain() => Ok(None),
            _ => Err(()),
        }
    }
}

fn count(result: &str, method: &str, t: Instant) {
    VERIFY_CHECKS.with_label_values(&[result, method]).inc();
    VERIFY_SECONDS.with(&[method]).since(t);
}

type Lookup = Result<Option<String>, ()>;

fn check_handle(did: &str, handle: String, dns: Lookup, https: Lookup) -> Outcome {
    let found = match (dns, https) {
        // A DNS answer takes precedence over HTTPS, including a mismatched DID.
        (Ok(Some(d)), _) | (Ok(None), Ok(Some(d))) => d,
        (Err(()), Ok(Some(d))) if d == did => d,
        (Ok(None), Ok(None)) => return Outcome::Invalid,
        _ => return Outcome::Unknown,
    };
    if found == did {
        Outcome::Valid(handle)
    } else {
        Outcome::Invalid
    }
}

async fn txt_did(handle: &str, resolver: Option<&hickory_resolver::TokioResolver>) -> Lookup {
    let resolver = resolver.ok_or(())?;
    let lookup = match tokio::time::timeout(TIMEOUT, resolver.txt_lookup(format!("_atproto.{handle}.")))
        .await
        .map_err(|_| ())?
    {
        Ok(lookup) => lookup,
        Err(e) if e.is_nx_domain() || e.is_no_records_found() => return Ok(None),
        Err(_) => return Err(()),
    };
    let mut found = lookup
        .answers()
        .iter()
        .filter_map(|r| match &r.data {
            RData::TXT(txt) => Some(txt.txt_data.iter().map(|c| String::from_utf8_lossy(c)).collect::<String>()),
            _ => None,
        })
        .filter_map(|s| s.strip_prefix("did=").map(str::to_owned));
    // Several did= records prove nothing, as in the reference resolver.
    let first = found.next();
    Ok(if found.next().is_none() { first } else { None })
}

async fn read_capped(resp: reqwest::Response, cap: usize) -> Result<Option<Vec<u8>>, ()> {
    if resp.content_length().is_some_and(|l| l as usize > cap) {
        return Ok(None);
    }
    let mut buf = Vec::new();
    let mut s = resp.bytes_stream();
    while let Some(chunk) = s.next().await {
        let chunk = chunk.map_err(|_| ())?;
        if buf.len() + chunk.len() > cap {
            return Ok(None);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Some(buf))
}

/// A verification belongs to the queue generation that requested it.
pub struct Verification {
    pub did: Arc<str>,
    pub outcome: Outcome,
    generation: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Priority {
    Foreground,
    Background,
}

type Ticket = (Arc<str>, u64);

struct Pending {
    generation: u64,
    priority: Priority,
    queued: bool,
    failures: u32,
}

const MAX_RETRIES: u32 = 6;
const GIVE_UP_COOLDOWN: Duration = Duration::from_secs(3600);
const FOREGROUND_BURST: u8 = 32;

#[derive(Default)]
struct Work {
    generation: u64,
    pending: rustc_hash::FxHashMap<Arc<str>, Pending>,
    foreground: VecDeque<Ticket>,
    background: VecDeque<Ticket>,
    foreground_run: u8,
    retries: BinaryHeap<Reverse<(Instant, Ticket)>>,
}

impl Work {
    fn push(&mut self, did: &str, mut priority: Priority, refresh: bool) -> bool {
        if let Some(p) = self.pending.get(did) {
            if (!refresh && (!p.queued || p.priority == Priority::Foreground || p.failures > 0))
                || (p.queued
                    && p.failures <= MAX_RETRIES
                    && (p.priority == Priority::Foreground || priority == Priority::Background))
            {
                return false;
            }
            if p.priority == Priority::Foreground {
                priority = Priority::Foreground;
            }
        }
        let did = self.pending.get_key_value(did).map_or_else(|| Arc::from(did), |(d, _)| d.clone());
        self.generation += 1;
        let generation = self.generation;
        self.pending.insert(did.clone(), Pending { generation, priority, queued: true, failures: 0 });
        match priority {
            Priority::Foreground => &mut self.foreground,
            Priority::Background => &mut self.background,
        }
        .push_back((did, generation));
        true
    }

    fn take(&mut self, now: Instant) -> Option<Ticket> {
        while self.retries.peek().is_some_and(|r| r.0 .0 <= now) {
            let Reverse((_, ticket)) = self.retries.pop().unwrap();
            if self.pending.get(&ticket.0).is_some_and(|p| p.generation == ticket.1 && p.failures > MAX_RETRIES) {
                self.pending.remove(&ticket.0);
                continue;
            }
            self.background.push_back(ticket);
        }
        loop {
            let ticket = if self.foreground_run >= FOREGROUND_BURST {
                self.background.pop_front().or_else(|| self.foreground.pop_front())
            } else {
                self.foreground.pop_front().or_else(|| self.background.pop_front())
            }?;
            if let Some(p) = self.pending.get_mut(&ticket.0) {
                if p.generation == ticket.1 && p.queued {
                    p.queued = false;
                    self.foreground_run =
                        if p.priority == Priority::Foreground { self.foreground_run.saturating_add(1) } else { 0 };
                    return Some(ticket);
                }
            }
        }
    }

    fn accept(&mut self, v: &Verification, now: Instant) -> bool {
        let Some(p) = self.pending.get_mut(&v.did) else { return false };
        if p.generation != v.generation || p.queued {
            return false;
        }
        if v.outcome == Outcome::Unknown {
            let delay = if p.failures >= MAX_RETRIES {
                GIVE_UP_COOLDOWN
            } else {
                Duration::from_secs((30u64 << p.failures.min(4)).min(300))
            };
            p.failures = p.failures.saturating_add(1);
            p.priority = Priority::Background;
            p.queued = true;
            self.retries.push(Reverse((now + delay, (v.did.clone(), v.generation))));
            return false;
        }
        self.pending.remove(&v.did);
        true
    }

    fn recovery_snapshot(&self) -> (usize, rustc_hash::FxHashSet<DidKey>) {
        let mut foreground = 0;
        let mut excluded = rustc_hash::FxHashSet::default();
        for (did, p) in &self.pending {
            foreground += usize::from(p.priority == Priority::Foreground);
            if !p.queued || p.priority == Priority::Foreground || p.failures > 0 {
                excluded.insert(key_of(did));
            }
        }
        (foreground, excluded)
    }
}

/// Identity changes precede metadata refreshes and retries. Results stay pending until consumed,
/// so an identity event received during a check also invalidates an already-buffered result.
pub struct Queue {
    wake: tokio::sync::mpsc::Sender<()>,
    work: Arc<std::sync::Mutex<Work>>,
}

impl Queue {
    pub fn start(v: Arc<Verifier>, workers: usize, out: tokio::sync::mpsc::Sender<Verification>) -> Queue {
        let (wake, rx) = tokio::sync::mpsc::channel(1);
        let rx = Arc::new(Mutex::new(rx));
        let work = Arc::new(std::sync::Mutex::new(Work::default()));
        for _ in 0..workers.max(1) {
            let (v, rx, out, work) = (v.clone(), rx.clone(), out.clone(), work.clone());
            tokio::spawn(async move {
                loop {
                    let (did, generation) = {
                        let mut rx = rx.lock().await;
                        loop {
                            let deadline = {
                                let mut w = work.lock().unwrap();
                                let ticket = w.take(Instant::now());
                                VERIFY_QUEUE.set(w.pending.len() as i64);
                                if let Some(ticket) = ticket {
                                    break ticket;
                                }
                                w.retries.peek().map(|r| r.0 .0)
                            };
                            if let Some(at) = deadline {
                                tokio::select! {
                                    r = rx.recv() => if r.is_none() { return },
                                    _ = tokio::time::sleep_until(at.into()) => {},
                                }
                            } else if rx.recv().await.is_none() {
                                return;
                            }
                        }
                    };
                    let outcome = v.check(&did).await;
                    if out.send(Verification { did, outcome, generation }).await.is_err() {
                        return;
                    }
                }
            });
        }
        Queue { wake, work }
    }

    fn enqueue(&self, did: &str, priority: Priority, refresh: bool) {
        let mut w = self.work.lock().unwrap();
        if w.push(did, priority, refresh) {
            let _ = self.wake.try_send(());
        }
        VERIFY_QUEUE.set(w.pending.len() as i64);
    }

    /// An explicit handle change invalidates any check already in progress.
    pub fn push(&self, did: &str) {
        self.enqueue(did, Priority::Foreground, true);
    }

    /// A handle-less identity event refreshes the cached claim without blocking handle changes.
    pub fn push_background(&self, did: &str) {
        self.enqueue(did, Priority::Background, true);
    }

    /// Periodic recovery can promote queued metadata work, but does not restart an active refresh.
    pub fn schedule(&self, did: &str) {
        self.enqueue(did, Priority::Foreground, false);
    }

    pub fn accept(&self, v: &Verification) -> bool {
        let mut w = self.work.lock().unwrap();
        let accepted = w.accept(v, Instant::now());
        VERIFY_QUEUE.set(w.pending.len() as i64);
        let _ = self.wake.try_send(());
        accepted
    }

    /// Pending checks and retry cooldowns do not consume periodic selection slots.
    pub fn recovery_snapshot(&self) -> (usize, rustc_hash::FxHashSet<DidKey>) {
        self.work.lock().unwrap().recovery_snapshot()
    }

    pub fn len(&self) -> usize {
        self.work.lock().unwrap().pending.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn limiter_spaces_calls() {
        let l = Limiter::new(100.0);
        let t = Instant::now();
        for _ in 0..11 {
            l.wait().await;
        }
        assert!(t.elapsed() >= Duration::from_millis(95), "{:?}", t.elapsed());
    }

    /// A local PLC directory distinguishes missing identities from transient lookup errors.
    #[tokio::test]
    async fn checks_both_directions() {
        use axum::routing::get;
        let app = axum::Router::new().route(
            "/{did}",
            get(|axum::extract::Path(did): axum::extract::Path<String>| async move {
                let h = match did.as_str() {
                    "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa" => "at://good.localhost",
                    "did:plc:dddddddddddddddddddddddd" => "at://absent.invalid",
                    "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb" => {
                        return (http::StatusCode::SERVICE_UNAVAILABLE, String::new())
                    }
                    _ => return (http::StatusCode::NOT_FOUND, String::new()),
                };
                (http::StatusCode::OK, serde_json::json!({"id": did, "alsoKnownAs": [h]}).to_string())
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await });
        let (dns, dns_server) = dns_reply(Some(hickory_resolver::proto::op::ResponseCode::NoError)).await;
        let mut v = Verifier::new(&format!("http://{addr}"), 1000.0, 1000.0, true);
        v.dns = Some(dns);
        // A connection failure is not proof that the handle is invalid.
        assert_eq!(v.check("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa").await, Outcome::Unknown);
        assert_eq!(v.check("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb").await, Outcome::Unknown);
        assert_eq!(v.check("did:plc:cccccccccccccccccccccccc").await, Outcome::Invalid);
        assert!(VERIFY_CHECKS.with_label_values(&["ok", "did_doc"]).get() >= 1);
        dns_server.abort();
        let (dns, dns_server) = dns_reply(Some(hickory_resolver::proto::op::ResponseCode::NXDomain)).await;
        v.dns = Some(dns);
        assert_eq!(v.check("did:plc:dddddddddddddddddddddddd").await, Outcome::Invalid);
        dns_server.abort();
    }

    async fn dns_reply(
        code: Option<hickory_resolver::proto::op::ResponseCode>,
    ) -> (hickory_resolver::TokioResolver, tokio::task::JoinHandle<()>) {
        use hickory_resolver::config::{NameServerConfig, ResolverConfig};
        use hickory_resolver::net::runtime::TokioRuntimeProvider;
        use hickory_resolver::proto::op::Message;

        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                let (n, peer) = socket.recv_from(&mut buf).await.unwrap();
                let Some(code) = code else { continue };
                let mut response = Message::from_vec(&buf[..n]).unwrap().into_response();
                response.metadata.response_code = code;
                response.metadata.authoritative = true;
                response.metadata.recursion_available = true;
                socket.send_to(&response.to_vec().unwrap(), peer).await.unwrap();
            }
        });
        let mut nameserver = NameServerConfig::udp(addr.ip());
        nameserver.connections[0].port = addr.port();
        let config = ResolverConfig::from_name_servers(vec![nameserver]);
        let mut builder = hickory_resolver::TokioResolver::builder_with_config(config, TokioRuntimeProvider::default());
        builder.options_mut().timeout = Duration::from_millis(50);
        builder.options_mut().attempts = 1;
        (builder.build().unwrap(), server)
    }

    #[tokio::test]
    async fn failed_https_rejects_only_a_missing_hostname() {
        use hickory_resolver::proto::op::ResponseCode;

        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let handle = "held.example";
        for (reply, expected) in [
            (Some(ResponseCode::NXDomain), Outcome::Invalid),
            (Some(ResponseCode::NoError), Outcome::Unknown),
            (Some(ResponseCode::ServFail), Outcome::Unknown),
            (None, Outcome::Unknown),
        ] {
            let (dns, server) = dns_reply(reply).await;
            let mut verifier = Verifier::new("http://127.0.0.1:1", 1000.0, 1000.0, true);
            verifier.dns = Some(dns);
            let https = verifier.failed_well_known(handle).await;
            let outcome = check_handle(did, handle.into(), Ok(None), https);
            assert_eq!(outcome, expected, "DNS reply {reply:?}");
            let mut state = crate::builder::State::default();
            let actor = state.get_mut(did);
            actor.handle = Some(handle.into());
            actor.verified_us = 1;
            state.verified(did, &outcome);
            let actor = state.get(did).unwrap();
            if expected == Outcome::Invalid {
                assert!(actor.handle.is_none());
                assert!(actor.verified_us < 0);
            } else {
                assert_eq!(actor.handle.as_deref(), Some(handle));
                assert_eq!(actor.verified_us, 1);
            }
            server.abort();
        }
    }

    #[test]
    fn transient_handle_lookups_preserve_cached_identity() {
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let check = |dns, https| check_handle(did, "alice.example".into(), dns, https);
        assert_eq!(check(Err(()), Ok(None)), Outcome::Unknown);
        assert_eq!(check(Ok(None), Err(())), Outcome::Unknown);
        assert_eq!(check(Err(()), Err(())), Outcome::Unknown);
        assert_eq!(check(Ok(None), Ok(None)), Outcome::Invalid);
        assert_eq!(check(Ok(Some(did.into())), Err(())), Outcome::Valid("alice.example".into()));
        assert_eq!(check(Err(()), Ok(Some(did.into()))), Outcome::Valid("alice.example".into()));
        assert_eq!(check(Ok(Some("did:plc:other".into())), Ok(Some(did.into()))), Outcome::Invalid);
        assert_eq!(check(Err(()), Ok(Some("did:plc:other".into()))), Outcome::Unknown);
    }

    #[test]
    fn handle_changes_bypass_saturated_metadata_backlog() {
        let mut w = Work::default();
        for i in 0..10_001 {
            w.push(&format!("did:web:metadata-{i}.example"), Priority::Background, true);
        }
        let did = "did:web:changed.example";
        assert!(w.push(did, Priority::Foreground, true));
        let (got, _) = w.take(Instant::now()).unwrap();
        assert_eq!(&*got, did);
        assert!(w.pending.contains_key("did:web:metadata-10000.example"));
        assert!(w.push("did:web:metadata-10000.example", Priority::Foreground, false));
        assert_eq!(&*w.take(Instant::now()).unwrap().0, "did:web:metadata-10000.example");
    }

    #[test]
    fn newer_identity_rejects_inflight_and_buffered_results() {
        let mut w = Work::default();
        let now = Instant::now();
        let did = "did:web:alice.example";
        w.push(did, Priority::Background, true);
        let (did, generation) = w.take(now).unwrap();
        let old = Verification { did: did.clone(), generation, outcome: Outcome::Valid("old.example".into()) };
        assert!(!w.push(&did, Priority::Foreground, false), "periodic recovery must not restart an active check");
        assert!(w.push(&did, Priority::Foreground, true));
        assert!(!w.accept(&old, now), "an already-buffered result is stale too");
        let (did, generation) = w.take(now).unwrap();
        assert!(w.accept(&Verification { did, generation, outcome: Outcome::Valid("new.example".into()) }, now));
        assert!(!w.accept(&old, now), "a late old result must not undo the newer handle");
    }

    #[test]
    fn transient_failures_retry_with_capped_backoff() {
        let mut w = Work::default();
        let mut now = Instant::now();
        let did = "did:web:alice.example";
        w.push(did, Priority::Foreground, true);
        for seconds in [30, 60, 120, 240, 300, 300] {
            let (did, generation) = w.take(now).unwrap();
            assert!(!w.accept(&Verification { did, generation, outcome: Outcome::Unknown }, now));
            assert!(
                !w.push("did:web:alice.example", Priority::Foreground, false),
                "periodic recovery must respect backoff"
            );
            assert!(w.take(now + Duration::from_secs(seconds - 1)).is_none());
            now += Duration::from_secs(seconds);
        }
        let (did, generation) = w.take(now).unwrap();
        assert!(w.accept(&Verification { did, generation, outcome: Outcome::Valid("alice.example".into()) }, now));
        assert!(w.take(now + Duration::from_secs(600)).is_none());
    }

    #[test]
    fn explicit_changes_replace_delayed_retries() {
        let mut w = Work::default();
        let now = Instant::now();
        let did = "did:web:alice.example";
        w.push(did, Priority::Foreground, true);
        let (did, generation) = w.take(now).unwrap();
        w.accept(&Verification { did: did.clone(), generation, outcome: Outcome::Unknown }, now);
        assert!(w.push(&did, Priority::Foreground, true));
        let (did, generation) = w.take(now).unwrap();
        assert!(w.accept(&Verification { did, generation, outcome: Outcome::Invalid }, now));
        assert!(w.take(now + Duration::from_secs(600)).is_none());
    }

    #[test]
    fn persistent_failures_pause_periodic_recovery() {
        let mut w = Work::default();
        let mut now = Instant::now();
        let did = "did:web:unreachable.example";
        w.push(did, Priority::Foreground, true);
        for _ in 0..=MAX_RETRIES {
            let (did, generation) = w.take(now).unwrap();
            assert!(!w.accept(&Verification { did, generation, outcome: Outcome::Unknown }, now));
            now += Duration::from_secs(300);
        }
        let until = w.retries.peek().unwrap().0 .0;
        assert!(!w.push(did, Priority::Foreground, false));
        assert!(w.recovery_snapshot().1.contains(&key_of(did)));
        assert!(w.take(until - Duration::from_secs(1)).is_none());
        assert!(w.take(until).is_none());
        assert!(!w.pending.contains_key(did));
        assert!(w.push(did, Priority::Foreground, false));
        assert_eq!(&*w.take(until).unwrap().0, did);
    }

    #[test]
    fn identity_events_bypass_exhausted_cooldowns_without_stale_expiry() {
        for priority in [Priority::Foreground, Priority::Background] {
            let mut w = Work::default();
            let mut now = Instant::now();
            let did = "did:web:unreachable.example";
            w.push(did, Priority::Foreground, true);
            for _ in 0..=MAX_RETRIES {
                let (did, generation) = w.take(now).unwrap();
                w.accept(&Verification { did, generation, outcome: Outcome::Unknown }, now);
                now += Duration::from_secs(300);
            }
            let until = w.retries.peek().unwrap().0 .0;
            assert!(w.push(did, priority, true));
            let (did, generation) = w.take(now).unwrap();
            assert!(w.take(until).is_none());
            assert!(
                w.accept(&Verification { did, generation, outcome: Outcome::Valid("restored.example".into()) }, until)
            );
        }
    }

    #[test]
    fn background_refreshes_progress_under_sustained_foreground_load() {
        let mut w = Work::default();
        let now = Instant::now();
        let background = "did:web:metadata.example";
        w.push(background, Priority::Background, true);
        for i in 0..usize::from(FOREGROUND_BURST) * 2 {
            w.push(&format!("did:web:changed-{i}.example"), Priority::Foreground, true);
        }
        for _ in 0..FOREGROUND_BURST {
            assert_ne!(&*w.take(now).unwrap().0, background);
        }
        assert_eq!(&*w.take(now).unwrap().0, background);
        assert_ne!(&*w.take(now).unwrap().0, background);
    }

    #[tokio::test]
    async fn worker_results_remain_owned_until_consumed() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, axum::Router::new()).await });
        let verifier = Arc::new(Verifier::new(&format!("http://{addr}"), 1000.0, 1000.0, true));
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let queue = Queue::start(verifier, 2, tx);
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        queue.push(did);
        let old = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
        queue.push_background(did);
        assert!(!queue.accept(&old));
        let current = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
        assert_eq!(current.outcome, Outcome::Invalid);
        assert!(queue.accept(&current));
        assert!(queue.is_empty());
        drop(queue);
        server.abort();
    }
}
