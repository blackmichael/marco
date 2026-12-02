//! The fast path's answers: graph_svc's handlers over ids looked up once,
//! each response written straight into one buffer in buffa's field order.
//! A request's names are resolved before its first pass; one whose names
//! the router would refuse, or that needs vias or list relationships, is
//! None there and goes to the router.

use std::sync::Arc;

use bytes::Bytes;
use connectrpc::ConnectError;
use marco_core::obs::Op;
use marco_core::read::{ReadCx, R};
use marco_core::relationship::Derive;
use marco_core::rkey::key_of;
use marco_core::{Dir, Graph, ListRef, RelId, SetOp, COUNT_EXACT};

use super::req;
use super::wire::{len_field, str_at, str_field, u64_field, Span, W};
use crate::app::App;
use crate::graph_svc::item;

/// A pass's answer: the response's protobuf after [`HEAD`] bytes, or an
/// error the read found (a cursor not in the graph).
pub type Answered = R<Result<Vec<u8>, ConnectError>>;

pub trait Answer: Send + Sync + 'static {
    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered;

    /// The most items the answer may list.
    fn list_len(&self) -> usize {
        0
    }
}

/// Bytes kept free before a response's message, for a gRPC frame's header.
pub const HEAD: usize = 5;

fn out(cap: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(HEAD + cap);
    v.resize(HEAD, 0);
    v
}

/// The graph's strings a pass writes (URIs, DIDs, cursors), copied into
/// the response once its sizes are known.
struct Arena(Vec<u8>);

impl Arena {
    fn new(cap: usize) -> Arena {
        Arena(Vec::with_capacity(cap))
    }

    fn span(&self, at: usize) -> Span {
        Span { at: at as u32, len: (self.0.len() - at) as u32 }
    }

    fn uri(&mut self, g: &Graph, rel: RelId, actor: u32, key: u64) -> Option<Span> {
        let at = self.0.len();
        g.write_uri(rel, actor, key, &mut self.0).then(|| self.span(at))
    }

    fn did(&mut self, g: &Graph, id: u32) -> Option<Span> {
        let at = self.0.len();
        g.write_did(id, &mut self.0).then(|| self.span(at))
    }

    fn str(&mut self, s: &str) -> Span {
        let at = self.0.len();
        self.0.extend_from_slice(s.as_bytes());
        self.span(at)
    }

    fn get(&self, s: Option<Span>) -> &[u8] {
        s.map_or(&[][..], |s| &self.0[s.at as usize..(s.at + s.len) as usize])
    }
}

/// [`Graph::hidden`] of `s`, its id already looked up: a DID's status is by
/// id, and a list URI's is its owner's.
fn hidden(g: &Graph, s: &[u8], id: Option<u32>) -> bool {
    if !g.any_status() {
        return false;
    }
    if s.starts_with(b"at://") {
        return std::str::from_utf8(s).is_ok_and(|s| g.hidden(s));
    }
    id.is_some_and(|i| g.status_of_id(i).is_some())
}

fn rel_id(g: &Graph, name: &str) -> Option<RelId> {
    if name.is_empty() {
        return None;
    }
    g.relations().by_name(name)
}

fn dir_of(d: i32) -> Option<Dir> {
    match d {
        1 => Some(Dir::Out),
        2 => Some(Dir::In),
        _ => None,
    }
}

fn dir_code(d: Dir) -> i32 {
    match d {
        Dir::Out => 1,
        Dir::In => 2,
    }
}

fn limit(l: u32, def: u32, max: u32) -> usize {
    (if l == 0 { def } else { l.min(max) }) as usize
}

// ------------------------------------------------------------ Has

pub struct Has {
    b: Bytes,
    q: req::Has,
    rel: RelId,
}

impl Has {
    pub fn new(g: &Graph, b: Bytes) -> Option<Has> {
        let q = req::has(&b)?;
        let rel = rel_id(g, str_at(&b, q.rel))?;
        Some(Has { b, q, rel })
    }
}

impl Answer for Has {
    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered {
        let (from, to) = (str_at(&self.b, self.q.from), str_at(&self.b, self.q.to));
        let (a, b) = (g.id_of(from), g.id_of(to));
        let mut ar = Arena::new(96);
        let uri = if hidden(g, from.as_bytes(), a) || hidden(g, to.as_bytes(), b) {
            None
        } else {
            let og = g.obs().op(Op::Has, self.rel as usize, 1);
            let r = match (a, b) {
                (Some(a), Some(b)) => g.has_id(cx, self.rel, a, b)?.and_then(|k| ar.uri(g, self.rel, a, k)),
                _ => None,
            };
            g.obs().done(og, r.is_some() as usize);
            r
        };
        let mut o = out(96);
        W(&mut o).string(1, ar.get(uri));
        Ok(Ok(o))
    }
}

// ------------------------------------------------------------ Relationships

#[derive(Clone, Copy)]
enum Name {
    /// The request's name for it.
    Req(Span),
    /// A default relationship's, by its index in the set.
    Set(usize),
}

struct Entry {
    name: Name,
    private: bool,
}

pub struct Relationships {
    app: Arc<App>,
    b: Bytes,
    q: req::Relationships,
    entries: Vec<Entry>,
    rels: Vec<RelId>,
}

impl Relationships {
    pub fn new(app: &Arc<App>, g: &Graph, b: Bytes) -> Option<Relationships> {
        let q = req::relationships(&b)?;
        let set = &app.relationships;
        let mut entries = Vec::new();
        let mut rels = Vec::new();
        if q.rels.is_empty() {
            for (i, r) in set.list.iter().enumerate().filter(|(_, r)| r.default) {
                // a list relationship's answer is a via: the router's
                let Derive::Direct(rel) = r.derive else { return None };
                entries.push(Entry { name: Name::Set(i), private: r.private });
                rels.push(rel);
            }
        } else {
            for &s in &q.rels {
                let n = str_at(&b, s);
                if n.is_empty() {
                    return None;
                }
                let (rel, private) = match set.by_name(n) {
                    Some(r) => match r.derive {
                        Derive::Direct(rel) => (rel, r.private),
                        Derive::List { .. } => return None,
                    },
                    None => (g.relations().by_name(n)?, false),
                };
                entries.push(Entry { name: Name::Req(s), private });
                rels.push(rel);
            }
        }
        Some(Relationships { app: app.clone(), b, q, entries, rels })
    }

    fn name(&self, e: &Entry) -> &[u8] {
        match e.name {
            Name::Req(s) => str_at(&self.b, s).as_bytes(),
            Name::Set(i) => self.app.relationships.list[i].name.as_bytes(),
        }
    }
}

impl Answer for Relationships {
    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered {
        let b = &self.b;
        let q = &self.q;
        let (n, nr) = (q.others.len(), self.rels.len());
        let actor = str_at(b, q.actor);
        let actor_id = g.id_of(actor);
        let ids: Vec<Option<u32>> = q.others.iter().map(|&o| g.id_of(str_at(b, o))).collect();
        let mut ar = Arena::new(64 * n);
        let mut cells: Vec<(Option<Span>, Option<Span>)> = vec![(None, None); n * nr];
        let og = g.obs().op(Op::Relationships, g.obs().multi(), n * nr);
        let mut hits = 0;
        if let Some(a) = actor_id {
            let known: Vec<(usize, u32)> = ids.iter().enumerate().filter_map(|(i, id)| id.map(|x| (i, x))).collect();
            let kid: Vec<u32> = known.iter().map(|k| k.1).collect();
            let r = g.relationships_id(cx, a, &kid, &self.rels)?;
            for (&(i, o), per) in known.iter().zip(r) {
                for (ri, (fwd, back)) in per.into_iter().enumerate() {
                    let rel = self.rels[ri];
                    let x = fwd.and_then(|k| ar.uri(g, rel, a, k));
                    let y = back.and_then(|k| ar.uri(g, rel, o, k));
                    hits += x.is_some() as usize + y.is_some() as usize;
                    cells[i * nr + ri] = (x, y);
                }
            }
        }
        g.obs().done(og, hits);
        let actor_hidden = hidden(g, actor.as_bytes(), actor_id);
        let mut o = out(ar.0.len() + n * (48 + 16 * nr));
        let mut w = W(&mut o);
        for (j, &os) in q.others.iter().enumerate() {
            let other = str_at(b, os).as_bytes();
            let hide = actor_hidden || hidden(g, other, ids[j]);
            let edge = |ei: usize| {
                let e = &self.entries[ei];
                let (x, y) = cells[j * nr + ei];
                let out_uri = if hide { &[][..] } else { ar.get(x) };
                let in_uri = if hide || e.private { &[][..] } else { ar.get(y) };
                let name = self.name(e);
                (name, out_uri, in_uri, str_field(name.len()) + str_field(out_uri.len()) + str_field(in_uri.len()))
            };
            let size = str_field(other.len()) + (0..nr).map(|ei| len_field(edge(ei).3)).sum::<usize>();
            w.message(1, size);
            w.string(1, other);
            for ei in 0..nr {
                let (name, out_uri, in_uri, es) = edge(ei);
                w.message(2, es);
                w.string(1, name);
                w.string(2, out_uri);
                w.string(3, in_uri);
            }
        }
        Ok(Ok(o))
    }
}

// ------------------------------------------------------------ BlockPairs

pub struct BlockPairs {
    b: Bytes,
    q: req::BlockPairs,
    rels: Vec<RelId>,
}

impl BlockPairs {
    pub fn new(app: &Arc<App>, g: &Graph, b: Bytes) -> Option<BlockPairs> {
        let q = req::block_pairs(&b)?;
        let set = &app.relationships;
        let rs = g.relations();
        let mut rels = Vec::new();
        // a list relationship is a pair check by its lists: the router's
        let mut take = |derive: Derive, private: bool| match derive {
            Derive::Direct(r) if !private => {
                rels.push(r);
                Some(())
            }
            _ => None,
        };
        if q.rels.is_empty() {
            let mut any = false;
            for r in set.list.iter().filter(|r| r.blocks) {
                take(r.derive, r.private)?;
                any = true;
            }
            if !any {
                return None;
            }
        } else {
            for &s in &q.rels {
                let n = str_at(&b, s);
                if n.is_empty() {
                    return None;
                }
                match set.by_name(n) {
                    Some(r) => take(r.derive, r.private)?,
                    None => take(Derive::Direct(rs.by_name(n)?), false)?,
                }
            }
        }
        if rels.iter().any(|&r| rs.is_list(r) || rs.is_uri_subject(r)) {
            return None;
        }
        Some(BlockPairs { b, q, rels })
    }
}

/// [`Graph::block_uri`] into the arena.
fn block_uri(g: &Graph, cx: &ReadCx<'_>, rels: &[RelId], from: u32, to: u32, ar: &mut Arena) -> R<Option<Span>> {
    let mut newest: Option<(u64, RelId)> = None;
    for &r in rels {
        if let Some(k) = g.has_id(cx, r, from, to)? {
            if newest.is_none_or(|(n, _)| k > n) {
                newest = Some((k, r));
            }
        }
    }
    Ok(newest.and_then(|(k, r)| ar.uri(g, r, from, k)))
}

impl Answer for BlockPairs {
    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered {
        let b = &self.b;
        let pairs = &self.q.pairs;
        let rels = &self.rels;
        let ids: Vec<(Option<u32>, Option<u32>)> =
            pairs.iter().map(|&(x, y)| (g.id_of(str_at(b, x)), g.id_of(str_at(b, y)))).collect();
        let og = g.obs().op(Op::BlockPairs, g.obs().multi(), pairs.len());
        let mut hits = 0;
        let mut pend = Ok(());
        let mut res: Vec<(bool, bool)> = ids
            .iter()
            .map(|&id| {
                let r = match id {
                    (Some(x), Some(y)) => item(&mut pend, g.block_pair_id(cx, x, y, rels)),
                    _ => (false, false),
                };
                hits += (r.0 || r.1) as usize;
                r
            })
            .collect();
        pend?;
        g.obs().done(og, hits);
        let status = g.any_status();
        let hide = |i: usize| {
            let (x, y) = pairs[i];
            status && (hidden(g, str_at(b, x).as_bytes(), ids[i].0) || hidden(g, str_at(b, y).as_bytes(), ids[i].1))
        };
        let mut ar = Arena::new(0);
        let mut uris: Vec<(Option<Span>, Option<Span>)> = Vec::new();
        if !self.q.uris {
            for (i, r) in res.iter_mut().enumerate() {
                if (r.0 || r.1) && hide(i) {
                    *r = (false, false);
                }
            }
        } else {
            // an unknown or hidden DID blocks nobody and is blocked by nobody
            let known: Vec<Option<(u32, u32)>> =
                (0..pairs.len()).map(|i| ids[i].0.zip(ids[i].1).filter(|_| !hide(i))).collect();
            for (r, id) in res.iter_mut().zip(&known) {
                if id.is_none() {
                    *r = (false, false);
                }
            }
            let mut pend = Ok(());
            for (&(x, y), id) in res.iter().zip(&known) {
                let Some((a, c)) = *id else {
                    uris.push((None, None));
                    continue;
                };
                // a URI costs a lookup only on a hit
                let mut uri = |hit: bool, from: u32, to: u32, ar: &mut Arena| {
                    if hit {
                        item(&mut pend, block_uri(g, cx, rels, from, to, ar))
                    } else {
                        None
                    }
                };
                let u = (uri(x, a, c, &mut ar), uri(y, c, a, &mut ar));
                uris.push(u);
            }
            pend?;
        }
        let mut o = out(3 * res.len() + 12 + ar.0.len() + 4 * uris.len());
        let mut w = W(&mut o);
        w.bools(1, res.iter().map(|r| r.0));
        w.bools(2, res.iter().map(|r| r.1));
        w.bools(3, res.iter().map(|r| r.0 || r.1));
        for &(u, _) in &uris {
            w.bytes(4, ar.get(u));
        }
        for &(_, u) in &uris {
            w.bytes(5, ar.get(u));
        }
        Ok(Ok(o))
    }
}

// ------------------------------------------------------------ ListOut

pub struct ListOut {
    b: Bytes,
    q: req::ListOut,
    rel: RelId,
}

impl ListOut {
    pub fn new(g: &Graph, b: Bytes) -> Option<ListOut> {
        let q = req::list_out(&b)?;
        let rel = rel_id(g, str_at(&b, q.rel))?;
        Some(ListOut { b, q, rel })
    }
}

impl Answer for ListOut {
    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered {
        let (b, q, rel) = (&self.b, &self.q, self.rel);
        let actor = str_at(b, q.actor);
        let id = g.id_of(actor);
        if hidden(g, actor.as_bytes(), id) {
            return Ok(Ok(out(0)));
        }
        let cursor = (!q.cursor.is_empty()).then(|| str_at(b, q.cursor));
        let lim = limit(q.limit, 50, 1000);
        let og = g.obs().op(Op::OutList, rel as usize, lim);
        let mut ar = Arena::new(0);
        let mut items: Vec<(Span, Span, u32)> = Vec::new();
        let mut next = None;
        if let Some(a) = id {
            let before = cursor.map(|c| key_of(c).0);
            let page = if q.distinct {
                g.out_page_distinct(cx, rel, a, lim, before)?
            } else {
                g.out_page(cx, rel, a, lim, before)?
            };
            if page.len() == lim {
                next = page.last().and_then(|&(k, _)| g.rkey_string(rel, a, k)).map(|c| ar.str(&c));
            }
            items.reserve(page.len());
            ar.0.reserve(page.len() * 112);
            for (k, s) in page {
                let Some(u) = ar.uri(g, rel, a, k) else { continue };
                let Some(d) = ar.did(g, s) else { continue };
                items.push((u, d, s));
            }
        }
        g.obs().done(og, items.len());
        let mut o = out(ar.0.len() + 6 * items.len() + 16);
        let mut w = W(&mut o);
        for &(u, d, s) in &items {
            let (u, d) = (ar.get(Some(u)), ar.get(Some(d)));
            if hidden(g, d, Some(s)) {
                continue;
            }
            w.message(1, str_field(u.len()) + str_field(d.len()));
            w.string(1, u);
            w.string(2, d);
        }
        w.string(2, ar.get(next));
        Ok(Ok(o))
    }
}

// ------------------------------------------------------------ ListIn

pub struct ListIn {
    b: Bytes,
    q: req::ListIn,
    rel: RelId,
}

impl ListIn {
    pub fn new(g: &Graph, b: Bytes) -> Option<ListIn> {
        let q = req::list_in(&b)?;
        let rel = rel_id(g, str_at(&b, q.rel))?;
        Some(ListIn { b, q, rel })
    }
}

impl Answer for ListIn {
    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered {
        let (b, q, rel) = (&self.b, &self.q, self.rel);
        let subject = str_at(b, q.subject);
        let id = g.id_of(subject);
        if hidden(g, subject.as_bytes(), id) {
            return Ok(Ok(out(0)));
        }
        let lim = limit(q.limit, 50, 1000);
        let og = g.obs().op(Op::InList, rel as usize, lim);
        let mut ar = Arena::new(0);
        let mut actors: Vec<(Span, u32)> = Vec::new();
        let mut next = None;
        let after = match (id, q.cursor.is_empty()) {
            (None, _) => None,
            (Some(_), true) => Some(None),
            (Some(_), false) => g.id_of(str_at(b, q.cursor)).map(Some),
        };
        if let (Some(x), Some(after)) = (id, after) {
            let page = g.in_page(cx, rel, x, lim, after)?;
            if page.len() == lim {
                next = page.last().and_then(|&y| ar.did(g, y));
            }
            actors.reserve(page.len());
            ar.0.reserve(page.len() * 34);
            for y in page {
                if let Some(d) = ar.did(g, y) {
                    actors.push((d, y));
                }
            }
        }
        g.obs().done(og, actors.len());
        let mut o = out(ar.0.len() + 2 * actors.len() + 40);
        let mut w = W(&mut o);
        for &(d, y) in &actors {
            let d = ar.get(Some(d));
            if !hidden(g, d, Some(y)) {
                w.bytes(1, d);
            }
        }
        w.string(2, ar.get(next));
        Ok(Ok(o))
    }
}

// ------------------------------------------------------------ Counts

pub struct Counts {
    b: Bytes,
    q: req::Counts,
    rels: Vec<RelId>,
}

impl Counts {
    pub fn new(g: &Graph, b: Bytes) -> Option<Counts> {
        let q = req::counts(&b)?;
        let rels = if q.rels.is_empty() {
            g.relations().user()
        } else {
            q.rels.iter().map(|&s| rel_id(g, str_at(&b, s))).collect::<Option<Vec<_>>>()?
        };
        Some(Counts { b, q, rels })
    }
}

impl Answer for Counts {
    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered {
        let b = &self.b;
        let mut pend = Ok(());
        // (out records, in actors, out subjects) per actor and relation
        let mut per: Vec<(u64, u64, u64)> = Vec::with_capacity(self.q.actors.len() * self.rels.len());
        for &s in &self.q.actors {
            let a = str_at(b, s);
            let id = g.id_of(a);
            let hide = hidden(g, a.as_bytes(), id);
            for &r in &self.rels {
                let (o, i) = if hide {
                    (0, 0)
                } else {
                    let og = g.obs().op(Op::Counts, r as usize, 1);
                    let c = match id {
                        // both asked before either's miss returns, so one pass names both pages
                        Some(x) => match (g.out_count(cx, r, x), g.in_count(cx, r, x)) {
                            (Ok(o), Ok(i)) => Ok((o, i)),
                            (Err(p), _) | (_, Err(p)) => Err(p),
                        },
                        None => Ok((0, 0)),
                    };
                    if c.is_ok() {
                        g.obs().done(og, 1);
                    }
                    item(&mut pend, c)
                };
                let subjects = match id {
                    Some(x) if o > 0 => item(&mut pend, g.out_distinct(cx, r, x)),
                    _ => 0,
                };
                per.push((o, i, subjects));
            }
        }
        pend?;
        let rs = g.relations();
        let rel_size = |r: RelId, (o, i, s): (u64, u64, u64)| {
            str_field(rs.get(r).name.len()) + u64_field(o) + u64_field(i) + u64_field(s)
        };
        let nr = self.rels.len();
        let mut o = out(self.q.actors.len() * (40 + 24 * nr));
        let mut w = W(&mut o);
        for (j, &s) in self.q.actors.iter().enumerate() {
            let a = str_at(b, s).as_bytes();
            let row = &per[j * nr..][..nr];
            let size =
                str_field(a.len()) + self.rels.iter().zip(row).map(|(&r, &c)| len_field(rel_size(r, c))).sum::<usize>();
            w.message(1, size);
            w.string(1, a);
            for (&r, &c) in self.rels.iter().zip(row) {
                w.message(2, rel_size(r, c));
                w.string(1, rs.get(r).name.as_bytes());
                w.u64(2, c.0);
                w.u64(3, c.1);
                w.u64(4, c.2);
            }
        }
        Ok(Ok(o))
    }
}

// ------------------------------------------------------------ Intersect

pub struct Intersect {
    b: Bytes,
    a: (RelId, Dir, Span),
    c: (RelId, Dir, Span),
    op: SetOp,
    cursor: Span,
    lim: usize,
    cap: usize,
}

impl Intersect {
    pub fn new(g: &Graph, b: Bytes) -> Option<Intersect> {
        let q = req::intersect(&b)?;
        let side = |s: Option<req::Side>| {
            let s = s.unwrap_or_default();
            Some((rel_id(g, str_at(&b, s.rel))?, dir_of(s.dir)?, s.actor))
        };
        let op = match q.op {
            2 => SetOp::AndNot,
            0 | 1 => SetOp::And,
            _ => return None,
        };
        let cap = match (q.count, q.count_limit) {
            (false, _) => 0,
            (true, 0) => COUNT_EXACT,
            (true, l) => limit(l, 0, 10_000),
        };
        let (a, c) = (side(q.a)?, side(q.b)?);
        Some(Intersect { a, c, op, cursor: q.cursor, lim: limit(q.limit, 100, 10_000), cap, b })
    }
}

impl Answer for Intersect {
    fn list_len(&self) -> usize {
        self.lim
    }

    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered {
        let b = &self.b;
        let side = |&(rel, dir, s): &(RelId, Dir, Span)| {
            let actor = str_at(b, s);
            let id = g.id_of(actor);
            if hidden(g, actor.as_bytes(), id) {
                return None;
            }
            id.map(|actor| ListRef { rel, dir, actor })
        };
        let (a, c) = (side(&self.a), side(&self.c));
        let after = match str_at(b, self.cursor) {
            "" => None,
            s => match g.id_of(s) {
                Some(id) => Some(id),
                None => return Ok(Err(ConnectError::invalid_argument("cursor isn't in this graph"))),
            },
        };
        let (lim, cap, op) = (self.lim, self.cap, self.op);
        let len = |s: Option<ListRef>| match s {
            None => Ok(0),
            Some(s) => match s.dir {
                Dir::Out => g.out_count(cx, s.rel, s.actor),
                Dir::In => g.in_count(cx, s.rel, s.actor),
            },
        };
        let (ids, total) = match (a, c, op) {
            (Some(x), Some(y), _) => g.combine_counted(cx, x, y, op, lim, after, cap)?,
            // a without a missing (or hidden) b is all of a
            (Some(x), None, SetOp::AndNot) => {
                let mut v = match x.dir {
                    Dir::Out => g.out_set(cx, x.rel, x.actor)?,
                    Dir::In => g.in_set(cx, x.rel, x.actor)?,
                };
                let total = (cap > 0).then(|| (v.len().min(cap) as u64, v.len() > cap));
                v.retain(|&i| after.is_none_or(|a| i > a));
                v.truncate(lim);
                (v, total)
            }
            _ => (Vec::new(), (cap > 0).then_some((0, false))),
        };
        let (total, total_capped) = total.unwrap_or_default();
        let mut ar = Arena::new(ids.len() * 34);
        let cursor = if ids.len() == lim { ids.last().and_then(|&i| ar.did(g, i)) } else { None };
        let actors: Vec<Span> =
            ids.iter().filter_map(|&id| ar.did(g, id).filter(|&d| !hidden(g, ar.get(Some(d)), Some(id)))).collect();
        let (a_len, b_len) = (len(a)?, len(c)?);
        let mut o = out(ar.0.len() + 2 * actors.len() + 64);
        let mut w = W(&mut o);
        for &d in &actors {
            w.bytes(1, ar.get(Some(d)));
        }
        w.u64(2, a_len);
        w.u64(3, b_len);
        w.string(4, ar.get(cursor));
        w.u64(5, total);
        w.bool(6, total_capped);
        Ok(Ok(o))
    }
}

// ------------------------------------------------------------ Filter

pub struct Filter {
    b: Bytes,
    q: req::Filter,
    drops: Vec<(RelId, Dir)>,
    /// (rel, dir, the list's actor)
    sets: Vec<(RelId, Dir, Span)>,
}

impl Filter {
    pub fn new(app: &Arc<App>, g: &Graph, b: Bytes) -> Option<Filter> {
        let q = req::filter(&b)?;
        let mut drops = Vec::new();
        let mut sets = Vec::new();
        for d in &q.drop {
            match d.member_of {
                Some(m) => sets.push((rel_id(g, str_at(&b, m.rel))?, dir_of(m.dir)?, m.actor)),
                None => {
                    let n = str_at(&b, d.rel);
                    // a rel naming a relationship by list is a via rule: the router's
                    if app.relationships.by_name(n).is_some_and(|r| matches!(r.derive, Derive::List { .. })) {
                        return None;
                    }
                    drops.push((rel_id(g, n)?, dir_of(d.dir)?));
                }
            }
        }
        Some(Filter { b, q, drops, sets })
    }
}

/// A Dropped's bytes: (actor, rel, dir).
fn dropped_size(actor: usize, rel: usize, dir: i32) -> usize {
    str_field(actor) + str_field(rel) + u64_field(dir as i64 as u64)
}

impl Answer for Filter {
    fn answer(&self, g: &Graph, cx: &ReadCx<'_>) -> Answered {
        let b = &self.b;
        let q = &self.q;
        // an unknown or hidden list drops nobody
        let sets: Vec<ListRef> = self
            .sets
            .iter()
            .filter_map(|&(rel, dir, s)| {
                let a = str_at(b, s);
                let id = g.id_of(a);
                id.filter(|_| !hidden(g, a.as_bytes(), id)).map(|actor| ListRef { rel, dir, actor })
            })
            .collect();
        let viewer = g.id_of(str_at(b, q.viewer));
        let ids: Vec<Option<u32>> = q.actors.iter().map(|&s| g.id_of(str_at(b, s))).collect();
        let known: Vec<u32> = ids.iter().flatten().copied().collect();
        let mut kept = match viewer {
            Some(v) => g.filter_sets(cx, v, &known, &self.drops, &sets)?,
            None => g.filter_sets(cx, u32::MAX, &known, &[], &sets)?,
        };
        kept.sort_unstable();
        let rs = g.relations();
        let mut actors: Vec<Span> = Vec::with_capacity(q.actors.len());
        // (actor, rel name, dir)
        let mut dropped: Vec<(Span, &[u8], i32)> = Vec::new();
        let mut pend = Ok(());
        for (&s, id) in q.actors.iter().zip(&ids) {
            if hidden(g, str_at(b, s).as_bytes(), *id) {
                dropped.push((s, b"status", 0));
                continue;
            }
            match *id {
                Some(x) if kept.binary_search(&x).is_err() => {
                    // every reason's lookup, so one pass names every dropped actor's pages
                    let mut why = Vec::new();
                    if let Some(v) = viewer {
                        for &(r, d) in &self.drops {
                            let yes = match d {
                                Dir::Out => item(&mut pend, g.has_id(cx, r, v, x)).is_some(),
                                Dir::In => item(&mut pend, g.in_contains(cx, r, v, x)),
                            };
                            why.push((yes, (r, d)));
                        }
                    }
                    for s in &sets {
                        why.push((item(&mut pend, g.side_contains(cx, *s, x)), (s.rel, s.dir)));
                    }
                    let (r, d) = why.into_iter().find(|w| w.0).map_or((0, Dir::Out), |w| w.1);
                    dropped.push((s, rs.get(r).name.as_bytes(), dir_code(d)));
                }
                _ => actors.push(s),
            }
        }
        pend?;
        let mut o = out(q.actors.len() * 40);
        let mut w = W(&mut o);
        for &s in &actors {
            w.bytes(1, str_at(b, s).as_bytes());
        }
        for &(s, rel, dir) in &dropped {
            let a = str_at(b, s).as_bytes();
            w.message(2, dropped_size(a.len(), rel.len(), dir));
            w.string(1, a);
            w.string(2, rel);
            w.u64(3, dir as i64 as u64);
        }
        Ok(Ok(o))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_match_buffa() {
        use buffa::Message;
        let m = marco_proto::v1::Dropped {
            actor: "did:plc:x".into(),
            rel: "block".into(),
            dir: marco_proto::v1::Dir::DIR_IN.into(),
            ..Default::default()
        };
        assert_eq!(m.encode_to_vec().len(), dropped_size(9, 5, 2));
    }
}
