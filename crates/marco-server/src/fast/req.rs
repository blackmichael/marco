//! The fast path's requests, read in place: string fields are spans of the
//! body. A request the fast path doesn't answer (a via, past a count limit,
//! anything the reader won't take) parses to None.

use super::wire::{str_at, Rd, Span, LEN, VARINT};

/// Others a Relationships request may name; more is the router's error.
pub const MAX_OTHERS: usize = 100;
/// Actors a Counts request may name.
pub const MAX_COUNTS: usize = 100;
/// Actors a Filter request may name.
pub const MAX_FILTER: usize = 1000;
/// Relation names a fast request carries; more goes to the router.
pub const MAX_RELS: usize = 32;
/// Drop rules a fast Filter carries; more goes to the router.
pub const MAX_DROPS: usize = 16;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Has {
    pub rel: Span,
    pub from: Span,
    pub to: Span,
}

pub fn has(b: &[u8]) -> Option<Has> {
    let mut r = Rd::new(b);
    let mut q = Has::default();
    while !r.done() {
        match r.tag()? {
            (1, LEN) => q.rel = r.str()?,
            (2, LEN) => q.from = r.str()?,
            (3, LEN) => q.to = r.str()?,
            (1..=3, _) => return None,
            (_, wt) => r.skip(wt)?,
        }
    }
    Some(q)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Relationships {
    pub actor: Span,
    pub others: Vec<Span>,
    pub rels: Vec<Span>,
}

pub fn relationships(b: &[u8]) -> Option<Relationships> {
    let mut r = Rd::new(b);
    let mut q = Relationships::default();
    while !r.done() {
        match r.tag()? {
            (1, LEN) => q.actor = r.str()?,
            (2, LEN) if q.others.len() < MAX_OTHERS => q.others.push(r.str()?),
            (3, LEN) if q.rels.len() < MAX_RELS => q.rels.push(r.str()?),
            // vias, too many, or a wire type the field doesn't have
            (1..=4, _) => return None,
            (_, wt) => r.skip(wt)?,
        }
    }
    Some(q)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockPairs {
    pub pairs: Vec<(Span, Span)>,
    pub rels: Vec<Span>,
    pub uris: bool,
}

pub fn block_pairs(b: &[u8]) -> Option<BlockPairs> {
    let mut r = Rd::new(b);
    let mut q = BlockPairs::default();
    while !r.done() {
        match r.tag()? {
            (1, LEN) if q.pairs.len() < crate::graph_svc::MAX_BLOCK_PAIRS => {
                let mut p = r.msg()?;
                let (mut a, mut b) = (Span::default(), Span::default());
                while !p.done() {
                    match p.tag()? {
                        (1, LEN) => a = p.str()?,
                        (2, LEN) => b = p.str()?,
                        (1..=2, _) => return None,
                        (_, wt) => p.skip(wt)?,
                    }
                }
                q.pairs.push((a, b));
            }
            (2, LEN) if q.rels.len() < MAX_RELS => q.rels.push(r.str()?),
            (4, VARINT) => q.uris = r.varint()? != 0,
            // a via, too many, or a wire type the field doesn't have
            (1..=4, _) => return None,
            (_, wt) => r.skip(wt)?,
        }
    }
    Some(q)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListOut {
    pub rel: Span,
    pub actor: Span,
    pub limit: u32,
    pub cursor: Span,
    pub distinct: bool,
}

pub fn list_out(b: &[u8]) -> Option<ListOut> {
    let mut r = Rd::new(b);
    let mut q = ListOut::default();
    while !r.done() {
        match r.tag()? {
            (1, LEN) => q.rel = r.str()?,
            (2, LEN) => q.actor = r.str()?,
            (3, VARINT) => q.limit = r.varint()? as u32,
            (4, LEN) => q.cursor = r.str()?,
            (5, VARINT) => q.distinct = r.varint()? != 0,
            (1..=5, _) => return None,
            (_, wt) => r.skip(wt)?,
        }
    }
    Some(q)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListIn {
    pub rel: Span,
    pub subject: Span,
    pub limit: u32,
    pub cursor: Span,
}

pub fn list_in(b: &[u8]) -> Option<ListIn> {
    let mut r = Rd::new(b);
    let mut q = ListIn::default();
    while !r.done() {
        match r.tag()? {
            (1, LEN) => q.rel = r.str()?,
            (2, LEN) => q.subject = r.str()?,
            (3, VARINT) => q.limit = r.varint()? as u32,
            (4, LEN) => q.cursor = r.str()?,
            (1..=4, _) => return None,
            (_, wt) => r.skip(wt)?,
        }
    }
    Some(q)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub actors: Vec<Span>,
    pub rels: Vec<Span>,
}

pub fn counts(b: &[u8]) -> Option<Counts> {
    let mut r = Rd::new(b);
    let mut q = Counts::default();
    while !r.done() {
        match r.tag()? {
            (1, LEN) if q.actors.len() < MAX_COUNTS => q.actors.push(r.str()?),
            (2, LEN) if q.rels.len() < MAX_RELS => q.rels.push(r.str()?),
            (1..=2, _) => return None,
            (_, wt) => r.skip(wt)?,
        }
    }
    Some(q)
}

/// A ListSide: (rel, dir, actor).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Side {
    pub rel: Span,
    pub dir: i32,
    pub actor: Span,
}

fn side(r: &mut Rd<'_>) -> Option<Side> {
    let mut p = r.msg()?;
    let mut s = Side::default();
    while !p.done() {
        match p.tag()? {
            (1, LEN) => s.rel = p.str()?,
            (2, VARINT) => s.dir = p.varint()? as i32,
            (3, LEN) => s.actor = p.str()?,
            (1..=3, _) => return None,
            (_, wt) => p.skip(wt)?,
        }
    }
    Some(s)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Intersect {
    pub a: Option<Side>,
    pub b: Option<Side>,
    pub limit: u32,
    pub op: i32,
    pub cursor: Span,
    pub count: bool,
    pub count_limit: u32,
}

pub fn intersect(b: &[u8]) -> Option<Intersect> {
    let mut r = Rd::new(b);
    let mut q = Intersect::default();
    while !r.done() {
        match r.tag()? {
            // a message field twice merges the two: the router's to read
            (1, LEN) if q.a.is_none() => q.a = Some(side(&mut r)?),
            (2, LEN) if q.b.is_none() => q.b = Some(side(&mut r)?),
            (3, VARINT) => q.limit = r.varint()? as u32,
            (4, VARINT) => q.op = r.varint()? as i32,
            (5, LEN) => q.cursor = r.str()?,
            (6, VARINT) => q.count = r.varint()? != 0,
            (7, VARINT) => q.count_limit = r.varint()? as u32,
            (1..=7, _) => return None,
            (_, wt) => r.skip(wt)?,
        }
    }
    Some(q)
}

/// A FilterDrop with no via: a relation and dir, or a list's members.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Drop {
    pub rel: Span,
    pub dir: i32,
    pub member_of: Option<Side>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filter {
    pub viewer: Span,
    pub actors: Vec<Span>,
    pub drop: Vec<Drop>,
}

pub fn filter(b: &[u8]) -> Option<Filter> {
    let mut r = Rd::new(b);
    let mut q = Filter::default();
    while !r.done() {
        match r.tag()? {
            (1, LEN) => q.viewer = r.str()?,
            (2, LEN) if q.actors.len() < MAX_FILTER => q.actors.push(r.str()?),
            (3, LEN) if q.drop.len() < MAX_DROPS => {
                let mut p = r.msg()?;
                let mut d = Drop::default();
                while !p.done() {
                    match p.tag()? {
                        (1, LEN) => d.rel = p.str()?,
                        (2, VARINT) => d.dir = p.varint()? as i32,
                        (3, LEN) if d.member_of.is_none() => d.member_of = Some(side(&mut p)?),
                        // a via, a second member_of, or a wire type the field doesn't have
                        (1..=4, _) => return None,
                        (_, wt) => p.skip(wt)?,
                    }
                }
                q.drop.push(d);
            }
            (1..=3, _) => return None,
            (_, wt) => r.skip(wt)?,
        }
    }
    Some(q)
}

/// The requests as the generated types, for checking the reader against
/// buffa's decode.
pub mod owned {
    use super::*;
    use marco_proto::v1 as pb;

    fn s(b: &[u8], x: Span) -> String {
        str_at(b, x).to_string()
    }

    fn side(b: &[u8], x: &Side) -> pb::ListSide {
        pb::ListSide { rel: s(b, x.rel), dir: x.dir.into(), actor: s(b, x.actor), ..Default::default() }
    }

    pub fn has(b: &[u8], q: &Has) -> pb::HasRequest {
        pb::HasRequest { rel: s(b, q.rel), from: s(b, q.from), to: s(b, q.to), ..Default::default() }
    }

    pub fn relationships(b: &[u8], q: &Relationships) -> pb::RelationshipsRequest {
        pb::RelationshipsRequest {
            actor: s(b, q.actor),
            others: q.others.iter().map(|&x| s(b, x)).collect(),
            rels: q.rels.iter().map(|&x| s(b, x)).collect(),
            ..Default::default()
        }
    }

    pub fn block_pairs(b: &[u8], q: &BlockPairs) -> pb::BlockPairsRequest {
        pb::BlockPairsRequest {
            pairs: q
                .pairs
                .iter()
                .map(|&(x, y)| pb::BlockPair { a: s(b, x), b: s(b, y), ..Default::default() })
                .collect(),
            rels: q.rels.iter().map(|&x| s(b, x)).collect(),
            uris: q.uris,
            ..Default::default()
        }
    }

    pub fn list_out(b: &[u8], q: &ListOut) -> pb::ListOutRequest {
        pb::ListOutRequest {
            rel: s(b, q.rel),
            actor: s(b, q.actor),
            limit: q.limit,
            cursor: s(b, q.cursor),
            distinct: q.distinct,
            ..Default::default()
        }
    }

    pub fn list_in(b: &[u8], q: &ListIn) -> pb::ListInRequest {
        pb::ListInRequest {
            rel: s(b, q.rel),
            subject: s(b, q.subject),
            limit: q.limit,
            cursor: s(b, q.cursor),
            ..Default::default()
        }
    }

    pub fn counts(b: &[u8], q: &Counts) -> pb::CountsRequest {
        pb::CountsRequest {
            actors: q.actors.iter().map(|&x| s(b, x)).collect(),
            rels: q.rels.iter().map(|&x| s(b, x)).collect(),
            ..Default::default()
        }
    }

    pub fn intersect(b: &[u8], q: &Intersect) -> pb::IntersectRequest {
        pb::IntersectRequest {
            a: q.a.as_ref().map(|x| side(b, x)).into(),
            b: q.b.as_ref().map(|x| side(b, x)).into(),
            limit: q.limit,
            op: q.op.into(),
            cursor: s(b, q.cursor),
            count: q.count,
            count_limit: q.count_limit,
            ..Default::default()
        }
    }

    pub fn filter(b: &[u8], q: &Filter) -> pb::FilterRequest {
        pb::FilterRequest {
            viewer: s(b, q.viewer),
            actors: q.actors.iter().map(|&x| s(b, x)).collect(),
            drop: q
                .drop
                .iter()
                .map(|d| pb::FilterDrop {
                    rel: s(b, d.rel),
                    dir: d.dir.into(),
                    member_of: d.member_of.as_ref().map(|m| side(b, m)).into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }
}
