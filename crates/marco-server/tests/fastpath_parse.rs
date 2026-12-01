//! The fast path's request reader against buffa's decode, as the router
//! decodes (an owned view, then the message): on any bytes it never panics,
//! and what it reads is what buffa reads, or it reads nothing and the
//! request goes to the router. Inputs are random bytes, and valid requests
//! truncated, with bytes flipped or inserted, with unknown fields, and
//! concatenated with another (a merge).

use buffa::view::{HasMessageView, OwnedView};
use buffa::{ExtensionSet, Message};
use bytes::Bytes;
use marco_proto::v1::*;
use marco_server::fast::req::{self, owned};
use proptest::prelude::*;

/// buffa's decode of `b` as the router runs it, unknown fields dropped.
fn theirs<M>(b: &[u8]) -> Option<M>
where
    M: HasMessageView + Message,
{
    let opts = connectrpc::Limits::default().decode_options();
    OwnedView::<M::View<'static>>::decode_with_options(Bytes::copy_from_slice(b), &opts)
        .ok()
        .map(|v| v.to_owned_message())
}

fn side(s: &mut ListSide) {
    s.unknown_fields_mut().clear();
}

/// Every reader on `b`; how many read it.
fn check(b: &[u8]) -> usize {
    let mut read = 0;
    macro_rules! same {
        ($parse:expr, $owned:expr, $ty:ty, $clear:expr) => {
            if let Some(q) = $parse(b) {
                read += 1;
                let mut t: $ty = theirs(b).unwrap_or_else(|| panic!("read {:?}, which buffa refuses", b));
                t.unknown_fields_mut().clear();
                #[allow(clippy::redundant_closure_call)]
                ($clear)(&mut t);
                assert_eq!($owned(b, &q), t, "{b:?}");
            }
        };
    }
    same!(req::has, owned::has, HasRequest, |_: &mut HasRequest| ());
    same!(req::relationships, owned::relationships, RelationshipsRequest, |_: &mut RelationshipsRequest| ());
    same!(req::block_pairs, owned::block_pairs, BlockPairsRequest, |t: &mut BlockPairsRequest| {
        for p in &mut t.pairs {
            p.unknown_fields_mut().clear();
        }
    });
    same!(req::list_out, owned::list_out, ListOutRequest, |_: &mut ListOutRequest| ());
    same!(req::list_in, owned::list_in, ListInRequest, |_: &mut ListInRequest| ());
    same!(req::counts, owned::counts, CountsRequest, |_: &mut CountsRequest| ());
    same!(req::intersect, owned::intersect, IntersectRequest, |t: &mut IntersectRequest| {
        if let Some(s) = t.a.as_option_mut() {
            side(s);
        }
        if let Some(s) = t.b.as_option_mut() {
            side(s);
        }
    });
    same!(req::filter, owned::filter, FilterRequest, |t: &mut FilterRequest| {
        for d in &mut t.drop {
            d.unknown_fields_mut().clear();
            if let Some(s) = d.member_of.as_option_mut() {
                side(s);
            }
        }
    });
    read
}

fn s() -> impl Strategy<Value = String> {
    prop_oneof![Just(String::new()), "[a-z]{1,8}", Just("did:plc:abcdefghijklmnopqrstuvwx".to_string()), "\\PC{0,6}",]
}

fn strings(max: usize) -> impl Strategy<Value = Vec<String>> {
    prop::collection::vec(s(), 0..max)
}

fn list_side() -> impl Strategy<Value = ListSide> {
    (s(), -1i32..4, s()).prop_map(|(rel, dir, actor)| ListSide { rel, dir: dir.into(), actor, ..Default::default() })
}

/// A valid request of any of the eight, encoded.
fn valid() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        (s(), s(), s()).prop_map(|(rel, from, to)| HasRequest { rel, from, to, ..Default::default() }.encode_to_vec()),
        (s(), strings(6), strings(3), any::<bool>()).prop_map(|(actor, others, rels, via)| {
            let mut r = RelationshipsRequest { actor, others, rels, ..Default::default() };
            if via {
                r.via.push(Via::default());
            }
            r.encode_to_vec()
        }),
        (prop::collection::vec((s(), s()), 0..4), strings(3), any::<bool>()).prop_map(|(p, rels, uris)| {
            BlockPairsRequest {
                pairs: p.into_iter().map(|(a, b)| BlockPair { a, b, ..Default::default() }).collect(),
                rels,
                uris,
                ..Default::default()
            }
            .encode_to_vec()
        }),
        (s(), s(), any::<u32>(), s(), any::<bool>()).prop_map(|(rel, actor, limit, cursor, distinct)| {
            ListOutRequest { rel, actor, limit, cursor, distinct, ..Default::default() }.encode_to_vec()
        }),
        (s(), s(), any::<u32>(), s()).prop_map(|(rel, subject, limit, cursor)| {
            ListInRequest { rel, subject, limit, cursor, ..Default::default() }.encode_to_vec()
        }),
        (strings(6), strings(3))
            .prop_map(|(actors, rels)| CountsRequest { actors, rels, ..Default::default() }.encode_to_vec()),
        (
            prop::option::of(list_side()),
            prop::option::of(list_side()),
            any::<u32>(),
            -1i32..4,
            s(),
            any::<bool>(),
            any::<u32>()
        )
            .prop_map(|(a, b, limit, op, cursor, count, count_limit)| {
                IntersectRequest {
                    a: a.into(),
                    b: b.into(),
                    limit,
                    op: op.into(),
                    cursor,
                    count,
                    count_limit,
                    ..Default::default()
                }
                .encode_to_vec()
            }),
        (s(), strings(6), prop::collection::vec((s(), -1i32..4, prop::option::of(list_side())), 0..3)).prop_map(
            |(viewer, actors, drops)| {
                FilterRequest {
                    viewer,
                    actors,
                    drop: drops
                        .into_iter()
                        .map(|(rel, dir, m)| FilterDrop {
                            rel,
                            dir: dir.into(),
                            member_of: m.into(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
        ),
    ]
}

/// A field of a number no request uses (or one they do, of the wrong
/// type), in one of the four wire types readers skip, or a group.
fn unknown() -> impl Strategy<Value = Vec<u8>> {
    (1u32..40, 0u8..6, prop::collection::vec(any::<u8>(), 0..10)).prop_map(|(f, wt, payload)| {
        let mut b = Vec::new();
        let mut tag = ((f as u64) << 3) | wt as u64;
        while tag >= 0x80 {
            b.push(tag as u8 | 0x80);
            tag >>= 7;
        }
        b.push(tag as u8);
        match wt {
            0 => b.push(payload.first().copied().unwrap_or(0) & 0x7f),
            1 => b.extend(payload.iter().copied().chain(std::iter::repeat(0)).take(8)),
            2 => {
                b.push(payload.len() as u8);
                b.extend(&payload);
            }
            5 => b.extend(payload.iter().copied().chain(std::iter::repeat(0)).take(4)),
            _ => b.extend(&payload),
        }
        b
    })
}

fn mutated() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        3 => valid(),
        1 => (valid(), any::<prop::sample::Index>()).prop_map(|(b, i)| {
            let n = if b.is_empty() { 0 } else { i.index(b.len()) };
            b[..n].to_vec()
        }),
        1 => (valid(), any::<prop::sample::Index>(), any::<u8>()).prop_map(|(mut b, i, x)| {
            if !b.is_empty() {
                let k = i.index(b.len());
                b[k] ^= x;
            }
            b
        }),
        1 => (valid(), any::<prop::sample::Index>(), prop::collection::vec(any::<u8>(), 1..4)).prop_map(|(mut b, i, x)| {
            let k = if b.is_empty() { 0 } else { i.index(b.len() + 1) };
            b.splice(k..k, x);
            b
        }),
        2 => (valid(), unknown(), any::<bool>()).prop_map(|(b, u, front)| if front {
            [u, b].concat()
        } else {
            [b, u].concat()
        }),
        2 => (valid(), valid()).prop_map(|(a, b)| [a, b].concat()),
        1 => prop::collection::vec(any::<u8>(), 0..48),
    ]
}

#[test]
fn the_reader_matches_buffa_or_reads_nothing() {
    let cfg = ProptestConfig { cases: 50_000, failure_persistence: None, ..ProptestConfig::default() };
    let mut runner = proptest::test_runner::TestRunner::new(cfg);
    let (read, total) = (std::cell::Cell::new(0), std::cell::Cell::new(0));
    runner
        .run(&mutated(), |b| {
            total.set(total.get() + 1);
            read.set(read.get() + (check(&b) > 0) as u32);
            Ok(())
        })
        .unwrap();
    eprintln!("{} of {} inputs read by a fast reader, the rest left to the router", read.get(), total.get());
    assert!(read.get() * 10 > total.get() && read.get() < total.get(), "{} of {}", read.get(), total.get());
}

/// The run above isn't vacuous: valid requests read, and bytes no request
/// is read by none.
#[test]
fn valid_requests_read() {
    let has =
        HasRequest { rel: "follow".into(), from: "a".into(), to: "b".into(), ..Default::default() }.encode_to_vec();
    assert!(check(&has) >= 1);
    assert_eq!(check(&[0xff, 0xff, 0xff]), 0);
    assert_eq!(check(&[0x0b]), 0, "a group");
    let side = |r: &str| ListSide { rel: r.into(), dir: 1.into(), actor: "x".into(), ..Default::default() };
    let i =
        IntersectRequest { a: side("follow").into(), b: side("block").into(), ..Default::default() }.encode_to_vec();
    assert!(req::intersect(&i).is_some());
    assert!(req::intersect(&[i.clone(), i].concat()).is_none(), "a side twice merges: the router's");
}
