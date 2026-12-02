//! The h2c frame and HPACK layers under random input (the cargo-fuzz
//! targets in fuzz/ run the same properties for longer): frames read from
//! any bytes without panicking, and header blocks a model encoder writes
//! (every representation of §6, Huffman or not, table size updates,
//! evictions) decode to the fields it wrote, the dynamic table as the
//! model keeps it.

use std::collections::VecDeque;

use marco_server::h2c::frame::{head, parse, HEAD, MIN_MAX_FRAME};
use marco_server::h2c::hpack::{huffman_encode, Decoder, STATIC};
use proptest::prelude::*;

#[test]
fn frames_from_any_bytes() {
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
        cases: 20_000,
        failure_persistence: None,
        ..Default::default()
    });
    let frames =
        prop::collection::vec((0u8..12, any::<u8>(), 0u32..8, prop::collection::vec(any::<u8>(), 0..40)), 0..6)
            .prop_map(|fs| {
                let mut b = Vec::new();
                for (kind, flags, stream, p) in fs {
                    marco_server::h2c::frame::put_head(&mut b, p.len(), kind, flags, stream);
                    b.extend_from_slice(&p);
                }
                b
            });
    let input = prop_oneof![frames, prop::collection::vec(any::<u8>(), 0..200)];
    runner
        .run(&input, |b| {
            let mut rest = &b[..];
            while let Some(h) = head(rest) {
                let Some(p) = rest.get(HEAD..HEAD + h.len as usize) else { break };
                let _ = parse(&h, p, MIN_MAX_FRAME);
                rest = &rest[HEAD + h.len as usize..];
            }
            Ok(())
        })
        .unwrap();
}

/// (name, value)
type Field = (String, String);

#[derive(Clone, Debug)]
enum Rep {
    Indexed(usize),
    /// (name: static index or a new name, value, indexing, huffman)
    Literal(Result<usize, String>, String, u8, bool),
    SizeUpdate(usize),
}

fn put_int(out: &mut Vec<u8>, flags: u8, n: u8, mut v: usize) {
    let mask = (1usize << n) - 1;
    if v < mask {
        out.push(flags | v as u8);
        return;
    }
    out.push(flags | mask as u8);
    v -= mask;
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_str(out: &mut Vec<u8>, s: &str, huff: bool) {
    if huff {
        let mut h = Vec::new();
        huffman_encode(s.as_bytes(), &mut h);
        put_int(out, 0x80, 7, h.len());
        out.extend_from_slice(&h);
    } else {
        put_int(out, 0, 7, s.len());
        out.extend_from_slice(s.as_bytes());
    }
}

/// The table as RFC 7541 §4 keeps it, and the block the reps encode to; or
/// None where the reps don't make a valid block (the decoder must refuse).
fn model(
    reps: &[Rep],
    table: &mut VecDeque<(String, String)>,
    max: &mut usize,
    limit: usize,
) -> Option<(Vec<u8>, Vec<Field>)> {
    let mut b = Vec::new();
    let mut out = Vec::new();
    let size = |t: &VecDeque<(String, String)>| t.iter().map(|(n, v)| n.len() + v.len() + 32).sum::<usize>();
    let get = |t: &VecDeque<(String, String)>, i: usize| -> Option<(String, String)> {
        match i {
            0 => None,
            1..=61 => Some((STATIC[i - 1].0.into(), STATIC[i - 1].1.into())),
            _ => t.get(i - 62).cloned(),
        }
    };
    for (k, r) in reps.iter().enumerate() {
        match r {
            Rep::SizeUpdate(n) => {
                if k > 0 || *n > limit {
                    return None;
                }
                put_int(&mut b, 0x20, 5, *n);
                *max = *n;
                while size(table) > *max {
                    table.pop_back();
                }
            }
            Rep::Indexed(i) => {
                out.push(get(table, *i)?);
                put_int(&mut b, 0x80, 7, *i);
            }
            Rep::Literal(name, value, mode, huff) => {
                let (flags, n) = [(0x40, 6), (0x00, 4), (0x10, 4)][*mode as usize % 3];
                let nm = match name {
                    Ok(i) => {
                        put_int(&mut b, flags, n, *i);
                        get(table, *i)?.0
                    }
                    Err(s) => {
                        put_int(&mut b, flags, n, 0);
                        put_str(&mut b, s, *huff);
                        s.clone()
                    }
                };
                put_str(&mut b, value, *huff);
                out.push((nm.clone(), value.clone()));
                if flags == 0x40 {
                    let s = nm.len() + value.len() + 32;
                    if s > *max {
                        table.clear();
                    } else {
                        while size(table) + s > *max {
                            table.pop_back();
                        }
                        table.push_front((nm, value.clone()));
                    }
                }
            }
        }
    }
    Some((b, out))
}

#[test]
fn header_blocks_decode_as_written() {
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
        cases: 3_000,
        failure_persistence: None,
        ..Default::default()
    });
    let rep = prop_oneof![
        3 => (1usize..66).prop_map(Rep::Indexed),
        6 => (prop_oneof![(1usize..62).prop_map(Ok), "[a-z-]{1,12}".prop_map(Err)], "\\PC{0,20}", 0u8..3, any::<bool>())
            .prop_map(|(n, v, m, h)| Rep::Literal(n, v, m, h)),
    ];
    // a size update only leads a block: one later is the decoder's to refuse, as the unit tests check
    let block =
        (prop::option::weighted(0.2, 0usize..300), prop::collection::vec(rep, 0..8)).prop_map(|(u, mut reps)| {
            if let Some(n) = u {
                reps.insert(0, Rep::SizeUpdate(n));
            }
            reps
        });
    let blocks = prop::collection::vec(block, 1..6);
    let (decoded, fields) = (std::cell::Cell::new(0), std::cell::Cell::new(0));
    runner
        .run(&blocks, |blocks| {
            let limit = 256;
            let mut d = Decoder::<()>::new(limit);
            let (mut table, mut max) = (VecDeque::new(), limit);
            for reps in &blocks {
                match model(reps, &mut table, &mut max, limit) {
                    Some((b, want)) => {
                        let mut got = Vec::new();
                        let over = d
                            .decode(&b, 1 << 20, |f| {
                                got.push((
                                    String::from_utf8(f.name.to_vec()).unwrap(),
                                    String::from_utf8(f.value.to_vec()).unwrap(),
                                ))
                            })
                            .unwrap_or_else(|e| panic!("{reps:?}: {e:?}"));
                        prop_assert!(!over);
                        prop_assert_eq!(&got, &want);
                        decoded.set(decoded.get() + 1);
                        fields.set(fields.get() + got.len());
                        prop_assert_eq!(d.len(), table.len());
                    }
                    // a block the reps can't make (an index past the table, a late size update)
                    None => break,
                }
            }
            Ok(())
        })
        .unwrap();
    eprintln!("{} blocks, {} fields decoded as written", decoded.get(), fields.get());
    assert!(decoded.get() > 5_000 && fields.get() > 20_000);
}
