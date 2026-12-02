//! HPACK (RFC 7541). The decoder keeps the dynamic table with each entry
//! classified once, when it's inserted, by the caller's [`Classify`]: a
//! header the client sends indexed (most of them, after a connection's first
//! request) costs a table lookup and no string work. The encoder writes the
//! few headers a response has, inserting each repeated one into the
//! client's table once and sending its index after that.

use std::collections::VecDeque;

/// What the caller makes of a header, once per table entry.
pub trait Classify: Clone {
    fn classify(name: &[u8], value: &[u8]) -> Self;
}

/// Plain bytes: no classification (tests, fuzzing).
impl Classify for () {
    fn classify(_: &[u8], _: &[u8]) {}
}

/// A block that breaks HPACK: a connection error, COMPRESSION_ERROR.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Truncated,
    Integer,
    Index,
    Huffman,
    /// A table size update past the limit, or after the block's first field.
    SizeUpdate,
}

/// RFC 7541 Appendix A.
pub const STATIC: [(&str, &str); 61] = [
    (":authority", ""),
    (":method", "GET"),
    (":method", "POST"),
    (":path", "/"),
    (":path", "/index.html"),
    (":scheme", "http"),
    (":scheme", "https"),
    (":status", "200"),
    (":status", "204"),
    (":status", "206"),
    (":status", "304"),
    (":status", "400"),
    (":status", "404"),
    (":status", "500"),
    ("accept-charset", ""),
    ("accept-encoding", "gzip, deflate"),
    ("accept-language", ""),
    ("accept-ranges", ""),
    ("accept", ""),
    ("access-control-allow-origin", ""),
    ("age", ""),
    ("allow", ""),
    ("authorization", ""),
    ("cache-control", ""),
    ("content-disposition", ""),
    ("content-encoding", ""),
    ("content-language", ""),
    ("content-length", ""),
    ("content-location", ""),
    ("content-range", ""),
    ("content-type", ""),
    ("cookie", ""),
    ("date", ""),
    ("etag", ""),
    ("expect", ""),
    ("expires", ""),
    ("from", ""),
    ("host", ""),
    ("if-match", ""),
    ("if-modified-since", ""),
    ("if-none-match", ""),
    ("if-range", ""),
    ("if-unmodified-since", ""),
    ("last-modified", ""),
    ("link", ""),
    ("location", ""),
    ("max-forwards", ""),
    ("proxy-authenticate", ""),
    ("proxy-authorization", ""),
    ("range", ""),
    ("referer", ""),
    ("refresh", ""),
    ("retry-after", ""),
    ("server", ""),
    ("set-cookie", ""),
    ("strict-transport-security", ""),
    ("transfer-encoding", ""),
    ("user-agent", ""),
    ("vary", ""),
    ("via", ""),
    ("www-authenticate", ""),
];

/// An entry's size as the table counts it (§4.1).
fn entry_size(name: usize, value: usize) -> usize {
    name + value + 32
}

struct Entry<C> {
    name: Box<[u8]>,
    value: Box<[u8]>,
    class: C,
}

/// One connection's decoder. `limit` is the table size this end announced
/// (SETTINGS_HEADER_TABLE_SIZE); the client moves the table's size up to it
/// with size updates.
pub struct Decoder<C> {
    table: VecDeque<Entry<C>>,
    statics: Vec<C>,
    size: usize,
    max: usize,
    limit: usize,
}

/// A decoded header: its name and value, and its class.
pub struct Field<'a, C> {
    pub name: &'a [u8],
    pub value: &'a [u8],
    pub class: &'a C,
}

impl<C: Classify> Decoder<C> {
    pub fn new(limit: usize) -> Decoder<C> {
        Decoder {
            table: VecDeque::new(),
            statics: STATIC.iter().map(|(n, v)| C::classify(n.as_bytes(), v.as_bytes())).collect(),
            size: 0,
            max: limit,
            limit,
        }
    }

    /// Decodes a whole header block, handing each field to `f` in order.
    /// `max_list` caps the decoded list's size as SETTINGS_MAX_HEADER_LIST_SIZE
    /// counts it (name + value + 32 a field): past it the block is still
    /// decoded, so the table stays the client's, but no more fields go to
    /// `f`, and the result is true. On an error the table may be half
    /// updated: the connection is done.
    pub fn decode(&mut self, block: &[u8], max_list: usize, mut f: impl FnMut(Field<'_, C>)) -> Result<bool, Error> {
        let mut i = 0;
        let mut list = 0usize;
        let mut first = true;
        let mut scratch_n = Vec::new();
        let mut scratch_v = Vec::new();
        while i < block.len() {
            let b = block[i];
            if b & 0x80 != 0 {
                let idx = int(block, &mut i, 7)?;
                let (name, value, class) = self.get(idx)?;
                list += entry_size(name.len(), value.len());
                if list <= max_list {
                    f(Field { name, value, class });
                }
            } else if b & 0xe0 == 0x20 {
                // a size update comes before any field (§4.2)
                if !first {
                    return Err(Error::SizeUpdate);
                }
                let n = int(block, &mut i, 5)?;
                if n > self.limit {
                    return Err(Error::SizeUpdate);
                }
                self.max = n;
                self.evict(0);
                continue;
            } else {
                // a literal: with incremental indexing (01), or without or never (0000, 0001)
                let indexing = b & 0xc0 == 0x40;
                let idx = int(block, &mut i, if indexing { 6 } else { 4 })?;
                let name =
                    if idx == 0 { string(block, &mut i, &mut scratch_n)?.to_vec() } else { self.get(idx)?.0.to_vec() };
                let value = string(block, &mut i, &mut scratch_v)?.to_vec();
                list += entry_size(name.len(), value.len());
                let class = C::classify(&name, &value);
                if list <= max_list {
                    f(Field { name: &name, value: &value, class: &class });
                }
                if indexing {
                    self.insert(name.into(), value.into(), class);
                }
            }
            first = false;
        }
        Ok(list > max_list)
    }

    fn get(&self, idx: usize) -> Result<(&[u8], &[u8], &C), Error> {
        match idx {
            0 => Err(Error::Index),
            1..=61 => {
                let (n, v) = STATIC[idx - 1];
                Ok((n.as_bytes(), v.as_bytes(), &self.statics[idx - 1]))
            }
            _ => self.table.get(idx - 62).map(|e| (&*e.name, &*e.value, &e.class)).ok_or(Error::Index),
        }
    }

    fn insert(&mut self, name: Box<[u8]>, value: Box<[u8]>, class: C) {
        let s = entry_size(name.len(), value.len());
        if s > self.max {
            // an entry bigger than the table empties it and isn't kept (§4.4)
            self.table.clear();
            self.size = 0;
            return;
        }
        self.evict(s);
        self.size += s;
        self.table.push_front(Entry { name, value, class });
    }

    fn evict(&mut self, room: usize) {
        while self.size + room > self.max {
            let Some(e) = self.table.pop_back() else { break };
            self.size -= entry_size(e.name.len(), e.value.len());
        }
    }

    /// Entries in the dynamic table (tests).
    pub fn len(&self) -> usize {
        self.table.len()
    }

    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }
}

/// An integer with an `n`-bit prefix (§5.1), at most 2^28-ish: anything
/// longer is refused rather than overflowing.
fn int(b: &[u8], i: &mut usize, n: u8) -> Result<usize, Error> {
    let mask = (1u16 << n) as usize - 1;
    let first = *b.get(*i).ok_or(Error::Truncated)? as usize & mask;
    *i += 1;
    if first < mask {
        return Ok(first);
    }
    let mut v = mask;
    let mut shift = 0;
    loop {
        let x = *b.get(*i).ok_or(Error::Truncated)?;
        *i += 1;
        if shift > 21 {
            return Err(Error::Integer);
        }
        v += ((x & 0x7f) as usize) << shift;
        shift += 7;
        if x & 0x80 == 0 {
            return Ok(v);
        }
    }
}

/// A string literal (§5.2), Huffman-decoded into `scratch` when it's coded.
fn string<'a>(b: &'a [u8], i: &mut usize, scratch: &'a mut Vec<u8>) -> Result<&'a [u8], Error> {
    let huff = *b.get(*i).ok_or(Error::Truncated)? & 0x80 != 0;
    let n = int(b, i, 7)?;
    let end = i.checked_add(n).filter(|&e| e <= b.len()).ok_or(Error::Truncated)?;
    let raw = &b[*i..end];
    *i = end;
    if !huff {
        return Ok(raw);
    }
    scratch.clear();
    huffman_decode(raw, scratch)?;
    Ok(scratch)
}

// ------------------------------------------------------------ Huffman (Appendix B)

/// Each symbol's code length; the code is canonical, so the lengths fix it.
/// Symbol 256 is EOS.
const LENGTHS: [u8; 257] = [
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28,
    28, 28, 28, 6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6, 5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12,
    10, 13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6, 15, 5, 6,
    5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6, 6, 5, 6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28, 20, 22, 20, 20, 22, 22,
    22, 23, 22, 23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24, 22, 21, 20,
    22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
    26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28,
    27, 27, 27, 20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28,
    27, 27, 27, 27, 27, 26, 30,
];

const EOS: u16 = 256;

/// Canonical decoding by length: codes of one length are consecutive.
struct Huffman {
    /// Per length 0..=30: the first code, and where its symbols start in `symbols`.
    first: [u32; 31],
    start: [u16; 31],
    count: [u16; 31],
    symbols: [u16; 257],
    /// Per symbol: its code (encoding, tests).
    codes: [u32; 257],
}

static HUFFMAN: std::sync::LazyLock<Huffman> = std::sync::LazyLock::new(|| {
    let mut h = Huffman { first: [0; 31], start: [0; 31], count: [0; 31], symbols: [0; 257], codes: [0; 257] };
    let mut order: Vec<u16> = (0..257).collect();
    order.sort_by_key(|&s| (LENGTHS[s as usize], s));
    let mut code = 0u32;
    let mut prev = LENGTHS[order[0] as usize];
    for (k, &s) in order.iter().enumerate() {
        let l = LENGTHS[s as usize];
        if k > 0 {
            code = (code + 1) << (l - prev);
        }
        prev = l;
        if h.count[l as usize] == 0 {
            h.first[l as usize] = code;
            h.start[l as usize] = k as u16;
        }
        h.count[l as usize] += 1;
        h.symbols[k] = s;
        h.codes[s as usize] = code;
    }
    h
});

pub fn huffman_decode(src: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
    let h = &*HUFFMAN;
    let (mut code, mut len) = (0u32, 0usize);
    for &byte in src {
        for k in (0..8).rev() {
            code = (code << 1) | ((byte >> k) & 1) as u32;
            len += 1;
            if len > 30 {
                return Err(Error::Huffman);
            }
            let c = h.count[len];
            if c > 0 && code >= h.first[len] && code - h.first[len] < c as u32 {
                let s = h.symbols[(h.start[len] as u32 + code - h.first[len]) as usize];
                if s == EOS {
                    return Err(Error::Huffman);
                }
                out.push(s as u8);
                code = 0;
                len = 0;
            }
        }
    }
    // what's left is padding: under 8 bits, all ones (the EOS code's prefix)
    if len > 7 || code != (1 << len) - 1 {
        return Err(Error::Huffman);
    }
    Ok(())
}

/// Huffman-codes `src` (tests and fuzzing: the encoder writes plain strings).
pub fn huffman_encode(src: &[u8], out: &mut Vec<u8>) {
    let h = &*HUFFMAN;
    let (mut acc, mut bits) = (0u64, 0u32);
    for &b in src {
        let l = LENGTHS[b as usize] as u32;
        acc = (acc << l) | h.codes[b as usize] as u64;
        bits += l;
        while bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
        acc &= (1u64 << bits) - 1;
    }
    if bits > 0 {
        out.push(((acc << (8 - bits)) | ((1 << (8 - bits)) - 1)) as u8);
    }
}

// ------------------------------------------------------------ encoding

fn put_int(out: &mut Vec<u8>, flags: u8, n: u8, mut v: usize) {
    let mask = (1usize << n) - 1;
    if v < mask {
        out.push(flags | v as u8);
        return;
    }
    out.push(flags | mask as u8);
    v -= mask;
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_str(out: &mut Vec<u8>, s: &[u8]) {
    put_int(out, 0, 7, s.len());
    out.extend_from_slice(s);
}

/// One connection's encoder: what the client's table holds of ours, newest
/// first, as the client's decoder will hold it.
/// A table entry the encoder keeps: (name, value).
type Kept = (Box<[u8]>, Box<[u8]>);

pub struct Encoder {
    table: VecDeque<Kept>,
    size: usize,
    /// The client's SETTINGS_HEADER_TABLE_SIZE, which the table may use at most.
    max: usize,
    /// The size updates the next block starts with: (the smallest since the
    /// last block, the size now).
    resize: Option<(usize, usize)>,
}

impl Default for Encoder {
    fn default() -> Encoder {
        Encoder { table: VecDeque::new(), size: 0, max: 4096, resize: None }
    }
}

impl Encoder {
    /// The client changed SETTINGS_HEADER_TABLE_SIZE: the next block
    /// signals the smallest size since the last one and then the size now,
    /// so entries the client evicted on the way are evicted here too (§4.2).
    pub fn set_max(&mut self, max: usize) {
        let max = max.min(4096);
        if max == self.max && self.resize.is_none() {
            return;
        }
        let low = self.resize.map_or(max, |(low, _)| low.min(max));
        self.resize = Some((low, max));
        // the client evicts down to the smallest size, so this end does too
        self.max = low;
        self.evict(0);
        self.max = max;
    }

    /// Starts a header block.
    pub fn begin(&mut self, out: &mut Vec<u8>) {
        if let Some((low, now)) = self.resize.take() {
            put_int(out, 0x20, 5, low);
            if now != low {
                put_int(out, 0x20, 5, now);
            }
        }
    }

    /// A field from the static table, whole.
    pub fn indexed(&self, out: &mut Vec<u8>, idx: usize) {
        put_int(out, 0x80, 7, idx);
    }

    /// A field the table should keep: its index when the client has it,
    /// else a literal that adds it. `name` is a static table index.
    pub fn kept(&mut self, out: &mut Vec<u8>, name: usize, name_str: &[u8], value: &[u8]) {
        if let Some(i) = self.table.iter().position(|(n, v)| &**n == name_str && &**v == value) {
            put_int(out, 0x80, 7, 62 + i);
            return;
        }
        let s = entry_size(name_str.len(), value.len());
        if s > self.max {
            self.literal(out, name, value);
            return;
        }
        put_int(out, 0x40, 6, name);
        put_str(out, value);
        self.evict(s);
        self.size += s;
        self.table.push_front((name_str.into(), value.into()));
    }

    /// A field sent as it is and kept nowhere: static table name `name`
    /// (0: `name_str` written out).
    pub fn literal_named(&self, out: &mut Vec<u8>, name: usize, name_str: &[u8], value: &[u8]) {
        put_int(out, 0, 4, name);
        if name == 0 {
            put_str(out, name_str);
        }
        put_str(out, value);
    }

    fn literal(&self, out: &mut Vec<u8>, name: usize, value: &[u8]) {
        put_int(out, 0, 4, name);
        put_str(out, value);
    }

    /// A field with a name the static table lacks, kept in the client's table.
    pub fn kept_new(&mut self, out: &mut Vec<u8>, name: &[u8], value: &[u8]) {
        if let Some(i) = self.table.iter().position(|(n, v)| &**n == name && &**v == value) {
            put_int(out, 0x80, 7, 62 + i);
            return;
        }
        let s = entry_size(name.len(), value.len());
        if s > self.max {
            self.literal_named(out, 0, name, value);
            return;
        }
        out.push(0x40);
        put_str(out, name);
        put_str(out, value);
        self.evict(s);
        self.size += s;
        self.table.push_front((name.into(), value.into()));
    }

    fn evict(&mut self, room: usize) {
        while self.size + room > self.max {
            let Some((n, v)) = self.table.pop_back() else { break };
            self.size -= entry_size(n.len(), v.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(d: &mut Decoder<()>, block: &[u8]) -> Result<Vec<(String, String)>, Error> {
        let mut v = Vec::new();
        let over = d.decode(block, 1 << 16, |f| {
            v.push((String::from_utf8_lossy(f.name).into_owned(), String::from_utf8_lossy(f.value).into_owned()))
        })?;
        assert!(!over);
        Ok(v)
    }

    fn unhex(s: &str) -> Vec<u8> {
        let s: String = s.split_whitespace().collect();
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }

    /// RFC 7541 C.4: requests with Huffman coding, the table carried across.
    #[test]
    fn appendix_c4() {
        let mut d = Decoder::<()>::new(4096);
        let r1 = fields(&mut d, &unhex("8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff")).unwrap();
        assert_eq!(r1[3], (":authority".into(), "www.example.com".into()));
        let r2 = fields(&mut d, &unhex("8286 84be 5886 a8eb 1064 9cbf")).unwrap();
        assert_eq!(r2[4], ("cache-control".into(), "no-cache".into()));
        let r3 = fields(&mut d, &unhex("8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf")).unwrap();
        assert_eq!(r3[2], (":path".into(), "/index.html".into()));
        assert_eq!(r3[4], ("custom-key".into(), "custom-value".into()));
        assert_eq!(d.len(), 3);
    }

    #[test]
    fn huffman_round_trips_and_refuses_bad_padding() {
        for s in [&b""[..], b"www.example.com", b"application/grpc", &(0..=255u8).collect::<Vec<_>>()] {
            let mut e = Vec::new();
            huffman_encode(s, &mut e);
            let mut d = Vec::new();
            huffman_decode(&e, &mut d).unwrap();
            assert_eq!(d, s);
        }
        let mut d = Vec::new();
        assert_eq!(huffman_decode(&[0x00], &mut d), Err(Error::Huffman), "padding of zeros");
        assert_eq!(huffman_decode(&[0xff, 0xff, 0xff, 0xff], &mut d), Err(Error::Huffman), "EOS");
    }

    #[test]
    fn size_updates_and_limits() {
        let mut d = Decoder::<()>::new(256);
        assert_eq!(fields(&mut d, &[0x3f, 0xe2, 0x1f]), Err(Error::SizeUpdate), "past the limit");
        assert_eq!(fields(&mut d, &[0x82, 0x20]), Err(Error::SizeUpdate), "after a field");
        assert!(fields(&mut d, &[0x20, 0x82]).is_ok());
        assert_eq!(fields(&mut d, &[0xbe]), Err(Error::Index), "an empty dynamic table");
        assert_eq!(fields(&mut d, &[0x80]), Err(Error::Index), "index 0");
        assert_eq!(fields(&mut d, &[0xff, 0xff, 0xff, 0xff, 0xff, 0x7f]), Err(Error::Integer));
        assert_eq!(fields(&mut d, &[0x40, 0x05, b'a']), Err(Error::Truncated));
        // past the list cap: decoded on, the table kept in step, no more fields handed out
        let mut d = Decoder::<()>::new(4096);
        let mut n = 0;
        let block = [0x82, 0x86, 0x40, 0x01, b'a', 0x01, b'b'];
        assert_eq!(d.decode(&block, 50, |_| n += 1), Ok(true));
        assert_eq!((n, d.len()), (1, 1), "one field under the cap; the literal still indexed");
    }

    /// Shrinking the table and growing it back between two blocks signals
    /// both (§4.2): the client's entries go, as ours did.
    #[test]
    fn a_shrink_and_a_regrow_are_both_signaled() {
        let mut e = Encoder::default();
        let mut d = Decoder::<()>::new(4096);
        let block = |e: &mut Encoder| {
            let mut b = Vec::new();
            e.begin(&mut b);
            e.kept_new(&mut b, b"x-a", b"1");
            b
        };
        let b = block(&mut e);
        fields(&mut d, &b).unwrap();
        e.set_max(0);
        e.set_max(4096);
        let b = block(&mut e);
        assert_eq!(&b[..1], &[0x20], "the smallest size first: {b:?}");
        fields(&mut d, &b).unwrap();
        assert_eq!(d.len(), 1, "the client's table holds what ours does");
        let b = block(&mut e);
        assert_eq!(fields(&mut d, &b).unwrap(), vec![("x-a".into(), "1".into())]);
    }

    #[test]
    fn the_encoder_indexes_what_it_keeps() {
        let mut e = Encoder::default();
        let mut d = Decoder::<()>::new(4096);
        for round in 0..3 {
            let mut b = Vec::new();
            e.begin(&mut b);
            e.indexed(&mut b, 8);
            e.kept(&mut b, 31, b"content-type", b"application/grpc+proto");
            e.kept_new(&mut b, b"grpc-accept-encoding", b"gzip, zstd");
            e.literal_named(&mut b, 33, b"date", b"Tue, 01 Dec 2026 00:00:00 GMT");
            if round == 1 {
                // the date: a two-byte name index, its length, 29 bytes
                assert_eq!(b.len(), 3 + 2 + 1 + 29, "status, two indexed fields and the date");
            }
            let f = fields(&mut d, &b).unwrap();
            assert_eq!(f[1], ("content-type".into(), "application/grpc+proto".into()));
            assert_eq!(f[2], ("grpc-accept-encoding".into(), "gzip, zstd".into()));
            if round == 1 {
                e.set_max(0);
            }
        }
    }
}
