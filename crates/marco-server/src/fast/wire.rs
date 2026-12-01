//! Protobuf on the wire, read in place and written into one buffer. The
//! reader accepts a strict subset of what buffa decodes: anything it isn't
//! sure buffa reads the same way (a non-minimal varint, a group, a wire type
//! a known field doesn't have, a singular message twice) is None, and the
//! request goes to the router.

/// A string field's place in the request body.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Span {
    pub at: u32,
    pub len: u32,
}

impl Span {
    pub fn is_empty(self) -> bool {
        self.len == 0
    }
}

pub const VARINT: u8 = 0;
pub const I64: u8 = 1;
pub const LEN: u8 = 2;
pub const I32: u8 = 5;

/// The largest field number protobuf allows.
const MAX_FIELD: u64 = (1 << 29) - 1;

pub struct Rd<'a> {
    b: &'a [u8],
    i: usize,
    end: usize,
}

impl<'a> Rd<'a> {
    pub fn new(b: &'a [u8]) -> Rd<'a> {
        Rd { b, i: 0, end: b.len() }
    }

    /// A reader over the next length-delimited field: a nested message.
    pub fn msg(&mut self) -> Option<Rd<'a>> {
        let s = self.span()?;
        Some(Rd { b: self.b, i: s.at as usize, end: (s.at + s.len) as usize })
    }

    pub fn done(&self) -> bool {
        self.i >= self.end
    }

    /// A minimal varint of at most 10 bytes.
    #[inline]
    pub fn varint(&mut self) -> Option<u64> {
        let mut v: u64 = 0;
        for k in 0..10 {
            let x = *self.b[..self.end].get(self.i)?;
            self.i += 1;
            if k == 9 && x > 1 {
                return None;
            }
            v |= ((x & 0x7f) as u64) << (7 * k);
            if x < 0x80 {
                // a trailing zero byte would be a longer encoding than needed
                if x == 0 && k > 0 {
                    return None;
                }
                return Some(v);
            }
        }
        None
    }

    /// The next field's number and wire type; None at the end or on a bad tag.
    #[inline]
    pub fn tag(&mut self) -> Option<(u32, u8)> {
        let t = self.varint()?;
        let field = t >> 3;
        if field == 0 || field > MAX_FIELD {
            return None;
        }
        Some((field as u32, (t & 7) as u8))
    }

    #[inline]
    pub fn span(&mut self) -> Option<Span> {
        let n = self.varint()?;
        let left = (self.end - self.i) as u64;
        if n > left {
            return None;
        }
        let s = Span { at: self.i as u32, len: n as u32 };
        self.i += n as usize;
        Some(s)
    }

    /// A string field: valid UTF-8, as buffa checks it.
    #[inline]
    pub fn str(&mut self) -> Option<Span> {
        let s = self.span()?;
        std::str::from_utf8(&self.b[s.at as usize..(s.at + s.len) as usize]).ok()?;
        Some(s)
    }

    /// Skips a field of a number the message doesn't know.
    pub fn skip(&mut self, wt: u8) -> Option<()> {
        let n = match wt {
            VARINT => {
                self.varint()?;
                return Some(());
            }
            LEN => {
                self.span()?;
                return Some(());
            }
            I64 => 8,
            I32 => 4,
            _ => return None,
        };
        if self.end - self.i < n {
            return None;
        }
        self.i += n;
        Some(())
    }
}

/// A body's string at `s`; the reader checked it's UTF-8.
#[inline]
pub fn str_at(b: &[u8], s: Span) -> &str {
    let x = &b[s.at as usize..(s.at + s.len) as usize];
    debug_assert!(std::str::from_utf8(x).is_ok());
    // SAFETY: every Span the reader hands out for a string passed from_utf8
    unsafe { std::str::from_utf8_unchecked(x) }
}

#[inline]
pub fn varint_len(v: u64) -> usize {
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

/// A length-delimited field's bytes on the wire, tag (of a field under 16)
/// included.
#[inline]
pub fn len_field(n: usize) -> usize {
    1 + varint_len(n as u64) + n
}

/// A string field's bytes on the wire: none when it's empty, as proto3
/// leaves it out.
#[inline]
pub fn str_field(n: usize) -> usize {
    if n == 0 {
        0
    } else {
        len_field(n)
    }
}

/// A varint field's bytes on the wire; none for 0.
#[inline]
pub fn u64_field(v: u64) -> usize {
    if v == 0 {
        0
    } else {
        1 + varint_len(v)
    }
}

/// Writes fields as buffa encodes them: numbers below 16, in order, a
/// scalar at its default left out.
pub struct W<'a>(pub &'a mut Vec<u8>);

impl W<'_> {
    #[inline]
    pub fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }

    #[inline]
    pub fn tag(&mut self, field: u8, wt: u8) {
        debug_assert!(field < 16);
        self.0.push((field << 3) | wt);
    }

    /// A length-delimited field, written even when empty (a repeated
    /// element, or a message whose length the caller computed).
    #[inline]
    pub fn bytes(&mut self, field: u8, b: &[u8]) {
        self.tag(field, LEN);
        self.varint(b.len() as u64);
        self.0.extend_from_slice(b);
    }

    /// A singular string: left out when empty.
    #[inline]
    pub fn string(&mut self, field: u8, b: &[u8]) {
        if !b.is_empty() {
            self.bytes(field, b);
        }
    }

    /// A nested message's tag and length; its fields follow.
    #[inline]
    pub fn message(&mut self, field: u8, len: usize) {
        self.tag(field, LEN);
        self.varint(len as u64);
    }

    #[inline]
    pub fn u64(&mut self, field: u8, v: u64) {
        if v != 0 {
            self.tag(field, VARINT);
            self.varint(v);
        }
    }

    #[inline]
    pub fn bool(&mut self, field: u8, v: bool) {
        if v {
            self.tag(field, VARINT);
            self.0.push(1);
        }
    }

    /// A packed repeated bool: left out when empty.
    pub fn bools(&mut self, field: u8, v: impl ExactSizeIterator<Item = bool>) {
        if v.len() == 0 {
            return;
        }
        self.tag(field, LEN);
        self.varint(v.len() as u64);
        self.0.extend(v.map(u8::from));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_round_trip_and_size() {
        for v in [0u64, 1, 127, 128, 300, 16383, 16384, u32::MAX as u64, u64::MAX] {
            let mut b = Vec::new();
            W(&mut b).varint(v);
            assert_eq!(b.len(), varint_len(v), "{v}");
            assert_eq!(Rd::new(&b).varint(), Some(v));
        }
        assert_eq!(Rd::new(&[0x80, 0x00]).varint(), None, "not minimal");
        assert_eq!(Rd::new(&[0xff; 10]).varint(), None, "past 64 bits");
        assert_eq!(Rd::new(&[0x80]).varint(), None, "truncated");
    }
}
