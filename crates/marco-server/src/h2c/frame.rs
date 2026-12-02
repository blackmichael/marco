//! HTTP/2 frames (RFC 9113 §4, §6), read in place from a connection's read
//! buffer and written into its write buffer. Reading checks what §6 asks of
//! each frame on its own (sizes, stream 0 or not, padding, settings' ranges);
//! what depends on the connection's state is the loop's.

/// What a client sends first.
pub const PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

pub const HEAD: usize = 9;

/// The smallest SETTINGS_MAX_FRAME_SIZE, and the default.
pub const MIN_MAX_FRAME: u32 = 1 << 14;
pub const MAX_MAX_FRAME: u32 = (1 << 24) - 1;
pub const MAX_WINDOW: u32 = (1 << 31) - 1;

pub const DATA: u8 = 0;
pub const HEADERS: u8 = 1;
pub const PRIORITY: u8 = 2;
pub const RST_STREAM: u8 = 3;
pub const SETTINGS: u8 = 4;
pub const PUSH_PROMISE: u8 = 5;
pub const PING: u8 = 6;
pub const GOAWAY: u8 = 7;
pub const WINDOW_UPDATE: u8 = 8;
pub const CONTINUATION: u8 = 9;

pub const END_STREAM: u8 = 0x1;
pub const ACK: u8 = 0x1;
pub const END_HEADERS: u8 = 0x4;
pub const PADDED: u8 = 0x8;
pub const PRIORITY_FLAG: u8 = 0x20;

pub const SETTINGS_HEADER_TABLE_SIZE: u16 = 1;
pub const SETTINGS_ENABLE_PUSH: u16 = 2;
pub const SETTINGS_MAX_CONCURRENT_STREAMS: u16 = 3;
pub const SETTINGS_INITIAL_WINDOW_SIZE: u16 = 4;
pub const SETTINGS_MAX_FRAME_SIZE: u16 = 5;
pub const SETTINGS_MAX_HEADER_LIST_SIZE: u16 = 6;

/// Error codes (§7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Code {
    NoError = 0,
    Protocol = 1,
    Internal = 2,
    FlowControl = 3,
    SettingsTimeout = 4,
    StreamClosed = 5,
    FrameSize = 6,
    RefusedStream = 7,
    Cancel = 8,
    Compression = 9,
    EnhanceYourCalm = 11,
}

/// A frame the connection can't take: the whole connection's (a GOAWAY),
/// or one stream's (an RST_STREAM).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Conn(Code),
    Stream(u32, Code),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    pub len: u32,
    pub kind: u8,
    pub flags: u8,
    pub stream: u32,
}

/// The frame header at the front of `b`, if all nine bytes are there.
#[inline]
pub fn head(b: &[u8]) -> Option<Head> {
    let h: &[u8; HEAD] = b.get(..HEAD)?.try_into().ok()?;
    Some(Head {
        len: u32::from_be_bytes([0, h[0], h[1], h[2]]),
        kind: h[3],
        flags: h[4],
        // the reserved bit is ignored on receipt (§4.1)
        stream: u32::from_be_bytes([h[5], h[6], h[7], h[8]]) & MAX_WINDOW,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Priority {
    pub dependency: u32,
    pub exclusive: bool,
    pub weight: u8,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Frame<'a> {
    /// `flow` is the whole payload, padding included: what flow control counts.
    Data {
        stream: u32,
        end_stream: bool,
        data: &'a [u8],
        flow: u32,
    },
    Headers {
        stream: u32,
        end_stream: bool,
        end_headers: bool,
        block: &'a [u8],
    },
    Priority {
        stream: u32,
    },
    RstStream {
        stream: u32,
        code: u32,
    },
    Settings {
        ack: bool,
        params: &'a [u8],
    },
    Ping {
        ack: bool,
        data: [u8; 8],
    },
    GoAway {
        last: u32,
        code: u32,
    },
    WindowUpdate {
        stream: u32,
        increment: u32,
    },
    Continuation {
        stream: u32,
        end_headers: bool,
        block: &'a [u8],
    },
    /// A type this end doesn't know: ignored (§4.1).
    Unknown,
}

/// `payload` without its padding (§6.1), given the PADDED flag.
fn unpad(flags: u8, payload: &[u8]) -> Result<&[u8], Error> {
    if flags & PADDED == 0 {
        return Ok(payload);
    }
    let (&pad, rest) = payload.split_first().ok_or(Error::Conn(Code::FrameSize))?;
    let pad = pad as usize;
    if pad > rest.len() {
        return Err(Error::Conn(Code::Protocol));
    }
    Ok(&rest[..rest.len() - pad])
}

fn u32_at(b: &[u8], i: usize) -> u32 {
    u32::from_be_bytes(b[i..i + 4].try_into().unwrap())
}

/// The frame `h` heads, its payload `p` (exactly `h.len` bytes). `max_frame`
/// is this end's SETTINGS_MAX_FRAME_SIZE.
pub fn parse<'a>(h: &Head, p: &'a [u8], max_frame: u32) -> Result<Frame<'a>, Error> {
    debug_assert_eq!(p.len(), h.len as usize);
    if h.len > max_frame {
        return Err(Error::Conn(Code::FrameSize));
    }
    let s = h.stream;
    let on_stream = |f: Frame<'a>| if s == 0 { Err(Error::Conn(Code::Protocol)) } else { Ok(f) };
    let on_conn = |f: Frame<'a>| if s != 0 { Err(Error::Conn(Code::Protocol)) } else { Ok(f) };
    match h.kind {
        DATA => {
            let data = unpad(h.flags, p)?;
            on_stream(Frame::Data { stream: s, end_stream: h.flags & END_STREAM != 0, data, flow: h.len })
        }
        HEADERS => {
            if s == 0 {
                return Err(Error::Conn(Code::Protocol));
            }
            let mut block = unpad(h.flags, p)?;
            if h.flags & PRIORITY_FLAG != 0 {
                if block.len() < 5 {
                    return Err(Error::Conn(Code::FrameSize));
                }
                if u32_at(block, 0) & MAX_WINDOW == s {
                    return Err(Error::Stream(s, Code::Protocol));
                }
                block = &block[5..];
            }
            Ok(Frame::Headers {
                stream: s,
                end_stream: h.flags & END_STREAM != 0,
                end_headers: h.flags & END_HEADERS != 0,
                block,
            })
        }
        PRIORITY => {
            if s == 0 {
                return Err(Error::Conn(Code::Protocol));
            }
            if h.len != 5 {
                return Err(Error::Stream(s, Code::FrameSize));
            }
            if u32_at(p, 0) & MAX_WINDOW == s {
                return Err(Error::Stream(s, Code::Protocol));
            }
            Ok(Frame::Priority { stream: s })
        }
        RST_STREAM => {
            if s == 0 {
                return Err(Error::Conn(Code::Protocol));
            }
            if h.len != 4 {
                return Err(Error::Conn(Code::FrameSize));
            }
            Ok(Frame::RstStream { stream: s, code: u32_at(p, 0) })
        }
        SETTINGS => {
            if s != 0 {
                return Err(Error::Conn(Code::Protocol));
            }
            let ack = h.flags & ACK != 0;
            if (ack && h.len != 0) || !h.len.is_multiple_of(6) {
                return Err(Error::Conn(Code::FrameSize));
            }
            for (id, v) in settings(p) {
                match id {
                    SETTINGS_ENABLE_PUSH if v > 1 => return Err(Error::Conn(Code::Protocol)),
                    SETTINGS_INITIAL_WINDOW_SIZE if v > MAX_WINDOW => return Err(Error::Conn(Code::FlowControl)),
                    SETTINGS_MAX_FRAME_SIZE if !(MIN_MAX_FRAME..=MAX_MAX_FRAME).contains(&v) => {
                        return Err(Error::Conn(Code::Protocol))
                    }
                    _ => {}
                }
            }
            Ok(Frame::Settings { ack, params: p })
        }
        // a client never pushes (§8.4)
        PUSH_PROMISE => Err(Error::Conn(Code::Protocol)),
        PING => {
            if s != 0 {
                return Err(Error::Conn(Code::Protocol));
            }
            if h.len != 8 {
                return Err(Error::Conn(Code::FrameSize));
            }
            Ok(Frame::Ping { ack: h.flags & ACK != 0, data: p.try_into().unwrap() })
        }
        GOAWAY => {
            if h.len < 8 {
                return Err(Error::Conn(Code::FrameSize));
            }
            on_conn(Frame::GoAway { last: u32_at(p, 0) & MAX_WINDOW, code: u32_at(p, 4) })
        }
        WINDOW_UPDATE => {
            if h.len != 4 {
                return Err(Error::Conn(Code::FrameSize));
            }
            let increment = u32_at(p, 0) & MAX_WINDOW;
            if increment == 0 {
                return Err(if s == 0 { Error::Conn(Code::Protocol) } else { Error::Stream(s, Code::Protocol) });
            }
            Ok(Frame::WindowUpdate { stream: s, increment })
        }
        CONTINUATION => on_stream(Frame::Continuation { stream: s, end_headers: h.flags & END_HEADERS != 0, block: p }),
        _ => Ok(Frame::Unknown),
    }
}

/// A SETTINGS payload's (identifier, value) pairs.
pub fn settings(p: &[u8]) -> impl Iterator<Item = (u16, u32)> + '_ {
    p.as_chunks::<6>().0.iter().map(|c| (u16::from_be_bytes([c[0], c[1]]), u32_at(c, 2)))
}

// ------------------------------------------------------------ writing

#[inline]
pub fn put_head(out: &mut Vec<u8>, len: usize, kind: u8, flags: u8, stream: u32) {
    debug_assert!(len <= MAX_MAX_FRAME as usize);
    let l = (len as u32).to_be_bytes();
    out.extend_from_slice(&[l[1], l[2], l[3], kind, flags]);
    out.extend_from_slice(&stream.to_be_bytes());
}

pub fn put_settings(out: &mut Vec<u8>, params: &[(u16, u32)]) {
    put_head(out, 6 * params.len(), SETTINGS, 0, 0);
    for &(id, v) in params {
        out.extend_from_slice(&id.to_be_bytes());
        out.extend_from_slice(&v.to_be_bytes());
    }
}

pub fn put_settings_ack(out: &mut Vec<u8>) {
    put_head(out, 0, SETTINGS, ACK, 0);
}

pub fn put_ping_ack(out: &mut Vec<u8>, data: &[u8; 8]) {
    put_head(out, 8, PING, ACK, 0);
    out.extend_from_slice(data);
}

pub fn put_window_update(out: &mut Vec<u8>, stream: u32, increment: u32) {
    put_head(out, 4, WINDOW_UPDATE, 0, stream);
    out.extend_from_slice(&increment.to_be_bytes());
}

pub fn put_rst_stream(out: &mut Vec<u8>, stream: u32, code: Code) {
    put_head(out, 4, RST_STREAM, 0, stream);
    out.extend_from_slice(&(code as u32).to_be_bytes());
}

pub fn put_goaway(out: &mut Vec<u8>, last: u32, code: Code) {
    put_head(out, 8, GOAWAY, 0, 0);
    out.extend_from_slice(&last.to_be_bytes());
    out.extend_from_slice(&(code as u32).to_be_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(kind: u8, flags: u8, stream: u32, p: &[u8]) -> Vec<u8> {
        let mut b = Vec::new();
        put_head(&mut b, p.len(), kind, flags, stream);
        b.extend_from_slice(p);
        b
    }

    fn read(b: &[u8]) -> Result<Frame<'_>, Error> {
        let h = head(b).unwrap();
        parse(&h, &b[HEAD..], MIN_MAX_FRAME)
    }

    #[test]
    fn frames_read_and_refuse_as_section_6_says() {
        let b = frame(DATA, PADDED | END_STREAM, 1, &[2, b'h', b'i', 0, 0]);
        assert_eq!(read(&b), Ok(Frame::Data { stream: 1, end_stream: true, data: b"hi", flow: 5 }));
        assert_eq!(
            read(&frame(DATA, PADDED, 1, &[5, 0])),
            Err(Error::Conn(Code::Protocol)),
            "padding past the payload"
        );
        assert_eq!(read(&frame(DATA, 0, 0, b"x")), Err(Error::Conn(Code::Protocol)), "DATA on stream 0");
        let hp = [0, 0, 0, 3, 16, 0x82];
        assert_eq!(
            read(&frame(HEADERS, PRIORITY_FLAG, 3, &hp)),
            Err(Error::Stream(3, Code::Protocol)),
            "depends on itself"
        );
        let hp = [0, 0, 0, 1, 16, 0x82];
        assert_eq!(
            read(&frame(HEADERS, PRIORITY_FLAG | END_HEADERS, 3, &hp)),
            Ok(Frame::Headers { stream: 3, end_stream: false, end_headers: true, block: &[0x82] })
        );
        assert_eq!(read(&frame(SETTINGS, ACK, 0, &[0; 6])), Err(Error::Conn(Code::FrameSize)));
        assert_eq!(read(&frame(SETTINGS, 0, 0, &[0, 2, 0, 0, 0, 2])), Err(Error::Conn(Code::Protocol)), "push 2");
        assert_eq!(read(&frame(SETTINGS, 0, 0, &[0, 4, 0x80, 0, 0, 0])), Err(Error::Conn(Code::FlowControl)));
        let max_frame = [0, 5, 0, 0, 0x40, 0];
        assert_eq!(read(&frame(SETTINGS, 0, 0, &max_frame)), Ok(Frame::Settings { ack: false, params: &max_frame }));
        assert_eq!(read(&frame(SETTINGS, 0, 0, &[0, 5, 0, 0, 0x3f, 0xff])), Err(Error::Conn(Code::Protocol)));
        assert_eq!(read(&frame(PING, 0, 0, &[1; 7])), Err(Error::Conn(Code::FrameSize)));
        assert_eq!(read(&frame(WINDOW_UPDATE, 0, 5, &[0; 4])), Err(Error::Stream(5, Code::Protocol)));
        assert_eq!(read(&frame(WINDOW_UPDATE, 0, 0, &[0; 4])), Err(Error::Conn(Code::Protocol)));
        assert_eq!(read(&frame(PUSH_PROMISE, 0, 1, &[0; 4])), Err(Error::Conn(Code::Protocol)));
        assert_eq!(read(&frame(0x42, 0xff, 7, b"whatever")), Ok(Frame::Unknown));
        let big = vec![0; MIN_MAX_FRAME as usize + 1];
        assert_eq!(read(&frame(DATA, 0, 1, &big)), Err(Error::Conn(Code::FrameSize)));
        let mut b = frame(PRIORITY, 0, 1, &[0, 0, 0, 0, 0]);
        b[5] |= 0x80;
        assert_eq!(head(&b).unwrap().stream, 1, "the reserved bit is ignored");
    }
}
