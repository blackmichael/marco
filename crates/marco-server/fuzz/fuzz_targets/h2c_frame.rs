//! Any bytes as a run of HTTP/2 frames: reading them never panics, and what
//! a frame reads stays inside its payload.
#![no_main]

use libfuzzer_sys::fuzz_target;
use marco_server::h2c::frame::{head, parse, settings, Frame, HEAD, MIN_MAX_FRAME};

fuzz_target!(|data: &[u8]| {
    let mut b = data;
    while let Some(h) = head(b) {
        let Some(p) = b.get(HEAD..HEAD + h.len as usize) else { break };
        if let Ok(f) = parse(&h, p, MIN_MAX_FRAME) {
            match f {
                Frame::Data { data, flow, .. } => assert!(data.len() <= flow as usize),
                Frame::Headers { block, .. } | Frame::Continuation { block, .. } => assert!(block.len() <= p.len()),
                Frame::Settings { params, .. } => {
                    assert_eq!(settings(params).count(), params.len() / 6);
                }
                _ => {}
            }
        }
        b = &b[HEAD + h.len as usize..];
    }
});
