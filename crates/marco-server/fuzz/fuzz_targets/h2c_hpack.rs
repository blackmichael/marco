//! Any bytes as a run of header blocks through one decoder (the first byte
//! picks its table size): decoding never panics, and the table never holds
//! more than that size. Any bytes that Huffman-decode encode back to
//! themselves.
#![no_main]

use libfuzzer_sys::fuzz_target;
use marco_server::h2c::hpack::{huffman_decode, huffman_encode, Decoder};

fuzz_target!(|data: &[u8]| {
    let Some((&first, rest)) = data.split_first() else { return };
    let limit = first as usize * 32;
    let mut d = Decoder::<()>::new(limit);
    // blocks split at 0xfe bytes, so one input runs several through a table
    for block in rest.split(|&b| b == 0xfe) {
        let mut list = 0;
        if d.decode(block, 1 << 14, |f| list += f.name.len() + f.value.len() + 32).is_err() {
            break;
        }
        assert!(list <= 1 << 14);
        assert!(d.len() * 32 <= limit);
    }
    let mut out = Vec::new();
    if huffman_decode(rest, &mut out).is_ok() {
        let mut back = Vec::new();
        huffman_encode(&out, &mut back);
        assert_eq!(back, rest);
    }
});
