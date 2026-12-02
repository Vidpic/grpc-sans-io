#![no_main]
//! HPACK: decoding arbitrary blocks (the dynamic table carries over between
//! blocks), Huffman decoding, and encode/decode round trips.

use grpc_sans_io::hpack::{self, Decoder};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let mut out = Vec::new();
    let _ = hpack::huffman_decode(data, &mut out);

    // Several blocks on one decoder, split at 0xFF bytes.
    let mut decoder = Decoder::new(hpack::DEFAULT_TABLE_SIZE);
    for block in data.split(|&b| b == 0xFF) {
        let mut size = 0usize;
        let _ = decoder.decode(block, |n, v| size += n.len() + v.len());
        assert!(
            size <= 64 * block.len() + 64 * 4096,
            "decoded size explodes"
        );
    }

    // Round trip: the input as name and value of literal fields.
    let (name, value) = data.split_at(data.len() / 2);
    let mut block = Vec::new();
    hpack::encode_literal(&mut block, name, value);
    hpack::encode_indexed(&mut block, hpack::STATUS_200);
    hpack::encode_literal_indexed_name(&mut block, hpack::PATH, value);
    let mut fields = Vec::new();
    Decoder::new(hpack::DEFAULT_TABLE_SIZE)
        .decode(&block, |n, v| fields.push((n.to_vec(), v.to_vec())))
        .expect("own encoding decodes");
    assert_eq!(fields.len(), 3);
    assert_eq!((&fields[0].0[..], &fields[0].1[..]), (name, value));
    assert_eq!(
        (&fields[1].0[..], &fields[1].1[..]),
        (&b":status"[..], &b"200"[..])
    );
    assert_eq!((&fields[2].0[..], &fields[2].1[..]), (&b":path"[..], value));
});
