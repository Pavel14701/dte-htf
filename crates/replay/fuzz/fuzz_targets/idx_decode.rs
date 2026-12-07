//! Fuzz target: `.idx` header + sequential entry decode (gate 14).
//!
//! Contract: header decode is `Err` or a valid header; entries decode
//! from fixed 24-byte frames bounded by the actual buffer length — no
//! panics, no reads past the end.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(header) = dte_recfmt::IdxHeader::decode(data) else {
        return;
    };
    let mut off = dte_recfmt::IDX_HEADER_SIZE;
    let mut i = 0u32;
    while i < header.entry_count && off + dte_recfmt::IDX_ENTRY_SIZE <= data.len() {
        let (_entry, consumed) = {
            let e = dte_recfmt::IdxEntry::decode(&data[off..off + dte_recfmt::IDX_ENTRY_SIZE])
                .expect("frame bounds proven above");
            (e, dte_recfmt::IDX_ENTRY_SIZE)
        };
        off += consumed;
        i += 1;
    }
});
