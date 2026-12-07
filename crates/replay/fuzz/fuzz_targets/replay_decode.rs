//! Fuzz target: single/multi-event decode walk (gate 14).
//!
//! Contract: `decode_event` returns `Err` or a valid event with a
//! non-zero consumption — never panics, never loops, never silently
//! re-frames into unbounded allocations (count guards are checked before
//! `Vec::with_capacity` in recfmt).

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let mut off = 0usize;
    // Step guard: a paranoid bound against any future zero-consumption
    // regression turning the walk into a hang.
    let mut steps = 0usize;
    while off < data.len() {
        match dte_recfmt::decode_event(&data[off..]) {
            Ok((_ev, consumed)) => {
                assert!(consumed > 0, "decode consumed zero bytes");
                off += consumed;
            }
            Err(_) => break,
        }
        steps += 1;
        assert!(steps <= data.len() + 1, "decode walk exceeded byte budget");
    }
});
