//! Fuzz target `bybit_parse` (B5): arbitrary bytes → the adapter's full
//! parse→map path → `ParsedMessage`/`ParseError` + `FeedItem`s.
//!
//! Contract: **never panic** — every malformed input degrades to a
//! counted skip (`ParseError` / `malformed_messages`), every valid one to
//! a bounded set of `FeedItem`s. The corpus under `corpus/` seeds this
//! target with REAL Bybit testnet messages dumped by the `dump_corpus`
//! utility (`tests/live_testnet.rs`, env cap `DTE_CORPUS_MAX`).
//!
//! Run: `cargo +nightly fuzz run bybit_parse -s none -- -max_total_time=86400`

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Invalid UTF-8 is a real input class (WS Text frames are always
    // valid UTF-8, but the parser must be total regardless).
    let text = String::from_utf8_lossy(data);
    // Full stateful path: a fresh session per input (Buffering → …),
    // exactly what the reader thread would drive.
    let cfg = dte_bybit::config::BybitConfig::default();
    let mut session = dte_bybit::session::Session::new(&cfg, None);
    match dte_bybit::parse::parse_frame(&text) {
        Ok(pm) => {
            let (items, _action) = session.handle_message(pm, 1);
            // Touch every item (full-variant traversal) without acting on
            // it — the assertion is simply that we got here without a
            // panic.
            for item in items {
                std::hint::black_box(item);
            }
        }
        Err(e) => {
            session.note_malformed();
            std::hint::black_box(e);
        }
    }
    std::hint::black_box(session.counters());
});
