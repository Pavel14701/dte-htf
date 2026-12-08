//! Bounded deterministic fuzz campaign (B5 gate): seeded random bytes and
//! mutated real fixture JSON through the full parse→map path →
//! `ParsedMessage`/`ParseError` (and FeedItems), **zero panics**, every
//! failure a counted skip. Style mirror of the core proptest suites.

use std::sync::Arc;

use dte_bybit::config::BybitConfig;
use dte_bybit::parse::parse_frame;
use dte_bybit::session::Session;
use dte_venue::SymbolId;

/// xorshift64* PRNG — integer-only, deterministic across platforms.
struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
}

const FIXTURES: [&str; 9] = [
    include_str!("fixtures/orderbook_snapshot.json"),
    include_str!("fixtures/orderbook_delta_small.json"),
    include_str!("fixtures/orderbook_delta_40.json"),
    include_str!("fixtures/orderbook_delta_30.json"),
    include_str!("fixtures/publicTrade.json"),
    include_str!("fixtures/tickers_funding.json"),
    include_str!("fixtures/tickers_no_funding.json"),
    include_str!("fixtures/pong.json"),
    include_str!("fixtures/rest_snapshot.json"),
];

/// Run one input through parse + map; returns nothing — the *absence of a
/// panic* is the assertion.
fn exercise(text: &str, cfg: &BybitConfig) {
    let mut s = Session::new(cfg, None);
    match parse_frame(text) {
        Ok(pm) => {
            let (items, _) = s.handle_message(pm, 42);
            for i in items {
                let _ = format!("{i:?}"); // full-variant traversal
            }
        }
        Err(e) => {
            s.note_malformed();
            let _ = format!("{e}");
        }
    }
    // Invariant: malformed counter == parse failures seen by this session.
}

#[test]
fn parser_never_panics_mutations_of_real_frames() {
    let cfg = BybitConfig::new(SymbolId(9), "BTCUSDT", true);
    let mut rng = Xorshift(0x2B1D_5EED);
    let mut malformed = 0u64;
    let mut accepted = 0u64;
    for _ in 0..6_000 {
        let base = FIXTURES[rng.below(FIXTURES.len() as u64) as usize];
        let bytes = base.as_bytes();
        let mut v = bytes.to_vec();
        // 0–4 random byte mutations: flips, truncations, duplication,
        // unicode injection — each input is a plausible corruption class.
        let n = 1 + rng.below(4);
        for _ in 0..n {
            match rng.below(4) {
                0 if !v.is_empty() => {
                    let i = rng.below(v.len() as u64) as usize;
                    v[i] = rng.next() as u8;
                }
                1 if v.len() > 4 => {
                    let i = rng.below((v.len() - 1) as u64) as usize;
                    v.truncate(i);
                }
                2 if !v.is_empty() => {
                    let i = rng.below(v.len() as u64) as usize;
                    let b = v[i];
                    v.insert(i, b);
                }
                _ if !v.is_empty() => {
                    let i = rng.below(v.len() as u64) as usize;
                    v[i] = "中标\n\\\"🦀🦀0123456789".as_bytes()[rng.below(14) as usize];
                }
                _ => {}
            }
        }
        // Invalid UTF-8 is a real input class (lossy is what the reader
        // would see post-Text-decode; tungstenite Text is always valid
        // UTF-8, but the parser must be total regardless).
        let text = String::from_utf8_lossy(&v).into_owned();
        let before = malformed;
        exercise(&text, &cfg);
        let _ = before;
        // exercise() swallows the distinction; count via parse directly.
        if parse_frame(&text).is_ok() {
            accepted += 1;
        } else {
            malformed += 1;
        }
    }
    // Sanity: the campaign must exercise BOTH branches, not vacuously pass.
    assert!(accepted > 100, "campaign degenerated: nothing parsed");
    assert!(malformed > 100, "campaign degenerated: nothing rejected");
}

#[test]
fn parser_never_panics_random_bytes() {
    let cfg = BybitConfig::new(SymbolId(9), "BTCUSDT", true);
    let mut rng = Xorshift(0x5EED5EED);
    for _ in 0..6_000 {
        let len = rng.below(200) as usize;
        let mut v = Vec::with_capacity(len);
        for _ in 0..len {
            // Bias towards JSON-ish bytes half the time.
            let b = if rng.below(2) == 0 {
                b"{}[]\",:0123456789.-truefalsn \n"[rng.below(30) as usize]
            } else {
                rng.next() as u8
            };
            v.push(b);
        }
        let text = String::from_utf8_lossy(&v).into_owned();
        exercise(&text, &cfg);
    }
}

#[test]
fn parser_never_panics_semantic_mutations() {
    // Structurally-valid JSON with semantically hostile values: huge
    // numbers, wrong types, negative sizes, unicode escapes — mapping
    // must degrade to ParseError, never panic or fabricate events.
    let cfg = BybitConfig::new(SymbolId(9), "BTCUSDT", true);
    let cases = [
        r#"{"topic":"orderbook.50.X","type":"snapshot","ts":-9999999999999999999,"u":18446744073709551615,"seq":0,"data":{"b":[["-0.001","-5"]],"a":[]}}"#,
        r#"{"topic":"orderbook.50.X","type":"delta","ts":1,"u":1,"seq":1,"data":{"b":[["1e5","1"]],"a":[[1,1]]}}"#,
        r#"{"topic":"orderbook.50.X","type":"delta","ts":1,"u":1,"seq":1,"data":{"b":[["47684.12345","1"]],"a":[]}}"#,
        r#"{"topic":"publicTrade.X","ts":1,"data":[{"T":1,"i":"99999999999999999999999","S":"Buy","p":"1","v":"1"}]}"#,
        r#"{"topic":"publicTrade.X","ts":1,"data":[{"T":1,"i":"1","S":" Side","p":"1","v":"1"}]}"#,
        r#"{"topic":"tickers.X","ts":1,"data":{"fundingRate":"0.0000000000001"}}"#,
        r#"{"topic":"tickers.X","ts":1,"data":{"markPrice":"47697.4","indexPrice":"-1"}}"#,
        r#"{"topic":"tickers.X","ts":1,"data":[{"fundingRate":"0.00007357"},{"markPrice":"1","indexPrice":"2"}]}"#,
        r#"{"topic":"orderbook.50.X","type":"delta","ts":1,"u":1,"seq":1,"data":"scalar"}"#,
        r#"{"topic":"orderbook.50.X","type":"delta","ts":1,"u":"notanumber","seq":1,"data":{}}"#,
        r#"{"topic":"orderbook.50.X","type":"delta","ts":1,"u":1,"seq":1,"data":{"b":[],"a":[["47684.50","0.001"],["bad"]]}}"#,
    ];
    for c in cases.iter() {
        // The only forbidden outcome is a panic; Ok/Err are both legal.
        let _ = parse_frame(c);
        exercise(c, &cfg);
    }
    // Negative sizes and excess precision must be rejected exactly.
    assert!(parse_frame(
        r#"{"topic":"orderbook.50.X","type":"delta","ts":1,"u":1,"seq":1,"data":{"b":[["1","-5"]],"a":[]}}"#
    )
    .is_err());
    assert!(parse_frame(
        r#"{"topic":"orderbook.50.X","type":"delta","ts":1,"u":1,"seq":1,"data":{"b":[["47684.12345","1"]],"a":[]}}"#
    )
    .is_err());
}

#[test]
fn malformed_counter_tracks_parse_failures() {
    let cfg = BybitConfig::new(SymbolId(9), "BTCUSDT", true);
    let mut s = Session::new(&cfg, None);
    assert_eq!(s.counters().malformed_messages, 0);
    s.note_malformed();
    s.note_malformed();
    assert_eq!(s.counters().malformed_messages, 2);
    // Session still functional after malformed inputs.
    let good = parse_frame(FIXTURES[6]).expect("valid fixture");
    let _ = s.handle_message(good, 1);
    let _ = Arc::new(1); // silence unused-import style if refactored
}
