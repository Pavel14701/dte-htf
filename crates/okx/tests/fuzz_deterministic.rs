//! Bounded deterministic fuzz campaign (zero-panic gate): seeded random
//! bytes and mutated real fixture JSON through the full parse→map path →
//! `ParsedMessage`/`ParseError` (and FeedItems), **zero panics**, every
//! failure a counted skip. Style mirror of the bybit PR 3a campaign.

use dte_okx::config::OkxConfig;
use dte_okx::parse::parse_frame;
use dte_okx::session::Session;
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

const FIXTURES: [&str; 12] = [
    include_str!("fixtures/books_snapshot.json"),
    include_str!("fixtures/books_update_small.json"),
    include_str!("fixtures/books_update_burst.json"),
    include_str!("fixtures/books_update_30.json"),
    include_str!("fixtures/books_update_gap.json"),
    include_str!("fixtures/books_keepalive.json"),
    include_str!("fixtures/trades.json"),
    include_str!("fixtures/funding_rate.json"),
    include_str!("fixtures/funding_rate_empty.json"),
    include_str!("fixtures/subscribe_ack.json"),
    include_str!("fixtures/error_event.json"),
    include_str!("fixtures/pong.json"),
];

/// Run one input through parse + map; returns nothing — the *absence of a
/// panic* is the assertion.
fn exercise(text: &str, cfg: &OkxConfig) {
    let mut s = Session::new(cfg);
    match parse_frame(text) {
        Ok(pm) => {
            let (items, action) = s.handle_message(pm, 42);
            for i in items {
                let _ = format!("{i:?}"); // full-variant traversal
            }
            let _ = format!("{action:?}");
        }
        Err(e) => {
            s.note_malformed();
            let _ = format!("{e}");
        }
    }
}

#[test]
fn parser_never_panics_mutations_of_real_frames() {
    let cfg = OkxConfig::new(SymbolId(9), "BTC-USDT-SWAP");
    let mut rng = Xorshift(0x0501_73BE);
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
        exercise(&text, &cfg);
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
    let cfg = OkxConfig::new(SymbolId(9), "BTC-USDT-SWAP");
    let mut rng = Xorshift(0x5EED_0501);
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
    let cfg = OkxConfig::new(SymbolId(9), "BTC-USDT-SWAP");
    let cases = [
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[["-0.001","-5","0","1"]],"bids":[],"ts":-9999999999999999999,"checksum":18446744073709551615,"prevSeqId":-99999999999999999,"seqId":18446744073709551615}]}"#,
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[["1e5","1","0","1"]],"bids":[[1,1,"0","1"]],"ts":"1","seqId":1}]}"#,
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[["8477.12345","1","0","1"]],"bids":[],"ts":"1","seqId":1}]}"#,
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[["100","1","0","1"]],"bids":[],"ts":"1","seqId":-1,"prevSeqId":-2}]}"#,
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[],"bids":[["bad"]],"ts":"1","seqId":1}]}"#,
        r#"{"arg":{"channel":"books","instId":"X"},"action":"weird","data":[{"asks":[],"bids":[],"ts":"1","seqId":1}]}"#,
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":"scalar"}"#,
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update"}"#,
        r#"{"arg":{"channel":"trades","instId":"X"},"data":[{"tradeId":"99999999999999999999999","px":"1","sz":"1","side":"buy","ts":"1"}]}"#,
        r#"{"arg":{"channel":"trades","instId":"X"},"data":[{"tradeId":"1","px":"1","sz":"1","side":" Side","ts":"1"}]}"#,
        r#"{"arg":{"channel":"trades","instId":"X"},"data":[{"tradeId":"1","px":"-1","sz":"0","side":"sell","ts":"-1"}]}"#,
        r#"{"arg":{"channel":"funding-rate","instId":"X"},"data":[{"fundingRate":"0.0000000000000000000001","ts":"1"}]}"#,
        r#"{"arg":{"channel":"funding-rate","instId":"X"},"data":[{"fundingRate":0.0001,"ts":"1"}]}"#,
        r#"{"arg":{"channel":"funding-rate","instId":"X"},"data":[]}"#,
        r#"{"event":"error"}"#,
        r#"{"event":"error","code":60012,"msg":"x"}"#,
        r#"{"op":"subscribe"}"#,
        r#"{"arg":{"channel":"books","instId":"X"},"action":"snapshot","data":[{"asks":[],"bids":[],"ts":"0","checksum":"x","seqId":0}]}"#,
    ];
    for c in cases.iter() {
        // The only forbidden outcome is a panic; Ok/Err are both legal.
        let _ = parse_frame(c);
        exercise(c, &cfg);
    }
    // Negative sizes and excess precision are rejected exactly.
    assert!(parse_frame(
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[["100","-5","0","1"]],"bids":[],"ts":"1","seqId":1}]}"#
    )
    .is_err());
    assert!(parse_frame(
        r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[["8477.12345","1","0","1"]],"bids":[],"ts":"1","seqId":1}]}"#
    )
    .is_err());
}

#[test]
fn malformed_counter_tracks_parse_failures() {
    let cfg = OkxConfig::new(SymbolId(9), "BTC-USDT-SWAP");
    let mut s = Session::new(&cfg);
    assert_eq!(s.counters().malformed_messages, 0);
    s.note_malformed();
    s.note_malformed();
    assert_eq!(s.counters().malformed_messages, 2);
    // Session still functional after malformed inputs.
    let good = parse_frame(FIXTURES[1]).expect("valid fixture");
    let _ = s.handle_message(good, 1);
}
