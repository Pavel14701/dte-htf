//! Real-corpus bounded fuzzer (stable-Rust replacement for the libFuzzer
//! run on Windows MSVC, where libFuzzer + `-s none` does not link: sancov
//! symbols require sanitizer instrumentation; the cargo-fuzz scaffold
//! remains the 24 h gate on Linux/staging — see fuzz/README.md).
//!
//! Seeds: the REAL dumped Bybit frames (fuzz/corpus/*.json, live testnet).
//! Mutations: bit flips, byte overwrites, truncations, splices, junk
//! insertion. Contract: parse_frame / RestSnapshot::parse_body return
//! Item-or-Err and **never panic** — enforced with catch_unwind.
//!
//! ```sh
//! DTE_FUZZ_SECS=3600 cargo test -p dte-bybit --test corpus_fuzz -- --ignored --nocapture
//! ```
//! Default budget (no env): 120 s. The nightly 1 h run is the documented
//! gate; this file is the mechanism, the duration is the policy.

use dte_bybit::parse::parse_frame;
use dte_bybit::snapshot::RestSnapshot;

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
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn mutate(rng: &mut Xorshift, base: &[&[u8]]) -> String {
    let which = rng.below(base.len());
    let mut v = base[which].to_vec();
    match rng.below(6) {
        // bit flips (1..=8)
        0 => {
            let flips = 1 + rng.below(8);
            for _ in 0..flips {
                if v.is_empty() {
                    break;
                }
                let pos = rng.below(v.len());
                v[pos] ^= 1 << rng.below(8);
            }
        }
        // random byte overwrites
        1 => {
            let n = 1 + rng.below(16);
            for _ in 0..n {
                if v.is_empty() {
                    break;
                }
                let pos = rng.below(v.len());
                v[pos] = (rng.next() & 0xFF) as u8;
            }
        }
        // truncation
        2 => {
            let keep = rng.below(v.len() + 1);
            v.truncate(keep);
        }
        // splice of two entries
        3 => {
            let other = rng.below(base.len());
            let cut = rng.below(v.len() + 1);
            v.truncate(cut);
            v.extend_from_slice(base[other]);
        }
        // junk insertion
        4 => {
            let pos = rng.below(v.len() + 1);
            let junk = (rng.next() & 0xFF) as u8;
            let n = 1 + rng.below(32);
            for k in 0..n {
                v.insert((pos + k) % (v.len() + 1), junk);
            }
        }
        // duplicate a slice
        _ => {
            if !v.is_empty() {
                let a = rng.below(v.len());
                let b = a + rng.below(v.len() - a + 1);
                let seg: Vec<u8> = v[a..b].to_vec();
                let pos = rng.below(v.len() + 1);
                for (k, byte) in seg.iter().enumerate() {
                    v.insert((pos + k) % (v.len() + 1), *byte);
                }
            }
        }
    }
    String::from_utf8_lossy(&v).into_owned()
}

#[test]
#[ignore = "wall-clock fuzz budget; run with DTE_FUZZ_SECS (see module docs)"]
fn real_corpus_bounded_fuzz() {
    let corpus_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/corpus");
    let mut base: Vec<Vec<u8>> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&corpus_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("json") {
                if let Ok(raw) = std::fs::read(&p) {
                    base.push(raw);
                }
            }
        }
    }
    base.push(
        br#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1,"cts":1,"data":{}}"#.to_vec(),
    );
    base.push(br#"{"retCode":0,"retMsg":"OK","result":{},"time":1}"#.to_vec());
    assert!(
        base.len() >= 10,
        "real corpus missing — run dump_corpus first"
    );

    let secs: u64 = std::env::var("DTE_FUZZ_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(120);
    let budget = std::time::Duration::from_secs(secs);
    let started = std::time::Instant::now();

    let mut rng = Xorshift(0x5EED_5EED);
    let rest = RestSnapshot::new("https://api-testnet.bybit.com", "BTCUSDT");
    let (mut ok, mut errs, mut rest_ok) = (0u64, 0u64, 0u64);
    let refs: Vec<&[u8]> = base.iter().map(|v| v.as_slice()).collect();

    while started.elapsed() < budget {
        let input = mutate(&mut rng, &refs);
        let is_rest = input.contains("\"retCode\"") && !input.contains("\"topic\"");
        let r = std::panic::catch_unwind(|| {
            if is_rest {
                // A mutated REST body parsing to Ok still counts as rest_ok.
                rest.parse_body(&input).is_ok()
            } else {
                parse_frame(&input).is_ok()
            }
        });
        match r {
            Err(_) => panic!("PARSER PANICKED on mutated input — zero-panic contract broken"),
            Ok(true) if is_rest => rest_ok += 1,
            Ok(true) => ok += 1,
            Ok(false) => errs += 1,
        }
    }
    println!("corpus fuzz ({secs}s): ok={ok} errs={errs} rest_ok={rest_ok} — 0 panics, 0 aborts");
    // The campaign must have actually exercised the parser (guards against
    // a broken budget/loop making the test vacuous).
    assert!(
        ok + errs + rest_ok > 1000,
        "campaign too small: {} inputs",
        ok + errs + rest_ok
    );
}
