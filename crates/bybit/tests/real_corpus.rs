//! Real-corpus walkthrough (gate 14 support): every dumped Bybit frame —
//! recorded live from testnet by `dump_corpus` — must parse to a valid
//! `ParsedMessage` (or a counted `ParseError`), never panic. Skips
//! silently when the corpus is absent (fresh checkout without a live run).

use dte_bybit::parse::parse_frame;

#[test]
fn real_corpus_walkthrough() {
    let corpus = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/corpus");
    let Ok(entries) = std::fs::read_dir(&corpus) else {
        eprintln!("corpus absent — skipping (run dump_corpus after a live session)");
        return;
    };
    let mut checked = 0u64;
    let mut parsed = 0u64;
    let mut errs = 0u64;
    let mut files = Vec::new();
    for entry in entries {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("json") {
            files.push(path);
        }
    }
    files.sort();
    for path in files {
        let raw = std::fs::read_to_string(&path).expect("corpus file readable");
        // The corpus mixes two protocols: WS frames (topic/…, parsed by
        // parse_frame) and the REST snapshot body (retCode/result, parsed
        // by RestSnapshot::parse_body). Classify by shape, like the
        // adapter itself does at the protocol boundary.
        let is_rest = raw.contains("\"retCode\"") && !raw.contains("\"topic\"");
        let result = if is_rest {
            dte_bybit::snapshot::RestSnapshot::new("https://api-testnet.bybit.com", "BTCUSDT")
                .parse_body(&raw)
                .map(|snap| {
                    std::hint::black_box(&snap);
                    "rest"
                })
                .map_err(|e| e.to_string())
        } else {
            parse_frame(&raw)
                .map(|msg| {
                    std::hint::black_box(&msg);
                    "ws"
                })
                .map_err(|e| e.to_string())
        };
        match result {
            Ok(_kind) => {
                parsed += 1;
            }
            Err(e) => {
                errs += 1;
                eprintln!("{}: ParseError: {e}", path.display());
            }
        }
        checked += 1;
    }
    println!("real corpus: {checked} files, {parsed} parsed, {errs} counted errors");
    assert!(
        checked > 0,
        "corpus dir exists but no .json files — dump broken"
    );
    // Real frames are all well-formed; a counted error here means the
    // parser regressed on a REAL message shape (a bug, not fuzz noise).
    assert_eq!(errs, 0, "real Bybit frames must parse cleanly");
}
