//! Real-corpus walkthrough: every dumped OKX frame — recorded live from
//! production public by `live_okx::dump_corpus` — must parse to a valid
//! `ParsedMessage` (or a counted `ParseError`), never panic. Skips
//! silently when the corpus is absent (fresh checkout without a live run).

use dte_okx::parse::parse_frame;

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
        match parse_frame(&raw)
            .map(|msg| {
                std::hint::black_box(&msg);
            })
            .map_err(|e| e.to_string())
        {
            Ok(()) => parsed += 1,
            Err(e) => {
                errs += 1;
                eprintln!("{}: ParseError: {e}", path.display());
            }
        }
        checked += 1;
    }
    eprintln!("[corpus] checked {checked} frames: {parsed} parsed, {errs} parse errors");
    assert!(checked > 0, "corpus dir present but empty");
    // The corpus is REAL venue data: the overwhelming majority must parse;
    // a full-protocol error would mean the parser drifted from the wire.
    assert!(
        errs == 0,
        "live-recorded frames must all parse cleanly ({errs}/{checked} failed)"
    );
}
