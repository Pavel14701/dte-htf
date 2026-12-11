//! Fuzz-corpus sink (shared implementation in `dte-venue`, review K2):
//! raw venue JSON → numbered files for the fuzz corpus.
//!
//! The adapter dumps **raw WS text frames** (before parsing — the dump is
//! read-path, post-stamp) into `crates/okx/fuzz/corpus/*.json` (one file
//! per message, capped by `DTE_CORPUS_MAX` in the dump utility /
//! `OkxConfig::corpus_max`). These real messages seed the deterministic
//! fuzz campaign (`tests/fuzz_deterministic.rs`) and the cargo-fuzz
//! target (`fuzz/targets/okx_parse`) — same architecture as the bybit
//! corpus (PR 3a B5). The sink itself is
//! `dte_venue::corpus::CorpusSink` (shared with the bybit adapter); the
//! `"okx"` file-name tag is wired at construction — pinned by the test
//! below.

pub use dte_venue::corpus::CorpusSink;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corpus_sink_files_carry_the_venue_tag() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let dir =
            std::env::temp_dir().join(format!("dte_okx_corpus_{}_{nanos}", std::process::id()));
        let sink = CorpusSink::new(dir.clone(), "okx", 3).expect("sink");
        assert!(sink.write("ws", "{\"a\":1}"));
        assert!(sink.write("ws", "{\"b\":2}"));
        let names: Vec<String> = std::fs::read_dir(&dir)
            .expect("dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert!(names.contains(&"okx_ws_000000.json".to_string()));
        assert!(names.contains(&"okx_ws_000001.json".to_string()));
        std::fs::remove_dir_all(&dir).ok();
    }
}
