//! B5 corpus sink (shared implementation in `dte-venue`, review K2): raw
//! venue JSON → numbered files for the fuzz corpus.
//!
//! The adapter dumps **raw WS text frames** (before parsing — the dump is
//! read-path, post-stamp) and **raw REST snapshot bodies** into
//! `crates/bybit/fuzz/corpus/*.json` (one file per message, capped by
//! `DTE_CORPUS_MAX` in the dump utility / `BybitConfig::corpus_max`).
//! These real messages seed `fuzz/targets/bybit_parse` — see the fuzz
//! README. The sink itself is `dte_venue::corpus::CorpusSink` (shared
//! with the okx adapter); the `"bybit"` file-name tag is wired at
//! construction — pinned by the test below.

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
            std::env::temp_dir().join(format!("dte_bybit_corpus_{}_{nanos}", std::process::id()));
        let sink = CorpusSink::new(dir.clone(), "bybit", 3).expect("sink");
        assert!(sink.write("ws", "{\"a\":1}"));
        assert!(sink.write("rest", "{\"b\":2}"));
        let names: Vec<String> = std::fs::read_dir(&dir)
            .expect("dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert!(names.contains(&"bybit_ws_000000.json".to_string()));
        assert!(names.contains(&"bybit_rest_000001.json".to_string()));
        std::fs::remove_dir_all(&dir).ok();
    }
}
