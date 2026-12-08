//! B5 corpus sink: raw venue JSON → numbered files for the fuzz corpus.
//!
//! The adapter dumps **raw WS text frames** (before parsing — the dump is
//! read-path, post-stamp) and **raw REST snapshot bodies** into
//! `crates/bybit/fuzz/corpus/*.json` (one file per message, capped by
//! `DTE_CORPUS_MAX` in the dump utility / `BybitConfig::corpus_max`).
//! These real messages seed `fuzz/targets/bybit_parse` — see the fuzz
//! README.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

/// Capped writer of numbered `.json` files into one directory.
pub struct CorpusSink {
    dir: PathBuf,
    max: u64,
    written: AtomicU64,
}

impl CorpusSink {
    /// Create the directory eagerly (fail fast at feed construction when
    /// dumping was requested).
    pub fn new(dir: PathBuf, max: usize) -> std::io::Result<CorpusSink> {
        std::fs::create_dir_all(&dir)?;
        Ok(CorpusSink {
            dir,
            max: max as u64,
            written: AtomicU64::new(0),
        })
    }

    /// Write one raw body as `bybit_{prefix}_{n:06}.json`; `false` when
    /// the cap is reached (dumping stops, feeding never blocks on it).
    pub fn write(&self, prefix: &str, body: &str) -> bool {
        let n = self.written.fetch_add(1, Ordering::Relaxed);
        if n >= self.max {
            return false;
        }
        let path = self.dir.join(format!("bybit_{prefix}_{n:06}.json"));
        std::fs::write(&path, body).is_ok()
    }

    /// Files actually written so far (≤ cap).
    pub fn written(&self) -> u64 {
        self.written.load(Ordering::Relaxed).min(self.max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corpus_sink_caps_and_names_files() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let dir =
            std::env::temp_dir().join(format!("dte_bybit_corpus_{}_{nanos}", std::process::id()));
        let sink = CorpusSink::new(dir.clone(), 2).expect("sink");
        assert!(sink.write("ws", "{\"a\":1}"));
        assert!(sink.write("rest", "{\"b\":2}"));
        assert!(!sink.write("ws", "{\"c\":3}"), "cap reached");
        assert_eq!(sink.written(), 2);
        let names: Vec<String> = std::fs::read_dir(&dir)
            .expect("dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert!(names.contains(&"bybit_ws_000000.json".to_string()));
        assert!(names.contains(&"bybit_rest_000001.json".to_string()));
        std::fs::remove_dir_all(&dir).ok();
    }
}
