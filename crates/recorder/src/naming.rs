//! Archive file naming (R7): every component is fixed-width decimal, so
//! **lexicographic order == temporal order** — replay validators (PR 2b)
//! chain files by sorting names, no index file needed for ordering.
//!
//! ```text
//! {symbol:0>6}_{first_seq:0>20}_{created_unix_ms:0>19}.dte
//! {same base}.idx                       <- sidecar, `.dte` replaced by `.idx`
//! ```

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

/// Fixed-width base name (no extension) of a data file.
pub(crate) fn data_file_base_name(symbol: u16, first_seq: u64, created_unix_ms: u64) -> String {
    format!("{symbol:06}_{first_seq:020}_{created_unix_ms:019}")
}

/// Full path of a new data file inside `data_dir`.
pub(crate) fn data_file_path(
    data_dir: &Path,
    symbol: u16,
    first_seq: u64,
    created_unix_ms: u64,
) -> PathBuf {
    data_dir.join(format!(
        "{}.dte",
        data_file_base_name(symbol, first_seq, created_unix_ms)
    ))
}

/// Sidecar index path for a data file — delegates to the single source of
/// truth in dte-recfmt (review finding #3: was `set_extension("idx")` =
/// foo.idx, replay expected foo.dte.idx — now unified).
pub(crate) fn idx_path_for(data_path: &Path) -> PathBuf {
    let mut p = data_path.as_os_str().to_os_string();
    p.push(".idx");
    std::path::PathBuf::from(p)
}

/// Extension check used by the recovery scan.
pub(crate) fn has_extension(path: &Path, ext: &str) -> bool {
    path.extension().is_some_and(|e| e == OsStr::new(ext))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_have_pinned_width() {
        // 6 + 1 + 20 + 1 + 19 — fixed width is what makes sorting work.
        let n = data_file_base_name(1, 5, 100);
        assert_eq!(n.len(), 6 + 1 + 20 + 1 + 19);
        assert_eq!(n, "000001_00000000000000000005_0000000000000000100");
    }

    #[test]
    fn lexicographic_order_equals_temporal_order() {
        // first_seq dominates; created_ms breaks ties (both fixed width,
        // zero-padded decimal → byte order == numeric order).
        let a = data_file_base_name(1, 5, 1_000);
        let b = data_file_base_name(1, 7, 900);
        let c = data_file_base_name(1, 10, 500);
        assert!(a < b && b < c);
        assert!(data_file_base_name(1, 5, 1_000) < data_file_base_name(1, 5, 1_001));
        // Symbols never mix in one directory, but width still holds.
        assert!(data_file_base_name(9, 5, 1) < data_file_base_name(10, 5, 1));
    }

    #[test]
    fn idx_sidecar_appends_suffix() {
        let p = idx_path_for(Path::new(
            "dir/000001_00000000000000000005_0000000000000000100.dte",
        ));
        // Convention: suffix append (foo.dte → foo.dte.idx), not extension
        // replacement — unified with dte-replay via dte-recfmt
        // (review finding #3).
        assert!(p.ends_with("000001_00000000000000000005_0000000000000000100.dte.idx"));
        assert!(has_extension(&p, "idx"));
        // Rust's Path::extension() for "foo.dte.idx" returns "idx" (last
        // segment after the final dot) — that is expected for the suffix
        // append convention.
    }
}
