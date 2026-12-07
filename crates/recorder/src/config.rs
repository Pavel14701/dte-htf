//! Recorder configuration and its validation (design D5, R4, R5).
//!
//! Rotation fires on whichever threshold is hit first, always on an event
//! boundary (R3); chunking is by event count with an exact
//! `ChunkHeader::event_count` (R5); `.idx` stride is pinned to the wire
//! format's [`IDX_EVERY`].

use std::io;
use std::path::PathBuf;

use dte_recfmt::IDX_EVERY;

/// Default rotation threshold: 512 MB of data-file bytes (design D5/R4).
pub const DEFAULT_MAX_FILE_BYTES: u64 = 512 * 1024 * 1024;
/// Default rotation threshold: one hour per file (design D5/R4).
pub const DEFAULT_MAX_FILE_DURATION_NS: i64 = 3_600 * 1_000_000_000;
/// Default chunk size: 65 536 events (design D5/R5).
pub const DEFAULT_CHUNK_EVENTS: usize = 65_536;
/// Default `.idx` stride — pinned to the wire-format constant (design D5).
pub const DEFAULT_IDX_EVERY: u32 = IDX_EVERY;

/// Configuration for [`crate::Recorder::open`].
///
/// Construct with [`RecorderConfig::new`] for production defaults, or via
/// struct literal for tests (small rotation thresholds, small chunks).
#[derive(Clone, Debug)]
pub struct RecorderConfig {
    /// Venue id — lineage (`FileHeader.venue`).
    pub venue: u8,
    /// Symbol id — lineage (`FileHeader.symbol`); v0 is one archive per
    /// symbol (wire design D4, symbol scoping).
    pub symbol: u16,
    /// Parser version (venue adapter) — lineage.
    pub parser_version: u16,
    /// Filter version (data-quality filters) — lineage.
    pub filter_version: u16,
    /// Directory holding the `.dte` / `.idx` archive. Created on open.
    pub data_dir: PathBuf,
    /// Rotation trigger: rotate when a file reaches this many bytes.
    /// Default 512 MB.
    pub max_file_bytes: u64,
    /// Rotation trigger: rotate when a file is this many ns old (measured
    /// from the first record's `now_unix_ns`). Default 1 h.
    pub max_file_duration_ns: i64,
    /// Events per chunk; the last chunk of a file may be smaller.
    /// Default 65 536.
    pub chunk_events: usize,
    /// `.idx` stride in events; must equal `recfmt::IDX_EVERY`.
    pub idx_every: u32,
}

impl RecorderConfig {
    /// Configuration with production defaults for everything but `data_dir`.
    pub fn new(data_dir: PathBuf) -> RecorderConfig {
        RecorderConfig {
            venue: dte_venue::VenueId::BYBIT.0,
            symbol: 1,
            parser_version: 1,
            filter_version: 1,
            data_dir,
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            max_file_duration_ns: DEFAULT_MAX_FILE_DURATION_NS,
            chunk_events: DEFAULT_CHUNK_EVENTS,
            idx_every: DEFAULT_IDX_EVERY,
        }
    }

    /// Validate before opening. `Recorder::open` calls this first; broken
    /// configuration must fail loudly, never degrade silently.
    pub(crate) fn validate(&self) -> io::Result<()> {
        if self.max_file_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_file_bytes must be > 0",
            ));
        }
        if self.max_file_duration_ns <= 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_file_duration_ns must be > 0",
            ));
        }
        if self.chunk_events == 0 || self.chunk_events > u32::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "chunk_events must be in 1..=u32::MAX (ChunkHeader.event_count is u32)",
            ));
        }
        if self.idx_every != IDX_EVERY {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "idx_every ({}) must equal recfmt::IDX_EVERY ({IDX_EVERY})",
                    self.idx_every
                ),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_design() {
        let c = RecorderConfig::new(PathBuf::from("unused"));
        assert_eq!(c.max_file_bytes, 512 * 1024 * 1024);
        assert_eq!(c.max_file_duration_ns, 3_600 * 1_000_000_000);
        assert_eq!(c.chunk_events, 65_536);
        assert_eq!(c.idx_every, dte_recfmt::IDX_EVERY);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validation_rejects_broken_configs() {
        let base = || RecorderConfig::new(PathBuf::from("unused"));
        let mut c = base();
        c.max_file_bytes = 0;
        assert_eq!(
            c.validate().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let mut c = base();
        c.max_file_duration_ns = 0;
        assert_eq!(
            c.validate().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let mut c = base();
        c.chunk_events = 0;
        assert_eq!(
            c.validate().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let mut c = base();
        c.idx_every = 64; // arbitrary stride would break the shared idx contract
        assert_eq!(
            c.validate().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
