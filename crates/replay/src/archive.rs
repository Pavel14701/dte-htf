//! Archive walking — `FileHeader`/`ChunkHeader` framing, CRC gate, exact
//! `event_count`, per-event dispatch (`docs/recorder_design.md` D1/D5/R5).
//!
//! Files are processed **in the order given by the caller**; pass
//! lexicographically sorted paths (recorder file names sort temporally).
//! All validation state — book, sequence tracker, checkpoints, counters —
//! carries **across file boundaries** (R7): a multi-file archive is one
//! logical stream.

use std::path::{Path, PathBuf};

use dte_recfmt::{decode_event, ChunkHeader, DecodeError, FileHeader};
use dte_recfmt::{WireEvent, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE};

use crate::apply::{apply_wire_event, ApplySummary};
use crate::chain::{chain_step, CHAIN_INIT};
use crate::config::ReplayConfig;
use crate::error::ReplayError;
use crate::idx;
use crate::report::{
    BackpressureRecord, FileReport, GapRecord, ReplayReport, SeqViolation, SeqViolationKind,
};
use crate::seq::{event_seq, SeqDecision, SeqTracker};

/// Cross-file validation state (R7: checkpoints and sequence discipline
/// are properties of the logical stream, not of a single file).
pub(crate) struct ReplayState {
    cfg: ReplayConfig,
    book: dte_core::OrderBook,
    seq: SeqTracker,
    summary: ApplySummary,
    gaps: Vec<GapRecord>,
    backpressures: Vec<BackpressureRecord>,
    violations: Vec<SeqViolation>,
    violations_total: u64,
    events_read: u64,
    crossed_book_events: u64,
    well_formed_violations: u64,
    structural_violations: u64,
    chain: u64,
    checkpoints: u64,
    since_checkpoint: u64,
}

impl ReplayState {
    pub(crate) fn new(cfg: ReplayConfig) -> ReplayState {
        ReplayState {
            cfg,
            book: dte_core::OrderBook::new(),
            seq: SeqTracker::new(),
            summary: ApplySummary::default(),
            gaps: Vec::new(),
            backpressures: Vec::new(),
            violations: Vec::new(),
            violations_total: 0,
            events_read: 0,
            crossed_book_events: 0,
            well_formed_violations: 0,
            structural_violations: 0,
            chain: CHAIN_INIT,
            checkpoints: 0,
            since_checkpoint: 0,
        }
    }

    /// Record one sequence violation, respecting the storage cap. The
    /// total count is always incremented (never lost, never silently
    /// capped).
    fn push_violation(
        &mut self,
        kind: SeqViolationKind,
        expected_next: u64,
        got: u64,
        file_seq: usize,
    ) {
        self.violations_total += 1;
        if self.violations.len() < self.cfg.max_seq_regression_reported {
            self.violations.push(SeqViolation {
                kind,
                expected_next,
                got,
                file_seq,
            });
        }
    }

    /// Apply a book event; returns whether the book was touched (and
    /// therefore deserves the cross/structural checks).
    fn apply_to_book(&mut self, ev: &WireEvent) -> bool {
        let summary = &mut self.summary;
        apply_wire_event(&mut self.book, ev, summary)
    }

    /// Process one decoded event: markers advance the tracker and are
    /// recorded; seq-carrying events pass sequence discipline (gate 9)
    /// and, when applied, the cross/structural checks (gate 10). Every
    /// decoded event — including duplicates, markers and skipped events —
    /// advances `events_read` and the checkpoint cadence, exactly like the
    /// `dte-core` determinism harness counts.
    fn process_event(&mut self, ev: &WireEvent, file_seq: usize, chunk_index: u64) {
        match ev {
            WireEvent::Gap {
                ts,
                from_seq,
                to_seq,
            } => {
                self.seq.advance_past_marker(*to_seq);
                self.gaps.push(GapRecord {
                    ts: *ts,
                    from_seq: *from_seq,
                    to_seq: *to_seq,
                    file_seq,
                    chunk_index,
                });
            }
            WireEvent::Backpressure {
                ts,
                dropped_count,
                from_seq,
                to_seq,
            } => {
                self.seq.advance_past_marker(*to_seq);
                self.summary.backpressures_seen += 1;
                self.backpressures.push(BackpressureRecord {
                    ts: *ts,
                    dropped_count: *dropped_count,
                    from_seq: *from_seq,
                    to_seq: *to_seq,
                    file_seq,
                    chunk_index,
                });
            }
            _ => {
                let seq = event_seq(ev);
                let mut applied = false;
                if seq == 0 {
                    // No sequence identity (Trade/RefPrice/Funding, or a
                    // seq-less book event): apply without seq rules.
                    applied = self.apply_to_book(ev);
                } else {
                    let (decision, expected) = self.seq.observe(seq);
                    match decision {
                        SeqDecision::Apply => applied = self.apply_to_book(ev),
                        SeqDecision::UndeclaredJump => {
                            self.push_violation(
                                SeqViolationKind::UndeclaredJump,
                                expected,
                                seq,
                                file_seq,
                            );
                            applied = self.apply_to_book(ev);
                        }
                        SeqDecision::Duplicate => {
                            // On-read dedup (R1): count, never double-apply.
                            // If a refactor ever routed duplicates into
                            // `apply_to_book`, it must record
                            // `SeqViolationKind::DuplicateApplied` here —
                            // gate 8 requires that counter to stay 0.
                            self.summary.duplicates_seen += 1;
                        }
                        SeqDecision::Regression => {
                            self.push_violation(
                                SeqViolationKind::Regression,
                                expected,
                                seq,
                                file_seq,
                            );
                        }
                    }
                }
                if applied {
                    // Data quality vs corruption (invariants W2):
                    // crossed book = data-quality event; a structural
                    // error would mean the book itself is broken — must
                    // stay 0 for any op sequence.
                    if self.book.is_crossed() {
                        self.crossed_book_events += 1;
                    }
                    if self.book.check_well_formed().is_err() {
                        self.well_formed_violations += 1;
                    }
                    if self.book.check_structural().is_err() {
                        self.structural_violations += 1;
                    }
                }
            }
        }
        self.events_read += 1;
        if self.cfg.checkpoint_every != 0 {
            self.since_checkpoint += 1;
            if self.since_checkpoint >= self.cfg.checkpoint_every {
                let h = self.book.state_hash();
                self.chain = chain_step(self.chain, h);
                self.checkpoints += 1;
                self.since_checkpoint = 0;
            }
        }
    }

    /// Assemble the final report.
    fn finish(self, files: Vec<FileReport>) -> ReplayReport {
        ReplayReport {
            files,
            events_read: self.events_read,
            summary: self.summary,
            gaps: self.gaps,
            backpressures: self.backpressures,
            seq_violations: self.violations,
            seq_violations_total: self.violations_total,
            crossed_book_events: self.crossed_book_events,
            well_formed_violations: self.well_formed_violations,
            structural_violations: self.structural_violations,
            checkpoint_chain: self.chain,
            checkpoints: self.checkpoints,
            final_book_hash: self.book.state_hash(),
            latency_metrics_valid: false,
        }
    }
}

/// Replay recorder archives in the order given. The caller passes
/// **lexicographically sorted paths** — recorder file names sort
/// temporally — and the validator chains checkpoints across file
/// boundaries (R7). Each file may have an `.idx` sidecar (`<path>.idx`);
/// when `cfg.verify_idx` is on, present sidecars are cross-checked
/// offset-by-offset and a bad sidecar fails the whole replay loudly.
///
/// An empty slice is a caller bug (`ReplayError::NoFiles`), not an empty
/// report.
pub fn replay_files(files: &[PathBuf], cfg: ReplayConfig) -> Result<ReplayReport, ReplayError> {
    if files.is_empty() {
        return Err(ReplayError::NoFiles);
    }
    let mut st = ReplayState::new(cfg);
    let mut reports = Vec::with_capacity(files.len());
    for (file_seq, path) in files.iter().enumerate() {
        let data = std::fs::read(path).map_err(|source| ReplayError::Io {
            path: path.clone(),
            source,
        })?;
        reports.push(replay_one_archive(&data, file_seq, path, &mut st)?);
    }
    Ok(st.finish(reports))
}

/// Replay one archive from an in-memory buffer (single file, no sidecar).
/// Same semantics as [`replay_files`]; the fuzz harness drives this with
/// hostile bytes (gate 14) — it must error cleanly or return a report,
/// never panic.
pub fn replay_bytes(data: &[u8], cfg: ReplayConfig) -> Result<ReplayReport, ReplayError> {
    let mut st = ReplayState::new(cfg);
    let file_report = replay_one_archive(data, 0, Path::new("<memory>"), &mut st)?;
    Ok(st.finish(vec![file_report]))
}

/// Walk one archive: decode the `FileHeader`, then chunk by chunk —
/// verify CRC + length first (a failure quarantines the chunk: counted,
/// its events never decoded or applied), then decode exactly
/// `event_count` events, cross-check the count and the declared
/// `first_seq`/`last_seq`.
fn replay_one_archive(
    data: &[u8],
    file_seq: usize,
    path: &Path,
    st: &mut ReplayState,
) -> Result<FileReport, ReplayError> {
    let header = FileHeader::decode(data).map_err(|source| match source {
        DecodeError::UnexpectedEof { need, have } => ReplayError::ShortFile {
            file_seq,
            need,
            have,
        },
        other => ReplayError::FileHeader {
            file_seq,
            source: other,
        },
    })?;

    let mut idx_entries = None;
    let mut idx_offsets_verified = None;
    if st.cfg.verify_idx {
        let idx_path = idx::sidecar_idx_path(path);
        if idx_path.exists() {
            let idx_bytes = std::fs::read(&idx_path).map_err(|source| ReplayError::Io {
                path: idx_path.clone(),
                source,
            })?;
            let (entries, verified) = idx::verify_idx_bytes(data, &idx_bytes, &idx_path)?;
            idx_entries = Some(entries);
            idx_offsets_verified = Some(verified);
        }
    }

    let mut file_report = FileReport {
        path: path.to_path_buf(),
        header,
        chunks: 0,
        events: 0,
        crc_failures: 0,
        event_count_mismatches: 0,
        header_seq_mismatches: 0,
        idx_entries,
        idx_offsets_verified,
        chunk_parser_versions: Vec::new(),
    };

    let mut pos = FILE_HEADER_SIZE;
    let mut chunk_index = 0u64;
    while pos < data.len() {
        let have = data.len() - pos;
        if have < CHUNK_HEADER_SIZE {
            return Err(ReplayError::TruncatedChunk {
                file_seq,
                chunk_index,
                need: CHUNK_HEADER_SIZE,
                have,
            });
        }
        let chunk_header =
            ChunkHeader::decode(&data[pos..pos + CHUNK_HEADER_SIZE]).map_err(|source| {
                ReplayError::ChunkHeader {
                    file_seq,
                    chunk_index,
                    offset: pos as u64,
                    source,
                }
            })?;
        let payload_start = pos + CHUNK_HEADER_SIZE;
        let payload_len = chunk_header.payload_len as usize;
        let avail = data.len() - payload_start;
        if avail < payload_len {
            return Err(ReplayError::TruncatedChunk {
                file_seq,
                chunk_index,
                need: payload_len,
                have: avail,
            });
        }
        let payload = &data[payload_start..payload_start + payload_len];
        file_report
            .chunk_parser_versions
            .push(chunk_header.chunk_parser_version);
        if chunk_header.verify_payload(payload) {
            let stats = decode_chunk_events(payload, &chunk_header, file_seq, chunk_index, st)?;
            file_report.events += stats.events;
            if stats.count_mismatch {
                file_report.event_count_mismatches += 1;
            }
            if stats.header_seq_mismatch {
                file_report.header_seq_mismatches += 1;
            }
        } else {
            // Corruption gate (acceptance #2, replay side): a CRC failure
            // quarantines the whole chunk — counted loudly, never decoded
            // (corrupted bytes must not reach the book).
            file_report.crc_failures += 1;
        }
        // The bounds check above proved payload_start + payload_len is a
        // valid position in `data`.
        pos = payload_start + payload_len;
        chunk_index += 1;
    }
    file_report.chunks = chunk_index;
    Ok(file_report)
}

/// Outcome stats of decoding one chunk's events.
struct ChunkDecodeStats {
    events: u64,
    count_mismatch: bool,
    header_seq_mismatch: bool,
}

/// Decode exactly `event_count` events from a CRC-valid payload, feeding
/// each through [`ReplayState::process_event`]. The count must be exact
/// (design R5): an underrun (payload ends before the declared count) or
/// an overrun (trailing bytes after the declared count) is a counted
/// mismatch. A decode failure inside a CRC-valid chunk is a hard error —
/// the bytes are as written, so this is a writer bug, not guessable data.
fn decode_chunk_events(
    payload: &[u8],
    chunk_header: &ChunkHeader,
    file_seq: usize,
    chunk_index: u64,
    st: &mut ReplayState,
) -> Result<ChunkDecodeStats, ReplayError> {
    let mut off = 0usize;
    let mut decoded: u32 = 0;
    let mut first_seq_seen: Option<u64> = None;
    let mut last_seq_seen: Option<u64> = None;
    while decoded < chunk_header.event_count {
        if off >= payload.len() {
            // Underrun: fewer events than declared — counted below.
            break;
        }
        let (ev, consumed) =
            decode_event(&payload[off..]).map_err(|source| ReplayError::EventDecode {
                file_seq,
                chunk_index,
                event_index: decoded,
                offset_in_chunk: off,
                source,
            })?;
        let s = event_seq(&ev);
        if s != 0 {
            if first_seq_seen.is_none() {
                first_seq_seen = Some(s);
            }
            last_seq_seen = Some(s);
        }
        st.process_event(&ev, file_seq, chunk_index);
        off += consumed;
        decoded += 1;
    }
    let count_mismatch = decoded != chunk_header.event_count || off != payload.len();
    let header_seq_mismatch = match (first_seq_seen, last_seq_seen) {
        (Some(first), Some(last)) => {
            first != chunk_header.first_seq || last != chunk_header.last_seq
        }
        _ => false, // no seq-carrying events in the chunk: nothing to check
    };
    Ok(ChunkDecodeStats {
        events: u64::from(decoded),
        count_mismatch,
        header_seq_mismatch,
    })
}
