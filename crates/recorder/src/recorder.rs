//! The recorder write path: `FeedItem` → wire records, chunk assembly,
//! rotation, `.idx` accumulation and lineage reporting.
//!
//! Policy summary (see `docs/recorder_design.md`, decisions R1–R8):
//! * wire bytes come **exclusively** from `dte-recfmt`
//!   ([`wire_from_feed`] / [`encode_event`]); this module owns timing and
//!   counting only;
//! * rotation fires after an event, never mid-event (R3), on size or age,
//!   whichever comes first (R4);
//! * chunks are exactly `chunk_events` events, the last chunk of a file may
//!   be smaller, `ChunkHeader::event_count` is always exact (R5);
//! * dedup is on-read: duplicates are written as-is and counted (R1);
//! * the event path is zero-alloc in steady state: one reusable chunk
//!   buffer, one reusable `.idx` entry buffer, one `BufWriter`
//!   (64 KiB spill, no fsync per event — fsync at rotation/close only).
//!
//! [`wire_from_feed`]: dte_recfmt::event::wire_from_feed
//! [`encode_event`]: dte_recfmt::encode_event

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;

use dte_core::events::{FeedEvent, Ts};
use dte_recfmt::event::{encode_event, event_encoded_len, wire_from_feed, WireEvent};
use dte_recfmt::{
    crc32, ChunkHeader, FileHeader, IdxEntry, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE, IDX_ENTRY_SIZE,
};

use crate::config::RecorderConfig;
use crate::naming::{data_file_path, idx_path_for};
use crate::quality::{RecordInfo, RecorderQuality, RecorderStats};
use crate::recover::{self, write_idx_file};
use dte_venue::FeedItem;

/// Capacity of the per-file `BufWriter` — one write syscall per ~1 MiB of
/// chunk output, never per event. Large buffered writes keep the syscall
/// count (and its latency exposure) ~16x lower than a default 8 KiB
/// buffer while staying far inside the 512 MB raw-buffer budget
/// (`docs/budgets.md` Memory row).
const WRITE_BUFFER_BYTES: usize = 1024 * 1024;
/// Minimum reservation for the chunk-assembly buffer (covers any inline
/// burst + a mid-size `BookLarge` without regrowth).
const CHUNK_BUF_MIN_BYTES: usize = 1 << 20;
/// Maximum eager reservation (huge `chunk_events` configs grow organically).
const CHUNK_BUF_MAX_BYTES: usize = 64 << 20;
/// Extra room reserved in the `.idx` entry buffer for a fresh file.
const IDX_BUF_RESERVE: usize = 4096;

/// The zero-loss market-data recorder. One instance = one symbol's archive
/// directory (v0 wire design: one file per symbol, symbol lives in
/// `FileHeader`).
///
/// Typical loop: `poll()` the feed → [`Recorder::record`] each
/// [`FeedItem`], and [`Recorder::record_backpressure`] when the runtime
/// feed loop itself drops events (R2: "we dropped" ≠ venue `Gap`).
/// Finish with [`Recorder::close`] — dropping without close discards the
/// still-buffered tail, which is exactly the situation crash recovery
/// (R6) is designed to clean up on the next `open`.
pub struct Recorder {
    cfg: RecorderConfig,
    quality: RecorderQuality,
    /// R1 sequence tracker: last sequence-bearing record written (`Book` /
    /// `BookLarge` seq; Gap / Backpressure advance it via `to_seq`).
    last_seq: Option<u64>,
    /// `true` when `last_seq` came from a Gap/Backpressure marker — the
    /// first book event equal to `to_seq` after a gap is legitimately new,
    /// not a duplicate.
    last_seq_from_marker: bool,
    active: Option<ActiveFile>,
    /// Review R5.2: set when `open()` seeds the last archive file for
    /// continued appending — the seed carries its ORIGINAL
    /// `created_unix_ns`, so the FIRST post-resume record must run the
    /// duration rotation check before buffering (one-shot, see
    /// `write_wire`; the standing per-stream R3 rotation contract is
    /// unaffected).
    seed_needs_rotation_check: bool,
    /// Archive ledger: every `.dte` file of this symbol in the data dir,
    /// in creation order. `RecordInfo::file_seq` indexes into this vector.
    files: Vec<PathBuf>,
}

/// The file currently being appended to.
struct ActiveFile {
    file_seq: u64,
    path: PathBuf,
    writer: BufWriter<File>,
    /// `now_unix_ns` of the file's first record — rotation timer source and
    /// `FileHeader::created_unix_ns`.
    created_unix_ns: i64,
    /// Logical end of file: bytes on disk + bytes still assembling in
    /// `chunk_buf`. Updated on chunk flush.
    cur_offset: u64,
    /// Ordinal of the chunk currently being assembled.
    chunk_index: u64,
    /// Pending payload of the chunk being assembled (reused, never
    /// reallocated in steady state).
    chunk_buf: Vec<u8>,
    /// Events pending in the chunk being assembled (0 = fresh chunk).
    pending_events: usize,
    /// `first_seq` of the pending chunk, captured on its first record.
    chunk_first_seq: u64,
    /// Total events appended to the file (drives `.idx` block boundaries).
    events_in_file: u64,
    /// Encoded [`IdxEntry`] records waiting for the rotation/close write.
    idx_buf: Vec<u8>,
}

impl Recorder {
    /// Open (or continue) an archive in `cfg.data_dir`.
    ///
    /// Validates the config, creates the directory if needed, then runs
    /// crash recovery (R6): existing files are verified, a corrupt tail of
    /// the last file is truncated to the last valid chunk boundary (counted
    /// in [`RecorderQuality::truncated_tail_bytes`]), its `.idx` is rebuilt
    /// and appending continues in a fresh chunk of that file.
    pub fn open(cfg: RecorderConfig) -> io::Result<Recorder> {
        cfg.validate()?;
        fs::create_dir_all(&cfg.data_dir)?;
        let recovery = recover::run(&cfg)?;

        let mut rec = Recorder {
            quality: RecorderQuality {
                truncated_tail_bytes: recovery.truncated_tail_bytes,
                ..RecorderQuality::default()
            },
            last_seq: None,
            last_seq_from_marker: false,
            active: None,
            files: recovery.files,
            seed_needs_rotation_check: false,
            cfg,
        };

        if let Some(seed) = recovery.seed {
            let file = OpenOptions::new().append(true).open(&seed.path)?;
            let writer = BufWriter::with_capacity(WRITE_BUFFER_BYTES, file);
            let mut idx_buf = seed.idx_entries;
            idx_buf.reserve(IDX_BUF_RESERVE);
            rec.active = Some(ActiveFile {
                file_seq: rec.files.len() as u64 - 1,
                path: seed.path,
                writer,
                created_unix_ns: seed.created_unix_ns,
                cur_offset: seed.cur_offset,
                chunk_index: seed.chunk_index,
                chunk_buf: Vec::with_capacity(chunk_buffer_capacity(rec.cfg.chunk_events)),
                pending_events: 0,
                chunk_first_seq: 0,
                events_in_file: seed.events_in_file,
                idx_buf,
            });
            rec.last_seq = seed.stream_seq;
            // Review R5.2: the seed file's duration may already have
            // expired before the first post-resume record — defer the
            // one-shot check to that record (see write_wire).
            rec.seed_needs_rotation_check = true;
        }
        Ok(rec)
    }

    /// Record one feed item at wallclock `now_unix_ns`.
    ///
    /// Mapping (see the crate README for the full table):
    /// * `Market(FeedEvent)` → one wire record
    ///   (`Book`/`BookLarge`/`Trade`/`RefPrice`/`Funding`);
    /// * `Gap` → exactly one inline `WireEvent::Gap` (design D6 / gate 6);
    /// * `Disconnected`/`Reconnected`/`Throttled` → **no wire record** —
    ///   they are counters in [`Recorder::quality`] only. Sequence
    ///   continuity is enforced on read by the replay validator, so
    ///   connectivity blips need no wire record in v0; the returned
    ///   [`RecordInfo`] describes the next write position.
    ///
    /// `now_unix_ns` drives rotation timers, file naming and marker
    /// timestamps; it is never used to reorder events.
    pub fn record(&mut self, item: &FeedItem, now_unix_ns: i64) -> io::Result<RecordInfo> {
        match item {
            FeedItem::Market(ev) => {
                let wire = wire_from_feed(ev).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "non-representable FeedEvent reached the recorder",
                    )
                })?;
                // R1: duplicates are counted on book events only.
                let dup_check = matches!(ev, FeedEvent::Book(_) | FeedEvent::BookLarge(_));
                let seq = event_seq(&wire);
                self.write_wire(wire, seq, dup_check, now_unix_ns)
            }
            FeedItem::Gap {
                symbol,
                from_seq,
                to_seq,
            } => {
                if symbol.0 != self.cfg.symbol {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "gap for symbol {} reached a recorder for symbol {}",
                            symbol.0, self.cfg.symbol
                        ),
                    ));
                }
                // Gate 6: one FeedItem::Gap → exactly one WireEvent::Gap.
                // The marker carries the caller's detection time (the
                // FeedItem itself carries no venue timestamps).
                let wire = WireEvent::Gap {
                    ts: marker_ts(now_unix_ns),
                    from_seq: *from_seq,
                    to_seq: *to_seq,
                };
                // Gap/Backpressure advance the seq tracker via `to_seq`
                // without counting duplicates (dup_check = false).
                self.write_wire(wire, Some(*to_seq), false, now_unix_ns)
            }
            FeedItem::Disconnected { .. } => {
                bump(&mut self.quality.disconnects_seen);
                Ok(self.cursor())
            }
            FeedItem::Reconnected { .. } => {
                bump(&mut self.quality.reconnects_seen);
                Ok(self.cursor())
            }
            FeedItem::Throttled { .. } => {
                bump(&mut self.quality.throttled_seen);
                Ok(self.cursor())
            }
        }
    }

    /// Write a `WireEvent::Backpressure` marker (R2): the **runtime feed
    /// loop** dropped `dropped_count` events over `[from_seq, to_seq]`.
    /// The synchronous recorder never drops internally — this API exists so
    /// a drop is never silent: it lands in the stream as a first-class
    /// marker, semantically distinct from a venue `Gap` and never merged
    /// with one.
    pub fn record_backpressure(
        &mut self,
        dropped_count: u64,
        from_seq: u64,
        to_seq: u64,
        now_unix_ns: i64,
    ) -> io::Result<RecordInfo> {
        let wire = WireEvent::Backpressure {
            ts: marker_ts(now_unix_ns),
            dropped_count,
            from_seq,
            to_seq,
        };
        self.write_wire(wire, Some(to_seq), false, now_unix_ns)
    }

    /// Push all buffered bytes to the OS: closes the pending chunk (exact
    /// header + CRC written) and flushes the `BufWriter`. No fsync —
    /// durability is promised only at rotation/close (documented I/O
    /// policy: no fsync per event).
    pub fn flush(&mut self) -> io::Result<()> {
        self.flush_chunk()?;
        if let Some(f) = self.active.as_mut() {
            f.writer.flush()?;
        }
        Ok(())
    }

    /// Finalize the archive: flush the pending chunk, fsync the data file
    /// and its `.idx` sidecar, return the final statistics.
    pub fn close(mut self) -> io::Result<RecorderStats> {
        self.flush_chunk()?;
        if let Some(f) = self.active.take() {
            finish_file(f, &mut self.quality)?;
        }
        Ok(RecorderStats {
            quality: self.quality,
            files: self.files.clone(),
            data_dir: self.cfg.data_dir.clone(),
        })
    }

    /// Current data-quality counters.
    pub fn quality(&self) -> &RecorderQuality {
        &self.quality
    }

    // ------------------------------------------------------------------
    // Write path (single choke point for every wire record).
    // ------------------------------------------------------------------

    fn write_wire(
        &mut self,
        wire: WireEvent,
        seq: Option<u64>,
        dup_check: bool,
        now_unix_ns: i64,
    ) -> io::Result<RecordInfo> {
        // Review R5.2: ONE-SHOT duration check on the FIRST record after
        // a recovery-seeded resume. The seed file carries its ORIGINAL
        // `created_unix_ns` — if its duration already expired, the first
        // record must rotate first, not buffer into the stale file.
        // Deliberately NOT a per-record check: the standing R3 contract
        // (rotation on the event boundary AFTER the threshold-crossing
        // event) is pinned by `time_based_rotation` and must not change.
        if self.seed_needs_rotation_check {
            self.seed_needs_rotation_check = false;
            self.maybe_rotate(now_unix_ns)?;
        }
        // R1: dedup is on-read (replay validator). The recorder writes
        // duplicates as-is (zero-loss) and only counts them. Markers
        // advance the tracker without counting: the first book event equal
        // to a gap marker's `to_seq` is legitimately new, not a duplicate.
        if let Some(s) = seq {
            if dup_check && !self.last_seq_from_marker && self.last_seq == Some(s) {
                bump(&mut self.quality.duplicates_seen);
            }
            self.last_seq = Some(s);
            self.last_seq_from_marker = !dup_check;
        }

        if self.active.is_none() {
            self.open_file(seq, now_unix_ns)?;
        }

        let (info, chunk_full) = {
            let f = self.active.as_mut().expect("file opened above");
            if f.pending_events == 0 {
                // Chunk lineage: the seq of the chunk's first record, or
                // the stream position when the record carries no seq
                // (Trade/RefPrice/Funding are seq-free on the wire).
                f.chunk_first_seq = seq.unwrap_or(self.last_seq.unwrap_or(0));
            }
            let chunk_event_index = f.pending_events as u64;
            let header_pad: u64 = if f.pending_events == 0 {
                CHUNK_HEADER_SIZE as u64
            } else {
                0
            };
            let event_offset = f
                .cur_offset
                .checked_add(header_pad)
                .and_then(|v| v.checked_add(f.chunk_buf.len() as u64))
                .expect("file offset overflow");

            // .idx (D5): one entry per `idx_every` events — for the event
            // that starts each 1024-event block, offset FileHeader-inclusive.
            if f.events_in_file % u64::from(self.cfg.idx_every) == 0 {
                let mut eb = [0u8; IDX_ENTRY_SIZE];
                let entry = IdxEntry {
                    file_offset: event_offset,
                    first_seq: seq.unwrap_or(self.last_seq.unwrap_or(0)),
                    exchange_ms: wire_ts(&wire).exchange_ms,
                };
                entry.encode(&mut eb).expect("IdxEntry fits its fixed size");
                f.idx_buf.extend_from_slice(&eb);
            }

            let encoded_len = event_encoded_len(&wire);
            let start = f.chunk_buf.len();
            f.chunk_buf.resize(start + encoded_len, 0);
            let written = encode_event(&wire, &mut f.chunk_buf[start..]).map_err(|e| {
                // Roll the reservation back so the pending chunk stays
                // exactly the concatenation of encoded events.
                f.chunk_buf.truncate(start);
                io::Error::other(format!("event encode failed: {e:?}"))
            })?;
            debug_assert_eq!(written, encoded_len);
            if f.pending_events == 0 {
                // This append opens the chunk: reserve its 32-byte header
                // in the offset accounting so every subsequent in-chunk
                // offset stays exact (flush adds payload only).
                f.cur_offset = f
                    .cur_offset
                    .checked_add(CHUNK_HEADER_SIZE as u64)
                    .expect("file offset overflow");
                self.quality.bytes_written = self
                    .quality
                    .bytes_written
                    .checked_add(CHUNK_HEADER_SIZE as u64)
                    .expect("bytes_written overflow");
            }
            f.pending_events += 1;
            f.events_in_file += 1;

            bump(&mut self.quality.events_written);
            match &wire {
                WireEvent::Book(_) => bump(&mut self.quality.inline_events),
                WireEvent::BookLarge(_) => bump(&mut self.quality.large_batches),
                WireEvent::Trade(_) => bump(&mut self.quality.trades_written),
                WireEvent::RefPrice(_) => bump(&mut self.quality.ref_prices_written),
                WireEvent::Funding(_) => bump(&mut self.quality.funding_written),
                WireEvent::Gap { .. } => bump(&mut self.quality.gaps_written),
                WireEvent::Backpressure { .. } => {
                    bump(&mut self.quality.backpressure_markers_written)
                }
            }

            let info = RecordInfo {
                file_seq: f.file_seq,
                chunk_index: f.chunk_index,
                chunk_event_index,
                file_offset: event_offset,
            };
            let chunk_full = f.pending_events >= self.cfg.chunk_events;
            (info, chunk_full)
        };

        // R5: exactly chunk_events per chunk; flush past the borrow.
        if chunk_full {
            self.flush_chunk()?;
        }
        // R3/R4: rotation only on event boundaries, after the event landed.
        self.maybe_rotate(now_unix_ns)?;
        Ok(info)
    }

    /// Create the next data file. Files are created lazily on their first
    /// record so the name can carry that record's `first_seq` — which is
    /// what keeps lexicographic order == temporal order (R7).
    fn open_file(&mut self, first_record_seq: Option<u64>, now_unix_ns: i64) -> io::Result<()> {
        let first_seq = first_record_seq.unwrap_or(self.last_seq.unwrap_or(0));
        let created_unix_ms = u64::try_from(now_unix_ns.div_euclid(1_000_000)).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "now_unix_ns predates the unix epoch — caller clock bug",
            )
        })?;
        let path = data_file_path(
            &self.cfg.data_dir,
            self.cfg.symbol,
            first_seq,
            created_unix_ms,
        );
        // Fixed-width names collide only on a degenerate feed (same seq AND
        // same ms) — refuse loudly rather than overwrite archive data.
        if path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("archive file {} already exists", path.display()),
            ));
        }
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(&path)?;
        let mut writer = BufWriter::with_capacity(WRITE_BUFFER_BYTES, file);
        let header = FileHeader::new(
            now_unix_ns,
            self.cfg.venue,
            self.cfg.symbol,
            self.cfg.parser_version,
            self.cfg.filter_version,
        );
        let mut hb = [0u8; FILE_HEADER_SIZE];
        header
            .encode(&mut hb)
            .expect("FileHeader fits its fixed size");
        writer.write_all(&hb)?;

        let file_seq = self.files.len() as u64;
        self.files.push(path.clone());
        self.quality.bytes_written = self
            .quality
            .bytes_written
            .checked_add(FILE_HEADER_SIZE as u64)
            .expect("bytes_written overflow");
        self.active = Some(ActiveFile {
            file_seq,
            path,
            writer,
            created_unix_ns: now_unix_ns,
            cur_offset: FILE_HEADER_SIZE as u64,
            chunk_index: 0,
            chunk_buf: Vec::with_capacity(chunk_buffer_capacity(self.cfg.chunk_events)),
            pending_events: 0,
            chunk_first_seq: 0,
            events_in_file: 0,
            idx_buf: Vec::with_capacity(IDX_BUF_RESERVE),
        });
        Ok(())
    }

    /// Seal the pending chunk: exact `ChunkHeader` (count, bounds, payload
    /// length, CRC of the exact payload bytes) + payload, into the
    /// `BufWriter`. Never called with an empty pending chunk.
    fn flush_chunk(&mut self) -> io::Result<()> {
        let Some(f) = self.active.as_mut() else {
            return Ok(());
        };
        if f.pending_events == 0 {
            return Ok(());
        }
        let payload_len = f.chunk_buf.len();
        let header = ChunkHeader {
            first_seq: f.chunk_first_seq,
            last_seq: self.last_seq.unwrap_or(f.chunk_first_seq),
            event_count: u32::try_from(f.pending_events).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "chunk event_count exceeds u32")
            })?,
            chunk_parser_version: self.cfg.parser_version,
            reserved: 0,
            payload_len: u32::try_from(payload_len).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "chunk payload exceeds u32 bytes",
                )
            })?,
            crc32: crc32(&f.chunk_buf),
        };
        let mut hb = [0u8; CHUNK_HEADER_SIZE];
        header
            .encode(&mut hb)
            .expect("ChunkHeader fits its fixed size");
        f.writer.write_all(&hb)?;
        f.writer.write_all(&f.chunk_buf)?;
        // The chunk header was already reserved in `cur_offset` /
        // `bytes_written` when the chunk was opened — add payload only.
        let payload = payload_len as u64;
        f.cur_offset = f
            .cur_offset
            .checked_add(payload)
            .expect("file offset overflow");
        f.chunk_buf.clear();
        f.pending_events = 0;
        f.chunk_index += 1;
        bump(&mut self.quality.chunks_written);
        self.quality.bytes_written = self
            .quality
            .bytes_written
            .checked_add(payload)
            .expect("bytes_written overflow");
        Ok(())
    }

    /// R3/R4: rotate after the current event, on size or age — whichever
    /// first. Returns silently when no file is active.
    fn maybe_rotate(&mut self, now_unix_ns: i64) -> io::Result<()> {
        let rotate = match self.active.as_ref() {
            None => false,
            Some(f) => {
                f.cur_offset >= self.cfg.max_file_bytes
                    || now_unix_ns.saturating_sub(f.created_unix_ns)
                        >= self.cfg.max_file_duration_ns
            }
        };
        if rotate {
            self.rotate_file()?;
        }
        Ok(())
    }

    /// Finalize the active file and leave the recorder file-less; the next
    /// record lazily opens a new file (new name, new FileHeader — R4).
    fn rotate_file(&mut self) -> io::Result<()> {
        self.flush_chunk()?;
        let f = self.active.take().expect("rotation with no active file");
        finish_file(f, &mut self.quality)
    }

    /// Where the *next* record would land — also the return value for
    /// control-plane items (they write no record of their own).
    fn cursor(&self) -> RecordInfo {
        match self.active.as_ref() {
            Some(f) => RecordInfo {
                file_seq: f.file_seq,
                chunk_index: f.chunk_index,
                chunk_event_index: f.pending_events as u64,
                file_offset: f.cur_offset
                    + if f.pending_events == 0 {
                        CHUNK_HEADER_SIZE as u64
                    } else {
                        0
                    }
                    + f.chunk_buf.len() as u64,
            },
            None => RecordInfo {
                file_seq: self.files.len() as u64,
                chunk_index: 0,
                chunk_event_index: 0,
                file_offset: FILE_HEADER_SIZE as u64,
            },
        }
    }
}

/// Finalize a data file: flush + fsync the data **first** — the durability
/// ordering recovery relies on (a later file's existence implies this file
/// is whole) — then write + fsync the `.idx` sidecar (a cache).
fn finish_file(mut f: ActiveFile, quality: &mut RecorderQuality) -> io::Result<()> {
    f.writer.flush()?;
    f.writer.get_ref().sync_all()?;
    write_idx_file(&idx_path_for(&f.path), &f.idx_buf)?;
    bump(&mut quality.files_rotated);
    Ok(())
}

/// Checked increment — a counter overflow is a programming error and must
/// be loud (integer-hygiene policy).
#[inline]
fn bump(v: &mut u64) {
    *v = v.checked_add(1).expect("quality counter overflow");
}

/// Timestamps for recorder-generated markers (Gap / Backpressure): the
/// caller's clock at detection — ms in the exchange/push fields, full ns
/// in `local_ns`. Synthetic `FeedItem`s carry no venue timestamps.
fn marker_ts(now_unix_ns: i64) -> Ts {
    let ms = now_unix_ns.div_euclid(1_000_000);
    Ts {
        exchange_ms: ms,
        push_ms: ms,
        local_ns: now_unix_ns,
    }
}

/// The event's sequence number, `None` for seq-free wire kinds
/// (Trade/RefPrice/Funding carry no seq in the prefix).
pub(crate) fn event_seq(ev: &WireEvent) -> Option<u64> {
    match ev {
        WireEvent::Book(d) => Some(d.seq),
        WireEvent::BookLarge(b) => Some(b.seq),
        _ => None,
    }
}

/// The event's timestamps (used for `.idx` entries).
pub(crate) fn wire_ts(ev: &WireEvent) -> Ts {
    match ev {
        WireEvent::Book(d) => d.ts,
        WireEvent::BookLarge(b) => b.ts,
        WireEvent::Trade(t) => t.ts,
        WireEvent::RefPrice(r) => r.ts,
        WireEvent::Funding(f) => f.ts,
        WireEvent::Gap { ts, .. } | WireEvent::Backpressure { ts, .. } => *ts,
    }
}

/// Eager reservation for the chunk-assembly buffer: enough for the config
/// chunk of typical inline events, clamped so huge configs grow organically
/// instead of pre-allocating gigabytes.
fn chunk_buffer_capacity(chunk_events: usize) -> usize {
    chunk_events
        .saturating_mul(64)
        .clamp(CHUNK_BUF_MIN_BYTES, CHUNK_BUF_MAX_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_buffer_capacity_is_clamped() {
        assert_eq!(chunk_buffer_capacity(65_536), 65_536 * 64);
        assert_eq!(chunk_buffer_capacity(0), CHUNK_BUF_MIN_BYTES);
        assert_eq!(chunk_buffer_capacity(usize::MAX), CHUNK_BUF_MAX_BYTES);
    }

    #[test]
    fn marker_ts_keeps_full_precision_in_local_ns() {
        let now = 1_796_600_000_123_456_789;
        let ts = marker_ts(now);
        assert_eq!(ts.exchange_ms, 1_796_600_000_123);
        assert_eq!(ts.push_ms, ts.exchange_ms);
        assert_eq!(ts.local_ns, now);
    }
}
