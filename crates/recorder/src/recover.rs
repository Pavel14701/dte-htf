//! Crash recovery (design R6): run by [`crate::Recorder::open`] before any
//! appending starts.
//!
//! Procedure:
//! 1. scan `data_dir` for `*.dte`, sorted by name (lexicographic == temporal, R7);
//! 2. every file **but the last** is trusted (it was fsync'ed whole at
//!    rotation time — durability ordering: a later file implies the
//!    previous one is complete) and only spot-verified by a cheap header walk;
//! 3. the **last** file is deep-verified chunk by chunk: `ChunkHeader` CRC
//!    plus exact `event_count` vs actually decodable events. On the first
//!    bad chunk the file is **truncated to the last valid chunk boundary**
//!    (bytes counted into `RecorderQuality::truncated_tail_bytes`) and the
//!    sidecar `.idx` is rebuilt from the surviving prefix;
//! 4. a file that never got a complete `FileHeader` (crash during create)
//!    is deleted as garbage; anything with a full-size but unreadable
//!    header is foreign — loud error, never deleted;
//! 5. the recorder continues appending to the last surviving file in a
//!    **fresh chunk**.
//!
//! Memory note: verification buffers one chunk payload at a time
//! (bounded by the file size); no fsync happens per event anywhere —
//! sync points are rotation and close only.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use dte_recfmt::event::decode_event;
use dte_recfmt::{
    crc32, ChunkHeader, FileHeader, IdxEntry, IdxHeader, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE,
    IDX_ENTRY_SIZE, IDX_HEADER_SIZE,
};

use crate::config::RecorderConfig;
use crate::naming::{has_extension, idx_path_for};
use crate::recorder::{event_seq, wire_ts};

/// Outcome of the recovery scan over the data directory.
pub(crate) struct Recovery {
    /// Surviving archive files, sorted (the `file_seq` ledger).
    pub files: Vec<PathBuf>,
    /// Data bytes discarded from corrupt tails / garbage stubs (R6).
    pub truncated_tail_bytes: u64,
    /// How to continue appending to the last surviving file; `None` when
    /// the archive is empty (fresh file on the first record).
    pub seed: Option<Seed>,
}

/// State needed to continue appending to the last surviving file.
pub(crate) struct Seed {
    /// Path of the file to append to (opened in append mode).
    pub path: PathBuf,
    /// Logical end of the surviving file content.
    pub cur_offset: u64,
    /// Number of valid chunks already in the file (fresh chunk = this index).
    pub chunk_index: u64,
    /// Total events in the valid prefix (drives `.idx` block boundaries).
    pub events_in_file: u64,
    /// Sequence tracker replayed from the valid prefix (R1 continuation).
    pub stream_seq: Option<u64>,
    /// `FileHeader::created_unix_ns` — rotation timer source.
    pub created_unix_ns: i64,
    /// Encoded `IdxEntry` records of the surviving prefix (rebuilt index).
    pub idx_entries: Vec<u8>,
}

/// Verdict on the last archive file after deep verification.
enum DeepVerdict {
    /// The file is (now) a valid chunk-aligned prefix; continue appending.
    Continue { seed: Seed, truncated: u64 },
    /// The file carries no identifiable recorder data; delete it.
    Discard(u64),
}

/// Run the full recovery scan.
pub(crate) fn run(cfg: &RecorderConfig) -> io::Result<Recovery> {
    let mut files = list_data_files(&cfg.data_dir)?;
    let mut truncated_tail_bytes = 0u64;

    // Trust boundary: spot-verify all files but the last, cheaply.
    if files.len() > 1 {
        for f in &files[..files.len() - 1] {
            spot_verify(f, cfg)?;
        }
    }

    // Deep-verify the last file; if it is unidentifiable garbage, delete it
    // and repeat with the file before it (each iteration's last file gets
    // the full deep verification it deserves).
    let mut seed = None;
    while !files.is_empty() {
        let last = files.last().expect("checked non-empty").clone();
        match deep_verify_and_trim(&last, cfg)? {
            DeepVerdict::Continue { seed: s, truncated } => {
                truncated_tail_bytes = truncated_tail_bytes
                    .checked_add(truncated)
                    .expect("truncated byte counter overflow");
                seed = Some(s);
                break;
            }
            DeepVerdict::Discard(bytes) => {
                fs::remove_file(&last)?;
                truncated_tail_bytes = truncated_tail_bytes
                    .checked_add(bytes)
                    .expect("truncated byte counter overflow");
                files.pop();
            }
        }
    }

    Ok(Recovery {
        files,
        truncated_tail_bytes,
        seed,
    })
}

/// Cheap structural verification of a rotation-finalized file: header walk
/// only, no payload CRC (its bytes were verified when the chunk was closed
/// durably; a later file's existence proves this file was synced whole).
fn spot_verify(path: &Path, cfg: &RecorderConfig) -> io::Result<()> {
    let mut f = File::open(path)?;
    let len = f.metadata()?.len();
    if len < FILE_HEADER_SIZE as u64 + CHUNK_HEADER_SIZE as u64 {
        return Err(bad(path, "earlier archive file holds no complete chunk"));
    }
    let mut hb = [0u8; FILE_HEADER_SIZE];
    read_exact_at(&mut f, 0, &mut hb)?;
    let header =
        FileHeader::decode(&hb).map_err(|e| bad(path, format!("unreadable FileHeader: {e:?}")))?;
    check_lineage(path, &header, cfg)?;

    let mut pos = FILE_HEADER_SIZE as u64;
    while pos < len {
        if len - pos < CHUNK_HEADER_SIZE as u64 {
            return Err(bad(path, "trailing partial chunk header"));
        }
        let mut cb = [0u8; CHUNK_HEADER_SIZE];
        read_exact_at(&mut f, pos, &mut cb)?;
        let ch = ChunkHeader::decode(&cb)
            .map_err(|e| bad(path, format!("unreadable ChunkHeader: {e:?}")))?;
        if ch.reserved != 0 || ch.event_count == 0 || ch.first_seq > ch.last_seq {
            return Err(bad(path, format!("implausible ChunkHeader: {ch:?}")));
        }
        let end = pos
            .checked_add(CHUNK_HEADER_SIZE as u64)
            .and_then(|v| v.checked_add(u64::from(ch.payload_len)));
        let end = match end {
            Some(e) => e,
            None => return Err(bad(path, "chunk offset overflow")),
        };
        if end > len {
            return Err(bad(path, "chunk payload extends past end of file"));
        }
        pos = end;
    }
    Ok(())
}

/// Deep verification of the last file: full CRC + exact event count per
/// chunk, truncate a corrupt tail to the last valid chunk boundary, rebuild
/// the `.idx` of the surviving prefix.
fn deep_verify_and_trim(path: &Path, cfg: &RecorderConfig) -> io::Result<DeepVerdict> {
    let len = fs::metadata(path)?.len();
    if len == 0 {
        return Ok(DeepVerdict::Discard(0));
    }
    if len < FILE_HEADER_SIZE as u64 {
        // A partial header can only come from our own crashed create.
        return Ok(DeepVerdict::Discard(len));
    }
    let mut f = OpenOptions::new().read(true).write(true).open(path)?;
    let mut hb = [0u8; FILE_HEADER_SIZE];
    read_exact_at(&mut f, 0, &mut hb)?;
    let header =
        FileHeader::decode(&hb).map_err(|e| bad(path, format!("unreadable FileHeader: {e:?}")))?;
    check_lineage(path, &header, cfg)?;

    let mut payload: Vec<u8> = Vec::new();
    let mut pos = FILE_HEADER_SIZE as u64;
    let mut chunks = 0u64;
    let mut events_in_file = 0u64;
    let mut stream_seq: Option<u64> = None;
    let mut idx_entries: Vec<u8> = Vec::new();
    let mut corrupt_at: Option<u64> = None;

    while pos < len {
        if len - pos < CHUNK_HEADER_SIZE as u64 {
            corrupt_at = Some(pos); // partial chunk header
            break;
        }
        let mut cb = [0u8; CHUNK_HEADER_SIZE];
        read_exact_at(&mut f, pos, &mut cb)?;
        let ch = match ChunkHeader::decode(&cb) {
            Ok(c) => c,
            Err(_) => {
                corrupt_at = Some(pos);
                break;
            }
        };
        let payload_start = pos + CHUNK_HEADER_SIZE as u64;
        let payload_end = match payload_start.checked_add(u64::from(ch.payload_len)) {
            Some(e) => e,
            None => {
                corrupt_at = Some(pos);
                break;
            }
        };
        // Recorder invariants: explicit reserved zero, non-empty chunks,
        // payload fully inside the file. A zeroed tail (the realistic
        // sparse-file crash artifact) fails on `event_count == 0` here.
        if ch.reserved != 0 || ch.event_count == 0 || payload_end > len {
            corrupt_at = Some(pos);
            break;
        }
        let payload_len = match usize::try_from(u64::from(ch.payload_len)) {
            Ok(n) => n,
            Err(_) => {
                corrupt_at = Some(pos);
                break;
            }
        };
        payload.clear();
        payload.resize(payload_len, 0);
        read_exact_at(&mut f, payload_start, &mut payload)?;
        if crc32(&payload) != ch.crc32 {
            corrupt_at = Some(pos);
            break;
        }
        // Exact framing: every byte of the payload must decode as an event
        // and the count must equal the header — R6's "event_count vs
        // actually decodable events" gate.
        let mut off = 0usize;
        let mut count = 0u64;
        let mut decode_failed = false;
        while off < payload.len() {
            match decode_event(&payload[off..]) {
                Ok((ev, consumed)) => {
                    if (events_in_file + count) % u64::from(cfg.idx_every) == 0 {
                        let mut eb = [0u8; IDX_ENTRY_SIZE];
                        let entry = IdxEntry {
                            file_offset: payload_start + off as u64,
                            first_seq: event_seq(&ev).unwrap_or(stream_seq.unwrap_or(0)),
                            exchange_ms: wire_ts(&ev).exchange_ms,
                        };
                        entry.encode(&mut eb).expect("IdxEntry fits its fixed size");
                        idx_entries.extend_from_slice(&eb);
                    }
                    if let Some(s) = event_seq(&ev) {
                        stream_seq = Some(s);
                    }
                    off += consumed;
                    count += 1;
                }
                Err(_) => {
                    decode_failed = true;
                    break;
                }
            }
        }
        if decode_failed || count != u64::from(ch.event_count) {
            corrupt_at = Some(pos);
            break;
        }
        events_in_file = events_in_file
            .checked_add(count)
            .expect("event counter overflow");
        pos = payload_end;
        chunks += 1;
    }

    let truncated = match corrupt_at {
        None => 0,
        Some(at) => {
            // R6: everything past the last valid chunk boundary is declared
            // unwritten — dropped explicitly and counted, never kept.
            f.set_len(at)?;
            f.sync_all()?;
            len - at
        }
    };
    // The index is a cache: always (re)build it authoritatively from the
    // surviving prefix, whether it was stale, corrupt or missing.
    write_idx_file(&idx_path_for(path), &idx_entries)?;

    Ok(DeepVerdict::Continue {
        seed: Seed {
            path: path.to_path_buf(),
            cur_offset: pos,
            chunk_index: chunks,
            events_in_file,
            stream_seq,
            created_unix_ns: header.created_unix_ns,
            idx_entries,
        },
        truncated,
    })
}

/// Write the `.idx` sidecar: header + entries, fsync'ed. Used at
/// rotation/close and by recovery. Loss of the index costs a rescan,
/// never data.
pub(crate) fn write_idx_file(path: &Path, entries: &[u8]) -> io::Result<()> {
    debug_assert_eq!(entries.len() % IDX_ENTRY_SIZE, 0, "entries are fixed-width");
    let entry_count = entries.len() / IDX_ENTRY_SIZE;
    let mut idx = File::create(path)?;
    let mut hb = [0u8; IDX_HEADER_SIZE];
    let header =
        IdxHeader::new(u32::try_from(entry_count).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "idx entry_count exceeds u32")
        })?);
    header
        .encode(&mut hb)
        .expect("IdxHeader fits its fixed size");
    idx.write_all(&hb)?;
    idx.write_all(entries)?;
    idx.sync_all()?;
    Ok(())
}

/// All `*.dte` files in `dir`, sorted by file name (== temporal order, R7).
fn list_data_files(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_file() && has_extension(&path, "dte") {
            files.push(path);
        }
    }
    files.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    Ok(files)
}

fn check_lineage(path: &Path, h: &FileHeader, cfg: &RecorderConfig) -> io::Result<()> {
    if h.venue != cfg.venue || h.symbol != cfg.symbol {
        return Err(bad(
            path,
            format!(
                "archive lineage mismatch: file is venue {} symbol {}, recorder is venue {} symbol {}",
                h.venue, h.symbol, cfg.venue, cfg.symbol
            ),
        ));
    }
    Ok(())
}

/// Read `buf.len()` bytes at absolute offset `pos`.
fn read_exact_at(f: &mut File, pos: u64, buf: &mut [u8]) -> io::Result<()> {
    f.seek(SeekFrom::Start(pos))?;
    f.read_exact(buf)
}

/// Corruption / structural failure on an archive file — always loud, never
/// silently repaired by deletion (deletion is reserved for files too small
/// to even carry a `FileHeader`).
fn bad(path: &Path, what: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{}: {what}", path.display()),
    )
}
