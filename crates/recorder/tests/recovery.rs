//! Crash recovery (R6 / gate 7-adjacent): corrupt tails are truncated to
//! the last valid chunk boundary, counted, `.idx` rebuilt, and appending
//! continues in a fresh chunk with the whole file re-verifying.

mod common;

use std::fs::{self, OpenOptions};
use std::io::Write;

use common::{idx_path_of, list_dte_files, read_idx, synthetic_item, temp_dir, verify_file};
use dte_recfmt::{ChunkHeader, FILE_HEADER_SIZE, IDX_EVERY};
use dte_recorder::{Recorder, RecorderConfig};
use dte_venue::{SyntheticFeed, VenueId};

fn cfg(dir: &std::path::Path) -> RecorderConfig {
    RecorderConfig {
        // 8-event chunks → 20 events tile as 8 + 8 + 4.
        chunk_events: 8,
        ..RecorderConfig::new(dir.to_path_buf())
    }
}

fn record_n(rec: &mut Recorder, feed: &mut SyntheticFeed, n: u64) {
    for _ in 0..n {
        let (item, now) = synthetic_item(feed);
        rec.record(&item, now).expect("record");
    }
}

/// Corruption class 1: garbage appended past the last complete chunk
/// (BufWriter spill cut short + zero/garbage bytes — the realistic crash
/// artifact). Recovery must truncate exactly the garbage, keep chunks
/// 8+8+4, and continue in a fresh chunk.
#[test]
fn crash_recovery_truncates_tail() {
    let dir = temp_dir("crash-append");
    let mut rec = Recorder::open(cfg(&dir)).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 42);
    record_n(&mut rec, &mut feed, 20);
    rec.close().expect("close");

    let path = list_dte_files(&dir)[0].clone();
    let good_len = fs::metadata(&path).expect("meta").len();
    // Simulate a crash mid-flush: 100 garbage bytes past the last chunk.
    let mut f = OpenOptions::new().append(true).open(&path).expect("append");
    f.write_all(&[0xA5u8; 100]).expect("append garbage");
    drop(f);
    assert_eq!(fs::metadata(&path).expect("meta").len(), good_len + 100);

    // Reopen: recovery truncates the garbage, rebuilds `.idx`, continues.
    let mut rec = Recorder::open(cfg(&dir)).expect("reopen");
    assert_eq!(
        rec.quality().truncated_tail_bytes,
        100,
        "exactly the garbage is discarded"
    );
    assert_eq!(
        fs::metadata(&path).expect("meta").len(),
        good_len,
        "file ends at the last good chunk boundary right after recovery"
    );
    // Append into a NEW valid chunk (chunk_index 3 after 8+8+4).
    record_n(&mut rec, &mut feed, 5);
    let stats = rec.close().expect("close");

    let s = verify_file(&path);
    assert!(s.len > good_len, "fresh chunk appended after recovery");
    let counts: Vec<u32> = s.chunks.iter().map(|c| c.header.event_count).collect();
    assert_eq!(counts, vec![8, 8, 4, 5], "valid prefix kept + fresh chunk");
    assert_eq!(s.total_events(), 25);
    assert_eq!(stats.quality.truncated_tail_bytes, 100);
    // Rebuilt index decodes and points at block starts.
    let entries = read_idx(&idx_path_of(&path));
    assert_eq!(entries.len() as u64, 25u64.div_ceil(IDX_EVERY as u64));
    assert_eq!(entries[0].file_offset, (FILE_HEADER_SIZE + 32) as u64);
    assert_eq!(entries[0].first_seq, 1);
    let _ = fs::remove_dir_all(&dir);
}

/// Corruption class 2: a bit flip inside the LAST chunk's payload — CRC
/// must catch it and the whole chunk is discarded (its bytes were never
/// promised: no fsync per event, by design).
#[test]
fn crash_recovery_truncates_corrupt_chunk() {
    let dir = temp_dir("crash-flip");
    let mut rec = Recorder::open(cfg(&dir)).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 7);
    record_n(&mut rec, &mut feed, 20);
    rec.close().expect("close");

    let path = list_dte_files(&dir)[0].clone();
    // Locate the last chunk header, flip one payload byte.
    let mut bytes = fs::read(&path).expect("read");
    let mut pos = FILE_HEADER_SIZE;
    let mut last_chunk_header = 0usize;
    while pos < bytes.len() {
        let ch = ChunkHeader::decode(&bytes[pos..pos + 32]).expect("walk chunk headers");
        last_chunk_header = pos;
        pos += 32 + ch.payload_len as usize;
    }
    let ch = ChunkHeader::decode(&bytes[last_chunk_header..last_chunk_header + 32])
        .expect("decode last chunk header");
    let flip_at = last_chunk_header + 32 + 5; // inside the payload
    bytes[flip_at] ^= 0xFF;
    fs::write(&path, &bytes).expect("rewrite corrupted file");
    let expected_truncated = 32 + ch.payload_len as u64;

    let mut rec = Recorder::open(cfg(&dir)).expect("reopen");
    assert_eq!(rec.quality().truncated_tail_bytes, expected_truncated);
    record_n(&mut rec, &mut feed, 3);
    rec.close().expect("close");

    let s = verify_file(&path);
    let counts: Vec<u32> = s.chunks.iter().map(|c| c.header.event_count).collect();
    assert_eq!(
        counts,
        vec![8, 8, 3],
        "corrupt chunk dropped, fresh chunk appended"
    );
    assert_eq!(s.total_events(), 19);
    let _ = fs::remove_dir_all(&dir);
}

/// A file that never got a complete FileHeader (crash during create) is
/// garbage — deleted, its bytes counted, and the recorder continues in the
/// previous file.
#[test]
fn crash_recovery_drops_unwritable_stub() {
    let dir = temp_dir("crash-stub");
    let mut rec = Recorder::open(cfg(&dir)).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 11);
    record_n(&mut rec, &mut feed, 5);
    rec.close().expect("close");

    // Stub with a plausible name sorting AFTER the real file (higher seq).
    let stub = dir.join("000001_00000000000000000099_0000000000000000000.dte");
    fs::write(&stub, [1u8; 10]).expect("write stub");

    let mut rec = Recorder::open(cfg(&dir)).expect("reopen");
    assert_eq!(rec.quality().truncated_tail_bytes, 10);
    // Continues appending to the surviving file (seq tracker carried).
    record_n(&mut rec, &mut feed, 1);
    let stats = rec.close().expect("close");
    let files = list_dte_files(&dir);
    assert_eq!(files.len(), 1, "stub deleted");
    let s = verify_file(&files[0]);
    assert_eq!(s.total_events(), 6);
    assert_eq!(
        stats.quality.events_written, 1,
        "session counters are session-local"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// The `.idx` sidecar is a cache: a stale/garbage sidecar is rebuilt
/// authoritatively during recovery even when the data file is fully valid.
#[test]
fn recovery_rebuilds_stale_idx() {
    let dir = temp_dir("stale-idx");
    let mut rec = Recorder::open(cfg(&dir)).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 3);
    record_n(&mut rec, &mut feed, 6);
    rec.close().expect("close");

    let path = list_dte_files(&dir)[0].clone();
    fs::write(idx_path_of(&path), b"DTEI-garbage-garbage").expect("write stale idx");

    // Fully valid file → zero truncation, but the sidecar is regenerated.
    let mut rec = Recorder::open(cfg(&dir)).expect("reopen");
    assert_eq!(rec.quality().truncated_tail_bytes, 0);
    record_n(&mut rec, &mut feed, 2);
    rec.close().expect("close");

    let entries = read_idx(&idx_path_of(&path));
    assert_eq!(entries.len(), 1, "one block start in an 8-event file");
    assert_eq!(entries[0].first_seq, 1);
    assert_eq!(entries[0].file_offset, (FILE_HEADER_SIZE + 32) as u64);
    let s = verify_file(&path);
    assert_eq!(s.total_events(), 8);
    let _ = fs::remove_dir_all(&dir);
}
