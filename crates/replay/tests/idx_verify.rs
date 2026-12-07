//! `.idx` sidecar verification (acceptance #16 support): a valid sidecar
//! verifies offset-by-offset; a corrupted entry is detected with its
//! index; `replay_files` surfaces sidecar results in the `FileReport`
//! and fails loudly on a bad sidecar.

mod common;

use common::*;
use dte_replay::{
    replay_files, verify_idx_sidecar, IdxEntryReason, ReplayConfig, DEFAULT_CHECKPOINT_EVERY,
};

fn cfg(verify_idx: bool) -> ReplayConfig {
    ReplayConfig {
        verify_idx,
        max_seq_regression_reported: 10_000,
        checkpoint_every: DEFAULT_CHECKPOINT_EVERY,
    }
}

fn idx_archive() -> (Vec<std::path::PathBuf>, std::path::PathBuf) {
    // 30 events, sidecar entry every 3 events (the format allows any
    // cadence; the recorder's production cadence is IDX_EVERY = 1024).
    let mut events = Vec::new();
    for s in 1..=30u64 {
        events.push(book_inline(s, &pair(s as i64, 10 + s as i64)));
    }
    let dir = test_dir("idx_verify");
    let mut spec = file(BASE_TS_MS, vec![chunk(1, events)]);
    spec.idx_every = Some(3);
    let files = write_archive(&dir, "idx", &[spec]);
    let idx_path = dte_replay::sidecar_idx_path(&files[0]);
    (files, idx_path)
}

#[test]
fn idx_sidecar_verification() {
    let (files, idx_path) = idx_archive();
    let data_path = &files[0];

    // (a) Valid sidecar: every offset verifies (decode succeeds, seq
    // matches first_seq).
    let verified = verify_idx_sidecar(data_path, &idx_path).expect("valid sidecar");
    assert_eq!(verified, 10, "one entry per 3 of 30 events");

    // (b) replay_files cross-checks the sidecar when present.
    let report = replay_files(&files, cfg(true)).expect("sidecar verified during replay");
    assert_eq!(report.files[0].idx_entries, Some(10));
    assert_eq!(report.files[0].idx_offsets_verified, Some(10));

    // (c) verify_idx = false skips the check entirely.
    let report = replay_files(&files, cfg(false)).expect("replays");
    assert_eq!(report.files[0].idx_entries, None);
    assert_eq!(report.files[0].idx_offsets_verified, None);

    // (d) Corrupted OFFSET entry (shift by one byte → lands off the true
    // event boundary) → detected, entry index reported. The shifted
    // offset either fails to decode or decodes a different event whose
    // sequence mismatches — both are rejections.
    let mut idx_bytes = std::fs::read(&idx_path).expect("read sidecar");
    let entry2_off = dte_recfmt::IDX_HEADER_SIZE + 2 * dte_recfmt::IDX_ENTRY_SIZE;
    let orig = idx_bytes[entry2_off];
    idx_bytes[entry2_off] = orig.wrapping_add(1);
    let bad_path = data_path.with_extension("badoff.idx");
    std::fs::write(&bad_path, &idx_bytes).expect("write corrupted sidecar");
    let err = verify_idx_sidecar(data_path, &bad_path).expect_err("offset corruption detected");
    match err {
        dte_replay::ReplayError::IdxEntry {
            entry_index,
            reason: IdxEntryReason::Decode(_) | IdxEntryReason::SeqMismatch { .. },
            ..
        } => assert_eq!(entry_index, 2),
        other => panic!("expected IdxEntry rejection, got {other:?}"),
    }

    // (e) Corrupted first_seq (offset still valid, seq mismatched) →
    // detected.
    let mut idx_bytes = std::fs::read(&idx_path).expect("read sidecar");
    let seq_off = entry2_off + 8; // first_seq field
    idx_bytes[seq_off] = idx_bytes[seq_off].wrapping_add(1);
    let bad_path = data_path.with_extension("badseq.idx");
    std::fs::write(&bad_path, &idx_bytes).expect("write corrupted sidecar");
    let err = verify_idx_sidecar(data_path, &bad_path).expect_err("seq corruption detected");
    match err {
        dte_replay::ReplayError::IdxEntry {
            entry_index,
            reason: IdxEntryReason::SeqMismatch { recorded, decoded },
            ..
        } => {
            assert_eq!(entry_index, 2);
            assert_eq!(decoded, recorded - 1);
        }
        other => panic!("expected IdxEntry::SeqMismatch, got {other:?}"),
    }

    // (f) replay_files with a corrupt sidecar fails LOUDLY (a silently
    // wrong cache is worse than no cache).
    std::fs::rename(&idx_path, &bad_path).expect("move sidecar aside");
    std::fs::write(&idx_path, &idx_bytes).expect("install corrupt sidecar");
    let res = replay_files(&files, cfg(true));
    assert!(res.is_err(), "bad sidecar must fail the replay");
    // Restore the good sidecar.
    std::fs::write(&idx_path, std::fs::read(&bad_path).expect("good bytes"))
        .expect("restore sidecar");
    replay_files(&files, cfg(true)).expect("good sidecar verifies again");

    // (g) Bad magic / wrong-size sidecar → header / size errors.
    let mut bad_magic = [0u8; dte_recfmt::IDX_HEADER_SIZE];
    bad_magic[0..4].copy_from_slice(b"XXXX");
    std::fs::write(&bad_path, bad_magic).expect("write garbage sidecar");
    let err = verify_idx_sidecar(data_path, &bad_path).expect_err("bad magic detected");
    assert!(matches!(
        err,
        dte_replay::ReplayError::IdxHeader {
            source: dte_recfmt::DecodeError::BadMagic,
            ..
        }
    ));
    // Valid header declaring 2 entries but only 1 present → size error.
    let mut short_idx = [0u8; dte_recfmt::IDX_HEADER_SIZE + dte_recfmt::IDX_ENTRY_SIZE];
    let n = dte_recfmt::IdxHeader::new(2)
        .encode(&mut short_idx)
        .expect("idx header");
    assert_eq!(n, dte_recfmt::IDX_HEADER_SIZE);
    let n = dte_recfmt::IdxEntry {
        file_offset: 24,
        first_seq: 1,
        exchange_ms: 0,
    }
    .encode(&mut short_idx[dte_recfmt::IDX_HEADER_SIZE..])
    .expect("idx entry");
    assert_eq!(n, dte_recfmt::IDX_ENTRY_SIZE);
    std::fs::write(&bad_path, short_idx).expect("write short sidecar");
    let err = verify_idx_sidecar(data_path, &bad_path).expect_err("size mismatch detected");
    assert!(matches!(err, dte_replay::ReplayError::IdxSize { .. }));

    let _ = std::fs::remove_dir_all(data_path.parent().expect("dir"));
}
