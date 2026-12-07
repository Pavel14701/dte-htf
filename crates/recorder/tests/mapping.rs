//! Mapping gates: Gap 1:1 (6), Backpressure marker (7), dedup stats (8),
//! lineage (15), control-plane counters decision.

mod common;

use std::fs;

use common::{list_dte_files, temp_dir, verify_file};
use dte_core::book::Side;
use dte_core::events::{
    BookDelta, BookUpdate, FeedEvent, FixedVec, FundingSample, RefPrice, SnapshotKind, Trade, Ts,
    UpdateKind, MAX_UPDATES_PER_EVENT,
};
use dte_core::fixed::{Price, Qty};
use dte_recfmt::event::WireEvent;
use dte_recorder::{Recorder, RecorderConfig};
use dte_venue::{DisconnectReason, FeedItem, SymbolId};

const NOW_NS: i64 = 1_796_600_000_000_000_000;

fn book(seq: u64, updates: usize) -> FeedItem {
    let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
    for k in 0..updates {
        assert!(v.push(BookUpdate {
            side: if k % 2 == 0 { Side::Bid } else { Side::Ask },
            price: Price::from_raw(47_684_500 + k as i64 * 100).expect("price > 0"),
            kind: UpdateKind::Set(Qty::from_raw(100 + k as i64).expect("qty fits")),
        }));
    }
    FeedItem::Market(FeedEvent::Book(BookDelta {
        ts: Ts {
            exchange_ms: 1_796_600_000_000 + (seq as i64) * 20,
            push_ms: 0,
            local_ns: 0,
        },
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::None,
        updates: v,
    }))
}

fn open(dir: &std::path::Path) -> Recorder {
    Recorder::open(RecorderConfig::new(dir.to_path_buf())).expect("open recorder")
}

/// Gate 6: every `FeedItem::Gap` maps 1:1 to exactly one decodable
/// `WireEvent::Gap` with the exact `from_seq`/`to_seq` pair (D6: inline,
/// never a sidecar; replay cannot miss it).
#[test]
fn gap_mapping_is_one_to_one() {
    let dir = temp_dir("gap-mapping");
    let mut rec = open(&dir);
    let gaps = [
        (100u64, 200u64),
        (300, 310),
        (400, 401), // adjacent — still exactly one marker per item
    ];
    let mut infos = Vec::new();
    infos.push(rec.record(&book(1, 3), NOW_NS).expect("record"));
    for (from, to) in gaps {
        infos.push(
            rec.record(
                &FeedItem::Gap {
                    symbol: SymbolId(1),
                    from_seq: from,
                    to_seq: to,
                },
                NOW_NS,
            )
            .expect("record gap"),
        );
    }
    infos.push(rec.record(&book(2, 3), NOW_NS).expect("record"));
    rec.close().expect("close");

    let files = list_dte_files(&dir);
    assert_eq!(files.len(), 1);
    let s = verify_file(&files[0]);
    let wire_gaps: Vec<(u64, u64)> = s
        .events()
        .filter_map(|(_, _, _, ev)| match ev {
            WireEvent::Gap {
                from_seq, to_seq, ..
            } => Some((*from_seq, *to_seq)),
            _ => None,
        })
        .collect();
    assert_eq!(
        wire_gaps.len(),
        gaps.len(),
        "exactly one wire Gap per FeedItem::Gap"
    );
    for (seen, expected) in wire_gaps.iter().zip(gaps.iter()) {
        assert_eq!(seen, expected);
    }
    // Books are intact around the markers; every written record decodes.
    let books: Vec<u64> = s
        .events()
        .filter_map(|(_, _, _, ev)| common::event_seq(ev))
        .collect();
    assert_eq!(books, vec![1, 2]);
    assert_eq!(s.total_events() as u64, 2 + gaps.len() as u64);
    let _ = infos;
    let _ = fs::remove_dir_all(&dir);
}

/// Gate 7: `record_backpressure` lands as a `WireEvent::Backpressure` with
/// exact fields; nothing is dropped silently — the event_count math holds
/// (every written record is decodable, `events_written` == decoded count).
#[test]
fn backpressure_marker_explicit() {
    let dir = temp_dir("backpressure");
    let mut rec = open(&dir);
    rec.record(&book(1, 2), NOW_NS).expect("record");
    let info = rec
        .record_backpressure(17, 10_000, 10_016, NOW_NS)
        .expect("record backpressure");
    rec.record(&book(2, 2), NOW_NS).expect("record");
    let quality = *rec.quality();
    let stats = rec.close().expect("close");

    assert_eq!(quality.backpressure_markers_written, 1);
    assert_eq!(
        stats.quality.events_written, 3,
        "marker is a real wire record"
    );

    let files = list_dte_files(&dir);
    let s = verify_file(&files[0]);
    let mut markers = Vec::new();
    for (ci, ei, off, ev) in s.events() {
        if let WireEvent::Backpressure {
            dropped_count,
            from_seq,
            to_seq,
            ..
        } = ev
        {
            markers.push((*dropped_count, *from_seq, *to_seq));
            assert_eq!(
                (ci, ei, off),
                (0, 1, info.file_offset),
                "marker lineage exact"
            );
        }
    }
    assert_eq!(markers, vec![(17, 10_000, 10_016)]);
    assert_eq!(s.total_events() as u64, stats.quality.events_written);
    // Marker ts = detection time in all three fields' units.
    match &s.chunks[0].events[1].1 {
        WireEvent::Backpressure { ts, .. } => {
            assert_eq!(ts.exchange_ms, NOW_NS / 1_000_000);
            assert_eq!(ts.local_ns, NOW_NS);
        }
        other => panic!("expected Backpressure, got {other:?}"),
    }
    let _ = fs::remove_dir_all(&dir);
}

/// Gate 8 (recorder side, R1): duplicates pass through untouched
/// (zero-loss) and are counted. A gap marker's `to_seq` advances the
/// tracker without counting — the first book equal to `to_seq` after a
/// gap is legitimately new.
#[test]
fn duplicates_pass_through_with_stat() {
    let dir = temp_dir("duplicates");
    let mut rec = open(&dir);
    // Same seq twice: both written, one duplicate counted.
    rec.record(&book(5, 1), NOW_NS).expect("record");
    rec.record(&book(5, 1), NOW_NS).expect("record");
    rec.record(&book(5, 1), NOW_NS).expect("record");
    assert_eq!(rec.quality().duplicates_seen, 2);

    // Marker advances the tracker; the post-gap event is not a duplicate.
    rec.record(
        &FeedItem::Gap {
            symbol: SymbolId(1),
            from_seq: 6,
            to_seq: 9,
        },
        NOW_NS,
    )
    .expect("record gap");
    rec.record(&book(9, 1), NOW_NS).expect("record");
    assert_eq!(rec.quality().duplicates_seen, 2, "post-gap event is new");
    rec.record(&book(9, 1), NOW_NS).expect("record");
    assert_eq!(
        rec.quality().duplicates_seen,
        3,
        "second copy is a duplicate"
    );

    let stats = rec.close().expect("close");
    assert_eq!(
        stats.quality.events_written, 6,
        "zero-loss: every record on disk"
    );
    let s = verify_file(&list_dte_files(&dir)[0]);
    let seqs: Vec<u64> = s
        .events()
        .filter_map(|(_, _, _, ev)| common::event_seq(ev))
        .collect();
    assert_eq!(seqs, vec![5, 5, 5, 9, 9], "duplicates written as-is");
    assert_eq!(s.total_events() as u64, stats.quality.events_written);
    let _ = fs::remove_dir_all(&dir);
}

/// Gate 15: lineage — for a mixed stream, `RecordInfo` offsets/indices are
/// consistent and decoding the file at `RecordInfo::file_offset` returns
/// exactly the recorded event.
#[test]
fn lineage_maps_tick_to_location() {
    let dir = temp_dir("lineage");
    let mut rec = open(&dir);

    let large = FeedItem::Market(FeedEvent::BookLarge(Box::new(
        dte_core::events::BookBatch {
            ts: Ts {
                exchange_ms: 1_796_600_000_000,
                push_ms: 0,
                local_ns: 0,
            },
            seq: 11,
            cross_seq: 11,
            snapshot: SnapshotKind::Replace,
            updates: (0..400)
                .map(|i| BookUpdate {
                    side: Side::Bid,
                    price: Price::from_raw(47_684_500 + i as i64).expect("price > 0"),
                    kind: UpdateKind::Set(Qty::from_raw(i as i64 + 1).expect("qty fits")),
                })
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        },
    )));

    let mut inputs: Vec<FeedItem> = Vec::new();
    for i in 1..=10u64 {
        inputs.push(book(i, 1 + (i as usize % 4)));
    }
    inputs.push(large);
    inputs.push(FeedItem::Market(FeedEvent::Trade(Trade {
        ts: Ts {
            exchange_ms: 1_796_600_000_050,
            push_ms: 0,
            local_ns: 0,
        },
        trade_id: 0xCAFE,
        price: Price::from_raw(47_684_501).expect("price > 0"),
        qty: Qty::from_raw(3).expect("qty fits"),
        aggressor: Some(dte_core::events::Aggressor::Buy),
    })));
    inputs.push(FeedItem::Market(FeedEvent::RefPrice(RefPrice {
        ts: Ts {
            exchange_ms: 1_796_600_000_060,
            push_ms: 0,
            local_ns: 0,
        },
        mark_raw: 47_697_400,
        index_raw: 47_708_790,
    })));
    inputs.push(FeedItem::Market(FeedEvent::Funding(FundingSample {
        ts: Ts {
            exchange_ms: 1_796_600_000_070,
            push_ms: 0,
            local_ns: 0,
        },
        rate_e9: 73_570,
    })));

    let mut infos = Vec::new();
    for item in &inputs {
        infos.push(rec.record(item, NOW_NS).expect("record"));
    }
    rec.close().expect("close");

    let s = verify_file(&list_dte_files(&dir)[0]);
    // The flattened on-disk stream must match the inputs record-for-record,
    // at exactly the locations the recorder reported.
    let flat: Vec<(u64, u64, u64, &WireEvent)> = s.events().collect();
    assert_eq!(flat.len(), inputs.len());
    for (i, item) in inputs.iter().enumerate() {
        let (ci, ei, off, _) = flat[i];
        let info = &infos[i];
        assert_eq!(info.file_seq, 0);
        assert_eq!(info.chunk_index, ci, "chunk lineage for record {i}");
        assert_eq!(
            info.chunk_event_index, ei,
            "in-chunk lineage for record {i}"
        );
        assert_eq!(info.file_offset, off, "offset lineage for record {i}");
        // Decoding at the recorded offset returns the same event.
        let (decoded, _) =
            dte_recfmt::decode_event(&fs::read(&s.path).expect("read")[off as usize..])
                .expect("decode at recorded offset");
        let expected = dte_recfmt::event::wire_from_feed(match item {
            FeedItem::Market(e) => e,
            other => panic!("control item in lineage stream: {other:?}"),
        })
        .expect("representable");
        assert_eq!(&decoded, &expected, "decoded event differs for record {i}");
    }
    // Chunks tile the stream: chunk_event_index is < that chunk's count.
    for (ci, ei, _, _) in &flat {
        assert!(*ei < s.chunks[*ci as usize].header.event_count as u64);
    }
    let _ = fs::remove_dir_all(&dir);
}

/// Control-plane decision (documented in the README): Disconnected /
/// Reconnected / Throttled write **no** wire record — they are counters
/// only; the returned `RecordInfo` is the next write position.
#[test]
fn control_plane_items_are_counters_only() {
    let dir = temp_dir("control-plane");
    let mut rec = open(&dir);
    let first = rec.record(&book(1, 2), NOW_NS).expect("record");
    rec.flush().expect("flush");
    let len_before = fs::metadata(&list_dte_files(&dir)[0]).expect("meta").len();

    rec.record(
        &FeedItem::Disconnected {
            reason: DisconnectReason::ConnectionLost,
        },
        NOW_NS,
    )
    .expect("record disconnect");
    rec.record(
        &FeedItem::Reconnected {
            needs_snapshot: true,
        },
        NOW_NS,
    )
    .expect("record reconnect");
    rec.record(
        &FeedItem::Throttled {
            retry_after_ms: 250,
        },
        NOW_NS,
    )
    .expect("record throttle");

    let q = *rec.quality();
    assert_eq!(
        (q.disconnects_seen, q.reconnects_seen, q.throttled_seen),
        (1, 1, 1)
    );
    assert_eq!(q.events_written, 1, "no wire record for control items");

    rec.flush().expect("flush");
    let len_after = fs::metadata(&list_dte_files(&dir)[0]).expect("meta").len();
    assert_eq!(
        len_before, len_after,
        "file bytes unchanged by control items"
    );

    // The next real record lands in a NEW chunk (the explicit flush above
    // sealed chunk 0), at a strictly higher offset.
    let second = rec.record(&book(2, 2), NOW_NS).expect("record");
    assert!(second.file_offset > first.file_offset);
    assert_eq!(second.chunk_index, first.chunk_index + 1);
    assert_eq!(second.chunk_event_index, 0);
    rec.close().expect("close");
    let s = verify_file(&list_dte_files(&dir)[0]);
    assert_eq!(s.total_events(), 2);
    let _ = fs::remove_dir_all(&dir);
}
