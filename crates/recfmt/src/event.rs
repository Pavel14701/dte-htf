//! Event wire encoding — 44 B prefix + kind payload (`docs/recorder_design.md` D2/D3/D6).

use dte_core::book::Side;
use dte_core::events::{
    Aggressor, BookBatch, BookDelta, BookUpdate, FeedEvent, FixedVec, FundingSample, RefPrice,
    SnapshotKind, Trade, Ts, UpdateKind, MAX_UPDATES_PER_EVENT,
};
use dte_core::fixed::{Price, Qty};

use crate::{
    snapshot_bits, snapshot_from_bits, FLAG_LARGE_BATCH, SIDE_ASK, SIDE_BID, SNAPSHOT_BITS_MASK,
    UPDATE_KIND_ADD, UPDATE_KIND_SET,
};

/// Fixed prefix size of every wire event.
pub const EVENT_PREFIX_SIZE: usize = 44;
/// Packed size of one level-update record: side(1) + kind(1) + price(8) + qty(8).
pub const UPDATE_WIRE_SIZE: usize = 18;
/// Decode-time cap for `BookLarge` counts — a corrupted count must not
/// turn into an unbounded allocation (~19 MB at 18 B/update).
pub const MAX_LARGE_BATCH_DECODE: u32 = 1 << 20;

/// **Что пинит этот assert** (review-вопрос #2 — две разные вещи, не путать):
/// 1. `size_of::<WireEvent>()` — это **in-memory** размер энума (стоимость
///    move на hot path recorder'а), зеркало потолка `FeedEvent` ≤ 640 B.
///    Он НЕ описывает формат на диске.
/// 2. Wire-байтовый layout пинится **отдельно и точно**: константами
///    [`EVENT_PREFIX_SIZE`] = 44 и [`UPDATE_WIRE_SIZE`] = 18, длинами
///    payload в [`event_encoded_len`] и байт-уровневыми тестами
///    (`header_sizes_are_pinned`, bit-флипы). На диске — **byte stream**:
///    поля пишутся по одному через `to_le_bytes` / читаются
///    `from_le_bytes`, pad явный, ноль `#[repr(C)]`, ноль transmute —
///    байтово идентично на любом компиляторе/платформе.
const _: () = assert!(
    core::mem::size_of::<WireEvent>() <= 640,
    "in-memory WireEvent size regressed — shrink the inline window"
);

/// Wire event classes (`kind` byte).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum WireKind {
    /// Inline book delta.
    Book = 0,
    /// Large batch (snapshot / burst), `flags.bit2` set.
    BookLarge = 1,
    /// Public trade.
    Trade = 2,
    /// Reference/mark price sample.
    RefPrice = 3,
    /// Funding sample.
    Funding = 4,
    /// Inline sequence-gap marker (design D6).
    Gap = 5,
    /// Recorder-side backpressure marker (design R2): **we** dropped data
    /// (buffer overflow / shutdown race) — semantically distinct from Gap
    /// ("the venue skipped"), different diagnostics, never merged.
    Backpressure = 6,
}

impl WireKind {
    /// From the wire byte; `None` on unknown — corruption must surface.
    #[inline]
    pub fn from_byte(b: u8) -> Option<WireKind> {
        match b {
            0 => Some(WireKind::Book),
            1 => Some(WireKind::BookLarge),
            2 => Some(WireKind::Trade),
            3 => Some(WireKind::RefPrice),
            4 => Some(WireKind::Funding),
            5 => Some(WireKind::Gap),
            6 => Some(WireKind::Backpressure),
            _ => None,
        }
    }
}

/// One wire-encoded event — mirror of the in-memory model plus the
/// control-plane [`WireEvent::Gap`] marker (design D6: inline, never a
/// sidecar — replay must not be able to miss it).
///
/// `allow(large_enum_variant)`: mirrors `FeedEvent` — the inline payload
/// is the encode hot path; boxing it would allocate per tick.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WireEvent {
    /// Inline book delta (≤ [`MAX_UPDATES_PER_EVENT`] updates).
    Book(BookDelta),
    /// Large batch: Replace snapshot or burst (boxed slow path).
    BookLarge(Box<BookBatch>),
    /// Public trade.
    Trade(Trade),
    /// Reference/mark price sample.
    RefPrice(RefPrice),
    /// Funding sample.
    Funding(FundingSample),
    /// Sequence gap marker — the recorder writes it in-stream.
    /// Payload semantics (shared with `Backpressure`): `[from_seq, to_seq]`
    /// is the covered (missing) range **inclusive**; the next event on the
    /// stream must be `to_seq + 1` (the replay tracker advances exactly
    /// there).
    Gap {
        /// Timestamps of detection.
        ts: Ts,
        /// First missing sequence.
        from_seq: u64,
        /// Last missing sequence (next seen = `to_seq + 1`).
        to_seq: u64,
    },
    /// Recorder-side backpressure marker (design R2): the recorder dropped
    /// `dropped_count` events over the seq range [from_seq, to_seq] —
    /// written instead of the lost events, so a stream never contains a
    /// silent hole of our own making.
    Backpressure {
        /// Timestamps of detection.
        ts: Ts,
        /// How many events were dropped.
        dropped_count: u64,
        /// First dropped sequence.
        from_seq: u64,
        /// Last dropped sequence.
        to_seq: u64,
    },
}

/// Convert an in-memory [`FeedEvent`] into its wire representation.
/// `None` for non-representable inputs (none today; control-plane items
/// other than Gap are recorded through dedicated methods).
pub fn wire_from_feed(ev: &FeedEvent) -> Option<WireEvent> {
    Some(match ev {
        FeedEvent::Book(d) => WireEvent::Book(*d),
        FeedEvent::BookLarge(b) => WireEvent::BookLarge(b.clone()),
        FeedEvent::Trade(t) => WireEvent::Trade(*t),
        FeedEvent::RefPrice(r) => WireEvent::RefPrice(*r),
        FeedEvent::Funding(f) => WireEvent::Funding(*f),
    })
}

/// Why an encode was refused.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum EncodeError {
    /// Output buffer smaller than required.
    BufferTooSmall {
        /// Bytes required.
        need: usize,
        /// Bytes available.
        have: usize,
    },
    /// Inline delta carrying more updates than the inline window allows.
    InlineCountTooLarge(usize),
}

/// Why a decode was refused — every corruption class must surface here,
/// never as a silently wrong event (zero-loss pipeline, I.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// Input ended before a complete structure.
    UnexpectedEof {
        /// Bytes required.
        need: usize,
        /// Bytes available.
        have: usize,
    },
    /// File magic mismatch.
    BadMagic,
    /// Schema version this reader does not understand.
    UnsupportedSchema(u16),
    /// Endianness tag this reader does not understand.
    UnsupportedEndianness(u8),
    /// Unknown event `kind` byte.
    UnknownKind(u8),
    /// Unknown snapshot bits in `flags`.
    UnknownSnapshotBits(u8),
    /// Inline delta declares more updates than the wire allows (> 16).
    InlineCountTooLarge(u16),
    /// Large batch declares an unreasonably big count (alloc guard).
    CountTooLarge(u32),
    /// Unknown update-kind byte inside a batch.
    UnknownUpdateKind(u8),
    /// Unknown side byte inside a batch.
    UnknownSide(u8),
    /// Unknown aggressor byte in a trade.
    UnknownAggressor(u8),
    /// Invalid price/qty produced by a corrupted payload.
    InvalidValue,
    /// `flags.bit2` (large_batch) inconsistent with `kind`: inline event
    /// flagged large, or `BookLarge` without the flag, or non-book kind
    /// carrying any flags. Replay could not tell how to apply the event —
    /// refuse instead of guessing.
    InconsistentFlags(u8),
    /// `SnapshotKind::Replace` on an inline `Book` event: a Replace is a
    /// full-state payload and by design always rides `BookLarge` (full
    /// depth > inline window). A tiny legal book still encodes as
    /// BookLarge — ambiguity on the wire is worse than a bigger record.
    ReplaceOnInline,
}

/// Wire byte for a side.
#[inline]
fn side_wire(s: Side) -> u8 {
    match s {
        Side::Bid => SIDE_BID,
        Side::Ask => SIDE_ASK,
    }
}

/// Inverse of [`side_wire`].
#[inline]
fn side_from(b: u8) -> Result<Side, DecodeError> {
    match b {
        SIDE_BID => Ok(Side::Bid),
        SIDE_ASK => Ok(Side::Ask),
        _ => Err(DecodeError::UnknownSide(b)),
    }
}

/// Wire byte for an update kind.
#[inline]
fn kind_wire(k: UpdateKind) -> u8 {
    match k {
        UpdateKind::Set(_) => UPDATE_KIND_SET,
        UpdateKind::Add(_) => UPDATE_KIND_ADD,
    }
}

/// Rebuild an update from wire fields; price/qty validity is enforced —
/// a corrupted payload must not fabricate a `Price(0)` / negative qty.
#[inline]
fn update_from(
    side: Side,
    tag: u8,
    price_raw: i64,
    qty_raw: i64,
) -> Result<BookUpdate, DecodeError> {
    let qty = Qty::from_raw(qty_raw).map_err(|_| DecodeError::InvalidValue)?;
    let price = Price::from_raw(price_raw).map_err(|_| DecodeError::InvalidValue)?;
    Ok(match tag {
        UPDATE_KIND_SET => BookUpdate {
            side,
            price,
            kind: UpdateKind::Set(qty),
        },
        UPDATE_KIND_ADD => BookUpdate {
            side,
            price,
            kind: UpdateKind::Add(qty),
        },
        _ => return Err(DecodeError::UnknownUpdateKind(tag)),
    })
}

/// Total encoded size of one event (prefix + payload).
pub fn event_encoded_len(ev: &WireEvent) -> usize {
    let payload = match ev {
        WireEvent::Book(d) => 2 + d.updates.len() * UPDATE_WIRE_SIZE,
        WireEvent::BookLarge(b) => 4 + b.updates.len() * UPDATE_WIRE_SIZE,
        WireEvent::Trade(_) => 28,
        WireEvent::RefPrice(_) => 16,
        WireEvent::Funding(_) => 8,
        WireEvent::Gap { .. } => 16,
        WireEvent::Backpressure { .. } => 24,
    };
    EVENT_PREFIX_SIZE + payload
}

/// Encode one event into `out`; returns bytes written. Pure integer
/// function of the event — bit-identical across compilers/platforms.
pub fn encode_event(ev: &WireEvent, out: &mut [u8]) -> Result<usize, EncodeError> {
    let total = event_encoded_len(ev);
    if out.len() < total {
        return Err(EncodeError::BufferTooSmall {
            need: total,
            have: out.len(),
        });
    }
    let (kind_byte, flags, ts, seq, cross_seq) = match ev {
        WireEvent::Book(d) => {
            // Wire-contract consistency (see decode validation): inline
            // events never carry the large_batch flag; Replace never rides
            // inline (it is a full-state payload -> always BookLarge).
            debug_assert_eq!(
                snapshot_bits(d.snapshot) & FLAG_LARGE_BATCH,
                0,
                "snapshot bits must not overlap FLAG_LARGE_BATCH"
            );
            debug_assert_ne!(
                d.snapshot,
                SnapshotKind::Replace,
                "Replace on inline Book is rejected by the decoder - encode it as BookLarge"
            );
            (
                WireKind::Book as u8,
                snapshot_bits(d.snapshot),
                d.ts,
                d.seq,
                d.cross_seq,
            )
        }
        WireEvent::BookLarge(b) => (
            WireKind::BookLarge as u8,
            snapshot_bits(b.snapshot) | FLAG_LARGE_BATCH,
            b.ts,
            b.seq,
            b.cross_seq,
        ),
        WireEvent::Trade(t) => (WireKind::Trade as u8, 0, t.ts, 0, 0),
        WireEvent::RefPrice(r) => (WireKind::RefPrice as u8, 0, r.ts, 0, 0),
        WireEvent::Funding(f) => (WireKind::Funding as u8, 0, f.ts, 0, 0),
        WireEvent::Gap { ts, .. } => (WireKind::Gap as u8, 0, *ts, 0, 0),
        WireEvent::Backpressure { ts, .. } => (WireKind::Backpressure as u8, 0, *ts, 0, 0),
    };

    // Prefix (44 B): kind(1) flags(1) pad(2) ts(24) seq(8) cross(8)
    out[0] = kind_byte;
    out[1] = flags;
    out[2] = 0;
    out[3] = 0; // explicit pad — never compiler-chosen
    out[4..12].copy_from_slice(&ts.exchange_ms.to_le_bytes());
    out[12..20].copy_from_slice(&ts.push_ms.to_le_bytes());
    out[20..28].copy_from_slice(&ts.local_ns.to_le_bytes());
    out[28..36].copy_from_slice(&seq.to_le_bytes());
    out[36..44].copy_from_slice(&cross_seq.to_le_bytes());

    let mut off = EVENT_PREFIX_SIZE;
    match ev {
        WireEvent::Book(d) => {
            let count = d.updates.len();
            if count > MAX_UPDATES_PER_EVENT {
                return Err(EncodeError::InlineCountTooLarge(count));
            }
            out[off..off + 2].copy_from_slice(&(count as u16).to_le_bytes());
            off += 2;
            for u in d.updates.iter() {
                off = encode_update(u, out, off);
            }
        }
        WireEvent::BookLarge(b) => {
            let count = b.updates.len() as u32;
            out[off..off + 4].copy_from_slice(&count.to_le_bytes());
            off += 4;
            for u in b.updates.iter() {
                off = encode_update(u, out, off);
            }
        }
        WireEvent::Trade(t) => {
            out[off..off + 8].copy_from_slice(&t.trade_id.to_le_bytes());
            out[off + 8..off + 16].copy_from_slice(&t.price.raw().to_le_bytes());
            out[off + 16..off + 24].copy_from_slice(&t.qty.raw().to_le_bytes());
            out[off + 24] = match t.aggressor {
                None => 0,
                Some(Aggressor::Buy) => 1,
                Some(Aggressor::Sell) => 2,
            };
            out[off + 25] = 0;
            out[off + 26] = 0;
            out[off + 27] = 0; // explicit pad
            off += 28;
        }
        WireEvent::RefPrice(r) => {
            out[off..off + 8].copy_from_slice(&r.mark_raw.to_le_bytes());
            out[off + 8..off + 16].copy_from_slice(&r.index_raw.to_le_bytes());
            off += 16;
        }
        WireEvent::Funding(f) => {
            out[off..off + 8].copy_from_slice(&f.rate_e9.to_le_bytes());
            off += 8;
        }
        WireEvent::Gap {
            from_seq, to_seq, ..
        } => {
            out[off..off + 8].copy_from_slice(&from_seq.to_le_bytes());
            out[off + 8..off + 16].copy_from_slice(&to_seq.to_le_bytes());
            off += 16;
        }
        WireEvent::Backpressure {
            dropped_count,
            from_seq,
            to_seq,
            ..
        } => {
            out[off..off + 8].copy_from_slice(&dropped_count.to_le_bytes());
            out[off + 8..off + 16].copy_from_slice(&from_seq.to_le_bytes());
            out[off + 16..off + 24].copy_from_slice(&to_seq.to_le_bytes());
            off += 24;
        }
    }
    debug_assert_eq!(off, total);
    Ok(off)
}

/// Write one packed update record at `off`; returns the new offset.
#[inline]
fn encode_update(u: &BookUpdate, out: &mut [u8], off: usize) -> usize {
    out[off] = side_wire(u.side);
    out[off + 1] = kind_wire(u.kind);
    out[off + 2..off + 10].copy_from_slice(&u.price.raw().to_le_bytes());
    let qty = match u.kind {
        UpdateKind::Set(q) => q.raw(),
        UpdateKind::Add(q) => q.raw(),
    };
    out[off + 10..off + 18].copy_from_slice(&qty.to_le_bytes());
    off + UPDATE_WIRE_SIZE
}

/// Read and validate one packed update record at `off`.
#[inline]
fn read_update(buf: &[u8], off: usize) -> Result<(Side, u8, i64, i64), DecodeError> {
    let side = side_from(buf[off])?;
    let tag = buf[off + 1];
    let price_raw = i64::from_le_bytes(buf[off + 2..off + 10].try_into().expect("8 bytes"));
    let qty_raw = i64::from_le_bytes(buf[off + 10..off + 18].try_into().expect("8 bytes"));
    Ok((side, tag, price_raw, qty_raw))
}

/// Decode one event from the front of `buf`; returns `(event, bytes_consumed)`.
/// All counts are bound-checked — a corrupted stream must produce
/// `DecodeError`, never a wrong event or an unbounded allocation.
pub fn decode_event(buf: &[u8]) -> Result<(WireEvent, usize), DecodeError> {
    if buf.len() < EVENT_PREFIX_SIZE {
        return Err(DecodeError::UnexpectedEof {
            need: EVENT_PREFIX_SIZE,
            have: buf.len(),
        });
    }
    let kind_byte = buf[0];
    let flags = buf[1];
    let ts = Ts {
        exchange_ms: i64::from_le_bytes(buf[4..12].try_into().expect("8 bytes")),
        push_ms: i64::from_le_bytes(buf[12..20].try_into().expect("8 bytes")),
        local_ns: i64::from_le_bytes(buf[20..28].try_into().expect("8 bytes")),
    };
    let seq = u64::from_le_bytes(buf[28..36].try_into().expect("8 bytes"));
    let cross_seq = u64::from_le_bytes(buf[36..44].try_into().expect("8 bytes"));
    let snapshot = snapshot_from_bits(flags & SNAPSHOT_BITS_MASK)?;

    let kind = WireKind::from_byte(kind_byte).ok_or(DecodeError::UnknownKind(kind_byte))?;
    // Flags <-> kind consistency (design D2/D3/D4): every inconsistency is
    // a hard error — replay must never guess how to apply an event.
    let large_batch = flags & FLAG_LARGE_BATCH != 0;
    match kind {
        WireKind::Book => {
            if large_batch {
                return Err(DecodeError::InconsistentFlags(flags));
            }
            if snapshot == SnapshotKind::Replace {
                return Err(DecodeError::ReplaceOnInline);
            }
        }
        WireKind::BookLarge => {
            if !large_batch {
                return Err(DecodeError::InconsistentFlags(flags));
            }
        }
        // Non-book kinds carry no flags at all (any bit = corruption).
        _ => {
            if flags != 0 {
                return Err(DecodeError::InconsistentFlags(flags));
            }
        }
    }
    let mut off = EVENT_PREFIX_SIZE;

    let ev = match kind {
        WireKind::Book => {
            if buf.len() < off + 2 {
                return Err(DecodeError::UnexpectedEof {
                    need: off + 2,
                    have: buf.len(),
                });
            }
            let count = u16::from_le_bytes([buf[off], buf[off + 1]]) as usize;
            if count > MAX_UPDATES_PER_EVENT {
                return Err(DecodeError::InlineCountTooLarge(count as u16));
            }
            off += 2;
            let need = off + count * UPDATE_WIRE_SIZE;
            if buf.len() < need {
                return Err(DecodeError::UnexpectedEof {
                    need,
                    have: buf.len(),
                });
            }
            let mut updates: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
            for _ in 0..count {
                let (side, tag, price_raw, qty_raw) = read_update(buf, off)?;
                assert!(
                    updates.push(update_from(side, tag, price_raw, qty_raw)?),
                    "count <= inline window"
                );
                off += UPDATE_WIRE_SIZE;
            }
            WireEvent::Book(BookDelta {
                ts,
                seq,
                cross_seq,
                snapshot,
                updates,
            })
        }
        WireKind::BookLarge => {
            if buf.len() < off + 4 {
                return Err(DecodeError::UnexpectedEof {
                    need: off + 4,
                    have: buf.len(),
                });
            }
            let count = u32::from_le_bytes(buf[off..off + 4].try_into().expect("4 bytes"));
            if count > MAX_LARGE_BATCH_DECODE {
                return Err(DecodeError::CountTooLarge(count));
            }
            off += 4;
            let need = off + count as usize * UPDATE_WIRE_SIZE;
            if buf.len() < need {
                return Err(DecodeError::UnexpectedEof {
                    need,
                    have: buf.len(),
                });
            }
            let mut updates = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (side, tag, price_raw, qty_raw) = read_update(buf, off)?;
                updates.push(update_from(side, tag, price_raw, qty_raw)?);
                off += UPDATE_WIRE_SIZE;
            }
            WireEvent::BookLarge(Box::new(BookBatch {
                ts,
                seq,
                cross_seq,
                snapshot,
                updates: updates.into_boxed_slice(),
            }))
        }
        WireKind::Trade => {
            let need = off + 28;
            if buf.len() < need {
                return Err(DecodeError::UnexpectedEof {
                    need,
                    have: buf.len(),
                });
            }
            let trade_id = u64::from_le_bytes(buf[off..off + 8].try_into().expect("8 bytes"));
            let price_raw = i64::from_le_bytes(buf[off + 8..off + 16].try_into().expect("8 bytes"));
            let qty_raw = i64::from_le_bytes(buf[off + 16..off + 24].try_into().expect("8 bytes"));
            let aggressor = match buf[off + 24] {
                0 => None,
                1 => Some(Aggressor::Buy),
                2 => Some(Aggressor::Sell),
                other => return Err(DecodeError::UnknownAggressor(other)),
            };
            let price = Price::from_raw(price_raw).map_err(|_| DecodeError::InvalidValue)?;
            let qty = Qty::from_raw(qty_raw).map_err(|_| DecodeError::InvalidValue)?;
            off += 28;
            WireEvent::Trade(Trade {
                ts,
                trade_id,
                price,
                qty,
                aggressor,
            })
        }
        WireKind::RefPrice => {
            let need = off + 16;
            if buf.len() < need {
                return Err(DecodeError::UnexpectedEof {
                    need,
                    have: buf.len(),
                });
            }
            let mark_raw = i64::from_le_bytes(buf[off..off + 8].try_into().expect("8 bytes"));
            let index_raw = i64::from_le_bytes(buf[off + 8..off + 16].try_into().expect("8 bytes"));
            off += 16;
            WireEvent::RefPrice(RefPrice {
                ts,
                mark_raw,
                index_raw,
            })
        }
        WireKind::Funding => {
            let need = off + 8;
            if buf.len() < need {
                return Err(DecodeError::UnexpectedEof {
                    need,
                    have: buf.len(),
                });
            }
            let rate_e9 = i64::from_le_bytes(buf[off..off + 8].try_into().expect("8 bytes"));
            off += 8;
            WireEvent::Funding(FundingSample { ts, rate_e9 })
        }
        WireKind::Gap => {
            let need = off + 16;
            if buf.len() < need {
                return Err(DecodeError::UnexpectedEof {
                    need,
                    have: buf.len(),
                });
            }
            let from_seq = u64::from_le_bytes(buf[off..off + 8].try_into().expect("8 bytes"));
            let to_seq = u64::from_le_bytes(buf[off + 8..off + 16].try_into().expect("8 bytes"));
            off += 16;
            WireEvent::Gap {
                ts,
                from_seq,
                to_seq,
            }
        }
        WireKind::Backpressure => {
            let need = off + 24;
            if buf.len() < need {
                return Err(DecodeError::UnexpectedEof {
                    need,
                    have: buf.len(),
                });
            }
            let dropped_count = u64::from_le_bytes(buf[off..off + 8].try_into().expect("8 bytes"));
            let from_seq = u64::from_le_bytes(buf[off + 8..off + 16].try_into().expect("8 bytes"));
            let to_seq = u64::from_le_bytes(buf[off + 16..off + 24].try_into().expect("8 bytes"));
            off += 24;
            WireEvent::Backpressure {
                ts,
                dropped_count,
                from_seq,
                to_seq,
            }
        }
    };
    Ok((ev, off))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WireKind;
    use dte_core::events::SnapshotKind;

    /// Wire BYTE layout is pinned by constants — not by in-memory sizes
    /// (see the size-assert comment above). Changing any of these breaks
    /// recorded archives; this test must fail first, loudly.
    #[test]
    fn wire_layout_consts_pinned() {
        assert_eq!(EVENT_PREFIX_SIZE, 44);
        assert_eq!(UPDATE_WIRE_SIZE, 18);
        // Payload lengths per kind (prefix excluded).
        assert_eq!(
            event_encoded_len(&sample_events()[8]) - EVENT_PREFIX_SIZE,
            8
        ); // Funding
        assert_eq!(
            event_encoded_len(&sample_events()[9]) - EVENT_PREFIX_SIZE,
            16
        ); // Gap
        assert_eq!(
            event_encoded_len(&sample_events()[10]) - EVENT_PREFIX_SIZE,
            24
        ); // Backpressure
    }

    /// Deterministic mixed stream covering every kind, both snapshot kinds
    /// on large batches, all aggressor variants, delete/add/set paths.
    fn sample_events() -> Vec<WireEvent> {
        let ts = Ts {
            exchange_ms: 1_796_600_000_123,
            push_ms: 1_796_600_000_124,
            local_ns: 0,
        };
        let mk_updates = |n: usize, seed: u64| -> Vec<BookUpdate> {
            (0..n)
                .map(|i| {
                    let s = seed.wrapping_add(i as u64);
                    BookUpdate {
                        side: if s % 2 == 0 { Side::Bid } else { Side::Ask },
                        price: Price::from_raw(47_684_500 + (s % 12_800) as i64 - 6_400)
                            .expect("price > 0"),
                        kind: match s % 3 {
                            0 => UpdateKind::Set(Qty::ZERO),
                            1 => UpdateKind::Add(Qty::from_raw((s % 200) as i64).unwrap()),
                            _ => UpdateKind::Set(Qty::from_raw(1 + (s % 500) as i64).unwrap()),
                        },
                    }
                })
                .collect()
        };
        vec![
            WireEvent::Book(BookDelta {
                ts,
                seq: 1,
                cross_seq: 1,
                snapshot: SnapshotKind::None,
                updates: {
                    let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
                    for u in mk_updates(5, 10) {
                        assert!(v.push(u), "fits");
                    }
                    v
                },
            }),
            // Inline window boundary: exactly 16 updates.
            WireEvent::Book(BookDelta {
                ts,
                seq: 2,
                cross_seq: 2,
                snapshot: SnapshotKind::None,
                updates: {
                    let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
                    for u in mk_updates(MAX_UPDATES_PER_EVENT, 20) {
                        assert!(v.push(u), "fits");
                    }
                    v
                },
            }),
            // Replace snapshot as BookLarge (D4 + D3: large_batch flag).
            WireEvent::BookLarge(Box::new(BookBatch {
                ts,
                seq: 3,
                cross_seq: 3,
                snapshot: SnapshotKind::Replace,
                updates: mk_updates(400, 30).into_boxed_slice(),
            })),
            // Burst delta as BookLarge without snapshot semantics.
            WireEvent::BookLarge(Box::new(BookBatch {
                ts,
                seq: 4,
                cross_seq: 4,
                snapshot: SnapshotKind::None,
                updates: mk_updates(50, 40).into_boxed_slice(),
            })),
            WireEvent::Trade(Trade {
                ts,
                trade_id: 0xDEAD_BEEF_CAFE_F00D,
                price: Price::from_raw(47_684_501).unwrap(),
                qty: Qty::from_raw(1_000).unwrap(),
                aggressor: Some(Aggressor::Buy),
            }),
            WireEvent::Trade(Trade {
                ts,
                trade_id: 7,
                price: Price::from_raw(47_684_502).unwrap(),
                qty: Qty::from_raw(2_000).unwrap(),
                aggressor: Some(Aggressor::Sell),
            }),
            WireEvent::Trade(Trade {
                ts,
                trade_id: 8,
                price: Price::from_raw(47_684_503).unwrap(),
                qty: Qty::ZERO,
                aggressor: None,
            }),
            WireEvent::RefPrice(RefPrice {
                ts,
                mark_raw: 47_697_400,
                index_raw: 47_708_790,
            }),
            WireEvent::Funding(FundingSample {
                ts,
                rate_e9: 73_570,
            }),
            WireEvent::Gap {
                ts,
                from_seq: 4242,
                to_seq: 5000,
            },
            WireEvent::Backpressure {
                ts,
                dropped_count: 17,
                from_seq: 10_000,
                to_seq: 10_016,
            },
        ]
    }

    #[test]
    fn roundtrip_all_kinds_bit_identical() {
        for ev in sample_events() {
            let mut buf = vec![0u8; event_encoded_len(&ev)];
            let n = encode_event(&ev, &mut buf).expect("encode");
            assert_eq!(n, buf.len());
            let (decoded, consumed) = decode_event(&buf).expect("decode");
            assert_eq!(consumed, n);
            assert_eq!(&decoded, &ev, "decoded != original");
            // encode(decode(encode(x))) == encode(x) — bit-identical.
            let mut buf2 = vec![0u8; event_encoded_len(&decoded)];
            let n2 = encode_event(&decoded, &mut buf2).expect("re-encode");
            assert_eq!(n2, n);
            assert_eq!(buf[..n], buf2[..n2], "re-encoding is not bit-identical");
        }
    }

    #[test]
    fn kind_byte_and_large_batch_flag_distinguishable() {
        let events = sample_events();
        let mut buf = vec![0u8; event_encoded_len(&events[2])]; // BookLarge Replace
        encode_event(&events[2], &mut buf).unwrap();
        assert_eq!(buf[0], WireKind::BookLarge as u8);
        assert_eq!(buf[1] & FLAG_LARGE_BATCH, FLAG_LARGE_BATCH);
        assert_eq!(snapshot_bits(SnapshotKind::Replace), 2);
        // Inline event: no large flag.
        let mut buf = vec![0u8; event_encoded_len(&events[0])];
        encode_event(&events[0], &mut buf).unwrap();
        assert_eq!(buf[0], WireKind::Book as u8);
        assert_eq!(buf[1] & FLAG_LARGE_BATCH, 0);
    }

    #[test]
    fn corrupted_inputs_surface_as_errors() {
        let ev = sample_events().remove(0);
        let mut buf = vec![0u8; event_encoded_len(&ev)];
        encode_event(&ev, &mut buf).unwrap();
        // unknown kind
        let mut bad = buf.clone();
        bad[0] = 99;
        assert!(matches!(
            decode_event(&bad),
            Err(DecodeError::UnknownKind(99))
        ));
        // unknown snapshot bits
        let mut bad = buf.clone();
        bad[1] = (bad[1] & !SNAPSHOT_BITS_MASK) | 3;
        assert!(matches!(
            decode_event(&bad),
            Err(DecodeError::UnknownSnapshotBits(3))
        ));
        // truncated
        assert!(matches!(
            decode_event(&buf[..buf.len() - 1]),
            Err(DecodeError::UnexpectedEof { .. })
        ));
        // inline count overflow: declare 17 updates
        let mut bad = buf.clone();
        bad[EVENT_PREFIX_SIZE] = 17; // low byte of count
        assert!(matches!(
            decode_event(&bad),
            Err(DecodeError::InlineCountTooLarge(17))
        ));
        // corrupt side byte inside payload
        let mut bad = buf.clone();
        bad[EVENT_PREFIX_SIZE + 2] = 7;
        assert!(matches!(
            decode_event(&bad),
            Err(DecodeError::UnknownSide(7))
        ));
    }

    #[test]
    fn booklarge_count_guard_against_unbounded_alloc() {
        // Declared count beyond the decode cap must be refused BEFORE the
        // allocation (fuzz-safe: corrupted count → error, not 19 MB Vec).
        let mut buf = vec![0u8; EVENT_PREFIX_SIZE + 4];
        buf[0] = WireKind::BookLarge as u8;
        buf[1] = FLAG_LARGE_BATCH; // consistent flags; count check fires next
        buf[EVENT_PREFIX_SIZE..EVENT_PREFIX_SIZE + 4]
            .copy_from_slice(&(MAX_LARGE_BATCH_DECODE + 1).to_le_bytes());
        // The cap is checked BEFORE Vec::with_capacity — 4 corrupt bytes
        // must not purchase a 19 MB allocation.
        assert!(matches!(
            decode_event(&buf),
            Err(DecodeError::CountTooLarge(_))
        ));
    }

    /// Acceptance #1 (reduced): 10⁶-event round-trip, bit-identical bytes
    /// and framing. Full 10⁶ on CI runs the same code path.
    #[test]
    fn roundtrip_one_million_events() {
        let ts = Ts {
            exchange_ms: 1_796_600_000_000,
            push_ms: 1_796_600_000_000,
            local_ns: 0,
        };
        let mut buf = vec![0u8; EVENT_PREFIX_SIZE + 2 + 16 * UPDATE_WIRE_SIZE];
        let mut consumed_total: u64 = 0;
        let mut encoded_total: u64 = 0;
        for i in 0..1_000_000u64 {
            let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
            let n = 1 + (i % MAX_UPDATES_PER_EVENT as u64) as usize;
            for k in 0..n {
                v.push(BookUpdate {
                    side: if (i + k as u64) % 2 == 0 {
                        Side::Bid
                    } else {
                        Side::Ask
                    },
                    price: Price::from_raw(47_684_500 + ((i + k as u64) % 12_800) as i64 - 6_400)
                        .unwrap(),
                    kind: UpdateKind::Set(
                        Qty::from_raw(1 + ((i + k as u64) % 500) as i64).unwrap(),
                    ),
                });
            }
            let ev = WireEvent::Book(BookDelta {
                ts,
                seq: i + 1,
                cross_seq: i + 1,
                snapshot: SnapshotKind::None,
                updates: v,
            });
            let n1 = encode_event(&ev, &mut buf).unwrap();
            let (decoded, c1) = decode_event(&buf).unwrap();
            assert_eq!(c1, n1);
            assert_eq!(decoded, ev);
            let mut buf2 = vec![0u8; n1];
            let n2 = encode_event(&decoded, &mut buf2).unwrap();
            assert_eq!(buf[..n1], buf2[..n2]);
            encoded_total += n1 as u64;
            consumed_total += c1 as u64;
        }
        assert_eq!(encoded_total, consumed_total);
    }

    #[test]
    fn flags_kind_consistency_enforced_on_decode() {
        let ts = Ts {
            exchange_ms: 1_796_600_000_000,
            push_ms: 0,
            local_ns: 0,
        };
        let mk_inline = |snapshot: SnapshotKind| -> Vec<u8> {
            let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
            assert!(v.push(BookUpdate {
                side: Side::Bid,
                price: Price::from_raw(100).unwrap(),
                kind: UpdateKind::Set(Qty::from_raw(1).unwrap()),
            }));
            let ev = WireEvent::Book(BookDelta {
                ts,
                seq: 1,
                cross_seq: 1,
                snapshot,
                updates: v,
            });
            let mut buf = vec![0u8; event_encoded_len(&ev)];
            encode_event(&ev, &mut buf).unwrap();
            buf
        };
        // (a) inline + large_batch flag -> inconsistent
        let mut bad = mk_inline(SnapshotKind::None);
        bad[1] |= FLAG_LARGE_BATCH;
        assert_eq!(
            decode_event(&bad).map(|(_, _)| ()),
            Err(DecodeError::InconsistentFlags(bad[1]))
        );
        // (b) inline + Replace bits -> ReplaceOnInline (tiny legal books
        // still encode as BookLarge; wire ambiguity is worse than size).
        // Craft the bytes: the encoder itself debug-asserts on Replace-
        // on-inline, so we encode a legal None and flip the bits.
        let mut bad = mk_inline(SnapshotKind::None);
        bad[1] = (bad[1] & !SNAPSHOT_BITS_MASK) | 2; // Replace bits
        assert_eq!(
            decode_event(&bad).map(|(_, _)| ()),
            Err(DecodeError::ReplaceOnInline)
        );
        // (c) BookLarge WITHOUT the large_batch flag -> inconsistent.
        // Craft by flipping the flag off in a valid BookLarge encoding.
        let batch = BookBatch {
            ts,
            seq: 1,
            cross_seq: 1,
            snapshot: SnapshotKind::None,
            updates: vec![BookUpdate {
                side: Side::Ask,
                price: Price::from_raw(200).unwrap(),
                kind: UpdateKind::Set(Qty::from_raw(2).unwrap()),
            }]
            .into_boxed_slice(),
        };
        let ev = WireEvent::BookLarge(Box::new(batch));
        let mut buf = vec![0u8; event_encoded_len(&ev)];
        encode_event(&ev, &mut buf).unwrap();
        buf[1] &= !FLAG_LARGE_BATCH;
        assert!(matches!(
            decode_event(&buf),
            Err(DecodeError::InconsistentFlags(_))
        ));
        // (d) non-book kind with ANY flag bit -> inconsistent.
        let ev = WireEvent::Funding(FundingSample { ts, rate_e9: 1 });
        let mut buf = vec![0u8; event_encoded_len(&ev)];
        encode_event(&ev, &mut buf).unwrap();
        buf[1] = FLAG_LARGE_BATCH | 1; // bit2 + snapshot bits — all illegal here
        assert!(matches!(
            decode_event(&buf),
            Err(DecodeError::InconsistentFlags(_))
        ));
    }

    /// Acceptance #15 groundwork: sequential pack/decode with accumulated
    /// offsets — exactly how the recorder assembles chunks and how `.idx`
    /// offsets are produced.
    #[test]
    fn sequential_pack_decode_with_offsets() {
        let ts = Ts {
            exchange_ms: 1_796_600_000_000,
            push_ms: 0,
            local_ns: 0,
        };
        let events: Vec<WireEvent> = (0..1_000u64)
            .map(|i| {
                let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
                let n = 1 + (i % 4) as usize;
                for k in 0..n {
                    assert!(v.push(BookUpdate {
                        side: if (i + k as u64) % 2 == 0 {
                            Side::Bid
                        } else {
                            Side::Ask
                        },
                        price: Price::from_raw(
                            47_684_500 + ((i + k as u64) % 12_800) as i64 - 6_400
                        )
                        .unwrap(),
                        kind: UpdateKind::Set(
                            Qty::from_raw(1 + ((i + k as u64) % 500) as i64).unwrap()
                        ),
                    }));
                }
                WireEvent::Book(BookDelta {
                    ts,
                    seq: i + 1,
                    cross_seq: i + 1,
                    snapshot: SnapshotKind::None,
                    updates: v,
                })
            })
            .collect();
        // Pack.
        let mut packed: Vec<u8> = Vec::new();
        let mut offsets: Vec<usize> = Vec::with_capacity(events.len());
        for ev in &events {
            offsets.push(packed.len());
            let mut buf = vec![0u8; event_encoded_len(ev)];
            let n = encode_event(ev, &mut buf).unwrap();
            packed.extend_from_slice(&buf[..n]);
        }
        // Decode from accumulated offsets: framing must be exact.
        for (i, ev) in events.iter().enumerate() {
            let (decoded, consumed) =
                decode_event(&packed[offsets[i]..]).expect("decode at offset");
            assert_eq!(&decoded, ev);
            assert_eq!(
                offsets[i] + consumed,
                offsets.get(i + 1).copied().unwrap_or(packed.len())
            );
        }
    }
}
