//! CRC32 (IEEE, poly `0xEDB88320`) — chunk integrity (`docs/recorder_design.md` D1).
//!
//! Table built in `const fn` (compile time, no lazy init), integer-only —
//! deterministic on every compiler/platform. Corruption detection gate:
//! any bit flip inside a chunk payload must be caught (acceptance #2).

const POLY: u32 = 0xEDB8_8320;

/// 256-entry lookup table, computed at compile time.
const TABLE: [u32; 256] = build_table();

const fn build_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { POLY ^ (c >> 1) } else { c >> 1 };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
}

/// CRC32 (IEEE) of `data`.
#[inline]
pub fn crc32(data: &[u8]) -> u32 {
    let mut c = 0xFFFF_FFFFu32;
    for &b in data {
        c = TABLE[((c ^ b as u32) & 0xFF) as usize] ^ (c >> 8);
    }
    c ^ 0xFFFF_FFFF
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vectors() {
        // Standard IEEE CRC32 check values.
        assert_eq!(crc32(b""), 0x0000_0000);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(
            crc32(b"The quick brown fox jumps over the lazy dog"),
            0x414F_A339
        );
    }

    #[test]
    fn detects_single_bit_flips() {
        let data: Vec<u8> = (0..4096u16).map(|i| (i % 251) as u8).collect();
        let base = crc32(&data);
        // Flip every bit of the first 64 bytes — all must be detected.
        for byte in 0..64usize {
            for bit in 0..8u32 {
                let mut d = data.clone();
                d[byte] ^= 1 << bit;
                assert_ne!(
                    crc32(&d),
                    base,
                    "bit flip undetected at byte {byte} bit {bit}"
                );
            }
        }
    }
}
