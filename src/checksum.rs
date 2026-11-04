//! CRC32C (Castagnoli), the iSCSI checksum of RFC 3720, section 12.1, and
//! CRC-32/ISO-HDLC, the HDLC frame check of ISO/IEC 13239 also used by
//! Ethernet and zlib, computed with the slicing-by-8 table method.
//!
//! Two checks over the same bytes are independent only under different
//! polynomials: a CRC with another start value or suffix misses exactly the
//! same errors.

use std::sync::LazyLock;

type Tables = [[u32; 256]; 8];

/// Reflected Castagnoli polynomial (RFC 3720, appendix B.4).
static CASTAGNOLI: LazyLock<Tables> = LazyLock::new(|| build_tables(0x82F6_3B78));
/// Reflected ISO/IEC 13239 polynomial.
static ISO_HDLC: LazyLock<Tables> = LazyLock::new(|| build_tables(0xEDB8_8320));

fn build_tables(poly: u32) -> Tables {
    let mut tables = [[0; 256]; 8];
    let [first, rest @ ..] = &mut tables;
    for (byte, entry) in (0u32..).zip(first.iter_mut()) {
        *entry = (0..8).fold(byte, |crc, _| {
            if crc & 1 == 1 {
                (crc >> 1) ^ poly
            } else {
                crc >> 1
            }
        });
    }
    let mut prev = *first;
    for table in rest {
        for (entry, &p) in table.iter_mut().zip(&prev) {
            *entry = (p >> 8) ^ lookup(first, low_byte(p));
        }
        prev = *table;
    }
    tables
}

const fn low_byte(v: u32) -> u8 {
    let [b, ..] = v.to_le_bytes();
    b
}

fn lookup(table: &[u32; 256], i: u8) -> u32 {
    table.get(usize::from(i)).copied().unwrap_or(0)
}

/// Extends CRC32C `crc` (0 to start) over `data`.
pub(crate) fn update(crc: u32, data: &[u8]) -> u32 {
    extend(&CASTAGNOLI, crc, data)
}

/// Extends CRC-32/ISO-HDLC `crc` (0 to start) over `data`.
pub(crate) fn update_iso_hdlc(crc: u32, data: &[u8]) -> u32 {
    extend(&ISO_HDLC, crc, data)
}

fn extend(tables: &Tables, crc: u32, data: &[u8]) -> u32 {
    let [t0, t1, t2, t3, t4, t5, t6, t7] = tables;
    let mut crc = !crc;
    let (chunks, tail) = data.as_chunks::<8>();
    for &[b0, b1, b2, b3, b4, b5, b6, b7] in chunks {
        let [c0, c1, c2, c3] = crc.to_le_bytes();
        crc = lookup(t7, b0 ^ c0)
            ^ lookup(t6, b1 ^ c1)
            ^ lookup(t5, b2 ^ c2)
            ^ lookup(t4, b3 ^ c3)
            ^ lookup(t3, b4)
            ^ lookup(t2, b5)
            ^ lookup(t1, b6)
            ^ lookup(t0, b7);
    }
    for &b in tail {
        crc = (crc >> 8) ^ lookup(t0, low_byte(crc) ^ b);
    }
    !crc
}

pub(crate) fn crc32c(data: &[u8]) -> u32 {
    update(0, data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3720_vectors() {
        let ascending: Vec<u8> = (0..32).collect();
        let descending: Vec<u8> = (0..32).rev().collect();
        assert_eq!(crc32c(&[0; 32]), 0x8A91_36AA);
        assert_eq!(crc32c(&[0xFF; 32]), 0x62A8_AB43);
        assert_eq!(crc32c(&ascending), 0x46DD_794E);
        assert_eq!(crc32c(&descending), 0x113F_DB5C);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    /// The check value of the CRC catalogue's CRC-32/ISO-HDLC entry.
    #[test]
    fn iso_hdlc_check_value() {
        assert_eq!(update_iso_hdlc(0, b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn incremental_matches_one_shot() {
        let mut data = vec![0; rand::random_range(0..4096)];
        rand::fill(&mut data[..]);
        let split = rand::random_range(0..=data.len());
        let (a, b) = data.split_at(split);
        assert_eq!(update(update(0, a), b), crc32c(&data));
    }
}
