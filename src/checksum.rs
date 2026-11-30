//! CRC32C (Castagnoli), the iSCSI checksum of RFC 3720, section 12.1, and
//! CRC-32/ISO-HDLC, the HDLC frame check of ISO/IEC 13239 also used by
//! Ethernet and zlib.
//!
//! Two checks over the same bytes are independent only under different
//! polynomials: a CRC with another start value or suffix misses exactly the
//! same errors.

use crc_turbo_rs::{
    Crc,
    catalogue::{CRC_32_ISCSI, CRC_32_ISO_HDLC},
};

pub(crate) static CRC32C: Crc<u32> = Crc::new(&CRC_32_ISCSI);
pub(crate) static ISO_HDLC: Crc<u32> = Crc::new(&CRC_32_ISO_HDLC);

#[cfg(test)]
mod tests {
    use super::*;

    /// The file format depends on these exact algorithms: RFC 3720's CRC32C
    /// vectors, and the check value of the CRC catalogue's CRC-32/ISO-HDLC.
    #[test]
    fn standard_vectors() {
        let ascending: Vec<u8> = (0..32).collect();
        let descending: Vec<u8> = (0..32).rev().collect();
        assert_eq!(CRC32C.checksum(&[0; 32]), 0x8A91_36AA);
        assert_eq!(CRC32C.checksum(&[0xFF; 32]), 0x62A8_AB43);
        assert_eq!(CRC32C.checksum(&ascending), 0x46DD_794E);
        assert_eq!(CRC32C.checksum(&descending), 0x113F_DB5C);
        assert_eq!(CRC32C.checksum(b"123456789"), 0xE306_9283);
        assert_eq!(ISO_HDLC.checksum(b"123456789"), 0xCBF4_3926);
    }
}
