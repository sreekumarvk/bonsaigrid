//! Little-endian fixed-size encoders, mirroring Hazelcast `FixedSizeTypesCodec`.

pub const UUID_SIZE: usize = 17; // 1 null-flag byte + 2 * i64

pub fn try_write_i32_le(buf: &mut [u8], pos: usize, v: i32) -> bool {
    let Some(end) = pos.checked_add(4) else {
        return false;
    };
    let Some(slot) = buf.get_mut(pos..end) else {
        return false;
    };
    slot.copy_from_slice(&v.to_le_bytes());
    true
}

pub fn try_read_i32_le(buf: &[u8], pos: usize) -> Option<i32> {
    let end = pos.checked_add(4)?;
    let slice = buf.get(pos..end)?;
    Some(i32::from_le_bytes(slice.try_into().ok()?))
}

pub fn try_write_i64_le(buf: &mut [u8], pos: usize, v: i64) -> bool {
    let Some(end) = pos.checked_add(8) else {
        return false;
    };
    let Some(slot) = buf.get_mut(pos..end) else {
        return false;
    };
    slot.copy_from_slice(&v.to_le_bytes());
    true
}

pub fn try_read_i64_le(buf: &[u8], pos: usize) -> Option<i64> {
    let end = pos.checked_add(8)?;
    let slice = buf.get(pos..end)?;
    Some(i64::from_le_bytes(slice.try_into().ok()?))
}

pub fn try_write_u16_le(buf: &mut [u8], pos: usize, v: u16) -> bool {
    let Some(end) = pos.checked_add(2) else {
        return false;
    };
    let Some(slot) = buf.get_mut(pos..end) else {
        return false;
    };
    slot.copy_from_slice(&v.to_le_bytes());
    true
}

pub fn try_read_u16_le(buf: &[u8], pos: usize) -> Option<u16> {
    let end = pos.checked_add(2)?;
    let slice = buf.get(pos..end)?;
    Some(u16::from_le_bytes(slice.try_into().ok()?))
}

pub fn try_write_uuid(buf: &mut [u8], pos: usize, uuid: Option<(i64, i64)>) -> bool {
    match uuid {
        None => {
            let Some(slot) = buf.get_mut(pos) else {
                return false;
            };
            *slot = 1;
            true
        }
        Some((msb, lsb)) => {
            let Some(end) = pos.checked_add(UUID_SIZE) else {
                return false;
            };
            if buf.len() < end {
                return false;
            }
            buf[pos] = 0;
            let Some(p1) = pos.checked_add(1) else {
                return false;
            };
            let Some(p2) = pos.checked_add(9) else {
                return false;
            };
            try_write_i64_le(buf, p1, msb) && try_write_i64_le(buf, p2, lsb)
        }
    }
}

pub fn try_read_uuid(buf: &[u8], pos: usize) -> Option<Option<(i64, i64)>> {
    let flag = *buf.get(pos)?;
    if flag == 1 {
        Some(None)
    } else {
        let p1 = pos.checked_add(1)?;
        let p2 = pos.checked_add(9)?;
        Some(Some((try_read_i64_le(buf, p1)?, try_read_i64_le(buf, p2)?)))
    }
}

pub fn write_i32_le(buf: &mut [u8], pos: usize, v: i32) {
    let _ = try_write_i32_le(buf, pos, v);
}
pub fn read_i32_le(buf: &[u8], pos: usize) -> i32 {
    try_read_i32_le(buf, pos).unwrap_or(0)
}
pub fn write_i64_le(buf: &mut [u8], pos: usize, v: i64) {
    let _ = try_write_i64_le(buf, pos, v);
}
pub fn read_i64_le(buf: &[u8], pos: usize) -> i64 {
    try_read_i64_le(buf, pos).unwrap_or(0)
}
pub fn write_u16_le(buf: &mut [u8], pos: usize, v: u16) {
    let _ = try_write_u16_le(buf, pos, v);
}
pub fn read_u16_le(buf: &[u8], pos: usize) -> u16 {
    try_read_u16_le(buf, pos).unwrap_or(0)
}

/// UUID layout: 1 null-flag byte, then most-significant i64, then least-significant i64.
pub fn write_uuid(buf: &mut [u8], pos: usize, uuid: Option<(i64, i64)>) {
    let _ = try_write_uuid(buf, pos, uuid);
}
pub fn read_uuid(buf: &[u8], pos: usize) -> Option<(i64, i64)> {
    try_read_uuid(buf, pos).flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn i32_roundtrip_is_little_endian() {
        let mut b = [0u8; 4];
        write_i32_le(&mut b, 0, 66048); // MapGet request type 0x010200
        assert_eq!(b, [0x00, 0x02, 0x01, 0x00]);
        assert_eq!(read_i32_le(&b, 0), 66048);
    }

    #[test]
    fn uuid_null_is_single_flag_byte() {
        let mut b = [0xFFu8; UUID_SIZE];
        write_uuid(&mut b, 0, None);
        assert_eq!(b[0], 1); // isNull = true
    }

    #[test]
    fn uuid_present_roundtrips() {
        let mut b = [0u8; UUID_SIZE];
        write_uuid(
            &mut b,
            0,
            Some((0x1122334455667788, 0x99AABBCCDDEEFF00u64 as i64)),
        );
        assert_eq!(b[0], 0); // isNull = false
        assert_eq!(
            read_uuid(&b, 0),
            Some((0x1122334455667788, 0x99AABBCCDDEEFF00u64 as i64))
        );
    }

    #[test]
    fn oob_fixed_reads_and_writes_do_not_panic() {
        let short = [1u8, 2];
        assert_eq!(try_read_i32_le(&short, 0), None);
        assert_eq!(try_read_i64_le(&short, 0), None);
        assert_eq!(try_read_u16_le(&short, 1), None);
        assert_eq!(try_read_i32_le(&short, usize::MAX - 1), None);
        assert_eq!(try_read_uuid(&[], 0), None);
        assert_eq!(try_read_uuid(&[0u8, 2], 0), None);
        assert_eq!(try_read_uuid(&[1u8, 2], 0), Some(None));
        assert_eq!(try_read_uuid(&[0u8; 4], 0), None);
        assert_eq!(read_i32_le(&short, 0), 0);
        assert_eq!(read_uuid(&short, 0), None);

        let mut mut_short = [0u8; 2];
        assert!(!try_write_i32_le(&mut mut_short, 0, 1));
        assert!(!try_write_i64_le(&mut mut_short, usize::MAX, 1));
        assert!(!try_write_uuid(&mut mut_short, 0, Some((1, 2))));
        write_i32_le(&mut mut_short, 0, 1);
    }
}
