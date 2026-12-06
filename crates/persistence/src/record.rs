//! Structure-agnostic WAL record envelope.
//!
//! Frame: `[len: u32][crc32: u32][record_type: u16][payload: len-2 bytes]`.
//! `len` counts `record_type + payload`; `crc32` covers those same bytes so
//! recovery can detect a torn/corrupt tail from a crash mid-write.

/// Maximum allowed WAL record body size (64 MiB) to guard against OOM on
/// corrupt or adversarial length prefixes.
pub const MAX_WAL_RECORD_BYTES: usize = 64 * 1024 * 1024;

/// What kind of mutation a record carries. New variants are appended (the
/// numeric tag is the on-disk identity and must stay stable).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum RecordType {
    MapPut = 1,
    MapRemove = 2,
    /// Full post-mutation state of one non-map structure (queue/list/set/
    /// multimap/ringbuffer/pncounter/flake/hll). Replay installs it with HLC
    /// stamp ordering.
    AuxState = 3,
    MapClear = 4,
}

impl RecordType {
    pub fn from_u16(v: u16) -> Option<RecordType> {
        Some(match v {
            1 => RecordType::MapPut,
            2 => RecordType::MapRemove,
            3 => RecordType::AuxState,
            4 => RecordType::MapClear,
            _ => return None,
        })
    }
}

/// Result of decoding the next record from a byte stream.
#[derive(Debug)]
pub enum Decoded<'a> {
    /// A complete, CRC-valid record. `consumed` is the full frame length.
    Record {
        rtype: RecordType,
        payload: &'a [u8],
        consumed: usize,
    },
    /// Not enough bytes yet for a full frame — read more.
    NeedMore,
    /// A corrupt/torn frame (bad CRC, unknown type, or overrunning length): stop.
    Torn,
}

pub(crate) const HEADER: usize = 8; // len(4) + crc(4)

/// Append a framed record (`rtype` + `payload`) to `buf`, computing the CRC.
fn frame(buf: &mut Vec<u8>, rtype: RecordType, payload: &[u8]) {
    let body_len = 2usize
        .checked_add(payload.len())
        .expect("WAL record length overflow");
    assert!(
        body_len <= MAX_WAL_RECORD_BYTES,
        "WAL record body {body_len} exceeds MAX_WAL_RECORD_BYTES ({MAX_WAL_RECORD_BYTES})"
    );
    let body_len_u32 = u32::try_from(body_len).expect("WAL record exceeds u32");
    let start = buf.len();
    buf.extend_from_slice(&body_len_u32.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes()); // crc placeholder
    buf.extend_from_slice(&(rtype as u16).to_le_bytes());
    buf.extend_from_slice(payload);
    let crc = crc32fast::hash(&buf[start + HEADER..]); // over record_type + payload
    buf[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
}

/// Append a length-prefixed byte string.
fn put_bytes(buf: &mut Vec<u8>, b: &[u8]) {
    let len = u32::try_from(b.len()).expect("WAL field exceeds u32");
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(b);
}

/// Read a length-prefixed byte string at `off`; returns `(slice, next_off)`.
fn get_bytes(payload: &[u8], off: usize) -> Option<(&[u8], usize)> {
    let end = off.checked_add(4)?;
    let hdr = payload.get(off..end)?;
    let n = u32::from_le_bytes(hdr.try_into().ok()?) as usize;
    if n > MAX_WAL_RECORD_BYTES {
        return None;
    }
    let data_end = end.checked_add(n)?;
    let slice = payload.get(end..data_end)?;
    Some((slice, data_end))
}

/// Encode a `MapPut` record into `buf`. Payload: `stamp | ttl_ms | map | key | value`.
pub fn encode_map_put(
    buf: &mut Vec<u8>,
    stamp: u64,
    ttl_ms: u64,
    map: &str,
    key: &[u8],
    value: &[u8],
) {
    let mut p = Vec::with_capacity(16 + map.len() + key.len() + value.len() + 12);
    p.extend_from_slice(&stamp.to_le_bytes());
    p.extend_from_slice(&ttl_ms.to_le_bytes());
    put_bytes(&mut p, map.as_bytes());
    put_bytes(&mut p, key);
    put_bytes(&mut p, value);
    frame(buf, RecordType::MapPut, &p);
}

/// Encode a `MapRemove` record into `buf`. Payload: `stamp | map | key`.
pub fn encode_map_remove(buf: &mut Vec<u8>, stamp: u64, map: &str, key: &[u8]) {
    let mut p = Vec::with_capacity(8 + map.len() + key.len() + 8);
    p.extend_from_slice(&stamp.to_le_bytes());
    put_bytes(&mut p, map.as_bytes());
    put_bytes(&mut p, key);
    frame(buf, RecordType::MapRemove, &p);
}

/// Encode a `MapClear` record into `buf`. Payload: `stamp | map`.
pub fn encode_map_clear(buf: &mut Vec<u8>, stamp: u64, map: &str) {
    let mut p = Vec::with_capacity(8 + 4 + map.len());
    p.extend_from_slice(&stamp.to_le_bytes());
    put_bytes(&mut p, map.as_bytes());
    frame(buf, RecordType::MapClear, &p);
}

/// Encode an `AuxState` record: `stamp:u64 | kind:u8 | name | state`.
pub fn encode_aux_state(buf: &mut Vec<u8>, stamp: u64, kind: u8, name: &str, state: &[u8]) {
    let mut p = Vec::with_capacity(8 + 1 + name.len() + state.len() + 8);
    p.extend_from_slice(&stamp.to_le_bytes());
    p.push(kind);
    put_bytes(&mut p, name.as_bytes());
    put_bytes(&mut p, state);
    frame(buf, RecordType::AuxState, &p);
}

/// Decoded `MapPut` fields.
pub struct MapPut<'a> {
    pub stamp: u64,
    pub ttl_ms: u64,
    pub map: &'a str,
    pub key: &'a [u8],
    pub value: &'a [u8],
}

/// Decoded `MapRemove` fields.
pub struct MapRemove<'a> {
    pub stamp: u64,
    pub map: &'a str,
    pub key: &'a [u8],
}

/// Decoded `MapClear` fields.
pub struct MapClear<'a> {
    pub stamp: u64,
    pub map: &'a str,
}

/// Decoded `AuxState` fields.
pub struct AuxState<'a> {
    pub stamp: u64,
    pub kind: u8,
    pub name: &'a str,
    pub state: &'a [u8],
}

pub fn parse_aux_state(payload: &[u8]) -> Option<AuxState<'_>> {
    if payload.len() < 9 {
        return None;
    }
    let stamp = u64::from_le_bytes(payload[0..8].try_into().ok()?);
    let kind = payload[8];
    let (name, o1) = get_bytes(payload, 9)?;
    let (state, o2) = get_bytes(payload, o1)?;
    if o2 != payload.len() {
        return None;
    }
    Some(AuxState {
        stamp,
        kind,
        name: std::str::from_utf8(name).ok()?,
        state,
    })
}

pub fn parse_map_put(payload: &[u8]) -> Option<MapPut<'_>> {
    if payload.len() < 16 {
        return None;
    }
    let stamp = u64::from_le_bytes(payload[0..8].try_into().ok()?);
    let ttl_ms = u64::from_le_bytes(payload[8..16].try_into().ok()?);
    let (map, o1) = get_bytes(payload, 16)?;
    let (key, o2) = get_bytes(payload, o1)?;
    let (value, o3) = get_bytes(payload, o2)?;
    if o3 != payload.len() {
        return None;
    }
    Some(MapPut {
        stamp,
        ttl_ms,
        map: std::str::from_utf8(map).ok()?,
        key,
        value,
    })
}

pub fn parse_map_remove(payload: &[u8]) -> Option<MapRemove<'_>> {
    if payload.len() < 8 {
        return None;
    }
    let stamp = u64::from_le_bytes(payload[0..8].try_into().ok()?);
    let (map, o1) = get_bytes(payload, 8)?;
    let (key, o2) = get_bytes(payload, o1)?;
    if o2 != payload.len() {
        return None;
    }
    Some(MapRemove {
        stamp,
        map: std::str::from_utf8(map).ok()?,
        key,
    })
}

pub fn parse_map_clear(payload: &[u8]) -> Option<MapClear<'_>> {
    if payload.len() < 8 {
        return None;
    }
    let stamp = u64::from_le_bytes(payload[0..8].try_into().ok()?);
    let (map, o1) = get_bytes(payload, 8)?;
    if o1 != payload.len() {
        return None;
    }
    Some(MapClear {
        stamp,
        map: std::str::from_utf8(map).ok()?,
    })
}

/// Decode the next record at the start of `bytes`.
pub fn decode_record(bytes: &[u8]) -> Decoded<'_> {
    if bytes.len() < HEADER {
        return Decoded::NeedMore;
    }
    let body_len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if !(2..=MAX_WAL_RECORD_BYTES).contains(&body_len) {
        return Decoded::Torn;
    }
    let Some(frame_len) = HEADER.checked_add(body_len) else {
        return Decoded::Torn;
    };
    if bytes.len() < frame_len {
        return Decoded::NeedMore;
    }
    let body = &bytes[HEADER..frame_len];
    if crc32fast::hash(body) != crc {
        return Decoded::Torn;
    }
    let rtype = match RecordType::from_u16(u16::from_le_bytes(body[0..2].try_into().unwrap())) {
        Some(t) => t,
        None => return Decoded::Torn,
    };
    Decoded::Record {
        rtype,
        payload: &body[2..],
        consumed: frame_len,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_put_roundtrip() {
        let mut buf = Vec::new();
        encode_map_put(&mut buf, 42, 1000, "orders", b"k1", b"value1");
        match decode_record(&buf) {
            Decoded::Record {
                rtype,
                payload,
                consumed,
            } => {
                assert_eq!(rtype, RecordType::MapPut);
                assert_eq!(consumed, buf.len());
                let mp = parse_map_put(payload).unwrap();
                assert_eq!(mp.stamp, 42);
                assert_eq!(mp.ttl_ms, 1000);
                assert_eq!(mp.map, "orders");
                assert_eq!(mp.key, b"k1");
                assert_eq!(mp.value, b"value1");
            }
            other => panic!("expected Record, got {other:?}"),
        }
    }

    #[test]
    fn map_remove_and_clear_roundtrip() {
        let mut buf = Vec::new();
        encode_map_remove(&mut buf, 7, "m", b"gone");
        encode_map_clear(&mut buf, 8, "m");
        let Decoded::Record {
            rtype,
            payload,
            consumed: c1,
        } = decode_record(&buf)
        else {
            panic!("expected MapRemove");
        };
        assert_eq!(rtype, RecordType::MapRemove);
        let mr = parse_map_remove(payload).unwrap();
        assert_eq!(mr.stamp, 7);
        assert_eq!(mr.map, "m");
        assert_eq!(mr.key, b"gone");

        let Decoded::Record {
            rtype: r2,
            payload: p2,
            consumed: c2,
        } = decode_record(&buf[c1..])
        else {
            panic!("expected MapClear");
        };
        assert_eq!(r2, RecordType::MapClear);
        assert_eq!(c1 + c2, buf.len());
        let mc = parse_map_clear(p2).unwrap();
        assert_eq!(mc.stamp, 8);
        assert_eq!(mc.map, "m");
    }

    #[test]
    fn aux_state_roundtrip_with_stamp() {
        let mut buf = Vec::new();
        encode_aux_state(&mut buf, 99, 8, "hll1", b"state-bytes");
        let Decoded::Record {
            rtype,
            payload,
            consumed,
        } = decode_record(&buf)
        else {
            panic!("expected AuxState");
        };
        assert_eq!(rtype, RecordType::AuxState);
        assert_eq!(consumed, buf.len());
        let a = parse_aux_state(payload).unwrap();
        assert_eq!(a.stamp, 99);
        assert_eq!(a.kind, 8);
        assert_eq!(a.name, "hll1");
        assert_eq!(a.state, b"state-bytes");
    }

    #[test]
    fn two_records_decode_sequentially() {
        let mut buf = Vec::new();
        encode_map_put(&mut buf, 1, 0, "m", b"a", b"1");
        encode_map_put(&mut buf, 2, 0, "m", b"b", b"2");
        let Decoded::Record { consumed: c1, .. } = decode_record(&buf) else {
            panic!("first record");
        };
        let Decoded::Record {
            payload, consumed, ..
        } = decode_record(&buf[c1..])
        else {
            panic!("second record");
        };
        assert_eq!(c1 + consumed, buf.len());
        assert_eq!(parse_map_put(payload).unwrap().key, b"b");
    }

    #[test]
    fn truncated_is_need_more() {
        let mut buf = Vec::new();
        encode_map_put(&mut buf, 1, 0, "m", b"k", b"v");
        buf.truncate(buf.len() - 3);
        assert!(matches!(decode_record(&buf), Decoded::NeedMore));
    }

    #[test]
    fn corrupt_payload_and_huge_len_are_torn() {
        let mut buf = Vec::new();
        encode_map_put(&mut buf, 1, 0, "m", b"k", b"v");
        let last = buf.len() - 1;
        buf[last] ^= 0xFF; // flip a payload byte -> CRC mismatch
        assert!(matches!(decode_record(&buf), Decoded::Torn));

        let mut huge = Vec::new();
        huge.extend_from_slice(&u32::MAX.to_le_bytes());
        huge.extend_from_slice(&0u32.to_le_bytes());
        assert!(matches!(decode_record(&huge), Decoded::Torn));
    }

    #[test]
    fn parse_rejects_oversize_or_truncated_fields() {
        // Huge inner length prefix inside payload.
        let mut bad = Vec::new();
        bad.extend_from_slice(&1u64.to_le_bytes());
        bad.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(parse_map_clear(&bad).is_none());
        assert!(parse_map_remove(&bad).is_none());
        assert!(parse_aux_state(&bad).is_none());
        bad.extend_from_slice(&0u64.to_le_bytes());
        assert!(parse_map_put(&bad).is_none());
    }
}
