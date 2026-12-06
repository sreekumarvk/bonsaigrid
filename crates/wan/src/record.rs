//! `WanRecord` frame codec: `[len:u32][crc32:u32][op:u8][stamp:u64][ttl:u64]
//! [map][key][value]` (little-endian; each blob length-prefixed; CRC over
//! `op..value`; `len` counts crc+body). Mirrors the persistence WAL discipline.

/// Maximum allowed serialized WAN record size (16 MiB) to guard against OOM on
/// corrupt or adversarial length prefixes.
pub const MAX_WAN_RECORD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WanOp {
    Put,
    Remove,
    /// A full non-map structure state (`kind` = one of the store's `AUX_*`
    /// constants). For an aux record `map` carries the structure name, `value`
    /// the serialized state, and `key` is empty.
    Aux(u8),
    MapClear,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WanRecord {
    pub op: WanOp,
    pub stamp: u64,
    pub ttl_ms: u64,
    pub map: String,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WanEnvelope {
    pub rec: WanRecord,
    pub hits: u32,
}

impl From<WanRecord> for WanEnvelope {
    fn from(rec: WanRecord) -> Self {
        Self { rec, hits: 1 }
    }
}

pub enum Decoded {
    Record { rec: WanRecord, consumed: usize },
    NeedMore,
    Torn,
}

pub enum DecodedEnvelope {
    Envelope { env: WanEnvelope, consumed: usize },
    NeedMore,
    Torn,
}

fn put_blob(b: &mut Vec<u8>, x: &[u8]) {
    let len = u32::try_from(x.len()).expect("WAN blob exceeds u32");
    b.extend_from_slice(&len.to_le_bytes());
    b.extend_from_slice(x);
}

fn get_blob(b: &[u8], p: usize) -> Option<(&[u8], usize)> {
    let hdr_end = p.checked_add(4)?;
    let hdr = b.get(p..hdr_end)?;
    let n = u32::from_le_bytes(hdr.try_into().ok()?) as usize;
    if n > MAX_WAN_RECORD_BYTES {
        return None;
    }
    let data_end = hdr_end.checked_add(n)?;
    let s = b.get(hdr_end..data_end)?;
    Some((s, data_end))
}

pub fn encode_into(out: &mut Vec<u8>, rec: &WanRecord) {
    encode_record_inner(out, rec, None);
}

pub fn encode_envelope_into(out: &mut Vec<u8>, env: &WanEnvelope) {
    let hits = if env.rec.op == WanOp::Put {
        Some(env.hits)
    } else {
        None
    };
    encode_record_inner(out, &env.rec, hits);
}

fn encode_record_inner(out: &mut Vec<u8>, rec: &WanRecord, hits_opt: Option<u32>) {
    let mut body = Vec::with_capacity(34 + rec.map.len() + rec.key.len() + rec.value.len());
    match (rec.op, hits_opt) {
        (WanOp::Put, Some(_)) => body.push(5),
        (WanOp::Put, None) => body.push(1),
        (WanOp::Remove, _) => body.push(2),
        (WanOp::Aux(kind), _) => {
            body.push(3);
            body.push(kind);
        }
        (WanOp::MapClear, _) => body.push(4),
    }
    body.extend_from_slice(&rec.stamp.to_le_bytes());
    body.extend_from_slice(&rec.ttl_ms.to_le_bytes());
    put_blob(&mut body, rec.map.as_bytes());
    put_blob(&mut body, &rec.key);
    put_blob(&mut body, &rec.value);
    if let Some(hits) = hits_opt {
        body.extend_from_slice(&hits.to_le_bytes());
    }
    let total_len = body
        .len()
        .checked_add(4)
        .expect("WAN record length overflow");
    assert!(
        total_len <= MAX_WAN_RECORD_BYTES,
        "WAN record {total_len} exceeds MAX_WAN_RECORD_BYTES ({MAX_WAN_RECORD_BYTES})"
    );
    let crc = crc32fast::hash(&body);
    out.extend_from_slice(&(total_len as u32).to_le_bytes()); // crc + body
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&body);
}

pub fn encode(rec: &WanRecord) -> Vec<u8> {
    let mut out = Vec::with_capacity(38 + rec.map.len() + rec.key.len() + rec.value.len());
    encode_into(&mut out, rec);
    out
}

pub fn decode(bytes: &[u8]) -> Decoded {
    match decode_envelope(bytes) {
        DecodedEnvelope::Envelope { env, consumed } => Decoded::Record {
            rec: env.rec,
            consumed,
        },
        DecodedEnvelope::NeedMore => Decoded::NeedMore,
        DecodedEnvelope::Torn => Decoded::Torn,
    }
}

pub fn decode_envelope(bytes: &[u8]) -> DecodedEnvelope {
    if bytes.len() < 8 {
        return DecodedEnvelope::NeedMore;
    }
    let len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if !(4 + 17..=MAX_WAN_RECORD_BYTES).contains(&len) {
        return DecodedEnvelope::Torn;
    }
    let Some(end) = 4usize.checked_add(len) else {
        return DecodedEnvelope::Torn;
    };
    if bytes.len() < end {
        return DecodedEnvelope::NeedMore;
    }
    let body = &bytes[8..end];
    if crc32fast::hash(body) != crc {
        return DecodedEnvelope::Torn;
    }
    // op byte, then (aux only) a kind byte; `base` is where the fixed header starts.
    let (op, base, has_hits) = match body.first() {
        Some(1) => (WanOp::Put, 1, false),
        Some(2) => (WanOp::Remove, 1, false),
        Some(3) => match body.get(1) {
            Some(&kind) => (WanOp::Aux(kind), 2, false),
            None => return DecodedEnvelope::Torn,
        },
        Some(4) => (WanOp::MapClear, 1, false),
        Some(5) => (WanOp::Put, 1, true),
        _ => return DecodedEnvelope::Torn,
    };
    if body.len() < base + 16 {
        return DecodedEnvelope::Torn;
    }
    let stamp = u64::from_le_bytes(body[base..base + 8].try_into().unwrap());
    let ttl_ms = u64::from_le_bytes(body[base + 8..base + 16].try_into().unwrap());
    let Some((map, o1)) = get_blob(body, base + 16) else {
        return DecodedEnvelope::Torn;
    };
    let Some((key, o2)) = get_blob(body, o1) else {
        return DecodedEnvelope::Torn;
    };
    let Some((value, o3)) = get_blob(body, o2) else {
        return DecodedEnvelope::Torn;
    };
    let hits = if has_hits {
        let Some(h_end) = o3.checked_add(4) else {
            return DecodedEnvelope::Torn;
        };
        if h_end != body.len() {
            return DecodedEnvelope::Torn;
        }
        u32::from_le_bytes(body[o3..h_end].try_into().unwrap())
    } else {
        if o3 != body.len() {
            return DecodedEnvelope::Torn;
        }
        1
    };
    let Ok(map) = std::str::from_utf8(map) else {
        return DecodedEnvelope::Torn;
    };
    DecodedEnvelope::Envelope {
        env: WanEnvelope {
            rec: WanRecord {
                op,
                stamp,
                ttl_ms,
                map: map.to_string(),
                key: key.to_vec(),
                value: value.to_vec(),
            },
            hits,
        },
        consumed: end,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_roundtrips() {
        let rec = WanRecord {
            op: WanOp::Put,
            stamp: 42,
            ttl_ms: 1000,
            map: "m".into(),
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        };
        let bytes = encode(&rec);
        match decode(&bytes) {
            Decoded::Record { rec: got, consumed } => {
                assert_eq!(got, rec);
                assert_eq!(consumed, bytes.len());
            }
            _ => panic!("expected a decoded record"),
        }
    }

    #[test]
    fn aux_and_clear_roundtrip() {
        let rec = WanRecord {
            op: WanOp::Aux(7),
            stamp: 99,
            ttl_ms: 0,
            map: "myqueue".into(),
            key: Vec::new(),
            value: vec![1, 2, 3, 4],
        };
        let bytes = encode(&rec);
        match decode(&bytes) {
            Decoded::Record { rec: got, consumed } => {
                assert_eq!(got, rec);
                assert_eq!(got.op, WanOp::Aux(7));
                assert_eq!(consumed, bytes.len());
            }
            _ => panic!("expected a decoded aux record"),
        }

        let clear = WanRecord {
            op: WanOp::MapClear,
            stamp: 101,
            ttl_ms: 0,
            map: "m".into(),
            key: Vec::new(),
            value: Vec::new(),
        };
        let cbytes = encode(&clear);
        match decode(&cbytes) {
            Decoded::Record { rec: got, consumed } => {
                assert_eq!(got, clear);
                assert_eq!(consumed, cbytes.len());
            }
            _ => panic!("expected a decoded clear record"),
        }
    }

    #[test]
    fn short_buffer_needs_more_and_flip_or_oversize_is_torn() {
        let rec = WanRecord {
            op: WanOp::Remove,
            stamp: 7,
            ttl_ms: 0,
            map: "m".into(),
            key: b"k".to_vec(),
            value: Vec::new(),
        };
        let bytes = encode(&rec);
        assert!(matches!(decode(&bytes[..4]), Decoded::NeedMore));
        let mut bad = bytes.clone();
        *bad.last_mut().unwrap() ^= 0xFF;
        assert!(matches!(decode(&bad), Decoded::Torn));

        let mut huge = Vec::new();
        huge.extend_from_slice(&u32::MAX.to_le_bytes());
        huge.extend_from_slice(&0u32.to_le_bytes());
        assert!(matches!(decode(&huge), Decoded::Torn));
    }

    #[test]
    fn envelope_op5_roundtrips_hits_and_decodes_as_put() {
        let env = WanEnvelope {
            rec: WanRecord {
                op: WanOp::Put,
                stamp: 77,
                ttl_ms: 500,
                map: "m".into(),
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
            hits: 42,
        };
        let mut bytes = Vec::new();
        encode_envelope_into(&mut bytes, &env);
        assert_eq!(bytes[8], 5);
        match decode_envelope(&bytes) {
            DecodedEnvelope::Envelope { env: got, consumed } => {
                assert_eq!(got, env);
                assert_eq!(consumed, bytes.len());
            }
            _ => panic!("expected envelope"),
        }
        match decode(&bytes) {
            Decoded::Record { rec, consumed } => {
                assert_eq!(rec, env.rec);
                assert_eq!(consumed, bytes.len());
            }
            _ => panic!("expected record from decode()"),
        }
    }
}
