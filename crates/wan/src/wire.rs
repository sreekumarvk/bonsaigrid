//! WAN wire messages between clusters: sequence-numbered batches of records,
//! bootstrap full-state sync chunks, and acknowledgements. Supports optional
//! compact delta encoding (`FLAG_DELTA`), pure-Rust LZ77+RLE block compression
//! (`FLAG_COMPRESSED`), and per-record `hits` transport (`FLAG_HITS`).

use std::collections::HashMap;

use crate::compress;
use crate::record::{decode, encode_into, Decoded, WanOp, WanRecord};

/// Maximum number of records accepted in a single WAN batch message.
pub const MAX_WAN_BATCH_RECORDS: usize = 100_000;
/// Maximum allowed serialized WAN record size (16 MiB).
pub const MAX_WAN_RECORD_BYTES: usize = crate::record::MAX_WAN_RECORD_BYTES;
/// Maximum framed/uncompressed WAN message size (64 MiB) — zip-bomb bound.
pub const MAX_WAN_FRAME_BYTES: usize = 64 * 1024 * 1024;

pub const MSG_KIND_MASK: u8 = 0x03;
pub const FLAG_COMPRESSED: u8 = 0x80;
pub const FLAG_DELTA: u8 = 0x40;
pub const FLAG_HITS: u8 = 0x20;

const KNOWN_FLAGS_MASK: u8 = FLAG_COMPRESSED | FLAG_DELTA | FLAG_HITS;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WanMsg {
    Batch {
        up_to_seq: u64,
        records: Vec<WanRecord>,
    },
    Ack {
        up_to_seq: u64,
    },
    SyncBatch {
        batch_id: u64,
        records: Vec<WanRecord>,
    },
    SyncAck {
        batch_id: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedWanMsg {
    pub msg: WanMsg,
    pub hits: Option<Vec<u32>>,
}

fn write_varu64(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let mut byte = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if v == 0 {
            break;
        }
    }
}

fn read_varu64(buf: &[u8], off: &mut usize) -> Option<u64> {
    let mut val = 0u64;
    let mut shift = 0u32;
    for _ in 0..10 {
        let b = *buf.get(*off)?;
        *off += 1;
        val |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Some(val);
        }
        shift += 7;
    }
    None
}

fn write_zigzag_i64(out: &mut Vec<u8>, v: i64) {
    let encoded = ((v << 1) ^ (v >> 63)) as u64;
    write_varu64(out, encoded);
}

fn read_zigzag_i64(buf: &[u8], off: &mut usize) -> Option<i64> {
    let u = read_varu64(buf, off)?;
    Some(((u >> 1) as i64) ^ (-((u & 1) as i64)))
}

fn unframed_record_wire_bytes(r: &WanRecord) -> usize {
    // [len:4][crc:4][op:1(+1 aux)][stamp:8][ttl:8][map:4+len][key:4+len][val:4+len]
    let aux_extra = usize::from(matches!(r.op, WanOp::Aux(_)));
    37 + aux_extra + r.map.len() + r.key.len() + r.value.len()
}

pub fn encode_batch_refs(up_to_seq: u64, records: &[&WanRecord]) -> Vec<u8> {
    let mut b = Vec::with_capacity(13 + records.len() * 48);
    b.push(0);
    b.extend_from_slice(&up_to_seq.to_le_bytes());
    let count = u32::try_from(records.len()).expect("WAN batch count exceeds u32");
    b.extend_from_slice(&count.to_le_bytes());
    for r in records {
        encode_into(&mut b, r); // self-delimiting (len-prefixed)
    }
    b
}

pub fn encode_batch_framed(
    up_to_seq: u64,
    records: &[WanRecord],
    hits_opt: Option<&[u32]>,
    compress: bool,
    delta: bool,
) -> (Vec<u8>, usize) {
    let refs: Vec<&WanRecord> = records.iter().collect();
    encode_framed_inner(0x00, up_to_seq, &refs, hits_opt, compress, delta)
}

pub fn encode_batch_refs_framed(
    up_to_seq: u64,
    records: &[&WanRecord],
    hits_opt: Option<&[u32]>,
    compress: bool,
    delta: bool,
) -> (Vec<u8>, usize) {
    encode_framed_inner(0x00, up_to_seq, records, hits_opt, compress, delta)
}

pub fn encode_sync_batch_framed(
    batch_id: u64,
    records: &[WanRecord],
    hits_opt: Option<&[u32]>,
    compress: bool,
    delta: bool,
) -> (Vec<u8>, usize) {
    let refs: Vec<&WanRecord> = records.iter().collect();
    encode_framed_inner(0x02, batch_id, &refs, hits_opt, compress, delta)
}

fn encode_framed_inner(
    kind: u8,
    seq_or_id: u64,
    records: &[&WanRecord],
    hits_opt: Option<&[u32]>,
    compress: bool,
    delta: bool,
) -> (Vec<u8>, usize) {
    if let Some(hits) = hits_opt {
        assert_eq!(hits.len(), records.len(), "WAN hits length mismatch");
    }
    let count = u32::try_from(records.len()).expect("WAN batch count exceeds u32");
    let raw_uncompressed_bytes = 13
        + records
            .iter()
            .map(|r| unframed_record_wire_bytes(r))
            .sum::<usize>();

    let mut flags = 0u8;
    if hits_opt.is_some() {
        flags |= FLAG_HITS;
    }

    let mut body = Vec::new();
    if delta {
        flags |= FLAG_DELTA;
        encode_delta_body(&mut body, records, hits_opt);
    } else {
        body.reserve(4 + records.len() * 48);
        body.extend_from_slice(&count.to_le_bytes());
        for r in records {
            encode_into(&mut body, r);
        }
        if let Some(hits) = hits_opt {
            for &h in hits {
                write_varu64(&mut body, u64::from(h));
            }
        }
    }

    let raw_for_return = if delta {
        raw_uncompressed_bytes
    } else {
        9 + body.len()
    };

    if compress {
        let compressed = compress::compress(&body);
        if 4 + compressed.len() < body.len() && body.len() <= MAX_WAN_FRAME_BYTES {
            flags |= FLAG_COMPRESSED;
            let mut out = Vec::with_capacity(9 + 4 + compressed.len());
            out.push(flags | kind);
            out.extend_from_slice(&seq_or_id.to_le_bytes());
            out.extend_from_slice(&(body.len() as u32).to_le_bytes());
            out.extend_from_slice(&compressed);
            return (out, raw_for_return);
        }
    }

    let mut out = Vec::with_capacity(9 + body.len());
    out.push(flags | kind);
    out.extend_from_slice(&seq_or_id.to_le_bytes());
    out.extend_from_slice(&body);
    (out, raw_for_return)
}

fn encode_delta_body(body: &mut Vec<u8>, records: &[&WanRecord], hits_opt: Option<&[u32]>) {
    write_varu64(body, records.len() as u64);

    // Build deduplicated map-name dictionary
    let mut dict_map: HashMap<&str, usize> = HashMap::new();
    let mut dict: Vec<&str> = Vec::new();
    for r in records {
        if !dict_map.contains_key(r.map.as_str()) {
            let idx = dict.len();
            dict_map.insert(r.map.as_str(), idx);
            dict.push(r.map.as_str());
        }
    }
    write_varu64(body, dict.len() as u64);
    for m in &dict {
        write_varu64(body, m.len() as u64);
        body.extend_from_slice(m.as_bytes());
    }

    if records.is_empty() {
        return;
    }

    let base_stamp = records[0].stamp;
    body.extend_from_slice(&base_stamp.to_le_bytes());

    let mut prev_stamp = base_stamp;
    let mut prev_ttl = 0u64;
    let mut has_prev_ttl = false;

    for (idx, r) in records.iter().enumerate() {
        let op_code: u8 = match r.op {
            WanOp::Put => 0,
            WanOp::Remove => 1,
            WanOp::Aux(_) => 2,
            WanOp::MapClear => 3,
        };
        let has_ttl = r.ttl_ms != 0;
        let ttl_same = has_ttl && has_prev_ttl && r.ttl_ms == prev_ttl;
        let has_key = !r.key.is_empty();
        let has_val = !r.value.is_empty();
        let mut hdr = op_code;
        if has_ttl {
            hdr |= 0x08;
        }
        if ttl_same {
            hdr |= 0x10;
        }
        if has_key {
            hdr |= 0x20;
        }
        if has_val {
            hdr |= 0x40;
        }
        body.push(hdr);
        if let WanOp::Aux(kind) = r.op {
            body.push(kind);
        }
        let map_idx = dict_map[r.map.as_str()];
        write_varu64(body, map_idx as u64);

        let stamp_delta = r.stamp.wrapping_sub(prev_stamp) as i64;
        write_zigzag_i64(body, stamp_delta);
        prev_stamp = r.stamp;

        if has_ttl && !ttl_same {
            write_varu64(body, r.ttl_ms);
            prev_ttl = r.ttl_ms;
            has_prev_ttl = true;
        }
        if has_key {
            write_varu64(body, r.key.len() as u64);
            body.extend_from_slice(&r.key);
        }
        if has_val {
            write_varu64(body, r.value.len() as u64);
            body.extend_from_slice(&r.value);
        }
        if let Some(hits) = hits_opt {
            write_varu64(body, u64::from(hits[idx]));
        }
    }
}

pub fn encode_msg(m: &WanMsg) -> Vec<u8> {
    let mut b = Vec::new();
    match m {
        WanMsg::Batch { up_to_seq, records } => {
            b.push(0x00);
            b.extend_from_slice(&up_to_seq.to_le_bytes());
            let count = u32::try_from(records.len()).expect("WAN batch count exceeds u32");
            b.extend_from_slice(&count.to_le_bytes());
            for r in records {
                encode_into(&mut b, r); // self-delimiting (len-prefixed)
            }
        }
        WanMsg::Ack { up_to_seq } => {
            b.push(0x01);
            b.extend_from_slice(&up_to_seq.to_le_bytes());
        }
        WanMsg::SyncBatch { batch_id, records } => {
            b.push(0x02);
            b.extend_from_slice(&batch_id.to_le_bytes());
            let count = u32::try_from(records.len()).expect("WAN batch count exceeds u32");
            b.extend_from_slice(&count.to_le_bytes());
            for r in records {
                encode_into(&mut b, r);
            }
        }
        WanMsg::SyncAck { batch_id } => {
            b.push(0x03);
            b.extend_from_slice(&batch_id.to_le_bytes());
        }
    }
    b
}

pub fn decode_msg(b: &[u8]) -> Option<WanMsg> {
    decode_msg_with_hits(b).map(|d| d.msg)
}

pub fn decode_msg_with_hits(b: &[u8]) -> Option<DecodedWanMsg> {
    let byte0 = *b.first()?;
    let kind = byte0 & MSG_KIND_MASK;
    let flags = byte0 & !MSG_KIND_MASK;
    if (flags & !KNOWN_FLAGS_MASK) != 0 {
        return None;
    }

    match kind {
        0x01 => {
            if flags != 0 || b.len() != 9 {
                return None;
            }
            Some(DecodedWanMsg {
                msg: WanMsg::Ack {
                    up_to_seq: u64::from_le_bytes(b.get(1..9)?.try_into().ok()?),
                },
                hits: None,
            })
        }
        0x03 => {
            if flags != 0 || b.len() != 9 {
                return None;
            }
            Some(DecodedWanMsg {
                msg: WanMsg::SyncAck {
                    batch_id: u64::from_le_bytes(b.get(1..9)?.try_into().ok()?),
                },
                hits: None,
            })
        }
        0x00 | 0x02 => {
            let seq_or_id = u64::from_le_bytes(b.get(1..9)?.try_into().ok()?);
            let payload = b.get(9..)?;

            let decompressed_owned;
            let body = if (flags & FLAG_COMPRESSED) != 0 {
                let uncompressed_len =
                    u32::from_le_bytes(payload.get(0..4)?.try_into().ok()?) as usize;
                // Strict zip-bomb bound checked before allocating decompression buffer.
                if uncompressed_len > MAX_WAN_FRAME_BYTES {
                    return None;
                }
                decompressed_owned = compress::decompress_bounded(
                    payload.get(4..)?,
                    uncompressed_len,
                    MAX_WAN_FRAME_BYTES,
                )?;
                decompressed_owned.as_slice()
            } else {
                payload
            };

            let include_hits = (flags & FLAG_HITS) != 0;
            let (records, hits) = if (flags & FLAG_DELTA) != 0 {
                decode_delta_body(body, include_hits)?
            } else {
                decode_raw_body(body, include_hits)?
            };

            let msg = if kind == 0x00 {
                WanMsg::Batch {
                    up_to_seq: seq_or_id,
                    records,
                }
            } else {
                WanMsg::SyncBatch {
                    batch_id: seq_or_id,
                    records,
                }
            };
            Some(DecodedWanMsg { msg, hits })
        }
        _ => None,
    }
}

fn decode_raw_body(body: &[u8], include_hits: bool) -> Option<(Vec<WanRecord>, Option<Vec<u32>>)> {
    let n = u32::from_le_bytes(body.get(0..4)?.try_into().ok()?) as usize;
    if n > MAX_WAN_BATCH_RECORDS {
        return None;
    }
    let mut off = 4usize;
    // Minimum encoded record size is 25+ bytes; cap preallocation to prevent OOM.
    let max_possible = body.len().saturating_sub(off) / 25;
    if n > max_possible {
        return None;
    }
    let mut records = Vec::with_capacity(n);
    for _ in 0..n {
        match decode(body.get(off..)?) {
            Decoded::Record { rec, consumed } => {
                records.push(rec);
                off = off.checked_add(consumed)?;
            }
            _ => return None,
        }
    }
    let hits = if include_hits {
        let mut hs = Vec::with_capacity(n);
        for _ in 0..n {
            let h = read_varu64(body, &mut off)?;
            hs.push(u32::try_from(h).ok()?);
        }
        Some(hs)
    } else {
        None
    };
    if off != body.len() {
        return None;
    }
    Some((records, hits))
}

fn decode_delta_body(
    body: &[u8],
    include_hits: bool,
) -> Option<(Vec<WanRecord>, Option<Vec<u32>>)> {
    let mut off = 0usize;
    let n_u64 = read_varu64(body, &mut off)?;
    let n = usize::try_from(n_u64).ok()?;
    if n > MAX_WAN_BATCH_RECORDS {
        return None;
    }

    let dict_len = usize::try_from(read_varu64(body, &mut off)?).ok()?;
    if dict_len > MAX_WAN_BATCH_RECORDS || dict_len > body.len().saturating_sub(off) {
        return None;
    }
    let mut dict = Vec::with_capacity(dict_len);
    for _ in 0..dict_len {
        let mlen = usize::try_from(read_varu64(body, &mut off)?).ok()?;
        if mlen > MAX_WAN_RECORD_BYTES {
            return None;
        }
        let end = off.checked_add(mlen)?;
        let s = std::str::from_utf8(body.get(off..end)?).ok()?;
        dict.push(s.to_string());
        off = end;
    }

    if n == 0 {
        if off != body.len() {
            return None;
        }
        return Some((Vec::new(), include_hits.then(Vec::new)));
    }

    // Minimum delta record is 2+ bytes (hdr + map_idx + stamp_delta)
    if n > body.len().saturating_sub(off) / 2 {
        return None;
    }

    let base_stamp = u64::from_le_bytes(body.get(off..off.checked_add(8)?)?.try_into().ok()?);
    off += 8;

    let mut prev_stamp = base_stamp;
    let mut prev_ttl = 0u64;
    let mut has_prev_ttl = false;

    let mut records = Vec::with_capacity(n);
    let mut hits = if include_hits {
        Some(Vec::with_capacity(n))
    } else {
        None
    };

    for _ in 0..n {
        let hdr = *body.get(off)?;
        off += 1;
        let op = match hdr & 0x03 {
            0 => WanOp::Put,
            1 => WanOp::Remove,
            2 => {
                let kind = *body.get(off)?;
                off += 1;
                WanOp::Aux(kind)
            }
            3 => WanOp::MapClear,
            _ => return None,
        };
        let has_ttl = (hdr & 0x08) != 0;
        let ttl_same = (hdr & 0x10) != 0;
        let has_key = (hdr & 0x20) != 0;
        let has_val = (hdr & 0x40) != 0;

        let map_idx = usize::try_from(read_varu64(body, &mut off)?).ok()?;
        let map = dict.get(map_idx)?.clone();

        let stamp_delta = read_zigzag_i64(body, &mut off)?;
        let stamp = prev_stamp.wrapping_add(stamp_delta as u64);
        prev_stamp = stamp;

        let ttl_ms = if !has_ttl {
            if ttl_same {
                return None;
            }
            0
        } else if ttl_same {
            if !has_prev_ttl {
                return None;
            }
            prev_ttl
        } else {
            let t = read_varu64(body, &mut off)?;
            prev_ttl = t;
            has_prev_ttl = true;
            t
        };

        let key = if has_key {
            let klen = usize::try_from(read_varu64(body, &mut off)?).ok()?;
            if klen > MAX_WAN_RECORD_BYTES {
                return None;
            }
            let end = off.checked_add(klen)?;
            let k = body.get(off..end)?.to_vec();
            off = end;
            k
        } else {
            Vec::new()
        };

        let value = if has_val {
            let vlen = usize::try_from(read_varu64(body, &mut off)?).ok()?;
            if vlen > MAX_WAN_RECORD_BYTES {
                return None;
            }
            let end = off.checked_add(vlen)?;
            let v = body.get(off..end)?.to_vec();
            off = end;
            v
        } else {
            Vec::new()
        };

        if let Some(ref mut hs) = hits {
            let h = u32::try_from(read_varu64(body, &mut off)?).ok()?;
            hs.push(h);
        }

        records.push(WanRecord {
            op,
            stamp,
            ttl_ms,
            map,
            key,
            value,
        });
    }

    if off != body.len() {
        return None;
    }
    Some((records, hits))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WanOp, WanRecord};

    #[test]
    fn msg_roundtrip() {
        let batch = WanMsg::Batch {
            up_to_seq: 9,
            records: vec![
                WanRecord {
                    op: WanOp::Put,
                    stamp: 1,
                    ttl_ms: 0,
                    map: "m".into(),
                    key: b"a".to_vec(),
                    value: b"1".to_vec(),
                },
                WanRecord {
                    op: WanOp::Remove,
                    stamp: 2,
                    ttl_ms: 0,
                    map: "m".into(),
                    key: b"b".to_vec(),
                    value: vec![],
                },
                WanRecord {
                    op: WanOp::MapClear,
                    stamp: 3,
                    ttl_ms: 0,
                    map: "m".into(),
                    key: vec![],
                    value: vec![],
                },
            ],
        };
        assert_eq!(decode_msg(&encode_msg(&batch)).unwrap(), batch);
        let ack = WanMsg::Ack { up_to_seq: 9 };
        assert_eq!(decode_msg(&encode_msg(&ack)).unwrap(), ack);

        let sync_batch = WanMsg::SyncBatch {
            batch_id: 42,
            records: vec![WanRecord {
                op: WanOp::Aux(7),
                stamp: 100,
                ttl_ms: 0,
                map: "q".into(),
                key: vec![],
                value: vec![1, 2, 3],
            }],
        };
        assert_eq!(decode_msg(&encode_msg(&sync_batch)).unwrap(), sync_batch);
        let sync_ack = WanMsg::SyncAck { batch_id: 42 };
        assert_eq!(decode_msg(&encode_msg(&sync_ack)).unwrap(), sync_ack);
    }

    #[test]
    fn framed_compression_delta_and_hits_roundtrip() {
        let mut records = Vec::new();
        let mut hits = Vec::new();
        for i in 0..50u64 {
            records.push(WanRecord {
                op: WanOp::Put,
                stamp: 1_000_000 + i * 3,
                ttl_ms: 60_000,
                map: "shared-orders-map".into(),
                key: format!("order-key-{i:04}").into_bytes(),
                value: vec![b'V'; 64],
            });
            hits.push((i as u32) + 1);
        }

        for (compress, delta) in [(false, false), (true, false), (false, true), (true, true)] {
            let (wire, raw_len) = encode_batch_framed(50, &records, Some(&hits), compress, delta);
            if compress {
                assert_ne!(wire[0] & FLAG_COMPRESSED, 0);
                assert!(wire.len() < raw_len);
            }
            if delta {
                assert_ne!(wire[0] & FLAG_DELTA, 0);
            }
            assert_ne!(wire[0] & FLAG_HITS, 0);
            let dec = decode_msg_with_hits(&wire).expect("decodes framed batch");
            assert_eq!(
                dec.msg,
                WanMsg::Batch {
                    up_to_seq: 50,
                    records: records.clone(),
                }
            );
            assert_eq!(dec.hits.as_deref(), Some(hits.as_slice()));
        }

        let (sync_wire, _) = encode_sync_batch_framed(7, &records, Some(&hits), true, true);
        let dec_sync = decode_msg_with_hits(&sync_wire).unwrap();
        assert_eq!(
            dec_sync.msg,
            WanMsg::SyncBatch {
                batch_id: 7,
                records,
            }
        );
        assert_eq!(dec_sync.hits, Some(hits));
    }

    #[test]
    fn rejects_excessive_batch_count_and_zip_bomb_without_oom() {
        let mut bad = vec![0u8];
        bad.extend_from_slice(&1u64.to_le_bytes());
        bad.extend_from_slice(&((MAX_WAN_BATCH_RECORDS as u32) + 1).to_le_bytes());
        assert!(decode_msg(&bad).is_none());

        // Even within MAX_WAN_BATCH_RECORDS, huge count on tiny buffer is rejected.
        let mut tiny = vec![0u8];
        tiny.extend_from_slice(&1u64.to_le_bytes());
        tiny.extend_from_slice(&50_000u32.to_le_bytes());
        assert!(decode_msg(&tiny).is_none());

        // Zip-bomb: FLAG_COMPRESSED with uncompressed_len > MAX_WAN_FRAME_BYTES
        let mut bomb = vec![FLAG_COMPRESSED];
        bomb.extend_from_slice(&1u64.to_le_bytes());
        bomb.extend_from_slice(&((MAX_WAN_FRAME_BYTES as u32) + 1).to_le_bytes());
        bomb.extend_from_slice(&[0x00, 0x41]);
        assert!(decode_msg_with_hits(&bomb).is_none());
    }
}
