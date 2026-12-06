//! WAN wire messages between clusters: a sequence-numbered batch of records, and
//! an ack of the highest applied sequence. Records reuse the `record` framing.

use crate::record::{decode, encode_into, Decoded, WanRecord};

/// Maximum number of records accepted in a single WAN batch message.
pub const MAX_WAN_BATCH_RECORDS: usize = 100_000;
/// Maximum allowed serialized WAN record size (16 MiB).
pub const MAX_WAN_RECORD_BYTES: usize = crate::record::MAX_WAN_RECORD_BYTES;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WanMsg {
    Batch {
        up_to_seq: u64,
        records: Vec<WanRecord>,
    },
    Ack {
        up_to_seq: u64,
    },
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

pub fn encode_msg(m: &WanMsg) -> Vec<u8> {
    let mut b = Vec::new();
    match m {
        WanMsg::Batch { up_to_seq, records } => {
            b.push(0);
            b.extend_from_slice(&up_to_seq.to_le_bytes());
            let count = u32::try_from(records.len()).expect("WAN batch count exceeds u32");
            b.extend_from_slice(&count.to_le_bytes());
            for r in records {
                encode_into(&mut b, r); // self-delimiting (len-prefixed)
            }
        }
        WanMsg::Ack { up_to_seq } => {
            b.push(1);
            b.extend_from_slice(&up_to_seq.to_le_bytes());
        }
    }
    b
}

pub fn decode_msg(b: &[u8]) -> Option<WanMsg> {
    match *b.first()? {
        0 => {
            let up_to_seq = u64::from_le_bytes(b.get(1..9)?.try_into().ok()?);
            let n = u32::from_le_bytes(b.get(9..13)?.try_into().ok()?) as usize;
            if n > MAX_WAN_BATCH_RECORDS {
                return None;
            }
            let mut off = 13usize;
            // Minimum encoded record size is 37 bytes; cap preallocation by both
            // payload length and MAX_WAN_BATCH_RECORDS to prevent OOM.
            let max_possible = b.len().saturating_sub(off) / 25;
            if n > max_possible {
                return None;
            }
            let mut records = Vec::with_capacity(n);
            for _ in 0..n {
                match decode(b.get(off..)?) {
                    Decoded::Record { rec, consumed } => {
                        records.push(rec);
                        off = off.checked_add(consumed)?;
                    }
                    _ => return None,
                }
            }
            if off != b.len() {
                return None;
            }
            Some(WanMsg::Batch { up_to_seq, records })
        }
        1 => {
            if b.len() != 9 {
                return None;
            }
            Some(WanMsg::Ack {
                up_to_seq: u64::from_le_bytes(b.get(1..9)?.try_into().ok()?),
            })
        }
        _ => None,
    }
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
    }

    #[test]
    fn rejects_excessive_batch_count_without_oom() {
        let mut bad = vec![0u8];
        bad.extend_from_slice(&1u64.to_le_bytes());
        bad.extend_from_slice(&((MAX_WAN_BATCH_RECORDS as u32) + 1).to_le_bytes());
        assert!(decode_msg(&bad).is_none());

        // Even within MAX_WAN_BATCH_RECORDS, huge count on tiny buffer is rejected.
        let mut tiny = vec![0u8];
        tiny.extend_from_slice(&1u64.to_le_bytes());
        tiny.extend_from_slice(&50_000u32.to_le_bytes());
        assert!(decode_msg(&tiny).is_none());
    }
}
