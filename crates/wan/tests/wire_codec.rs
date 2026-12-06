use wan::compress::{compress, decompress_bounded};
use wan::{
    decode_msg, decode_msg_with_hits, encode_batch_framed, encode_msg, encode_sync_batch_framed,
    WanMsg, WanOp, WanRecord, FLAG_COMPRESSED, FLAG_DELTA, FLAG_HITS, MAX_WAN_FRAME_BYTES,
};

#[test]
fn wire_compression_delta_sync_and_zip_bomb_protection() {
    let mut recs = Vec::new();
    let mut hits = Vec::new();
    for i in 0..40u64 {
        recs.push(WanRecord {
            op: if i % 5 == 4 {
                WanOp::Remove
            } else {
                WanOp::Put
            },
            stamp: 10_000 + i * 7,
            ttl_ms: if i % 2 == 0 { 30_000 } else { 0 },
            map: if i < 20 { "orders" } else { "users" }.into(),
            key: format!("key-{i:04}").into_bytes(),
            value: if i % 5 == 4 {
                Vec::new()
            } else {
                format!("repeated-payload-prefix-{i:04}-{}", "A".repeat(48)).into_bytes()
            },
        });
        hits.push((i as u32) * 3 + 1);
    }

    let (wire, raw_bytes) = encode_batch_framed(123, &recs, Some(&hits), true, true);
    assert_ne!(wire[0] & FLAG_COMPRESSED, 0);
    assert_ne!(wire[0] & FLAG_DELTA, 0);
    assert_ne!(wire[0] & FLAG_HITS, 0);
    assert!(wire.len() < raw_bytes);

    let dec = decode_msg_with_hits(&wire).unwrap();
    assert_eq!(
        dec.msg,
        WanMsg::Batch {
            up_to_seq: 123,
            records: recs.clone(),
        }
    );
    assert_eq!(dec.hits.as_deref(), Some(hits.as_slice()));

    // SyncBatch / SyncAck roundtrip
    let (sync_wire, _) = encode_sync_batch_framed(99, &recs, Some(&hits), true, true);
    let dec_sync = decode_msg_with_hits(&sync_wire).unwrap();
    assert_eq!(
        dec_sync.msg,
        WanMsg::SyncBatch {
            batch_id: 99,
            records: recs,
        }
    );
    assert_eq!(dec_sync.hits, Some(hits));

    let ack = WanMsg::SyncAck { batch_id: 99 };
    assert_eq!(decode_msg(&encode_msg(&ack)), Some(ack));

    // Zip-bomb: uncompressed_len > MAX_WAN_FRAME_BYTES rejected before alloc
    let payload = vec![b'B'; 128];
    let comp = compress(&payload);
    assert!(decompress_bounded(&comp, MAX_WAN_FRAME_BYTES + 1, MAX_WAN_FRAME_BYTES).is_none());

    let mut evil = vec![FLAG_COMPRESSED | 0x02];
    evil.extend_from_slice(&1u64.to_le_bytes());
    evil.extend_from_slice(&((MAX_WAN_FRAME_BYTES as u32) + 1).to_le_bytes());
    evil.extend_from_slice(&comp);
    assert!(decode_msg_with_hits(&evil).is_none());
}
