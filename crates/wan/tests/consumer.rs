use std::sync::Arc;
use store::{Store, AUX_PNCOUNTER};
use wan::{apply_batch, WanConsumer, WanOp, WanRecord};

#[test]
fn applies_puts_and_removes_via_merge() {
    let s = Store::new();
    let stamp = s.next_stamp();
    apply_batch(
        &s,
        &[WanRecord {
            op: WanOp::Put,
            stamp,
            ttl_ms: 0,
            map: "m".into(),
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        }],
    );
    assert_eq!(s.get("m", b"k"), Some(b"v".to_vec()));

    // A lower-stamped put loses the merge (HLC); a remove at a higher stamp wins.
    apply_batch(
        &s,
        &[WanRecord {
            op: WanOp::Put,
            stamp: 1,
            ttl_ms: 0,
            map: "m".into(),
            key: b"k".to_vec(),
            value: b"OLD".to_vec(),
        }],
    );
    assert_eq!(
        s.get("m", b"k"),
        Some(b"v".to_vec()),
        "stale put ignored by merge"
    );

    let del_stamp = s.next_stamp();
    apply_batch(
        &s,
        &[WanRecord {
            op: WanOp::Remove,
            stamp: del_stamp,
            ttl_ms: 0,
            map: "m".into(),
            key: b"k".to_vec(),
            value: vec![],
        }],
    );
    assert_eq!(s.get("m", b"k"), None);

    // A stale put below the remove's tombstone stamp cannot resurrect the key.
    apply_batch(
        &s,
        &[WanRecord {
            op: WanOp::Put,
            stamp: del_stamp - 1,
            ttl_ms: 0,
            map: "m".into(),
            key: b"k".to_vec(),
            value: b"ZOMBIE".to_vec(),
        }],
    );
    assert_eq!(s.get("m", b"k"), None, "tombstone blocks stale put");
}

#[test]
fn consumer_enforces_aux_and_clear_hlc_stamps() {
    let s = Store::new();
    let mut consumer = WanConsumer::new();

    let src1 = Store::new();
    src1.pn_add("c", 10, false);
    let st10 = src1.serialize_aux(AUX_PNCOUNTER, "c");

    let src2 = Store::new();
    src2.pn_add("c", 99, false);
    let st99 = src2.serialize_aux(AUX_PNCOUNTER, "c");

    // Newer aux arrives first (stamp=200), then stale aux (stamp=100).
    consumer.apply_batch(
        &s,
        &[WanRecord {
            op: WanOp::Aux(AUX_PNCOUNTER),
            stamp: 200,
            ttl_ms: 0,
            map: "c".into(),
            key: vec![],
            value: st99,
        }],
    );
    consumer.apply_batch(
        &s,
        &[WanRecord {
            op: WanOp::Aux(AUX_PNCOUNTER),
            stamp: 100,
            ttl_ms: 0,
            map: "c".into(),
            key: vec![],
            value: st10,
        }],
    );
    assert_eq!(s.pn_get("c"), 99, "stale aux must not overwrite newer aux");

    // MapClear respects HLC stamps: preserves entries with stamp > clear_stamp.
    let s_arc = Arc::new(Store::new());
    let mut c2 = WanConsumer::new();
    c2.apply_batch(
        &s_arc,
        &[
            WanRecord {
                op: WanOp::Put,
                stamp: 50,
                ttl_ms: 0,
                map: "m".into(),
                key: b"old".to_vec(),
                value: b"1".to_vec(),
            },
            WanRecord {
                op: WanOp::Put,
                stamp: 300,
                ttl_ms: 0,
                map: "m".into(),
                key: b"new".to_vec(),
                value: b"2".to_vec(),
            },
            WanRecord {
                op: WanOp::MapClear,
                stamp: 150,
                ttl_ms: 0,
                map: "m".into(),
                key: vec![],
                value: vec![],
            },
        ],
    );
    assert_eq!(s_arc.get("m", b"old"), None);
    assert_eq!(s_arc.get("m", b"new"), Some(b"2".to_vec()));
}
