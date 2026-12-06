use std::fs::OpenOptions;
use std::path::PathBuf;
use wan::{
    decode_msg, decode_msg_with_hits, WanEnvelope, WanMsg, WanOp, WanQueue, WanRecord,
    FLAG_COMPRESSED, FLAG_DELTA, FLAG_HITS,
};

fn tmp(name: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!("bonsai-wanq-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn rec(stamp: u64, k: &str) -> WanRecord {
    WanRecord {
        op: WanOp::Put,
        stamp,
        ttl_ms: 0,
        map: "m".into(),
        key: k.as_bytes().to_vec(),
        value: b"v".to_vec(),
    }
}

#[test]
fn append_ack_and_recover() {
    let dir = tmp("recover");
    {
        let mut q = WanQueue::open(&dir).unwrap();
        assert_eq!(q.append(&rec(1, "a")).unwrap(), 1);
        assert_eq!(q.append(&rec(2, "b")).unwrap(), 2);
        assert_eq!(q.append(&rec(3, "c")).unwrap(), 3);
        assert_eq!(q.unacked().len(), 3);
        q.ack(2).unwrap(); // remote confirmed through seq 2
        assert_eq!(q.acked(), 2);
        assert_eq!(
            q.unacked().iter().map(|(s, _)| *s).collect::<Vec<_>>(),
            vec![3]
        );
    }
    // Reopen: the cursor is durable, so only seq 3 is still unacked.
    let q = WanQueue::open(&dir).unwrap();
    assert_eq!(q.acked(), 2);
    let un = q.unacked();
    assert_eq!(un.len(), 1);
    assert_eq!(un[0].1.key, b"c");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn reports_when_over_the_byte_bound() {
    let dir = tmp("bound");
    let mut q = WanQueue::open(&dir).unwrap();
    assert!(!q.would_exceed(10_000));
    for i in 0..100 {
        q.append(&rec(i, "k")).unwrap();
    }
    assert!(q.would_exceed(10), "many records exceed a tiny bound");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn per_target_cursors_are_independent_and_durable() {
    let dir = tmp("pertarget");
    {
        let mut q = WanQueue::open(&dir).unwrap();
        for i in 1..=5 {
            q.append(&rec(i, "k")).unwrap();
        }
        // "fast" confirms everything; "slow" confirms nothing.
        q.ack_target("fast", 5).unwrap();
        assert_eq!(q.target_acked("fast"), 5);
        assert_eq!(q.target_acked("slow"), 0);
        assert!(
            q.unacked_for("fast").is_empty(),
            "fast has nothing to re-ship"
        );
        assert_eq!(q.unacked_for("slow").len(), 5, "slow still owes all 5");
    }
    // Per-target cursors survive reopen.
    let q = WanQueue::open(&dir).unwrap();
    assert_eq!(q.target_acked("fast"), 5);
    assert_eq!(q.target_acked("slow"), 0);
    assert_eq!(q.unacked_for("slow").len(), 5);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn reclaim_compacts_records_confirmed_by_all_targets() {
    let dir = tmp("reclaim");
    let targets = ["a".to_string(), "b".to_string()];
    {
        let mut q = WanQueue::open(&dir).unwrap();
        q.set_targets(&targets);
        for i in 1..=6 {
            q.append(&rec(i, "k")).unwrap();
        }
        // Only "a" has acked -> the reclaim floor is pinned at "b" (0).
        q.ack_target("a", 4).unwrap();
        assert_eq!(q.reclaim().unwrap(), 0, "a lagging target blocks reclaim");
        // Both confirm through 4 -> 1..=4 are reclaimable; 5,6 retained.
        q.ack_target("b", 4).unwrap();
        assert_eq!(q.reclaim().unwrap(), 4);
        assert_eq!(
            q.unacked_for("a")
                .iter()
                .map(|(s, _)| *s)
                .collect::<Vec<_>>(),
            vec![5, 6],
            "absolute seqs preserved across compaction"
        );
        q.ack_target("a", 6).unwrap();
        q.ack_target("b", 6).unwrap();
        assert_eq!(q.reclaim().unwrap(), 2);
        assert!(q.unacked_for("a").is_empty());
    }
    // Reopen: cursors + base survive; the compacted log replays with correct seqs,
    // and a new append continues the absolute sequence.
    let mut q = WanQueue::open(&dir).unwrap();
    q.set_targets(&targets);
    assert_eq!(q.target_acked("a"), 6);
    assert!(q.unacked_for("a").is_empty());
    assert_eq!(
        q.append(&rec(7, "k")).unwrap(),
        7,
        "seq continues past the reclaimed base"
    );
    assert_eq!(
        q.unacked_for("a")
            .iter()
            .map(|(s, _)| *s)
            .collect::<Vec<_>>(),
        vec![7]
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn open_truncates_torn_tail_before_further_appends() {
    let dir = tmp("torn-tail");
    {
        let mut q = WanQueue::open(&dir).unwrap();
        q.append(&rec(1, "k1")).unwrap();
        q.append(&rec(2, "k2")).unwrap();
    }
    let log_path = dir.join("records.log");
    let full = std::fs::metadata(&log_path).unwrap().len();
    let f = OpenOptions::new().write(true).open(&log_path).unwrap();
    f.set_len(full - 5).unwrap();
    drop(f);

    let mut q2 = WanQueue::open(&dir).unwrap();
    assert_eq!(q2.unacked().len(), 1);
    assert_eq!(q2.append(&rec(3, "k3")).unwrap(), 2);
    drop(q2);

    let q3 = WanQueue::open(&dir).unwrap();
    let keys: Vec<Vec<u8>> = q3.unacked().into_iter().map(|(_, r)| r.key).collect();
    assert_eq!(keys, vec![b"k1".to_vec(), b"k3".to_vec()]);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn set_targets_prunes_removed_and_drop_oldest_avoids_default_target() {
    let dir = tmp("drop-oldest");
    let targets = ["a".to_string(), "b".to_string()];
    let mut q = WanQueue::open(&dir).unwrap();
    q.set_targets(&targets);
    for i in 1..=10 {
        q.append(&rec(i, &format!("k{i}"))).unwrap();
    }
    let initial_bytes = q.bytes();
    // Drop oldest down to half the size.
    let dropped = q.drop_oldest_for_limit(initial_bytes / 2).unwrap();
    assert!(dropped >= 1);
    assert!(q.bytes() < initial_bytes / 2);
    // Default target "" was NOT added; min_acked reflects real targets.
    assert!(q.min_acked() >= dropped as u64);

    // Pruning removed target "b" unblocks reclaim when only "a" remains.
    q.ack_target("a", 10).unwrap();
    assert_eq!(q.reclaim().unwrap(), 0, "b still blocks reclaim");
    q.set_targets(&["a".to_string()]);
    assert!(q.reclaim().unwrap() > 0, "pruning b unblocks reclaim");
    assert_eq!(q.min_acked(), 10);

    // Zero-clone encode_batch_for works cleanly.
    q.append(&rec(11, "k11")).unwrap();
    let (up_to, wire) = q.encode_batch_for("a", 0, 8).unwrap();
    assert_eq!(up_to, 11);
    let WanMsg::Batch { up_to_seq, records } = decode_msg(&wire).unwrap() else {
        panic!("expected batch");
    };
    assert_eq!(up_to_seq, 11);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, b"k11");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn crash_during_reclaim_after_previous_full_reclaim_preserves_unacked_records() {
    let dir = tmp("reclaim-crash-empty-base");
    let targets = ["a".to_string()];
    {
        let mut q = WanQueue::open(&dir).unwrap();
        q.set_targets(&targets);
        let s1 = q.append(&rec(1, "k1")).unwrap();
        q.ack_target("a", s1).unwrap();
        // Full reclaim leaves base = (1, exp_len=0, exp_crc=0).
        assert_eq!(q.reclaim().unwrap(), 1);
        // Append unacked k2 into records.log.
        q.append(&rec(2, "k2")).unwrap();
    }
    // Simulate a crash right after creating an empty `records.tmp` during a later
    // reclaim (before writing remaining entries or updating `base`).
    std::fs::File::create(dir.join("records.tmp")).unwrap();

    let q2 = WanQueue::open(&dir).unwrap();
    let unacked = q2.unacked_for("a");
    assert_eq!(
        unacked.len(),
        1,
        "unacked record k2 must not be wiped by stale empty base metadata"
    );
    assert_eq!(unacked[0].1.key, b"k2");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn envelope_hits_survive_reopen_framed_encode_and_runtime_target_clear() {
    let dir = tmp("envelope-runtime");
    {
        let mut q = WanQueue::open(&dir).unwrap();
        assert!(q.add_target("t1:7801"));
        assert!(!q.add_target("t1:7801"));
        q.append_envelope(&WanEnvelope {
            rec: rec(1, "k1"),
            hits: 9,
        })
        .unwrap();
        q.append_envelope(&WanEnvelope {
            rec: rec(2, "k2"),
            hits: 25,
        })
        .unwrap();
    }

    let mut q = WanQueue::open(&dir).unwrap();
    assert_eq!(q.targets(), vec!["t1:7801".to_string()]);
    let (up_to, wire, raw) = q
        .encode_batch_framed_for("t1:7801", 0, 10, true, true, true)
        .unwrap();
    assert_eq!(up_to, 2);
    assert!(raw >= wire.len());
    assert_ne!(wire[0] & FLAG_DELTA, 0);
    assert_ne!(wire[0] & FLAG_HITS, 0);
    let decoded = decode_msg_with_hits(&wire).unwrap();
    assert_eq!(decoded.hits, Some(vec![9, 25]));
    if let WanMsg::Batch { records, .. } = decoded.msg {
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].key, b"k1");
        assert_eq!(records[1].key, b"k2");
    } else {
        panic!("expected Batch");
    }

    // Clear removes all pending records atomically
    q.clear().unwrap();
    assert!(q.is_empty());
    assert_eq!(q.target_lag("t1:7801"), 0);

    // Also verify FLAG_COMPRESSED activates on compressible records
    for i in 0..30u64 {
        q.append_envelope(&WanEnvelope {
            rec: WanRecord {
                op: WanOp::Put,
                stamp: 100 + i,
                ttl_ms: 0,
                map: "orders".into(),
                key: format!("k-{i:03}").into_bytes(),
                value: vec![b'X'; 128],
            },
            hits: (i as u32) + 1,
        })
        .unwrap();
    }
    let (_, cwire, craw) = q
        .encode_batch_framed_for("t1:7801", 0, 100, true, true, true)
        .unwrap();
    assert_ne!(cwire[0] & FLAG_COMPRESSED, 0);
    assert!(cwire.len() < craw);

    assert!(q.remove_target("t1:7801"));
    assert!(!q.remove_target("t1:7801"));
    assert!(q.targets().is_empty());
    std::fs::remove_dir_all(&dir).ok();
}
