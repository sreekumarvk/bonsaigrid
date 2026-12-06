//! Phase B: all non-map data structures persist and recover — via WAL records
//! and via a snapshot, preserving HLC stamp ordering.

use persistence::record::encode_aux_state;
use persistence::{recover, wal::WalSegment};
use std::path::PathBuf;
use store::{
    Store, AUX_FLAKE, AUX_HLL, AUX_LIST, AUX_MULTIMAP, AUX_PNCOUNTER, AUX_QUEUE, AUX_RINGBUFFER,
    AUX_SET,
};

fn tmpdir(name: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!("bonsai-aux-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Populate one of each structure type.
fn populate(s: &Store) {
    s.queue_offer("q", b"q1".to_vec());
    s.queue_offer("q", b"q2".to_vec());
    s.list_add("l", b"l1".to_vec());
    s.list_add("l", b"l2".to_vec());
    s.set_add("s", b"s1".to_vec());
    s.set_add("s", b"s2".to_vec());
    s.mm_put("mm", b"k".to_vec(), b"v1".to_vec());
    s.mm_put("mm", b"k".to_vec(), b"v2".to_vec());
    s.rb_add("rb", b"r1".to_vec());
    s.pn_add("pn", 42, false);
    s.hll_add("hll", 0x9E37_79B9_7F4A_7C15);
    s.hll_add("hll", 0xBF58_476D_1CE4_E5B9);
    s.flake_batch("flake", 10);
}

fn assert_recovered(s: &Store) {
    assert_eq!(s.queue_size("q"), 2, "queue");
    assert_eq!(s.queue_peek("q"), Some(b"q1".to_vec()), "queue order");
    assert_eq!(s.list_size("l"), 2, "list");
    assert_eq!(s.list_get("l", 1), Some(b"l2".to_vec()), "list order");
    assert_eq!(s.set_size("s"), 2, "set");
    assert!(s.set_contains("s", b"s1"), "set member");
    assert_eq!(s.mm_get("mm", b"k").len(), 2, "multimap");
    assert_eq!(s.rb_size("rb"), 1, "ringbuffer");
    assert_eq!(s.pn_get("pn"), 42, "pncounter");
    assert!(s.hll_estimate("hll") >= 2, "hll");
    assert_eq!(s.flake_batch("flake", 1).0, 11, "flake sequence preserved");
}

#[test]
fn all_structures_recover_from_wal() {
    let dir = tmpdir("wal");
    let src = Store::new();
    populate(&src);
    let mut seg = WalSegment::open(&dir.join("wal.1")).unwrap();
    for (kind, name, state) in src.all_aux() {
        let mut buf = Vec::new();
        let stamp = src.next_stamp();
        encode_aux_state(&mut buf, stamp, kind, &name, &state);
        seg.append(&buf).unwrap();
    }
    seg.fsync().unwrap();
    drop(seg);

    let recovered = Store::new();
    recover(&dir, &recovered).unwrap();
    assert_recovered(&recovered);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn all_structures_recover_from_snapshot() {
    let dir = tmpdir("snap");
    let src = Store::new();
    populate(&src);
    persistence::snapshot::write_snapshot(&dir.join("snapshot.1"), &src).unwrap();

    let recovered = Store::new();
    recover(&dir, &recovered).unwrap();
    assert_recovered(&recovered);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn stale_wal_aux_does_not_overwrite_newer_snapshot_aux() {
    let dir = tmpdir("stale-aux");

    // Snapshot captures pn=42 with a higher HLC stamp.
    let stale_src = Store::new();
    stale_src.pn_add("pn", 7, false);
    let stale_state = stale_src.serialize_aux(AUX_PNCOUNTER, "pn");

    let snap_src = Store::new();
    snap_src.pn_add("pn", 42, false);
    // Advance snap_src's clock so snapshot stamp > 100.
    let snap_stamp = snap_src.next_stamp();
    assert!(snap_stamp > 100);
    persistence::snapshot::write_snapshot(&dir.join("snapshot.5"), &snap_src).unwrap();

    // WAL segment 5 has an older stale aux record (stamp = 100 < snap_stamp).
    let mut seg = WalSegment::open(&dir.join("wal.5")).unwrap();
    let mut buf = Vec::new();
    encode_aux_state(&mut buf, 100, AUX_PNCOUNTER, "pn", &stale_state);
    seg.append(&buf).unwrap();
    seg.fsync().unwrap();
    drop(seg);

    let recovered = Store::new();
    recover(&dir, &recovered).unwrap();
    assert_eq!(
        recovered.pn_get("pn"),
        42,
        "stale WAL aux must not overwrite newer snapshot aux"
    );
    std::fs::remove_dir_all(&dir).ok();
}

/// The kind constants are exposed so callers can reason about aux records.
#[test]
fn aux_kind_constants_distinct() {
    let all = [
        AUX_QUEUE,
        AUX_LIST,
        AUX_SET,
        AUX_MULTIMAP,
        AUX_RINGBUFFER,
        AUX_PNCOUNTER,
        AUX_FLAKE,
        AUX_HLL,
    ];
    let mut sorted = all.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), all.len(), "aux kinds must be distinct");
}
