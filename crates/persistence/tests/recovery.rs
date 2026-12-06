//! Crash-recovery acid tests: snapshot + WAL tail (puts, removes, clears,
//! TTLs, torn final record, and stale WAL vs newer snapshot stamp ordering).

use persistence::record::{encode_map_clear, encode_map_put, encode_map_remove};
use persistence::{recover, wal::WalSegment};
use std::path::PathBuf;
use store::Store;

fn tmpdir(name: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!("bonsai-recover-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
fn recovers_snapshot_plus_wal_tail_with_remove_and_torn() {
    let dir = tmpdir("acid");

    // Snapshot generation 5 holds k0..k4.
    let base = Store::new();
    for i in 0..5 {
        base.put(
            "m",
            format!("k{i}").into_bytes(),
            format!("v{i}").into_bytes(),
        );
    }
    persistence::snapshot::write_snapshot(&dir.join("snapshot.5"), &base).unwrap();

    // WAL generation 5 (after the snapshot): put k5..k9, then remove k2 with a higher stamp.
    let high = base.next_stamp();
    let mut seg = WalSegment::open(&dir.join("wal.5")).unwrap();
    let mut buf = Vec::new();
    for i in 5..10 {
        encode_map_put(
            &mut buf,
            high + i,
            0,
            "m",
            format!("k{i}").as_bytes(),
            format!("v{i}").as_bytes(),
        );
    }
    encode_map_remove(&mut buf, high + 100, "m", b"k2");
    seg.append(&buf).unwrap();
    // Append a torn (partial) final record to simulate a crash mid-write.
    let mut torn = Vec::new();
    encode_map_put(&mut torn, high + 300, 0, "m", b"k99", b"never");
    torn.truncate(torn.len() - 4);
    seg.append(&torn).unwrap();
    seg.fsync().unwrap();
    drop(seg);

    // Recover into a fresh store.
    let store = Store::new();
    recover(&dir, &store).unwrap();

    // k0,k1,k3,k4 from snapshot; k5..k9 from WAL; k2 removed; k99 torn -> absent.
    for i in [0, 1, 3, 4] {
        assert_eq!(
            store.get("m", format!("k{i}").as_bytes()),
            Some(format!("v{i}").into_bytes()),
            "snapshot key k{i}"
        );
    }
    for i in 5..10 {
        assert_eq!(
            store.get("m", format!("k{i}").as_bytes()),
            Some(format!("v{i}").into_bytes()),
            "WAL key k{i}"
        );
    }
    assert_eq!(store.get("m", b"k2"), None, "k2 removed by WAL");
    assert_eq!(store.get("m", b"k99"), None, "torn record dropped");

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn stale_wal_remove_clear_put_cannot_overwrite_newer_snapshot() {
    let dir = tmpdir("stale-wal");

    let base = Store::new();
    base.put("m", b"k1".to_vec(), b"newer-v1".to_vec());
    base.put("m", b"k2".to_vec(), b"newer-v2".to_vec());
    let snap_stamp = base.next_stamp();
    assert!(snap_stamp > 1000);
    persistence::snapshot::write_snapshot(&dir.join("snapshot.3"), &base).unwrap();

    // WAL segment 3 contains older stale operations (stamps 10..30 < snap_stamp).
    let mut seg = WalSegment::open(&dir.join("wal.3")).unwrap();
    let mut buf = Vec::new();
    encode_map_remove(&mut buf, 10, "m", b"k1");
    encode_map_clear(&mut buf, 20, "m");
    encode_map_put(&mut buf, 30, 0, "m", b"k2", b"stale-v2");
    // Plus a genuinely newer clear + put after snapshot.
    encode_map_put(&mut buf, snap_stamp + 100, 0, "m", b"k3", b"fresh-v3");
    seg.append(&buf).unwrap();
    seg.fsync().unwrap();
    drop(seg);

    let recovered = Store::new();
    recover(&dir, &recovered).unwrap();
    assert_eq!(recovered.get("m", b"k1"), Some(b"newer-v1".to_vec()));
    assert_eq!(recovered.get("m", b"k2"), Some(b"newer-v2".to_vec()));
    assert_eq!(recovered.get("m", b"k3"), Some(b"fresh-v3".to_vec()));

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn snapshot_preserves_remaining_ttl_and_drops_expired_entries() {
    let dir = tmpdir("ttl");

    let base = Store::new();
    base.put_ttl("m", b"live".to_vec(), b"v".to_vec(), 60_000);
    base.put_ttl("m", b"short".to_vec(), b"v".to_vec(), 40);
    persistence::snapshot::write_snapshot(&dir.join("snapshot.1"), &base).unwrap();

    // Wait past `short`'s 40ms TTL while "down".
    std::thread::sleep(std::time::Duration::from_millis(80));

    let recovered = Store::new();
    recover(&dir, &recovered).unwrap();
    assert_eq!(recovered.get("m", b"live"), Some(b"v".to_vec()));
    assert_eq!(
        recovered.get("m", b"short"),
        None,
        "entry expired while offline must not resurrect"
    );

    // Check remaining TTL on `live` was preserved (< 60_000ms and > 0).
    let entries = recovered.all_entries_with_ttl();
    let (_, _, _, ttl, _) = entries
        .into_iter()
        .find(|(_, k, _, _, _)| k == b"live")
        .unwrap();
    assert!(ttl > 0 && ttl <= 60_000, "ttl={ttl}");

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn missing_dir_is_ok() {
    let store = Store::new();
    recover(std::path::Path::new("/nonexistent/bonsai/xyz"), &store).unwrap();
    assert_eq!(store.size("m"), 0);
}
