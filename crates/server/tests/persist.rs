//! End-to-end persistence: mutations through a Store with a Persister sink flow
//! to the persistence thread, get fsync'd + snapshotted, and recover into a
//! fresh Store — including snapshot+truncation, SyncAck/SyncGate, snapshot
//! failure preservation, torn-tail truncation, and TTL/stamp recovery.

use server::events::EventBroker;
use server::persist_thread::{
    spawn_persistence, spawn_persistence_with_broker, Persister, SyncGate,
};
use std::fs::OpenOptions;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use store::Store;

fn tmpdir(name: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!("bonsai-persist-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn wait_until(mut cond: impl FnMut() -> bool, secs: u64) -> bool {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    cond()
}

#[test]
fn writes_persist_and_recover_across_a_snapshot() {
    let dir = tmpdir("recover");

    // Store with a persistence sink feeding the thread.
    let store = Arc::new(Store::new());
    let (persister, rx) = Persister::channel(65536);
    store.set_wal_sink(Arc::new(persister));
    // Small snapshot threshold so a snapshot + truncation fires mid-run.
    let _handle = spawn_persistence(dir.clone(), store.clone(), rx, 5, 4096);

    // 500 puts + a few removes.
    for i in 0..500 {
        store.put(
            "m",
            format!("k{i}").into_bytes(),
            format!("v{i}").into_bytes(),
        );
    }
    for i in [10, 20, 30] {
        store.remove("m", format!("k{i}").as_bytes());
    }

    // Wait until the persistence thread has produced a snapshot (truncation
    // fired) so we exercise the snapshot+tail recovery path.
    let dir2 = dir.clone();
    let snapped = wait_until(
        move || {
            std::fs::read_dir(&dir2)
                .map(|rd| {
                    rd.flatten()
                        .any(|e| e.file_name().to_string_lossy().starts_with("snapshot."))
                })
                .unwrap_or(false)
        },
        5,
    );
    assert!(snapped, "expected a snapshot to be written");
    // Give the thread a moment to fsync the final records.
    std::thread::sleep(Duration::from_millis(100));

    // Recover into a fresh store and verify.
    let recovered = Store::new();
    persistence::recover(&dir, &recovered).unwrap();
    for i in 0..500 {
        if [10, 20, 30].contains(&i) {
            assert_eq!(
                recovered.get("m", format!("k{i}").as_bytes()),
                None,
                "k{i} removed"
            );
        } else {
            assert_eq!(
                recovered.get("m", format!("k{i}").as_bytes()),
                Some(format!("v{i}").into_bytes()),
                "k{i} recovered"
            );
        }
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn sync_durability_defers_write_reply_until_fsync() {
    use protocol::fixed::{write_i32_le, write_i64_le};
    use protocol::frame::{write_message, Frame, UNFRAGMENTED};
    use protocol::primitives::{data_frame, string_frame};
    use server::handlers::{dispatch_bytes, Cfg, DispatchCtx};
    use server::membership::{Cluster, MemberInfo};

    let build_put = |map: &str, key: &[u8], val: &[u8], corr: i64| {
        let mut c = vec![0u8; 32]; // type@0, corr@4, part@12, thread@16, ttl@24
        write_i32_le(&mut c, 0, 65792); // MapPut
        write_i64_le(&mut c, 4, corr);
        write_message(&[
            Frame {
                flags: UNFRAGMENTED,
                content: c,
            },
            string_frame(map),
            data_frame(key),
            data_frame(val),
        ])
    };
    let build_get = |map: &str, key: &[u8], corr: i64| {
        let mut c = vec![0u8; 24];
        write_i32_le(&mut c, 0, 66048); // MapGet
        write_i64_le(&mut c, 4, corr);
        write_message(&[
            Frame {
                flags: UNFRAGMENTED,
                content: c,
            },
            string_frame(map),
            data_frame(key),
        ])
    };

    let dir = tmpdir("sync-ack");
    let store = Arc::new(Store::new());
    let broker = Arc::new(EventBroker::new((1, 1)));
    let (persister, rx) = Persister::sync_channel(1024);
    let persister = Arc::new(persister);
    store.set_wal_sink(persister.clone());
    // Large flush_ms (60s) proves the sync waiter triggers immediate group-commit
    // fsync rather than waiting on the async flush cadence.
    let _handle = spawn_persistence_with_broker(
        dir.clone(),
        store.clone(),
        rx,
        60_000,
        64 * 1024 * 1024,
        Some(broker.clone()),
    );

    let mut cfg = Cfg::single();
    cfg.sync_persister = Some(persister);
    let schemas = serialization::schema::SchemaService::new();
    let cluster = Cluster::new(
        vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 5801, 0)],
        0,
        1,
    );
    let executor = server::executor::ExecutorService::new();
    let txn = server::txn::TransactionService::new();
    let jet = jet::executor::JetService::new();
    let mut principal = Arc::new(security::Principal::anonymous_full());
    let ctx = DispatchCtx {
        store: &store,
        cfg: &cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cluster,
        replicator: None,
        executor: &executor,
        txn_service: &txn,
        jet_service: &jet,
    };

    // 1) MapPut under Durability::Sync must defer its reply (empty immediate `out`).
    let put_req = build_put("m", b"k1", b"durable-val", 7);
    let mut out = Vec::new();
    dispatch_bytes(&put_req, 42, &ctx, &mut principal, None, &mut out);
    assert!(
        out.is_empty(),
        "MapPut reply must be deferred until WAL fsync"
    );

    // 2) Wait for the persistence thread to fsync and deliver via EventBroker.
    let mut delivered = Vec::new();
    let ok = wait_until(
        || {
            delivered = broker.drain(42);
            !delivered.is_empty()
        },
        3,
    );
    assert!(ok, "deferred MapPut reply delivered after fsync");

    // 3) Immediately upon receiving the reply (no sleep!), recovering from disk
    //    into a fresh Store must already contain k1 -> durable-val.
    let recovered = Store::new();
    persistence::recover(&dir, &recovered).unwrap();
    assert_eq!(recovered.get("m", b"k1"), Some(b"durable-val".to_vec()));

    // 4) Read-only MapGet must reply immediately (not deferred).
    let get_req = build_get("m", b"k1", 8);
    let mut get_out = Vec::new();
    dispatch_bytes(&get_req, 42, &ctx, &mut principal, None, &mut get_out);
    assert!(!get_out.is_empty(), "MapGet replies immediately");
    assert!(
        broker.drain(42).is_empty(),
        "MapGet does not enqueue deferred reply"
    );

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn snapshot_failure_preserves_old_wal_for_full_recovery() {
    let dir = tmpdir("snap-fail");

    let store = Arc::new(Store::new());
    let (persister, rx) = Persister::channel(65536);
    store.set_wal_sink(Arc::new(persister));
    let _handle = spawn_persistence(dir.clone(), store.clone(), rx, 5, 2048);

    // Wait until `wal.1` is opened at generation 1 before placing the directory
    // blocker at `snapshot.2` (so `latest_generation` at startup is still 0).
    let dir1 = dir.clone();
    assert!(wait_until(move || dir1.join("wal.1").exists(), 3));
    std::fs::create_dir_all(dir.join("snapshot.2/blocker")).unwrap();

    // Write ~45 entries (~2.3 KiB > 2048) to trigger a single roll to wal.2 /
    // snapshot.2 (without triggering a second roll to wal.3 / snapshot.3).
    for i in 0..45 {
        store.put(
            "m",
            format!("k{i:03}").into_bytes(),
            format!("val-{i:04}").into_bytes(),
        );
    }

    // Wait for `wal.2` to be rolled (meaning snapshot.2 was attempted and failed).
    let dir2 = dir.clone();
    let rolled = wait_until(move || dir2.join("wal.2").exists(), 5);
    assert!(rolled, "WAL rolled to wal.2");
    std::thread::sleep(Duration::from_millis(80));

    // Write a few more entries into `wal.2` (well under 2048 bytes).
    for i in 45..55 {
        store.put(
            "m",
            format!("k{i:03}").into_bytes(),
            format!("val-{i:04}").into_bytes(),
        );
    }
    std::thread::sleep(Duration::from_millis(80));

    // `wal.1` MUST still exist because `snapshot.2` failed!
    assert!(
        dir.join("wal.1").exists(),
        "old WAL segment must NOT be deleted when snapshot fails"
    );

    let recovered = Store::new();
    persistence::recover(&dir, &recovered).unwrap();
    for i in 0..55 {
        assert_eq!(
            recovered.get("m", format!("k{i:03}").as_bytes()),
            Some(format!("val-{i:04}").into_bytes()),
            "key k{i:03} recovered after failed snapshot"
        );
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn sync_gate_waits_for_both_fsync_and_replication() {
    let dir = tmpdir("sync-gate");
    let store = Arc::new(Store::new());
    let broker = Arc::new(EventBroker::new((1, 1)));
    let (persister, rx) = Persister::sync_channel(1024);
    let persister = Arc::new(persister);
    store.set_wal_sink(persister.clone());
    let _handle = spawn_persistence_with_broker(
        dir.clone(),
        store.clone(),
        rx,
        60_000,
        64 * 1024 * 1024,
        Some(broker.clone()),
    );

    store.put("m", b"k".to_vec(), b"v".to_vec());
    let gate = SyncGate::new(2, 99, b"SYNC_REP_OK".to_vec(), b"SYNC_REP_ERR".to_vec());
    assert!(persister.defer_gate(gate.clone()));

    // Wait for persistence thread to complete its party (`fsync` done) — reply
    // must STILL be withheld until the replication party completes.
    let recovered = Store::new();
    let fsynced = wait_until(
        || {
            let tmp_s = Store::new();
            persistence::recover(&dir, &tmp_s).is_ok() && tmp_s.get("m", b"k").is_some()
        },
        3,
    );
    assert!(fsynced, "WAL fsync completed");
    assert!(
        broker.drain(99).is_empty(),
        "SyncGate must not deliver before second party completes"
    );

    gate.complete(true, None, Some(&broker));
    assert_eq!(broker.drain(99), vec![b"SYNC_REP_OK".to_vec()]);
    persistence::recover(&dir, &recovered).unwrap();
    assert_eq!(recovered.get("m", b"k"), Some(b"v".to_vec()));

    // Also verify defer_until_fsync_with_err succeeds end-to-end.
    store.put("m", b"k2".to_vec(), b"v2".to_vec());
    assert!(persister.defer_until_fsync_with_err(100, b"ACK2".to_vec(), b"ERR2".to_vec()));
    assert!(wait_until(
        || broker.drain(100) == vec![b"ACK2".to_vec()],
        3
    ));

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn torn_tail_ttl_and_clear_recover_end_to_end() {
    let dir = tmpdir("torn-ttl");
    let store = Arc::new(Store::new());
    let broker = Arc::new(EventBroker::new((1, 1)));
    let (persister, rx) = Persister::channel(1024);
    let persister = Arc::new(persister);
    store.set_wal_sink(persister.clone());
    let _handle = spawn_persistence_with_broker(
        dir.clone(),
        store.clone(),
        rx,
        60_000,
        64 * 1024 * 1024,
        Some(broker.clone()),
    );

    store.put("cleared", b"a".to_vec(), b"1".to_vec());
    store.clear("cleared");
    store.put_ttl("m", b"ttl_key".to_vec(), b"tv".to_vec(), 60_000);
    store.hll_add("hll", 0x9E37_79B9_7F4A_7C15);
    assert!(persister.defer_until_fsync(7, b"DONE".to_vec()));
    assert!(wait_until(|| !broker.drain(7).is_empty(), 3));

    // Append garbage torn tail to wal.1 to simulate a crash mid-write.
    let wal1 = dir.join("wal.1");
    let mut f = OpenOptions::new().append(true).open(&wal1).unwrap();
    use std::io::Write;
    f.write_all(&[0xFF, 0x00, 0x12, 0x34, 0x56]).unwrap();
    f.sync_all().unwrap();
    drop(f);

    let recovered = Store::new();
    persistence::recover(&dir, &recovered).unwrap();
    assert_eq!(recovered.get("cleared", b"a"), None);
    assert_eq!(recovered.get("m", b"ttl_key"), Some(b"tv".to_vec()));
    assert!(recovered.hll_estimate("hll") >= 1);

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn sync_full_ring_returns_io_exception_instead_of_silent_success() {
    use protocol::fixed::{write_i32_le, write_i64_le};
    use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
    use protocol::message::msg_type;
    use protocol::primitives::{data_frame, string_frame};
    use server::handlers::{dispatch_bytes, Cfg, DispatchCtx};
    use server::membership::{Cluster, MemberInfo};

    let build_put = |map: &str, key: &[u8], val: &[u8], corr: i64| {
        let mut c = vec![0u8; 32];
        write_i32_le(&mut c, 0, 65792); // MapPut
        write_i64_le(&mut c, 4, corr);
        write_message(&[
            Frame {
                flags: UNFRAGMENTED,
                content: c,
            },
            string_frame(map),
            data_frame(key),
            data_frame(val),
        ])
    };

    let store = Arc::new(Store::new());
    // Tiny capacity=2 ring with no consumer draining it so the 3rd write hits a full ring.
    let (persister, _rx) = Persister::sync_channel(2);
    let persister = Arc::new(persister);
    store.set_wal_sink(persister.clone());

    let mut cfg = Cfg::single();
    cfg.sync_persister = Some(persister.clone());
    let broker = Arc::new(EventBroker::new((1, 1)));
    let schemas = serialization::schema::SchemaService::new();
    let cluster = Cluster::new(
        vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 5801, 0)],
        0,
        1,
    );
    let executor = server::executor::ExecutorService::new();
    let txn = server::txn::TransactionService::new();
    let jet = jet::executor::JetService::new();
    let mut principal = Arc::new(security::Principal::anonymous_full());
    let ctx = DispatchCtx {
        store: &store,
        cfg: &cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cluster,
        replicator: None,
        executor: &executor,
        txn_service: &txn,
        jet_service: &jet,
    };

    // Pre-fill the 2-slot SPSC ring.
    store.put("m", b"fill1".to_vec(), b"v1".to_vec());
    store.put("m", b"fill2".to_vec(), b"v2".to_vec());

    let put_req = build_put("m", b"overflow", b"val", 77);
    let mut out = Vec::new();
    dispatch_bytes(&put_req, 55, &ctx, &mut principal, None, &mut out);

    assert_eq!(persister.dropped_records(), 1);
    assert!(
        !out.is_empty(),
        "full-ring sync write must return an error response immediately"
    );
    let (frames, _) = read_message(&out).expect("valid error message");
    assert_eq!(
        msg_type(&frames),
        0,
        "full-ring sync write must return Exception frame (type 0), not MapPut success"
    );
    assert!(
        out.windows(b"java.io.IOException".len())
            .any(|w| w == b"java.io.IOException"),
        "error response must carry java.io.IOException"
    );
}
