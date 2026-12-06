use super::cp_driver::{build_response, group_members, CpState, DEFAULT_GROUP};
use super::*;
use codecs::atomiclong::ADD_AND_GET_RESP;
use member::wire::Msg;
use protocol::fixed::{read_i32_le, read_i64_le};
use raft::atomiclong::AlOp;
use raft::cp::{al_command, CpGroup, CpReply};
use raft::{RaftLog, RaftNode};

// A single-node default CP group elects itself and commits immediately.
fn single_node_cp() -> CpState {
    let mut node = RaftNode::new(0, vec![0], RaftLog::new(), 1);
    node.set_heartbeat_period(2);
    CpState::new(CpGroup::new(node))
}

#[test]
fn build_response_patches_type_correlation_value() {
    // Response frame bytes: [len:4][flags:2][content]; content: type@0,
    // corr@4, backupAcks@12, value@13 → byte offsets 6, 10, 19.
    let bytes = build_response(ADD_AND_GET_RESP, ReplyKind::Long, &CpReply::Long(42), 99);
    assert_eq!(read_i32_le(&bytes, 6), ADD_AND_GET_RESP);
    assert_eq!(read_i64_le(&bytes, 10), 99); // correlation
    assert_eq!(read_i64_le(&bytes, 19), 42); // value
}

#[test]
fn cp_atomicref_set_then_get_returns_data() {
    use raft::atomicref::ArOp;
    let mut cp = single_node_cp();
    let mut outbox = Vec::new();
    for _ in 0..40 {
        cp.tick(&mut outbox);
    }
    // Set r = "hi".
    cp.submit(
        9,
        1,
        codecs::atomicref::SET_RESP,
        ReplyKind::Data,
        raft::cp::ar_command("r", &ArOp::Set(Some(b"hi".to_vec()))),
        &mut outbox,
    );
    for _ in 0..30 {
        cp.tick(&mut outbox);
        let _ = cp.drain_deliveries();
    }
    // Get r -> expect a Data response carrying "hi".
    cp.submit(
        9,
        2,
        codecs::atomicref::GET_RESP,
        ReplyKind::Data,
        raft::cp::ar_command("r", &ArOp::Get),
        &mut outbox,
    );
    let mut got = None;
    for _ in 0..40 {
        cp.tick(&mut outbox);
        for (_, bytes) in cp.drain_deliveries() {
            if read_i64_le(&bytes, 10) == 2 {
                got = Some(bytes);
            }
        }
        if got.is_some() {
            break;
        }
    }
    let bytes = got.expect("Get reply delivered");
    // Frame 0: [len:4][flags:2][13-byte content] = 19 bytes; frame 1 data "hi"
    // begins at 19 + 6-byte prefix = 25.
    assert_eq!(
        &bytes[25..27],
        b"hi",
        "AtomicReference get returns the value"
    );
}

#[test]
fn cp_semaphore_init_acquire_available_returns_int() {
    use raft::semaphore::SemOp;
    let mut cp = single_node_cp();
    let mut outbox = Vec::new();
    for _ in 0..40 {
        cp.tick(&mut outbox);
    }
    for (corr, op) in [
        (1i64, SemOp::Init(3)),
        (
            2,
            SemOp::Acquire {
                permits: 2,
                session: 0,
            },
        ),
        (3, SemOp::AvailablePermits),
    ] {
        let kind = if matches!(op, SemOp::AvailablePermits) {
            ReplyKind::Int
        } else {
            ReplyKind::Bool
        };
        cp.submit(
            7,
            corr,
            codecs::cpcount::SEM_AVAILABLE_RESP,
            kind,
            raft::cp::sem_command("s", &op),
            &mut outbox,
        );
    }
    let mut avail = None;
    for _ in 0..60 {
        cp.tick(&mut outbox);
        for (_, bytes) in cp.drain_deliveries() {
            if read_i64_le(&bytes, 10) == 3 {
                // int response value at content@13 -> byte 6+13 = 19
                avail = Some(read_i32_le(&bytes, 19));
            }
        }
        if avail.is_some() {
            break;
        }
    }
    assert_eq!(avail, Some(1), "3 permits, acquired 2, 1 available");
}

#[test]
fn cp_submit_commits_and_delivers_reply() {
    let mut cp = single_node_cp();
    let mut outbox = Vec::new();
    for _ in 0..40 {
        cp.tick(&mut outbox); // elect self as leader
    }
    cp.submit(
        5, // conn
        99,
        ADD_AND_GET_RESP,
        ReplyKind::Long,
        al_command("c", &AlOp::AddAndGet(3)),
        &mut outbox,
    );
    let mut delivery = None;
    for _ in 0..40 {
        cp.tick(&mut outbox);
        let d = cp.drain_deliveries();
        if !d.is_empty() {
            delivery = Some(d);
            break;
        }
    }
    let d = delivery.expect("a reply is delivered");
    assert_eq!(d[0].0, 5, "delivered to the originating connection");
    assert_eq!(read_i64_le(&d[0].1, 10), 99, "correlation preserved");
    assert_eq!(read_i64_le(&d[0].1, 19), 3, "AddAndGet(3) committed value");
}

#[test]
fn named_cp_groups_keep_independent_state() {
    // Multi-group: a 1-member default group plus named groups created on demand.
    let mut node = RaftNode::new(0, vec![0], RaftLog::new(), 1);
    node.set_heartbeat_period(2);
    let mut cp = CpState::multi(Some(CpGroup::new(node)), 0, 1, 1);
    let mut outbox = Vec::new();
    for _ in 0..40 {
        cp.tick(&mut outbox);
        let _ = cp.drain_deliveries();
    }
    // The SAME object name "c" in two different groups → independent counters.
    cp.submit_to(
        "alpha",
        super::cp_driver::CpReplySpec {
            conn: 1,
            corr: 1,
            resp_type: ADD_AND_GET_RESP,
            kind: ReplyKind::Long,
        },
        al_command("c", &AlOp::AddAndGet(5)),
        &mut outbox,
    );
    cp.submit_to(
        "beta",
        super::cp_driver::CpReplySpec {
            conn: 2,
            corr: 2,
            resp_type: ADD_AND_GET_RESP,
            kind: ReplyKind::Long,
        },
        al_command("c", &AlOp::AddAndGet(10)),
        &mut outbox,
    );
    let mut replies = Vec::new();
    for _ in 0..80 {
        cp.tick(&mut outbox);
        replies.extend(cp.drain_deliveries());
    }
    let vals: Vec<i64> = replies.iter().map(|(_, b)| read_i64_le(b, 19)).collect();
    // Shared state would make beta see 15 (5+10); independence yields 5 and 10.
    assert!(vals.contains(&5), "alpha's c = 5; got {vals:?}");
    assert!(
        vals.contains(&10),
        "beta's c = 10, independent of alpha; got {vals:?}"
    );
    assert!(
        !vals.contains(&15),
        "no counter is shared across groups; got {vals:?}"
    );
}

#[test]
fn named_cp_group_subsets_proxy_from_non_member() {
    // 5-member cluster with 3-member CP group subsets.
    let cluster_size = 5usize;
    let group_size = 3usize;
    let mut states: Vec<CpState> = (0..cluster_size)
        .map(|i| {
            let default_members = group_members(DEFAULT_GROUP, cluster_size, group_size);
            let dg = if default_members.contains(&i) {
                let mut n = RaftNode::new(i, default_members, RaftLog::new(), i as u64 + 1);
                n.set_heartbeat_period(2);
                Some(CpGroup::new(n))
            } else {
                None
            };
            CpState::multi(dg, i, cluster_size, group_size)
        })
        .collect();

    // Pick a named group and find a member NOT in its 3-node subset.
    let subset = group_members("orders", cluster_size, group_size);
    assert_eq!(subset.len(), 3);
    let non_member = (0..cluster_size).find(|m| !subset.contains(m)).unwrap();

    let mut bus: Vec<(usize, usize, Msg)> = Vec::new();
    let mut outbox = Vec::new();
    // Client connects to `non_member` and submits an AtomicLong op for "orders".
    states[non_member].submit_to(
        "orders",
        super::cp_driver::CpReplySpec {
            conn: 77, // conn
            corr: 123,
            resp_type: ADD_AND_GET_RESP,
            kind: ReplyKind::Long,
        },
        al_command("seq", &AlOp::AddAndGet(9)),
        &mut outbox,
    );
    for (to, msg) in outbox.drain(..) {
        bus.push((non_member, to, msg));
    }

    let mut deliveries = Vec::new();
    for _ in 0..160 {
        for (src, dst, msg) in std::mem::take(&mut bus) {
            if let Msg::Cp { payload } = msg {
                let mut out = Vec::new();
                states[dst].step(src, &payload, &mut out);
                for (to, m) in out {
                    bus.push((dst, to, m));
                }
            }
        }
        for (i, state) in states.iter_mut().enumerate() {
            let mut out = Vec::new();
            state.tick(&mut out);
            for (to, m) in out {
                bus.push((i, to, m));
            }
            for d in state.drain_deliveries() {
                deliveries.push((i, d));
            }
        }
        if !deliveries.is_empty() {
            break;
        }
    }

    // The reply landed back on `non_member` with the committed value 9.
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].0, non_member);
    assert_eq!(deliveries[0].1 .0, 77);
    assert_eq!(read_i64_le(&deliveries[0].1 .1, 10), 123);
    assert_eq!(read_i64_le(&deliveries[0].1 .1, 19), 9);

    // Only the 3 subset members instantiated a local Raft group for "orders".
    for (i, state) in states.iter().enumerate() {
        assert_eq!(
            state.groups.contains_key("orders"),
            subset.contains(&i),
            "member {i} local presence matches subset {subset:?}"
        );
    }
}

#[test]
fn replicate_defers_only_when_backups_exist() {
    let (tx, mut rx) = spsc::channel::<MemberJob>(8);
    let no_backup = Replicator::new(tx, 0);
    assert!(!no_backup.replicate(0, 1, vec![9], |op| Msg::BackupRemove {
        op_id: op,
        name: "m".into(),
        key: b"k".to_vec(),
        stamp: 1,
    }));
    assert!(rx.pop().is_none()); // nothing queued

    let (tx, mut rx) = spsc::channel::<MemberJob>(8);
    let with_backup = Replicator::new(tx, 1);
    assert!(
        with_backup.replicate(3, 7, vec![1, 2], |op| Msg::BackupPut {
            op_id: op,
            name: "m".into(),
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            ttl_ms: 0,
            stamp: 2,
        })
    );
    match rx.pop() {
        Some(MemberJob::Replicate {
            partition,
            op_id,
            conn_id,
            ..
        }) => {
            assert_eq!(partition, 3);
            assert_eq!(conn_id, 7);
            assert!(op_id >= 1);
        }
        _ => panic!("expected a Replicate job"),
    }
}

#[test]
fn cp_read_lease_serves_local_get_without_appending_log() {
    let mut cp = single_node_cp();
    let mut outbox = Vec::new();
    for _ in 0..40 {
        cp.tick(&mut outbox);
    }
    cp.submit(
        5,
        1,
        ADD_AND_GET_RESP,
        ReplyKind::Long,
        al_command("c", &AlOp::AddAndGet(11)),
        &mut outbox,
    );
    for _ in 0..20 {
        cp.tick(&mut outbox);
        let _ = cp.drain_deliveries();
    }
    let default_group = cp.groups.get(DEFAULT_GROUP).unwrap();
    assert!(
        default_group.has_read_lease(),
        "single-node leader with committed current-term no-op holds a read lease"
    );
    let log_len_before = default_group.raft().log_len();

    cp.submit(
        5,
        77,
        codecs::atomiclong::GET_RESP,
        ReplyKind::Long,
        al_command("c", &AlOp::Get),
        &mut outbox,
    );
    let deliveries = cp.drain_deliveries();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(read_i64_le(&deliveries[0].1, 10), 77);
    assert_eq!(read_i64_le(&deliveries[0].1, 19), 11);
    assert_eq!(
        cp.groups.get(DEFAULT_GROUP).unwrap().raft().log_len(),
        log_len_before,
        "read lease must answer Get without appending to RaftLog"
    );
}

#[test]
fn cp_state_caps_groups_and_sweeps_stale_pending() {
    use super::cp_driver::{CP_PENDING_TIMEOUT_TICKS, MAX_CP_GROUPS};
    let mut node = RaftNode::new(0, vec![0], RaftLog::new(), 1);
    node.set_heartbeat_period(2);
    let mut cp = CpState::multi(Some(CpGroup::new(node)), 0, 1, 1);
    let mut outbox = Vec::new();

    // Fill up to MAX_CP_GROUPS (1 default + 255 named).
    for i in 0..(MAX_CP_GROUPS - 1) {
        cp.submit_to(
            &format!("g{i}"),
            super::cp_driver::CpReplySpec {
                conn: 1,
                corr: i as i64 + 1,
                resp_type: ADD_AND_GET_RESP,
                kind: ReplyKind::Long,
            },
            al_command("c", &AlOp::AddAndGet(1)),
            &mut outbox,
        );
    }
    assert_eq!(cp.groups.len(), MAX_CP_GROUPS);

    // Next distinct group must be rejected cleanly with an error response (not grow).
    cp.submit_to(
        "overflow-group",
        super::cp_driver::CpReplySpec {
            conn: 99,
            corr: 555,
            resp_type: ADD_AND_GET_RESP,
            kind: ReplyKind::Long,
        },
        al_command("c", &AlOp::AddAndGet(1)),
        &mut outbox,
    );
    assert_eq!(cp.groups.len(), MAX_CP_GROUPS);
    let deliveries = cp.drain_deliveries();
    assert!(deliveries
        .iter()
        .any(|(c, b)| *c == 99 && read_i32_le(b, 6) == 0 && read_i64_le(b, 10) == 555));

    // Stale pending entry (never committed on a 3-node group without peers) expires.
    let node3 = RaftNode::new(0, vec![0, 1, 2], RaftLog::new(), 1);
    let mut cp3 = CpState::multi(Some(CpGroup::new(node3)), 0, 3, 3);
    cp3.submit_to(
        DEFAULT_GROUP,
        super::cp_driver::CpReplySpec {
            conn: 42,
            corr: 888,
            resp_type: ADD_AND_GET_RESP,
            kind: ReplyKind::Long,
        },
        al_command("c", &AlOp::AddAndGet(1)),
        &mut outbox,
    );
    assert_eq!(cp3.pending.len(), 1);
    for _ in 0..=CP_PENDING_TIMEOUT_TICKS {
        cp3.tick(&mut outbox);
    }
    assert_eq!(cp3.pending.len(), 0, "stale pending op must be swept");
    let d3 = cp3.drain_deliveries();
    assert!(d3
        .iter()
        .any(|(c, b)| *c == 42 && read_i32_le(b, 6) == 0 && read_i64_le(b, 10) == 888));
}

#[test]
fn acked_migration_preserves_ttl_and_deletes_old_owner_only_after_end_ack() {
    use crate::cluster_coordinator::Coordinator;
    use crate::events::EventBroker;
    use crate::membership::{Cluster, MemberInfo};
    use member::transport::Handler;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::Arc;
    use store::Store;

    let m0 = MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0);
    let m1 = MemberInfo::new((1, 2), "127.0.0.1".into(), 5702, 7702, 1);
    let cluster2 = Cluster::new(vec![m0.clone(), m1.clone()], 0, 1);

    let store0 = Arc::new(Store::with_shards_seed(1, 0));
    let store1 = Arc::new(Store::with_shards_seed(1, 1));
    // Track WAN emissions on dest to ensure migrated entries are NOT re-emitted to WAN.
    struct WanRecorder(Arc<std::sync::atomic::AtomicUsize>);
    impl store::WalSink for WanRecorder {
        fn map_put(&self, _: u64, _: u64, _: &str, _: &[u8], _: &[u8]) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        fn map_remove(&self, _: u64, _: &str, _: &[u8]) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        fn aux_state(&self, _: u64, _: u8, _: &str, _: &[u8]) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let wan_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    store1.set_wan_sink(Arc::new(WanRecorder(wan_count.clone())));
    store0.set_wan_sink(Arc::new(WanRecorder(wan_count.clone())));

    // Find a Data-framed key owned by 0 in 2-member cluster that moves to 2 in 3-member cluster.
    let m2 = MemberInfo::new((1, 3), "127.0.0.1".into(), 5703, 7703, 2);
    let cluster3 = Cluster::new(vec![m0, m1, m2.clone()], 0, 1);
    let key = (0..1000)
        .map(|i| query::json::string_data(&format!("mig-k-{i}")))
        .find(|k| {
            let p = serialization::partition_id(k, crate::handlers::PARTITION_COUNT);
            cluster2.owner_of(p) == 0 && cluster3.owner_of(p) == 2
        })
        .unwrap();

    store0.put_ttl("m", key.clone(), b"val-ttl".to_vec(), 30_000);
    let wan_before = wan_count.load(std::sync::atomic::Ordering::SeqCst);

    let (_tx0, rx0) = spsc::channel(16);
    let (ev0, _evrx0) = spsc::channel(16);
    let mut h0 = MemberHandler::new(MemberHandlerArgs {
        store: store0.clone(),
        broker: Arc::new(EventBroker::new((1, 1))),
        rx: rx0,
        coord: Coordinator::new(cluster2, (1, 1), 100, 1000),
        events: ev0,
        merge_latest: true,
        peers: Rc::new(RefCell::new(HashMap::new())),
        self_index: 0,
    });

    let store2 = Arc::new(Store::with_shards_seed(1, 2));
    store2.set_wan_sink(Arc::new(WanRecorder(wan_count.clone())));
    let (_tx2, rx2) = spsc::channel(16);
    let (ev2, _evrx2) = spsc::channel(16);
    let mut h2 = MemberHandler::new(MemberHandlerArgs {
        store: store2.clone(),
        broker: Arc::new(EventBroker::new((1, 3))),
        rx: rx2,
        coord: Coordinator::new(cluster3, (1, 3), 100, 1000),
        events: ev2,
        merge_latest: true,
        peers: Rc::new(RefCell::new(HashMap::new())),
        self_index: 2,
    });

    // Trigger join on h0: plans migration of `key` to member 2.
    let mut out0 = Vec::new();
    let ch = h0.coord.on_join(m2, &mut out0);
    h0.apply_change(ch, &mut out0);

    // Before MigrateEndAck returns, old owner MUST still have the key.
    assert_eq!(store0.get("m", &key), Some(b"val-ttl".to_vec()));

    // Deliver all migration + ack rounds (Start, Chunk/ChunkAck, End/EndAck).
    let mut out2 = Vec::new();
    for _ in 0..512 {
        if out0.is_empty() && out2.is_empty() {
            break;
        }
        for (to, msg) in out0.drain(..) {
            if to == 2 {
                h2.on_msg(0, msg, &mut out2);
            }
        }
        for (to, msg) in out2.drain(..) {
            if to == 0 {
                h0.on_msg(2, msg, &mut out0);
            }
        }
    }
    assert!(
        out0.is_empty() && out2.is_empty(),
        "all migration rounds finished"
    );

    assert_eq!(store2.get("m", &key), Some(b"val-ttl".to_vec()));
    // Dest preserved TTL (ttl_ms > 0).
    let migrated_ttl = store2
        .all_entries_with_ttl()
        .into_iter()
        .find(|(m, k, _, _, _)| m == "m" && k == &key)
        .map(|(_, _, _, ttl, _)| ttl)
        .unwrap();
    assert!(migrated_ttl > 0 && migrated_ttl <= 30_000);
    // Old owner deleted the partition only AFTER MigrateEndAck.
    assert_eq!(store0.get("m", &key), None);
    // Neither dest apply_migrated nor old-owner remove_merge emitted to wan_sink!
    assert_eq!(
        wan_count.load(std::sync::atomic::Ordering::SeqCst),
        wan_before,
        "migration must never re-emit to wan_sink"
    );
}

#[test]
fn sql_local_filters_json_where_on_primary_partitions_only() {
    use crate::cluster_coordinator::Coordinator;
    use crate::events::EventBroker;
    use crate::handlers::PARTITION_COUNT;
    use crate::membership::{Cluster, MemberInfo};
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::Arc;
    use store::Store;

    let m0 = MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0);
    let m1 = MemberInfo::new((1, 2), "127.0.0.1".into(), 5702, 7702, 1);
    let cluster = Cluster::new(vec![m0, m1], 1, 1);
    let store0 = Arc::new(Store::with_shards_seed(1, 0));

    // Pick one key owned by member 0 (primary) and one owned by member 1 (backup on member 0).
    let primary_key = (0..1000)
        .map(|i| query::json::string_data(&format!("pk-{i}")))
        .find(|k| cluster.owner_of(serialization::partition_id(k, PARTITION_COUNT)) == 0)
        .unwrap();
    let backup_key = (0..1000)
        .map(|i| query::json::string_data(&format!("bk-{i}")))
        .find(|k| cluster.owner_of(serialization::partition_id(k, PARTITION_COUNT)) == 1)
        .unwrap();

    store0.put(
        "unmapped_json",
        primary_key,
        query::json::json_value_data(r#"{"dept":"eng","score":10}"#),
    );
    store0.put(
        "unmapped_json",
        backup_key,
        query::json::json_value_data(r#"{"dept":"eng","score":20}"#),
    );

    let (_tx, rx) = spsc::channel(8);
    let (ev, _evrx) = spsc::channel(8);
    let h0 = MemberHandler::new(MemberHandlerArgs {
        store: store0,
        broker: Arc::new(EventBroker::new((1, 1))),
        rx,
        coord: Coordinator::new(cluster, (1, 1), 100, 1000),
        events: ev,
        merge_latest: true,
        peers: Rc::new(RefCell::new(HashMap::new())),
        self_index: 0,
    });

    let (sel, payload) = h0
        .sql_local("SELECT COUNT(*) FROM unmapped_json WHERE dept = 'eng'")
        .expect("unmapped HazelcastJsonValue WHERE query must succeed");
    let (_, rows) = query::distributed::finalize(
        &sel,
        &query::distributed::merge_for(
            &sel,
            vec![query::distributed::decode_partial(&payload).unwrap()],
        ),
    );
    assert_eq!(
        rows,
        vec![vec![Some("1".to_string())]],
        "must match primary HazelcastJsonValue row and exclude backup row"
    );
}
