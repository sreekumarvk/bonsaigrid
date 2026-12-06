//! Two real member threads (own io_uring transports, separate stores) replicate
//! a write end-to-end: the backup applies it, and the deferred client response is
//! delivered to the broker only after the backup acks.

use member::wire::Msg;
use server::events::EventBroker;
use server::member_thread::{spawn, ClusterEvent, MemberJob, MemberSpawnConfig, Replicator};
use server::membership::{Cluster, MemberInfo};
use std::sync::Arc;
use std::time::{Duration, Instant};
use store::Store;

const PORTS: [i32; 2] = [17811, 17812];

fn member(i: u64, member_port: i32) -> MemberInfo {
    MemberInfo::new(
        (1, i as i64 + 1),
        "127.0.0.1".into(),
        5901 + i as i32,
        member_port,
        i,
    )
}

#[test]
fn sync_backup_applies_and_delivers_deferred_response() {
    let cluster = Cluster::new(vec![member(0, PORTS[0]), member(1, PORTS[1])], 1, 1);
    let ports: Vec<i32> = PORTS.to_vec();

    // Large heartbeat timeout so failure detection doesn't interfere with this
    // replication-focused test.
    let (hb_i, hb_t) = (500u64, 1_000_000u64);

    // Backup (member 1): its own store; we assert the replicated value lands here.
    let store1 = Arc::new(Store::new());
    let broker1 = Arc::new(EventBroker::new((1, 2)));
    let (_tx1, rx1) = spsc::channel::<MemberJob>(64);
    let (ev1, _evrx1) = spsc::channel::<ClusterEvent>(64);
    spawn(
        MemberSpawnConfig {
            self_index: 1,
            member_ports: ports.clone(),
            cluster: cluster.clone(),
            self_uuid: (1, 2),
            hb_interval_ticks: hb_i,
            hb_timeout_ticks: hb_t,
            merge_latest: true,
            join_as: None,
            member_tls: None,
            cp_enabled: false,
        },
        store1.clone(),
        broker1,
        rx1,
        ev1,
    );

    // Primary (member 0): the deferred response is enqueued on broker0.
    let store0 = Arc::new(Store::new());
    let broker0 = Arc::new(EventBroker::new((1, 1)));
    let (tx0, rx0) = spsc::channel::<MemberJob>(64);
    let (ev0, _evrx0) = spsc::channel::<ClusterEvent>(64);
    spawn(
        MemberSpawnConfig {
            self_index: 0,
            member_ports: ports,
            cluster,
            self_uuid: (1, 1),
            hb_interval_ticks: hb_i,
            hb_timeout_ticks: hb_t,
            merge_latest: true,
            join_as: None,
            member_tls: None,
            cp_enabled: false,
        },
        store0.clone(),
        broker0.clone(),
        rx0,
        ev0,
    );

    // Let both listeners come up.
    std::thread::sleep(Duration::from_millis(300));

    let replicator = Replicator::new(tx0, 1);
    let conn_id = 42u64;
    let response = b"the-deferred-response".to_vec();
    let stamp = store0.next_stamp();
    // partition 0 -> owner 0, backup 1 (ring-wise).
    let deferred = replicator.replicate(0, conn_id, response.clone(), |op| Msg::BackupPut {
        op_id: op,
        name: "people".into(),
        key: b"alice".to_vec(),
        value: b"35".to_vec(),
        ttl_ms: 0,
        stamp,
    });
    assert!(deferred, "write with a live backup must defer");

    // Within a few seconds: backup store has the value, and the deferred response
    // has been delivered to the primary's broker for conn 42.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut backup_ok = false;
    let mut delivered: Vec<Vec<u8>> = Vec::new();
    while Instant::now() < deadline {
        if store1.get("people", b"alice") == Some(b"35".to_vec()) {
            backup_ok = true;
        }
        let drained = broker0.drain(conn_id);
        if !drained.is_empty() {
            delivered = drained;
        }
        if backup_ok && !delivered.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    assert!(
        backup_ok,
        "backup member did not apply the replicated value"
    );
    assert_eq!(
        delivered,
        vec![response],
        "deferred response not delivered after ack"
    );
}

#[test]
fn pending_tracks_per_backup_identity_and_ignores_duplicate_acks() {
    use member::replication::Pending;

    let mut pending = Pending::new();
    let resp = b"ok-reply".to_vec();
    assert!(pending.register(10, &[1, 2], 77, resp.clone()).is_none());
    // Duplicate ACKs from backup 1 cannot satisfy backup 2.
    assert!(pending.ack(10, 1).is_none());
    assert!(pending.ack(10, 1).is_none());
    assert!(pending.ack(10, 99).is_none());
    assert_eq!(pending.len(), 1);
    assert_eq!(pending.ack(10, 2), Some((77, resp)));
    assert!(pending.is_empty());
}

#[test]
fn pending_sweep_expired_returns_timeout_exception_matching_correlation() {
    use member::replication::{extract_correlation_id, Pending};
    use protocol::fixed::{write_i32_le, write_i64_le};
    use protocol::frame::{write_message, Frame, UNFRAGMENTED};

    let mut content = vec![0u8; 13];
    write_i32_le(&mut content, 0, 65793);
    write_i64_le(&mut content, 4, 0x0102_0304_0506_0708);
    let ok_resp = write_message(&[Frame {
        flags: UNFRAGMENTED,
        content,
    }]);

    let mut pending = Pending::new();
    assert!(pending.register(11, &[1], 55, ok_resp.clone()).is_none());
    assert!(pending.sweep_expired(2).is_empty());
    let expired = pending.sweep_expired(2);
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].0, 55);
    assert_ne!(expired[0].1, ok_resp);
    assert_eq!(extract_correlation_id(&expired[0].1), 0x0102_0304_0506_0708);
    assert!(expired[0]
        .1
        .windows(b"TimeoutException".len())
        .any(|w| w == b"TimeoutException"));
}

#[test]
fn ttl_preserving_acked_migration_and_split_brain_heal_live() {
    use server::handlers::PARTITION_COUNT;

    const M_PORTS: [i32; 3] = [17841, 17842, 17843];
    let m0 = member(0, M_PORTS[0]);
    let m1 = member(1, M_PORTS[1]);
    let m2 = member(2, M_PORTS[2]);

    let cluster2 = Cluster::new(vec![m0.clone(), m1.clone()], 0, 1);
    let cluster3 = Cluster::new(vec![m0, m1, m2.clone()], 0, 1);

    // Find a Data-framed key owned by 0 in 2-node cluster that migrates to 2 in 3-node cluster.
    let key = (0..1000)
        .map(|i| query::json::string_data(&format!("live-mig-{i}")))
        .find(|k| {
            let p = serialization::partition_id(k, PARTITION_COUNT);
            cluster2.owner_of(p) == 0 && cluster3.owner_of(p) == 2
        })
        .unwrap();

    let store0 = Arc::new(Store::with_shards_seed(1, 0));
    store0.put_ttl("m", key.clone(), b"mig-val".to_vec(), 45_000);
    let broker0 = Arc::new(EventBroker::new((1, 1)));
    let (_tx0, rx0) = spsc::channel::<MemberJob>(64);
    let (ev0, mut evrx0) = spsc::channel::<ClusterEvent>(64);
    spawn(
        MemberSpawnConfig {
            self_index: 0,
            member_ports: M_PORTS[..2].to_vec(),
            cluster: cluster2.clone(),
            self_uuid: (1, 1),
            hb_interval_ticks: 100,
            hb_timeout_ticks: 1_000_000,
            merge_latest: true,
            join_as: None,
            member_tls: None,
            cp_enabled: false,
        },
        store0.clone(),
        broker0,
        rx0,
        ev0,
    );

    let store1 = Arc::new(Store::with_shards_seed(1, 1));
    let broker1 = Arc::new(EventBroker::new((1, 2)));
    let (_tx1, rx1) = spsc::channel::<MemberJob>(64);
    let (ev1, _evrx1) = spsc::channel::<ClusterEvent>(64);
    spawn(
        MemberSpawnConfig {
            self_index: 1,
            member_ports: M_PORTS[..2].to_vec(),
            cluster: cluster2.clone(),
            self_uuid: (1, 2),
            hb_interval_ticks: 100,
            hb_timeout_ticks: 1_000_000,
            merge_latest: true,
            join_as: None,
            member_tls: None,
            cp_enabled: false,
        },
        store1,
        broker1,
        rx1,
        ev1,
    );

    std::thread::sleep(Duration::from_millis(200));

    // Join member 2 at runtime: triggers reliable acknowledged migration from 0 -> 2.
    let store2 = Arc::new(Store::with_shards_seed(1, 2));
    let broker2 = Arc::new(EventBroker::new((1, 3)));
    let (_tx2, rx2) = spsc::channel::<MemberJob>(64);
    let (ev2, mut evrx2) = spsc::channel::<ClusterEvent>(64);
    spawn(
        MemberSpawnConfig {
            self_index: 2,
            member_ports: M_PORTS.to_vec(),
            cluster: cluster2,
            self_uuid: (1, 3),
            hb_interval_ticks: 100,
            hb_timeout_ticks: 1_000_000,
            merge_latest: true,
            join_as: Some(m2),
            member_tls: None,
            cp_enabled: false,
        },
        store2.clone(),
        broker2,
        rx2,
        ev2,
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut migrated = false;
    let mut cleaned = false;
    let mut joined_view = false;
    while Instant::now() < deadline {
        while let Some(ev) = evrx0.pop() {
            if ev.members.iter().filter(|m| m.alive).count() == 3 {
                joined_view = true;
            }
        }
        while let Some(ev) = evrx2.pop() {
            if ev.members.iter().filter(|m| m.alive).count() == 3 {
                joined_view = true;
            }
        }
        if store2.get("m", &key) == Some(b"mig-val".to_vec()) {
            migrated = true;
        }
        if store0.get("m", &key).is_none() {
            cleaned = true;
        }
        if migrated && cleaned && joined_view {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(joined_view, "member 2 must join and emit 3-member view");
    assert!(migrated, "member 2 must receive migrated TTL entry");
    assert!(
        cleaned,
        "member 0 must delete migrated partition after MigrateEndAck"
    );
    let ttl = store2
        .all_entries_with_ttl()
        .into_iter()
        .find(|(m, k, _, _, _)| m == "m" && k == &key)
        .map(|(_, _, _, ttl, _)| ttl)
        .unwrap();
    assert!(ttl > 0 && ttl <= 45_000, "remaining TTL must be preserved");
}

#[test]
fn split_brain_heal_rejoins_tombstoned_peer() {
    use server::cluster_coordinator::Coordinator;

    let m0 = member(0, 17851);
    let m1 = member(1, 17852);
    let m2 = member(2, 17853);
    let base = Cluster::new(vec![m0, m1, m2], 1, 2);

    let mut c0 = Coordinator::new(base.clone(), (1, 1), 2, 10);
    let mut c2 = Coordinator::new(base, (1, 3), 2, 10);
    let mut out0 = Vec::new();
    let mut out2 = Vec::new();

    // Simulate partition: c0 hears only c1, c2 hears nobody.
    for t in 1..=15 {
        if t % 2 == 0 {
            c0.on_heartbeat_msg(1, 1, &mut out0);
        }
        c0.on_tick(&mut out0);
        c2.on_tick(&mut out2);
        out0.clear();
        out2.clear();
    }
    assert!(!c0.cluster.alive[2], "c0 tombstoned partitioned member 2");
    assert_eq!(c2.cluster.live_count(), 1, "c2 buried majority");

    // Heal: c2's heartbeat reaches c0; c0 revives c2 and emits MemberView.
    let ch = c0.on_heartbeat_msg(2, c2.cluster.generation, &mut out0);
    assert!(ch.changed);
    assert!(c0.cluster.alive[2]);
    let (view_gen, members) = out0
        .iter()
        .find_map(|(to, msg)| {
            if *to == 2 {
                if let Msg::MemberView {
                    generation,
                    members,
                } = msg
                {
                    return Some((*generation, members.clone()));
                }
            }
            None
        })
        .expect("healed MemberView must be sent to member 2");
    assert!(c2.on_view(view_gen, members).changed);
    assert_eq!(c2.cluster.live_count(), 3);
}
