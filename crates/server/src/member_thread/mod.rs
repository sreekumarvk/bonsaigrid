//! Member thread: drives the io_uring member transport, ships IMap writes to
//! backups, and delivers each deferred client response once its backups ack.
//!
//! The reactor (client) thread owns a [`Replicator`] holding the SPSC producer;
//! on a replicated write it applies locally, builds the client response bytes,
//! pushes a [`MemberJob::Replicate`], and returns no immediate reply. This thread
//! consumes the job, fans the mutation to `backups_of(partition)`, and on the
//! last ack calls `broker.enqueue(conn_id, response)` — the reactor flushes it on
//! its next event tick (same path as a deferred lock grant).

mod cp_driver;
mod handler;
mod migration_driver;
mod replicator;
mod sql_scatter;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use handler::MemberHandlerArgs;
pub(crate) use handler::{MemberHandler, MemberHandlerOpts};
pub use replicator::{
    ClusterEvent, InflightGuard, MemberJob, MemberJobRx, Replicator, ReplyKind, SharedCluster,
};

use crate::cluster_coordinator::Coordinator;
use crate::events::EventBroker;
use crate::membership::{Cluster, MemberInfo};
use cp_driver::{group_dir_name, group_members, DEFAULT_GROUP};
use member::transport::Transport;
use raft::cp::CpGroup;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use store::Store;

/// Configuration for [`spawn`].
pub struct MemberSpawnConfig {
    pub self_index: usize,
    pub member_ports: Vec<i32>,
    pub cluster: Cluster,
    pub self_uuid: (i64, i64),
    pub hb_interval_ticks: u64,
    pub hb_timeout_ticks: u64,
    pub merge_latest: bool,
    pub join_as: Option<MemberInfo>,
    pub member_tls: Option<security::tls::MemberTls>,
    pub cp_enabled: bool,
}

/// Extended configuration for [`spawn_with_opts`] supporting explicit config
/// fields (no `std::env::var` reads), MPSC fan-in, [`SharedCluster`], and
/// [`InflightGuard`] shutdown tracking.
pub struct MemberSpawnOpts {
    pub self_index: usize,
    pub member_ports: Vec<i32>,
    pub cluster: Cluster,
    pub self_uuid: (i64, i64),
    pub hb_interval_ticks: u64,
    pub hb_timeout_ticks: u64,
    pub merge_latest: bool,
    pub join_as: Option<MemberInfo>,
    pub member_tls: Option<security::tls::MemberTls>,
    pub cp_enabled: bool,
    pub bind_host: Option<String>,
    pub cp_group_size: Option<usize>,
    pub cp_dir: Option<PathBuf>,
    pub persistence_dir: Option<PathBuf>,
    pub shared_cluster: Option<Arc<SharedCluster>>,
    pub inflight_ops: Option<Arc<AtomicUsize>>,
}

/// Spawn the member thread. `cfg.member_ports[cfg.self_index]` is this member's
/// inbound member port; the others are dialed on demand.
pub fn spawn(
    cfg: MemberSpawnConfig,
    store: Arc<Store>,
    broker: Arc<EventBroker>,
    rx: spsc::Consumer<MemberJob>,
    events: spsc::Producer<ClusterEvent>,
) -> std::thread::JoinHandle<()> {
    let bind_host = std::env::var("BONSAI_BIND_HOST")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let cp_group_size = std::env::var("BONSAI_CP_GROUP_SIZE")
        .ok()
        .and_then(|s| s.parse::<usize>().ok());
    let cp_dir = std::env::var("BONSAI_CP_DIR")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let persistence_dir = std::env::var("BONSAI_PERSISTENCE_DIR")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    spawn_with_opts(
        MemberSpawnOpts {
            self_index: cfg.self_index,
            member_ports: cfg.member_ports,
            cluster: cfg.cluster,
            self_uuid: cfg.self_uuid,
            hb_interval_ticks: cfg.hb_interval_ticks,
            hb_timeout_ticks: cfg.hb_timeout_ticks,
            merge_latest: cfg.merge_latest,
            join_as: cfg.join_as,
            member_tls: cfg.member_tls,
            cp_enabled: cfg.cp_enabled,
            bind_host,
            cp_group_size,
            cp_dir,
            persistence_dir,
            shared_cluster: None,
            inflight_ops: None,
        },
        store,
        broker,
        MemberJobRx::Spsc(rx),
        events,
    )
}

/// Spawn the member thread using explicit [`MemberSpawnOpts`] and [`MemberJobRx`].
pub fn spawn_with_opts(
    opts: MemberSpawnOpts,
    store: Arc<Store>,
    broker: Arc<EventBroker>,
    rx: MemberJobRx,
    events: spsc::Producer<ClusterEvent>,
) -> std::thread::JoinHandle<()> {
    spawn_with_opts_and_metrics(opts, store, broker, rx, events, None)
}

/// Spawn the member thread using explicit [`MemberSpawnOpts`], [`MemberJobRx`],
/// and an optional [`Metrics`] registry for updating CP Raft group snapshots.
pub fn spawn_with_opts_and_metrics(
    opts: MemberSpawnOpts,
    store: Arc<Store>,
    broker: Arc<EventBroker>,
    rx: MemberJobRx,
    events: spsc::Producer<ClusterEvent>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
) -> std::thread::JoinHandle<()> {
    let MemberSpawnOpts {
        self_index,
        member_ports,
        cluster,
        self_uuid,
        hb_interval_ticks,
        hb_timeout_ticks,
        merge_latest,
        join_as,
        member_tls,
        cp_enabled,
        bind_host,
        cp_group_size,
        cp_dir,
        persistence_dir,
        shared_cluster,
        inflight_ops,
    } = opts;
    std::thread::spawn(move || {
        let cluster_size = cluster.len();
        let bind_host_eff = bind_host
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| cluster.members.get(self_index).map(|m| m.host.clone()));
        let prefer_ipv6 = bind_host_eff
            .as_deref()
            .and_then(|h| h.parse::<std::net::IpAddr>().ok())
            .is_some_and(|ip| ip.is_ipv6());
        let transport =
            match Transport::bind_with_host(self_index, bind_host_eff.as_deref(), &member_ports) {
                Ok(t) => t.with_tls(member_tls),
                Err(e) => {
                    crate::logging::log_error!(
                        "server::member_thread",
                        "member transport bind failed",
                        port = member_ports.get(self_index).copied().unwrap_or(0),
                        err = %e,
                    );
                    return;
                }
            };
        let peers = transport.peers();
        let self_idx_handle = transport.self_index_handle();
        let mut coord = Coordinator::new(cluster, self_uuid, hb_interval_ticks, hb_timeout_ticks);
        if let Some(info) = join_as {
            coord.set_pending_join(info);
        }
        let mut handler = MemberHandler::new_with_opts(MemberHandlerOpts {
            store,
            broker,
            rx,
            coord,
            events,
            merge_latest,
            peers,
            self_index,
            shared_cluster,
            inflight_ops,
            prefer_ipv6,
            spawn_dns_resolver: true,
        });
        handler.set_transport_self_index(self_idx_handle);
        handler.set_metrics(metrics);
        if cp_enabled {
            let subset_size = cp_group_size
                .unwrap_or(cluster_size)
                .clamp(1, cluster_size.max(1));
            let resolved_cp_dir = cp_dir.or_else(|| {
                persistence_dir.map(|d| d.join("cp").join(format!("member-{self_index}")))
            });
            let default_members = group_members(DEFAULT_GROUP, cluster_size, subset_size);
            let default_group = if default_members.contains(&self_index) {
                let log = match &resolved_cp_dir {
                    Some(dir) => {
                        let gdir = dir.join(group_dir_name(DEFAULT_GROUP));
                        match raft::RaftLog::open_durable(&gdir) {
                            Ok(l) => l,
                            Err(e) => {
                                crate::logging::log_error!(
                                    "server::member_thread",
                                    "durable RaftLog open failed",
                                    dir = %gdir.display(),
                                    err = %e,
                                );
                                return;
                            }
                        }
                    }
                    None => raft::RaftLog::new(),
                };
                let node =
                    raft::RaftNode::new(self_index, default_members, log, self_index as u64 + 1);
                Some(CpGroup::new(node))
            } else {
                None
            };
            handler.set_cp_with_dir(
                default_group,
                self_index,
                cluster_size,
                subset_size,
                resolved_cp_dir,
            );
            crate::logging::log_info!(
                "server::member_thread",
                "CP subsystem enabled",
                group_size = subset_size,
                cluster_size = cluster_size,
            );
        }
        let _ = transport.run(handler);
    })
}

#[cfg(test)]
mod m1_mod_tests {
    use super::*;
    use crate::events::EventFd;
    use member::wire::Msg;
    use std::net::SocketAddr;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    #[test]
    fn graceful_leave_notifies_peer_and_updates_shared_cluster_without_hb_timeout() {
        let ports = [17921, 17922];
        let m0 = MemberInfo::new((1, 1), "127.0.0.1".into(), 5921, ports[0], 0);
        let m1 = MemberInfo::new((1, 2), "127.0.0.1".into(), 5922, ports[1], 1);
        let cluster = Cluster::new(vec![m0, m1], 1, 1);

        let sc0 = Arc::new(SharedCluster::new(cluster.clone()));
        let sc1 = Arc::new(SharedCluster::new(cluster.clone()));
        let broker0 = Arc::new(EventBroker::new((1, 1)));
        let efd = Arc::new(EventFd::new().unwrap());
        broker0.register_wakeup(&efd);
        broker0.register_cluster_view(77, 1234);

        let (tx0, rx0) = spsc::mpsc_channel::<MemberJob>(64);
        let (ev0, _evrx0) = spsc::channel::<ClusterEvent>(64);
        let h0 = spawn_with_opts(
            MemberSpawnOpts {
                self_index: 0,
                member_ports: ports.to_vec(),
                cluster: cluster.clone(),
                self_uuid: (1, 1),
                hb_interval_ticks: 200,
                hb_timeout_ticks: 60_000, // 60s timeout proves leave is immediate
                merge_latest: true,
                join_as: None,
                member_tls: None,
                cp_enabled: false,
                bind_host: Some("127.0.0.1".into()),
                cp_group_size: None,
                cp_dir: None,
                persistence_dir: None,
                shared_cluster: Some(sc0.clone()),
                inflight_ops: None,
            },
            Arc::new(Store::new()),
            broker0.clone(),
            MemberJobRx::Mpsc(rx0),
            ev0,
        );

        let (tx1, rx1) = spsc::mpsc_channel::<MemberJob>(64);
        let (ev1, _evrx1) = spsc::channel::<ClusterEvent>(64);
        let h1 = spawn_with_opts(
            MemberSpawnOpts {
                self_index: 1,
                member_ports: ports.to_vec(),
                cluster,
                self_uuid: (1, 2),
                hb_interval_ticks: 200,
                hb_timeout_ticks: 60_000,
                merge_latest: true,
                join_as: None,
                member_tls: None,
                cp_enabled: false,
                bind_host: Some("127.0.0.1".into()),
                cp_group_size: None,
                cp_dir: None,
                persistence_dir: None,
                shared_cluster: Some(sc1),
                inflight_ops: None,
            },
            Arc::new(Store::new()),
            Arc::new(EventBroker::new((1, 2))),
            MemberJobRx::Mpsc(rx1),
            ev1,
        );

        std::thread::sleep(Duration::from_millis(120));

        // Leave member 1 gracefully; must complete in well under 1s.
        let started = Instant::now();
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        assert!(tx1.push(MemberJob::GracefulLeave(done_tx)).is_ok());
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("GracefulLeave must complete promptly");
        h1.join().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "leave took too long: {:?}",
            started.elapsed()
        );

        let deadline = Instant::now() + Duration::from_secs(2);
        while sc0.live_count() != 1 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            sc0.live_count(),
            1,
            "peer SharedCluster must tombstone leaving member immediately"
        );
        let pushed = broker0.drain(77);
        assert_eq!(
            pushed.len(),
            2,
            "cluster_view_push must emit members + partitions events to EventBroker"
        );
        // Verify EventFd was signaled by wake_reactors().
        let mut val = 0u64;
        let n = unsafe {
            libc::read(
                efd.raw_fd(),
                (&mut val as *mut u64).cast(),
                std::mem::size_of::<u64>(),
            )
        };
        assert_eq!(n, 8);
        assert!(val >= 1);

        let (done0_tx, done0_rx) = std::sync::mpsc::sync_channel(1);
        let _ = tx0.push(MemberJob::GracefulLeave(done0_tx));
        let _ = done0_rx.recv_timeout(Duration::from_secs(2));
        h0.join().unwrap();
    }

    #[test]
    fn wildcard_bind_with_hostname_peers_resolves_off_thread_and_replicates() {
        let ports = [17931, 17932];
        let m0 = MemberInfo::new((1, 1), "localhost".into(), 5931, ports[0], 0);
        let m1 = MemberInfo::new((1, 2), "localhost".into(), 5932, ports[1], 1);
        let cluster = Cluster::new(vec![m0, m1], 1, 1);

        let inflight0 = Arc::new(AtomicUsize::new(0));
        let store0 = Arc::new(Store::new());
        let broker0 = Arc::new(EventBroker::new((1, 1)));
        let (tx0, rx0) = spsc::mpsc_channel::<MemberJob>(64);
        let (ev0, _evrx0) = spsc::channel::<ClusterEvent>(64);
        let h0 = spawn_with_opts(
            MemberSpawnOpts {
                self_index: 0,
                member_ports: ports.to_vec(),
                cluster: cluster.clone(),
                self_uuid: (1, 1),
                hb_interval_ticks: 500,
                hb_timeout_ticks: 60_000,
                merge_latest: true,
                join_as: None,
                member_tls: None,
                cp_enabled: false,
                bind_host: Some("0.0.0.0".into()),
                cp_group_size: None,
                cp_dir: None,
                persistence_dir: None,
                shared_cluster: None,
                inflight_ops: Some(inflight0.clone()),
            },
            store0.clone(),
            broker0.clone(),
            MemberJobRx::Mpsc(rx0),
            ev0,
        );

        let store1 = Arc::new(Store::new());
        let (tx1, rx1) = spsc::mpsc_channel::<MemberJob>(64);
        let (ev1, _evrx1) = spsc::channel::<ClusterEvent>(64);
        let h1 = spawn_with_opts(
            MemberSpawnOpts {
                self_index: 1,
                member_ports: ports.to_vec(),
                cluster,
                self_uuid: (1, 2),
                hb_interval_ticks: 500,
                hb_timeout_ticks: 60_000,
                merge_latest: true,
                join_as: None,
                member_tls: None,
                cp_enabled: false,
                bind_host: Some("0.0.0.0".into()),
                cp_group_size: None,
                cp_dir: None,
                persistence_dir: None,
                shared_cluster: None,
                inflight_ops: None,
            },
            store1.clone(),
            Arc::new(EventBroker::new((1, 2))),
            MemberJobRx::Mpsc(rx1),
            ev1,
        );

        std::thread::sleep(Duration::from_millis(200));

        let rep = Replicator::new_mpsc(tx0.clone(), 1, 0).with_inflight(Some(inflight0.clone()));
        let stamp = store0.next_stamp();
        assert!(rep.replicate(0, 55, b"ok".to_vec(), |op| Msg::BackupPut {
            op_id: op,
            name: "m".into(),
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            ttl_ms: 0,
            stamp,
        }));

        let deadline = Instant::now() + Duration::from_secs(4);
        let mut ok = false;
        while Instant::now() < deadline {
            if store1.get("m", b"k") == Some(b"v".to_vec()) && !broker0.drain(55).is_empty() {
                ok = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        assert!(ok, "off-thread DNS resolution must enable replication");
        assert_eq!(
            inflight0.load(Ordering::Acquire),
            0,
            "InflightGuard must return to 0 after replication ack"
        );

        let (d0_tx, d0_rx) = std::sync::mpsc::sync_channel(1);
        let (d1_tx, d1_rx) = std::sync::mpsc::sync_channel(1);
        let _ = tx0.push(MemberJob::GracefulLeave(d0_tx));
        let _ = tx1.push(MemberJob::GracefulLeave(d1_tx));
        let _ = d0_rx.recv_timeout(Duration::from_secs(2));
        let _ = d1_rx.recv_timeout(Duration::from_secs(2));
        h0.join().unwrap();
        h1.join().unwrap();
    }

    #[test]
    fn discovered_peers_rebases_isolated_node_and_joins_lower_ip_peer() {
        let p0 = 17941i32;
        let p1 = 17942i32;
        let m0 = MemberInfo::new((9, 1), "127.0.0.1".into(), 5941, p0, 0);
        let m1 = MemberInfo::new((9, 2), "127.0.0.2".into(), 5942, p1, 0);

        let c0 = Cluster::new(vec![m0], 1, 1);
        let c1 = Cluster::new(vec![m1], 1, 1);
        let sc0 = Arc::new(SharedCluster::new(c0.clone()));
        let sc1 = Arc::new(SharedCluster::new(c1.clone()));

        let (tx0, rx0) = spsc::mpsc_channel::<MemberJob>(64);
        let (ev0, _evrx0) = spsc::channel::<ClusterEvent>(64);
        let h0 = spawn_with_opts(
            MemberSpawnOpts {
                self_index: 0,
                member_ports: vec![p0],
                cluster: c0,
                self_uuid: (9, 1),
                hb_interval_ticks: 50,
                hb_timeout_ticks: 60_000,
                merge_latest: true,
                join_as: None,
                member_tls: None,
                cp_enabled: false,
                bind_host: Some("127.0.0.1".into()),
                cp_group_size: None,
                cp_dir: None,
                persistence_dir: None,
                shared_cluster: Some(sc0.clone()),
                inflight_ops: None,
            },
            Arc::new(Store::new()),
            Arc::new(EventBroker::new((9, 1))),
            MemberJobRx::Mpsc(rx0),
            ev0,
        );

        let (tx1, rx1) = spsc::mpsc_channel::<MemberJob>(64);
        let (ev1, _evrx1) = spsc::channel::<ClusterEvent>(64);
        let h1 = spawn_with_opts(
            MemberSpawnOpts {
                self_index: 0,
                member_ports: vec![p1],
                cluster: c1,
                self_uuid: (9, 2),
                hb_interval_ticks: 50,
                hb_timeout_ticks: 60_000,
                merge_latest: true,
                join_as: None,
                member_tls: None,
                cp_enabled: false,
                bind_host: Some("127.0.0.2".into()),
                cp_group_size: None,
                cp_dir: None,
                persistence_dir: None,
                shared_cluster: Some(sc1.clone()),
                inflight_ops: None,
            },
            Arc::new(Store::new()),
            Arc::new(EventBroker::new((9, 2))),
            MemberJobRx::Mpsc(rx1),
            ev1,
        );

        std::thread::sleep(Duration::from_millis(100));

        // Node 1 discovers lower-IP peer 127.0.0.1:p0 while isolated at generation 1.
        let peer0_addr: SocketAddr = format!("127.0.0.1:{p0}").parse().unwrap();
        assert!(tx1
            .push(MemberJob::DiscoveredPeers(vec![(
                peer0_addr, 5941, p0 as u16
            )]))
            .is_ok());

        let deadline = Instant::now() + Duration::from_secs(4);
        while (sc0.live_count() < 2 || sc1.live_count() < 2) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(sc0.live_count(), 2, "master must admit discovered node 1");
        assert_eq!(sc1.live_count(), 2, "isolated node 1 must rebase and join");

        let (d0_tx, d0_rx) = std::sync::mpsc::sync_channel(1);
        let (d1_tx, d1_rx) = std::sync::mpsc::sync_channel(1);
        let _ = tx0.push(MemberJob::GracefulLeave(d0_tx));
        let _ = tx1.push(MemberJob::GracefulLeave(d1_tx));
        let _ = d0_rx.recv_timeout(Duration::from_secs(2));
        let _ = d1_rx.recv_timeout(Duration::from_secs(2));
        h0.join().unwrap();
        h1.join().unwrap();
    }
}
