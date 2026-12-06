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

pub(crate) use handler::{MemberHandler, MemberHandlerArgs};
pub use replicator::{ClusterEvent, MemberJob, Replicator, ReplyKind};

use crate::cluster_coordinator::Coordinator;
use crate::events::EventBroker;
use crate::membership::{Cluster, MemberInfo};
use cp_driver::{group_dir_name, group_members, DEFAULT_GROUP};
use member::transport::Transport;
use raft::cp::CpGroup;
use std::path::PathBuf;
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

/// Spawn the member thread. `cfg.member_ports[cfg.self_index]` is this member's
/// inbound member port; the others are dialed on demand.
pub fn spawn(
    cfg: MemberSpawnConfig,
    store: Arc<Store>,
    broker: Arc<EventBroker>,
    rx: spsc::Consumer<MemberJob>,
    events: spsc::Producer<ClusterEvent>,
) -> std::thread::JoinHandle<()> {
    let MemberSpawnConfig {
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
    } = cfg;
    std::thread::spawn(move || {
        let cp_group_size = cluster.len();
        let bind_host = std::env::var("BONSAI_BIND_HOST")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .or_else(|| cluster.members.get(self_index).map(|m| m.host.clone()));
        let transport =
            match Transport::bind_with_host(self_index, bind_host.as_deref(), &member_ports) {
                Ok(t) => t.with_tls(member_tls),
                Err(e) => {
                    eprintln!(
                        "member transport bind failed on port {}: {e}",
                        member_ports[self_index]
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
        let mut handler = MemberHandler::new(MemberHandlerArgs {
            store,
            broker,
            rx,
            coord,
            events,
            merge_latest,
            peers,
            self_index,
        });
        handler.set_transport_self_index(self_idx_handle);
        if cp_enabled {
            let cluster_size = cp_group_size;
            let subset_size = std::env::var("BONSAI_CP_GROUP_SIZE")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .map(|n| n.clamp(1, cluster_size.max(1)))
                .unwrap_or(cluster_size);
            let cp_dir = std::env::var("BONSAI_CP_DIR")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .or_else(|| {
                    std::env::var("BONSAI_PERSISTENCE_DIR")
                        .ok()
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .map(|d| {
                            PathBuf::from(d)
                                .join("cp")
                                .join(format!("member-{self_index}"))
                        })
                });
            let default_members = group_members(DEFAULT_GROUP, cluster_size, subset_size);
            let default_group = if default_members.contains(&self_index) {
                let log = match &cp_dir {
                    Some(dir) => {
                        let gdir = dir.join(group_dir_name(DEFAULT_GROUP));
                        match raft::RaftLog::open_durable(&gdir) {
                            Ok(l) => l,
                            Err(e) => {
                                eprintln!(
                                    "BonsaiGrid CP: durable RaftLog open failed at {}: {e}",
                                    gdir.display()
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
            handler.set_cp_with_dir(default_group, self_index, cluster_size, subset_size, cp_dir);
            eprintln!("BonsaiGrid CP: enabled (group_size={subset_size}/{cluster_size}; named subsets on demand)");
        }
        let _ = transport.run(handler);
    })
}
