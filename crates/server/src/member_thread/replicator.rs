use crate::membership::Cluster;
use crate::persist_thread::SyncGate;
use member::wire::{MemberRec, Msg};
use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

/// RAII guard for tracking in-flight deferred operations during graceful shutdown.
/// Increments on construction (`Relaxed`) and decrements on drop (`Release`).
#[derive(Debug)]
pub struct InflightGuard(Arc<AtomicUsize>);

impl InflightGuard {
    pub fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Thread-safe shared cluster snapshot with a lock-free atomic generation counter
/// so multi-core reactors can cache a local `Cluster` clone with zero lock
/// contention on hot paths.
pub struct SharedCluster {
    cluster: RwLock<Cluster>,
    gen: AtomicU64,
}

impl SharedCluster {
    pub fn new(cluster: Cluster) -> Self {
        let g = cluster.generation;
        Self {
            cluster: RwLock::new(cluster),
            gen: AtomicU64::new(g),
        }
    }

    pub fn generation(&self) -> u64 {
        self.gen.load(Ordering::Acquire)
    }

    /// Lock-free check: returns `Some(Cluster)` and advances `*local_gen` only
    /// when the shared generation counter differs from `*local_gen`.
    pub fn snapshot_if_stale(&self, local_gen: &mut u64) -> Option<Cluster> {
        let g = self.gen.load(Ordering::Acquire);
        if g == *local_gen {
            return None;
        }
        let guard = self.cluster.read().unwrap_or_else(|e| e.into_inner());
        let snap = guard.clone();
        *local_gen = self.gen.load(Ordering::Acquire);
        Some(snap)
    }

    /// Replace the shared cluster view and bump the generation counter.
    pub fn update(&self, cluster: &Cluster) {
        let mut guard = self.cluster.write().unwrap_or_else(|e| e.into_inner());
        *guard = cluster.clone();
        self.gen.fetch_add(1, Ordering::Release);
    }

    pub fn snapshot(&self) -> Cluster {
        self.cluster
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn read_with<R>(&self, f: impl FnOnce(&Cluster) -> R) -> R {
        let guard = self.cluster.read().unwrap_or_else(|e| e.into_inner());
        f(&guard)
    }

    pub fn live_count(&self) -> usize {
        self.cluster
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .live_count()
    }
}

/// The shape of a CP reply's client response (chosen by the request op).
#[derive(Clone, Copy, Debug)]
pub enum ReplyKind {
    Long,
    Bool,
    Void,
    /// A nullable `Data` response (AtomicReference get / set-with-return).
    Data,
    /// A 4-byte int response (CountDownLatch count, Semaphore permits).
    Int,
    /// A CP CreateSession response (sessionId + ttl + heartbeat millis).
    Session,
    /// A FencedLockGetLockOwnershipState response (fence, count, session, thread).
    LockOwnership,
}

pub enum MemberJob {
    /// Replicate a write; deliver `response` to `conn_id` once backups ack (or
    /// complete `sync_gate` when `BONSAI_PERSISTENCE=sync` is also active).
    Replicate {
        partition: i32,
        op_id: u64,
        msg: Msg,
        conn_id: u64,
        response: Vec<u8>,
        sync_gate: Option<Arc<SyncGate>>,
    },
    /// Replace the member thread's membership view (after a manual promotion).
    Membership(Cluster),
    /// Manual promote of `dead_idx` routed through the coordinator's `apply_change`.
    Promote(usize),
    /// A client CP (AtomicLong) op to submit to the default group; the reply is
    /// delivered to `conn_id` (with `correlation`) once it commits.
    CpSubmit {
        group: String,
        conn_id: u64,
        correlation: i64,
        resp_type: i32,
        kind: ReplyKind,
        command: Vec<u8>,
    },
    /// A distributed SQL query to scatter to all members and gather.
    SqlScatter {
        conn_id: u64,
        correlation: i64,
        sql: String,
    },
    /// A distributed SQL JOIN query to scatter, hash-shuffle, and gather.
    SqlJoin {
        conn_id: u64,
        correlation: i64,
        sql: String,
        left_key_col: String,
        right_key_col: String,
        left_is_json: bool,
        right_is_json: bool,
    },
    /// Initiate graceful cluster leave, notifying `done_tx` once `Msg::Leave`
    /// has been flushed or acknowledged by a `MemberView` excluding self.
    GracefulLeave(std::sync::mpsc::SyncSender<()>),
    /// Deliver off-thread resolved `(member_index, SocketAddr)` pairs.
    ResolvedPeers(Vec<(usize, SocketAddr)>),
    /// Deliver background-discovered peers `(member_addr, client_port, member_port)`
    /// (e.g. from DNS refresh) so an isolated node can join a lower-IP peer.
    DiscoveredPeers(Vec<(SocketAddr, u16, u16)>),
    /// Internal wrapper attaching an RAII [`InflightGuard`] without breaking
    /// existing struct-literal [`MemberJob`] callers.
    Tracked {
        job: Box<MemberJob>,
        guard: InflightGuard,
    },
}

/// Consumer half for the member thread supporting either single-producer SPSC
/// (`sim.rs` / legacy single-reactor mode) or multi-producer MPSC fan-in
/// (multi-core reactors + off-thread discovery/shutdown).
pub enum MemberJobRx {
    Spsc(spsc::Consumer<MemberJob>),
    Mpsc(spsc::MpscConsumer<MemberJob>),
}

impl MemberJobRx {
    pub fn pop(&mut self) -> Option<MemberJob> {
        match self {
            MemberJobRx::Spsc(rx) => rx.pop(),
            MemberJobRx::Mpsc(rx) => rx.pop(),
        }
    }
}

impl From<spsc::Consumer<MemberJob>> for MemberJobRx {
    fn from(rx: spsc::Consumer<MemberJob>) -> Self {
        MemberJobRx::Spsc(rx)
    }
}

impl From<spsc::MpscConsumer<MemberJob>> for MemberJobRx {
    fn from(rx: spsc::MpscConsumer<MemberJob>) -> Self {
        MemberJobRx::Mpsc(rx)
    }
}

/// Member → reactor signal: the coordinator changed the membership; the reactor
/// updates its authoritative `Cluster` and pushes cluster-view events to clients.
pub struct ClusterEvent {
    pub generation: u64,
    pub members: Vec<MemberRec>,
}

enum ReplicatorTx {
    Spsc(RefCell<spsc::Producer<MemberJob>>),
    Mpsc(spsc::MpscProducer<MemberJob>),
}

impl ReplicatorTx {
    fn push(&self, job: MemberJob) -> bool {
        match self {
            ReplicatorTx::Spsc(tx) => tx.borrow_mut().push(job).is_ok(),
            ReplicatorTx::Mpsc(tx) => tx.push(job).is_ok(),
        }
    }
}

/// Reactor-thread handle (`Send`, `!Sync`) that hands replicated writes to the
/// member thread.
pub struct Replicator {
    tx: ReplicatorTx,
    next_op: Cell<u64>,
    worker_id: Option<usize>,
    backups: usize,
    inflight_ops: Option<Arc<AtomicUsize>>,
}

impl Replicator {
    pub fn new(tx: spsc::Producer<MemberJob>, backups: usize) -> Replicator {
        Replicator {
            tx: ReplicatorTx::Spsc(RefCell::new(tx)),
            next_op: Cell::new(1),
            worker_id: None,
            backups,
            inflight_ops: None,
        }
    }

    /// Construct a multi-reactor `Replicator` using an `MpscProducer` fan-in
    /// channel. `op_id`s encode `worker_id` in the top 16 bits
    /// (`((worker_id as u64 + 1) << 48) | seq`) so cores never collide.
    pub fn new_mpsc(
        tx: spsc::MpscProducer<MemberJob>,
        backups: usize,
        worker_id: usize,
    ) -> Replicator {
        Replicator {
            tx: ReplicatorTx::Mpsc(tx),
            next_op: Cell::new(1),
            worker_id: Some(worker_id),
            backups,
            inflight_ops: None,
        }
    }

    /// Attach an in-flight operation counter for graceful shutdown draining.
    pub fn with_inflight(mut self, inflight_ops: Option<Arc<AtomicUsize>>) -> Self {
        self.inflight_ops = inflight_ops;
        self
    }

    /// Construct an [`InflightGuard`] when an in-flight counter is configured.
    pub fn inflight_guard(&self) -> Option<InflightGuard> {
        self.inflight_ops
            .as_ref()
            .map(|c| InflightGuard::new(Arc::clone(c)))
    }

    fn next_op_id(&self) -> u64 {
        let seq = self.next_op.get();
        let next = seq.wrapping_add(1);
        self.next_op.set(if next == 0 { 1 } else { next });
        match self.worker_id {
            Some(wid) => (((wid as u64 + 1) & 0xFFFF) << 48) | (seq & 0x0000_FFFF_FFFF_FFFF),
            None => seq,
        }
    }

    fn wrap_job(&self, job: MemberJob) -> MemberJob {
        match &self.inflight_ops {
            Some(c) => MemberJob::Tracked {
                job: Box::new(job),
                guard: InflightGuard::new(Arc::clone(c)),
            },
            None => job,
        }
    }

    /// True if this cluster keeps backups at all (callers skip the deferral path
    /// entirely when false).
    pub fn has_backups(&self) -> bool {
        self.backups > 0
    }

    /// Queue a replicated write without a `SyncGate`.
    pub fn replicate(
        &self,
        partition: i32,
        conn_id: u64,
        response: Vec<u8>,
        mk: impl FnOnce(u64) -> Msg,
    ) -> bool {
        self.replicate_with_gate(partition, conn_id, response, None, mk)
    }

    /// Queue a replicated write, optionally coordinating completion with a
    /// persistence `SyncGate`. `mk` builds the backup message from the assigned
    /// `op_id`. Returns `true` if the write was deferred; `false` if the caller
    /// should handle completion directly (no backups or ring full).
    pub fn replicate_with_gate(
        &self,
        partition: i32,
        conn_id: u64,
        response: Vec<u8>,
        sync_gate: Option<Arc<SyncGate>>,
        mk: impl FnOnce(u64) -> Msg,
    ) -> bool {
        if self.backups == 0 {
            return false;
        }
        let op_id = self.next_op_id();
        let job = self.wrap_job(MemberJob::Replicate {
            partition,
            op_id,
            msg: mk(op_id),
            conn_id,
            response,
            sync_gate,
        });
        self.tx.push(job)
    }

    /// Push an updated membership view to the member thread (after promotion).
    pub fn send_membership(&self, cluster: Cluster) {
        let _ = self.tx.push(MemberJob::Membership(cluster));
    }

    /// Trigger a manual promotion of `dead_idx` through the coordinator.
    pub fn promote(&self, dead_idx: usize) -> bool {
        self.tx.push(MemberJob::Promote(dead_idx))
    }

    /// Request a graceful leave on the member thread.
    pub fn graceful_leave(&self, done: std::sync::mpsc::SyncSender<()>) -> bool {
        self.tx.push(MemberJob::GracefulLeave(done))
    }

    /// Deliver resolved peer addresses to the member thread.
    pub fn send_resolved_peers(&self, peers: Vec<(usize, SocketAddr)>) -> bool {
        self.tx.push(MemberJob::ResolvedPeers(peers))
    }

    /// Deliver newly discovered peers to the member thread.
    pub fn send_discovered_peers(&self, peers: Vec<(SocketAddr, u16, u16)>) -> bool {
        self.tx.push(MemberJob::DiscoveredPeers(peers))
    }

    /// Submit a client CP op to the CP subsystem; the reply is delivered to
    /// `conn_id` once it commits (or immediately if leader holds a read lease).
    /// Returns `false` if the ring was full.
    pub fn submit_cp(
        &self,
        group: &str,
        conn_id: u64,
        correlation: i64,
        resp_type: i32,
        kind: ReplyKind,
        command: Vec<u8>,
    ) -> bool {
        let job = self.wrap_job(MemberJob::CpSubmit {
            group: group.to_string(),
            conn_id,
            correlation,
            resp_type,
            kind,
            command,
        });
        self.tx.push(job)
    }

    /// Scatter a distributed SQL query: the member thread fans it to all alive
    /// members, gathers partial aggregates, merges, and delivers the reply to
    /// `conn_id`.
    pub fn scatter_sql(&self, conn_id: u64, correlation: i64, sql: String) -> bool {
        let job = self.wrap_job(MemberJob::SqlScatter {
            conn_id,
            correlation,
            sql,
        });
        self.tx.push(job)
    }

    /// Scatter a distributed SQL JOIN query: the member thread coordinates a
    /// 3-phase hash-shuffle across alive members and delivers the reply to `conn_id`.
    pub fn scatter_sql_join(
        &self,
        conn_id: u64,
        correlation: i64,
        sql: String,
        left: (String, bool),
        right: (String, bool),
    ) -> bool {
        let job = self.wrap_job(MemberJob::SqlJoin {
            conn_id,
            correlation,
            sql,
            left_key_col: left.0,
            right_key_col: right.0,
            left_is_json: left.1,
            right_is_json: right.1,
        });
        self.tx.push(job)
    }
}

#[cfg(test)]
mod m1_tests {
    use super::*;
    use crate::membership::MemberInfo;

    fn sample_cluster(gen: u64) -> Cluster {
        let mut c = Cluster::new(
            vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
            1,
            1,
        );
        c.generation = gen;
        c
    }

    #[test]
    fn inflight_guard_increments_and_decrements_and_cleans_up_on_ring_full() {
        let counter = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = spsc::channel::<MemberJob>(2);
        let rep = Replicator::new(tx, 1).with_inflight(Some(counter.clone()));

        assert!(rep.replicate(0, 1, vec![1], |op| Msg::Ack { op_id: op }));
        assert_eq!(counter.load(Ordering::Acquire), 1);

        assert!(rep.scatter_sql(2, 10, "SELECT * FROM m".into()));
        assert_eq!(counter.load(Ordering::Acquire), 2);

        // Ring capacity is 2 -> 3rd push fails and drops its InflightGuard immediately.
        assert!(!rep.scatter_sql(3, 11, "SELECT * FROM m".into()));
        assert_eq!(counter.load(Ordering::Acquire), 2);

        drop(rx.pop().unwrap());
        assert_eq!(counter.load(Ordering::Acquire), 1);
        drop(rx.pop().unwrap());
        assert_eq!(counter.load(Ordering::Acquire), 0);
    }

    #[test]
    fn new_mpsc_encodes_distinct_worker_ids_in_top_16_bits() {
        let (tx, mut rx) = spsc::mpsc_channel::<MemberJob>(8);
        let r0 = Replicator::new_mpsc(tx.clone(), 1, 0);
        let r1 = Replicator::new_mpsc(tx, 1, 1);

        assert!(r0.replicate(0, 1, vec![], |op| Msg::Ack { op_id: op }));
        assert!(r1.replicate(0, 2, vec![], |op| Msg::Ack { op_id: op }));

        let mut op_ids = Vec::new();
        while let Some(MemberJob::Replicate { op_id, .. }) = rx.pop() {
            op_ids.push(op_id);
        }
        assert_eq!(op_ids.len(), 2);
        assert_eq!(op_ids[0] >> 48, 1);
        assert_eq!(op_ids[1] >> 48, 2);
        assert_ne!(op_ids[0], op_ids[1]);
    }

    #[test]
    fn shared_cluster_snapshot_if_stale_tracks_updates() {
        let sc = SharedCluster::new(sample_cluster(1));
        let mut local_gen = sc.generation();
        assert!(sc.snapshot_if_stale(&mut local_gen).is_none());

        let mut next = sample_cluster(2);
        next.members
            .push(MemberInfo::new((1, 2), "127.0.0.2".into(), 5701, 7701, 1));
        next.alive.push(true);
        sc.update(&next);

        let snap = sc
            .snapshot_if_stale(&mut local_gen)
            .expect("stale local_gen must fetch updated snapshot");
        assert_eq!(snap.len(), 2);
        assert_eq!(local_gen, sc.generation());
        assert!(sc.snapshot_if_stale(&mut local_gen).is_none());
    }
}
