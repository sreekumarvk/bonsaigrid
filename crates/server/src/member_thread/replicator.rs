use crate::membership::Cluster;
use crate::persist_thread::SyncGate;
use member::wire::{MemberRec, Msg};
use std::cell::{Cell, RefCell};
use std::sync::Arc;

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
}

/// Member → reactor signal: the coordinator changed the membership; the reactor
/// updates its authoritative `Cluster` and pushes cluster-view events to clients.
pub struct ClusterEvent {
    pub generation: u64,
    pub members: Vec<MemberRec>,
}

/// Reactor-thread handle (`Send`, `!Sync`) that hands replicated writes to the
/// member thread.
pub struct Replicator {
    tx: RefCell<spsc::Producer<MemberJob>>,
    next_op: Cell<u64>,
    backups: usize,
}

impl Replicator {
    pub fn new(tx: spsc::Producer<MemberJob>, backups: usize) -> Replicator {
        Replicator {
            tx: RefCell::new(tx),
            next_op: Cell::new(1),
            backups,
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
        let op_id = self.next_op.get();
        self.next_op.set(op_id.wrapping_add(1));
        let job = MemberJob::Replicate {
            partition,
            op_id,
            msg: mk(op_id),
            conn_id,
            response,
            sync_gate,
        };
        self.tx.borrow_mut().push(job).is_ok()
    }

    /// Push an updated membership view to the member thread (after promotion).
    pub fn send_membership(&self, cluster: Cluster) {
        let _ = self.tx.borrow_mut().push(MemberJob::Membership(cluster));
    }

    /// Trigger a manual promotion of `dead_idx` through the coordinator.
    pub fn promote(&self, dead_idx: usize) -> bool {
        self.tx
            .borrow_mut()
            .push(MemberJob::Promote(dead_idx))
            .is_ok()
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
        self.tx
            .borrow_mut()
            .push(MemberJob::CpSubmit {
                group: group.to_string(),
                conn_id,
                correlation,
                resp_type,
                kind,
                command,
            })
            .is_ok()
    }

    /// Scatter a distributed SQL query: the member thread fans it to all alive
    /// members, gathers partial aggregates, merges, and delivers the reply to
    /// `conn_id`.
    pub fn scatter_sql(&self, conn_id: u64, correlation: i64, sql: String) -> bool {
        self.tx
            .borrow_mut()
            .push(MemberJob::SqlScatter {
                conn_id,
                correlation,
                sql,
            })
            .is_ok()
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
        self.tx
            .borrow_mut()
            .push(MemberJob::SqlJoin {
                conn_id,
                correlation,
                sql,
                left_key_col: left.0,
                right_key_col: right.0,
                left_is_json: left.1,
                right_is_json: right.1,
            })
            .is_ok()
    }
}
