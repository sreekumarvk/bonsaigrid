//! Message dispatch: the cluster handshake and map ops.
//!
//! The handshake advertises the full member list and a deterministic partition
//! table (partition `p` is owned by member `p % N`). A stock smart client routes
//! each key to its partition's owner, so each member stores/serves only its own
//! partitions — no server-side partition hashing or member-to-member traffic is
//! needed for correctness.

pub mod auth;
mod aux;
mod cache_rmap;
mod client_infra;
mod cp;
mod map;
mod map_ext;
mod mc;
mod sql;
#[cfg(test)]
mod tests;
mod txn_exec;

pub use auth::{
    authenticate_async_payload, encode_auth_outcome, verify_auth_message, AuthCheck, AuthOutcome,
};
pub use mc::{http_health, http_health_with_state};

use crate::events::EventBroker;
use crate::member_thread::Replicator;
use crate::membership::Cluster;
use crate::persist_thread::{Persister, SyncGate};
use member::wire::Msg;
use protocol::fixed::{read_i32_le, write_i32_le, write_uuid};
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use security::optable::*;
use serialization::schema::SchemaService;
use store::Store;

pub const CLUSTER_ID: (i64, i64) = (2, 2);
pub const PARTITION_COUNT: i32 = 271;
pub const SERVER_VERSION: &str = "5.8.0";
pub const VERSION: (u8, u8, u8) = (5, 8, 0);

/// Stable registration id handed back for listener registrations.
pub const REGISTRATION_UUID: (i64, i64) = (3, 3);

/// One cluster member.
#[derive(Clone, Debug)]
pub struct Member {
    pub uuid: (i64, i64),
    pub host: String,
    pub port: i32,
}

/// Runtime config the handshake needs: the full membership, which member *this*
/// process is, and this member's TPC ports (empty disables TPC advertisement).
#[derive(Clone)]
pub struct Cfg {
    pub members: Vec<Member>,
    pub self_index: usize,
    /// Optional explicit self member UUID (takes precedence over
    /// `members[self_index]` during dynamic / placeholder bootstrap).
    pub self_uuid: Option<(i64, i64)>,
    pub tpc_ports: Vec<i32>,
    /// Cluster name a client must present (the Hazelcast OSS auth gate).
    pub cluster_name: String,
    /// Optional legacy username/password (used only when no security config is
    /// present — `security` takes precedence when it requires auth).
    pub username: Option<String>,
    pub password: Option<String>,
    /// Optional HTTP Bearer admin token (`BONSAI_ADMIN_TOKEN` / `--admin-token`).
    pub admin_token: Option<String>,
    /// Authentication + authorization context. `open()` = no-auth (anonymous).
    pub security: std::sync::Arc<security::SecurityContext>,
    /// Present only when `BONSAI_PERSISTENCE=sync`: defers mutating replies until
    /// the persistence thread finishes `fsync` of the WAL record(s).
    pub sync_persister: Option<std::sync::Arc<Persister>>,
    /// Cached `BONSAI_VERIFY_PARTITION` flag (avoid env lookup on MapPut hot path).
    pub verify_partition: bool,
    /// Per-node 16-byte secret token for `ClientTpcAuthentication (5632)`.
    pub tpc_token: [u8; 16],
    /// Optional shared metrics registry.
    pub metrics: Option<std::sync::Arc<crate::metrics::Metrics>>,
    /// Configured node memory ceiling in bytes (`None` = unlimited).
    pub max_memory: Option<u64>,
    /// Global memory eviction policy when `max_memory` is reached.
    pub eviction_policy: crate::config::GlobalEvictionPolicy,
    /// Optional graceful-shutdown draining flag.
    pub shutdown_flag: Option<crate::shutdown::ShutdownFlag>,
    /// Optional graceful-shutdown trigger handle.
    pub shutdown_handle: Option<crate::shutdown::ShutdownHandle>,
    /// Shared Management Center runtime state.
    pub mc_state: std::sync::Arc<crate::config::McRuntimeState>,
    /// Optional WAN control handle for runtime topology management and sync.
    pub wan_control: Option<std::sync::Arc<crate::wan_thread::WanControlHandle>>,
}

/// Borrowed server services and config needed by request dispatch.
#[derive(Clone, Copy)]
pub struct DispatchCtx<'a> {
    pub store: &'a Store,
    pub cfg: &'a Cfg,
    pub broker: &'a EventBroker,
    pub schemas: &'a SchemaService,
    pub cluster: &'a Cluster,
    pub replicator: Option<&'a Replicator>,
    pub executor: &'a crate::executor::ExecutorService,
    pub txn_service: &'a crate::txn::TransactionService,
    pub jet_service: &'a jet::executor::JetService,
}

// ---- Zero-allocation hot path (MapGet) -------------------------------------
//
// The reactor hands us a complete request message as a byte slice and a reused
// output buffer. For the hottest op (MapGet) we parse the request frames in
// place and encode the response straight into the output buffer, copying the
// value directly out of the slab under the shard lock — no `Vec<Frame>`, no
// intermediate value `Vec`, no allocation after warmup. All other ops fall back
// to the frame-based path below.

pub(super) fn frame_at(msg: &[u8], off: usize) -> Option<(&[u8], usize)> {
    let hdr_end = off.checked_add(6)?;
    if hdr_end > msg.len() {
        return None;
    }
    let raw_len = read_i32_le(msg, off);
    if raw_len < 6 {
        return None;
    }
    let end = off.checked_add(raw_len as usize)?;
    if end > msg.len() {
        return None;
    }
    Some((&msg[hdr_end..end], end))
}

/// Zero-allocation fast path for `MapGet`. Exposed so multi-core reactors can
/// execute it before checking any shared cluster view.
#[inline]
pub fn try_fast_get(
    msg: &[u8],
    store: &Store,
    principal: &security::Principal,
    out: &mut Vec<u8>,
) -> bool {
    map::try_fast_get(msg, store, principal, out)
}

/// Feed one complete request message; append framed reply bytes to `out`.
pub fn dispatch_bytes(
    msg: &[u8],
    conn_id: u64,
    ctx: &DispatchCtx<'_>,
    principal: &mut std::sync::Arc<security::Principal>,
    peer_cert: Option<&[u8]>,
    out: &mut Vec<u8>,
) {
    if map::try_fast_get(msg, ctx.store, principal, out) {
        return;
    }
    let Some((frames, _)) = read_message(msg) else {
        let corr = frame_at(msg, 0)
            .and_then(|(c0, _)| protocol::fixed::try_read_i64_le(c0, 4))
            .unwrap_or(0);
        let mut e = error_response(
            23,
            "java.lang.IllegalArgumentException",
            "Malformed protocol message",
        );
        set_correlation_id(&mut e, corr);
        out.extend_from_slice(&write_message(&e));
        return;
    };

    let mtype = msg_type(&frames);
    let corr = correlation_id(&frames);

    // Single-pass authentication for ClientAuthentication (256) and
    // ClientAuthenticationCustom (512): verifies credentials once, rebinds
    // `principal` on success, and encodes response without leaking topology on failure.
    if mtype == OP_CLIENT_AUTHENTICATION || mtype == OP_CLIENT_AUTHENTICATION_CUSTOM {
        let mut reply = auth::authenticate_and_reply(
            mtype,
            &frames,
            ctx.cfg,
            ctx.cluster,
            peer_cert,
            principal,
        );
        set_correlation_id(&mut reply, corr);
        out.extend_from_slice(&write_message(&reply));
        return;
    }

    // Token-gated ClientTpcAuthentication (5632): constant-time verify & bind principal.
    if mtype == OP_CLIENT_TPC_AUTHENTICATION {
        let mut reply = auth::handle_tpc_auth(&frames, ctx.cfg, peer_cert, principal);
        set_correlation_id(&mut reply, corr);
        out.extend_from_slice(&write_message(&reply));
        return;
    }

    if let Some(denied) = auth::authz_denial(&frames, principal) {
        out.extend_from_slice(&write_message(&denied));
        return;
    }

    let wal_before = ctx.cfg.sync_persister.as_ref().map(|_| {
        (
            Persister::thread_push_count(),
            Persister::thread_dropped_count(),
        )
    });

    let replies = dispatch_inner(frames, conn_id, ctx, wal_before);

    if let (Some(sp), Some((push_before, drop_before))) = (&ctx.cfg.sync_persister, wal_before) {
        if Persister::thread_dropped_count() > drop_before {
            out.extend_from_slice(&write_message(&sync_io_error_response(corr)));
            return;
        }
        if Persister::thread_push_count() > push_before && !replies.is_empty() {
            let mut buf = Vec::new();
            for reply in &replies {
                buf.extend_from_slice(&write_message(reply));
            }
            let err_buf = write_message(&io_error_response(corr, "WAL sync persistence failed"));
            if sp.defer_until_fsync_with_err(conn_id, buf, err_buf.clone()) {
                return; // deferred: delivered via broker after WAL fsync
            }
            out.extend_from_slice(&err_buf);
            return;
        }
    }
    for reply in replies {
        out.extend_from_slice(&write_message(&reply));
    }
}

pub(super) fn empty_response(msg_type: i32) -> Vec<Frame> {
    let mut c = vec![0u8; 13]; // type@0, corr@4, backupAcks@12
    write_i32_le(&mut c, 0, msg_type);
    vec![Frame {
        flags: UNFRAGMENTED,
        content: c,
    }]
}

/// A Hazelcast exception response (message type 0 carrying one ErrorHolder).
pub(super) fn error_response(error_code: i32, class_name: &str, message: &str) -> Vec<Frame> {
    use codecs::{begin_frame, end_frame};
    use protocol::primitives::string_frame;
    let mut hdr = vec![0u8; 13]; // type=0, corr@4, backupAcks@12
    write_i32_le(&mut hdr, 0, 0);
    let mut code = vec![0u8; 4];
    write_i32_le(&mut code, 0, error_code);
    vec![
        Frame {
            flags: UNFRAGMENTED,
            content: hdr,
        },
        begin_frame(), // List<ErrorHolder> BEGIN
        begin_frame(), // ErrorHolder BEGIN
        Frame {
            flags: 0,
            content: code,
        }, // error_code @0
        string_frame(class_name),
        string_frame(message), // non-null message
        begin_frame(),         // stack-trace list BEGIN
        end_frame(),           // stack-trace list END (empty)
        end_frame(),           // ErrorHolder END
        end_frame(),           // List END
    ]
}

pub(super) fn invalid_arg_response(message: &str) -> Vec<Vec<Frame>> {
    vec![error_response(
        23, // ClientProtocolErrorCodes.ILLEGAL_ARGUMENT
        "java.lang.IllegalArgumentException",
        message,
    )]
}

pub(super) fn io_error_response(corr: i64, message: &str) -> Vec<Frame> {
    let mut e = error_response(27, "java.io.IOException", message);
    set_correlation_id(&mut e, corr);
    e
}

pub(super) fn sync_io_error_response(corr: i64) -> Vec<Frame> {
    io_error_response(corr, "WAL sync persistence queue full")
}

pub(super) fn quorum_error_response(corr: i64) -> Vec<Frame> {
    let mut e = error_response(
        42,
        "com.hazelcast.splitbrainprotection.SplitBrainProtectionException",
        "Cluster does not have the minimum quorum to accept writes",
    );
    set_correlation_id(&mut e, corr);
    e
}

pub(super) fn oom_error_response(corr: i64) -> Vec<Frame> {
    let mut e = error_response(
        72,
        "java.lang.OutOfMemoryError",
        "Node memory limit exceeded",
    );
    set_correlation_id(&mut e, corr);
    e
}

/// Write ops gated by quorum (reject below the minimum cluster size): IMap,
/// Cache, ReplicatedMap, TransactionCommit, and auxiliary-structure mutations.
fn is_quorum_gated_write(msg_type: i32) -> bool {
    matches!(
        msg_type,
        OP_MAP_PUT
            | OP_MAP_SET
            | OP_MAP_REMOVE
            | OP_MAP_DELETE
            | OP_MAP_PUT_IF_ABSENT
            | OP_MAP_REPLACE
            | OP_MAP_CLEAR
            | OP_MAP_PUT_ALL
            | OP_MAP_EXECUTE_ON_KEY
            | OP_MAP_LOCK
            | OP_MAP_TRY_LOCK
            | OP_CACHE_PUT
            | OP_CACHE_PUT_ALL
            | OP_CACHE_PUT_IF_ABSENT
            | OP_CACHE_REPLACE
            | OP_CACHE_GET_AND_REPLACE
            | OP_CACHE_REMOVE
            | OP_CACHE_GET_AND_REMOVE
            | OP_CACHE_REMOVE_ALL_KEYS
            | OP_CACHE_REMOVE_ALL
            | OP_CACHE_CLEAR
            | OP_CACHE_CREATE_CONFIG
            | OP_CACHE_DESTROY
            | OP_CACHE_SET_EXPIRY_POLICY
            | OP_REPLICATED_MAP_PUT
            | OP_REPLICATED_MAP_PUT_ALL
            | OP_REPLICATED_MAP_REMOVE
            | OP_REPLICATED_MAP_CLEAR
            | OP_TXN_COMMIT
            | OP_TOPIC_PUBLISH
            | OP_TOPIC_PUBLISH_ALL
            | OP_LIST_ADD
            | OP_LIST_REMOVE
            | OP_LIST_CLEAR
            | OP_SET_ADD
            | OP_SET_REMOVE
            | OP_SET_CLEAR
            | OP_QUEUE_OFFER
            | OP_QUEUE_POLL
            | OP_QUEUE_REMOVE
            | OP_QUEUE_CLEAR
            | OP_MULTIMAP_PUT
            | OP_MULTIMAP_REMOVE
            | OP_RINGBUFFER_ADD
            | OP_RINGBUFFER_ADD_ALL
            | OP_PN_COUNTER_ADD
            | OP_HLL_ADD
    )
}

pub(super) enum BackupItem {
    Put {
        name: String,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: u64,
        stamp: u64,
    },
    Remove {
        name: String,
        key: Vec<u8>,
        stamp: u64,
    },
}

impl BackupItem {
    fn key(&self) -> &[u8] {
        match self {
            BackupItem::Put { key, .. } | BackupItem::Remove { key, .. } => key,
        }
    }

    fn into_msg(self, op_id: u64) -> Msg {
        match self {
            BackupItem::Put {
                name,
                key,
                value,
                ttl_ms,
                stamp,
            } => Msg::BackupPut {
                op_id,
                name,
                key,
                value,
                ttl_ms,
                stamp,
            },
            BackupItem::Remove { name, key, stamp } => Msg::BackupRemove {
                op_id,
                name,
                key,
                stamp,
            },
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct ReplicationCtx<'a> {
    pub ctx: &'a DispatchCtx<'a>,
    pub conn_id: u64,
    pub corr: i64,
    pub wal_before: Option<(u64, u64)>,
}

impl<'a> ReplicationCtx<'a> {
    pub(super) fn store(&self) -> &'a Store {
        self.ctx.store
    }
    pub(super) fn cfg(&self) -> &'a Cfg {
        self.ctx.cfg
    }
    pub(super) fn broker(&self) -> &'a EventBroker {
        self.ctx.broker
    }
    pub(super) fn schemas(&self) -> &'a SchemaService {
        self.ctx.schemas
    }
    pub(super) fn cluster(&self) -> &'a Cluster {
        self.ctx.cluster
    }
    pub(super) fn replicator(&self) -> Option<&'a Replicator> {
        self.ctx.replicator
    }
    fn wal_pushed(&self) -> bool {
        self.wal_before
            .is_some_and(|(push_before, _)| Persister::thread_push_count() > push_before)
    }
    fn wal_dropped(&self) -> bool {
        self.wal_before
            .is_some_and(|(_, drop_before)| Persister::thread_dropped_count() > drop_before)
    }

    /// Coordinate backup replication (and WAL sync persistence via `SyncGate` if active)
    /// for a single partition-keyed mutation.
    pub(super) fn finish_partition(
        self,
        mut resp: Vec<Frame>,
        partition: i32,
        mk: impl FnOnce(u64) -> Msg,
    ) -> Vec<Vec<Frame>> {
        if self.wal_dropped() {
            return vec![sync_io_error_response(self.corr)];
        }
        set_correlation_id(&mut resp, self.corr);
        let Some(rep) = self.ctx.replicator else {
            return vec![resp];
        };
        if !rep.has_backups() || self.ctx.cluster.backups_of(partition).is_empty() {
            return vec![resp];
        }
        let resp_bytes = write_message(&resp);
        let wal_pushed = self.wal_pushed();
        if let (Some(sp), true) = (&self.ctx.cfg.sync_persister, wal_pushed) {
            let err_bytes = write_message(&io_error_response(
                self.corr,
                "WAL sync persistence or replication failed",
            ));
            let gate = SyncGate::new(2, self.conn_id, resp_bytes.clone(), err_bytes.clone());
            if !sp.defer_gate(gate.clone()) {
                return vec![sync_io_error_response(self.corr)];
            }
            if !rep.replicate_with_gate(partition, self.conn_id, resp_bytes, Some(gate.clone()), mk)
            {
                gate.complete(false, Some(err_bytes), Some(self.ctx.broker));
            }
            return vec![];
        }
        if rep.replicate(partition, self.conn_id, resp_bytes, mk) {
            vec![]
        } else {
            vec![resp]
        }
    }

    /// Coordinate backup replication + sync persistence across a batch of items
    /// (e.g. `MapPutAll`, `MapClear`, `TransactionCommit`, SQL `INSERT`).
    pub(super) fn finish_batch(
        self,
        mut resp: Vec<Frame>,
        items: Vec<BackupItem>,
    ) -> Vec<Vec<Frame>> {
        if self.wal_dropped() {
            return vec![sync_io_error_response(self.corr)];
        }
        set_correlation_id(&mut resp, self.corr);
        let Some(rep) = self.ctx.replicator else {
            return vec![resp];
        };
        if !rep.has_backups() {
            return vec![resp];
        }
        let mut to_rep: Vec<(i32, BackupItem)> = items
            .into_iter()
            .filter_map(|it| {
                let p = serialization::partition_id(it.key(), PARTITION_COUNT);
                if self.ctx.cluster.backups_of(p).is_empty() {
                    None
                } else {
                    Some((p, it))
                }
            })
            .collect();
        if to_rep.is_empty() {
            return vec![resp];
        }

        let wal_pushed = self.wal_pushed();
        let resp_bytes = write_message(&resp);
        let err_bytes = write_message(&io_error_response(
            self.corr,
            "WAL sync persistence or replication failed",
        ));

        // If the batch exceeds 254 replicated ops (u8 SyncGate limit), replicate
        // leading items under a non-firing sink gate so all backups still receive them.
        if to_rep.len() > 254 {
            let head_len = to_rep.len() - 254;
            let tail = to_rep.split_off(head_len);
            for chunk in to_rep.chunks(254) {
                // `parties = chunk.len() + 1` ensures this helper gate never enqueues
                // duplicate client replies; it drops once every BackupPut acks.
                let sink_gate = SyncGate::new(
                    (chunk.len() as u8) + 1,
                    self.conn_id,
                    Vec::new(),
                    Vec::new(),
                );
                for (p, it) in chunk {
                    let msg_item = match it {
                        BackupItem::Put {
                            name,
                            key,
                            value,
                            ttl_ms,
                            stamp,
                        } => BackupItem::Put {
                            name: name.clone(),
                            key: key.clone(),
                            value: value.clone(),
                            ttl_ms: *ttl_ms,
                            stamp: *stamp,
                        },
                        BackupItem::Remove { name, key, stamp } => BackupItem::Remove {
                            name: name.clone(),
                            key: key.clone(),
                            stamp: *stamp,
                        },
                    };
                    let _ = rep.replicate_with_gate(
                        *p,
                        self.conn_id,
                        Vec::new(),
                        Some(sink_gate.clone()),
                        |op| msg_item.into_msg(op),
                    );
                }
            }
            to_rep = tail;
        }

        let parties = (to_rep.len() as u8) + u8::from(wal_pushed);
        let gate = SyncGate::new(parties, self.conn_id, resp_bytes.clone(), err_bytes.clone());
        if wal_pushed {
            if let Some(sp) = &self.ctx.cfg.sync_persister {
                if !sp.defer_gate(gate.clone()) {
                    return vec![sync_io_error_response(self.corr)];
                }
            }
        }
        for (p, it) in to_rep {
            if !rep.replicate_with_gate(
                p,
                self.conn_id,
                resp_bytes.clone(),
                Some(gate.clone()),
                |op| it.into_msg(op),
            ) {
                gate.complete(false, Some(err_bytes.clone()), Some(self.ctx.broker));
            }
        }
        vec![]
    }
}

/// A response whose initial frame carries a single UUID at offset 13 (after backupAcks).
pub(super) fn uuid_response(msg_type: i32, uuid: (i64, i64)) -> Vec<Frame> {
    let mut c = vec![0u8; 30]; // type@0, corr@4, backupAcks@12, uuid@13 (17B)
    write_i32_le(&mut c, 0, msg_type);
    write_uuid(&mut c, 13, Some(uuid));
    vec![Frame {
        flags: UNFRAGMENTED,
        content: c,
    }]
}

pub fn dispatch(req: Vec<Frame>, conn_id: u64, ctx: &DispatchCtx<'_>) -> Vec<Vec<Frame>> {
    let wal_before = ctx.cfg.sync_persister.as_ref().map(|_| {
        (
            Persister::thread_push_count(),
            Persister::thread_dropped_count(),
        )
    });
    let corr = correlation_id(&req);
    let replies = dispatch_inner(req, conn_id, ctx, wal_before);
    if let Some((_, drop_before)) = wal_before {
        if Persister::thread_dropped_count() > drop_before {
            return vec![sync_io_error_response(corr)];
        }
    }
    replies
}

fn dispatch_inner(
    req: Vec<Frame>,
    conn_id: u64,
    ctx: &DispatchCtx<'_>,
    wal_before: Option<(u64, u64)>,
) -> Vec<Vec<Frame>> {
    ctx.store.set_schemas(ctx.schemas.clone());
    let corr = correlation_id(&req);
    let mtype = msg_type(&req);
    // Quorum gate: below the minimum live cluster size, reject writes so a
    // minority partition can't accept divergent updates (reads still allowed).
    if is_quorum_gated_write(mtype) && !ctx.cluster.has_quorum() {
        return vec![quorum_error_response(corr)];
    }
    let rctx = ReplicationCtx {
        ctx,
        conn_id,
        corr,
        wal_before,
    };
    let mut replies: Vec<Vec<Frame>> = auth::handle_auth(mtype, &req, ctx.cfg, ctx.cluster)
        .or_else(|| client_infra::handle_client_infra(mtype, &req, &rctx))
        .or_else(|| map::handle_map(mtype, &req, rctx))
        .or_else(|| map_ext::handle_map_ext(mtype, &req, rctx))
        .or_else(|| cache_rmap::handle_cache_rmap(mtype, &req, rctx))
        .or_else(|| aux::handle_aux(mtype, &req, rctx))
        .or_else(|| sql::handle_sql(mtype, &req, rctx))
        .or_else(|| cp::handle_cp(mtype, &req, conn_id, corr, ctx.replicator))
        .or_else(|| txn_exec::handle_txn_exec(mtype, &req, rctx))
        .or_else(|| mc::handle_mc(mtype, &req, rctx))
        .unwrap_or_else(|| {
            crate::logging::log_warn!(
                "server::handlers",
                "unknown op type -> empty ack",
                msg_type = mtype,
                ack_type = mtype + 1,
            );
            vec![empty_response(mtype + 1)]
        });
    for reply in replies.iter_mut() {
        set_correlation_id(reply, corr);
    }
    replies
}
