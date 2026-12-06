use crate::cluster_coordinator::Coordinator;
use crate::events::EventBroker;
use crate::member_thread::cp_driver::{CpReplySpec, CpState};
use crate::member_thread::migration_driver::{
    start_dns_resolver, DnsResolverHandle, MigrationState,
};
use crate::member_thread::replicator::{
    ClusterEvent, InflightGuard, MemberJob, MemberJobRx, SharedCluster,
};
use crate::member_thread::sql_scatter::{
    encode_partial_err, encode_partial_ok, Gather, JoinBucket, JoinGather, JoinMeta, SqlJoinReq,
    SqlJoinShuffleArgs,
};
use crate::membership::MemberInfo;
use crate::persist_thread::SyncGate;
use member::replication::{apply, Pending};
use member::transport::{Handler, Peers};
use member::wire::Msg;
use raft::cp::CpGroup;
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc::SyncSender;
use std::sync::Arc;
use std::time::{Duration, Instant};
use store::Store;

/// ~5 s at the transport's 1 ms tick: a write whose backups never ack expires
/// with a `TimeoutException` rather than wedging or falsely succeeding.
const ACK_TIMEOUT_TICKS: u32 = 5000;
const LEAVE_TIMEOUT: Duration = Duration::from_millis(200);
const LEAVE_FLUSH_GRACE: Duration = Duration::from_millis(25);

pub(crate) struct MemberHandler {
    pub(super) store: Arc<Store>,
    pub(super) broker: Arc<EventBroker>,
    rx: MemberJobRx,
    pub(super) coord: Coordinator,
    pending: Pending,
    sync_gates: HashMap<u64, Arc<SyncGate>>,
    pub(super) events: spsc::Producer<ClusterEvent>,
    /// Merge policy for inbound migrated entries (true = LatestUpdate).
    merge_latest: bool,
    /// Shared transport peer-address table; refreshed from the cluster on change.
    pub(super) peers: Peers,
    /// Optional shared transport self-index cell (updated on dynamic join).
    pub(super) transport_self_index: Option<Rc<Cell<usize>>>,
    /// CP subsystem (default group + lazy named groups); `None` unless CP enabled.
    pub(super) cp: Option<CpState>,
    /// This member's resolved index in `coord.cluster`.
    pub(super) self_index: usize,
    /// Active outbound migration state.
    pub(super) migrations: MigrationState,
    /// In-flight distributed-SQL gathers this member coordinates, by req_id.
    pub(super) gathers: HashMap<u64, Gather>,
    /// In-flight distributed-SQL JOIN gathers this member coordinates, by req_id.
    pub(super) join_gathers: HashMap<u64, JoinGather>,
    /// In-flight distributed-SQL JOIN shuffle buckets on this member, by (coordinator_idx, req_id).
    pub(super) join_buckets: HashMap<(usize, u64), JoinBucket>,
    pub(super) next_req: u64,
    /// Optional shared cluster snapshot updated on every view change.
    pub(super) shared_cluster: Option<Arc<SharedCluster>>,
    /// Optional in-flight operation counter for graceful shutdown draining.
    inflight_ops: Option<Arc<AtomicUsize>>,
    inflight_pending: HashMap<u64, InflightGuard>,
    inflight_cp: HashMap<(u64, i64), InflightGuard>,
    inflight_sql: HashMap<(u64, i64), InflightGuard>,
    /// Off-thread DNS hostname resolver worker handle (None in deterministic sims).
    pub(super) dns_resolver: Option<DnsResolverHandle>,
    dns_tick: u64,
    leaving: bool,
    was_alive_at_leave: bool,
    leave_done: Option<SyncSender<()>>,
    leave_deadline: Option<Instant>,
    leave_flushed_at: Option<Instant>,
    leave_had_peers: bool,
    leave_tick_count: u32,
    outbound_idle: bool,
    metrics: Option<Arc<crate::metrics::Metrics>>,
}

#[cfg(test)]
pub(crate) struct MemberHandlerArgs {
    pub(crate) store: Arc<Store>,
    pub(crate) broker: Arc<EventBroker>,
    pub(crate) rx: spsc::Consumer<MemberJob>,
    pub(crate) coord: Coordinator,
    pub(crate) events: spsc::Producer<ClusterEvent>,
    pub(crate) merge_latest: bool,
    pub(crate) peers: Peers,
    pub(crate) self_index: usize,
}

pub(crate) struct MemberHandlerOpts {
    pub(crate) store: Arc<Store>,
    pub(crate) broker: Arc<EventBroker>,
    pub(crate) rx: MemberJobRx,
    pub(crate) coord: Coordinator,
    pub(crate) events: spsc::Producer<ClusterEvent>,
    pub(crate) merge_latest: bool,
    pub(crate) peers: Peers,
    pub(crate) self_index: usize,
    pub(crate) shared_cluster: Option<Arc<SharedCluster>>,
    pub(crate) inflight_ops: Option<Arc<AtomicUsize>>,
    pub(crate) prefer_ipv6: bool,
    pub(crate) spawn_dns_resolver: bool,
}

impl MemberHandler {
    /// Assemble a handler from its collaborators. Shared by the deterministic
    /// simulation harness (`sim`) and unit tests, exercising the identical
    /// state machine.
    #[cfg(test)]
    pub(crate) fn new(args: MemberHandlerArgs) -> MemberHandler {
        let MemberHandlerArgs {
            store,
            broker,
            rx,
            coord,
            events,
            merge_latest,
            peers,
            self_index,
        } = args;
        Self::new_with_opts(MemberHandlerOpts {
            store,
            broker,
            rx: MemberJobRx::Spsc(rx),
            coord,
            events,
            merge_latest,
            peers,
            self_index,
            shared_cluster: None,
            inflight_ops: None,
            prefer_ipv6: false,
            spawn_dns_resolver: false,
        })
    }

    pub(crate) fn new_with_opts(opts: MemberHandlerOpts) -> MemberHandler {
        let MemberHandlerOpts {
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
            spawn_dns_resolver,
        } = opts;
        let resolved_idx = coord.self_index().unwrap_or(self_index);
        let dns_resolver = spawn_dns_resolver.then(|| start_dns_resolver(prefer_ipv6));
        let handler = MemberHandler {
            store,
            broker,
            rx,
            coord,
            pending: Pending::new(),
            sync_gates: HashMap::new(),
            events,
            merge_latest,
            peers,
            transport_self_index: None,
            cp: None,
            self_index: resolved_idx,
            migrations: MigrationState::default(),
            gathers: HashMap::new(),
            join_gathers: HashMap::new(),
            join_buckets: HashMap::new(),
            next_req: 1,
            shared_cluster,
            inflight_ops,
            inflight_pending: HashMap::new(),
            inflight_cp: HashMap::new(),
            inflight_sql: HashMap::new(),
            dns_resolver,
            dns_tick: 0,
            leaving: false,
            was_alive_at_leave: false,
            leave_done: None,
            leave_deadline: None,
            leave_flushed_at: None,
            leave_had_peers: false,
            leave_tick_count: 0,
            outbound_idle: false,
            metrics: None,
        };
        handler.sync_peers();
        handler
    }

    /// Resolve the current member index via UUID (falling back to startup index
    /// while a joiner has not yet been admitted).
    pub(super) fn current_self_index(&self) -> usize {
        self.coord.self_index().unwrap_or(self.self_index)
    }

    pub(crate) fn set_transport_self_index(&mut self, handle: Rc<Cell<usize>>) {
        handle.set(self.current_self_index());
        self.transport_self_index = Some(handle);
    }

    /// Enable the CP subsystem on this member with optional durable log directory.
    pub(crate) fn set_cp_with_dir(
        &mut self,
        default_group: Option<CpGroup>,
        self_index: usize,
        cluster_size: usize,
        group_size: usize,
        cp_dir: Option<PathBuf>,
    ) {
        self.cp = Some(CpState::multi_with_dir(
            default_group,
            self_index,
            cluster_size,
            group_size,
            cp_dir,
        ));
        self.publish_cp_metrics();
    }

    pub(crate) fn set_metrics(&mut self, metrics: Option<Arc<crate::metrics::Metrics>>) {
        self.metrics = metrics;
        self.publish_cp_metrics();
    }

    fn publish_cp_metrics(&self) {
        if let (Some(m), Some(cp)) = (self.metrics.as_ref(), self.cp.as_ref()) {
            m.update_cp(cp.metrics_snapshot());
        }
    }

    /// The membership view this member currently believes (test/sim only).
    #[cfg(test)]
    pub(crate) fn cluster(&self) -> &crate::membership::Cluster {
        &self.coord.cluster
    }

    fn ensure_inflight(&self, existing: Option<InflightGuard>) -> Option<InflightGuard> {
        existing.or_else(|| {
            self.inflight_ops
                .as_ref()
                .map(|c| InflightGuard::new(Arc::clone(c)))
        })
    }

    fn prune_inflight_cp(&mut self) {
        if self.inflight_cp.is_empty() {
            return;
        }
        let Some(cp) = self.cp.as_ref() else {
            self.inflight_cp.clear();
            return;
        };
        if cp.pending.is_empty() {
            self.inflight_cp.clear();
            return;
        }
        let active: HashSet<(u64, i64)> = cp
            .pending
            .values()
            .map(|&(conn, corr, ..)| (conn, corr))
            .collect();
        self.inflight_cp.retain(|k, _| active.contains(k));
    }

    fn prune_inflight_sql(&mut self) {
        if self.inflight_sql.is_empty() {
            return;
        }
        if self.gathers.is_empty() && self.join_gathers.is_empty() {
            self.inflight_sql.clear();
            return;
        }
        let mut active = HashSet::with_capacity(self.gathers.len() + self.join_gathers.len());
        for g in self.gathers.values() {
            active.insert((g.conn_id, g.correlation));
        }
        for g in self.join_gathers.values() {
            active.insert((g.conn_id, g.correlation));
        }
        self.inflight_sql.retain(|k, _| active.contains(k));
    }
}

impl Handler for MemberHandler {
    fn on_msg(&mut self, src: usize, msg: Msg, outbox: &mut Vec<(usize, Msg)>) {
        match msg {
            Msg::BackupPut { op_id, .. } | Msg::BackupRemove { op_id, .. } => {
                apply(&self.store, &msg); // backup side: write locally, then ack
                outbox.push((src, Msg::Ack { op_id }));
            }
            Msg::Ack { op_id } => {
                if let Some((conn, resp)) = self.pending.ack(op_id, src) {
                    if let Some(gate) = self.sync_gates.remove(&op_id) {
                        gate.complete(true, None, Some(&self.broker));
                    } else {
                        self.broker.enqueue(conn, resp);
                    }
                    self.inflight_pending.remove(&op_id);
                }
            }
            Msg::Heartbeat {
                from_join_id,
                generation,
            } => {
                let ch = self
                    .coord
                    .on_heartbeat_msg(from_join_id, generation, outbox);
                self.apply_change(ch, outbox);
            }
            Msg::MemberView {
                generation,
                members,
            } => {
                let ch = self.coord.on_view(generation, members);
                self.apply_change(ch, outbox);
            }
            Msg::JoinRequest {
                uuid,
                host,
                client_port,
                member_port,
            } => {
                let info = MemberInfo::new(uuid, host, client_port, member_port, 0);
                let ch = self.coord.on_join(info, outbox);
                self.apply_change(ch, outbox);
            }
            Msg::Leave { uuid, join_id: _ } => {
                let ch = self.coord.on_leave(uuid, outbox);
                self.apply_change(ch, outbox);
            }
            Msg::MigrateChunk {
                generation,
                partition,
                entries,
            } => {
                if generation < self.coord.cluster.generation {
                    outbox.push((
                        src,
                        Msg::MigrateChunkAck {
                            generation,
                            partition,
                            ok: false,
                        },
                    ));
                } else {
                    for (map, key, val, ttl_ms, stamp) in entries {
                        self.store.apply_migrated(
                            &map,
                            &key,
                            &val,
                            ttl_ms,
                            stamp,
                            self.merge_latest,
                        );
                    }
                    outbox.push((
                        src,
                        Msg::MigrateChunkAck {
                            generation,
                            partition,
                            ok: true,
                        },
                    ));
                }
            }
            Msg::MigrateChunkAck {
                generation,
                partition,
                ok,
            } => {
                self.on_migrate_chunk_ack(src, generation, partition, ok, outbox);
            }
            Msg::BackupState { op_id, payload, .. } => {
                self.store.install_aux_state(&payload); // backup side: install aux state, then ack
                outbox.push((src, Msg::Ack { op_id }));
            }
            Msg::MigrateAux {
                generation,
                payload,
                ..
            } => {
                if generation >= self.coord.cluster.generation {
                    self.store.install_aux_state(&payload);
                }
            }
            Msg::BackupMm {
                op_id,
                name,
                key,
                values,
            } => {
                self.store.mm_install(&name, key, values);
                outbox.push((src, Msg::Ack { op_id }));
            }
            Msg::MigrateMm {
                generation,
                entries,
                ..
            } => {
                if generation >= self.coord.cluster.generation {
                    for (name, key, values) in entries {
                        self.store.mm_install(&name, key, values);
                    }
                }
            }
            Msg::MigrateEnd { generation, .. } => {
                if generation >= self.coord.cluster.generation {
                    outbox.push((src, Msg::MigrateEndAck { generation }));
                }
            }
            Msg::MigrateEndAck { generation } => {
                self.on_migrate_end_ack(src, generation, outbox);
            }
            Msg::Cp { payload } => {
                let deliveries = if let Some(cp) = self.cp.as_mut() {
                    cp.step(src, &payload, outbox); // untags the group + decodes
                    cp.drain_deliveries()
                } else {
                    Vec::new()
                };
                let had_deliveries = !deliveries.is_empty();
                for (conn, bytes) in deliveries {
                    self.broker.enqueue(conn, bytes);
                }
                self.prune_inflight_cp();
                if had_deliveries {
                    self.publish_cp_metrics();
                }
            }
            Msg::SqlScatter { req_id, sql } => {
                // Peer role: run the query over primary partitions only; always reply
                // (with explicit error payload on failure so coordinator never hangs).
                let payload = match self.sql_local(&sql) {
                    Ok((_, bytes)) => encode_partial_ok(bytes),
                    Err(err) => encode_partial_err(&err),
                };
                outbox.push((src, Msg::SqlPartial { req_id, payload }));
            }
            Msg::SqlPartial { req_id, payload } => {
                self.on_sql_partial(req_id, payload);
                self.prune_inflight_sql();
            }
            Msg::SqlJoinScatter {
                req_id,
                coordinator,
                sql,
                targets,
                left_key_col,
                right_key_col,
                left_is_json,
                right_is_json,
            } => {
                self.on_sql_join_scatter(
                    req_id,
                    coordinator,
                    sql,
                    targets,
                    JoinMeta {
                        left_key_col,
                        right_key_col,
                        left_is_json,
                        right_is_json,
                    },
                    outbox,
                );
            }
            Msg::SqlJoinShuffle {
                req_id,
                coordinator,
                expected_senders,
                sql,
                left_key_col: _,
                right_key_col: _,
                left_is_json: _,
                right_is_json: _,
                payload,
            } => {
                self.on_sql_join_shuffle(
                    SqlJoinShuffleArgs {
                        req_id,
                        coordinator,
                        expected_senders,
                        sql,
                        payload,
                    },
                    outbox,
                );
            }
            Msg::SqlJoinResult { req_id, payload } => {
                self.on_sql_join_result(req_id, payload);
                self.prune_inflight_sql();
            }
            Msg::MigrateStart { .. } | Msg::Hello { .. } => {}
        }
    }

    fn on_outbound_idle(&mut self, idle: bool) {
        self.outbound_idle = idle;
    }

    fn wants_flush(&self) -> bool {
        self.leaving
    }

    fn on_tick(&mut self, outbox: &mut Vec<(usize, Msg)>) -> bool {
        self.poll_resolved_peers();

        while let Some(mut raw_job) = self.rx.pop() {
            let mut inflight = None;
            while let MemberJob::Tracked { job, guard } = raw_job {
                inflight = inflight.or(Some(guard));
                raw_job = *job;
            }
            match raw_job {
                MemberJob::Replicate {
                    partition,
                    op_id,
                    msg,
                    conn_id,
                    response,
                    sync_gate,
                } => {
                    let guard = self.ensure_inflight(inflight);
                    let backups = self.coord.cluster.backups_of(partition);
                    if backups.is_empty() {
                        if let Some(gate) = sync_gate {
                            gate.complete(true, None, Some(&self.broker));
                        } else {
                            self.broker.enqueue(conn_id, response);
                        }
                    } else {
                        for b in &backups {
                            outbox.push((*b, msg.clone()));
                        }
                        if let Some(gate) = sync_gate {
                            self.sync_gates.insert(op_id, gate);
                        }
                        if let Some((conn, resp)) =
                            self.pending.register(op_id, &backups, conn_id, response)
                        {
                            if let Some(gate) = self.sync_gates.remove(&op_id) {
                                gate.complete(true, None, Some(&self.broker));
                            } else {
                                self.broker.enqueue(conn, resp);
                            }
                        } else if let Some(g) = guard {
                            self.inflight_pending.insert(op_id, g);
                        }
                    }
                }
                MemberJob::Membership(c) => {
                    let ch = self.coord.adopt_cluster(c, outbox);
                    self.apply_change(ch, outbox);
                }
                MemberJob::Promote(dead_idx) => {
                    let ch = self.coord.on_promote(dead_idx, outbox);
                    self.apply_change(ch, outbox);
                }
                MemberJob::CpSubmit {
                    group,
                    conn_id,
                    correlation,
                    resp_type,
                    kind,
                    command,
                } => {
                    let guard = self.ensure_inflight(inflight);
                    if let Some(cp) = self.cp.as_mut() {
                        if let Some(g) = guard {
                            self.inflight_cp.insert((conn_id, correlation), g);
                        }
                        cp.submit_to(
                            &group,
                            CpReplySpec {
                                conn: conn_id,
                                corr: correlation,
                                resp_type,
                                kind,
                            },
                            command,
                            outbox,
                        );
                    }
                }
                MemberJob::SqlScatter {
                    conn_id,
                    correlation,
                    sql,
                } => {
                    let guard = self.ensure_inflight(inflight);
                    if let Some(g) = guard {
                        self.inflight_sql.insert((conn_id, correlation), g);
                    }
                    self.start_sql_scatter(conn_id, correlation, sql, outbox);
                    self.prune_inflight_sql();
                }
                MemberJob::SqlJoin {
                    conn_id,
                    correlation,
                    sql,
                    left_key_col,
                    right_key_col,
                    left_is_json,
                    right_is_json,
                } => {
                    let guard = self.ensure_inflight(inflight);
                    if let Some(g) = guard {
                        self.inflight_sql.insert((conn_id, correlation), g);
                    }
                    self.start_sql_join(
                        SqlJoinReq {
                            conn_id,
                            correlation,
                            sql,
                            meta: JoinMeta {
                                left_key_col,
                                right_key_col,
                                left_is_json,
                                right_is_json,
                            },
                        },
                        outbox,
                    );
                    self.prune_inflight_sql();
                }
                MemberJob::GracefulLeave(done_tx) => {
                    if self.leaving {
                        let _ = done_tx.try_send(());
                    } else {
                        self.was_alive_at_leave = self.coord.self_is_alive();
                        let peers = self.coord.initiate_leave(outbox);
                        self.leaving = true;
                        self.leave_done = Some(done_tx);
                        self.leave_deadline = Some(Instant::now() + LEAVE_TIMEOUT);
                        self.leave_flushed_at = None;
                        self.leave_had_peers = !peers.is_empty();
                        self.leave_tick_count = 0;
                    }
                }
                MemberJob::ResolvedPeers(resolved) => {
                    self.apply_resolved_peers(resolved);
                }
                MemberJob::DiscoveredPeers(discovered) => {
                    self.apply_discovered_peers(discovered);
                }
                MemberJob::Tracked { .. } => {}
            }
        }
        self.sweep_sql_timeouts();
        self.prune_inflight_sql();
        for (op_id, conn, timeout_err) in self.pending.sweep_expired_with_ids(ACK_TIMEOUT_TICKS) {
            if let Some(gate) = self.sync_gates.remove(&op_id) {
                gate.complete(false, Some(timeout_err), Some(&self.broker));
            } else {
                self.broker.enqueue(conn, timeout_err);
            }
            self.inflight_pending.remove(&op_id);
        }
        self.tick_migrations(outbox);
        // Drive the CP subsystem's clock and flush any committed client replies.
        let cp_deliveries = if let Some(cp) = self.cp.as_mut() {
            cp.tick(outbox);
            cp.drain_deliveries()
        } else {
            Vec::new()
        };
        let had_cp_deliveries = !cp_deliveries.is_empty();
        for (conn, bytes) in cp_deliveries {
            self.broker.enqueue(conn, bytes);
        }
        self.prune_inflight_cp();

        self.dns_tick = self.dns_tick.wrapping_add(1);
        if had_cp_deliveries || self.dns_tick.is_multiple_of(50) {
            self.publish_cp_metrics();
        }
        if !self.leaving
            && self.dns_resolver.is_some()
            && ((self.dns_tick.is_multiple_of(250) && self.has_unresolved_hostnames())
                || (self.dns_tick.is_multiple_of(2000) && self.has_any_hostnames()))
        {
            self.sync_peers();
        }

        let ch = self.coord.on_tick(outbox);
        self.apply_change(ch, outbox);

        if self.leaving {
            self.leave_tick_count = self.leave_tick_count.saturating_add(1);
            let view_excluded = self.was_alive_at_leave && !self.coord.self_is_alive();
            let deadline_hit = self.leave_deadline.is_some_and(|d| Instant::now() >= d);
            let flushed_grace = if !self.leave_had_peers {
                true
            } else if self.leave_tick_count >= 2 && self.outbound_idle {
                let flushed_at = *self.leave_flushed_at.get_or_insert_with(Instant::now);
                flushed_at.elapsed() >= LEAVE_FLUSH_GRACE
            } else {
                false
            };
            if view_excluded || deadline_hit || flushed_grace {
                if let Some(tx) = self.leave_done.take() {
                    let _ = tx.try_send(());
                }
                return false;
            }
        }
        true
    }
}
