use crate::cluster_coordinator::Coordinator;
use crate::events::EventBroker;
use crate::member_thread::cp_driver::{CpReplySpec, CpState};
use crate::member_thread::migration_driver::MigrationState;
use crate::member_thread::replicator::{ClusterEvent, MemberJob};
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
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use store::Store;

/// ~5 s at the transport's 1 ms tick: a write whose backups never ack expires
/// with a `TimeoutException` rather than wedging or falsely succeeding.
const ACK_TIMEOUT_TICKS: u32 = 5000;

pub(crate) struct MemberHandler {
    pub(super) store: Arc<Store>,
    pub(super) broker: Arc<EventBroker>,
    rx: spsc::Consumer<MemberJob>,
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
}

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

impl MemberHandler {
    /// Assemble a handler from its collaborators. Shared by the production
    /// [`super::spawn`] path and the deterministic simulation harness (`sim`), so both
    /// exercise the identical state machine.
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
        let resolved_idx = coord.self_index().unwrap_or(self_index);
        MemberHandler {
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
        }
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
    }

    /// The membership view this member currently believes (test/sim only).
    #[cfg(test)]
    pub(crate) fn cluster(&self) -> &crate::membership::Cluster {
        &self.coord.cluster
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
                for (conn, bytes) in deliveries {
                    self.broker.enqueue(conn, bytes);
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
            }
            Msg::MigrateStart { .. } | Msg::Hello { .. } => {}
        }
    }

    fn on_tick(&mut self, outbox: &mut Vec<(usize, Msg)>) -> bool {
        while let Some(job) = self.rx.pop() {
            match job {
                MemberJob::Replicate {
                    partition,
                    op_id,
                    msg,
                    conn_id,
                    response,
                    sync_gate,
                } => {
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
                    if let Some(cp) = self.cp.as_mut() {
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
                    self.start_sql_scatter(conn_id, correlation, sql, outbox);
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
                }
            }
        }
        self.sweep_sql_timeouts();
        for (op_id, conn, timeout_err) in self.pending.sweep_expired_with_ids(ACK_TIMEOUT_TICKS) {
            if let Some(gate) = self.sync_gates.remove(&op_id) {
                gate.complete(false, Some(timeout_err), Some(&self.broker));
            } else {
                self.broker.enqueue(conn, timeout_err);
            }
        }
        self.tick_migrations(outbox);
        // Drive the CP subsystem's clock and flush any committed client replies.
        let cp_deliveries = if let Some(cp) = self.cp.as_mut() {
            cp.tick(outbox);
            cp.drain_deliveries()
        } else {
            Vec::new()
        };
        for (conn, bytes) in cp_deliveries {
            self.broker.enqueue(conn, bytes);
        }
        let ch = self.coord.on_tick(outbox);
        self.apply_change(ch, outbox);
        true
    }
}
