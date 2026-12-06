use crate::handlers::PARTITION_COUNT;
use crate::member_thread::handler::MemberHandler;
use crate::member_thread::replicator::ClusterEvent;
use crate::membership::MemberInfo;
use member::wire::{MigrateEntry, Msg};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::mpsc::{self, SyncSender};

/// Entries per MigrateChunk.
const MIG_CHUNK: usize = 256;
/// Initial retry backoff in ~1 ms member ticks.
const INITIAL_MIG_BACKOFF: u32 = 8;
const MAX_MIG_BACKOFF: u32 = 160;
const MAX_MIG_RETRIES: u32 = 20;

#[derive(Clone, Copy, PartialEq, Eq)]
enum MigPhase {
    SendingChunk(usize),
    ReadyForEnd,
    AwaitingEndAck,
    Done,
    Aborted,
}

struct MigTask {
    generation: u64,
    partition: i32,
    dest: usize,
    chunks: Vec<Vec<MigrateEntry>>,
    aux: Vec<u8>,
    mm: Vec<(String, Vec<u8>, Vec<Vec<u8>>)>,
    migrated_keys: Vec<(String, Vec<u8>, u64)>,
    phase: MigPhase,
    age: u32,
    backoff: u32,
    retries: u32,
}

#[derive(Default)]
pub(super) struct MigrationState {
    active_gen: u64,
    tasks: Vec<MigTask>,
}

pub(super) struct DnsResolverHandle {
    pub(super) req_tx: SyncSender<Vec<(usize, String, i32)>>,
    pub(super) res_rx: spsc::Consumer<Vec<(usize, SocketAddr)>>,
}

pub(crate) fn parse_literal_addr(host: &str, port: i32) -> Option<SocketAddr> {
    let port_u16 = u16::try_from(port).ok()?;
    let trimmed = host.trim();
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return Some(SocketAddr::new(ip, port_u16));
    }
    if let Some(inner) = trimmed.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        if let Ok(ip) = inner.parse::<IpAddr>() {
            return Some(SocketAddr::new(ip, port_u16));
        }
    }
    None
}

/// Resolve `(host, port)` off-thread via `ToSocketAddrs`, preferring IPv4 or
/// IPv6 matching `prefer_ipv6` and falling back to the first resolved address.
pub(crate) fn resolve_host_port(host: &str, port: u16, prefer_ipv6: bool) -> Option<SocketAddr> {
    if let Some(addr) = parse_literal_addr(host, port as i32) {
        return Some(addr);
    }
    let trimmed = host.trim();
    if trimmed.is_empty() || port == 0 {
        return None;
    }
    let addrs: Vec<SocketAddr> = (trimmed, port).to_socket_addrs().ok()?.collect();
    if addrs.is_empty() {
        return None;
    }
    addrs
        .iter()
        .copied()
        .find(|a| a.is_ipv6() == prefer_ipv6)
        .or_else(|| addrs.first().copied())
}

pub(super) fn start_dns_resolver(prefer_ipv6: bool) -> DnsResolverHandle {
    let (req_tx, req_rx) = mpsc::sync_channel::<Vec<(usize, String, i32)>>(4);
    let (mut res_tx, res_rx) = spsc::channel::<Vec<(usize, SocketAddr)>>(64);
    let _ = std::thread::Builder::new()
        .name("bonsai-dns-resolver".into())
        .spawn(move || {
            while let Ok(mut batch) = req_rx.recv() {
                while let Ok(newer) = req_rx.try_recv() {
                    batch = newer;
                }
                let mut resolved = Vec::new();
                for (idx, host, port) in batch {
                    if let Ok(p) = u16::try_from(port) {
                        if let Some(addr) = resolve_host_port(&host, p, prefer_ipv6) {
                            resolved.push((idx, addr));
                        }
                    }
                }
                if !resolved.is_empty() {
                    let _ = res_tx.push(resolved);
                }
            }
        });
    DnsResolverHandle { req_tx, res_rx }
}

impl MemberHandler {
    /// Forward the current membership view to the reactor(s), update
    /// `SharedCluster`, push `cluster_view` events to listeners, and wake reactors.
    pub(super) fn emit_view(&mut self) {
        let (generation, members) = self.coord.view_recs();
        let _ = self.events.push(ClusterEvent {
            generation,
            members,
        });
        if let Some(shared) = &self.shared_cluster {
            shared.update(&self.coord.cluster);
        }
        let listeners = self.broker.cluster_view_listeners();
        if !listeners.is_empty() {
            let mut mv = codecs::cluster_view::members_view_event(
                self.coord.cluster.member_list_version,
                &self.coord.cluster.member_tuples(),
            );
            let mut pv = codecs::cluster_view::partitions_view_event(
                self.coord.cluster.partition_list_version,
                &self.coord.cluster.partition_table(),
            );
            for (conn, corr) in listeners {
                protocol::message::set_correlation_id(&mut mv, corr);
                protocol::message::set_correlation_id(&mut pv, corr);
                self.broker
                    .enqueue(conn, protocol::frame::write_message(&mv));
                self.broker
                    .enqueue(conn, protocol::frame::write_message(&pv));
            }
        }
        self.broker.wake_reactors();
    }

    /// Refresh the transport's peer addresses from the current cluster. Literal
    /// IP addresses are applied immediately; hostnames are queued to the
    /// off-thread DNS resolver so the `io_uring` loop never blocks on DNS.
    pub(super) fn sync_peers(&self) {
        let mut to_resolve = Vec::new();
        {
            let mut p = self.peers.borrow_mut();
            p.retain(|&idx, _| idx < self.coord.cluster.len());
            for (i, m) in self.coord.cluster.members.iter().enumerate() {
                if let Some(addr) = parse_literal_addr(&m.host, m.member_port) {
                    p.insert(i, addr);
                } else if !m.host.trim().is_empty() && m.member_port > 0 {
                    to_resolve.push((i, m.host.clone(), m.member_port));
                }
            }
        }
        if !to_resolve.is_empty() {
            if let Some(resolver) = &self.dns_resolver {
                let _ = resolver.req_tx.try_send(to_resolve);
            }
        }
    }

    pub(super) fn poll_resolved_peers(&mut self) {
        let mut batches = Vec::new();
        if let Some(resolver) = self.dns_resolver.as_mut() {
            while let Some(batch) = resolver.res_rx.pop() {
                batches.push(batch);
            }
        }
        for batch in batches {
            self.apply_resolved_peers(batch);
        }
    }

    pub(super) fn apply_resolved_peers(&mut self, resolved: Vec<(usize, SocketAddr)>) {
        let mut p = self.peers.borrow_mut();
        for (idx, addr) in resolved {
            if idx < self.coord.cluster.len() {
                p.insert(idx, addr);
            }
        }
    }

    pub(super) fn has_unresolved_hostnames(&self) -> bool {
        let p = self.peers.borrow();
        self.coord.cluster.members.iter().enumerate().any(|(i, m)| {
            parse_literal_addr(&m.host, m.member_port).is_none()
                && !m.host.trim().is_empty()
                && m.member_port > 0
                && !p.contains_key(&i)
        })
    }

    pub(super) fn has_any_hostnames(&self) -> bool {
        self.coord.cluster.members.iter().any(|m| {
            parse_literal_addr(&m.host, m.member_port).is_none()
                && !m.host.trim().is_empty()
                && m.member_port > 0
        })
    }

    pub(super) fn apply_discovered_peers(&mut self, discovered: Vec<(SocketAddr, u16, u16)>) {
        if self.coord.is_leaving() {
            return;
        }
        if self.coord.cluster.live_count() != 1
            || (self.coord.cluster.len() > 1 && self.coord.is_joined())
        {
            return;
        }
        let Some(self_info) = self.coord.self_info() else {
            return;
        };
        let self_idx = self.current_self_index();
        let self_ip = parse_literal_addr(&self_info.host, self_info.member_port)
            .map(|a| a.ip())
            .or_else(|| self.peers.borrow().get(&self_idx).map(|a| a.ip()));

        let mut candidates: Vec<(SocketAddr, u16, u16)> = discovered
            .into_iter()
            .filter(|(addr, _cp, mp)| {
                if let Some(sip) = self_ip {
                    if addr.ip() == sip && (*mp as i32) == self_info.member_port {
                        return false;
                    }
                    (addr.ip(), *mp) < (sip, self_info.member_port as u16)
                } else {
                    true
                }
            })
            .collect();

        candidates.sort_by_key(|(addr, cp, mp)| (addr.ip(), *mp, *cp));
        candidates.dedup_by_key(|(addr, _cp, mp)| (addr.ip(), *mp));

        if candidates.is_empty() {
            return;
        }

        let seed_peers: Vec<MemberInfo> = candidates
            .into_iter()
            .enumerate()
            .map(|(idx, (addr, cp, mp))| {
                MemberInfo::new(
                    (0, idx as i64),
                    addr.ip().to_string(),
                    cp as i32,
                    mp as i32,
                    idx as u64,
                )
            })
            .collect();

        if self.coord.reset_to_join(seed_peers, self_info) {
            self.sync_peers();
        }
    }

    /// React to a membership change: resolve dynamic self_index, refresh peers,
    /// notify the reactor, and schedule reliable acknowledged migrations.
    pub(super) fn apply_change(
        &mut self,
        ch: crate::cluster_coordinator::Change,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        if !ch.changed {
            return;
        }
        if let Some(idx) = self.coord.self_index() {
            self.self_index = idx;
            if let Some(h) = &self.transport_self_index {
                h.set(idx);
            }
            if let Some(cp) = self.cp.as_mut() {
                cp.update_self_index(idx);
            }
        }
        self.sync_peers();
        self.emit_view();
        if ch.migrations.is_empty() {
            return;
        }

        let generation = self.coord.cluster.generation;
        self.migrations.active_gen = generation;
        self.migrations.tasks.clear();

        // Bucket live entries (preserving remaining TTL and HLC stamp) by partition.
        let mut by_part: HashMap<i32, Vec<MigrateEntry>> = HashMap::new();
        for (map, key, val, ttl_ms, stamp) in self.store.all_entries_with_ttl() {
            let p = serialization::partition_id(&key, PARTITION_COUNT);
            by_part
                .entry(p)
                .or_default()
                .push((map, key, val, ttl_ms, stamp));
        }

        for (partition, dest) in ch.migrations {
            let entries = by_part.get(&partition).cloned().unwrap_or_default();
            let migrated_keys: Vec<(String, Vec<u8>, u64)> = entries
                .iter()
                .map(|(m, k, _, _, s)| (m.clone(), k.clone(), *s))
                .collect();
            let chunks: Vec<Vec<MigrateEntry>> = if entries.is_empty() {
                Vec::new()
            } else {
                entries.chunks(MIG_CHUNK).map(|c| c.to_vec()).collect()
            };
            let aux = self
                .store
                .aux_state_for_partition(partition, PARTITION_COUNT);
            let mm = self
                .store
                .mm_entries_for_partition(partition, PARTITION_COUNT);

            outbox.push((
                dest,
                Msg::MigrateStart {
                    generation,
                    partition,
                },
            ));

            let phase = if let Some(first) = chunks.first() {
                outbox.push((
                    dest,
                    Msg::MigrateChunk {
                        generation,
                        partition,
                        entries: first.clone(),
                    },
                ));
                MigPhase::SendingChunk(0)
            } else {
                if !aux.is_empty() {
                    outbox.push((
                        dest,
                        Msg::MigrateAux {
                            generation,
                            partition,
                            payload: aux.clone(),
                        },
                    ));
                }
                if !mm.is_empty() {
                    outbox.push((
                        dest,
                        Msg::MigrateMm {
                            generation,
                            partition,
                            entries: mm.clone(),
                        },
                    ));
                }
                MigPhase::ReadyForEnd
            };

            self.migrations.tasks.push(MigTask {
                generation,
                partition,
                dest,
                chunks,
                aux,
                mm,
                migrated_keys,
                phase,
                age: 0,
                backoff: INITIAL_MIG_BACKOFF,
                retries: 0,
            });
        }

        self.pump_migration_ends(outbox);
    }

    /// Ensure at most one `MigrateEnd` per destination is awaiting `MigrateEndAck`
    /// so `MigrateEndAck { generation }` unambiguously identifies the finished
    /// partition for that peer.
    fn pump_migration_ends(&mut self, outbox: &mut Vec<(usize, Msg)>) {
        let mut busy_dests: HashSet<usize> = self
            .migrations
            .tasks
            .iter()
            .filter(|t| t.phase == MigPhase::AwaitingEndAck)
            .map(|t| t.dest)
            .collect();

        for t in &mut self.migrations.tasks {
            if t.phase == MigPhase::ReadyForEnd && !busy_dests.contains(&t.dest) {
                t.phase = MigPhase::AwaitingEndAck;
                t.age = 0;
                t.backoff = INITIAL_MIG_BACKOFF;
                t.retries = 0;
                busy_dests.insert(t.dest);
                outbox.push((
                    t.dest,
                    Msg::MigrateEnd {
                        generation: t.generation,
                        partition: t.partition,
                    },
                ));
            }
        }
    }

    /// Handle a receiver's `MigrateChunkAck`.
    pub(super) fn on_migrate_chunk_ack(
        &mut self,
        src: usize,
        generation: u64,
        partition: i32,
        ok: bool,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        if generation != self.migrations.active_gen {
            return;
        }
        if !ok {
            for t in &mut self.migrations.tasks {
                if t.dest == src && t.partition == partition && t.generation == generation {
                    t.phase = MigPhase::Aborted;
                }
            }
            self.migrations
                .tasks
                .retain(|t| t.phase != MigPhase::Aborted);
            return;
        }

        let mut promoted = false;
        for t in &mut self.migrations.tasks {
            if t.dest == src && t.partition == partition && t.generation == generation {
                if let MigPhase::SendingChunk(idx) = t.phase {
                    let next = idx + 1;
                    t.age = 0;
                    t.backoff = INITIAL_MIG_BACKOFF;
                    t.retries = 0;
                    if next < t.chunks.len() {
                        t.phase = MigPhase::SendingChunk(next);
                        outbox.push((
                            src,
                            Msg::MigrateChunk {
                                generation,
                                partition,
                                entries: t.chunks[next].clone(),
                            },
                        ));
                    } else {
                        if !t.aux.is_empty() {
                            outbox.push((
                                src,
                                Msg::MigrateAux {
                                    generation,
                                    partition,
                                    payload: t.aux.clone(),
                                },
                            ));
                        }
                        if !t.mm.is_empty() {
                            outbox.push((
                                src,
                                Msg::MigrateMm {
                                    generation,
                                    partition,
                                    entries: t.mm.clone(),
                                },
                            ));
                        }
                        t.phase = MigPhase::ReadyForEnd;
                        promoted = true;
                    }
                    break;
                }
            }
        }
        if promoted {
            self.pump_migration_ends(outbox);
        }
    }

    /// Handle a receiver's `MigrateEndAck`. Deletes the migrated partition from
    /// this old owner ONLY AFTER all destinations for that partition have acked
    /// `MigrateEndAck` and this member is no longer a holder.
    pub(super) fn on_migrate_end_ack(
        &mut self,
        src: usize,
        generation: u64,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        if generation != self.migrations.active_gen {
            return;
        }
        let mut finished_partition = None;
        for t in &mut self.migrations.tasks {
            if t.dest == src && t.generation == generation && t.phase == MigPhase::AwaitingEndAck {
                t.phase = MigPhase::Done;
                finished_partition = Some(t.partition);
                break;
            }
        }
        if let Some(partition) = finished_partition {
            let all_done = self
                .migrations
                .tasks
                .iter()
                .filter(|t| t.partition == partition)
                .all(|t| t.phase == MigPhase::Done);
            if all_done {
                if !crate::migration::is_holder(
                    &self.coord.cluster,
                    partition,
                    self.coord.self_uuid(),
                ) {
                    let mut to_remove_keys = Vec::new();
                    let mut to_remove_mm = Vec::new();
                    for t in &self.migrations.tasks {
                        if t.partition == partition {
                            to_remove_keys.extend(t.migrated_keys.iter().cloned());
                            to_remove_mm.extend(
                                t.mm.iter()
                                    .map(|(name, key, _)| (name.clone(), key.clone())),
                            );
                        }
                    }
                    for (map, key, stamp) in to_remove_keys {
                        self.store.remove_merge(&map, &key, stamp.saturating_add(1));
                    }
                    for (name, key) in to_remove_mm {
                        self.store.mm_install(&name, key, Vec::new());
                    }
                }
                self.migrations.tasks.retain(|t| t.partition != partition);
            }
        }
        self.pump_migration_ends(outbox);
    }

    /// Advance retry timers on in-flight migration tasks and retry with backoff.
    pub(super) fn tick_migrations(&mut self, outbox: &mut Vec<(usize, Msg)>) {
        if self.migrations.tasks.is_empty() {
            return;
        }
        let alive = &self.coord.cluster.alive;
        self.migrations
            .tasks
            .retain(|t| alive.get(t.dest).copied().unwrap_or(false));

        for t in &mut self.migrations.tasks {
            match t.phase {
                MigPhase::SendingChunk(idx) => {
                    t.age += 1;
                    if t.age >= t.backoff {
                        t.age = 0;
                        t.retries += 1;
                        if t.retries > MAX_MIG_RETRIES {
                            t.phase = MigPhase::Aborted;
                        } else {
                            t.backoff = (t.backoff * 2).min(MAX_MIG_BACKOFF);
                            if idx == 0 {
                                outbox.push((
                                    t.dest,
                                    Msg::MigrateStart {
                                        generation: t.generation,
                                        partition: t.partition,
                                    },
                                ));
                            }
                            outbox.push((
                                t.dest,
                                Msg::MigrateChunk {
                                    generation: t.generation,
                                    partition: t.partition,
                                    entries: t.chunks[idx].clone(),
                                },
                            ));
                        }
                    }
                }
                MigPhase::AwaitingEndAck => {
                    t.age += 1;
                    if t.age >= t.backoff {
                        t.age = 0;
                        t.retries += 1;
                        if t.retries > MAX_MIG_RETRIES {
                            t.phase = MigPhase::Aborted;
                        } else {
                            t.backoff = (t.backoff * 2).min(MAX_MIG_BACKOFF);
                            if !t.aux.is_empty() {
                                outbox.push((
                                    t.dest,
                                    Msg::MigrateAux {
                                        generation: t.generation,
                                        partition: t.partition,
                                        payload: t.aux.clone(),
                                    },
                                ));
                            }
                            if !t.mm.is_empty() {
                                outbox.push((
                                    t.dest,
                                    Msg::MigrateMm {
                                        generation: t.generation,
                                        partition: t.partition,
                                        entries: t.mm.clone(),
                                    },
                                ));
                            }
                            outbox.push((
                                t.dest,
                                Msg::MigrateEnd {
                                    generation: t.generation,
                                    partition: t.partition,
                                },
                            ));
                        }
                    }
                }
                MigPhase::ReadyForEnd | MigPhase::Done | MigPhase::Aborted => {}
            }
        }
        self.migrations
            .tasks
            .retain(|t| t.phase != MigPhase::Aborted);
        self.pump_migration_ends(outbox);
    }
}
