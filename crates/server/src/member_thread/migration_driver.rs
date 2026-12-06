use crate::handlers::PARTITION_COUNT;
use crate::member_thread::handler::MemberHandler;
use crate::member_thread::replicator::ClusterEvent;
use member::wire::{MigrateEntry, Msg};
use std::collections::{HashMap, HashSet};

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

impl MemberHandler {
    /// Forward the current membership view to the reactor.
    pub(super) fn emit_view(&mut self) {
        let (generation, members) = self.coord.view_recs();
        let _ = self.events.push(ClusterEvent {
            generation,
            members,
        });
    }

    /// Refresh the transport's peer addresses from the current cluster (so a
    /// runtime-joined member becomes reachable).
    pub(super) fn sync_peers(&self) {
        let mut p = self.peers.borrow_mut();
        p.retain(|&idx, _| idx < self.coord.cluster.len());
        for (i, m) in self.coord.cluster.members.iter().enumerate() {
            if let Ok(addr) = format!("{}:{}", m.host, m.member_port).parse() {
                p.insert(i, addr);
            }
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
