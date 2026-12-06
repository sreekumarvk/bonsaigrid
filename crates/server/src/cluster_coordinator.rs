//! Cluster coordination on the member thread: heartbeats, deadline-based failure
//! detection, master election, dynamic join, and migration scheduling.
//!
//! Runs inside the member transport `Handler`. Owns this member's `Cluster` copy.
//! Self is identified by its **uuid** (stable across join-id assignment). Each
//! entry point mutates the cluster, pushes outgoing messages to the transport
//! outbox, and returns a [`Change`] telling the member thread whether the view
//! changed and which partitions this member must now migrate out.

use crate::membership::{Cluster, MemberInfo};
use crate::migration;
use member::wire::{MemberRec, Msg};
use std::collections::HashMap;

const PARTITION_COUNT: i32 = crate::handlers::PARTITION_COUNT;

/// Result of a coordination step.
#[derive(Default)]
pub struct Change {
    pub changed: bool,
    /// `(partition, dest_member_index)` this member must stream out.
    pub migrations: Vec<(i32, usize)>,
}

pub struct Coordinator {
    pub cluster: Cluster,
    self_uuid: (i64, i64),
    /// join_id -> last tick a heartbeat was seen.
    last_seen: HashMap<u64, u64>,
    /// Highest generation observed from any peer (ensures healed views win).
    max_peer_gen: u64,
    tick: u64,
    hb_interval: u64,
    hb_timeout: u64,
    last_hb_sent: u64,
    /// Set on a joining member until the master admits it.
    pending_join: Option<MemberInfo>,
    joined: bool,
    /// Set once graceful departure begins; suppresses Heartbeat and JoinRequest.
    leaving: bool,
    /// Round-robin cursor for JoinRequest target rotation across peers.
    join_cursor: usize,
}

impl Coordinator {
    pub fn new(
        cluster: Cluster,
        self_uuid: (i64, i64),
        hb_interval: u64,
        hb_timeout: u64,
    ) -> Coordinator {
        // Initialize last_seen for all initial live peers at tick 0 so a member
        // that is dead from startup is detected after hb_timeout ticks. (A
        // dynamically joining member clears this via set_pending_join until admitted.)
        let mut last_seen = HashMap::new();
        for (m, &alive) in cluster.members.iter().zip(&cluster.alive) {
            if alive && m.uuid != self_uuid {
                last_seen.insert(m.join_id, 0);
            }
        }
        Coordinator {
            cluster,
            self_uuid,
            last_seen,
            max_peer_gen: 0,
            tick: 0,
            hb_interval,
            hb_timeout,
            last_hb_sent: 0,
            pending_join: None,
            joined: true,
            leaving: false,
            join_cursor: 0,
        }
    }

    pub fn self_uuid(&self) -> (i64, i64) {
        self.self_uuid
    }

    pub fn self_index(&self) -> Option<usize> {
        self.cluster.index_of_uuid(self.self_uuid)
    }

    pub fn is_leaving(&self) -> bool {
        self.leaving
    }

    pub fn is_joined(&self) -> bool {
        self.joined
    }

    pub fn self_is_alive(&self) -> bool {
        self.cluster
            .index_of_uuid(self.self_uuid)
            .is_some_and(|i| self.cluster.alive[i])
    }

    pub fn self_info(&self) -> Option<MemberInfo> {
        self.pending_join
            .clone()
            .or_else(|| self.self_index().map(|i| self.cluster.members[i].clone()))
    }

    /// Mark this member as a joiner that must request admission from the master.
    pub fn set_pending_join(&mut self, info: MemberInfo) {
        self.pending_join = Some(info);
        self.joined = false;
        self.join_cursor = 0;
        self.last_seen.clear();
    }

    /// Rebase an isolated single-node cluster into a joiner targeting newly
    /// discovered lower-IP seed peers. Resets `cluster.generation = 0` so the
    /// remote master's `MemberView` (`generation >= 1`) is always accepted.
    pub fn reset_to_join(&mut self, seed_peers: Vec<MemberInfo>, self_info: MemberInfo) -> bool {
        if self.leaving || seed_peers.is_empty() {
            return false;
        }
        if self.cluster.live_count() != 1 || (self.cluster.len() > 1 && self.joined) {
            return false;
        }
        let n = seed_peers.len();
        self.cluster.members = seed_peers;
        self.cluster.alive = vec![true; n];
        self.cluster.generation = 0;
        self.max_peer_gen = 0;
        self.set_pending_join(self_info);
        true
    }

    /// Begin graceful departure: stop emitting heartbeats and join requests
    /// (preventing in-flight heartbeats from reviving this node) and broadcast
    /// `Msg::Leave` to all currently alive peers.
    pub fn initiate_leave(&mut self, outbox: &mut Vec<(usize, Msg)>) -> Vec<usize> {
        self.leaving = true;
        self.pending_join = None;
        let uuid = self.self_uuid;
        let join_id = self.self_join_id();
        let peers = self.alive_peer_indices();
        for &i in &peers {
            outbox.push((i, Msg::Leave { uuid, join_id }));
        }
        peers
    }

    /// Handle an inbound `Msg::Leave` from `uuid`. If this node is the current
    /// master (or becomes the successor master because the previous master is
    /// leaving), immediately tombstone `uuid`, broadcast `Msg::MemberView` to
    /// remaining alive peers, and return restore-K migrations.
    pub fn on_leave(&mut self, uuid: (i64, i64), outbox: &mut Vec<(usize, Msg)>) -> Change {
        if self.leaving || !self.joined || uuid == self.self_uuid {
            return Change::default();
        }
        let Some(idx) = self.cluster.index_of_uuid(uuid) else {
            return Change::default();
        };
        if !self.cluster.alive[idx] {
            return Change::default();
        }
        if self.master_after_removing(&[uuid]) != Some(self.self_uuid) {
            return Change::default();
        }
        let old = self.cluster.clone();
        let leaving_jid = self.cluster.members[idx].join_id;
        if !self.cluster.remove_member_by_uuid(uuid) {
            return Change::default();
        }
        self.last_seen.remove(&leaving_jid);
        self.broadcast_view(outbox);
        Change {
            changed: true,
            migrations: self.outgoing(&old),
        }
    }

    fn self_join_id(&self) -> u64 {
        self.cluster
            .index_of_uuid(self.self_uuid)
            .map(|i| self.cluster.members[i].join_id)
            .unwrap_or(0)
    }

    fn alive_peer_indices(&self) -> Vec<usize> {
        (0..self.cluster.len())
            .filter(|&i| self.cluster.alive[i] && self.cluster.members[i].uuid != self.self_uuid)
            .collect()
    }

    fn all_peer_indices(&self) -> Vec<usize> {
        (0..self.cluster.len())
            .filter(|&i| self.cluster.members[i].uuid != self.self_uuid)
            .collect()
    }

    fn recs(&self) -> Vec<MemberRec> {
        self.cluster
            .members
            .iter()
            .zip(&self.cluster.alive)
            .map(|(m, &alive)| MemberRec {
                uuid: m.uuid,
                host: m.host.clone(),
                client_port: m.client_port,
                member_port: m.member_port,
                join_id: m.join_id,
                alive,
            })
            .collect()
    }

    pub fn view_recs(&self) -> (u64, Vec<MemberRec>) {
        (self.cluster.generation, self.recs())
    }

    fn is_master(&self) -> bool {
        self.cluster.master().map(|i| self.cluster.members[i].uuid) == Some(self.self_uuid)
    }

    fn broadcast_view(&self, outbox: &mut Vec<(usize, Msg)>) {
        let generation = self.cluster.generation;
        let recs = self.recs();
        for i in self.alive_peer_indices() {
            outbox.push((
                i,
                Msg::MemberView {
                    generation,
                    members: recs.clone(),
                },
            ));
        }
    }

    /// Migrations this member must send after a change from `old` to the current
    /// cluster (covers join, death-rebalance, and restore-K).
    fn outgoing(&self, old: &Cluster) -> Vec<(i32, usize)> {
        migration::plan(old, &self.cluster, PARTITION_COUNT, self.self_uuid)
    }

    pub fn on_heartbeat(&mut self, from_join_id: u64, generation: u64) {
        let mut ignored = Vec::new();
        let _ = self.on_heartbeat_msg(from_join_id, generation, &mut ignored);
    }

    /// Process a peer heartbeat, including split-brain heal/rejoin detection:
    /// - If a tombstoned peer is reachable again, the quorum-holding master (or
    ///   lower-join_id side when neither has quorum) revives it with a strictly
    ///   higher generation, broadcasts the healed view, and plans migrations.
    /// - A minority / higher-join_id side sends a `JoinRequest` to prompt view
    ///   convergence if needed.
    pub fn on_heartbeat_msg(
        &mut self,
        from_join_id: u64,
        generation: u64,
        outbox: &mut Vec<(usize, Msg)>,
    ) -> Change {
        if self.leaving {
            return Change::default();
        }
        self.last_seen.insert(from_join_id, self.tick);
        self.max_peer_gen = self.max_peer_gen.max(generation);

        let Some(peer_idx) = self.cluster.index_of_join(from_join_id) else {
            return Change::default();
        };
        if self.cluster.alive[peer_idx] {
            if self.is_master() {
                if generation > self.cluster.generation {
                    // A peer is at a higher generation (e.g. it started earlier
                    // and tombstoned us while we were offline). Advance master
                    // generation above `max_peer_gen` and push our view so it converges.
                    self.cluster.generation = self.max_peer_gen + 1;
                    self.cluster.member_list_version += 1;
                    self.cluster.partition_list_version += 1;
                    outbox.push((
                        peer_idx,
                        Msg::MemberView {
                            generation: self.cluster.generation,
                            members: self.recs(),
                        },
                    ));
                } else if generation < self.cluster.generation {
                    outbox.push((
                        peer_idx,
                        Msg::MemberView {
                            generation: self.cluster.generation,
                            members: self.recs(),
                        },
                    ));
                }
            }
            return Change::default();
        }

        // The sender is marked dead (tombstoned) in our view -> split-brain heal
        // or staggered/restarted peer.
        if self.is_master() && (self.cluster.has_quorum() || self.self_join_id() < from_join_id) {
            let old = self.cluster.clone();
            let peer_uuid = self.cluster.members[peer_idx].uuid;
            if self
                .cluster
                .revive_member_by_uuid(peer_uuid, self.max_peer_gen)
            {
                self.last_seen.insert(from_join_id, self.tick);
                self.broadcast_view(outbox);
                return Change {
                    changed: true,
                    migrations: self.outgoing(&old),
                };
            }
        } else if !self.cluster.has_quorum() && from_join_id < self.self_join_id() {
            if let Some(self_idx) = self.self_index() {
                let me = &self.cluster.members[self_idx];
                outbox.push((
                    peer_idx,
                    Msg::JoinRequest {
                        uuid: me.uuid,
                        host: me.host.clone(),
                        client_port: me.client_port,
                        member_port: me.member_port,
                    },
                ));
            }
        }
        Change::default()
    }

    /// Master handling a JoinRequest: admit the member, broadcast the new view,
    /// and plan the migrations the join requires.
    pub fn on_join(&mut self, info: MemberInfo, outbox: &mut Vec<(usize, Msg)>) -> Change {
        if self.leaving || !self.is_master() {
            return Change::default(); // only an active master admits members
        }
        let old = self.cluster.clone();
        let added = self.cluster.add_member(info).is_some();
        if added {
            if self.cluster.generation <= self.max_peer_gen {
                self.cluster.generation = self.max_peer_gen + 1;
            }
            for (m, &alive) in self.cluster.members.iter().zip(&self.cluster.alive) {
                if alive && m.uuid != self.self_uuid {
                    self.last_seen.insert(m.join_id, self.tick);
                }
            }
        } else if self.cluster.generation <= self.max_peer_gen {
            self.cluster.generation = self.max_peer_gen + 1;
            self.cluster.member_list_version += 1;
            self.cluster.partition_list_version += 1;
        }
        // Always (re)broadcast the current view so a joiner recovers a lost view by
        // re-requesting; only an actual admission plans migrations.
        self.broadcast_view(outbox);
        if added {
            Change {
                changed: true,
                migrations: self.outgoing(&old),
            }
        } else {
            Change::default()
        }
    }

    /// Manual promote: mark `dead_id` dead through the coordinator's view path,
    /// broadcast the new view, and plan migrations.
    pub fn on_promote(&mut self, dead_id: usize, outbox: &mut Vec<(usize, Msg)>) -> Change {
        let old = self.cluster.clone();
        if !self.cluster.promote_by_id(dead_id as u64) {
            return Change::default();
        }
        self.broadcast_view(outbox);
        Change {
            changed: true,
            migrations: self.outgoing(&old),
        }
    }

    /// Adopt an externally updated cluster view (e.g. `MemberJob::Membership`)
    /// through the single authoritative change path.
    pub fn adopt_cluster(&mut self, cluster: Cluster, outbox: &mut Vec<(usize, Msg)>) -> Change {
        let old = self.cluster.clone();
        if cluster.generation <= self.cluster.generation && cluster.alive == self.cluster.alive {
            return Change::default();
        }
        self.cluster = cluster;
        for (m, &alive) in self.cluster.members.iter().zip(&self.cluster.alive) {
            if alive && m.uuid != self.self_uuid {
                self.last_seen.entry(m.join_id).or_insert(self.tick);
            }
        }
        self.broadcast_view(outbox);
        Change {
            changed: true,
            migrations: self.outgoing(&old),
        }
    }

    /// Apply a master's view if newer. Non-masters adopt it (no re-broadcast).
    pub fn on_view(&mut self, generation: u64, members: Vec<MemberRec>) -> Change {
        let old = self.cluster.clone();
        let alive: Vec<bool> = members.iter().map(|m| m.alive).collect();
        let infos: Vec<MemberInfo> = members
            .into_iter()
            .map(|m| MemberInfo::new(m.uuid, m.host, m.client_port, m.member_port, m.join_id))
            .collect();
        if !self.cluster.set_view(generation, infos, alive) {
            return Change::default();
        }
        self.max_peer_gen = self.max_peer_gen.max(generation);
        for (m, &is_alive) in self.cluster.members.iter().zip(&self.cluster.alive) {
            if is_alive && m.uuid != self.self_uuid {
                self.last_seen.insert(m.join_id, self.tick);
            }
        }
        if let Some(self_idx) = self.cluster.index_of_uuid(self.self_uuid) {
            if self.leaving {
                if !self.cluster.alive[self_idx] {
                    self.joined = false;
                }
                self.pending_join = None;
            } else if self.cluster.alive[self_idx] {
                self.joined = true;
                self.pending_join = None;
            } else {
                // We were marked dead in this view (e.g., after a partition);
                // ask the master to re-admit us.
                self.joined = false;
                self.pending_join = Some(self.cluster.members[self_idx].clone());
                self.join_cursor = 0;
            }
        }
        Change {
            changed: true,
            migrations: self.outgoing(&old),
        }
    }

    pub fn on_tick(&mut self, outbox: &mut Vec<(usize, Msg)>) -> Change {
        self.tick += 1;

        if self.leaving {
            return Change::default();
        }

        if self.tick - self.last_hb_sent >= self.hb_interval {
            self.last_hb_sent = self.tick;
            let generation = self.cluster.generation;
            let from = self.self_join_id();
            // Heartbeat all peers (including tombstoned ones) so healed
            // partitions discover each other and rejoin cleanly.
            for i in self.all_peer_indices() {
                outbox.push((
                    i,
                    Msg::Heartbeat {
                        from_join_id: from,
                        generation,
                    },
                ));
            }
            // A joiner (or recently-exiled member) asks the master to admit it,
            // rotating across alive peers in case the lowest-join_id peer is unreachable.
            if !self.joined {
                if let Some(info) = self.pending_join.clone() {
                    let mut candidates = self.alive_peer_indices();
                    candidates.sort_by_key(|&i| self.cluster.members[i].join_id);
                    if !candidates.is_empty() {
                        let target = candidates[self.join_cursor % candidates.len()];
                        self.join_cursor = self.join_cursor.wrapping_add(1);
                        outbox.push((
                            target,
                            Msg::JoinRequest {
                                uuid: info.uuid,
                                host: info.host,
                                client_port: info.client_port,
                                member_port: info.member_port,
                            },
                        ));
                    }
                }
            }
        }

        if !self.joined || self.tick <= self.hb_timeout {
            return Change::default();
        }

        let suspects: Vec<(i64, i64)> = self
            .cluster
            .members
            .iter()
            .zip(&self.cluster.alive)
            .filter(|(m, &a)| a && m.uuid != self.self_uuid)
            .filter(|(m, _)| {
                matches!(
                    self.last_seen.get(&m.join_id),
                    Some(&seen) if self.tick - seen > self.hb_timeout
                )
            })
            .map(|(m, _)| m.uuid)
            .collect();

        if suspects.is_empty() {
            return Change::default();
        }
        if self.master_after_removing(&suspects) != Some(self.self_uuid) {
            return Change::default();
        }
        let old = self.cluster.clone();
        if !self.cluster.remove_members_by_uuid(&suspects) {
            return Change::default();
        }
        self.broadcast_view(outbox);
        // Restore-K: re-replicate so every partition again has its backups (the
        // generalized plan emits owner→fresh-backup sends after a death).
        Change {
            changed: true,
            migrations: self.outgoing(&old),
        }
    }

    /// The uuid that would be master if `dead` were removed.
    fn master_after_removing(&self, dead: &[(i64, i64)]) -> Option<(i64, i64)> {
        self.cluster
            .members
            .iter()
            .zip(&self.cluster.alive)
            .filter(|(m, &a)| a && !dead.contains(&m.uuid))
            .min_by_key(|(m, _)| m.join_id)
            .map(|(m, _)| m.uuid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(i: u64) -> MemberInfo {
        MemberInfo::new(
            (1, i as i64 + 1),
            "127.0.0.1".into(),
            5701 + i as i32,
            7701 + i as i32,
            i,
        )
    }

    #[test]
    fn next_oldest_elects_itself_when_master_dies() {
        // We are member 1 (uuid (1,2)); master is member 0. Member 2 stays alive.
        let cluster = Cluster::new(vec![m(0), m(1), m(2)], 1, 1);
        let mut co = Coordinator::new(cluster, (1, 2), 5, 20);
        let mut outbox = Vec::new();
        let mut changed = false;
        for t in 1..=60 {
            // Hear from member 0 only early on (it "dies" at t=15); keep hearing
            // from member 2 throughout.
            if t % 5 == 0 {
                co.on_heartbeat(2, 1);
                if t <= 15 {
                    co.on_heartbeat(0, 1);
                }
            }
            changed |= co.on_tick(&mut outbox).changed;
        }
        assert!(changed, "member 1 should finalize member 0's death");
        assert_eq!(
            co.cluster
                .index_of_uuid((1, 1))
                .map(|i| co.cluster.alive[i]),
            Some(false)
        );
        assert_eq!(
            co.cluster.master().map(|i| co.cluster.members[i].uuid),
            Some((1, 2))
        );
        assert!(outbox
            .iter()
            .any(|(_, msg)| matches!(msg, Msg::MemberView { .. })));
    }

    #[test]
    fn no_false_death_while_heartbeats_flow() {
        let cluster = Cluster::new(vec![m(0), m(1), m(2)], 1, 1);
        let mut co = Coordinator::new(cluster, (1, 2), 5, 20);
        let mut outbox = Vec::new();
        for t in 1..=100 {
            if t % 3 == 0 {
                co.on_heartbeat(0, 1);
                co.on_heartbeat(2, 1);
            }
            assert!(!co.on_tick(&mut outbox).changed);
        }
        assert_eq!(co.cluster.live_count(), 3);
    }

    #[test]
    fn master_admits_join_and_plans_migration() {
        // Master is member 0; a 2-member cluster admits member 2.
        let cluster = Cluster::new(vec![m(0), m(1)], 1, 1);
        let mut co = Coordinator::new(cluster, (1, 1), 5, 20);
        let mut outbox = Vec::new();
        let ch = co.on_join(m(2), &mut outbox);
        assert!(ch.changed);
        assert_eq!(co.cluster.len(), 3);
        assert!(outbox
            .iter()
            .any(|(_, msg)| matches!(msg, Msg::MemberView { .. })));
        // Member 0 owned partitions that now move; some go to the new member.
        assert!(
            !ch.migrations.is_empty(),
            "join must plan migrations from the master"
        );
    }

    #[test]
    fn dead_from_startup_member_is_detected() {
        // Member 2 never sends a single heartbeat from tick 0.
        let cluster = Cluster::new(vec![m(0), m(1), m(2)], 1, 1);
        let mut co = Coordinator::new(cluster, (1, 1), 5, 20);
        let mut outbox = Vec::new();
        let mut changed = false;
        for t in 1..=25 {
            if t % 5 == 0 {
                co.on_heartbeat_msg(1, 1, &mut outbox);
            }
            changed |= co.on_tick(&mut outbox).changed;
        }
        assert!(changed, "member dead from startup must be detected");
        assert!(!co.cluster.alive[2], "member 2 must be tombstoned");
        assert!(co.cluster.alive[1], "member 1 stayed alive");
    }

    #[test]
    fn simultaneous_deaths_bump_generation_once() {
        let cluster = Cluster::new(vec![m(0), m(1), m(2)], 1, 1);
        let mut co = Coordinator::new(cluster, (1, 1), 5, 20);
        let g0 = co.cluster.generation;
        let mut outbox = Vec::new();
        for _ in 1..=21 {
            co.on_tick(&mut outbox);
        }
        assert_eq!(co.cluster.live_count(), 1);
        assert_eq!(
            co.cluster.generation,
            g0 + 1,
            "simultaneous removals in one tick must bump generation once"
        );
    }

    #[test]
    fn split_brain_heal_revives_and_merges_with_migrations() {
        let base = Cluster::new(vec![m(0), m(1), m(2)], 1, 2);
        let mut c0 = Coordinator::new(base.clone(), (1, 1), 2, 10);
        let mut c1 = Coordinator::new(base.clone(), (1, 2), 2, 10);
        let mut c2 = Coordinator::new(base, (1, 3), 2, 10);

        let mut out0 = Vec::new();
        let mut out1 = Vec::new();
        let mut out2 = Vec::new();

        // Partition {0,1} vs {2}: run 15 ticks.
        for _ in 0..15 {
            let ch0 = c0.on_tick(&mut out0);
            let ch1 = c1.on_tick(&mut out1);
            let _ = c2.on_tick(&mut out2);
            // Deliver {0,1} intra-partition messages only.
            for (to, msg) in out0.drain(..) {
                if to == 1 {
                    match msg {
                        Msg::Heartbeat {
                            from_join_id,
                            generation,
                        } => {
                            c1.on_heartbeat_msg(from_join_id, generation, &mut out1);
                        }
                        Msg::MemberView {
                            generation,
                            members,
                        } => {
                            c1.on_view(generation, members);
                        }
                        _ => {}
                    }
                }
            }
            for (to, msg) in out1.drain(..) {
                if to == 0 {
                    if let Msg::Heartbeat {
                        from_join_id,
                        generation,
                    } = msg
                    {
                        c0.on_heartbeat_msg(from_join_id, generation, &mut out0);
                    }
                }
            }
            out2.clear();
            let _ = (ch0, ch1);
        }
        assert_eq!(c0.cluster.live_count(), 2);
        assert!(!c0.cluster.alive[2]);
        assert_eq!(c2.cluster.live_count(), 1);

        // Heal: deliver c2's heartbeat to c0; c0 revives c2 and broadcasts healed view.
        let ch_heal = c0.on_heartbeat_msg(2, c2.cluster.generation, &mut out0);
        assert!(ch_heal.changed);
        assert!(
            !ch_heal.migrations.is_empty(),
            "heal must plan migrations back to revived member"
        );
        assert_eq!(c0.cluster.live_count(), 3);
        let view = out0
            .iter()
            .find_map(|(to, m)| {
                if *to == 2 {
                    if let Msg::MemberView {
                        generation,
                        members,
                    } = m
                    {
                        return Some((*generation, members.clone()));
                    }
                }
                None
            })
            .expect("healed MemberView sent to member 2");
        let ch2 = c2.on_view(view.0, view.1);
        assert!(ch2.changed);
        assert_eq!(c2.cluster.live_count(), 3);
        assert!(c2.joined);
    }

    #[test]
    fn initiate_leave_stops_heartbeats_and_join_requests_and_broadcasts_leave() {
        let cluster = Cluster::new(vec![m(0), m(1), m(2)], 1, 2);
        let mut co = Coordinator::new(cluster, (1, 2), 2, 10);
        co.set_pending_join(m(1));

        let mut outbox = Vec::new();
        let peers = co.initiate_leave(&mut outbox);
        assert_eq!(peers, vec![0, 2]);
        assert!(co.is_leaving());
        assert_eq!(outbox.len(), 2);
        assert!(outbox.iter().all(|(_, msg)| matches!(
            msg,
            Msg::Leave {
                uuid: (1, 2),
                join_id: 1
            }
        )));

        outbox.clear();
        for _ in 0..20 {
            let ch = co.on_tick(&mut outbox);
            assert!(!ch.changed);
        }
        assert!(
            outbox.is_empty(),
            "leaving node must emit zero Heartbeat or JoinRequest messages"
        );
    }

    #[test]
    fn on_leave_master_tombstones_immediately_and_plans_migrations() {
        let cluster = Cluster::new(vec![m(0), m(1), m(2)], 1, 2);
        let mut master = Coordinator::new(cluster, (1, 1), 5, 100);
        let mut outbox = Vec::new();

        let ch = master.on_leave((1, 3), &mut outbox);
        assert!(ch.changed);
        assert!(!master.cluster.alive[2], "leaving member 2 tombstoned");
        assert_eq!(master.cluster.live_count(), 2);
        assert!(
            !ch.migrations.is_empty(),
            "restore-K migrations must be scheduled when a member leaves"
        );
        let views: Vec<_> = outbox
            .iter()
            .filter(|(_, msg)| matches!(msg, Msg::MemberView { .. }))
            .collect();
        assert_eq!(views.len(), 1, "only remaining alive peer 1 notified");
        assert_eq!(views[0].0, 1);
    }

    #[test]
    fn on_leave_when_master_leaves_successor_promotes_and_broadcasts() {
        let cluster = Cluster::new(vec![m(0), m(1), m(2)], 1, 2);
        let mut member1 = Coordinator::new(cluster.clone(), (1, 2), 5, 100);
        let mut member2 = Coordinator::new(cluster, (1, 3), 5, 100);

        let mut out2 = Vec::new();
        let ch2 = member2.on_leave((1, 1), &mut out2);
        assert!(
            !ch2.changed && out2.is_empty(),
            "non-successor member 2 must defer to successor master 1"
        );

        let mut out1 = Vec::new();
        let ch1 = member1.on_leave((1, 1), &mut out1);
        assert!(ch1.changed, "successor master 1 must immediately promote");
        assert!(!member1.cluster.alive[0]);
        assert_eq!(
            member1
                .cluster
                .master()
                .map(|i| member1.cluster.members[i].uuid),
            Some((1, 2))
        );
        assert!(
            !ch1.migrations.is_empty(),
            "successor master must schedule restore-K migrations"
        );
        let view_to_2 = out1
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
            .expect("successor master broadcasts MemberView to member 2");
        assert!(member2.on_view(view_to_2.0, view_to_2.1).changed);
        assert_eq!(member2.cluster.live_count(), 2);
    }

    #[test]
    fn on_view_while_leaving_does_not_rearm_pending_join() {
        let cluster = Cluster::new(vec![m(0), m(1)], 1, 1);
        let mut leaving_co = Coordinator::new(cluster, (1, 2), 2, 10);
        let mut outbox = Vec::new();
        leaving_co.initiate_leave(&mut outbox);
        outbox.clear();

        let view = vec![
            MemberRec {
                uuid: (1, 1),
                host: "127.0.0.1".into(),
                client_port: 5701,
                member_port: 7701,
                join_id: 0,
                alive: true,
            },
            MemberRec {
                uuid: (1, 2),
                host: "127.0.0.1".into(),
                client_port: 5702,
                member_port: 7702,
                join_id: 1,
                alive: false,
            },
        ];
        assert!(leaving_co.on_view(5, view).changed);
        assert!(!leaving_co.self_is_alive());
        for _ in 0..10 {
            leaving_co.on_tick(&mut outbox);
        }
        assert!(
            outbox.is_empty(),
            "excluded leaving member must NOT re-arm JoinRequest"
        );
    }

    #[test]
    fn join_request_rotates_across_multiple_peers() {
        let p0 = MemberInfo::new((0, 0), "10.0.0.1".into(), 5701, 7701, 0);
        let p1 = MemberInfo::new((0, 1), "10.0.0.2".into(), 5701, 7701, 1);
        let p2 = MemberInfo::new((0, 2), "10.0.0.3".into(), 5701, 7701, 2);
        let self_info = MemberInfo::new((9, 9), "10.0.0.4".into(), 5701, 7701, 0);

        let mut cluster = Cluster::new(vec![p0, p1, p2], 1, 2);
        cluster.generation = 0;
        let mut co = Coordinator::new(cluster, (9, 9), 2, 20);
        co.set_pending_join(self_info);

        let mut outbox = Vec::new();
        for _ in 0..6 {
            co.on_tick(&mut outbox);
        }
        let targets: Vec<usize> = outbox
            .iter()
            .filter_map(|(to, msg)| matches!(msg, Msg::JoinRequest { .. }).then_some(*to))
            .collect();
        assert_eq!(targets, vec![0, 1, 2]);
    }

    #[test]
    fn reset_to_join_rebases_generation_zero_for_discovered_lower_ip_peer() {
        let self_info = MemberInfo::new((9, 2), "10.0.0.2".into(), 5701, 7701, 0);
        let single = Cluster::new(vec![self_info.clone()], 1, 1);
        assert_eq!(single.generation, 1);

        let mut co = Coordinator::new(single, (9, 2), 2, 20);
        let seed = MemberInfo::new((0, 0), "10.0.0.1".into(), 5701, 7701, 0);
        assert!(co.reset_to_join(vec![seed.clone()], self_info.clone()));
        assert_eq!(co.cluster.generation, 0);
        assert!(!co.is_joined());

        let mut outbox = Vec::new();
        for _ in 0..3 {
            co.on_tick(&mut outbox);
        }
        assert!(outbox
            .iter()
            .any(|(to, msg)| *to == 0 && matches!(msg, Msg::JoinRequest { uuid: (9, 2), .. })));

        // Master's MemberView at generation 1 must be accepted despite node previously being at gen 1!
        let view = vec![
            MemberRec {
                uuid: (9, 1),
                host: "10.0.0.1".into(),
                client_port: 5701,
                member_port: 7701,
                join_id: 0,
                alive: true,
            },
            MemberRec {
                uuid: (9, 2),
                host: "10.0.0.2".into(),
                client_port: 5701,
                member_port: 7701,
                join_id: 1,
                alive: true,
            },
        ];
        assert!(co.on_view(1, view).changed);
        assert!(co.is_joined());
        assert_eq!(co.cluster.live_count(), 2);
    }

    #[test]
    fn staggered_startup_past_hb_timeout_converges_both_orders_under_majority_quorum() {
        // Case A: node 0 starts first, tombstones node 1 (quorum=2, live=1), then node 1 starts.
        let base = Cluster::new(vec![m(0), m(1)], 1, 2);
        let mut c0 = Coordinator::new(base.clone(), (1, 1), 2, 5);
        let mut out0 = Vec::new();
        for _ in 0..8 {
            c0.on_tick(&mut out0);
        }
        assert_eq!(c0.cluster.live_count(), 1);
        assert_eq!(c0.cluster.generation, 2);
        out0.clear();

        let mut c1 = Coordinator::new(base.clone(), (1, 2), 2, 5);
        let mut out1 = Vec::new();
        for _ in 0..6 {
            c0.on_tick(&mut out0);
            c1.on_tick(&mut out1);
            for (to, msg) in out1.drain(..) {
                if to == 0 {
                    match msg {
                        Msg::Heartbeat {
                            from_join_id,
                            generation,
                        } => {
                            c0.on_heartbeat_msg(from_join_id, generation, &mut out0);
                        }
                        Msg::JoinRequest {
                            uuid,
                            host,
                            client_port,
                            member_port,
                        } => {
                            c0.on_join(
                                MemberInfo::new(uuid, host, client_port, member_port, 0),
                                &mut out0,
                            );
                        }
                        _ => {}
                    }
                }
            }
            for (to, msg) in out0.drain(..) {
                if to == 1 {
                    match msg {
                        Msg::Heartbeat {
                            from_join_id,
                            generation,
                        } => {
                            c1.on_heartbeat_msg(from_join_id, generation, &mut out1);
                        }
                        Msg::MemberView {
                            generation,
                            members,
                        } => {
                            c1.on_view(generation, members);
                        }
                        _ => {}
                    }
                }
            }
        }
        assert_eq!(c0.cluster.live_count(), 2);
        assert_eq!(c1.cluster.live_count(), 2);

        // Case B: node 1 starts first, tombstones node 0 (quorum=2, live=1), then node 0 starts.
        let mut d1 = Coordinator::new(base.clone(), (1, 2), 2, 5);
        let mut dout1 = Vec::new();
        for _ in 0..8 {
            d1.on_tick(&mut dout1);
        }
        assert_eq!(d1.cluster.live_count(), 1);
        assert_eq!(d1.cluster.generation, 2);
        dout1.clear();

        let mut d0 = Coordinator::new(base, (1, 1), 2, 5);
        let mut dout0 = Vec::new();
        for _ in 0..6 {
            d0.on_tick(&mut dout0);
            d1.on_tick(&mut dout1);
            for (to, msg) in dout1.drain(..) {
                if to == 0 {
                    match msg {
                        Msg::Heartbeat {
                            from_join_id,
                            generation,
                        } => {
                            d0.on_heartbeat_msg(from_join_id, generation, &mut dout0);
                        }
                        Msg::JoinRequest {
                            uuid,
                            host,
                            client_port,
                            member_port,
                        } => {
                            d0.on_join(
                                MemberInfo::new(uuid, host, client_port, member_port, 0),
                                &mut dout0,
                            );
                        }
                        _ => {}
                    }
                }
            }
            for (to, msg) in dout0.drain(..) {
                if to == 1 {
                    match msg {
                        Msg::Heartbeat {
                            from_join_id,
                            generation,
                        } => {
                            d1.on_heartbeat_msg(from_join_id, generation, &mut dout1);
                        }
                        Msg::MemberView {
                            generation,
                            members,
                        } => {
                            d1.on_view(generation, members);
                        }
                        _ => {}
                    }
                }
            }
        }
        assert_eq!(d0.cluster.live_count(), 2);
        assert_eq!(d1.cluster.live_count(), 2);
    }
}
