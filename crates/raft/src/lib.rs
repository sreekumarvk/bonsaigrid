//! A from-scratch Raft consensus core (Ongaro & Ousterhout).
//!
//! Pure and message-driven: no threads, no I/O, no clock. The caller feeds
//! messages via [`RaftNode::step`], advances logical time via [`RaftNode::tick`],
//! proposes commands via [`RaftNode::propose`], and drains committed commands via
//! [`RaftNode::take_committed`]. This seam makes the node deterministically
//! simulation-testable (see `tests/`). Durability of the log + `current_term`/
//! `voted_for` is layered on top by the caller (see `log` module).

pub mod atomiclong;
pub mod atomicref;
pub mod countdownlatch;
pub mod cp;
pub mod cpmap;
pub mod fencedlock;
pub mod log;
pub mod semaphore;
pub mod session;

pub use log::{Entry, RaftLog};

/// Member index within the CP group.
pub type NodeId = usize;

/// Raft RPCs exchanged between group members.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RaftMsg {
    RequestVote {
        term: u64,
        candidate: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResp {
        term: u64,
        granted: bool,
    },
    AppendEntries {
        term: u64,
        leader: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<Entry>,
        leader_commit: u64,
        round: u64,
    },
    AppendEntriesResp {
        term: u64,
        success: bool,
        /// On success, the follower's last log index (for `match_index`).
        match_index: u64,
        round: u64,
    },
    /// Transfer a compacted state-machine snapshot to a follower whose log lags
    /// behind the leader's `snapshot_index`.
    InstallSnapshot {
        term: u64,
        leader: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        data: Vec<u8>,
        round: u64,
    },
    InstallSnapshotResp {
        term: u64,
        match_index: u64,
        round: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

struct AppendArgs {
    term: u64,
    leader: NodeId,
    prev_log_index: u64,
    prev_log_term: u64,
    entries: Vec<Entry>,
    leader_commit: u64,
    round: u64,
}

struct SnapshotArgs {
    term: u64,
    leader: NodeId,
    last_included_index: u64,
    last_included_term: u64,
    data: Vec<u8>,
    round: u64,
}

/// A single Raft node for one CP group.
pub struct RaftNode {
    id: NodeId,
    peers: Vec<NodeId>, // deduplicated members
    role: Role,

    // Persistent state (mirrored to disk via `RaftLog` when durable).
    current_term: u64,
    voted_for: Option<NodeId>,
    log: RaftLog,

    // Volatile state.
    commit_index: u64,
    last_applied: u64,
    leader: Option<NodeId>,

    // Candidate/leader bookkeeping (indexed by peer slot `0..peers.len()`).
    votes: Vec<bool>,
    next_index: Vec<u64>,
    match_index: Vec<u64>,

    // Deterministic timers driven by `tick`. Units are ticks.
    tick_count: u64,
    elapsed: u64,          // ticks since last leader contact / heartbeat
    election_timeout: u64, // randomized per follower/candidate
    heartbeat_period: u64,
    // Leader read-lease:
    // - `hb_round` is a monotonic epoch tag incremented each heartbeat round.
    // - `round_send_tick` is `tick_count` when the current round was sent.
    // - `contacted` tracks peers that acked the *current* `hb_round`.
    // - `lease_send_tick` is the send tick of the most recent round confirmed
    //   by a majority. Lease holds only while
    //   `tick_count - lease_send_tick < min_election_timeout - 1`,
    //   `current_term_committed` is true, and `last_applied == commit_index`.
    contacted: Vec<bool>,
    hb_round: u64,
    round_send_tick: u64,
    lease_send_tick: Option<u64>,
    current_term_committed: bool,
    rng: u64, // seeded splitmix64 state for timeout jitter
    /// Snapshot received via `InstallSnapshot` waiting for the caller to restore its SM.
    pending_snapshot: Option<(u64, Vec<u8>)>,
}

impl RaftNode {
    /// Create a node. `peers` is the full member set (including `id`). `seed`
    /// deterministically drives the randomized election timeout.
    pub fn new(id: NodeId, peers: Vec<NodeId>, log: RaftLog, seed: u64) -> RaftNode {
        let mut unique_peers = Vec::with_capacity(peers.len());
        for p in peers {
            if !unique_peers.contains(&p) {
                unique_peers.push(p);
            }
        }
        let n = unique_peers.len();
        let snap_idx = log.snapshot_index();
        let mut node = RaftNode {
            id,
            peers: unique_peers,
            role: Role::Follower,
            current_term: log.persisted_term(),
            voted_for: log.persisted_vote(),
            log,
            commit_index: snap_idx,
            last_applied: snap_idx,
            leader: None,
            votes: vec![false; n],
            next_index: vec![1; n],
            match_index: vec![0; n],
            contacted: vec![false; n],
            tick_count: 0,
            elapsed: 0,
            election_timeout: 0,
            heartbeat_period: 1,
            hb_round: 0,
            round_send_tick: 0,
            lease_send_tick: None,
            current_term_committed: false,
            rng: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1,
            pending_snapshot: None,
        };
        node.reset_election_timeout();
        node
    }

    fn slot(&self, id: NodeId) -> Option<usize> {
        self.peers.iter().position(|&p| p == id)
    }

    pub fn id(&self) -> NodeId {
        self.id
    }
    pub fn term(&self) -> u64 {
        self.current_term
    }
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    /// Minimum possible follower election timeout (`10 * heartbeat_period`).
    pub fn min_election_timeout(&self) -> u64 {
        10 * self.heartbeat_period.max(1)
    }

    /// Whether this node can serve a linearizable read locally without appending to
    /// the log: it is the leader, has committed an entry (e.g. its no-op) in the
    /// current term, has applied everything committed (`last_applied == commit_index`),
    /// and a majority confirmed a heartbeat round sent within the minimum follower
    /// election-timeout window.
    pub fn has_read_lease(&self) -> bool {
        if self.role != Role::Leader {
            return false;
        }
        if !self.current_term_committed || self.last_applied != self.commit_index {
            return false;
        }
        let Some(send_tick) = self.lease_send_tick else {
            return false;
        };
        let min_timeout = self.min_election_timeout();
        self.tick_count.saturating_sub(send_tick) < min_timeout.saturating_sub(1)
    }
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }
    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }
    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }
    pub fn log(&self) -> &RaftLog {
        &self.log
    }
    pub fn take_io_error(&mut self) -> Option<std::io::Error> {
        self.log.take_io_error()
    }

    fn majority(&self) -> usize {
        self.peers.len() / 2 + 1
    }

    fn next_rand(&mut self) -> u64 {
        // splitmix64
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Election timeout in `[base, 2*base)` ticks. `base` is 10 heartbeat periods.
    fn reset_election_timeout(&mut self) {
        let base = self.min_election_timeout();
        self.election_timeout = base + self.next_rand() % base;
        self.elapsed = 0;
    }

    /// Set the heartbeat period (ticks). Election timeout is derived from it.
    pub fn set_heartbeat_period(&mut self, ticks: u64) {
        self.heartbeat_period = ticks.max(1);
        self.reset_election_timeout();
    }

    /// Adopt a newer term, revert to follower, and clear the vote.
    fn become_follower(&mut self, term: u64) {
        self.role = Role::Follower;
        self.leader = None;
        self.lease_send_tick = None;
        self.current_term_committed = false;
        if let Err(err) = self.log.try_persist_term_vote(term, None) {
            self.log.record_io_error(err);
        } else {
            self.current_term = term;
            self.voted_for = None;
        }
        self.reset_election_timeout();
    }

    /// Propose a command (leader only). Returns the assigned log index, or `None`
    /// if this node isn't the leader (or if durable persistence fails).
    pub fn propose(&mut self, command: Vec<u8>) -> Option<u64> {
        if self.role != Role::Leader {
            return None;
        }
        let index = self.log.last_index() + 1;
        if let Err(err) = self.log.try_append(Entry {
            term: self.current_term,
            index,
            command,
        }) {
            self.log.record_io_error(err);
            return None;
        }
        if let Some(s) = self.slot(self.id) {
            self.match_index[s] = index;
        }
        // The leader's own replica may already be a majority (e.g. a single-node
        // group), so try to commit now rather than only on an AppendEntries reply.
        self.advance_commit();
        Some(index)
    }

    fn start_heartbeat_round(&mut self, out: &mut Vec<(NodeId, RaftMsg)>) {
        self.elapsed = 0;
        self.hb_round = self.hb_round.wrapping_add(1).max(1);
        self.round_send_tick = self.tick_count;
        self.contacted.iter_mut().for_each(|c| *c = false);
        if let Some(s) = self.slot(self.id) {
            self.contacted[s] = true;
        }
        if self.contacted.iter().filter(|&&c| c).count() >= self.majority() {
            self.lease_send_tick = Some(self.round_send_tick);
        }
        self.broadcast_append(out);
    }

    /// Advance logical time. Emits RPCs (heartbeats, or a new election's votes).
    pub fn tick(&mut self, out: &mut Vec<(NodeId, RaftMsg)>) {
        self.tick_count = self.tick_count.saturating_add(1);
        self.elapsed += 1;
        match self.role {
            Role::Leader => {
                if self.elapsed >= self.heartbeat_period {
                    self.start_heartbeat_round(out);
                }
            }
            Role::Follower | Role::Candidate => {
                if self.elapsed >= self.election_timeout {
                    self.start_election(out);
                }
            }
        }
    }

    fn start_election(&mut self, out: &mut Vec<(NodeId, RaftMsg)>) {
        let next_term = self.current_term + 1;
        if let Err(err) = self.log.try_persist_term_vote(next_term, Some(self.id)) {
            self.log.record_io_error(err);
            self.reset_election_timeout();
            return;
        }
        self.current_term = next_term;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.leader = None;
        self.lease_send_tick = None;
        self.current_term_committed = false;
        self.votes.iter_mut().for_each(|v| *v = false);
        if let Some(s) = self.slot(self.id) {
            self.votes[s] = true; // vote for self
        }
        self.reset_election_timeout();
        let (lli, llt) = (self.log.last_index(), self.log.last_term());
        for &p in &self.peers {
            if p != self.id {
                out.push((
                    p,
                    RaftMsg::RequestVote {
                        term: self.current_term,
                        candidate: self.id,
                        last_log_index: lli,
                        last_log_term: llt,
                    },
                ));
            }
        }
        // Single-node group: immediately a leader.
        self.maybe_become_leader(out);
    }

    fn maybe_become_leader(&mut self, out: &mut Vec<(NodeId, RaftMsg)>) {
        if self.role != Role::Candidate {
            return;
        }
        let count = self.votes.iter().filter(|&&v| v).count();
        if count >= self.majority() {
            let last = self.log.last_index();
            let noop_index = last + 1;
            if let Err(err) = self.log.try_append(Entry {
                term: self.current_term,
                index: noop_index,
                command: Vec::new(),
            }) {
                self.log.record_io_error(err);
                self.role = Role::Follower;
                self.leader = None;
                return;
            }
            self.role = Role::Leader;
            self.leader = Some(self.id);
            self.current_term_committed = false;
            self.lease_send_tick = None;
            for i in 0..self.peers.len() {
                // Start at `last + 1` so the initial broadcast replicates the
                // current-term no-op entry immediately to all followers.
                self.next_index[i] = last + 1;
                self.match_index[i] = 0;
            }
            if let Some(s) = self.slot(self.id) {
                self.match_index[s] = noop_index;
            }
            self.advance_commit();
            self.start_heartbeat_round(out);
        }
    }

    fn broadcast_append(&mut self, out: &mut Vec<(NodeId, RaftMsg)>) {
        for i in 0..self.peers.len() {
            let p = self.peers[i];
            if p != self.id {
                self.send_append(p, out);
            }
        }
    }

    fn send_append(&mut self, peer: NodeId, out: &mut Vec<(NodeId, RaftMsg)>) {
        let Some(slot) = self.slot(peer) else {
            return;
        };
        let next = self.next_index[slot];
        if next <= self.log.snapshot_index() {
            out.push((
                peer,
                RaftMsg::InstallSnapshot {
                    term: self.current_term,
                    leader: self.id,
                    last_included_index: self.log.snapshot_index(),
                    last_included_term: self.log.snapshot_term(),
                    data: self.log.snapshot_data().to_vec(),
                    round: self.hb_round,
                },
            ));
            return;
        }
        let prev_log_index = next - 1;
        let prev_log_term = self.log.term_at(prev_log_index);
        let entries = self.log.entries_from(next);
        out.push((
            peer,
            RaftMsg::AppendEntries {
                term: self.current_term,
                leader: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                round: self.hb_round,
            },
        ));
    }

    /// Handle an incoming RPC. Emits any responses/RPCs into `out`.
    pub fn step(&mut self, from: NodeId, msg: RaftMsg, out: &mut Vec<(NodeId, RaftMsg)>) {
        // Any message with a newer term reverts us to a follower of that term.
        if msg_term(&msg) > self.current_term {
            self.become_follower(msg_term(&msg));
        }
        match msg {
            RaftMsg::RequestVote {
                term,
                candidate,
                last_log_index,
                last_log_term,
            } => self.on_request_vote(term, candidate, last_log_index, last_log_term, out),
            RaftMsg::RequestVoteResp { term, granted } => {
                self.on_vote_resp(from, term, granted, out)
            }
            RaftMsg::AppendEntries {
                term,
                leader,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                round,
            } => self.on_append(
                AppendArgs {
                    term,
                    leader,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    round,
                },
                out,
            ),
            RaftMsg::AppendEntriesResp {
                term,
                success,
                match_index,
                round,
            } => self.on_append_resp(from, term, success, match_index, round, out),
            RaftMsg::InstallSnapshot {
                term,
                leader,
                last_included_index,
                last_included_term,
                data,
                round,
            } => self.on_install_snapshot(
                SnapshotArgs {
                    term,
                    leader,
                    last_included_index,
                    last_included_term,
                    data,
                    round,
                },
                out,
            ),
            RaftMsg::InstallSnapshotResp {
                term,
                match_index,
                round,
            } => self.on_install_snapshot_resp(from, term, match_index, round),
        }
    }

    fn on_request_vote(
        &mut self,
        term: u64,
        candidate: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        out: &mut Vec<(NodeId, RaftMsg)>,
    ) {
        let mut granted = false;
        if term >= self.current_term {
            let can_vote = self.voted_for.is_none() || self.voted_for == Some(candidate);
            // Election restriction: candidate's log must be at least as up-to-date.
            let up_to_date = last_log_term > self.log.last_term()
                || (last_log_term == self.log.last_term()
                    && last_log_index >= self.log.last_index());
            if can_vote && up_to_date {
                if let Err(err) = self
                    .log
                    .try_persist_term_vote(self.current_term, Some(candidate))
                {
                    self.log.record_io_error(err);
                } else {
                    granted = true;
                    self.voted_for = Some(candidate);
                    self.reset_election_timeout(); // granting a vote defers our own election
                }
            }
        }
        out.push((
            candidate,
            RaftMsg::RequestVoteResp {
                term: self.current_term,
                granted,
            },
        ));
    }

    fn on_vote_resp(
        &mut self,
        from: NodeId,
        term: u64,
        granted: bool,
        out: &mut Vec<(NodeId, RaftMsg)>,
    ) {
        if self.role != Role::Candidate || term != self.current_term {
            return;
        }
        let Some(slot) = self.slot(from) else {
            return;
        };
        if granted {
            self.votes[slot] = true;
            self.maybe_become_leader(out);
        }
    }

    fn on_append(&mut self, args: AppendArgs, out: &mut Vec<(NodeId, RaftMsg)>) {
        let AppendArgs {
            term,
            leader,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
            round,
        } = args;
        let mut success = false;
        let mut match_index = 0;
        if term >= self.current_term {
            // Valid leader for this term.
            if self.role != Role::Follower {
                self.role = Role::Follower;
                self.lease_send_tick = None;
                self.current_term_committed = false;
            }
            self.leader = Some(leader);
            self.reset_election_timeout();
            // Log-matching:
            // - prev_log_index == 0 matches the empty prefix.
            // - prev_log_index < snapshot_index lies inside the committed compacted prefix.
            // - prev_log_index > last_index MUST be rejected even if prev_log_term == 0.
            // - Otherwise term_at(prev_log_index) must match prev_log_term.
            let log_ok = if prev_log_index == 0 || prev_log_index < self.log.snapshot_index() {
                true
            } else if prev_log_index > self.log.last_index() {
                false
            } else {
                self.log.term_at(prev_log_index) == prev_log_term
            };
            if log_ok {
                let entries_len = entries.len() as u64;
                let mut ok = true;
                for (expected_idx, e) in (prev_log_index + 1..).zip(entries) {
                    if e.index != expected_idx {
                        ok = false;
                        break;
                    }
                    if e.index <= self.log.snapshot_index() {
                        continue;
                    }
                    if e.index <= self.log.last_index() {
                        if self.log.term_at(e.index) == e.term {
                            continue;
                        }
                        if e.index <= self.commit_index {
                            ok = false;
                            break;
                        }
                        if let Err(err) = self.log.try_truncate_from(e.index) {
                            self.log.record_io_error(err);
                            ok = false;
                            break;
                        }
                    }
                    if let Err(err) = self.log.try_append(e) {
                        self.log.record_io_error(err);
                        ok = false;
                        break;
                    }
                }
                if ok {
                    success = true;
                    let last_new_entry_index = prev_log_index.saturating_add(entries_len);
                    match_index = last_new_entry_index;
                    // Figure 2 Rule 5: commit_index = min(leader_commit, last_new_entry_index),
                    // never decreasing commit_index.
                    if leader_commit > self.commit_index {
                        self.commit_index = self
                            .commit_index
                            .max(leader_commit.min(last_new_entry_index));
                    }
                }
            }
        }
        out.push((
            leader,
            RaftMsg::AppendEntriesResp {
                term: self.current_term,
                success,
                match_index,
                round,
            },
        ));
    }

    fn on_append_resp(
        &mut self,
        from: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
        round: u64,
        out: &mut Vec<(NodeId, RaftMsg)>,
    ) {
        if self.role != Role::Leader || term != self.current_term {
            return;
        }
        let Some(slot) = self.slot(from) else {
            return;
        };
        if success {
            self.match_index[slot] = self.match_index[slot].max(match_index);
            self.next_index[slot] = self.match_index[slot] + 1;
            // Read-lease: only responses tagged with the current heartbeat round
            // count toward confirming this round's majority; measure lease age
            // from the heartbeat send tick (`round_send_tick`).
            if round == self.hb_round {
                self.contacted[slot] = true;
                if self.contacted.iter().filter(|&&c| c).count() >= self.majority() {
                    self.lease_send_tick = Some(self.round_send_tick);
                }
            }
            self.advance_commit();
        } else {
            // Back off and retry (if next_index falls into the compacted prefix,
            // `send_append` automatically switches to `InstallSnapshot`).
            self.next_index[slot] = self.next_index[slot]
                .saturating_sub(1)
                .max(self.match_index[slot] + 1);
            self.send_append(from, out);
        }
    }

    fn on_install_snapshot(&mut self, args: SnapshotArgs, out: &mut Vec<(NodeId, RaftMsg)>) {
        let SnapshotArgs {
            term,
            leader,
            last_included_index,
            last_included_term,
            data,
            round,
        } = args;
        if term >= self.current_term {
            if self.role != Role::Follower {
                self.role = Role::Follower;
                self.lease_send_tick = None;
                self.current_term_committed = false;
            }
            self.leader = Some(leader);
            self.reset_election_timeout();
            if last_included_index > self.commit_index {
                match self.log.try_install_snapshot(
                    last_included_index,
                    last_included_term,
                    data.clone(),
                ) {
                    Ok(true) => {
                        self.commit_index = last_included_index;
                        self.last_applied = last_included_index;
                        self.pending_snapshot = Some((last_included_index, data));
                    }
                    Ok(false) => {}
                    Err(err) => {
                        self.log.record_io_error(err);
                    }
                }
            }
        }
        out.push((
            leader,
            RaftMsg::InstallSnapshotResp {
                term: self.current_term,
                match_index: self.log.last_index(),
                round,
            },
        ));
    }

    fn on_install_snapshot_resp(&mut self, from: NodeId, term: u64, match_index: u64, round: u64) {
        if self.role != Role::Leader || term != self.current_term {
            return;
        }
        let Some(slot) = self.slot(from) else {
            return;
        };
        self.match_index[slot] = self.match_index[slot].max(match_index);
        self.next_index[slot] = self.match_index[slot] + 1;
        if round == self.hb_round {
            self.contacted[slot] = true;
            if self.contacted.iter().filter(|&&c| c).count() >= self.majority() {
                self.lease_send_tick = Some(self.round_send_tick);
            }
        }
        self.advance_commit();
    }

    /// Take a newly-installed snapshot so the caller can restore its state machine
    /// before applying subsequent committed entries.
    pub fn take_installed_snapshot(&mut self) -> Option<(u64, Vec<u8>)> {
        self.pending_snapshot.take()
    }

    /// Advance `commit_index` to the highest index replicated on a majority whose
    /// entry is from the current term (Raft's commit rule).
    fn advance_commit(&mut self) {
        let last = self.log.last_index();
        for idx in (self.commit_index + 1..=last).rev() {
            if self.log.term_at(idx) != self.current_term {
                continue; // can only commit current-term entries directly
            }
            let replicas = self.match_index.iter().filter(|&&m| m >= idx).count();
            if replicas >= self.majority() {
                self.commit_index = idx;
                self.current_term_committed = true;
                break;
            }
        }
    }

    /// Drain commands newly safe to apply (in `index` order).
    pub fn take_committed(&mut self) -> Vec<(u64, Vec<u8>)> {
        let mut out = Vec::new();
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            if let Some(cmd) = self.log.command_at(self.last_applied) {
                out.push((self.last_applied, cmd.to_vec()));
            }
        }
        out
    }

    /// Drain commands newly safe to apply along with their log term `(index, term, command)`.
    pub fn take_committed_with_term(&mut self) -> Vec<(u64, u64, Vec<u8>)> {
        let mut out = Vec::new();
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            if let Some(cmd) = self.log.command_at(self.last_applied) {
                let term = self.log.term_at(self.last_applied);
                out.push((self.last_applied, term, cmd.to_vec()));
            }
        }
        out
    }

    /// Number of live (uncompacted) log entries.
    pub fn log_len(&self) -> usize {
        self.log.len()
    }

    /// The highest index safe to compact away: applied everywhere it must be. On a
    /// leader that is the slowest peer's `match_index` (so no follower ever needs a
    /// compacted entry when no SM snapshot is attached); on a follower it is
    /// `last_applied`. Never past `last_applied`.
    fn safe_compact_index(&self) -> u64 {
        if self.role == Role::Leader {
            self.match_index
                .iter()
                .copied()
                .min()
                .unwrap_or(0)
                .min(self.last_applied)
        } else {
            self.last_applied
        }
    }

    /// Compact the log once it exceeds `keep` live entries, folding the safe
    /// applied prefix into the snapshot. The state machine (held by the caller)
    /// already reflects those entries, so nothing is lost.
    pub fn maybe_compact(&mut self, keep: usize) {
        if self.log.len() <= keep {
            return;
        }
        let up_to = self.safe_compact_index();
        self.log.compact(up_to);
    }

    /// Compact the log up to `last_applied` once it exceeds `keep` live entries,
    /// storing a serialized state-machine snapshot so lagging or partitioned peers
    /// can catch up via `InstallSnapshot` (and durable logs can reclaim space).
    pub fn compact_with_snapshot(&mut self, keep: usize, make_snapshot: impl FnOnce() -> Vec<u8>) {
        if self.log.len() <= keep || self.last_applied <= self.log.snapshot_index() {
            return;
        }
        let data = make_snapshot();
        self.log.compact_with_snapshot(self.last_applied, data);
    }
}

fn msg_term(m: &RaftMsg) -> u64 {
    match m {
        RaftMsg::RequestVote { term, .. }
        | RaftMsg::RequestVoteResp { term, .. }
        | RaftMsg::AppendEntries { term, .. }
        | RaftMsg::AppendEntriesResp { term, .. }
        | RaftMsg::InstallSnapshot { term, .. }
        | RaftMsg::InstallSnapshotResp { term, .. } => *term,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(term: u64, index: u64, cmd: &[u8]) -> Entry {
        Entry {
            term,
            index,
            command: cmd.to_vec(),
        }
    }

    #[test]
    fn on_append_rule_5_uses_last_new_entry_index_not_last_index() {
        let mut log = RaftLog::new();
        log.append(entry(1, 1, b"a"));
        log.append(entry(1, 2, b"b"));
        log.append(entry(1, 3, b"c"));
        let mut follower = RaftNode::new(1, vec![0, 1, 2], log, 1);

        // Heartbeat at prev_log_index=1 with empty entries and leader_commit=5:
        // Figure 2 Rule 5 must clamp commit_index to prev_log_index + 0 = 1, NOT last_index (3).
        let mut out = Vec::new();
        follower.step(
            0,
            RaftMsg::AppendEntries {
                term: 2,
                leader: 0,
                prev_log_index: 1,
                prev_log_term: 1,
                entries: vec![],
                leader_commit: 5,
                round: 1,
            },
            &mut out,
        );
        assert_eq!(follower.commit_index(), 1);
        assert!(matches!(
            out.as_slice(),
            [(
                0,
                RaftMsg::AppendEntriesResp {
                    success: true,
                    match_index: 1,
                    ..
                }
            )]
        ));

        // Append 1 matching entry at index 2 with leader_commit=5 -> commit_index advances to 2 (not 3).
        out.clear();
        follower.step(
            0,
            RaftMsg::AppendEntries {
                term: 2,
                leader: 0,
                prev_log_index: 1,
                prev_log_term: 1,
                entries: vec![entry(2, 2, b"b2")],
                leader_commit: 5,
                round: 2,
            },
            &mut out,
        );
        assert_eq!(follower.commit_index(), 2);

        // A delayed heartbeat with prev_log_index=1 must never decrease commit_index.
        out.clear();
        follower.step(
            0,
            RaftMsg::AppendEntries {
                term: 2,
                leader: 0,
                prev_log_index: 1,
                prev_log_term: 1,
                entries: vec![],
                leader_commit: 5,
                round: 3,
            },
            &mut out,
        );
        assert_eq!(follower.commit_index(), 2);
    }

    #[test]
    fn on_append_rejects_prev_log_index_beyond_last_index_even_with_term_zero() {
        let mut log = RaftLog::new();
        log.append(entry(1, 1, b"a"));
        let mut follower = RaftNode::new(1, vec![0, 1, 2], log, 1);

        let mut out = Vec::new();
        follower.step(
            0,
            RaftMsg::AppendEntries {
                term: 2,
                leader: 0,
                prev_log_index: 5,
                prev_log_term: 0,
                entries: vec![entry(2, 6, b"bad")],
                leader_commit: 5,
                round: 1,
            },
            &mut out,
        );
        assert!(matches!(
            out.as_slice(),
            [(0, RaftMsg::AppendEntriesResp { success: false, .. })]
        ));
        assert_eq!(follower.log().last_index(), 1);
    }

    #[test]
    fn bounds_checks_unknown_or_out_of_range_node_ids() {
        let mut node = RaftNode::new(10, vec![10, 20, 30], RaftLog::new(), 7);
        let mut out = Vec::new();
        // Force election.
        for _ in 0..30 {
            node.tick(&mut out);
        }
        let term = node.term();
        // Spoofed/out-of-bounds NodeId votes must not panic or grant quorum.
        node.step(
            usize::MAX,
            RaftMsg::RequestVoteResp {
                term,
                granted: true,
            },
            &mut out,
        );
        node.step(
            999,
            RaftMsg::RequestVoteResp {
                term,
                granted: true,
            },
            &mut out,
        );
        assert!(!node.is_leader());

        // Legitimate peer 20 grants quorum.
        node.step(
            20,
            RaftMsg::RequestVoteResp {
                term,
                granted: true,
            },
            &mut out,
        );
        assert!(node.is_leader());

        // Out-of-bounds AppendEntriesResp / InstallSnapshotResp must not panic.
        node.step(
            usize::MAX,
            RaftMsg::AppendEntriesResp {
                term,
                success: true,
                match_index: 100,
                round: 1,
            },
            &mut out,
        );
        node.step(
            999,
            RaftMsg::InstallSnapshotResp {
                term,
                match_index: 100,
                round: 1,
            },
            &mut out,
        );
    }

    #[test]
    fn has_read_lease_enforces_noop_applied_round_and_min_timeout_from_send() {
        let mut node = RaftNode::new(0, vec![0, 1, 2], RaftLog::new(), 42);
        node.set_heartbeat_period(2); // min_election_timeout = 20
        let min_timeout = node.min_election_timeout();
        assert_eq!(min_timeout, 20);

        // Elect node 0.
        let mut out = Vec::new();
        for _ in 0..50 {
            node.tick(&mut out);
            if node.role == Role::Candidate {
                break;
            }
        }
        let term = node.term();
        out.clear();
        node.step(
            1,
            RaftMsg::RequestVoteResp {
                term,
                granted: true,
            },
            &mut out,
        );
        assert!(node.is_leader());
        // Leader has not yet committed/applied its no-op nor received heartbeat round ack.
        assert!(!node.has_read_lease());

        // Extract the initial heartbeat round emitted on becoming leader.
        let round1 = out
            .iter()
            .find_map(|(_, m)| match m {
                RaftMsg::AppendEntries { round, .. } => Some(*round),
                _ => None,
            })
            .expect("leader broadcasts initial AppendEntries");

        // Advance 5 ticks before peer 1 acks round 1 (simulating network delay).
        // Meanwhile start round 2 at tick +2.
        for _ in 0..2 {
            out.clear();
            node.tick(&mut out);
        }
        let round2 = out
            .iter()
            .find_map(|(_, m)| match m {
                RaftMsg::AppendEntries { round, .. } => Some(*round),
                _ => None,
            })
            .expect("round 2 emitted");
        assert_ne!(round1, round2);

        // A stale ack from round 1 arrives now: it advances match_index & commits the no-op,
        // so `commit_index == 1`, `current_term_committed == true`, BUT round 1 != round 2,
        // so `lease_send_tick` MUST NOT be granted!
        node.step(
            1,
            RaftMsg::AppendEntriesResp {
                term,
                success: true,
                match_index: 1,
                round: round1,
            },
            &mut out,
        );
        assert_eq!(node.commit_index(), 1);
        assert!(
            !node.has_read_lease(),
            "stale round ack must not grant lease"
        );

        // Even after round 2 acks, lease is still false until `take_committed` applies!
        node.step(
            1,
            RaftMsg::AppendEntriesResp {
                term,
                success: true,
                match_index: 1,
                round: round2,
            },
            &mut out,
        );
        assert!(
            !node.has_read_lease(),
            "lease requires last_applied == commit_index"
        );
        let committed = node.take_committed();
        assert_eq!(committed.len(), 1);
        assert!(node.has_read_lease(), "lease holds once applied");

        // Now lose connectivity and tick until just before min_election_timeout - 1
        // from round 2's send tick (19 ticks from send). Lease must expire at min_timeout - 1.
        for _ in 0..(min_timeout - 1) {
            node.tick(&mut out);
        }
        assert!(
            !node.has_read_lease(),
            "lease must expire within min_election_timeout measured from send time"
        );
    }

    #[test]
    fn install_snapshot_syncs_lagging_follower_without_corruption() {
        let mut leader_log = RaftLog::new();
        for i in 1..=5 {
            leader_log.append(entry(1, i, format!("c{i}").as_bytes()));
        }
        let mut leader = RaftNode::new(0, vec![0, 1], leader_log, 1);
        // Make node 0 leader in term 2.
        let mut out = Vec::new();
        for _ in 0..30 {
            leader.tick(&mut out);
            if leader.role == Role::Candidate {
                break;
            }
        }
        let term = leader.term();
        leader.step(
            1,
            RaftMsg::RequestVoteResp {
                term,
                granted: true,
            },
            &mut out,
        );
        // Replicate to peer 1 up to index 6 (including no-op), commit and apply on leader, then compact.
        leader.step(
            1,
            RaftMsg::AppendEntriesResp {
                term,
                success: true,
                match_index: 6,
                round: leader.hb_round,
            },
            &mut out,
        );
        let _ = leader.take_committed();
        leader.compact_with_snapshot(1, || b"snap-at-6".to_vec());
        assert_eq!(leader.log().snapshot_index(), 6);

        // Follower 1 had stale conflicting uncommitted entries and never got snapshot.
        let mut follower_log = RaftLog::new();
        follower_log.append(entry(1, 1, b"stale1"));
        follower_log.append(entry(1, 2, b"stale2"));
        let mut follower = RaftNode::new(1, vec![0, 1], follower_log, 2);

        // Leader thinks follower is at next_index = 3 <= snapshot_index(6), so send_append sends InstallSnapshot.
        if let Some(slot) = leader.slot(1) {
            leader.next_index[slot] = 3;
            leader.match_index[slot] = 2;
        }
        out.clear();
        leader.send_append(1, &mut out);
        let snap_msg = out.pop().expect("InstallSnapshot emitted").1;
        assert!(matches!(snap_msg, RaftMsg::InstallSnapshot { .. }));

        let mut fout = Vec::new();
        follower.step(0, snap_msg, &mut fout);
        assert_eq!(
            follower.take_installed_snapshot(),
            Some((6, b"snap-at-6".to_vec()))
        );
        assert_eq!(follower.commit_index(), 6);
        assert_eq!(follower.last_applied(), 6);
        assert_eq!(follower.log().last_index(), 6);

        // Subsequent proposal from leader replicates normally after snapshot.
        let (_, resp) = fout.pop().unwrap();
        leader.step(1, resp, &mut out);
        let idx7 = leader.propose(b"after-snap".to_vec()).unwrap();
        assert_eq!(idx7, 7);
        out.clear();
        leader.send_append(1, &mut out);
        let append_msg = out.pop().unwrap().1;
        follower.step(0, append_msg, &mut fout);
        assert_eq!(follower.log().last_index(), 7);
        assert_eq!(follower.log().command_at(7), Some(b"after-snap".as_slice()));
    }
}
