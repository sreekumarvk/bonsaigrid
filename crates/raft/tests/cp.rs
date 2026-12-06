//! The CP group driver: a client op submitted to any member — leader or
//! follower — commits through Raft and completes on the member the client is on,
//! with the correct linearizable reply. Exercises forward-to-leader routing.

use raft::atomiclong::AlOp;
use raft::cp::{
    al_command, fl_command, sess_command, ClientId, Completion, CpGroup, CpMsg, CpReply,
};
use raft::fencedlock::FlOp;
use raft::session::SessOp;
use raft::{NodeId, RaftLog, RaftNode};
use std::collections::HashSet;

struct CpSim {
    groups: Vec<CpGroup>,
    alive: Vec<bool>,
    bus: Vec<(NodeId, NodeId, CpMsg)>,
    cut: HashSet<(NodeId, NodeId)>,
    /// Completions observed at each member (client op answered here).
    done: Vec<Vec<Completion>>,
}

impl CpSim {
    fn new(n: usize) -> CpSim {
        let peers: Vec<NodeId> = (0..n).collect();
        let groups = (0..n)
            .map(|i| {
                let mut node = RaftNode::new(i, peers.clone(), RaftLog::new(), 0x6C7 + i as u64);
                node.set_heartbeat_period(2);
                CpGroup::new(node)
            })
            .collect();
        CpSim {
            groups,
            alive: vec![true; n],
            bus: Vec::new(),
            cut: HashSet::new(),
            done: vec![Vec::new(); n],
        }
    }

    fn linked(&self, a: NodeId, b: NodeId) -> bool {
        self.alive[a] && self.alive[b] && !self.cut.contains(&(a, b)) && !self.cut.contains(&(b, a))
    }

    fn route(&mut self, from: NodeId, out: Vec<(NodeId, CpMsg)>) {
        for (to, msg) in out {
            if self.linked(from, to) {
                self.bus.push((from, to, msg));
            }
        }
    }

    fn step(&mut self) {
        for (from, to, msg) in std::mem::take(&mut self.bus) {
            if !self.linked(from, to) {
                continue;
            }
            let mut out = Vec::new();
            self.groups[to].step(from, msg, &mut out);
            self.route(to, out);
        }
        for i in 0..self.groups.len() {
            if !self.alive[i] {
                continue;
            }
            let mut out = Vec::new();
            self.groups[i].tick(&mut out);
            self.route(i, out);
            let c = self.groups[i].take_completions();
            self.done[i].extend(c);
        }
    }

    fn run(&mut self, steps: usize) {
        for _ in 0..steps {
            self.step();
        }
    }

    fn leader(&self) -> Option<NodeId> {
        let leaders: Vec<NodeId> = (0..self.groups.len())
            .filter(|&i| self.alive[i] && self.groups[i].is_leader())
            .collect();
        if leaders.len() == 1 {
            Some(leaders[0])
        } else {
            None
        }
    }

    /// Submit a client op at member `member`.
    fn submit(&mut self, member: NodeId, client: ClientId, command: Vec<u8>) {
        let mut out = Vec::new();
        self.groups[member].submit(client, command, &mut out);
        self.route(member, out);
    }

    /// Find the completion for `client` across all members.
    fn completion(&self, client: ClientId) -> Option<&Completion> {
        self.done.iter().flatten().find(|c| c.client == client)
    }
}

#[test]
fn op_on_leader_completes_locally() {
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");
    sim.submit(leader, 1, al_command("c", &AlOp::AddAndGet(5)));
    sim.run(60);
    let done = sim.completion(1).expect("op 1 completed");
    assert_eq!(done.reply, CpReply::Long(5));
    // The completion surfaced on the member the client was connected to.
    assert!(sim.done[leader].iter().any(|c| c.client == 1));
}

#[test]
fn op_on_follower_forwards_and_completes() {
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");
    let follower = (0..3).find(|&i| i != leader).unwrap();
    sim.submit(follower, 7, al_command("c", &AlOp::AddAndGet(3)));
    sim.run(80);
    let done = sim.completion(7).expect("op 7 completed");
    assert_eq!(
        done.reply,
        CpReply::Long(3),
        "reply routed back to the follower"
    );
    assert!(
        sim.done[follower].iter().any(|c| c.client == 7),
        "completion surfaced on the follower the client is on"
    );
    // Every replica applied the increment.
    for i in 0..3 {
        assert_eq!(
            sim.groups[i].sm().atomic_long().get("c"),
            3,
            "replica {i} applied"
        );
    }
}

#[test]
fn interleaved_ops_from_all_members_are_linearizable() {
    let mut sim = CpSim::new(5);
    sim.run(80);
    // Each member's client fires an increment; replies must reflect a consistent
    // total order (values 1..=5 each observed exactly once).
    for member in 0..5 {
        sim.submit(
            member,
            member as ClientId,
            al_command("c", &AlOp::AddAndGet(1)),
        );
    }
    sim.run(150);
    let replies: Vec<i64> = (0..5)
        .map(|c| match sim.completion(c as ClientId).map(|x| &x.reply) {
            Some(CpReply::Long(v)) => *v,
            other => panic!("op {c} not completed: {other:?}"),
        })
        .collect();
    let mut sorted = replies.clone();
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        vec![1, 2, 3, 4, 5],
        "replies form a total order: {replies:?}"
    );
    // Final replicated value is 5 on every alive replica.
    for i in 0..5 {
        assert_eq!(
            sim.groups[i].sm().atomic_long().get("c"),
            5,
            "replica {i} final value"
        );
    }
}

#[test]
fn cpmap_ops_replicate_through_raft() {
    use raft::cp::cm_command;
    use raft::cpmap::MapOp;
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");

    // First put → no previous; second put → the old value; both via the log.
    sim.submit(
        leader,
        1,
        cm_command("m", &MapOp::Put(b"k".to_vec(), b"v1".to_vec())),
    );
    sim.run(40);
    assert_eq!(sim.completion(1).unwrap().reply, CpReply::Data(None));
    sim.submit(
        leader,
        2,
        cm_command("m", &MapOp::Put(b"k".to_vec(), b"v2".to_vec())),
    );
    sim.run(40);
    assert_eq!(
        sim.completion(2).unwrap().reply,
        CpReply::Data(Some(b"v1".to_vec()))
    );

    // A stale CAS fails linearizably.
    sim.submit(
        leader,
        3,
        cm_command(
            "m",
            &MapOp::CompareAndSet(b"k".to_vec(), b"WRONG".to_vec(), b"v3".to_vec()),
        ),
    );
    sim.run(40);
    assert_eq!(sim.completion(3).unwrap().reply, CpReply::Bool(false));

    // Every replica applied the same committed state.
    for i in 0..3 {
        assert_eq!(
            sim.groups[i].sm().cp_map().get("m", b"k"),
            Some(b"v2".to_vec()),
            "replica {i}"
        );
    }
}

#[test]
fn read_lease_holds_on_leader_and_lapses_when_partitioned() {
    use raft::cp::cm_command;
    use raft::cpmap::MapOp;
    let mut sim = CpSim::new(5);
    sim.run(120);
    let leader = sim.leader().expect("a leader");
    assert!(
        sim.groups[leader].has_read_lease(),
        "an established leader holds the read lease"
    );

    // A committed write is then visible to a lease-read (local SM, no log append).
    sim.submit(
        leader,
        1,
        cm_command("m", &MapOp::Put(b"k".to_vec(), b"v".to_vec())),
    );
    sim.run(40);
    assert!(sim.groups[leader].has_read_lease());
    assert_eq!(
        sim.groups[leader].sm().cp_map().get("m", b"k"),
        Some(b"v".to_vec()),
        "lease read returns the committed value"
    );

    // Partition the leader from every other member.
    for other in 0..5 {
        if other != leader {
            sim.cut.insert((leader, other));
            sim.cut.insert((other, leader));
        }
    }
    // With no majority contact, the old leader's lease lapses (so it will NOT serve a
    // possibly-stale read), while the majority side elects a fresh leader with a lease.
    sim.run(250);
    assert!(
        !sim.groups[leader].has_read_lease(),
        "a partitioned leader loses its read lease (no stale reads)"
    );
    assert!(
        (0..5).any(|i| i != leader && sim.groups[i].has_read_lease()),
        "the majority side elected a new leader that holds the lease"
    );
}

/// Helper: extract a Long reply for `client`.
fn long_reply(sim: &CpSim, client: ClientId) -> i64 {
    match sim.completion(client).map(|c| &c.reply) {
        Some(CpReply::Long(v)) => *v,
        other => panic!("client {client} not a Long: {other:?}"),
    }
}

#[test]
fn session_expiry_auto_releases_fenced_lock() {
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");

    // Client A and B create sessions; A locks "lk".
    sim.submit(leader, 1, sess_command(&SessOp::Create));
    sim.submit(leader, 10, sess_command(&SessOp::Create));
    sim.run(20);
    let sid_a = long_reply(&sim, 1);
    let sid_b = long_reply(&sim, 10);
    assert!(sid_a > 0, "session A created");
    assert!(sid_b > 0, "session B created");

    sim.submit(
        leader,
        2,
        fl_command(
            "lk",
            &FlOp::Lock {
                session: sid_a,
                thread: 1,
            },
        ),
    );
    sim.run(20);
    let fence_a = long_reply(&sim, 2);
    assert!(fence_a > 0, "A holds the lock");

    // Another owner cannot take it while A's session is alive.
    sim.submit(
        leader,
        3,
        fl_command(
            "lk",
            &FlOp::Lock {
                session: sid_b,
                thread: 2,
            },
        ),
    );
    sim.run(20);
    assert_eq!(long_reply(&sim, 3), 0, "lock is held; B refused");

    // Advance the session clock past the TTL WITHOUT heartbeating A (keep B alive).
    for i in 0..40 {
        sim.submit(leader, 1000 + i, sess_command(&SessOp::Tick));
        if i % 10 == 0 {
            sim.submit(leader, 2000 + i, sess_command(&SessOp::Heartbeat(sid_b)));
        }
        sim.run(4);
    }

    // B can now acquire "lk" — A's lock was auto-released — with a HIGHER fence.
    sim.submit(
        leader,
        4,
        fl_command(
            "lk",
            &FlOp::Lock {
                session: sid_b,
                thread: 2,
            },
        ),
    );
    sim.run(30);
    let fence_b = long_reply(&sim, 4);
    assert!(
        fence_b > fence_a,
        "auto-released; B acquires with a strictly greater fence ({fence_b} > {fence_a})"
    );
}

#[test]
fn session_expiry_auto_releases_semaphore_permits() {
    use raft::cp::sem_command;
    use raft::semaphore::SemOp;
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");

    sim.submit(leader, 1, sem_command("sem", &SemOp::Init(5)));
    sim.submit(leader, 2, sess_command(&SessOp::Create));
    sim.submit(leader, 3, sess_command(&SessOp::Create));
    sim.run(30);
    let sid_a = long_reply(&sim, 2);
    let sid_b = long_reply(&sim, 3);

    // Session A acquires 3 permits, session B acquires 2 permits (pool now 0).
    sim.submit(
        leader,
        4,
        sem_command(
            "sem",
            &SemOp::Acquire {
                permits: 3,
                session: sid_a,
            },
        ),
    );
    sim.submit(
        leader,
        5,
        sem_command(
            "sem",
            &SemOp::Acquire {
                permits: 2,
                session: sid_b,
            },
        ),
    );
    sim.run(30);
    assert_eq!(sim.completion(4).unwrap().reply, CpReply::Bool(true));
    assert_eq!(sim.completion(5).unwrap().reply, CpReply::Bool(true));
    assert_eq!(sim.groups[leader].sm().semaphore().available("sem"), 0);

    // Closing session B explicitly returns its 2 permits.
    sim.submit(leader, 6, sess_command(&SessOp::Close(sid_b)));
    sim.run(30);
    assert_eq!(sim.groups[leader].sm().semaphore().available("sem"), 2);

    // Expiring session A via ticks returns its 3 permits as well (back to 5).
    for i in 0..40 {
        sim.submit(leader, 2000 + i, sess_command(&SessOp::Tick));
        sim.run(4);
    }
    sim.run(20);
    for i in 0..3 {
        assert_eq!(
            sim.groups[i].sm().semaphore().available("sem"),
            5,
            "replica {i} restored all 5 permits"
        );
    }
}

#[test]
fn fenced_lock_ownership_state_replicates_through_raft() {
    use raft::fencedlock::LockOwnershipState;
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");
    let follower = (0..3).find(|&i| i != leader).unwrap();

    sim.submit(leader, 1, fl_command("lk", &FlOp::GetLockOwnershipState));
    sim.submit(leader, 10, sess_command(&SessOp::Create));
    sim.run(30);
    let sid = long_reply(&sim, 10);
    let CpReply::Data(Some(raw)) = &sim.completion(1).unwrap().reply else {
        panic!("expected Data reply");
    };
    assert_eq!(
        LockOwnershipState::from_bytes(raw),
        Some(LockOwnershipState::UNLOCKED)
    );

    sim.submit(
        follower,
        2,
        fl_command(
            "lk",
            &FlOp::Lock {
                session: sid,
                thread: 7,
            },
        ),
    );
    sim.submit(
        follower,
        3,
        fl_command(
            "lk",
            &FlOp::Lock {
                session: sid,
                thread: 7,
            },
        ),
    );
    sim.submit(follower, 4, fl_command("lk", &FlOp::GetLockOwnershipState));
    sim.run(60);
    let fence = long_reply(&sim, 2);
    let CpReply::Data(Some(raw2)) = &sim.completion(4).unwrap().reply else {
        panic!("expected Data reply");
    };
    assert_eq!(
        LockOwnershipState::from_bytes(raw2),
        Some(LockOwnershipState {
            fence,
            lock_count: 2,
            session_id: sid,
            thread_id: 7,
        })
    );
}

#[test]
fn partitioned_follower_catches_up_via_install_snapshot_after_compaction() {
    use raft::cp::{cm_command, sem_command};
    use raft::cpmap::MapOp;
    use raft::semaphore::SemOp;
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");
    let follower = (0..3).find(|&i| i != leader).unwrap();

    sim.submit(leader, 10, sess_command(&SessOp::Create));
    sim.run(20);
    let sid = long_reply(&sim, 10);

    // Partition `follower` away from the majority.
    for other in 0..3 {
        if other != follower {
            sim.cut.insert((follower, other));
            sim.cut.insert((other, follower));
        }
    }

    // Commit > 260 operations across multiple primitives so the leader exceeds
    // COMPACT_KEEP (256) and compacts its log past what `follower` ever saw.
    sim.submit(leader, 1, sem_command("s", &SemOp::Init(10)));
    sim.submit(
        leader,
        2,
        cm_command("m", &MapOp::Put(b"hello".to_vec(), b"world".to_vec())),
    );
    sim.submit(
        leader,
        3,
        fl_command(
            "lk",
            &FlOp::Lock {
                session: sid,
                thread: 1,
            },
        ),
    );
    for i in 0..270u64 {
        sim.submit(leader, 100 + i, al_command("cnt", &AlOp::AddAndGet(1)));
        if i % 20 == 19 {
            sim.run(10);
        }
    }
    sim.run(60);

    // Leader has compacted its log; follower is still stuck at index 0.
    assert!(
        sim.groups[leader].raft().log().snapshot_index() >= 200,
        "leader compacted log (snapshot_index={})",
        sim.groups[leader].raft().log().snapshot_index()
    );
    assert_eq!(sim.groups[follower].sm().atomic_long().get("cnt"), 0);

    // Heal the partition -> leader sends InstallSnapshot, follower restores full SM.
    sim.cut.clear();
    sim.run(80);

    assert_eq!(
        sim.groups[follower].sm().atomic_long().get("cnt"),
        270,
        "follower caught up AtomicLong via InstallSnapshot"
    );
    assert_eq!(
        sim.groups[follower].sm().cp_map().get("m", b"hello"),
        Some(b"world".to_vec()),
        "follower caught up CPMap via InstallSnapshot"
    );
    assert_eq!(sim.groups[follower].sm().semaphore().available("s"), 10);
    assert!(sim.groups[follower].sm().fenced_lock().is_locked("lk"));

    // Subsequent ops replicate normally after InstallSnapshot.
    sim.submit(follower, 999, al_command("cnt", &AlOp::AddAndGet(5)));
    sim.run(60);
    assert_eq!(long_reply(&sim, 999), 275);
    for i in 0..3 {
        assert_eq!(sim.groups[i].sm().atomic_long().get("cnt"), 275);
    }
}

#[test]
fn durable_snapshot_survives_restart() {
    let dir = std::env::temp_dir().join(format!("bonsai_raft_snap_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let log = RaftLog::open_durable(&dir).unwrap();
        let node = RaftNode::new(0, vec![0], log, 1);
        let mut g = CpGroup::new(node);
        let mut out = Vec::new();
        for _ in 0..30 {
            g.tick(&mut out);
        }
        assert!(g.is_leader());
        for i in 1..=20u64 {
            g.submit(i, al_command("x", &AlOp::AddAndGet(3)), &mut out);
            g.tick(&mut out);
        }
        assert_eq!(g.sm().atomic_long().get("x"), 60);
        g.compact_now(5);
        assert!(g.raft().log().snapshot_index() >= 20);
        assert_eq!(g.raft().log().len(), 0);
        // Append one post-snapshot entry.
        g.submit(99, al_command("x", &AlOp::AddAndGet(7)), &mut out);
        g.tick(&mut out);
        assert_eq!(g.sm().atomic_long().get("x"), 67);
    }
    // Reopen from disk and verify snapshot + tail restore cleanly.
    {
        let log = RaftLog::open_durable(&dir).unwrap();
        assert!(log.snapshot_index() >= 20);
        assert_eq!(log.len(), 1);
        let node = RaftNode::new(0, vec![0], log, 2);
        let mut g = CpGroup::new(node);
        assert_eq!(g.sm().atomic_long().get("x"), 60);
        let mut out = Vec::new();
        for _ in 0..30 {
            g.tick(&mut out);
        }
        // Proposing in the new term commits the recovered tail entry too.
        g.submit(100, al_command("x", &AlOp::AddAndGet(1)), &mut out);
        g.tick(&mut out);
        assert_eq!(g.sm().atomic_long().get("x"), 68);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pending_keyed_by_index_term_and_cleans_up_on_overwrite_and_timeout() {
    let mut sim = CpSim::new(3);
    sim.run(80);
    let old_leader = sim.leader().expect("initial leader");
    let others: Vec<NodeId> = (0..3).filter(|&i| i != old_leader).collect();

    // Partition old_leader away from the majority.
    for &o in &others {
        sim.cut.insert((old_leader, o));
        sim.cut.insert((o, old_leader));
    }

    // Submit client 101 to old_leader (uncommitted in term 1 at index `idx`).
    let idx_before = sim.groups[old_leader].raft().log().last_index();
    sim.submit(old_leader, 101, al_command("c", &AlOp::Set(111)));
    assert_eq!(sim.groups[old_leader].pending_len(), 1);
    assert_eq!(
        sim.groups[old_leader].raft().log().last_index(),
        idx_before + 1
    );

    // Majority elects a new leader in a newer term and commits client 202 (plus no-op).
    sim.run(100);
    let new_leader = others
        .iter()
        .copied()
        .find(|&i| sim.groups[i].is_leader())
        .expect("majority elected new leader");
    sim.submit(new_leader, 202, al_command("c", &AlOp::Set(222)));
    sim.run(40);
    assert_eq!(sim.completion(202).unwrap().reply, CpReply::Nil);

    // Heal partition: old_leader truncates its uncommitted entry at `idx_before + 1`
    // and adopts the new leader's entry at the same index in a newer term.
    // Client 101 MUST NOT receive client 202's completion, and pending must clear.
    sim.cut.clear();
    sim.run(60);
    assert!(
        sim.completion(101).is_none(),
        "stale pending op from old term must never match a newer-term entry at the same index"
    );
    assert_eq!(sim.groups[old_leader].pending_len(), 0);

    // Also test timeout cleanup on a partitioned minority leader with no healing.
    let cur_leader = sim.leader().expect("leader after heal");
    for o in 0..3 {
        if o != cur_leader {
            sim.cut.insert((cur_leader, o));
            sim.cut.insert((o, cur_leader));
        }
    }
    sim.submit(cur_leader, 303, al_command("c", &AlOp::Set(333)));
    assert_eq!(sim.groups[cur_leader].pending_len(), 1);
    sim.run(1100);
    assert_eq!(
        sim.groups[cur_leader].pending_len(),
        0,
        "timed-out uncommitted pending op must be evicted"
    );
}

#[test]
fn idle_tick_suppression_avoids_sessop_tick_flood() {
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");
    let baseline_index = sim.groups[leader].raft().log().last_index();

    // Run 2500 ticks (> 2 * SESSION_TICK_INTERVAL) with NO active sessions.
    // Log must not advance with idle SessOp::Tick entries.
    sim.run(2500);
    let leader = sim.leader().expect("leader remains");
    assert_eq!(
        sim.groups[leader].raft().log().last_index(),
        baseline_index,
        "no SessOp::Tick entries proposed while sessions are idle"
    );

    // Create a session -> SessOp::Tick now runs and eventually expires it.
    sim.submit(leader, 1, sess_command(&SessOp::Create));
    sim.run(20);
    let sid = long_reply(&sim, 1);
    assert!(sim.groups[leader].sm().sessions().is_active(sid));
    let after_create = sim.groups[leader].raft().log().last_index();
    sim.run(1100);
    assert!(
        sim.groups[leader].raft().log().last_index() > after_create,
        "SessOp::Tick advances when an active session exists"
    );
}

#[test]
fn fenced_lock_rejects_unknown_or_expired_session_in_cp_group() {
    let mut sim = CpSim::new(3);
    sim.run(80);
    let leader = sim.leader().expect("a leader");
    sim.submit(
        leader,
        1,
        fl_command(
            "lk",
            &FlOp::Lock {
                session: 9999,
                thread: 1,
            },
        ),
    );
    sim.run(20);
    assert_eq!(
        long_reply(&sim, 1),
        0,
        "non-existent session cannot acquire FencedLock"
    );
    assert!(!sim.groups[leader].sm().fenced_lock().is_locked("lk"));
}
