//! Deterministic simulation testing (DST) for the distributed member layer.
//!
//! `madsim` is not usable here — it virtualizes `tokio`'s network, and this
//! system runs on raw `io_uring`. Instead we exploit the seam the production
//! design already provides: the member state machine is the [`Handler`] trait
//! (`on_msg` / `on_tick` → `outbox`) driven by *tick-based virtual time*, with
//! no wall-clock and no socket calls inside the logic. So we run N real
//! [`MemberHandler`]s in a single thread, shuttle their outbox messages through
//! an in-memory bus, advance a tick counter by hand, and inject faults. This is
//! the *exact* production replication/coordination/migration code — only the
//! io_uring transport (pure plumbing, covered by loopback + wire golden tests)
//! is replaced.
//!
//! Everything is seeded and single-threaded, so any failure reproduces byte for
//! byte from its seed.

use crate::cluster_coordinator::Coordinator;
use crate::events::EventBroker;
use crate::handlers::PARTITION_COUNT;
use crate::member_thread::{ClusterEvent, MemberHandler, MemberHandlerArgs, MemberJob};
use crate::membership::{Cluster, MemberInfo};
use member::transport::{Handler, Peers};
use member::wire::Msg;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use store::Store;

/// Seeded splitmix64 — a deterministic PRNG with no external deps and no thread
/// RNG (both of which would break replayability).
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed)
    }
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// Uniform in `0..n` (0 when `n == 0`).
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
}

/// One simulated member: the real handler plus the handles a reactor would own.
struct Node {
    handler: MemberHandler,
    /// Producer side of the member's job ring — the reactor pushes replicated
    /// writes here; we use it to inject client writes.
    job_tx: spsc::Producer<MemberJob>,
    store: Arc<Store>,
    broker: Arc<EventBroker>,
    /// Kept alive so `emit_view` pushes never fail; we introspect state directly
    /// instead of consuming these.
    _events_rx: spsc::Consumer<ClusterEvent>,
    alive: bool,
}

/// A message in flight on the simulated network.
struct InFlight {
    from: usize,
    to: usize,
    msg: Msg,
    due: u64,
    seq: u64,
}

/// A pending client write the caller can poll for acknowledgement.
pub(crate) struct Ticket {
    conn: u64,
    owner: usize,
}

/// Why a client write was refused before it could replicate.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WriteReject {
    /// The routed partition owner is down.
    OwnerDown,
    /// The owner's view lacks quorum (split-brain protection).
    QuorumRejected,
}

/// An in-process, deterministic cluster of member state machines.
pub(crate) struct SimCluster {
    nodes: Vec<Node>,
    bus: Vec<InFlight>,
    tick: u64,
    seq: u64,
    rng: Rng,
    /// Directional cut links `(from, to)` — models network partitions.
    cut: HashSet<(usize, usize)>,
    /// Targeted per-link drop counters `(from, to) -> remaining_drops`.
    targeted_drops: HashMap<(usize, usize), usize>,
    /// Random packet drop percentage `0..=100`.
    drop_pct: u64,
    /// Total messages dropped by `drop_pct` or `targeted_drops`.
    dropped_count: u64,
    /// Messages arrive in `1..=max_latency` ticks; >1 induces reordering.
    max_latency: u64,
    next_op: u64,
    next_conn: u64,
    /// Canonical partition table used to route client writes (what a smart
    /// client would hold). Refreshed from a member's view after failover.
    route: Cluster,
}

impl SimCluster {
    /// Build an `n`-member cluster with `backups` sync backups and the given
    /// `quorum`. Each member's store is tagged with its index exactly as
    /// production (`with_shards_seed(1, self_index)`), so HLC stamp / merge
    /// behaviour is faithful.
    pub(crate) fn new(n: usize, backups: usize, quorum: usize, seed: u64) -> SimCluster {
        let members: Vec<MemberInfo> = (0..n)
            .map(|i| {
                MemberInfo::new(
                    (1, i as i64 + 1),
                    "127.0.0.1".into(),
                    5901 + i as i32,
                    17901 + i as i32,
                    i as u64,
                )
            })
            .collect();
        let base = Cluster::new(members, backups, quorum);

        // Short heartbeat cadence keeps sims fast: interval 2 ticks, death after 10.
        let (hb_interval, hb_timeout) = (2u64, 10u64);
        let mut nodes = Vec::with_capacity(n);
        for i in 0..n {
            let store = Arc::new(Store::with_shards_seed(1, i as u64));
            let broker = Arc::new(EventBroker::new((1, i as i64 + 1)));
            let (job_tx, job_rx) = spsc::channel::<MemberJob>(4096);
            let (ev_tx, ev_rx) = spsc::channel::<ClusterEvent>(4096);
            let coord = Coordinator::new(base.clone(), (1, i as i64 + 1), hb_interval, hb_timeout);
            let peers: Peers = Rc::new(RefCell::new(HashMap::new()));
            let handler = MemberHandler::new(MemberHandlerArgs {
                store: store.clone(),
                broker: broker.clone(),
                rx: job_rx,
                coord,
                events: ev_tx,
                merge_latest: true,
                peers,
                self_index: i,
            });
            nodes.push(Node {
                handler,
                job_tx,
                store,
                broker,
                _events_rx: ev_rx,
                alive: true,
            });
        }
        SimCluster {
            nodes,
            bus: Vec::new(),
            tick: 0,
            seq: 0,
            rng: Rng::new(seed),
            cut: HashSet::new(),
            targeted_drops: HashMap::new(),
            drop_pct: 0,
            dropped_count: 0,
            max_latency: 1,
            next_op: 1,
            next_conn: 1,
            route: base,
        }
    }

    // ---- fault controls -----------------------------------------------------

    /// Crash member `i`: it stops ticking and every message to/from it is lost.
    pub(crate) fn kill(&mut self, i: usize) {
        self.nodes[i].alive = false;
        self.route.alive[i] = false;
    }

    /// Sever every link between the two groups (both directions).
    pub(crate) fn partition(&mut self, a: &[usize], b: &[usize]) {
        for &x in a {
            for &y in b {
                self.cut.insert((x, y));
                self.cut.insert((y, x));
            }
        }
    }

    /// Heal previously severed links between the two groups (both directions).
    pub(crate) fn heal(&mut self, a: &[usize], b: &[usize]) {
        for &x in a {
            for &y in b {
                self.cut.remove(&(x, y));
                self.cut.remove(&(y, x));
            }
        }
    }

    /// Set probabilistic packet drop rate in percent (`0..=100`).
    pub(crate) fn set_drop_rate(&mut self, pct: u64) {
        self.drop_pct = pct.min(100);
    }

    /// Drop the next `count` messages sent along link `from -> to`.
    pub(crate) fn drop_next_from(&mut self, from: usize, to: usize, count: usize) {
        *self.targeted_drops.entry((from, to)).or_insert(0) += count;
    }

    pub(crate) fn dropped_count(&self) -> u64 {
        self.dropped_count
    }

    /// Set the maximum per-message delivery latency in ticks (>1 reorders).
    pub(crate) fn set_latency(&mut self, max: u64) {
        self.max_latency = max.max(1);
    }

    // ---- driving the simulation --------------------------------------------

    /// Advance one virtual tick: deliver everything due, then tick every node.
    pub(crate) fn step(&mut self) {
        self.tick += 1;

        // Collect messages due this tick and deliver them in a deterministic
        // (due, seq) order regardless of bus vector churn.
        let mut due: Vec<InFlight> = Vec::new();
        let mut i = 0;
        while i < self.bus.len() {
            if self.bus[i].due <= self.tick {
                due.push(self.bus.swap_remove(i));
            } else {
                i += 1;
            }
        }
        due.sort_by_key(|m| (m.due, m.seq));
        for m in due {
            // A link cut or a kill after enqueue still swallows the message.
            if !self.linked(m.from, m.to) {
                continue;
            }
            let mut outbox = Vec::new();
            self.nodes[m.to].handler.on_msg(m.from, m.msg, &mut outbox);
            self.route(m.to, outbox);
        }

        for i in 0..self.nodes.len() {
            if !self.nodes[i].alive {
                continue;
            }
            let mut outbox = Vec::new();
            self.nodes[i].handler.on_tick(&mut outbox);
            self.route(i, outbox);
        }
    }

    /// Advance `ticks` steps.
    pub(crate) fn run(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.step();
        }
    }

    /// Step until the ticket's deferred response is delivered, or give up after
    /// `max_ticks`. Returns whether it succeeded (`ok:...`, not a TimeoutException).
    pub(crate) fn run_until_acked(&mut self, t: &Ticket, max_ticks: u64) -> bool {
        self.run_until_delivery(t, max_ticks)
            .is_some_and(|b| b.starts_with(b"ok:"))
    }

    /// Step until any deferred payload (success or TimeoutException) lands on
    /// `t.conn`, or `None` after `max_ticks`.
    pub(crate) fn run_until_delivery(&mut self, t: &Ticket, max_ticks: u64) -> Option<Vec<u8>> {
        for _ in 0..max_ticks {
            self.step();
            let mut drained = self.nodes[t.owner].broker.drain(t.conn);
            if !drained.is_empty() {
                return Some(drained.remove(0));
            }
        }
        None
    }

    // ---- client operations --------------------------------------------------

    /// Inject a client put routed to the partition owner, applying the same
    /// quorum gate the request dispatcher uses. On success the owner has applied
    /// locally and queued synchronous replication; poll the [`Ticket`] with
    /// [`run_until_acked`](Self::run_until_acked).
    pub(crate) fn client_put(
        &mut self,
        map: &str,
        key: &[u8],
        val: &[u8],
    ) -> Result<Ticket, WriteReject> {
        let partition = serialization::partition_id(key, PARTITION_COUNT);
        let owner = self.route.owner(partition);
        if !self.nodes[owner].alive {
            return Err(WriteReject::OwnerDown);
        }
        // Mirrors handlers.rs: quorum-gated writes are rejected, not buffered.
        if !self.nodes[owner].handler.cluster().has_quorum() {
            return Err(WriteReject::QuorumRejected);
        }
        // Owner applies locally, then hands the mutation to its member thread.
        self.nodes[owner].store.put(map, key.to_vec(), val.to_vec());
        let stamp = self.nodes[owner].store.next_stamp();
        let op_id = self.next_op;
        self.next_op += 1;
        let conn = self.next_conn;
        self.next_conn += 1;
        let msg = Msg::BackupPut {
            op_id,
            name: map.to_string(),
            key: key.to_vec(),
            value: val.to_vec(),
            ttl_ms: 0,
            stamp,
        };
        let job = MemberJob::Replicate {
            partition,
            op_id,
            msg,
            conn_id: conn,
            response: format!("ok:{conn}").into_bytes(),
            sync_gate: None,
        };
        let _ = self.nodes[owner].job_tx.push(job);
        Ok(Ticket { conn, owner })
    }

    /// Would a client write reaching member `i` be accepted (alive + quorum)?
    /// This is the split-brain predicate: a minority member must answer `false`.
    pub(crate) fn accepts_writes(&self, i: usize) -> bool {
        self.nodes[i].alive && self.nodes[i].handler.cluster().has_quorum()
    }

    // ---- reads / introspection ---------------------------------------------

    /// Owner-only read (strictly reads from the partition's current primary
    /// owner in `self.route`, never falling back to backup copies).
    pub(crate) fn read_owner(&self, map: &str, key: &[u8]) -> Option<Vec<u8>> {
        let partition = serialization::partition_id(key, PARTITION_COUNT);
        let owner = self.route.owner_of(partition);
        if !self.nodes[owner].alive {
            return None;
        }
        self.nodes[owner].store.get(map, key)
    }

    /// The value on any *alive* member — the durability check (no acked write
    /// may vanish from the whole live cluster).
    pub(crate) fn read_any_alive(&self, map: &str, key: &[u8]) -> Option<Vec<u8>> {
        for n in &self.nodes {
            if n.alive {
                if let Some(v) = n.store.get(map, key) {
                    return Some(v);
                }
            }
        }
        None
    }

    /// What member `i` currently believes about liveness.
    pub(crate) fn live_count(&self, i: usize) -> usize {
        self.nodes[i].handler.cluster().live_count()
    }

    /// Point the client routing table at member `i`'s post-failover view.
    pub(crate) fn refresh_route_from(&mut self, i: usize) {
        self.route = self.nodes[i].handler.cluster().clone();
    }

    // ---- internals ----------------------------------------------------------

    /// A message can traverse `a -> b` only if both ends are alive and the link
    /// isn't cut.
    fn linked(&self, a: usize, b: usize) -> bool {
        self.nodes[a].alive
            && self.nodes[b].alive
            && !self.cut.contains(&(a, b))
            && !self.cut.contains(&(b, a))
    }

    /// Enqueue a handler's outbox onto the bus, applying loss and latency.
    fn route(&mut self, from: usize, outbox: Vec<(usize, Msg)>) {
        for (to, msg) in outbox {
            if to == from || to >= self.nodes.len() || !self.linked(from, to) {
                continue;
            }
            if let Some(rem) = self.targeted_drops.get_mut(&(from, to)) {
                if *rem > 0 {
                    *rem -= 1;
                    self.dropped_count += 1;
                    continue;
                }
            }
            if self.drop_pct > 0 && self.rng.below(100) < self.drop_pct {
                self.dropped_count += 1;
                continue;
            }
            let latency = 1 + self.rng.below(self.max_latency);
            let seq = self.seq;
            self.seq += 1;
            self.bus.push(InFlight {
                from,
                to,
                msg,
                due: self.tick + latency,
                seq,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bring a cluster to a steady state: heartbeats flow long enough that every
    /// member has a `last_seen` entry for every peer (so nobody is falsely
    /// declared dead later).
    fn settle(sim: &mut SimCluster) {
        sim.run(20);
    }

    /// INVARIANT 1 — Durability across failover.
    /// Every write acknowledged to the client must survive the loss of its
    /// partition owner: the synchronous backup holds it and is promoted.
    /// Distributed SQL: a COUNT(*) scattered from one member gathers each
    /// member's local partial and merges to the cluster-wide total.
    #[test]
    fn distributed_sql_count_scatters_gathers_and_merges() {
        let mut sim = SimCluster::new(3, 1, 2, 0x5017);
        settle(&mut sim);
        // Place 43 distinct keys on their primary owners AND duplicate copies on
        // each partition's backup node. Primary-only sql_local must count 43,
        // never double-counting backup replicas (which would yield 86).
        for k in 0..43u32 {
            let key = query::json::string_data(&format!("sql-k-{k}"));
            let p = serialization::partition_id(&key, PARTITION_COUNT);
            let owner = sim.route.owner_of(p);
            sim.nodes[owner]
                .store
                .put_ttl("m", key.clone(), b"v".to_vec(), 0);
            for b in sim.route.backups_of(p) {
                sim.nodes[b]
                    .store
                    .put_ttl("m", key.clone(), b"v".to_vec(), 0);
            }
        }
        let conn = 77;
        let pushed = sim.nodes[0].job_tx.push(MemberJob::SqlScatter {
            conn_id: conn,
            correlation: 5,
            sql: "SELECT COUNT(*) FROM m".into(),
        });
        assert!(pushed.is_ok(), "job queued");
        sim.run(40);
        let delivered = sim.nodes[0].broker.drain(conn);
        assert!(
            !delivered.is_empty(),
            "the coordinator delivered a gathered response"
        );
        // The merged COUNT(*) row carries the cluster-wide total "43".
        assert!(
            delivered[0].windows(2).any(|w| w == b"43"),
            "COUNT(*) merged across all three members to 43 without backup double-count"
        );
    }

    /// Distributed SQL JOIN: 3-node cluster with backups=1, cross-node primary
    /// ownership, hash shuffle across all members, primary-only non-duplication,
    /// WHERE filtering, and global ORDER BY / LIMIT.
    #[test]
    fn distributed_sql_join_shuffles_primary_only_and_applies_order_limit() {
        let mut sim = SimCluster::new(3, 1, 2, 0x701A);
        sim.set_latency(3); // 1..=3 tick reordering exercises order-independent shuffle
        settle(&mut sim);

        let put_replicated = |sim: &mut SimCluster, map: &str, key: Vec<u8>, val: Vec<u8>| {
            let p = serialization::partition_id(&key, PARTITION_COUNT);
            let owner = sim.route.owner_of(p);
            sim.nodes[owner]
                .store
                .put_ttl(map, key.clone(), val.clone(), 0);
            for b in sim.route.backups_of(p) {
                sim.nodes[b].store.put_ttl(map, key.clone(), val.clone(), 0);
            }
            owner
        };

        // Pick keys owned by specific nodes so matching join pairs reside on DIFFERENT nodes.
        let key_on = |sim: &SimCluster, prefix: &str, target_owner: usize| -> Vec<u8> {
            (0..2000)
                .map(|i| query::json::string_data(&format!("{prefix}-{i}")))
                .find(|k| {
                    sim.route
                        .owner_of(serialization::partition_id(k, PARTITION_COUNT))
                        == target_owner
                })
                .unwrap()
        };

        // Users across nodes 0, 1, 2 (stored on primary + 1 backup each).
        let uk0 = key_on(&sim, "u-a", 0);
        let uk1 = key_on(&sim, "u-b", 1);
        let uk2 = key_on(&sim, "u-c", 2);
        let uk_unmatched = key_on(&sim, "u-d", 0);
        put_replicated(
            &mut sim,
            "users",
            uk0,
            query::json::json_value_data(r#"{"id":"u1","name":"alice"}"#),
        );
        put_replicated(
            &mut sim,
            "users",
            uk1,
            query::json::json_value_data(r#"{"id":"u2","name":"bob"}"#),
        );
        put_replicated(
            &mut sim,
            "users",
            uk2,
            query::json::json_value_data(r#"{"id":"u3","name":"carol"}"#),
        );
        put_replicated(
            &mut sim,
            "users",
            uk_unmatched,
            query::json::json_value_data(r#"{"id":"u4","name":"dave"}"#),
        );

        // Orders on DIFFERENT primary owners than their matching users:
        // u1 (owner 0) <-> o1 (owner 1), o2 (owner 2)
        // u2 (owner 1) <-> o3 (owner 2)
        // u3 (owner 2) <-> o4 (owner 0)
        // plus an order with missing uid (NULL join key -> dropped).
        let ok1 = key_on(&sim, "o-1", 1);
        let ok2 = key_on(&sim, "o-2", 2);
        let ok3 = key_on(&sim, "o-3", 2);
        let ok4 = key_on(&sim, "o-4", 0);
        let ok_null = key_on(&sim, "o-null", 1);
        assert_eq!(
            put_replicated(
                &mut sim,
                "orders",
                ok1,
                query::json::json_value_data(
                    r#"{"oid":"o1","uid":"u1","item":"keyboard","amount":15}"#
                ),
            ),
            1
        );
        assert_eq!(
            put_replicated(
                &mut sim,
                "orders",
                ok2,
                query::json::json_value_data(
                    r#"{"oid":"o2","uid":"u1","item":"monitor","amount":300}"#
                ),
            ),
            2
        );
        assert_eq!(
            put_replicated(
                &mut sim,
                "orders",
                ok3,
                query::json::json_value_data(
                    r#"{"oid":"o3","uid":"u2","item":"desk","amount":450}"#
                ),
            ),
            2
        );
        assert_eq!(
            put_replicated(
                &mut sim,
                "orders",
                ok4,
                query::json::json_value_data(
                    r#"{"oid":"o4","uid":"u3","item":"chair","amount":200}"#
                ),
            ),
            0
        );
        put_replicated(
            &mut sim,
            "orders",
            ok_null,
            query::json::json_value_data(r#"{"oid":"o5","item":"orphan","amount":999}"#),
        );

        let conn = 88;
        let pushed = sim.nodes[0].job_tx.push(MemberJob::SqlJoin {
            conn_id: conn,
            correlation: 42,
            sql: "SELECT u.name, o.item, o.amount FROM users u INNER JOIN orders o ON u.id = o.uid WHERE o.amount >= 20 ORDER BY o.amount DESC LIMIT 2".into(),
            left_key_col: "uk".into(),
            right_key_col: "rk".into(),
            left_is_json: true,
            right_is_json: true,
        });
        assert!(pushed.is_ok(), "SqlJoin job queued");
        sim.run(60);

        let delivered = sim.nodes[0].broker.drain(conn);
        assert_eq!(
            delivered.len(),
            1,
            "coordinator delivered exactly 1 response"
        );
        let (frames, _) = protocol::frame::read_message(&delivered[0]).unwrap();
        assert_eq!(protocol::message::correlation_id(&frames), 42);
        assert_eq!(
            protocol::message::msg_type(&frames),
            security::optable::OP_SQL_EXECUTE + 1
        );

        // Walk past List<SqlColumnMetadata> to SqlPage.
        let mut depth = 0i32;
        let mut page_idx = 1;
        while page_idx < frames.len() {
            if frames[page_idx].is_begin() {
                depth += 1;
            } else if frames[page_idx].is_end() {
                depth -= 1;
                if depth == 0 {
                    page_idx += 1;
                    break;
                }
            }
            page_idx += 1;
        }
        let (is_last, rows) = codecs::sql::decode_page(&frames, page_idx).unwrap();
        assert!(is_last);
        // Matching rows with amount >= 20 are:
        // (bob, desk, 450), (alice, monitor, 300), (carol, chair, 200).
        // ORDER BY o.amount DESC LIMIT 2 -> top 2, with zero backup duplicates.
        assert_eq!(
            rows,
            vec![
                vec![Some("bob".into()), Some("desk".into()), Some("450".into())],
                vec![
                    Some("alice".into()),
                    Some("monitor".into()),
                    Some("300".into())
                ],
            ]
        );
    }

    #[test]
    fn acked_writes_survive_owner_failover() {
        let mut sim = SimCluster::new(3, 1, 2, 0xD00D);
        settle(&mut sim);

        let mut acked: Vec<(String, String)> = Vec::new();
        for k in 0..50 {
            let key = format!("k{k}");
            let val = format!("v{k}");
            let t = sim
                .client_put("m", key.as_bytes(), val.as_bytes())
                .expect("healthy cluster must accept the write");
            assert!(
                sim.run_until_acked(&t, 50),
                "write {k} was never acknowledged"
            );
            acked.push((key, val));
        }

        // Kill member 0 (owner of some partitions, backup of others) and let the
        // survivors detect the death, elect, promote, and re-replicate.
        sim.kill(0);
        sim.run(60);

        for (key, val) in &acked {
            assert_eq!(
                sim.read_any_alive("m", key.as_bytes()),
                Some(val.clone().into_bytes()),
                "acked write {key} was lost after owner failover"
            );
        }
    }

    /// INVARIANT 2 — Split-brain / quorum.
    /// Under a network partition, the minority side must stop accepting writes
    /// while the majority stays available.
    #[test]
    fn minority_partition_refuses_writes_majority_stays_available() {
        // Built with the production DEFAULT quorum (a strict majority), so this
        // proves split-brain protection holds out of the box, not just when an
        // operator opts in.
        let quorum = crate::membership::default_quorum(3);
        let mut sim = SimCluster::new(3, 1, quorum, 0xBEEF);
        settle(&mut sim);

        // Split {0,1} | {2}.
        sim.partition(&[0, 1], &[2]);
        sim.run(60); // > heartbeat timeout: each side buries the other.

        // Majority keeps quorum (2 alive in its view); minority loses it.
        assert!(
            sim.accepts_writes(0),
            "majority member 0 must stay writable"
        );
        assert!(
            sim.accepts_writes(1),
            "majority member 1 must stay writable"
        );
        assert!(
            !sim.accepts_writes(2),
            "minority member 2 must refuse writes (no split-brain)"
        );
        assert_eq!(sim.live_count(2), 1, "minority sees only itself");

        // The majority can still complete a replicated write among {0,1}.
        sim.refresh_route_from(0);
        let t = sim
            .client_put("m", b"survivor-key", b"survivor-val")
            .expect("majority must accept writes");
        assert!(
            sim.run_until_acked(&t, 60),
            "majority write did not replicate+ack within the partition"
        );
    }

    /// INVARIANT 3 — Merge convergence resolves by real time, not member index.
    /// `LatestUpdate` keeps the higher per-entry stamp, and stamps are now
    /// HLC-packed (physical-ms high bits, member id only a low tiebreak). So a
    /// genuinely later write wins a split-brain merge even when it came from a
    /// *lower*-indexed member — the member-index-dominates hazard is gone.
    /// (`next_stamp_at` drives physical time explicitly so the test is
    /// deterministic and does not depend on the wall clock advancing.)
    #[test]
    fn latest_update_merge_resolves_by_real_time() {
        // During a split, member 2 writes at ms=100 (EARLIER); the lower-indexed
        // member 0 writes at ms=101 (LATER).
        let m0 = Store::with_shards_seed(1, 0); // member 0
        let m2 = Store::with_shards_seed(1, 2); // member 2
        let s2_earlier = m2.next_stamp_at(100); // higher index, earlier time
        let s0_later = m0.next_stamp_at(101); // lower index, later time

        assert!(
            s0_later > s2_earlier,
            "the later real-time write must carry the higher stamp regardless of \
             member index"
        );

        // On heal, both entries land on one holder and merge via LatestUpdate.
        let merged = Store::with_shards_seed(1, 0);
        merged.put_merge("m", b"k", b"m2-earlier", 0, s2_earlier, true);
        merged.put_merge("m", b"k", b"m0-LATER", 0, s0_later, true);

        assert_eq!(
            merged.get("m", b"k"),
            Some(b"m0-LATER".to_vec()),
            "LatestUpdate must keep the genuinely later write (no member-index bias)"
        );
    }

    /// INVARIANT 4 — Migration is non-atomic but convergent.
    /// A partition migration is not atomic w.r.t. concurrent client writes;
    /// correctness rests entirely on stamps. A concurrent write (fresh, larger
    /// stamp) must win over the older migrated copy regardless of arrival order.
    #[test]
    fn migration_does_not_clobber_concurrent_write() {
        for migrate_first in [true, false] {
            // Destination is the new owner (member index 1).
            let dest = Store::with_shards_seed(1, 1);
            // The migrated entry keeps its original (earlier) stamp from the
            // source member; the concurrent client write on `dest` is later.
            let migrated_stamp = Store::with_shards_seed(1, 0).next_stamp_at(999);
            let concurrent_stamp = dest.next_stamp_at(1_000); // fresh local write, larger

            let apply_migrated =
                |s: &Store| s.put_merge("m", b"k", b"OLD", 0, migrated_stamp, true);
            let apply_write = |s: &Store| s.put_merge("m", b"k", b"NEW", 0, concurrent_stamp, true);

            if migrate_first {
                apply_migrated(&dest);
                apply_write(&dest);
            } else {
                apply_write(&dest);
                apply_migrated(&dest);
            }

            assert_eq!(
                dest.get("m", b"k"),
                Some(b"NEW".to_vec()),
                "concurrent write lost to stale migrated data (migrate_first={migrate_first})"
            );
        }
    }

    /// Bonus — the harness itself under a lossy, reordering network: packet
    /// drops + reordering still allow heartbeat liveness, acked migration
    /// retries, and owner-only reads to converge deterministically.
    #[test]
    fn writes_survive_lossy_reordering_network() {
        let mut sim = SimCluster::new(3, 1, 2, 0x1234);
        sim.set_latency(4); // 1..=4 tick delivery → reordering
        sim.set_drop_rate(20); // 20% random packet drops
        settle(&mut sim);

        let mut keys = Vec::new();
        for i in 0..10 {
            let k = query::json::string_data(&format!("lossy-{i}"));
            let v = format!("val-{i}");
            let t = sim
                .client_put("m", &k, v.as_bytes())
                .expect("cluster accepts write");
            if sim.run_until_acked(&t, 60) {
                keys.push((k, v));
            }
        }
        assert!(
            sim.dropped_count() > 0,
            "lossy network must actually drop packets"
        );
        assert!(!keys.is_empty(), "some writes ack despite 20% drops");
        for (k, v) in &keys {
            assert_eq!(sim.read_owner("m", k), Some(v.as_bytes().to_vec()));
        }

        // Kill node 0 and let survivors re-replicate under 20% packet drops.
        sim.kill(0);
        sim.run(120);
        sim.refresh_route_from(1);
        for (k, v) in &keys {
            assert_eq!(
                sim.read_owner("m", k),
                Some(v.as_bytes().to_vec()),
                "owner-only read must observe acked write {k:?} after failover under packet loss"
            );
        }
    }

    #[test]
    fn owner_only_reads_and_targeted_drop_timeout_and_recovery() {
        let mut sim = SimCluster::new(3, 1, 2, 0xCAFE);
        settle(&mut sim);

        // Pick a Data-framed key owned by node 0, backed by node 1.
        let key = (0..1000)
            .map(|i| query::json::string_data(&format!("owner-k-{i}")))
            .find(|k| {
                let p = serialization::partition_id(k, PARTITION_COUNT);
                sim.route.owner_of(p) == 0 && sim.route.backups_of(p) == vec![1]
            })
            .unwrap();

        // 1) Initial write succeeds and lands on owner 0 and backup 1.
        let t1 = sim.client_put("m", &key, b"v1").unwrap();
        assert!(sim.run_until_acked(&t1, 50));
        assert_eq!(sim.read_owner("m", &key), Some(b"v1".to_vec()));

        // 2) Drop the backup replication packet to node 1: owner has v2, backup
        //    still holds stale v1. Owner-only read must return v2 (no stale
        //    backup leakage), AND client must NOT receive a fake success ack.
        sim.drop_next_from(0, 1, 1);
        let t2 = sim.client_put("m", &key, b"v2").unwrap();
        // Run briefly: owner has v2, backup still has stale v1.
        sim.run(10);
        assert_eq!(sim.read_owner("m", &key), Some(b"v2".to_vec()));
        assert_eq!(sim.nodes[1].store.get("m", &key), Some(b"v1".to_vec()));
        assert!(
            !sim.run_until_acked(&t2, 100),
            "dropped backup must not produce a fake ok ack"
        );

        // 3) Now write v3 with no drops; failover node 0 -> node 1 must retain v3
        //    and re-replicate to node 2 even with a targeted migration drop!
        let t3 = sim.client_put("m", &key, b"v3").unwrap();
        assert!(sim.run_until_acked(&t3, 50));
        // Drop first 2 migration/heartbeat packets from 1 -> 2, forcing migration retry.
        sim.drop_next_from(1, 2, 2);
        sim.kill(0);
        sim.run(80);
        sim.refresh_route_from(1);
        assert_eq!(sim.read_owner("m", &key), Some(b"v3".to_vec()));
        assert_eq!(
            sim.nodes[2].store.get("m", &key),
            Some(b"v3".to_vec()),
            "re-replication to fresh backup 2 must recover via acked migration retry"
        );
    }

    #[test]
    fn split_brain_heal_converges_and_migrates_in_sim() {
        let quorum = crate::membership::default_quorum(3);
        let mut sim = SimCluster::new(3, 1, quorum, 0x4EA1);
        settle(&mut sim);

        sim.partition(&[0, 1], &[2]);
        sim.run(40);
        assert!(sim.accepts_writes(0));
        assert!(!sim.accepts_writes(2));

        // Write a Data-framed key whose natural owner in a 3-node ring is node 2 (served by 0 during split).
        let key2 = (0..1000)
            .map(|i| query::json::string_data(&format!("heal-k-{i}")))
            .find(|k| {
                let p = serialization::partition_id(k, PARTITION_COUNT);
                sim.route.owner_of(p) == 2
            })
            .unwrap();
        sim.refresh_route_from(0);
        let t = sim.client_put("m", &key2, b"during-split").unwrap();
        assert!(sim.run_until_acked(&t, 40));

        // Heal the network partition and let coordinator + migration converge.
        sim.heal(&[0, 1], &[2]);
        sim.run(60);

        assert_eq!(sim.live_count(0), 3);
        assert_eq!(sim.live_count(1), 3);
        assert_eq!(sim.live_count(2), 3);
        sim.refresh_route_from(0);
        assert_eq!(
            sim.read_owner("m", &key2),
            Some(b"during-split".to_vec()),
            "healed node 2 must receive migrated data and serve owner-only reads"
        );
    }
}
