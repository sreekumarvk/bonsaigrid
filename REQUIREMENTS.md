# BonsaiGrid — Requirements & Roadmap

**Single source of truth.** This file holds both the *enduring requirements* (what
BonsaiGrid must be — the guardrails that never change) and the *living status/roadmap*
(what's built, what's left, what's next). **Update it as each capability lands**, with
commit/crate evidence — see [§8, How this document stays in sync](#8-how-this-document-stays-in-sync).

**Last synced:** 2026-12-06.
Supersedes and replaces the former `docs/hazelcast-platform-gap-roadmap.md`,
`docs/ROADMAP.md`, and `docs/PARITY.md` (all merged in and removed).

---

## 1. Objective

A distributed, in-memory data grid designed as a highly memory-efficient, bare-metal
alternative to JVM-based architectures (e.g. Apache Hazelcast). It prioritizes
deterministic memory layout, a thread-per-core runtime, and kernel-bypass asynchronous
I/O for predictable latency and optimized memory utilization.

**North star:** a genuine **drop-in replacement** — unmodified Hazelcast clients connect
and work, operators keep their existing metrics/monitoring — with markedly better
latency and memory density underneath. Full functional parity, multi-node included; the
single-node MVP was only a stepping stone.

### Workspace topology

- **Java reference baseline:** `./hazelcast/` — the official Apache Hazelcast Git
  checkout. Read-only; exists only to extract the client wire protocol. Gitignored, not
  pushed. Do **not** imitate its JVM architecture.
- **Target codebase:** the Rust workspace under `crates/` (see [Layout](README.md#layout)).

---

## 2. Architectural Guardrails

These define the project's performance and concurrency architecture:

1. **Zero-allocation `MapGet` hot path.** After warmup, the `MapGet` fast path
   (`handlers/map.rs::try_fast_get`) performs zero heap allocations — parsing request
   frames in place and encoding the reply directly into the connection's reused output
   buffer from pre-allocated size-classed slab arenas. *(Enforced by
   `crates/server/tests/zero_alloc.rs` — a counting allocator asserts 0 allocations over
   10,000 `MapGet` calls.)* Non-hot-path operations (e.g. `BONSAI_PERSISTENCE=sync`
   deferred-ack queueing and off-reactor PBKDF2 `AuthPool` offload) are explicitly kept
   off the `MapGet` read path.
2. **Thread-per-core reactors + sharded store + lock-free SPSC fan-in.** N OS threads
   are pinned via `core_affinity`, each running an independent `io_uring` reactor loop
   over `SO_REUSEPORT` main and per-core TPC ports (`tpc_base_port + i`, default `12000 + i`),
   in both single-node and multi-node (`BONSAI_CORES=N`) modes. `Store` partitions
   entries across N independently-locked shards (`Store::with_shards_seed(cores, self_index)`)
   so TPC-aligned clients experience near-zero lock contention while non-TPC connections
   still serve any key safely. Cross-thread WAL, WAN, and member replication pipelines
   use `crates/spsc` (`spsc::channel` and per-thread `spsc::mpsc_channel` fan-in), with
   `SharedCluster` + per-core thread-local `Cluster` caches keeping `MapGet` lock-free.
3. **Kernel-bypass socket I/O.** The client reactor (`crates/server/src/reactor.rs`)
   and member mesh (`crates/member/src/transport.rs`) run directly on Linux `io_uring`
   (the `io-uring` crate + `libc` `eventfd`/`AsyncCancel`/kTLS, NOT `tokio-uring`).
   (`tokio` is used only by the async `rskafka` connector.)

### Technology stack

Primitives in use: `io-uring` (async socket engine), `core_affinity` (CPU pinning),
`crates/spsc` (from-scratch lock-free SPSC ring + per-thread SPSC MPSC fan-in, zero
external channel crates), `serialization::murmur3` (Hazelcast-compatible partition
hashing), `rustls` + kernel TLS (`kTLS` AES-GCM) with userspace `rustls` record-framing
fallback. See [README §Layout](README.md#layout)
for the full 16-crate map (including `crates/cli`).

---

## 3. Current state — what's built ✅

**Foundation (the original v0.1 MVP — all four phases DONE):**

1. **Hazelcast client protocol** — frame headers (magic/flags/correlation/partition/
   type), `map.put`/`map.get` byte layouts, response payloads; validated byte-for-byte
   against Hazelcast's committed 2.10 conformance fixture.
2. **Size-classed slab allocator** (`crates/store/src/slab.rs`) — contiguous
   per-size-class `Vec<u8>` arenas (`8..8192` bytes + overflow list) with O(1) free-list
   reclamation and configurable `max_size` budget.
3. **Thread-per-core io_uring reactor** — N pinned workers, independent poll loops,
   `SO_REUSEPORT`, per-core TPC ports (`12000 + i`), in-flight `AsyncCancel` lifecycle
   tracking, and adaptive socket buffers.
4. **Sharded map & routing** — key-hash -> partition -> shard (`Store::with_shards`),
   plus `crates/spsc` lock-free rings for member replication, WAL, and WAN.

**Server-wired vs library-only / partial components:**

- **Server-wired:** `bonsaigrid` (`default-run`) and `server` (compat alias) binaries with
  strict CLI/env/TOML configuration (`--help`, `--version`, `--config`,
  `bonsaigrid.example.toml`, `CLI > env > TOML > defaults`, fail-fast exit `2`),
  multi-host & multi-core clustering (`--advertise-host`, `--peers`, `--discover-dns`
  K8s headless-service discovery, legacy `BONSAI_MEMBERS`/`BONSAI_MEMBER_INDEX`, and
  `BONSAI_CORES=N` per-core TPC reactors), graceful `SIGTERM`/`SIGINT` shutdown
  (`/hazelcast/health/ready` `503`, `InflightGuard` request drain, `Msg::Leave` clean
  departure, WAL/snapshot flush, `MapStore` write-behind flush, SQL job shutdown, WAN
  batch drain), Hazelcast Open Client Protocol 2.10 (TCP + TPC + kTLS/userspace TLS,
  incl. all 40 `MC*` Management Center ops), Memcached ASCII, RESP2, REST health +
  expanded `/metrics` (incl. `bonsaigrid_wan_bytes_raw` / `bonsaigrid_wan_bytes_compressed`) +
  `POST /cluster/promote` + auth-gated `/wan/*` runtime topology/sync endpoints +
  built-in `/ui` dashboard (`/ui`, `/ui/api/status`, `/ui/api/sql`), global store memory
  cap & eviction (`--max-memory`, `--eviction-policy`), structured `text`/`json` logger
  (`--log-format`, `--log-level`), `Store` (IMap, MultiMap, Queue, List, Set,
  Ringbuffer/`ReliableTopic`, PNCounter, Topic, FlakeId, HyperLogLog, Locks,
  `JCache`/`ICache`, `ReplicatedMap`), statically wired per-map `MapStore`/`MapLoader`
  (`[map_stores.<name>]` / `--map-store` / `BONSAI_MAP_STORES`: `filesystem` JSONL and
  `postgres` with `write-through`, batched coalescing `write-behind`, `load-on-miss`, and
  startup `loadAll` while preserving 0-alloc `MapGet`), Transactions (`TransactionService`),
  SQL (`SELECT` incl. `OR`/`DISTINCT`/aggregates/distributed hash-shuffle joins/windowing/
  continuous streaming, `INSERT`, `CREATE MAPPING ... TYPE IMap|Kafka|File|Socket|Jdbc|Cdc`,
  `CREATE JOB`, `DROP JOB [IF EXISTS]`), Raft CP (`BONSAI_CP=1`: durable `RaftLog`,
  `InstallSnapshot`, `has_read_lease()`, 6 primitives + CP sessions), Persistence
  (`BONSAI_PERSISTENCE=none|async|sync`), WAN (`BONSAI_WAN_ENABLED`,
  `BONSAI_WAN_PORT=7801`, `BONSAI_WAN_TARGETS`, `BONSAI_WAN_TLS`, `BONSAI_WAN_TOKEN`,
  `BONSAI_WAN_MERGE_POLICY`, `BONSAI_WAN_INITIAL_SYNC`, `BONSAI_WAN_COMPRESSION`,
  `BONSAI_WAN_DELTA`), Jet (`JetService` DAG execution), and operator tooling/packaging
  (`crates/cli` `bonsai-cli` incl. `wan` subcommands & `--admin-token`, `Dockerfile`,
  `docker-compose.yml` + `observability` Prometheus/Grafana profile, `deploy/k8s/`,
  `.github/workflows/release.yml`).
- **Live SQL connector pipelines:** `FileSource`/`FileSink`, `SocketSource`/`SocketSink`,
  `JdbcSource` (Postgres query loader, one-shot or periodic `poll_ms`), `CdcSource`
  (Postgres logical replication), `KafkaSource`/`KafkaSink` (`rskafka`), and `Imap`
  mappings wired into `CREATE MAPPING` / `CREATE JOB` / `DROP JOB`
  (`crates/server/src/jobs.rs`); `jni` (`crates/jni` + `java/com/bonsaigrid/BonsaiGrid.java`
  embedded server wrapper).
- **Partial / non-JVM boundaries:** `IExecutorService` (`ExecutorService`) records
  submitted callables and returns null (cannot run serialized Java bytecode);
  `EntryProcessor` (`entry_processor.rs`) exposes a native Rust `EntryProcessor` trait
  wired through `store.execute_on_key`, rejecting arbitrary Java `Serializable`
  processors; `store::MapStore` / `MapLoader` is statically wired in `crates/server` with
  built-in `FilesystemMapStore` and `PostgresMapStore` backends (no dynamic `.so` external
  plugin loader).

**Solid platform capabilities:**

- **APIs & clients** — Hazelcast Open Client Protocol (2.10), smart-client partition
  routing (MurmurHash3, matches the client exactly — 1000/1000 keys), near-cache, JNI.
  Real Python + Java clients pass conformance. Also speaks **memcached** and **RESP
  (Redis)** on the same port, plus REST health endpoints.
- **Distributed architecture** — thread-per-core `io_uring` reactors, per-core TPC ports,
  sharded slab store + lock-free SPSC pipelines, zero-alloc `MapGet` hot path, and
  membership / heartbeat / master-election / acked migration.
- **Fast data store** — sync K-backup replication, strict-majority quorum, owner-only
  reads, HLC time-ordered merge (deterministic-simulation verified in
  `crates/server/src/sim.rs`).
- **Data structures** — IMap, `ReplicatedMap`, `JCache`/`ICache`, MultiMap, Queue,
  List, Set, Ringbuffer/`ReliableTopic`, PNCounter, Topic, Flake-ID, locks,
  CardinalityEstimator (HyperLogLog); entry listeners, near-cache invalidation,
  transactions, entry processors.

---

## 4. Platform parity — gap roadmap

All five major platform-parity gaps (plus Management Center `MC*` depth, memory guardrails,
and production observability) are **shipped**. Verified box-by-box against the
Hazelcast "Unified Real-Time Platform" diagram.

| # | Gap | Status | Size |
|---|-----|--------|------|
| 1 | **Security** (TLS/mTLS, authN, RBAC) | ✅ shipped (LDAP/JAAS backend remains) | M–L |
| 2 | **CP Subsystem** (Raft) | ✅ shipped (6 primitives + sessions + InstallSnapshot + named subsets) | XL |
| 3 | **Persistence / durable log** | ✅ shipped (async + sync deferred-ack) | L |
| 4 | **Geo-replication / WAN** | ✅ shipped (active-active, bootstrap sync, LZ77+RLE/delta, dynamic topology, 5 merge policies) | L–XL |
| 5 | **Streaming / SQL depth** | ✅ shipped (distributed SQL + joins + TUMBLE/HOP/SESSION + continuous SQL + live File/Socket/Jdbc/Cdc connectors + `DROP JOB`) | L |
| 6 | **Observability, Memory Guardrails & Management Center (`MC*`)** | ✅ shipped (`--max-memory`, structured logging, rich `/metrics`, Grafana, `/ui`, all 40 `MC*` ops) | M–L |
| 7 | **Data-Structure Tail Parity & Server-Wired `MapStore`** | ✅ shipped (`ReplicatedMap`, `JCache`/`ICache`, `ReliableTopic`/`Ringbuffer`, `FilesystemMapStore` & `PostgresMapStore`) | L |

### Gap 1 — Security ✅
RBAC (resource+action, Hazelcast-parity across all services + SQL table names),
hashed-credential auth (`PBKDF2-HMAC-SHA256`, `MIN_PBKDF2_ITERATIONS = 100_000`,
constant-time + off-reactor `AuthPool`) behind an `IdentityProvider` seam, client/member/WAN
TLS 1.3 (uses kernel TLS `kTLS` AES-GCM when available and automatically falls back to
userspace `rustls` record framing when the Linux `tls` kernel module is unavailable,
preserving `disabled`/`permissive`/`required` fail-closed semantics), member mTLS,
**client-cert-as-principal** (ASN.1 Subject DN CN -> RBAC via `BONSAI_TLS_CLIENT_CA`),
TPC token validation (`ClientTpcAuthentication`), and auth/RBAC enforcement on Memcached,
RESP (`AUTH`/`-NOAUTH`/`-NOPERM`), and HTTP `POST /cluster/promote`.
**Remaining:** LDAP/JAAS backends (needs a directory server). `crates/security`,
`crates/member`, `crates/server`.

### Gap 2 — CP Subsystem (Raft) ✅
From-scratch **Raft core** (election with the restriction, log replication with
log-matching + conflict truncation, current-term majority commit; deterministic-sim
verified), **durable `RaftLog` wired into server** (`open_durable`, crash/torn-tail
safe, CRC-verified term/vote meta fsync'd, durable SM snapshots), **compaction +
`InstallSnapshot`** (full 7-SM snapshot/restore, fast rejoin of partitioned followers
after log compaction), forward-to-leader driver + state-machine registry. **Six
client-reachable primitives** (via `BONSAI_CP=1`): AtomicLong, AtomicReference,
CountDownLatch, Semaphore (with **per-session auto-release** on session close/expiry),
FencedLock (including **`getLockOwnershipState`**), **CPMap** (codec + dispatch,
end-to-end). **CP sessions** (create/heartbeat/close/generateThreadId + FencedLock &
Semaphore session-expiry auto-release), **`has_read_lease()` linearizable reads** wired
into `cp_driver`, **named CP groups with deterministic membership subsets**
(`BONSAI_CP_GROUP_SIZE`; independent consensus domains with transparent proxy forwarding
from non-members). **Remaining:** live-cluster real-client conformance. `crates/raft`,
`crates/codecs`, `crates/server`.
*(Enterprise-only in Hazelcast ≥ 5.5 — functional completeness beyond strict OSS parity.)*

### Gap 3 — Persistence / durable log ✅
Structure-agnostic **WAL** (`[len|crc32|type|payload]`, torn-tail safe, group-commit
fsync, off the hot path via `spsc::mpsc_channel`), **CRC-verified sectioned snapshots**
(atomic tmp+fsync+rename+dir fsync, preserving entry HLC stamps, TTL expiry timestamps,
and all aux state incl. HyperLogLog) + `recover()` (newest snapshot + WAL replay,
idempotent via stamp-guarded merge), recovery **before serving**, opt-in
`BONSAI_PERSISTENCE=none|async|sync` including **`sync` deferred-ack** (holds mutating
client replies via the reactor `EventBroker` / `SyncGate` until group-commit `fsync`
and backup replication both finish; `MapGet` hot path remains zero-alloc). Covers IMap
**and every structure**.
`crates/persistence`, `crates/server/src/persist_thread.rs`.

### Gap 4 — Geo-replication / WAN ✅
Asynchronous **active-active** cross-cluster replication. Capture (`wan_sink` over
`spsc::mpsc_channel`, incl. `hits` via `WanEnvelope` / `map_put_with_hits`) + `apply_wan`
/ `apply_wan_with_policy` loop-prevention (lock-free no-op when off — hot path preserved),
durable outbound **`WanQueue`** (torn-tail safe, framed/crc32/fsync'd, **per-target ack
cursors**, crash-atomic **reclaim**, `op = 5` envelope hits encoding), **initial
full-state bootstrap sync** (`WanMsg::SyncBatch`/`SyncAck` streaming all maps with TTLs
and aux structures in `batch`-sized chunks via `initial_sync`, `POST /wan/sync`,
`bonsai-cli wan sync`, or `OP_MC_WAN_SYNC_MAP`), **runtime dynamic WAN topology**
(`add`/`remove`/`pause`/`resume`/`clear_queues` without restart via `WanControlHandle`,
auth-gated HTTP `/wan/status`, `/wan/targets`, `/wan/targets/remove`,
`/wan/targets/pause`, `/wan/targets/resume`, `/wan/sync`, `bonsai-cli wan` subcommands,
and `MC*` WAN ops `2102016..=2103040`), **framed LZ77+RLE batch compression + compact
delta encoding** (`FLAG_COMPRESSED`, `FLAG_DELTA`, `FLAG_HITS`, zip-bomb
`MAX_WAN_FRAME_BYTES` pre-alloc bounds, `bonsaigrid_wan_bytes_raw` /
`bonsaigrid_wan_bytes_compressed` Prometheus + `/wan/status` + `/ui/api/status` metrics),
**5 configurable conflict-merge policies** (`latest_update` HLC default, `higher_hits`,
`pass_through`, `put_if_absent`, `discard` via `[wan] merge_policy`,
`BONSAI_WAN_MERGE_POLICY`, `--wan-merge-policy`), live per-cluster WAN thread
(`BONSAI_WAN_PORT=7801` default, `--wan-enabled` empty-target listener boot, pooled
outbound connections, bounded `MAX_INBOUND_WAN_CONNS=64`, optional **WAN-over-TLS/mTLS**
`BONSAI_WAN_TLS` + **shared-token auth** `BONSAI_WAN_TOKEN`), and capture for **every
structure** via `WanOp::Aux`.
`crates/wan/src/{compress,wire,record,queue,publisher,consumer}.rs`,
`crates/store/src/{lib,shard}.rs`, `crates/server/src/{wan_thread,metrics,bootstrap,config,handlers/mc}.rs`,
`crates/cli/src/{main,client}.rs`, `crates/wan/tests/*`,
`crates/server/tests/{wan_live,wan_completeness}.rs`.

### Gap 5 — Streaming / SQL depth ✅
**Distributed SQL** — two-phase scatter/gather over the member transport (local partials
merged cluster-wide from primary-owned partitions; `COUNT(*)`/`COUNT(col)`/`SUM`/`AVG`/
string & numeric `MIN`/`MAX`, `DISTINCT`, `OR` predicates, `GROUP BY`, windowed including
cross-member `SESSION` interval merge, projected rows, **distributed `SELECT *`** with
cross-shard schema alignment, and quorum/replicated `INSERT`), and **distributed
joins (network shuffle)** (`SELECT ... FROM left [INNER] JOIN right ON ...` across
primary-owned partitions with deterministic hash shuffle over `member::Transport`,
qualified `table.col`/alias disambiguation, `WHERE`/`DISTINCT`/`ORDER BY`/`LIMIT`,
Compact + `json-flat`; `crates/query`, `crates/member`, `crates/server`). **Event-time
windowing** (tumbling/sliding/session with watermark filter and interval coalescing),
**SQL windowing** (`TUMBLE`/`HOP`/`SESSION`), **continuous SQL** (`SELECT STREAM ...` /
`FROM STREAM(...)` with stateful `SqlQueryId` cursors, live mutation push, `SqlFetch`
paging, and `SqlClose` teardown), **stateful stream-stream keyed join** (watermark/TTL
eviction), and **Jet DAG executor** (`crates/jet/src/executor.rs`). **Live SQL
connectors & job lifecycle:** `CREATE MAPPING ... TYPE IMap|Kafka|File|Socket|Jdbc|Cdc`,
`CREATE JOB`, and RBAC-gated `DROP JOB [IF EXISTS]` (`SqlOpKind::DropJob`) executing
unified source/sink pipelines on dedicated threads with bounded `<= 50ms` stop polling
and graceful shutdown (`crates/query/src/sql.rs`, `crates/server/src/{jobs,catalog,handlers/sql}.rs`,
`crates/jet/src/connectors.rs`, `crates/server/src/{jdbc,cdc,kafka}.rs`,
`crates/server/tests/mapstore_sql.rs`).
`crates/jet`, `crates/query`, `crates/member`, `crates/server`.

### Gap 6 — Management Center (`MC*`), Observability & Memory Guardrails ✅
- **Complete Hazelcast 2.10 Management Center (`MC*`) depth (40/40 ops):** All 40
  standard `MC*` request/response pairs (`2097408..=2107393`, `0x200100..=0x202801`) are
  implemented and verified byte-for-byte against
  `tests/golden/2.10.protocol.compatibility.binary`
  (`crates/codecs/src/mc.rs`, `crates/codecs/tests/golden.rs::mc_all_40_ops_golden_requests_and_responses`),
  classified as `Decision::AdminOnly` in `crates/security/src/optable.rs`, and dispatched
  in `crates/server/src/handlers/mc.rs` (`tests::mc_handlers_cover_all_40_ops_and_security_boundaries`),
  including shared `McRuntimeState` cluster state / MC config / diagnostics / event queue,
  live `MCGetMapConfig` / `MCUpdateMapConfig`, `MCShutdownMember` / `MCShutdownCluster`
  graceful shutdown triggers, secret-redacted `MCGetSystemProperties`, and explicit
  `UnsupportedOperationException (61)` on `MCRunScript` / `MCRunConsoleCommand` (non-JVM
  boundary).
- **Global memory guardrails:** `--max-memory` / `BONSAI_MAX_MEMORY` / `[server] max_memory`
  and `--eviction-policy` (`lru`, `lfu`, `reject`, `none`; defaults to `lru` when
  `max_memory` is set) with incremental shard + aux byte accounting, zero-alloc `MapGet`
  preserved (`crates/server/tests/zero_alloc.rs`), and OOM error mapping across Hazelcast
  binary (`72`), RESP (`-OOM`), and Memcached (`SERVER_ERROR out of memory`).
  `crates/store`, `crates/server`.
- **Structured logging, `/metrics`, Grafana & `/ui`:** Zero-dep UTC RFC3339 `text`/`json`
  logger (`crates/server/src/logging.rs`), lock-free Prometheus `/metrics` (`op` latency
  histograms, store memory/hit/eviction/OOM, connections, persistence WAL/fsync/snapshots,
  Raft/CP, WAN; `crates/server/src/metrics.rs`), `docker-compose.yml` `observability`
  profile with Prometheus + Grafana `:3000` (`deploy/observability/grafana/`), and
  zero-dependency `/ui`, `/ui/api/status`, and read-only `/ui/api/sql` gated behind
  `SecurityContext` auth/RBAC (`crates/server/src/ui.rs`).

### Gap 7 — Data-Structure Tail Parity & Server-Wired `MapStore` ✅
- **`ReplicatedMap` parity:** Full 18-op coverage (`put` with TTL decode, `putAll`,
  `get`, `remove`, `containsKey`, `containsValue`, `size`, `isEmpty`, `clear`,
  `keySet`, `values`, `entrySet`, and all 5 entry/near-cache listener ops +
  `removeEntryListener` emitting native `ReplicatedMap` event frames) isolated in
  `\u{1}repl:{name}`, with golden-vector verification, RBAC classification, OOM (`72`)
  enforcement, and WAL/WAN/backup parity (`crates/codecs/src/replicated_map.rs`,
  `crates/server/src/handlers/cache_rmap.rs`).
- **`JCache` / `ICache` parity:** Full 26-op coverage (`get`, `put`, `getAndPut`,
  `remove` incl. CAS `currentValue`, `putIfAbsent`, `replace` 2-arg + CAS, `getAndRemove`,
  `getAndReplace`, `containsKey`, `getAll`, `putAll`, `removeAll`, `removeAllKeys`,
  `clear`, `size`, `createConfig`/`getConfig`/`destroy`, `iterate`/`iterateEntries`,
  `setExpiryPolicy` + `ExpiryPolicy` create/access/update TTLs via `Store::touch_ttl` /
  `Store::update_ttl_if_present`, entry listeners `1245442`, and 3-frame near-cache
  invalidation `1252610`/`1252864`) isolated in `\u{1}cache:{name}` with Frame-3
  named-cache RBAC extraction (`crates/codecs/src/cache.rs`,
  `crates/server/src/handlers/{cache_rmap,auth}.rs`).
- **`ReliableTopic`, `Topic` & `Ringbuffer` parity:** `TopicPublishAll`,
  `TopicRemoveMessageListener`, `RingbufferRemainingCapacity`, `OverflowPolicy::Fail`,
  `RingbufferAddAll`, `RingbufferReadOne` bounds/stale errors (`51`/`23`), and
  `RingbufferReadMany` with non-blocking deferred `EventBroker` waiters + stale wrap
  notification, verified against Hazelcast 2.10 golden fixtures (`crates/codecs/src/topic_rb.rs`,
  `crates/store/src/aux.rs`, `crates/server/src/{events,handlers/aux}.rs`,
  `crates/codecs/tests/golden.rs`, `crates/server/tests/r1_data_structures.rs`).
- **Server-wired `MapStore` / `MapLoader`:** Statically wired `FilesystemMapStore`
  (durable JSONL with torn-tail recovery and atomic compaction) and `PostgresMapStore`
  (strict SQL identifier validation and transactional batch writes) wrapped in
  `WriteBehindMapStore` (`write-through`, off-hot-path batched coalescing
  `write-behind`, `staged`+`inflight` overlay preventing stale reads/resurrection,
  `load-on-miss` with `--max-memory` enforcement, eager/lazy startup `loadAll` after WAL
  recovery, and graceful shutdown flush) configurable via `[map_stores.<name>]`,
  `--map-store`, and `BONSAI_MAP_STORES` while keeping `MapGet` at 0 heap allocations on
  cache hits (`crates/server/src/{map_store,config,bootstrap}.rs`,
  `crates/store/src/{lib,shard}.rs`, `crates/server/tests/{mapstore_sql,zero_alloc,cli_config}.rs`).

---

## 5. Next up — prioritized

Ordered by value ÷ effort, and by whether it needs a live external backend.

**A. Larger / architectural (scope first).** *Closed — all items shipped and tracked in §4 (Gaps 4, 5, and 7).*

**B. Needs external infra (Docker-testable, like the JDBC/CDC connectors were).**
LDAP/JAAS auth backends; live-cluster real Hazelcast-client CP conformance; more
connectors (JMS, other DBs).

---

## 6. Won't do — genuinely infeasible

`IExecutorService` / distributed Runnable fan-out: BonsaiGrid is not a JVM and cannot
execute the serialized Java callables those APIs carry.

---

## 7. Already-closed hazards (context)

- **Split-brain default quorum** → strict majority (`membership::default_quorum`).
- **Merge lost-writes** → HLC time-ordered stamps with peer-stamp absorption
  (`store::next_stamp` / `observe_stamp`).
- **Distributed-correctness verification** → deterministic simulation harness
  (`crates/server/src/sim.rs`): durability-across-failover, split-brain, merge and
  migration convergence.
- **Benchmark "slower than Memcached"** → a single-connection Go-client artifact; with a
  per-worker connection pool the server does ~580k ops/s (8 cores). See
  [README §Benchmarks](README.md#benchmarks).
- **Multi-host & multi-core clustering** → `BONSAI_ADVERTISE_HOST`, `--peers`,
  `--discover-dns` (off-thread DNS wait/refresh + dynamic `SocketAddr` update in
  `crates/member/src/transport.rs`), and `BONSAI_CORES=N` multi-node TPC reactors via
  `spsc::mpsc_channel` fan-in and `SharedCluster` (`crates/server/src/config.rs`,
  `crates/server/src/discovery.rs`).
- **Graceful shutdown failover delay** → `SIGTERM`/`SIGINT` (`crates/server/src/shutdown.rs`)
  marks readiness `503`, drains in-flight deferred ops (`InflightGuard`), broadcasts
  `Msg::Leave` (`crates/member/src/wire.rs`) for immediate peer removal without waiting
  for `BONSAI_HB_TIMEOUT_MS`, flushes WAL + final snapshot, and drains outbound WAN
  batches.

---

## 8. How this document stays in sync

This file is the **living contract**. When a capability lands (or a requirement changes):

1. Move the item from **§5 Next up** into the relevant **§4 gap** as ✅/🟢 with a
   one-line "what shipped" and the crate/commit evidence.
2. Update the **§4 status table** and the **Last synced** date at the top.
3. If a gap is now fully closed, mark it ✅ and trim its "Remaining."
4. Never let §5 list something already shipped, or a §4 "Remaining" contradict what's in
   the tree — reconcile in the same change that lands the code.

This file is authoritative. Design specs live under `docs/superpowers/specs/`.
