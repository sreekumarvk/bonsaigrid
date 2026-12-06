# BonsaiGrid

A high-performance, resource-efficient reimplementation of Apache Hazelcast on a
thread-per-core `io_uring` Rust runtime with a zero-allocation `MapGet` hot path. **Goal:** a genuine
drop-in replacement — unmodified Hazelcast clients connect and work, and operators
keep their existing metrics/monitoring — with markedly better latency and memory
density underneath.

**New here?** [**QUICKSTART.md**](QUICKSTART.md) gets a client talking to a server
(and a benchmark running) in a few minutes.

Design philosophy and the cross-core routing architecture live under
`docs/superpowers/specs/`; the requirements + living roadmap (single source of truth)
is [`REQUIREMENTS.md`](REQUIREMENTS.md).

---

## Status

The server speaks the **Hazelcast Open Client Protocol** (fixtures version 2.10) across:

- **Single node** (default): thread-per-core `io_uring`, per-core TPC ports (`12000..12000 + cores - 1`).
- **Multi-host / Multi-core cluster** (`--peers` / `--discover-dns` / `BONSAI_MEMBERS=K`, with optional `BONSAI_CORES=N`): nodes form a cluster with explicit advertised hosts, DNS/Kubernetes headless-service discovery, or legacy local indexing, and each node can run `N` pinned `io_uring` reactor threads with per-core TPC ports. A stock **smart** client routes each key to its partition owner — verified by 1000 keys round-tripping across a 3-member cluster.

All five major platform-parity gaps are **shipped** (see
[`REQUIREMENTS.md`](REQUIREMENTS.md) for the box-by-box status and roadmap):

- **Distributed architecture** — thread-per-core `io_uring` reactors, per-core TPC ports,
  sharded slab store + lock-free SPSC pipelines, zero-allocation `MapGet` hot path, and
  membership / heartbeat / master-election / acked migration.
- **Fast data store** — sync K-backup replication, strict-majority quorum, owner-only
  reads, HLC time-ordered merge (deterministic-simulation verified), and statically wired
  per-map `MapStore` / `MapLoader` backends (`filesystem` JSONL and `postgres` with
  `write-through`, off-hot-path batched coalescing `write-behind`, `load-on-miss`, and
  eager/lazy startup `loadAll`, preserving the 0-allocation `MapGet` hot path on cache hits).
- **Data structures** — IMap, ReplicatedMap (incl. `putAll`, TTL, and all entry/near-cache
  listeners), JCache/`ICache` (incl. `createConfig`/`destroy`, `ExpiryPolicy` create/access/update
  TTLs, CAS `replace`, `getAndPut`/`getAndRemove`/`getAndReplace`, bulk ops, iterators,
  entry listeners, and near-cache invalidation), MultiMap, Queue, List, Set, Ringbuffer &
  `ReliableTopic` (`OverflowPolicy::Fail`, `AddAll`, deferred `ReadMany` wakeups), PNCounter,
  Topic (`publishAll`, `removeMessageListener`), Flake-ID, locks, CardinalityEstimator
  (HyperLogLog); entry listeners, transactions, entry processors.
- **Security** — resource+action RBAC, hashed-credential auth (`PBKDF2-HMAC-SHA256`,
  off-reactor `AuthPool`), client/member/WAN TLS 1.3 (kernel TLS `kTLS` AES-GCM with
  automatic userspace `rustls` record-framing fallback when the Linux `tls` module is
  unavailable; `disabled`/`permissive`/`required` fail-closed), member mTLS,
  client-cert-as-principal, and auth/RBAC enforced across Hazelcast binary (incl. TPC
  token), Memcached, RESP, HTTP `POST /cluster/promote`, `/wan/*`, and `/ui*` routes.
- **Persistence** — WAL + CRC-verified snapshots + HLC-guarded crash recovery for IMap
  and every structure (`BONSAI_PERSISTENCE=none|async|sync`, non-blocking `sync`
  deferred-ack).
- **CP subsystem (Raft)** — durable `RaftLog`, `InstallSnapshot`, `has_read_lease()`
  linearizable reads, AtomicLong, AtomicReference, CountDownLatch, Semaphore,
  FencedLock, CPMap, CP sessions, named CP groups.
- **Streaming / SQL** — distributed scatter/gather SQL (`SELECT` incl. `OR`/`DISTINCT`/
  aggregates/`GROUP BY`/`ORDER BY`/`LIMIT`, `INSERT` replication, `CREATE MAPPING`,
  `CREATE JOB`, `DROP JOB [IF EXISTS]`), distributed hash-shuffle SQL joins (`SELECT ... FROM ... [INNER] JOIN ...
  ON ...` across primary-owned partitions with `WHERE`/`DISTINCT`/`ORDER BY`/`LIMIT`),
  event-time windowing, stream-stream joins, Jet DAG execution; live SQL connectors via
  `CREATE MAPPING ... TYPE File|Socket|Jdbc|Cdc|Kafka|IMap`.
- **Geo / WAN** — asynchronous active-active cross-cluster replication with HLC
  convergence, initial full-state bootstrap sync (`initial_sync`, `POST /wan/sync`,
  `bonsai-cli wan sync`, `MCWanSyncMap`) with loop prevention, runtime dynamic topology
  (`add`/`remove`/`pause`/`resume` without restart via `/wan/*`, `bonsai-cli wan`, and `MC*`),
  framed LZ77+RLE batch compression + compact delta encoding (`wan_bytes_raw` /
  `wan_bytes_compressed`), 5 configurable merge policies (`latest_update`, `higher_hits`,
  `pass_through`, `put_if_absent`, `discard`), optional TLS/mTLS (`BONSAI_WAN_TLS`) and
  shared token (`BONSAI_WAN_TOKEN`), default inbound listener port `7801` (`BONSAI_WAN_PORT`).
- **Observability, memory guardrails & Management Center** — global store memory ceiling
  (`--max-memory` / `--eviction-policy`: `lru`, `lfu`, `reject`, `none`), zero-dep
  structured `text`/`json` logger (`--log-format` / `--log-level`), rich lock-free
  Prometheus `/metrics`, built-in zero-dependency `/ui` web dashboard, and all 40
  Hazelcast 2.10 `MC*` Management Center operations (`2097408..=2107393`, `AdminOnly`
  RBAC-gated; `MCRunScript` / `MCRunConsoleCommand` explicitly return
  `UnsupportedOperationException` on the non-JVM boundary).

### Protocols and operator surface

Besides the Hazelcast client protocol, the same server port also speaks **memcached**
and **RESP (Redis)** (protocol-detected from the first bytes), plus Hazelcast's REST
health endpoints, Prometheus `/metrics`, and a built-in zero-dependency `/ui` dashboard:

```
GET  /hazelcast/health/node-state           -> ACTIVE
GET  /hazelcast/health/cluster-state        -> ACTIVE
GET  /hazelcast/health/cluster-safe         -> TRUE
GET  /hazelcast/health/migration-queue-size -> 0
GET  /hazelcast/health/cluster-size         -> <member count>
GET  /hazelcast/health/ready                -> 200 OK (or 503 NOT READY)
GET  /hazelcast/health                      -> {"nodeState":"ACTIVE",...,"clusterSize":N}
GET  /metrics                               -> Prometheus metrics (ops, memory, conns, WAL, CP, WAN)
GET  /ui                                    -> Built-in zero-dependency web status dashboard
GET  /ui/api/status                         -> JSON node, cluster, memory, maps, CP/persistence/WAN status
POST /ui/api/sql                            -> Read-only SELECT SQL query API ({"sql":"..."} or raw SQL)
POST /cluster/promote?dead=<index>          -> trigger promotion (admin Basic/Bearer auth required)
GET  /wan/status                            -> WAN runtime status, compression bytes & target lag (admin auth)
POST /wan/targets                           -> add WAN target dynamically ({"target":"host:port","initialSync":false} or query)
DELETE /wan/targets?target=<host:port>      -> remove WAN target dynamically (also POST /wan/targets/remove)
POST /wan/targets/pause                     -> pause one (?target=...) or all WAN targets (admin auth)
POST /wan/targets/resume                    -> resume one (?target=...) or all WAN targets (admin auth)
POST /wan/sync                              -> trigger full-state bootstrap sync (?target=...&map=...) (admin auth)
```

- **`/ui` and `/wan/*` authentication & RBAC:** When security is enabled (`--security-config`, `--user`/`--pass`, or `--admin-token`), **all** `/ui` routes (`GET /ui`, `GET /ui/api/status`, and `POST /ui/api/sql`) and **all** `/wan/*` admin routes enforce Basic or Bearer authentication (`401` on missing/invalid credentials) and RBAC authorization (`403` when denied; `/ui` and `/ui/api/status` require cluster read or admin, `/wan/*` and `POST /cluster/promote` require cluster admin, and `POST /ui/api/sql` checks per-table `SELECT` grants via `check_sql_access` and rejects non-`SELECT` or continuous `STREAM` queries with `400`).
- **Expanded `/metrics`:** Lock-free atomic exposition of `bonsaigrid_requests_total`, `bonsaigrid_cluster_size`, per-op request counters and latency histograms (`bonsaigrid_op_requests_total`, `bonsaigrid_op_duration_seconds_{bucket,sum,count}` with `op="map_get|map_put|map_remove|map_other|sql|memcache|resp|cp|other"`), store memory & cache stats (`bonsaigrid_store_bytes_used`, `bonsaigrid_store_bytes_limit`, `bonsaigrid_store_entries_total`, `bonsaigrid_store_maps_total`, `bonsaigrid_store_evictions_total`, `bonsaigrid_store_oom_rejections_total`, `bonsaigrid_store_hits_total`, `bonsaigrid_store_misses_total`), connections (`bonsaigrid_connections_{active,accepted_total,closed_total}`), persistence (`bonsaigrid_persistence_wal_records_{written,dropped}_total`, `bonsaigrid_persistence_fsync_total`, `bonsaigrid_persistence_fsync_duration_seconds_*`, `bonsaigrid_persistence_snapshots_total`, `bonsaigrid_persistence_snapshot_errors_total`), Raft/CP (`bonsaigrid_cp_groups`, `bonsaigrid_cp_{term,is_leader,commit_index,last_applied}{group="..."}`), and WAN (`bonsaigrid_wan_{queued_records,queued_bytes,shipped_batches_total,errors_total,bytes_raw,bytes_compressed}`, `bonsaigrid_wan_ack_lag_records{target="..."}`).

Server-side **partition computation** (MurmurHash3) matches the client exactly
(verified: 1000/1000 keys across a cluster).

---

## Layout

| Path | What |
|------|------|
| `crates/protocol` | frame envelope + little-endian primitive codecs |
| `crates/codecs` | auth, cluster-view, map, CP, and nested member/partition codecs |
| `crates/serialization` | compact serialization, schema service |
| `crates/store` | single-node slab-backed opaque-blob map (`Data` never deserialized) + aux structures + HLL |
| `crates/server` | `bonsaigrid` / `server` binaries, config/discovery/shutdown, reactor, handshake + dispatch, `MapStore` backends, SQL job runner & connectors (kafka/jdbc/cdc/file/socket), member thread, memcache/RESP/REST |
| `crates/cli` | `bonsai-cli` interactive REPL, SQL, IMap CRUD, WAN topology/sync control, cluster health/members/metrics, and `hash-password` tool |
| `crates/member` | member-to-member io_uring transport + replication |
| `crates/spsc` | lock-free single-producer/single-consumer ring (cross-core + WAN capture) |
| `crates/raft` | from-scratch Raft core + CP state machines |
| `crates/security` | RBAC, identity providers, kTLS/userspace TLS, mTLS |
| `crates/persistence` | WAL + snapshots + recovery |
| `crates/wan` | geo/WAN outbound queue, LZ77+RLE compression + delta wire framing, merge policies, publisher/consumer |
| `crates/jet` | streaming operators, windowing, joins, source/sink connectors |
| `crates/query` | SQL parser + predicate engine + json-flat |
| `crates/jni` / `java/` | embedded-server JNI bindings + `BonsaiGrid.java` wrapper |
| `crates/bench` | raw-protocol driver: `ladder` (server-isolated) + `verify` |
| `conformance-python` / `conformance-java` | stock-client end-to-end oracles |
| `tests/golden` | Hazelcast's committed 2.10 conformance fixture |
| `bench/` | benchmark suites, loadgen, dashboards (see [Benchmarks](#benchmarks)) |
| `hazelcast/` | read-only Apache Hazelcast checkout — protocol reference only |

---

## Build & test

```bash
cargo fmt --all --check                                 # formatting gate
cargo clippy --workspace --all-targets -- -D warnings   # lint gate (zero warnings)
cargo test --workspace                                  # unit + integration + golden-vector conformance
cargo run -p server                                     # runs `bonsaigrid` on 127.0.0.1:5701
cargo run --release -p server -- --config bonsaigrid.example.toml
cargo build --release -p server -p bonsai-cli           # builds target/release/{bonsaigrid,server,bonsai-cli}
```

Package `server` builds two identical server binaries: **`bonsaigrid`** (the `default-run` binary) and **`server`** (preserved for backwards compatibility with existing scripts, CI, and benchmark harnesses).

---

## Configuration & CLI (`bonsaigrid`)

BonsaiGrid supports CLI flags, environment variables, and a strict TOML configuration file (`--config <PATH>` or `BONSAI_CONFIG=<PATH>`). A documented starting template is committed at [`bonsaigrid.example.toml`](bonsaigrid.example.toml).

### Precedence and fail-fast validation

- **Precedence (highest to lowest):** `CLI flags > Environment variables > TOML config file > Built-in defaults`.
- **Empty optional env vars:** Empty or whitespace-only values on optional string/path/list/token env vars (such as `BONSAI_ADMIN_TOKEN=""`, `BONSAI_PEERS=""`, `BONSAI_DISCOVER_DNS=""`, `BONSAI_ADVERTISE_HOST=""`, `BONSAI_SECURITY_CONFIG=""`, `BONSAI_TLS_CLIENT_CA=""`, `BONSAI_CP_DIR=""`, `BONSAI_WAN_TARGETS=""`) are treated as **unset** so they do not override TOML settings.
- **Fail-fast startup validation:** Unknown `[section]` names, unknown keys, duplicate keys/sections, TOML syntax or type mismatches, invalid CLI flags, bad port/core ranges, missing persistence directories, unreadable TLS/security files, or mutually exclusive `--peers` + `--discover-dns` fail immediately with exit code `2` before binding ports or spawning threads.

### Utility flags

- `-h`, `--help` — Print CLI help and exit `0`.
- `-V`, `--version` — Print `bonsaigrid <version>` and exit `0`.
- `-c`, `--config <PATH>` (`BONSAI_CONFIG`) — Load configuration from a TOML file.

### Server, cluster, and subsystem options

| CLI Flag | Env Var | TOML Key | Default / Notes |
|---|---|---|---|
| `--bind-host <HOST>` | `BONSAI_BIND_HOST` | `[server] bind_host` | `"127.0.0.1"` |
| `--advertise-host <HOST>` | `BONSAI_ADVERTISE_HOST` | `[server] advertise_host` | `"127.0.0.1"` if bind=`0.0.0.0`, `"::1"` if bind=`::`, else `bind_host` |
| `--client-port <PORT>` | `BONSAI_CLIENT_PORT` | `[server] client_port` | `5701` (or `5701 + member_index` in legacy `BONSAI_MEMBERS>1` mode) |
| `--member-port <PORT>` | `BONSAI_MEMBER_PORT` | `[server] member_port` | `7701` (or `7701 + member_index` in legacy `BONSAI_MEMBERS>1` mode) |
| `--tpc-base-port <PORT>` | `BONSAI_TPC_BASE_PORT` | `[server] tpc_base_port` | `12000` (or `12000 + member_index * 100` in legacy mode) |
| `--cores <N>` | `BONSAI_CORES` | `[server] cores` | `1..=256`; single-node defaults to `min(cpus, 8)`, multi-node defaults to `1` |
| `--shutdown-drain-ms <MS>` | `BONSAI_SHUTDOWN_DRAIN_MS` | `[server] shutdown_drain_ms` | `5000` |
| `--shutdown-wan-timeout-ms <MS>` | `BONSAI_SHUTDOWN_WAN_TIMEOUT_MS` | `[server] shutdown_wan_timeout_ms` | `5000` |
| `--verify-partition` | `BONSAI_VERIFY_PARTITION` | `[server] verify_partition` | `false` |
| `--max-memory <SIZE>` | `BONSAI_MAX_MEMORY` | `[server] max_memory` | Unset (unlimited). Size in bytes or with unit (`B`, `K`/`KiB`, `KB`, `M`/`MiB`, `MB`, `G`/`GiB`, `GB`, `T`/`TiB`, `TB`); `>= 1` byte |
| `--eviction-policy <POLICY>` | `BONSAI_EVICTION_POLICY` | `[server] eviction_policy` | `"lru"`, `"lfu"`, `"reject"`, or `"none"` (defaults to `"lru"` when `max_memory` is set, else `"none"`) |
| `--log-format <FORMAT>` | `BONSAI_LOG_FORMAT` | `[server] log_format` | `"text"` or `"json"` (default `"text"`) |
| `--log-level <LEVEL>` | `BONSAI_LOG_LEVEL` | `[server] log_level` | `"error"`, `"warn"`, `"info"`, `"debug"`, or `"trace"` (default `"info"`) |
| `--cluster-name <NAME>` | `BONSAI_CLUSTER` | `[cluster] name` | `"dev"` |
| `--members <K>` | `BONSAI_MEMBERS` | `[cluster] members` | `1` |
| `--member-index <I>` | `BONSAI_MEMBER_INDEX` | `[cluster] member_index` | `0` (auto-detected from `peers` + `advertise_host` when unset) |
| `--peers <LIST>` | `BONSAI_PEERS` | `[cluster] peers` | Comma-separated (`host[:client_port[@member_port]]`) or TOML string array |
| `--discover-dns <NAME>` | `BONSAI_DISCOVER_DNS` | `[cluster] discover_dns` | DNS / K8s headless service name (`host` or `host:port`) |
| `--discover-wait-ms <MS>` | `BONSAI_DISCOVER_WAIT_MS` | `[cluster] discover_wait_ms` | `2000` |
| `--discover-interval-ms <MS>` | `BONSAI_DISCOVER_INTERVAL_MS` | `[cluster] discover_interval_ms` | `2000` (`>= 100`) |
| `--backups <K>` | `BONSAI_BACKUPS` | `[cluster] backups` | `1` (`0..=6`, effective `0` in single-node) |
| `--quorum <Q>` | `BONSAI_QUORUM` | `[cluster] quorum` | Strict majority `(total / 2) + 1` |
| `--hb-interval-ms <MS>` | `BONSAI_HB_INTERVAL_MS` | `[cluster] hb_interval_ms` | `500` |
| `--hb-timeout-ms <MS>` | `BONSAI_HB_TIMEOUT_MS` | `[cluster] hb_timeout_ms` | `3000` (`> hb_interval_ms`) |
| `--merge-policy <P>` | `BONSAI_MERGE` | `[cluster] merge_policy` | `"LatestUpdate"` or `"PutIfAbsent"` |
| `--cp` / `--no-cp` | `BONSAI_CP` | `[cp] enabled` | `false` (`BONSAI_CP=1\|0\|true\|false`) |
| `--cp-group-size <N>` | `BONSAI_CP_GROUP_SIZE` | `[cp] group_size` | Cluster size |
| `--cp-dir <PATH>` | `BONSAI_CP_DIR` | `[cp] dir` | `<persistence.dir>/cp/member-<index>` if unset |
| `--persistence <MODE>` | `BONSAI_PERSISTENCE` | `[persistence] mode` | `"none"`, `"async"`, or `"sync"` |
| `--persistence-dir <PATH>` | `BONSAI_PERSISTENCE_DIR` | `[persistence] dir` | Required when `mode != "none"` |
| `--persistence-flush-ms <MS>` | `BONSAI_PERSISTENCE_FLUSH_MS` | `[persistence] flush_ms` | `10` |
| `--persistence-snapshot-mb <MB>` | `BONSAI_PERSISTENCE_SNAPSHOT_MB` | `[persistence] snapshot_mb` | `64` |
| `--tls-mode <MODE>` | `BONSAI_TLS_MODE` | `[security] tls_mode` | `"disabled"`, `"permissive"`, or `"required"` |
| `--tls-cert <PATH>` | `BONSAI_TLS_CERT` | `[security] tls_cert` | PEM cert chain (required when TLS enabled) |
| `--tls-key <PATH>` | `BONSAI_TLS_KEY` | `[security] tls_key` | PEM private key (required when TLS enabled) |
| `--tls-ca <PATH>` | `BONSAI_TLS_CA` | `[security] tls_ca` | PEM CA bundle (required for multi-node member mTLS) |
| `--tls-client-ca <PATH>` | `BONSAI_TLS_CLIENT_CA` | `[security] tls_client_ca` | Client cert auth CA bundle |
| `--security-config <PATH>` | `BONSAI_SECURITY_CONFIG` | `[security] config` | JSON RBAC policy file |
| `--auth-threads <N>` | `BONSAI_AUTH_THREADS` | `[security] auth_threads` | `4` (`1..=256`) |
| `--user <USER>` | `BONSAI_USER` | `[security] user` | Optional basic-auth user (`pass` required if set) |
| `--pass <PASS>` | `BONSAI_PASS` | `[security] pass` | Optional basic-auth password |
| `--admin-token <TOKEN>` | `BONSAI_ADMIN_TOKEN` | `[security] admin_token` | Bearer token for HTTP `POST /cluster/promote`, `/wan/*`, and `/ui*` routes |
| `--wan-enabled [BOOL]` | `BONSAI_WAN_ENABLED` | `[wan] enabled` | `false`; starts WAN listener & runtime topology control even when `targets` is empty |
| `--wan-port <PORT>` | `BONSAI_WAN_PORT` | `[wan] port` | `7801` |
| `--wan-targets <LIST>` | `BONSAI_WAN_TARGETS` | `[wan] targets` | Comma-separated or TOML array of `host:port` |
| `--wan-dir <PATH>` | `BONSAI_WAN_DIR` | `[wan] dir` | `"./wan-data"` |
| `--wan-batch <N>` | `BONSAI_WAN_BATCH` | `[wan] batch` | `256` |
| `--wan-queue-mb <MB>` | `BONSAI_WAN_QUEUE_MB` | `[wan] queue_mb` | `256` |
| `--wan-backpressure <MODE>` | `BONSAI_WAN_BACKPRESSURE` | `[wan] backpressure` | `"throw"` or `"drop-oldest"` |
| `--wan-poll-ms <MS>` | `BONSAI_WAN_POLL_MS` | `[wan] poll_ms` | `50` |
| `--wan-tls <MODE>` | `BONSAI_WAN_TLS` | `[wan] tls_mode` | `"disabled"`, `"permissive"`, or `"required"` |
| `--wan-tls-cert <PATH>` | `BONSAI_WAN_TLS_CERT` | `[wan] tls_cert` | Falls back to `[security] tls_cert` |
| `--wan-tls-key <PATH>` | `BONSAI_WAN_TLS_KEY` | `[wan] tls_key` | Falls back to `[security] tls_key` |
| `--wan-tls-ca <PATH>` | `BONSAI_WAN_TLS_CA` | `[wan] tls_ca` | Falls back to `[security] tls_ca` |
| `--wan-token <TOKEN>` | `BONSAI_WAN_TOKEN` | `[wan] token` | Optional shared WAN auth token |
| `--wan-merge-policy <POLICY>` | `BONSAI_WAN_MERGE_POLICY` | `[wan] merge_policy` | `"latest_update"` (default), `"higher_hits"`, `"pass_through"`, `"put_if_absent"`, `"discard"` |
| `--wan-initial-sync [BOOL]` | `BONSAI_WAN_INITIAL_SYNC` | `[wan] initial_sync` | `false`; stream initial full-state snapshot to targets at startup |
| `--wan-compression [BOOL]` | `BONSAI_WAN_COMPRESSION` | `[wan] compression` | `true`; enable LZ77+RLE batch compression (`FLAG_COMPRESSED`) |
| `--wan-delta [BOOL]` | `BONSAI_WAN_DELTA` | `[wan] delta_encoding` | `true`; enable compact delta encoding (`FLAG_DELTA`) |
| `--map-store <SPEC>` | `BONSAI_MAP_STORES` | `[map_stores.<name>]` | Repeatable CLI flag or `;`-separated env specs (see below) |

### `MapStore` configuration (`[map_stores.<name>]` / `--map-store`)

BonsaiGrid includes two statically wired zero-external-infra `MapStore` / `MapLoader` backends (`filesystem` JSONL and `postgres`), configurable per map via `[map_stores.<name>]` in TOML (see [`bonsaigrid.example.toml`](bonsaigrid.example.toml)), `BONSAI_MAP_STORES` (semicolon `;`-separated), or repeatable `--map-store <SPEC>` flags:

- **`<SPEC>` grammar:** `<map_name>:<kind>:<target>[,<opt>=<val>...]` (for `postgres` libpq connection strings containing spaces/colons, use `conn=<conn_str>` or TOML `[map_stores.<name>]`).
- **Kinds:** `filesystem` (aliases `jsonl`, `fs`; requires `path`) and `postgres` (alias `jdbc`; requires `conn_str`).
- **Options:** `enabled` (`true`), `table` (defaults to sanitized `<map_name>`), `key_column` (`"k"`), `value_column` (`"v"`), `write_mode` (`"write-through"` or `"write-behind"`), `write_delay_ms` (`0` for write-through, `>= 1` for write-behind), `write_batch_size` (`64`), `write_coalescing` (`true`), `load_on_miss` (`true`), `initial_load_mode` (`"eager"` or `"lazy"`).

---

## Multi-Host & Multi-Core Clustering

BonsaiGrid supports four cluster formation modes:

1. **Explicit Peer List (`--peers` / `BONSAI_PEERS`):**
   - Bind on `0.0.0.0` while advertising a reachable hostname or IP with `--advertise-host` / `BONSAI_ADVERTISE_HOST`.
   - Specify peers as `host`, `host:client_port`, or `host:client_port@member_port` (IPv6 as `[addr]:port[@mport]`). When all peers share the same `client_port` (multi-host deployments), `member_port` defaults to `--member-port` (`7701`). When peers use distinct `client_port` values on one host, `member_port` is inferred as `member_port + (peer_client_port - client_port)`.
   - Self identity is resolved from `--member-index`, or automatically by matching `(advertise_host, client_port)` against `--peers`. A node not listed in `--peers` boots as a dynamic joiner against the listed seed peers.
2. **DNS / Kubernetes Headless-Service Discovery (`--discover-dns` / `BONSAI_DISCOVER_DNS`):**
   - Resolves the DNS target up to `--discover-wait-ms` (and periodically re-resolves every `--discover-interval-ms` in the background without blocking the `io_uring` loop).
   - The lowest-IP peer boots as initial master; higher-IP peers send `JoinRequest` across lower-IP peers and automatically converge even if pods/containers start out of order or restart on new pod IPs.
   - `discover_dns` and non-empty `peers` are mutually exclusive.
3. **Legacy Local Static Cluster (`BONSAI_MEMBERS=K` + `BONSAI_MEMBER_INDEX=i`):**
   - Preserved for local test scripts and harnesses: `K` nodes on `advertise_host` using `5701 + i` (client), `7701 + i` (member), and `12000 + i * 100` (TPC base when `--cores > 1` or `--tpc-base-port` is set).
4. **Single-Node (default):** `members = 1`, no `peers`, no `discover_dns`.

### Multi-core clustering (`BONSAI_CORES=N` / `--cores N`)

Any multi-node member can run `N` pinned `io_uring` reactor threads (`--cores N` / `BONSAI_CORES=N`), each binding `SO_REUSEPORT` on `client_port` and its dedicated TPC port `tpc_base_port + core_index` (`12000..12000 + N - 1` by default). Cross-reactor replication fans in lock-free via per-worker SPSC rings while keeping the zero-allocation `MapGet` hot path lock-free.

> **Localhost multi-node with `--cores > 1`:** When running multiple cluster nodes on the **same host** using `--peers` with `--cores > 1`, pass a **distinct `--tpc-base-port` per process** (for example `--tpc-base-port 12000`, `12100`, `12200`), because `tpc_base_port` defaults to `12000` for every node in explicit-peers mode.

---

## Graceful Shutdown

On `SIGTERM` or `SIGINT`, BonsaiGrid runs an ordered shutdown sequence without waiting for the 3-second heartbeat timeout:

1. **Mark draining (`503`):** `/hazelcast/health/ready` immediately returns `503 NOT READY`, `/hazelcast/health/node-state` returns `SHUTTING_DOWN`, `/hazelcast/health/cluster-safe` returns `FALSE`, and `/hazelcast/health` returns HTTP `503`.
2. **Drain client reactors:** Stop accepting new connections, drain in-flight buffered/deferred requests (closing idle keepalive connections once in-flight ops finish, bounded by `--shutdown-drain-ms`), and join all reactor threads.
3. **Clean cluster departure:** Broadcast `Msg::Leave` to cluster peers and wait for acknowledgement / view removal (so peers tombstone the node and trigger restore-K migrations immediately instead of waiting for `hb_timeout_ms`).
4. **Flush persistence:** If persistence is enabled, drain remaining WAL records, `fsync`, and write a final CRC-verified snapshot.
5. **Drain WAN:** If WAN replication is enabled, stop the inbound WAN listener and drain/ship pending outbound batches to reachable targets (bounded by `--shutdown-wan-timeout-ms`), leaving any unacked records durable in `WanQueue`.
6. **Exit `0`.**

---

## `bonsai-cli`

`bonsai-cli` (`crates/cli`) is an interactive SQL/IMap REPL and operator CLI speaking both the Hazelcast CP2 binary protocol (with smart partition routing) and HTTP health/metrics endpoints:

```bash
cargo build --release -p bonsai-cli
./target/release/bonsai-cli --help
```

### Common usage

```bash
# Cluster health, members, Prometheus metrics, and combined status
bonsai-cli status --addr 127.0.0.1:5701
bonsai-cli health --addr 127.0.0.1:5701 --json
bonsai-cli members --addr 127.0.0.1:5701
bonsai-cli metrics --addr 127.0.0.1:5701

# Key/value operations (smart-routed to the partition owner)
bonsai-cli set capitals France Paris
bonsai-cli set users u1 '{"role":"admin"}' --raw-json --ttl-ms 60000
bonsai-cli get capitals France
bonsai-cli del capitals France

# One-shot SQL or interactive REPL (`sql` with no query or `repl`)
bonsai-cli sql "SELECT * FROM capitals"
bonsai-cli sql "CREATE MAPPING events (id INT, kind VARCHAR) TYPE File OPTIONS ('path'='/tmp/events.jsonl')"
bonsai-cli sql "CREATE JOB ingest AS SINK INTO capitals SELECT id, kind FROM events"
bonsai-cli sql "DROP JOB IF EXISTS ingest"
bonsai-cli repl

# Runtime WAN topology & bootstrap sync (uses --admin-token or --user/--password when auth is enabled)
bonsai-cli wan status --addr 127.0.0.1:5701
bonsai-cli wan add 127.0.0.1:7802 --sync
bonsai-cli wan pause --target 127.0.0.1:7802
bonsai-cli wan resume --target 127.0.0.1:7802
bonsai-cli wan sync --target 127.0.0.1:7802 --map capitals
bonsai-cli wan remove 127.0.0.1:7802

# Generate PBKDF2-HMAC-SHA256 credential JSON for BONSAI_SECURITY_CONFIG
bonsai-cli hash-password --username alice --admin --password-stdin <<< "s3cr3t"
```

- **Global options:** `-a/--addr` (`BONSAI_ADDR`, default `127.0.0.1:5701`), `-c/--cluster` (`BONSAI_CLUSTER`, default `dev`), `-u/--user` (`BONSAI_USER`), `-p/--password` (`BONSAI_PASS`), `--password-stdin`, `--admin-token` (`BONSAI_ADMIN_TOKEN`), `--tls` (`BONSAI_CLI_TLS`), `--tls-ca` (`BONSAI_TLS_CA`, defaults to `/etc/ssl/certs/ca-certificates.crt` when readable or fails fast with exit `2`), `--tls-cert` (`BONSAI_TLS_CERT`), `--tls-key` (`BONSAI_TLS_KEY`), `--tls-server-name`, `--timeout-ms` (default `5000`), `--json`.
- **REPL commands:** `<SQL>`, `GET <map> <key>`, `SET <map> <key> <value>`, `DEL <map> <key>`, `\health`, `\members`, `\metrics`, `\status`, `\h` / `help`, `\q` / `exit` / `quit`.
- **Exit codes:** `0` success (and healthy for `health`/`status`), `1` server/auth/SQL/unhealthy-health error, `2` CLI usage/validation error, `3` connection/TLS/I/O error.

---

## Container, Compose, Kubernetes & Release Packaging

### Docker & Docker Compose

- **`Dockerfile`**: Multi-stage `rust:1.96-bookworm` -> `debian:bookworm-slim` image running as non-root `bonsai` (`uid/gid 10001`), bundling `bonsaigrid`, `server`, `bonsai-cli`, and `/etc/bonsaigrid/bonsaigrid.toml.example`, exposing `5701`, `7701`, `7801`, and `12000-12007`.
- **`docker-compose.yml`**: Minimal 3-node cluster (`bonsai-1`, `bonsai-2`, `bonsai-3` on host ports `5701`, `5702`, `5703`, with `BONSAI_CORES=2`, `BONSAI_QUORUM=2`, `seccomp:unconfined` for `io_uring`, and `bonsai-cli health` healthchecks).
- **Opt-in observability:** Start Prometheus (`:9090`, scraping `bonsai-{1,2,3}:5701/metrics` via `deploy/observability/prometheus.yml`) and Grafana (`:3000`, pre-provisioned with the Prometheus datasource and `BonsaiGrid Overview` dashboard from `deploy/observability/grafana/`) using the `observability` profile:

```bash
docker compose up -d                                # minimal 3-node cluster
docker compose --profile observability up -d        # 3-node cluster + Prometheus (:9090) + Grafana (:3000)
docker compose down
```

### Kubernetes (`deploy/k8s/`)

Manifests under [`deploy/k8s/`](deploy/k8s/README.md) deploy a 3-replica `StatefulSet` (`bonsaigrid`), headless `Service` (`bonsaigrid-headless` with `publishNotReadyAddresses: true` for `BONSAI_DISCOVER_DNS`), client `ClusterIP` `Service` (`bonsaigrid`), and `ConfigMap` (`bonsaigrid-config` with `peers = []`). See [`deploy/k8s/README.md`](deploy/k8s/README.md) for `io_uring` `seccompProfile` (`Unconfined` or custom `Localhost` profile) and TLS/mTLS secret setup.

### Releases (`.github/workflows/release.yml`)

Tagged releases (`v*`) build and test `x86_64-unknown-linux-gnu` (`amd64`) and `aarch64-unknown-linux-gnu` (`arm64`), packaging `bonsaigrid-<tag>-linux-<arch>.tar.gz` (containing `bonsaigrid`, `server`, `bonsai-cli`, `bonsaigrid.example.toml`, and `README.md`) plus `.sha256` checksums as GitHub Release assets.

### Secret scanning

The repo has **no committed secrets** and is guarded against future ones:

- **CI** — `.github/workflows/gitleaks.yml` runs `gitleaks` on every push and PR (full
  history) and fails the build on any detected credential. Config + allowlist:
  `.gitleaks.toml`.
- **`.gitignore`** blocks key material by pattern (`*.pem`, `*.key`, `.env`, keystores,
  …). Test certs are generated at runtime (rcgen), never committed.
- **Opt-in local hook** — scan staged changes before every commit:
  ```bash
  git config core.hooksPath .githooks    # uses gitleaks, or its Docker image, or no-ops
  ```

---

## Conformance testing

Two layers ensure we match the **immutable client contract**, not just our own idea
of it:

1. **Golden-vector codec conformance** (`cargo test`) — encode/decode validated
   byte-for-byte against Hazelcast's own committed
   `2.10.protocol.compatibility.binary`.
2. **Behavioural conformance** — a real, unmodified Hazelcast client runs ported
   `IMap` scenarios against the running server.

### Python conformance suite (fast, JVM-free)

Runs unmodified `hazelcast-python-client==5.5.0` scripts against BonsaiGrid as
single-node (`*_smoke.py`) and multi-node (`run_*.sh`) conformance checks:

```bash
python3 -m py_compile conformance-python/*.py
python3 -m venv conformance-python/.venv
conformance-python/.venv/bin/pip install -r conformance-python/requirements.txt
cargo run -p server &                                    # in the repo root
conformance-python/.venv/bin/python conformance-python/smoke.py    # prints PYTHON SMOKE OK
```

Single-node smoke scripts in `conformance-python/`: `smoke.py`, `api_smoke.py`,
`auth_smoke.py`, `bulk_smoke.py`, `structures_smoke.py`, `queue_smoke.py`,
`query_smoke.py`, `sql_smoke.py`, `listener_smoke.py`, `listener_xconn_smoke.py`,
`lock_smoke.py`, `blocking_lock_smoke.py`, `nearcache_smoke.py`, `topic_smoke.py`,
`epic6_smoke.py`. Multi-node / streaming harnesses: `run_cluster.sh`, `run_failover.sh`,
`run_auto_failover.sh`, `run_dynamic_join.sh`, `run_quorum.sh`, `run_structure_ha.sh`,
`run_double_failover.sh`, `run_redpanda_demo.sh`.

### Java parity harness (canonical oracle)

The canonical "are we building the right thing" check: the real, unmodified Hazelcast
**Java** `5.5.0` client driving `IMap`, TPC, SQL, collections, transactions, and
negative/auth conformance scenarios (`conformance-java/src/test/java/bonsai/ImapConformanceTest.java`).
Requires **JDK 17+** (Hazelcast 5.5.0 requires JDK 17+):

```bash
sudo apt-get install -y openjdk-17-jdk        # if needed
javac java/com/bonsaigrid/BonsaiGrid.java
mvn -f conformance-java/pom.xml test-compile
cargo run -p server &                          # repo root
mvn -f conformance-java/pom.xml test
```

The Rust golden-vector tests (`cargo test -p codecs`) and the Python smoke suite
gate correctness when a JDK 17+ environment isn't available.

---

## Benchmarks

A suite of benchmarks that each stress a different axis, one tracker, and one combined
report. **Data and presentation are separate:** every benchmark emits JSON; the
dashboards and the Bencher tracker render it. Nothing is hand-authored.

> For a two-minute getting-started walkthrough, see the **Benchmarking** section of
> [QUICKSTART.md](QUICKSTART.md).

### At a glance

| Benchmark | What it stresses | Tool | Dashboard |
|---|---|---|---|
| `run-all-isolated.sh` | fair four-backend throughput/latency ladder + server CPU/mem + JVM GC | Go loadgen, cgroup-isolated | `bench/deploy/dashboard.html` |
| `run-memtier.sh` | industry-standard tool — p99.9 tail, hit/miss, network | memtier_benchmark | `bench/deploy/memtier.html` |
| `run-openloop.sh` | coordinated-omission-correct capacity (the latency elbow) | Go loadgen (open-loop) | `bench/deploy/openloop.html` |
| `run-ycsb.sh` | YCSB core workloads A–F over a Zipfian keyspace | go-ycsb (+ patched memcache driver) | `bench/deploy/ycsb.html` |
| `cargo bench -p store` | in-process slab + index hot path | Criterion | `target/criterion/` |
| **`benchmark-all.sh`** | **runs all of the above, bakes one report** | — | **`bench/deploy/index.html`** |
| `track.sh` | history per commit + regression gates | Bencher (local SQLite/cloud) | Bencher web |

Backends: **BonsaiGrid** (`:5701`) — driven via the Hazelcast client, via its
**memcached** protocol (`bonsaigrid-mc`), and via its **RESP** protocol
(`bonsaigrid-redis`) — against real **Memcached** (`:11211`), **Redis** (`:6379`), and
**Hazelcast** (`:5702`). memtier, the open-loop bench, and YCSB drive BonsaiGrid with
the *same thin client* as an incumbent, giving apples-to-apples server-vs-server
numbers; the isolated macro run uses the heavyweight Hazelcast client (see Caveats).

### Prerequisites

- **Docker** (daemon reachable; `docker info` works). Used for Redis/Memcached/
  Hazelcast, the BonsaiGrid container, the Go loadgen build/run, and the Bencher server.
- **cargo** / Rust toolchain (builds the server, the `bench` tool, and Criterion).
- **`go` is NOT required on the host** — the loadgen is built inside a `golang` container.
- **`bencher` CLI** — optional, only for tracking.

Fixed loopback ports: BonsaiGrid `5701`, Hazelcast `5702`, Redis `6379`, Memcached
`11211`; Bencher API `6610`, console `3000`. `bench/preflight.sh` checks the
environment, clears stale `bench_` containers, and warns on bound ports (it runs
automatically at the start of `run-all-isolated.sh`).

### Running

```bash
# Run EVERY suite and build one combined report page (~20 min):
bench/benchmark-all.sh                          # → bench/deploy/index.html
#   smaller machine:   SERVER_CPUS=0-3 CLIENT_CPUS=4-7 bench/benchmark-all.sh
#   subset / faster:   SKIP="ycsb openloop" STAGE_SECS=3 bench/benchmark-all.sh
#   view it:           python3 -m http.server   # then open /bench/deploy/index.html

# --- or a single suite ---
bench/run-all-isolated.sh                       # fair four-backend run → bench/loadgen/combined.json
bench/run-memtier.sh                            # memtier: p99.9 tail, hit/miss, network
bench/run-openloop.sh                           # coordinated-omission-correct capacity
bench/run-ycsb.sh                               # YCSB workloads A–F
cargo bench -p store --bench hotpath            # Rust hot path (no network)
bench/verify-correctness.sh                     # end-to-end write/read-back over the wire
```

**Use `run-all-isolated.sh` for real numbers.** Every server **and** the load client
runs in its own container (its own cgroup v2) on a **disjoint cpuset**, with equal
CPU/memory caps, so the CPU-heavy client can't starve the server under test. BonsaiGrid
runs containerized too (glibc-matched image + `seccomp=unconfined` so io_uring works).
`run-all.sh` is a quick co-located variant that shares cores — smoke check only, not
fair.

Key env vars: `SERVER_CPUS` (default `0-7`), `CLIENT_CPUS` (`8-19`), `SERVER_MEM`
(`4g`), `CLIENT_MEM` (`8g`), `LEVELS` (`1,2,4,8,16,32,64,128`), `STAGE_SECS` (`4`),
`WARMUP_SECS` (`2`), `HZ_CONNS` (`128`), `REDIS_IO_THREADS` (`1`, set `>1` for
multi-core Redis `--io-threads` parity), plus per-suite knobs (`RATIO`, `DATA_SIZE`,
`KEY_MAX`, `WORKLOADS`, `RATES`, …).

Each stage of `run-all-isolated.sh` records per-op rate, p50/p90/p99 latency, errors,
`mismatch`, and sampled server CPU/mem into `bench/loadgen/results-<backend>.json` and
merged `combined.json`.

### The suites

- **`run-ycsb.sh`** — YCSB **core workloads** (A update-heavy, B read-heavy, C
  read-only, D read-latest, F read-modify-write) over a **Zipfian** keyspace via
  `go-ycsb` (pinned to tag `v1.0.3` with SHA verification, restarting/reloading a fresh
  server between each workload), so BonsaiGrid (RESP + memcached) goes head-to-head
  with real Redis and Memcached. go-ycsb ships no memcache driver, so a small one
  (`bench/ycsb/patch/`) is compiled in at build time.
- **`run-openloop.sh`** — fixes **coordinated omission**: a non-blocking dispatcher
  emits requests on a fixed **offered rate** schedule (dropping/recording excess load
  into a bounded worker queue when saturated instead of stalling the pacer timer) and
  measures each request's latency from its **ideal send time**, so a saturated server
  shows the **latency elbow**. Reports **usable throughput** (highest offered rate
  holding p99 under `SLO_US`, default 10 ms). Adds a Zipf keyspace, configurable
  read/write `RATIO`, and `DATA_SIZE` objects.
- **`run-memtier.sh`** — drives every backend with **`memtier_benchmark`** through its
  real wire protocol in the same isolated harness, capturing **p99.9 tail latency,
  hit/miss ratio, and network throughput**.

### Correctness

The loadgen is **self-validating**: every GET is compared against the value just SET,
and a miss or wrong value is counted as `mismatch`. **`mismatch` must be 0** — a
nonzero value means the run is invalid (a server that acks writes without storing
them). Unit tests: `cargo test -p server`. Over the wire:
`bench/verify-correctness.sh [count]` (which invokes `bench verify` and exits
non-zero on any miss or mismatch).

### Server-isolated reference (`bench ladder`)

The macro benchmark drives BonsaiGrid through the **official Hazelcast client**, which
is heavyweight (a real client tax, not a server limit). For a client-isolated ceiling,
`bench ladder` drives the same server with a thin raw-protocol client:

```bash
./target/release/server &                              # or BONSAI_CORES=8 …
BENCH_ADDR=127.0.0.1:5701 ./target/release/bench ladder 4 128   # → JSON (per-op rps)
```

**Caveats for `bench ladder`:** `ladder` runs closed-loop sequential `MapPut` (65792) +
`MapGet` (66048) pairs per worker connection over a bounded 4096-keyspace per thread
(not open-loop, and not the official Hazelcast client). `set.rps` / `get.rps` report
each operation's individual rate (`count / stage_secs`; total ops/sec across both is
`set.rps + get.rps`).

### Tracking (Bencher)

`bench/track.sh` maps each `(backend, level)` to a Bencher benchmark and uploads with a
**regression gate on throughput** (`--err` fails on a drop) — wire it into CI. It runs
fully local (self-hosted, SQLite, no account) or against Bencher Cloud:

```bash
bencher up --detach --api-volume bencher_data:/var/lib/bencher/data   # API :6610, console :3000
BENCHER_HOST=http://localhost:6610 BENCHER_PROJECT=bonsaigrid-bench bench/track.sh
#   graphs → http://localhost:3000/perf/bonsaigrid-bench
```

Without `BENCHER_PROJECT`, `track.sh` just writes `bench/loadgen/bmf.json` and validates
with `bencher run --dry-run` — safe with no server at all.

### Dashboards

Each suite bakes a self-contained `bench/deploy/*.html` (charts, headline tiles, and
summary all **computed from the data**, nothing hand-written); `benchmark-all.sh` bakes
the combined `bench/deploy/index.html`. Served over http they also live-reload their
`*-combined.json`; opened as `file://` they use the baked snapshot. The **Correctness**
tile turns red with the mismatch count if any GET didn't match.

```bash
python3 -m http.server            # from the repo root
# then open http://localhost:8000/bench/deploy/index.html
python3 bench/gen_index.py        # re-bake the combined report from existing data
```

### Caveats

- **Apples-to-apples:** in `run-all-isolated.sh`, BonsaiGrid and Hazelcast share the
  heavyweight official Hazelcast client while Redis/Memcached use thin native clients,
  so *cross-backend* numbers there are directional (the controlled pair is BonsaiGrid
  vs Hazelcast). **memtier, open-loop, and YCSB** remove that asymmetry — they drive
  BonsaiGrid with the *same thin client* as the incumbent, so those are true
  server-vs-server results. `bench ladder` is the client-isolated server ceiling.
- **First run pulls images and builds** (needs network; caches to
  `~/.cache/bonsai-bench`). A single four-backend suite is ~5–8 min; `benchmark-all.sh`
  is ~20 min.
- **Ctrl-C is safe** — every runner traps and tears down its containers on exit.
