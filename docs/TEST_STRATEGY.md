# BonsaiGrid Test Strategy

**Last synced:** 2026-12-06

How every BonsaiGrid subsystem and Hazelcast compatibility surface is verified,
across five runnable layers and CI gates.

---

## 1. Test Layers & Canonical Commands

| Layer | What it proves | Canonical Command | Where |
|---|---|---|---|
| **Lint & Format** | Zero fmt diffs and zero clippy warnings | `cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings` | `.github/workflows/ci.yml`, `rust-fmt.yml` |
| **Rust Unit & Integration** | Codec golden vectors, bounds/security/auth/RBAC, kTLS/reactor lifecycle, `spsc` concurrency, `SimCluster` packet-drop + failover, Raft/CP, persistence `sync` deferred-ack, WAN, SQL, Jet, zero-alloc `MapGet` | `cargo test --workspace` | `crates/*/tests/`, `crates/*/src/` |
| **Wire Correctness** | Over-the-wire `MapPut` (65792) and `MapSet` (69376) retention & byte-exact round-trip (`verify` exits non-zero on failure) | `bench/verify-correctness.sh 1000` (`50000` for release sign-off) | `crates/bench`, `bench/verify-correctness.sh` |
| **Python Stock-Client Conformance** | Real `hazelcast-python-client==5.5.0` against single-node and multi-node clusters + Redpanda streaming | `python3 -m py_compile conformance-python/*.py` + `conformance-python/*.py` + `conformance-python/run_*.sh` | `conformance-python/` |
| **Java Stock-Client Conformance & JNI** | Real Hazelcast Java `5.5.0` client (`JDK 17+`) covering `IMap`, TPC, TTL, locks, SQL, collections, transactions, and negative/auth paths + JNI wrapper compile | `javac java/com/bonsaigrid/BonsaiGrid.java` + `mvn -f conformance-java/pom.xml test` | `conformance-java/`, `java/` |
| **Benchmark Loadgen Tests & Scripts** | Open-loop non-blocking pacer, Zipfian workload math, shell script syntax | `go test ./...` (in `bench/loadgen`) + `bash -n bench/*.sh` | `bench/loadgen/`, `bench/` |

---

## 2. Implemented Suites in Detail

### 2.1 Rust Workspace Tests (`cargo test --workspace`)

- **Protocol, Serialization & Codecs (`crates/protocol`, `crates/serialization`, `crates/codecs`):**
  - Golden-vector round-trips pinned against Hazelcast `2.10.protocol.compatibility.binary` (`crates/codecs/tests/golden.rs`).
  - Adversarial decoder bounds tests (negative lengths, `MAX_*` limits, truncated frames, non-UTF8, `FieldValue` canonical `NaN` total order, `SchemaService` cap).
- **Security & RBAC (`crates/security`, `crates/server/tests/{auth,rbac,tls_reactor}.rs`):**
  - `TlsMode::parse` fail-fast on unknown strings, `TlsMode::Required` fail-closed handshake, AES-GCM cipher suite restriction, kTLS drain-before-install.
  - PBKDF2 iteration floor (`MIN_PBKDF2_ITERATIONS = 100_000`), constant-time unknown-user timing defense, ASN.1 Subject DN CN extraction (`client-cert-as-principal`).
  - Complete `optable` exhaustiveness across all dispatched opcodes, `ClientCreateProxy` service checks, `ClientTpcAuthentication` token verification, SQL AST table-level RBAC, and Memcached/RESP auth + RBAC.
- **Server & Distributed Simulation (`crates/server`, `crates/member`, `crates/raft`, `crates/persistence`, `crates/wan`, `crates/spsc`):**
  - `crates/server/tests/zero_alloc.rs`: counting allocator proves 0 heap allocations across 10,000 `MapGet` requests after warmup.
  - `crates/server/src/sim.rs`: `SimCluster` with deterministic packet-drop simulation, owner-only read assertions, HLC merge convergence, and failover.
  - `crates/server/tests/{persist,replication,wan_live}.rs`: WAL + CRC snapshot recovery, `BONSAI_PERSISTENCE=sync` deferred-ack via `EventBroker`, quorum + per-backup ACK tracking, `Pending::sweep_expired` timeout errors, and live WAN replication.
  - `crates/spsc`: `try_channel` capacity guards, `!Sync` compile-time checks, and multi-thread `mpsc_channel` fan-in tests.
- **SQL & Jet (`crates/query`, `crates/jet`):**
  - SQL parser/evaluator (`OR`, `DISTINCT`, `COUNT(col)` NULL handling, empty-table aggregates, `TUMBLE`/`HOP`/`SESSION`), window coalescing, `JoinProcessor`, DAG `executor.rs`.
- **External-Docker Integration Tests (ignored by default):**
  - `crates/server/tests/jdbc_postgres.rs`, `cdc_postgres.rs`, `kafka_roundtrip.rs` (run with `-- --ignored` when Postgres/Kafka containers are available).

### 2.2 Python Conformance Suite (`conformance-python/`)

Install client dependency once:

```bash
python3 -m venv conformance-python/.venv
conformance-python/.venv/bin/pip install -r conformance-python/requirements.txt
```

**Single-node smoke scripts** (against `cargo run -p server`):
- `smoke.py` — basic `IMap.put`/`get` with smart routing
- `api_smoke.py` — `remove`, `delete`, `contains_key`/`value`, `size`, `is_empty`, `put_if_absent`, `replace`, `clear`, TTL expiry
- `bulk_smoke.py` — `put_all`, `get_all`, `key_set`, `values`, `entry_set`, `clear`
- `auth_smoke.py` — cluster name acceptance & rejection
- `structures_smoke.py` — `ISet` and `MultiMap`
- `queue_smoke.py` — `IQueue` (`offer`, `poll`, `peek`, `size`, `contains`, `remove`)
- `query_smoke.py` — Compact predicates (`key_set`, `values`, `entry_set`)
- `sql_smoke.py` — SQL `SELECT` + `WHERE` over Compact records
- `listener_smoke.py` / `listener_xconn_smoke.py` — entry listeners (same-conn & cross-conn)
- `lock_smoke.py` / `blocking_lock_smoke.py` — `IMap.lock`/`unlock` & cross-client waiter wakeups
- `nearcache_smoke.py` — near-cache invalidation on remote mutation
- `topic_smoke.py` — `ITopic` pub/sub
- `epic6_smoke.py` — `ReplicatedMap`, `Ringbuffer`, `PNCounter`, `FlakeIdGenerator`

**Multi-node & streaming harnesses** (self-contained cluster launchers):
- `run_cluster.sh` (`cluster_smoke.py`) — 3-member cluster smart routing
- `run_failover.sh` (`cluster_failover_smoke.py`) — graceful/forced failover
- `run_auto_failover.sh` (`auto_failover_smoke.py`) — heartbeat timeout & automatic promotion
- `run_dynamic_join.sh` (`dynamic_join_smoke.py`) — dynamic join & partition migration
- `run_quorum.sh` (`quorum_smoke.py`) — split-brain quorum rejection
- `run_structure_ha.sh` (`structure_ha_smoke.py`) — backup survival for List/Set/Queue/MultiMap
- `run_double_failover.sh` (`double_failover_smoke.py`) — 2-backup restore-K survival
- `run_redpanda_demo.sh` (`redpanda_demo.py`) — Kafka/Redpanda streaming enrichment via Docker

### 2.3 Java Conformance & JNI (`conformance-java/`, `java/`)

Requires **JDK 17+** and Maven. Uses `com.hazelcast:hazelcast:5.5.0`:

```bash
javac java/com/bonsaigrid/BonsaiGrid.java
mvn -f conformance-java/pom.xml test-compile
# Against a running BonsaiGrid server:
mvn -f conformance-java/pom.xml test
```

`ImapConformanceTest` covers `IMap` (`put`, `get`, `set`, `putIfAbsent`, `replace`, `putAll`, `getAll`, `remove`, `delete`, `clear`, `size`, `isEmpty`, `containsKey`, `containsValue`, TTL expiration, per-key locking), TPC routing, SQL (`CREATE MAPPING`, `INSERT`, `SELECT` with `OR`/`DISTINCT`/aggregates/`HazelcastJsonValue`/Compact `GenericRecord`, invalid SQL rejection), collections (`IQueue`, `ISet`, `IList`, `MultiMap`), transactions (`TransactionContext` commit & rollback), and negative/auth checks (wrong cluster rejection + optional `-Dbonsai.auth.enabled=true` credential checks).

---

## 3. CI Gates (`.github/workflows/`)

- **`.github/workflows/ci.yml`** runs on every push and PR:
  1. `rust`: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `bench/verify-correctness.sh 1000`.
  2. `conformance-python`: `python3 -m py_compile conformance-python/*.py` + live Python single-node smoke suite against `target/release/server`.
  3. `conformance-java`: `javac java/com/bonsaigrid/BonsaiGrid.java`, `mvn -f conformance-java/pom.xml test-compile`, and `mvn -f conformance-java/pom.xml test` against `target/release/server`.
  4. `go-loadgen-and-scripts`: `go test -v ./...` in `bench/loadgen` and `bash -n bench/*.sh conformance-python/*.sh`.
- **`.github/workflows/rust-fmt.yml`**: fast rustfmt check on Rust changes.
- **`.github/workflows/gitleaks.yml`**: full-history secret scan (`zricethezav/gitleaks:v8.30.1`).
