# BonsaiGrid Quick Start

Three quick starts in one place:

- **[Part 1 — Use BonsaiGrid from a Java client](#part-1--use-bonsaigrid-from-a-java-client)** — start a
  server and talk to it from an unmodified Hazelcast Java client (and `bonsai-cli`).
- **[Part 2 — Multi-Node Cluster (Docker Compose or Local)](#part-2--multi-node-cluster-docker-compose-or-local)** — spin up a 3-node cluster with `docker compose` or local processes.
- **[Part 3 — Benchmark BonsaiGrid](#part-3--benchmark-bonsaigrid)** — run the suites
  and get one report page.

For the full reference, see [README.md](README.md).

---

## Part 1 — Use BonsaiGrid from a Java client

New to In-Memory Data Grids (IMDGs) or Hazelcast? This is for you. BonsaiGrid is a
blazingly fast, zero-allocation data grid written in Rust that speaks the standard
Hazelcast binary protocol — so official Hazelcast clients store and retrieve data
across a network at extreme speed. We will start a server, create a Java Maven project
from scratch, and interact with a distributed `IMap`.

### 1. Prerequisites

- **JDK 17 or higher** (`javac -version`)
- **Maven** (`mvn -version`)
- **Rust and Cargo** — to compile the server
  (`curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh`)

### 2. Start the BonsaiGrid server

BonsaiGrid's engine uses `io_uring`, deeply integrated into the Linux kernel for
maximum performance.

```bash
# 1. Clone the repository
git clone https://github.com/sreekumarvk/bonsaigrid.git
cd bonsaigrid

# 2. Build and run the `bonsaigrid` server in release mode for maximum performance
cargo run --release -p server
# Or set a memory ceiling, eviction policy, and structured JSON logging:
# cargo run --release -p server -- --max-memory 512M --eviction-policy lru --log-format json --log-level info
# Or load a strict TOML config file:
# cargo run --release -p server -- --config bonsaigrid.example.toml
```

(`cargo build --release -p server` produces both `target/release/bonsaigrid` and the backwards-compatible `target/release/server` binary.)

You should see output indicating the server is listening on `127.0.0.1:5701`. Leave
this terminal open.

Once running, you can open the built-in status dashboard at **`http://127.0.0.1:5701/ui`**
(or query `/ui/api/status`, `/metrics`, and `/hazelcast/health`). Memory guardrails
support `--max-memory` (`BONSAI_MAX_MEMORY`, e.g. `512M`, `4G`, `1024MiB`) with
`--eviction-policy` (`lru`, `lfu`, `reject`, `none`; defaults to `lru` when
`--max-memory` is set), and structured logging supports `--log-format text|json`
and `--log-level error|warn|info|debug|trace`.

### 2b. Try `bonsai-cli`, `MapStore`, SQL pipelines, and WAN control (optional, no JVM required)

In another terminal, build and use `bonsai-cli` to inspect the server, run map operations, or execute SQL:

```bash
cargo build --release -p bonsai-cli
./target/release/bonsai-cli status --addr 127.0.0.1:5701
./target/release/bonsai-cli set capitals France Paris
./target/release/bonsai-cli get capitals France
./target/release/bonsai-cli sql "SELECT * FROM capitals"
./target/release/bonsai-cli repl
```

**Durable `MapStore` (write-through / batched write-behind + load-on-miss):**

```bash
cargo run --release -p server -- \
  --map-store "orders:filesystem:/tmp/bonsai-orders,write_mode=write-behind,write_delay_ms=250"
```

**Live SQL connector pipelines (`File`, `Socket`, `Jdbc`, `Cdc`):**

```bash
printf '{"id":1,"city":"Paris"}\n{"id":2,"city":"Tokyo"}\n' > /tmp/cities.jsonl
./target/release/bonsai-cli sql "CREATE MAPPING cities_src (id INT, city VARCHAR) TYPE File OPTIONS ('path'='/tmp/cities.jsonl')"
./target/release/bonsai-cli sql "CREATE MAPPING cities_map (id INT, city VARCHAR) TYPE IMap"
./target/release/bonsai-cli sql "CREATE JOB load_cities AS SINK INTO cities_map SELECT id, city FROM cities_src"
./target/release/bonsai-cli sql "SELECT * FROM cities_map"
./target/release/bonsai-cli sql "DROP JOB IF EXISTS load_cities"
```

**Dynamic WAN replication & bootstrap sync:**

```bash
# Start cluster A with runtime WAN enabled and custom merge policy:
# cargo run --release -p server -- --wan-enabled --wan-port 7801 --wan-merge-policy latest_update

./target/release/bonsai-cli wan status --addr 127.0.0.1:5701
./target/release/bonsai-cli wan add 127.0.0.1:7802 --sync
./target/release/bonsai-cli wan pause --target 127.0.0.1:7802
./target/release/bonsai-cli wan resume --target 127.0.0.1:7802
./target/release/bonsai-cli wan sync --target 127.0.0.1:7802 --map capitals
./target/release/bonsai-cli wan remove 127.0.0.1:7802
```

Need PBKDF2 credentials for `BONSAI_SECURITY_CONFIG`? Generate them directly with:

```bash
./target/release/bonsai-cli hash-password --username alice --admin --password-stdin <<< "s3cr3t"
```

### 3. Create the Java application

Open a **new terminal** and scaffold the project:

```bash
mkdir -p my-bonsai-app/src/main/java/com/example
cd my-bonsai-app
```

Create `pom.xml` in `my-bonsai-app/` — the only dependency is the official Hazelcast
Java client:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>bonsai-demo</artifactId>
    <version>1.0-SNAPSHOT</version>

    <properties>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
    </properties>

    <dependencies>
        <!-- The standard Hazelcast Java Client -->
        <dependency>
            <groupId>com.hazelcast</groupId>
            <artifactId>hazelcast</artifactId>
            <version>5.5.0</version>
        </dependency>
    </dependencies>
</project>
```

Create `src/main/java/com/example/App.java` — it connects to your local server,
creates a distributed `IMap`, and reads/writes data:

```java
package com.example;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

public class App {
    public static void main(String[] args) {
        System.out.println("Starting Java Client...");

        // 1. Configure the Client
        ClientConfig config = new ClientConfig();
        // Point the client to the BonsaiGrid server we started on port 5701
        config.getNetworkConfig().addAddress("127.0.0.1:5701");
        config.setClusterName("dev"); // "dev" is the default cluster name

        // 2. Connect to the server
        HazelcastInstance client = HazelcastClient.newHazelcastClient(config);
        System.out.println("Successfully connected to BonsaiGrid!");

        // 3. Get a distributed map (like a HashMap, but stored over the network)
        IMap<String, String> capitalCities = client.getMap("capitals");

        // 4. Put some data into the grid
        capitalCities.put("France", "Paris");
        capitalCities.put("Japan", "Tokyo");
        capitalCities.put("Canada", "Ottawa");

        // 5. Read the data back
        String capitalOfJapan = capitalCities.get("Japan");
        System.out.println("The capital of Japan is: " + capitalOfJapan);
        System.out.println("Total items in the map: " + capitalCities.size());

        // 6. Shut down gracefully
        client.shutdown();
    }
}
```

### 4. Build and run

From `my-bonsai-app/`:

```bash
mvn clean compile exec:java -Dexec.mainClass="com.example.App"
```

Expected output:

```text
Starting Java Client...
... [Hazelcast Client Logs] ...
Successfully connected to BonsaiGrid!
The capital of Japan is: Tokyo
Total items in the map: 3
```

Congratulations — you've built a Java application talking to a blazingly fast
BonsaiGrid server over the network.

### 5. Next steps

- Restart the Java app: the map persists in the server's memory across client runs.
- Explore Distributed Queues, SQL querying, and Event Listeners — BonsaiGrid supports
  them all.

---

## Part 2 — Multi-Node Cluster (Docker Compose or Local)

### Option A — 3-node cluster with Docker Compose

`docker-compose.yml` starts a minimal 3-node cluster (`bonsai-1`, `bonsai-2`, `bonsai-3` on host ports `5701`, `5702`, `5703`, with `BONSAI_CORES=2` and `BONSAI_QUORUM=2`):

```bash
docker compose up -d
docker compose ps
./target/release/bonsai-cli status --addr 127.0.0.1:5701
./target/release/bonsai-cli set demo k1 v1
./target/release/bonsai-cli get demo k1 --addr 127.0.0.1:5702
```

To also start **Prometheus** (`http://localhost:9090`, scraping all three nodes' `/metrics`) and **Grafana** (`http://localhost:3000`, anonymous Viewer access with the pre-provisioned `BonsaiGrid Overview` dashboard), enable the opt-in `observability` profile:

```bash
docker compose --profile observability up -d
```

Each node also exposes its built-in web dashboard on `http://localhost:5701/ui` (and `:5702/ui`, `:5703/ui`).

Stop the cluster cleanly (`SIGTERM` drains requests, broadcasts `Msg::Leave`, and flushes WAL/snapshots):

```bash
docker compose down
```

### Option B — 3-node multi-core cluster on localhost

When running multiple nodes on the **same host** with `--peers` and `--cores > 1`, give each process a **distinct `--tpc-base-port`** so per-core TPC listeners (`tpc_base_port .. tpc_base_port + cores - 1`) do not collide:

```bash
cargo build --release -p server -p bonsai-cli

./target/release/bonsaigrid \
  --advertise-host 127.0.0.1 --client-port 5701 --member-port 7701 \
  --tpc-base-port 12000 --cores 2 --quorum 2 \
  --peers 127.0.0.1:5701,127.0.0.1:5702,127.0.0.1:5703 &

./target/release/bonsaigrid \
  --advertise-host 127.0.0.1 --client-port 5702 --member-port 7702 \
  --tpc-base-port 12100 --cores 2 --quorum 2 \
  --peers 127.0.0.1:5701,127.0.0.1:5702,127.0.0.1:5703 &

./target/release/bonsaigrid \
  --advertise-host 127.0.0.1 --client-port 5703 --member-port 7703 \
  --tpc-base-port 12200 --cores 2 --quorum 2 \
  --peers 127.0.0.1:5701,127.0.0.1:5702,127.0.0.1:5703 &

./target/release/bonsai-cli status --addr 127.0.0.1:5701
```

(Legacy `BONSAI_MEMBERS=3 BONSAI_MEMBER_INDEX=0|1|2` also continues to work out of the box.)

---

## Part 3 — Benchmark BonsaiGrid

The two-minute version. For the full reference see the
[Benchmarks](README.md#benchmarks) section of the README.

### 1. You need two things

- **Docker** — daemon running (`docker info` works). Everything else (Redis, Memcached,
  Hazelcast, the BonsaiGrid container, the Go loadgen, go-ycsb, memtier) runs in
  containers.
- **Rust / `cargo`** — builds the BonsaiGrid server.

`go` and `node` are **not** required on the host — the Go tools are built inside
containers. `python3` merges results and bakes the dashboards.

### 2. Check your CPU count first ⚠️

The harness pins the server and the load client to **disjoint** CPU sets so the client
can't steal cycles from the server. The defaults assume a **~20-core** machine: server
on cores `0-7`, client on `8-19`. On a smaller box you **must** shrink them, or the two
overlap and the numbers are meaningless:

```bash
# 8-core laptop, for example: 4 cores server, 3 cores client
SERVER_CPUS=0-3 CLIENT_CPUS=4-7 bench/benchmark-all.sh
```

Pick any two non-overlapping ranges that fit your machine; give the client at least as
many cores as the server.

### 3. Run everything, get one page

```bash
bench/benchmark-all.sh
```

This runs all four benchmark suites in sequence and bakes a single self-contained
report at **`bench/deploy/index.html`** — an executive summary plus every benchmark's
charts. It's a long run (~20 min at defaults). To view it:

```bash
python3 -m http.server            # from the repo root
# then open http://localhost:8000/bench/deploy/index.html
```

(Opening the file directly also works — it falls back to the baked-in snapshot.)

Useful knobs:

```bash
SKIP="ycsb openloop" bench/benchmark-all.sh        # run a subset of suites
STAGE_SECS=3 RATES="50000,200000,500000" \
  bench/benchmark-all.sh                            # shorter stages / fewer points
```

### 4. …or run just one suite

Each writes its own `bench/loadgen/*-combined.json` and bakes its own dashboard under
`bench/deploy/`. They all honor `SERVER_CPUS` / `CLIENT_CPUS` / `SERVER_MEM`.

| I want to measure… | Command | Dashboard |
|---|---|---|
| Fair four-backend throughput/latency | `bench/run-all-isolated.sh` | `bench/deploy/dashboard.html` |
| Standard-tool numbers (p99.9, hit/miss, network) | `bench/run-memtier.sh` | `bench/deploy/memtier.html` |
| **Honest capacity** (tail latency under load) | `bench/run-openloop.sh` | `bench/deploy/openloop.html` |
| YCSB workloads A–F | `bench/run-ycsb.sh` | `bench/deploy/ycsb.html` |
| The Rust hot path (no network) | `cargo bench -p store --bench hotpath` | `target/criterion/` |

Just want **one** number? Run `bench/run-openloop.sh` — it reports *usable throughput*
(the highest load that still holds p99 under a 10 ms SLO), which is the capacity that
actually holds in production. The "peak ops/sec" from the other runs sits past that
elbow.

### 5. Where results land

- `bench/loadgen/*-combined.json` — the merged data (checked in).
- `bench/deploy/*.html` — self-contained dashboards; `index.html` is the combined report.
- Re-bake the report from existing data without re-running: `python3 bench/gen_index.py`.

### Troubleshooting

- **"cpu governor = powersave" warning** — for stable latency, set it to `performance`:
  `sudo cpupower frequency-set -g performance` (preflight tries this if it can).
- **"port … is in use"** — a stray server/container from a previous run.
  `bench/preflight.sh` clears `bench_*` containers; kill any leftover
  `target/release/server` process.
- **First run is slow** — it pulls Docker images and builds the server + Go tools once
  (cached afterward under `~/.cache/bonsai-bench`). Needs network.
- **Ctrl-C** — safe; every runner tears down its containers on exit.
