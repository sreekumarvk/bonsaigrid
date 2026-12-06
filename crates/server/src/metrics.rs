//! Lock-free operational metrics registry, exposed over HTTP (`/metrics`) and
//! backing `/ui/api/status`.
//!
//! Hot-path methods (`inc_request`, `record_op`, `op_kind_for_msg`) use atomic
//! counters/buckets only and perform zero heap allocations.

use persistence::Durability;
use security::optable::*;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

const HIST_BOUND_COUNT: usize = 13;
const HIST_BUCKET_COUNT: usize = HIST_BOUND_COUNT + 1;

/// Explicit histogram upper bounds in nanoseconds, matching:
/// `[50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 1_000_000]` us.
const HIST_BOUNDS_NS: [u128; HIST_BOUND_COUNT] = [
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    1_000_000_000,
];

const HIST_LE_LABELS: [&str; HIST_BOUND_COUNT] = [
    "0.00005", "0.0001", "0.00025", "0.0005", "0.001", "0.0025", "0.005", "0.01", "0.025", "0.05",
    "0.1", "0.25", "1",
];

struct AtomicHistogram {
    buckets: [AtomicU64; HIST_BUCKET_COUNT],
    sum_ns: AtomicU64,
    count: AtomicU64,
}

impl Default for AtomicHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl AtomicHistogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_ns: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    #[inline]
    fn record(&self, elapsed: Duration) {
        let ns = elapsed.as_nanos();
        let idx = HIST_BOUNDS_NS.partition_point(|&bound| ns > bound);
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        let ns_u64 = u64::try_from(ns).unwrap_or(u64::MAX);
        self.sum_ns.fetch_add(ns_u64, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> ([u64; HIST_BUCKET_COUNT], u64, u64) {
        let mut cumulative = [0u64; HIST_BUCKET_COUNT];
        let mut running = 0u64;
        for (i, slot) in cumulative.iter_mut().enumerate() {
            running = running.saturating_add(self.buckets[i].load(Ordering::Relaxed));
            *slot = running;
        }
        let sum_ns = self.sum_ns.load(Ordering::Relaxed);
        let count = self.count.load(Ordering::Relaxed);
        (cumulative, sum_ns, count)
    }
}

/// Operation family labels exported by `bonsaigrid_op_requests_total` and
/// `bonsaigrid_op_duration_seconds`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(usize)]
pub enum OpKind {
    MapGet = 0,
    MapPut = 1,
    MapRemove = 2,
    MapOther = 3,
    Sql = 4,
    Memcache = 5,
    Resp = 6,
    Cp = 7,
    Other = 8,
}

impl OpKind {
    pub const ALL: [OpKind; 9] = [
        OpKind::MapGet,
        OpKind::MapPut,
        OpKind::MapRemove,
        OpKind::MapOther,
        OpKind::Sql,
        OpKind::Memcache,
        OpKind::Resp,
        OpKind::Cp,
        OpKind::Other,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            OpKind::MapGet => "map_get",
            OpKind::MapPut => "map_put",
            OpKind::MapRemove => "map_remove",
            OpKind::MapOther => "map_other",
            OpKind::Sql => "sql",
            OpKind::Memcache => "memcache",
            OpKind::Resp => "resp",
            OpKind::Cp => "cp",
            OpKind::Other => "other",
        }
    }
}

/// Classify a framed Hazelcast binary protocol message without allocating.
/// Reads `msg_type` at byte offset `6` (after 4-byte frame length + 2-byte flags).
#[inline]
pub fn op_kind_for_msg(msg_bytes: &[u8]) -> OpKind {
    if msg_bytes.len() < 10 {
        return OpKind::Other;
    }
    let msg_type = i32::from_le_bytes([msg_bytes[6], msg_bytes[7], msg_bytes[8], msg_bytes[9]]);
    let service = msg_type >> 16;
    match service {
        SVC_MAP => match msg_type {
            OP_MAP_GET => OpKind::MapGet,
            OP_MAP_PUT
            | OP_MAP_SET
            | OP_MAP_PUT_IF_ABSENT
            | OP_MAP_REPLACE
            | OP_MAP_PUT_ALL
            | OP_MAP_EXECUTE_ON_KEY => OpKind::MapPut,
            OP_MAP_REMOVE | OP_MAP_DELETE | OP_MAP_CLEAR => OpKind::MapRemove,
            _ => OpKind::MapOther,
        },
        SVC_SQL => OpKind::Sql,
        SVC_FENCED_LOCK | SVC_ATOMIC_LONG | SVC_ATOMIC_REF | SVC_COUNT_DOWN_LATCH
        | SVC_SEMAPHORE | SVC_CP_SESSION | SVC_CP_MAP => OpKind::Cp,
        _ => OpKind::Other,
    }
}

/// Store memory and hit/eviction snapshot read on scrape via [`Metrics::attach_store_reader`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreMemorySnapshot {
    pub bytes_used: u64,
    pub bytes_limit: u64,
    pub entries_total: u64,
    pub maps_total: u64,
    pub evictions_total: u64,
    pub oom_rejections_total: u64,
    pub hits_total: u64,
    pub misses_total: u64,
}

/// Connection/reactor counters snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConnectionsSnapshot {
    pub active: u64,
    pub accepted_total: u64,
    pub closed_total: u64,
}

/// Persistence subsystem snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PersistenceSnapshot {
    pub mode: Durability,
    pub wal_records_written: u64,
    pub wal_records_dropped: u64,
    pub fsync_total: u64,
    pub snapshots_total: u64,
    pub snapshot_errors_total: u64,
}

impl Default for PersistenceSnapshot {
    fn default() -> Self {
        Self {
            mode: Durability::None,
            wal_records_written: 0,
            wal_records_dropped: 0,
            fsync_total: 0,
            snapshots_total: 0,
            snapshot_errors_total: 0,
        }
    }
}

/// Per-group Raft/CP metrics snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CpGroupMetric {
    pub group: String,
    pub term: u64,
    pub role: &'static str,
    pub is_leader: bool,
    pub commit_index: u64,
    pub last_applied: u64,
}

/// WAN replication metrics snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WanSnapshot {
    pub queued_records: u64,
    pub queued_bytes: u64,
    pub shipped_batches_total: u64,
    pub errors_total: u64,
    pub bytes_raw: u64,
    pub bytes_compressed: u64,
    pub target_ack_lag: Vec<(String, u64)>,
}

type StoreReaderFn = Box<dyn Fn() -> StoreMemorySnapshot + Send + Sync>;

pub struct Metrics {
    requests: AtomicU64,
    op_counts: [AtomicU64; 9],
    op_histograms: [AtomicHistogram; 9],
    store_reader: OnceLock<StoreReaderFn>,
    connections_active: AtomicU64,
    connections_accepted_total: AtomicU64,
    connections_closed_total: AtomicU64,
    persistence_mode: AtomicU8,
    persistence_wal_written: AtomicU64,
    persistence_wal_dropped: AtomicU64,
    persistence_fsync_total: AtomicU64,
    persistence_fsync_hist: AtomicHistogram,
    persistence_snapshots_total: AtomicU64,
    persistence_snapshot_errors_total: AtomicU64,
    cp_groups: Mutex<Vec<CpGroupMetric>>,
    wan_queued_records: AtomicU64,
    wan_queued_bytes: AtomicU64,
    wan_shipped_batches_total: AtomicU64,
    wan_errors_total: AtomicU64,
    wan_bytes_raw: AtomicU64,
    wan_bytes_compressed: AtomicU64,
    wan_target_lag: Mutex<Vec<(String, u64)>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Metrics {
        Metrics {
            requests: AtomicU64::new(0),
            op_counts: std::array::from_fn(|_| AtomicU64::new(0)),
            op_histograms: std::array::from_fn(|_| AtomicHistogram::new()),
            store_reader: OnceLock::new(),
            connections_active: AtomicU64::new(0),
            connections_accepted_total: AtomicU64::new(0),
            connections_closed_total: AtomicU64::new(0),
            persistence_mode: AtomicU8::new(0),
            persistence_wal_written: AtomicU64::new(0),
            persistence_wal_dropped: AtomicU64::new(0),
            persistence_fsync_total: AtomicU64::new(0),
            persistence_fsync_hist: AtomicHistogram::new(),
            persistence_snapshots_total: AtomicU64::new(0),
            persistence_snapshot_errors_total: AtomicU64::new(0),
            cp_groups: Mutex::new(Vec::new()),
            wan_queued_records: AtomicU64::new(0),
            wan_queued_bytes: AtomicU64::new(0),
            wan_shipped_batches_total: AtomicU64::new(0),
            wan_errors_total: AtomicU64::new(0),
            wan_bytes_raw: AtomicU64::new(0),
            wan_bytes_compressed: AtomicU64::new(0),
            wan_target_lag: Mutex::new(Vec::new()),
        }
    }

    pub fn inc_request(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn requests(&self) -> u64 {
        self.requests.load(Ordering::Relaxed)
    }

    /// Attach a decoupled store memory reader called during `/metrics` and `/ui/api/status`.
    pub fn attach_store_reader(
        &self,
        reader: impl Fn() -> StoreMemorySnapshot + Send + Sync + 'static,
    ) {
        if self.store_reader.set(Box::new(reader)).is_ok() {
            crate::logging::log_trace!("server::metrics", "Attached store memory reader");
        }
    }

    pub fn store_snapshot(&self) -> StoreMemorySnapshot {
        match self.store_reader.get() {
            Some(reader) => reader(),
            None => StoreMemorySnapshot::default(),
        }
    }

    /// Record one completed operation in the lock-free counter and latency histogram.
    #[inline]
    pub fn record_op(&self, kind: OpKind, elapsed: Duration) {
        let idx = kind as usize;
        self.op_counts[idx].fetch_add(1, Ordering::Relaxed);
        self.op_histograms[idx].record(elapsed);
    }

    #[inline]
    pub fn conn_accepted(&self) {
        self.connections_accepted_total
            .fetch_add(1, Ordering::Relaxed);
        self.connections_active.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn conn_closed(&self) {
        self.connections_closed_total
            .fetch_add(1, Ordering::Relaxed);
        let _ = self
            .connections_active
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(1))
            });
    }

    pub fn connections_snapshot(&self) -> ConnectionsSnapshot {
        ConnectionsSnapshot {
            active: self.connections_active.load(Ordering::Relaxed),
            accepted_total: self.connections_accepted_total.load(Ordering::Relaxed),
            closed_total: self.connections_closed_total.load(Ordering::Relaxed),
        }
    }

    pub fn set_persistence_mode(&self, mode: Durability) {
        let code = match mode {
            Durability::None => 0,
            Durability::Async => 1,
            Durability::Sync => 2,
        };
        self.persistence_mode.store(code, Ordering::Relaxed);
    }

    pub fn record_wal_written(&self, n: u64) {
        self.persistence_wal_written.fetch_add(n, Ordering::Relaxed);
    }

    pub fn record_wal_dropped(&self, n: u64) {
        self.persistence_wal_dropped.fetch_add(n, Ordering::Relaxed);
    }

    pub fn record_fsync(&self, elapsed: Duration) {
        self.persistence_fsync_total.fetch_add(1, Ordering::Relaxed);
        self.persistence_fsync_hist.record(elapsed);
    }

    pub fn record_snapshot(&self, ok: bool) {
        if ok {
            self.persistence_snapshots_total
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.persistence_snapshot_errors_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn persistence_snapshot(&self) -> PersistenceSnapshot {
        let mode = match self.persistence_mode.load(Ordering::Relaxed) {
            1 => Durability::Async,
            2 => Durability::Sync,
            _ => Durability::None,
        };
        PersistenceSnapshot {
            mode,
            wal_records_written: self.persistence_wal_written.load(Ordering::Relaxed),
            wal_records_dropped: self.persistence_wal_dropped.load(Ordering::Relaxed),
            fsync_total: self.persistence_fsync_total.load(Ordering::Relaxed),
            snapshots_total: self.persistence_snapshots_total.load(Ordering::Relaxed),
            snapshot_errors_total: self
                .persistence_snapshot_errors_total
                .load(Ordering::Relaxed),
        }
    }

    pub fn update_cp(&self, snapshot: Vec<CpGroupMetric>) {
        let mut guard = self.cp_groups.lock().unwrap_or_else(|e| e.into_inner());
        *guard = snapshot;
    }

    pub fn cp_snapshot(&self) -> Vec<CpGroupMetric> {
        self.cp_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn update_wan(
        &self,
        queued_records: u64,
        queued_bytes: u64,
        target_lag: Vec<(String, u64)>,
    ) {
        self.wan_queued_records
            .store(queued_records, Ordering::Relaxed);
        self.wan_queued_bytes.store(queued_bytes, Ordering::Relaxed);
        let mut guard = self
            .wan_target_lag
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = target_lag;
    }

    pub fn inc_wan_shipped_batches(&self) {
        self.wan_shipped_batches_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_wan_errors(&self) {
        self.wan_errors_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_wan_bytes(&self, raw: u64, compressed: u64) {
        self.wan_bytes_raw.fetch_add(raw, Ordering::Relaxed);
        self.wan_bytes_compressed
            .fetch_add(compressed, Ordering::Relaxed);
    }

    pub fn wan_snapshot(&self) -> WanSnapshot {
        let target_ack_lag = self
            .wan_target_lag
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        WanSnapshot {
            queued_records: self.wan_queued_records.load(Ordering::Relaxed),
            queued_bytes: self.wan_queued_bytes.load(Ordering::Relaxed),
            shipped_batches_total: self.wan_shipped_batches_total.load(Ordering::Relaxed),
            errors_total: self.wan_errors_total.load(Ordering::Relaxed),
            bytes_raw: self.wan_bytes_raw.load(Ordering::Relaxed),
            bytes_compressed: self.wan_bytes_compressed.load(Ordering::Relaxed),
            target_ack_lag,
        }
    }

    /// Prometheus text exposition for `GET /metrics`.
    pub fn prometheus(&self, cluster_size: usize) -> String {
        let mut out = String::with_capacity(4096);

        // 1. Legacy compatibility metrics
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_requests_total Total client requests dispatched.\n\
             # TYPE bonsaigrid_requests_total counter\n\
             bonsaigrid_requests_total {}\n\
             # HELP bonsaigrid_cluster_size Number of cluster members.\n\
             # TYPE bonsaigrid_cluster_size gauge\n\
             bonsaigrid_cluster_size {}",
            self.requests(),
            cluster_size
        );

        // 2. Operations
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_op_requests_total Total operations recorded per operation family.\n\
             # TYPE bonsaigrid_op_requests_total counter"
        );
        for kind in OpKind::ALL {
            let count = self.op_counts[kind as usize].load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "bonsaigrid_op_requests_total{{op=\"{}\"}} {count}",
                kind.as_str()
            );
        }

        let _ = writeln!(
            out,
            "# HELP bonsaigrid_op_duration_seconds Operation latency distribution in seconds.\n\
             # TYPE bonsaigrid_op_duration_seconds histogram"
        );
        for kind in OpKind::ALL {
            let (buckets, sum_ns, count) = self.op_histograms[kind as usize].snapshot();
            let op_label = kind.as_str();
            for (i, le) in HIST_LE_LABELS.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "bonsaigrid_op_duration_seconds_bucket{{op=\"{op_label}\",le=\"{le}\"}} {}",
                    buckets[i]
                );
            }
            let _ = writeln!(
                out,
                "bonsaigrid_op_duration_seconds_bucket{{op=\"{op_label}\",le=\"+Inf\"}} {}",
                buckets[HIST_BOUND_COUNT]
            );
            let sum_secs = (sum_ns as f64) / 1_000_000_000.0;
            let _ = writeln!(
                out,
                "bonsaigrid_op_duration_seconds_sum{{op=\"{op_label}\"}} {sum_secs}"
            );
            let _ = writeln!(
                out,
                "bonsaigrid_op_duration_seconds_count{{op=\"{op_label}\"}} {count}"
            );
        }

        // 3. Store & slab memory
        let store = self.store_snapshot();
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_store_bytes_used Approximate store and slab memory usage in bytes.\n\
             # TYPE bonsaigrid_store_bytes_used gauge\n\
             bonsaigrid_store_bytes_used {}\n\
             # HELP bonsaigrid_store_bytes_limit Configured global memory cap in bytes (0 when unlimited).\n\
             # TYPE bonsaigrid_store_bytes_limit gauge\n\
             bonsaigrid_store_bytes_limit {}\n\
             # HELP bonsaigrid_store_entries_total Current live entries across all maps.\n\
             # TYPE bonsaigrid_store_entries_total gauge\n\
             bonsaigrid_store_entries_total {}\n\
             # HELP bonsaigrid_store_maps_total Number of live user maps.\n\
             # TYPE bonsaigrid_store_maps_total gauge\n\
             bonsaigrid_store_maps_total {}\n\
             # HELP bonsaigrid_store_evictions_total Total entries evicted due to memory limits.\n\
             # TYPE bonsaigrid_store_evictions_total counter\n\
             bonsaigrid_store_evictions_total {}\n\
             # HELP bonsaigrid_store_oom_rejections_total Total write requests rejected due to memory limit.\n\
             # TYPE bonsaigrid_store_oom_rejections_total counter\n\
             bonsaigrid_store_oom_rejections_total {}\n\
             # HELP bonsaigrid_store_hits_total Total map lookup hits.\n\
             # TYPE bonsaigrid_store_hits_total counter\n\
             bonsaigrid_store_hits_total {}\n\
             # HELP bonsaigrid_store_misses_total Total map lookup misses.\n\
             # TYPE bonsaigrid_store_misses_total counter\n\
             bonsaigrid_store_misses_total {}",
            store.bytes_used,
            store.bytes_limit,
            store.entries_total,
            store.maps_total,
            store.evictions_total,
            store.oom_rejections_total,
            store.hits_total,
            store.misses_total
        );

        // 4. Connections / reactor
        let conns = self.connections_snapshot();
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_connections_active Currently open client connections.\n\
             # TYPE bonsaigrid_connections_active gauge\n\
             bonsaigrid_connections_active {}\n\
             # HELP bonsaigrid_connections_accepted_total Total accepted client connections.\n\
             # TYPE bonsaigrid_connections_accepted_total counter\n\
             bonsaigrid_connections_accepted_total {}\n\
             # HELP bonsaigrid_connections_closed_total Total closed client connections.\n\
             # TYPE bonsaigrid_connections_closed_total counter\n\
             bonsaigrid_connections_closed_total {}",
            conns.active, conns.accepted_total, conns.closed_total
        );

        // 5. Persistence
        let persist = self.persistence_snapshot();
        let (fsync_buckets, fsync_sum_ns, fsync_count) = self.persistence_fsync_hist.snapshot();
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_persistence_wal_records_written_total Total WAL records persisted.\n\
             # TYPE bonsaigrid_persistence_wal_records_written_total counter\n\
             bonsaigrid_persistence_wal_records_written_total {}\n\
             # HELP bonsaigrid_persistence_wal_records_dropped_total Total WAL records dropped due to queue overflow.\n\
             # TYPE bonsaigrid_persistence_wal_records_dropped_total counter\n\
             bonsaigrid_persistence_wal_records_dropped_total {}\n\
             # HELP bonsaigrid_persistence_fsync_total Total WAL fsync operations completed.\n\
             # TYPE bonsaigrid_persistence_fsync_total counter\n\
             bonsaigrid_persistence_fsync_total {}\n\
             # HELP bonsaigrid_persistence_fsync_duration_seconds WAL fsync latency distribution in seconds.\n\
             # TYPE bonsaigrid_persistence_fsync_duration_seconds histogram",
            persist.wal_records_written,
            persist.wal_records_dropped,
            persist.fsync_total
        );
        for (i, le) in HIST_LE_LABELS.iter().enumerate() {
            let _ = writeln!(
                out,
                "bonsaigrid_persistence_fsync_duration_seconds_bucket{{le=\"{le}\"}} {}",
                fsync_buckets[i]
            );
        }
        let fsync_sum_secs = (fsync_sum_ns as f64) / 1_000_000_000.0;
        let _ = writeln!(
            out,
            "bonsaigrid_persistence_fsync_duration_seconds_bucket{{le=\"+Inf\"}} {}\n\
             bonsaigrid_persistence_fsync_duration_seconds_sum {fsync_sum_secs}\n\
             bonsaigrid_persistence_fsync_duration_seconds_count {fsync_count}\n\
             # HELP bonsaigrid_persistence_snapshots_total Total completed persistence snapshots.\n\
             # TYPE bonsaigrid_persistence_snapshots_total counter\n\
             bonsaigrid_persistence_snapshots_total {}\n\
             # HELP bonsaigrid_persistence_snapshot_errors_total Total failed persistence snapshots.\n\
             # TYPE bonsaigrid_persistence_snapshot_errors_total counter\n\
             bonsaigrid_persistence_snapshot_errors_total {}",
            fsync_buckets[HIST_BOUND_COUNT],
            persist.snapshots_total,
            persist.snapshot_errors_total
        );

        // 6. Raft / CP
        let cp = self.cp_snapshot();
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_cp_groups Number of active CP Raft groups.\n\
             # TYPE bonsaigrid_cp_groups gauge\n\
             bonsaigrid_cp_groups {}",
            cp.len()
        );
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_cp_term Current Raft term per CP group.\n\
             # TYPE bonsaigrid_cp_term gauge"
        );
        for g in &cp {
            let escaped = escape_prom_label(&g.group);
            let _ = writeln!(out, "bonsaigrid_cp_term{{group=\"{escaped}\"}} {}", g.term);
        }
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_cp_is_leader Whether this node is Raft leader for the CP group (1 or 0).\n\
             # TYPE bonsaigrid_cp_is_leader gauge"
        );
        for g in &cp {
            let escaped = escape_prom_label(&g.group);
            let leader = u8::from(g.is_leader);
            let _ = writeln!(
                out,
                "bonsaigrid_cp_is_leader{{group=\"{escaped}\"}} {leader}"
            );
        }
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_cp_commit_index Highest committed Raft log index per CP group.\n\
             # TYPE bonsaigrid_cp_commit_index gauge"
        );
        for g in &cp {
            let escaped = escape_prom_label(&g.group);
            let _ = writeln!(
                out,
                "bonsaigrid_cp_commit_index{{group=\"{escaped}\"}} {}",
                g.commit_index
            );
        }
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_cp_last_applied Highest applied Raft log index per CP group.\n\
             # TYPE bonsaigrid_cp_last_applied gauge"
        );
        for g in &cp {
            let escaped = escape_prom_label(&g.group);
            let _ = writeln!(
                out,
                "bonsaigrid_cp_last_applied{{group=\"{escaped}\"}} {}",
                g.last_applied
            );
        }

        // 7. WAN
        let wan = self.wan_snapshot();
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_wan_queued_records Currently queued outbound WAN records.\n\
             # TYPE bonsaigrid_wan_queued_records gauge\n\
             bonsaigrid_wan_queued_records {}\n\
             # HELP bonsaigrid_wan_queued_bytes Currently queued outbound WAN bytes.\n\
             # TYPE bonsaigrid_wan_queued_bytes gauge\n\
             bonsaigrid_wan_queued_bytes {}\n\
             # HELP bonsaigrid_wan_shipped_batches_total Total WAN batches shipped.\n\
             # TYPE bonsaigrid_wan_shipped_batches_total counter\n\
             bonsaigrid_wan_shipped_batches_total {}\n\
             # HELP bonsaigrid_wan_ack_lag_records Unacknowledged outbound WAN record lag per target.\n\
             # TYPE bonsaigrid_wan_ack_lag_records gauge",
            wan.queued_records, wan.queued_bytes, wan.shipped_batches_total
        );
        for (target, lag) in &wan.target_ack_lag {
            let escaped = escape_prom_label(target);
            let _ = writeln!(
                out,
                "bonsaigrid_wan_ack_lag_records{{target=\"{escaped}\"}} {lag}"
            );
        }
        let _ = writeln!(
            out,
            "# HELP bonsaigrid_wan_errors_total Total WAN replication errors.\n\
             # TYPE bonsaigrid_wan_errors_total counter\n\
             bonsaigrid_wan_errors_total {}\n\
             # HELP bonsaigrid_wan_bytes_raw Total uncompressed WAN payload bytes shipped.\n\
             # TYPE bonsaigrid_wan_bytes_raw counter\n\
             bonsaigrid_wan_bytes_raw {}\n\
             # HELP bonsaigrid_wan_bytes_compressed Total compressed wire WAN bytes shipped.\n\
             # TYPE bonsaigrid_wan_bytes_compressed counter\n\
             bonsaigrid_wan_bytes_compressed {}",
            wan.errors_total, wan.bytes_raw, wan.bytes_compressed
        );

        out
    }
}

fn escape_prom_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use protocol::fixed::write_i32_le;
    use protocol::frame::{write_message, Frame, UNFRAGMENTED};

    fn fake_msg(msg_type: i32) -> Vec<u8> {
        let mut c = vec![0u8; 16];
        write_i32_le(&mut c, 0, msg_type);
        write_message(&[Frame {
            flags: UNFRAGMENTED,
            content: c,
        }])
    }

    #[test]
    fn op_kind_for_msg_classifies_binary_opcodes_without_allocating() {
        assert_eq!(op_kind_for_msg(&fake_msg(OP_MAP_GET)), OpKind::MapGet);
        assert_eq!(op_kind_for_msg(&fake_msg(OP_MAP_PUT)), OpKind::MapPut);
        assert_eq!(op_kind_for_msg(&fake_msg(OP_MAP_SET)), OpKind::MapPut);
        assert_eq!(op_kind_for_msg(&fake_msg(OP_MAP_REMOVE)), OpKind::MapRemove);
        assert_eq!(op_kind_for_msg(&fake_msg(OP_MAP_CLEAR)), OpKind::MapRemove);
        assert_eq!(op_kind_for_msg(&fake_msg(OP_MAP_SIZE)), OpKind::MapOther);
        assert_eq!(op_kind_for_msg(&fake_msg(OP_SQL_EXECUTE)), OpKind::Sql);
        assert_eq!(op_kind_for_msg(&fake_msg(OP_CPMAP_GET)), OpKind::Cp);
        assert_eq!(op_kind_for_msg(&fake_msg(OP_FENCED_LOCK_LOCK)), OpKind::Cp);
        assert_eq!(
            op_kind_for_msg(&fake_msg(OP_CLIENT_AUTHENTICATION)),
            OpKind::Other
        );
        assert_eq!(op_kind_for_msg(&[1, 2, 3]), OpKind::Other);
    }

    #[test]
    fn histogram_buckets_accumulate_boundary_durations_accurately() {
        let m = Metrics::new();
        m.record_op(OpKind::MapGet, Duration::from_micros(50)); // le=0.00005
        m.record_op(OpKind::MapGet, Duration::from_nanos(50_001)); // le=0.0001
        m.record_op(OpKind::MapGet, Duration::from_millis(500)); // le=1
        m.record_op(OpKind::MapGet, Duration::from_secs(2)); // +Inf

        let (buckets, sum_ns, count) = m.op_histograms[OpKind::MapGet as usize].snapshot();
        assert_eq!(count, 4);
        assert_eq!(sum_ns, 50_000 + 50_001 + 500_000_000 + 2_000_000_000);
        assert_eq!(buckets[0], 1); // 0.00005
        assert_eq!(buckets[1], 2); // 0.0001
        assert_eq!(buckets[12], 3); // 1
        assert_eq!(buckets[13], 4); // +Inf
    }

    #[test]
    fn prometheus_exposition_renders_all_subsystems_and_store_reader() {
        let m = Metrics::new();
        m.inc_request();
        m.inc_request();
        m.record_op(OpKind::MapGet, Duration::from_micros(40));
        m.record_op(OpKind::Resp, Duration::from_micros(150));

        m.attach_store_reader(|| StoreMemorySnapshot {
            bytes_used: 4096,
            bytes_limit: 8192,
            entries_total: 12,
            maps_total: 2,
            evictions_total: 3,
            oom_rejections_total: 1,
            hits_total: 99,
            misses_total: 5,
        });

        m.conn_accepted();
        m.conn_accepted();
        m.conn_closed();

        m.set_persistence_mode(Durability::Sync);
        m.record_wal_written(10);
        m.record_wal_dropped(1);
        m.record_fsync(Duration::from_micros(300));
        m.record_snapshot(true);
        m.record_snapshot(false);

        m.update_cp(vec![CpGroupMetric {
            group: "default".into(),
            term: 7,
            role: "LEADER",
            is_leader: true,
            commit_index: 42,
            last_applied: 41,
        }]);

        m.update_wan(15, 2048, vec![("dr-1:7801".into(), 3)]);
        m.inc_wan_shipped_batches();
        m.inc_wan_errors();
        m.record_wan_bytes(4096, 1024);

        let text = m.prometheus(3);

        for expected in [
            "bonsaigrid_requests_total 2\n",
            "bonsaigrid_cluster_size 3\n",
            "bonsaigrid_op_requests_total{op=\"map_get\"} 1\n",
            "bonsaigrid_op_requests_total{op=\"resp\"} 1\n",
            "bonsaigrid_op_duration_seconds_bucket{op=\"map_get\",le=\"0.00005\"} 1\n",
            "bonsaigrid_op_duration_seconds_bucket{op=\"map_get\",le=\"+Inf\"} 1\n",
            "bonsaigrid_op_duration_seconds_count{op=\"map_get\"} 1\n",
            "bonsaigrid_store_bytes_used 4096\n",
            "bonsaigrid_store_bytes_limit 8192\n",
            "bonsaigrid_store_entries_total 12\n",
            "bonsaigrid_store_maps_total 2\n",
            "bonsaigrid_store_evictions_total 3\n",
            "bonsaigrid_store_oom_rejections_total 1\n",
            "bonsaigrid_store_hits_total 99\n",
            "bonsaigrid_store_misses_total 5\n",
            "bonsaigrid_connections_active 1\n",
            "bonsaigrid_connections_accepted_total 2\n",
            "bonsaigrid_connections_closed_total 1\n",
            "bonsaigrid_persistence_wal_records_written_total 10\n",
            "bonsaigrid_persistence_wal_records_dropped_total 1\n",
            "bonsaigrid_persistence_fsync_total 1\n",
            "bonsaigrid_persistence_fsync_duration_seconds_bucket{le=\"0.0005\"} 1\n",
            "bonsaigrid_persistence_fsync_duration_seconds_count 1\n",
            "bonsaigrid_persistence_snapshots_total 1\n",
            "bonsaigrid_persistence_snapshot_errors_total 1\n",
            "bonsaigrid_cp_groups 1\n",
            "bonsaigrid_cp_term{group=\"default\"} 7\n",
            "bonsaigrid_cp_is_leader{group=\"default\"} 1\n",
            "bonsaigrid_cp_commit_index{group=\"default\"} 42\n",
            "bonsaigrid_cp_last_applied{group=\"default\"} 41\n",
            "bonsaigrid_wan_queued_records 15\n",
            "bonsaigrid_wan_queued_bytes 2048\n",
            "bonsaigrid_wan_shipped_batches_total 1\n",
            "bonsaigrid_wan_ack_lag_records{target=\"dr-1:7801\"} 3\n",
            "bonsaigrid_wan_errors_total 1\n",
            "bonsaigrid_wan_bytes_raw 4096\n",
            "bonsaigrid_wan_bytes_compressed 1024\n",
        ] {
            assert!(
                text.contains(expected),
                "missing {expected:?} in prometheus output:\n{text}"
            );
        }

        let ps = m.persistence_snapshot();
        assert_eq!(ps.mode, Durability::Sync);
        assert_eq!(ps.wal_records_written, 10);
        assert_eq!(ps.wal_records_dropped, 1);

        let cs = m.connections_snapshot();
        assert_eq!(
            cs,
            ConnectionsSnapshot {
                active: 1,
                accepted_total: 2,
                closed_total: 1
            }
        );

        let ws = m.wan_snapshot();
        assert_eq!(ws.queued_records, 15);
        assert_eq!(ws.shipped_batches_total, 1);
        assert_eq!(ws.errors_total, 1);
        assert_eq!(ws.bytes_raw, 4096);
        assert_eq!(ws.bytes_compressed, 1024);
        assert_eq!(ws.target_ack_lag, vec![("dr-1:7801".into(), 3)]);
    }

    #[test]
    fn conn_closed_saturates_at_zero() {
        let m = Metrics::new();
        m.conn_closed();
        let cs = m.connections_snapshot();
        assert_eq!(cs.active, 0);
        assert_eq!(cs.closed_total, 1);
    }
}
