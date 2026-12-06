//! Single-node, opaque-blob in-memory map.
//!
//! A size-classed slab allocator (contiguous, O(1) free list) holds each entry's
//! `key ++ value` bytes; an open-addressing (linear-probing, tombstoned) table
//! holds fixed-size entry records inline. Keys/values stay opaque serialized
//! `Data` blobs, never deserialized. Optional per-entry TTL with lazy expiry.
//!
//! Partitioned into N independently-locked shards (`with_shards`); single-key
//! ops route to one shard, aggregate ops fold over all. The per-shard `Mutex`
//! is the increment-3 realization of per-core ownership.

mod aux;
mod entry;
mod hlc;
pub mod hll;
mod lock;
pub mod mapstore;
mod shard;
mod slab;
#[cfg(test)]
mod tests;

pub use aux::{
    partition_for_name, AUX_FLAKE, AUX_HLL, AUX_LIST, AUX_MULTIMAP, AUX_PNCOUNTER, AUX_QUEUE,
    AUX_RINGBUFFER, AUX_SET,
};
pub use entry::{EvictionPolicy, MapConfig};
pub use hlc::MAX_HLC_DRIFT_MS;

use aux::Ring;
use entry::{shard_of, ShardMapConfig};
use lock::LockState;
use shard::{Inner, MergeSpec, WanPutSpec};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum WanMergePolicy {
    #[default]
    LatestUpdate,
    HigherHits,
    PassThrough,
    PutIfAbsent,
    Discard,
}

impl WanMergePolicy {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "latest_update" | "latestupdate" | "latest-update" => Some(Self::LatestUpdate),
            "higher_hits" | "higherhits" | "higher-hits" => Some(Self::HigherHits),
            "pass_through" | "passthrough" | "pass-through" => Some(Self::PassThrough),
            "put_if_absent" | "putifabsent" | "put-if-absent" => Some(Self::PutIfAbsent),
            "discard" => Some(Self::Discard),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LatestUpdate => "latest_update",
            Self::HigherHits => "higher_hits",
            Self::PassThrough => "pass_through",
            Self::PutIfAbsent => "put_if_absent",
            Self::Discard => "discard",
        }
    }
}

impl std::fmt::Display for WanMergePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug)]
pub enum WanOpRef<'a> {
    Put {
        value: &'a [u8],
        ttl_ms: u64,
        hits: u32,
    },
    Remove,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum GlobalEvictionPolicy {
    #[default]
    None,
    Lru,
    Lfu,
    Reject,
}

impl GlobalEvictionPolicy {
    fn as_u8(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Lru => 1,
            Self::Lfu => 2,
            Self::Reject => 3,
        }
    }

    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Lru,
            2 => Self::Lfu,
            3 => Self::Reject,
            _ => Self::None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryLimitExceeded;

impl std::fmt::Display for MemoryLimitExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Node memory limit exceeded")
    }
}

impl std::error::Error for MemoryLimitExceeded {}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreMemoryStats {
    pub bytes_used: u64,
    pub bytes_limit: u64,
    pub entries_total: u64,
    pub maps_total: u64,
    pub evictions_total: u64,
    pub oom_rejections_total: u64,
    pub hits_total: u64,
    pub misses_total: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LimitMode {
    Enforce,
    EvictOnly,
    Bypass,
}

pub type EntryWithTtl = (String, Vec<u8>, Vec<u8>, u64, u64);
pub type EntryWithTtlAndHits = (String, Vec<u8>, Vec<u8>, u64, u64, u32);
type MultiMapTable = HashMap<String, HashMap<Vec<u8>, Vec<Vec<u8>>>>;

/// Flags governing side effects and conflict resolution on unified write/remove paths.
#[derive(Clone, Copy)]
struct WriteFlags {
    emit_wal: bool,
    emit_wan: bool,
    run_map_store: bool,
    check_lww_stamp: bool,
}

impl WriteFlags {
    const LOCAL: Self = Self {
        emit_wal: true,
        emit_wan: true,
        run_map_store: true,
        check_lww_stamp: false,
    };
    const BACKUP: Self = Self {
        emit_wal: true,
        emit_wan: false,
        run_map_store: false,
        check_lww_stamp: true,
    };
    const WAN: Self = Self {
        emit_wal: true,
        emit_wan: false,
        run_map_store: false,
        check_lww_stamp: true,
    };
    const MIGRATED: Self = Self {
        emit_wal: true,
        emit_wan: false,
        run_map_store: false,
        check_lww_stamp: true,
    };
    const RECOVER: Self = Self {
        emit_wal: false,
        emit_wan: false,
        run_map_store: false,
        check_lww_stamp: true,
    };
    const STAMPED_INSERT: Self = Self {
        emit_wal: false,
        emit_wan: false,
        run_map_store: false,
        check_lww_stamp: false,
    };
}

struct PutOp<'a> {
    map: &'a str,
    key: &'a [u8],
    val: &'a [u8],
    ttl_ms: u64,
    stamp: u64,
    latest_update: bool,
    flags: WriteFlags,
}
/// atomically under the shard lock. `Store(value, ttl_ms)` writes (ttl_ms 0 ==
/// never), `Remove` deletes, `Keep` leaves the entry untouched.
pub enum McAction {
    Store(Vec<u8>, u64),
    Remove,
    Keep,
}

pub struct Store {
    /// HLC-packed update-stamp clock. A stamp is `physical_ms:41 | counter:16 |
    /// member:7`: physical time occupies the high bits so LatestUpdate merges
    /// resolve by *real time*, and `member_id` is only a low-bit tiebreak within
    /// a single millisecond. Monotonic per member even if the wall clock stalls
    /// or steps backward. See [`Store::next_stamp`].
    pub(crate) stamp_seq: std::sync::atomic::AtomicU64,
    /// This member's index (0 for single-node) — the tiebreak bits of a stamp.
    pub(crate) member_id: u64,
    shards: Vec<Mutex<Inner>>,
    // Distributed Queue backing: each queue is single-partition, so the owning
    // member holds it locally. Keyed by queue name.
    pub(crate) queues: Mutex<HashMap<String, VecDeque<Vec<u8>>>>,
    pub(crate) sets: Mutex<HashMap<String, HashSet<Vec<u8>>>>,
    // MultiMap with Set semantics (no duplicate values per key).
    pub(crate) multimaps: Mutex<MultiMapTable>,
    pub(crate) lists: Mutex<HashMap<String, Vec<Vec<u8>>>>,
    // Per-(map,key) reentrant lock with a FIFO waiter queue for blocking lock().
    pub(crate) locks: Mutex<HashMap<(String, Vec<u8>), LockState>>,
    pub(crate) ringbuffers: Mutex<HashMap<String, Ring>>,
    pub(crate) pncounters: Mutex<HashMap<String, i64>>,
    pub(crate) hlls: Mutex<HashMap<String, hll::Hll>>,
    pub(crate) flake: Mutex<HashMap<String, i64>>,
    schemas: std::sync::OnceLock<serialization::schema::SchemaService>,
    map_stores: Mutex<HashMap<String, std::sync::Arc<dyn crate::mapstore::MapStore>>>,
    /// Optional durability sink: when set (after recovery, before serving), each
    /// map mutation emits a WAL record. `None` = no persistence (lock-free check).
    pub(crate) wal_sink: std::sync::OnceLock<std::sync::Arc<dyn WalSink>>,
    pub(crate) wan_sink: std::sync::OnceLock<std::sync::Arc<dyn WalSink>>,
    bytes_used: AtomicU64,
    bytes_limit: AtomicU64,
    has_limit: AtomicBool,
    global_eviction_policy: AtomicU8,
    evictions_total: AtomicU64,
    oom_rejections_total: AtomicU64,
    hits_total: AtomicU64,
    misses_total: AtomicU64,
}

/// Durability seam: the store emits a record for every map mutation, capturing
/// the assigned stamp. Implemented by the server's persistence layer (pushes to
/// the persistence thread); the store crate stays persistence-agnostic.
pub trait WalSink: Send + Sync {
    fn map_put(&self, stamp: u64, ttl_ms: u64, map: &str, key: &[u8], value: &[u8]);
    fn map_put_with_hits(
        &self,
        stamp: u64,
        ttl_ms: u64,
        _hits: u32,
        map: &str,
        key: &[u8],
        value: &[u8],
    ) {
        self.map_put(stamp, ttl_ms, map, key, value);
    }
    fn map_remove(&self, stamp: u64, map: &str, key: &[u8]);
    /// Full post-mutation state of one non-map structure (`kind` = one of the
    /// `AUX_*` constants). Replay installs it via [`Store::install_aux`].
    fn aux_state(&self, stamp: u64, kind: u8, name: &str, state: &[u8]);
    fn map_clear(&self, _stamp: u64, _map: &str) {}
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

impl Store {
    pub fn new() -> Store {
        Self::with_shards(1)
    }

    pub fn with_shards(n: usize) -> Store {
        Self::with_shards_seed(n, 0)
    }

    /// Like `with_shards`, but tag this member's stamps with `member_id` so
    /// writes from different members are ordered deterministically (member id is
    /// the low tiebreak of the HLC stamp — see [`Store::next_stamp`]).
    pub fn with_shards_seed(n: usize, member_id: u64) -> Store {
        assert!(n >= 1);
        Store {
            stamp_seq: std::sync::atomic::AtomicU64::new(0),
            member_id,
            shards: (0..n).map(|_| Mutex::new(Inner::new())).collect(),
            queues: Mutex::new(HashMap::new()),
            sets: Mutex::new(HashMap::new()),
            multimaps: Mutex::new(HashMap::new()),
            lists: Mutex::new(HashMap::new()),
            locks: Mutex::new(HashMap::new()),
            ringbuffers: Mutex::new(HashMap::new()),
            pncounters: Mutex::new(HashMap::new()),
            hlls: Mutex::new(HashMap::new()),
            flake: Mutex::new(HashMap::new()),
            schemas: std::sync::OnceLock::new(),
            map_stores: Mutex::new(HashMap::new()),
            wal_sink: std::sync::OnceLock::new(),
            wan_sink: std::sync::OnceLock::new(),
            bytes_used: AtomicU64::new(0),
            bytes_limit: AtomicU64::new(0),
            has_limit: AtomicBool::new(false),
            global_eviction_policy: AtomicU8::new(GlobalEvictionPolicy::None.as_u8()),
            evictions_total: AtomicU64::new(0),
            oom_rejections_total: AtomicU64::new(0),
            hits_total: AtomicU64::new(0),
            misses_total: AtomicU64::new(0),
        }
    }

    pub fn with_shards_seed_and_limit(
        n: usize,
        member_id: u64,
        max_memory: Option<u64>,
        policy: GlobalEvictionPolicy,
    ) -> Store {
        let s = Self::with_shards_seed(n, member_id);
        s.set_memory_limit(max_memory, policy);
        s
    }

    pub fn set_memory_limit(&self, max_memory: Option<u64>, policy: GlobalEvictionPolicy) {
        match max_memory {
            Some(limit) => {
                self.bytes_limit.store(limit, Ordering::Release);
                self.has_limit.store(true, Ordering::Release);
            }
            None => {
                self.bytes_limit.store(0, Ordering::Release);
                self.has_limit.store(false, Ordering::Release);
            }
        }
        self.global_eviction_policy
            .store(policy.as_u8(), Ordering::Release);
    }

    pub(crate) fn memory_policy(&self) -> (bool, u64, GlobalEvictionPolicy) {
        if !self.has_limit.load(Ordering::Acquire) {
            return (false, 0, GlobalEvictionPolicy::None);
        }
        let limit = self.bytes_limit.load(Ordering::Acquire);
        let policy =
            GlobalEvictionPolicy::from_u8(self.global_eviction_policy.load(Ordering::Acquire));
        (true, limit, policy)
    }

    #[inline]
    pub(crate) fn bytes_used_raw(&self) -> u64 {
        self.bytes_used.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn record_oom_rejection(&self) {
        self.oom_rejections_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn apply_bytes_delta(&self, delta: isize) {
        if delta > 0 {
            self.bytes_used.fetch_add(delta as u64, Ordering::Relaxed);
        } else if delta < 0 {
            let sub = (-delta) as u64;
            let _ = self
                .bytes_used
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(sub))
                });
        }
    }

    #[inline]
    fn sync_shard_after(&self, inner: &Inner, bytes_before: usize, ev_before: u64) {
        if inner.bytes != bytes_before {
            self.apply_bytes_delta(inner.bytes as isize - bytes_before as isize);
        }
        if inner.evictions != ev_before {
            self.evictions_total
                .fetch_add(inner.evictions - ev_before, Ordering::Relaxed);
        }
    }

    fn ensure_capacity_on_shard(
        &self,
        target_idx: usize,
        inner: &mut Inner,
        delta: isize,
        protected_slot: Option<usize>,
        mode: LimitMode,
        schemas: &serialization::schema::SchemaService,
    ) -> Result<(), MemoryLimitExceeded> {
        if delta <= 0 || mode == LimitMode::Bypass {
            return Ok(());
        }
        let (has_limit, limit, policy) = self.memory_policy();
        if !has_limit || policy == GlobalEvictionPolicy::None {
            return Ok(());
        }
        let needed = delta as u64;
        if self
            .bytes_used
            .load(Ordering::Relaxed)
            .saturating_add(needed)
            <= limit
        {
            return Ok(());
        }
        if policy == GlobalEvictionPolicy::Reject {
            if mode == LimitMode::Enforce {
                self.record_oom_rejection();
                return Err(MemoryLimitExceeded);
            }
            return Ok(());
        }
        while self
            .bytes_used
            .load(Ordering::Relaxed)
            .saturating_add(needed)
            > limit
        {
            let b_before = inner.bytes;
            let ev_before = inner.evictions;
            if !inner.evict_global_one(policy, protected_slot, schemas) {
                break;
            }
            self.sync_shard_after(inner, b_before, ev_before);
        }
        for _pass in 0..2 {
            if self
                .bytes_used
                .load(Ordering::Relaxed)
                .saturating_add(needed)
                <= limit
            {
                break;
            }
            let mut made_progress = false;
            for (s_idx, shard) in self.shards.iter().enumerate() {
                if s_idx == target_idx {
                    continue;
                }
                if self
                    .bytes_used
                    .load(Ordering::Relaxed)
                    .saturating_add(needed)
                    <= limit
                {
                    break;
                }
                if let Ok(mut peer) = shard.try_lock() {
                    while self
                        .bytes_used
                        .load(Ordering::Relaxed)
                        .saturating_add(needed)
                        > limit
                    {
                        let b_before = peer.bytes;
                        let ev_before = peer.evictions;
                        if !peer.evict_global_one(policy, None, schemas) {
                            break;
                        }
                        self.sync_shard_after(&peer, b_before, ev_before);
                        made_progress = true;
                    }
                }
            }
            if !made_progress {
                break;
            }
        }
        if mode == LimitMode::Enforce
            && self
                .bytes_used
                .load(Ordering::Relaxed)
                .saturating_add(needed)
                > limit
        {
            self.record_oom_rejection();
            return Err(MemoryLimitExceeded);
        }
        Ok(())
    }

    /// Evict shard map entries when caller holds NO shard or aux mutex.
    pub(crate) fn evict_shards_when_unlocked(&self, needed: u64) -> bool {
        let (has_limit, limit, policy) = self.memory_policy();
        if !has_limit
            || !matches!(
                policy,
                GlobalEvictionPolicy::Lru | GlobalEvictionPolicy::Lfu
            )
        {
            return !has_limit
                || self
                    .bytes_used
                    .load(Ordering::Relaxed)
                    .saturating_add(needed)
                    <= limit;
        }
        let schemas = self.schemas();
        for shard in &self.shards {
            if self
                .bytes_used
                .load(Ordering::Relaxed)
                .saturating_add(needed)
                <= limit
            {
                return true;
            }
            let mut inner = shard.lock().unwrap();
            while self
                .bytes_used
                .load(Ordering::Relaxed)
                .saturating_add(needed)
                > limit
            {
                let b_before = inner.bytes;
                let ev_before = inner.evictions;
                if !inner.evict_global_one(policy, None, schemas) {
                    break;
                }
                self.sync_shard_after(&inner, b_before, ev_before);
            }
        }
        self.bytes_used
            .load(Ordering::Relaxed)
            .saturating_add(needed)
            <= limit
    }

    pub fn map_entry_counts(&self) -> Vec<(String, usize)> {
        let mut counts = BTreeMap::new();
        for s in &self.shards {
            s.lock().unwrap().collect_map_counts(&mut counts);
        }
        counts.into_iter().collect()
    }

    pub fn memory_stats(&self) -> StoreMemoryStats {
        let mut counts = BTreeMap::new();
        let mut entries_total = 0u64;
        for s in &self.shards {
            let inner = s.lock().unwrap();
            entries_total += inner.len as u64;
            inner.collect_map_counts(&mut counts);
        }
        let (has_limit, limit, _) = self.memory_policy();
        StoreMemoryStats {
            bytes_used: self.bytes_used.load(Ordering::Relaxed),
            bytes_limit: if has_limit { limit } else { 0 },
            entries_total,
            maps_total: counts.len() as u64,
            evictions_total: self.evictions_total.load(Ordering::Relaxed),
            oom_rejections_total: self.oom_rejections_total.load(Ordering::Relaxed),
            hits_total: self.hits_total.load(Ordering::Relaxed),
            misses_total: self.misses_total.load(Ordering::Relaxed),
        }
    }

    /// Attach the durability sink (once, after recovery, before serving).
    pub fn set_wal_sink(&self, sink: std::sync::Arc<dyn WalSink>) {
        let _ = self.wal_sink.set(sink);
    }

    /// Attach the WAN capture sink (once, before serving). Local IMap mutations
    /// emit to this *in addition to* the persistence sink; WAN-applied, backup,
    /// and migrated writes do not so cross-cluster replication does not loop.
    pub fn set_wan_sink(&self, sink: std::sync::Arc<dyn WalSink>) {
        let _ = self.wan_sink.set(sink);
    }

    fn emit_map_put(
        &self,
        flags: WriteFlags,
        meta: (u64, u64, u32),
        map: &str,
        key: &[u8],
        val: &[u8],
    ) {
        let (stamp, ttl_ms, hits) = meta;
        if flags.run_map_store {
            if let Some(store) = self.map_stores.lock().unwrap().get(map).cloned() {
                let _ = store.store(key, val);
            }
        }
        // Emit the WAL record AFTER applying to the shard, so a truncation
        // snapshot (which reads the store) can never miss a record whose
        // segment it deletes.
        if flags.emit_wal {
            if let Some(s) = self.wal_sink.get() {
                s.map_put(stamp, ttl_ms, map, key, val);
            }
        }
        if flags.emit_wan {
            if let Some(s) = self.wan_sink.get() {
                s.map_put_with_hits(stamp, ttl_ms, hits, map, key, val);
            }
        }
    }

    fn emit_map_remove(&self, flags: WriteFlags, stamp: u64, map: &str, key: &[u8]) {
        if flags.run_map_store {
            if let Some(store) = self.map_stores.lock().unwrap().get(map).cloned() {
                let _ = store.delete(key);
            }
        }
        if flags.emit_wal {
            if let Some(s) = self.wal_sink.get() {
                s.map_remove(stamp, map, key);
            }
        }
        if flags.emit_wan {
            if let Some(s) = self.wan_sink.get() {
                s.map_remove(stamp, map, key);
            }
        }
    }

    fn put_internal(
        &self,
        op: PutOp<'_>,
        mode: LimitMode,
    ) -> Result<(bool, Option<Vec<u8>>), MemoryLimitExceeded> {
        let schemas = self.schemas();
        let s_idx = shard_of(op.map, op.key, self.shards.len());
        let (applied, old, hits) = {
            let mut inner = self.shards[s_idx].lock().unwrap();
            if op.flags.check_lww_stamp {
                let b_before = inner.bytes;
                let ev_before = inner.evictions;
                let (applied, old) = inner.put_merge_ttl(
                    op.map,
                    op.key,
                    op.val,
                    MergeSpec {
                        ttl_ms: op.ttl_ms,
                        stamp: op.stamp,
                        latest_update: op.latest_update,
                    },
                    schemas,
                );
                self.sync_shard_after(&inner, b_before, ev_before);
                (applied, old, 1)
            } else {
                if mode != LimitMode::Bypass {
                    let (has_limit, _, policy) = self.memory_policy();
                    if has_limit && policy != GlobalEvictionPolicy::None {
                        let b_before = inner.bytes;
                        let ev_before = inner.evictions;
                        let (delta, protected_slot) =
                            inner.estimate_put_delta(op.map, op.key, op.val.len(), schemas);
                        self.sync_shard_after(&inner, b_before, ev_before);
                        self.ensure_capacity_on_shard(
                            s_idx,
                            &mut inner,
                            delta,
                            protected_slot,
                            mode,
                            schemas,
                        )?;
                    }
                }
                let b_before = inner.bytes;
                let ev_before = inner.evictions;
                let (old, hits) = inner.put_with_hits(
                    op.map,
                    op.key,
                    op.val,
                    (op.ttl_ms, op.stamp, None),
                    schemas,
                );
                self.sync_shard_after(&inner, b_before, ev_before);
                (true, old, hits)
            }
        };
        if applied {
            self.emit_map_put(
                op.flags,
                (op.stamp, op.ttl_ms, hits),
                op.map,
                op.key,
                op.val,
            );
        }
        Ok((applied, old))
    }

    fn remove_internal(
        &self,
        map: &str,
        key: &[u8],
        stamp: u64,
        flags: WriteFlags,
    ) -> (bool, Option<Vec<u8>>) {
        let schemas = self.schemas();
        let (applied, old) = {
            let mut inner = self.shard(map, key).lock().unwrap();
            let b_before = inner.bytes;
            let ev_before = inner.evictions;
            let res = inner.remove_merge(map, key, stamp, flags.check_lww_stamp, schemas);
            self.sync_shard_after(&inner, b_before, ev_before);
            res
        };
        if applied {
            self.emit_map_remove(flags, stamp, map, key);
        }
        (applied, old)
    }

    fn clear_internal(&self, map: &str, stamp: u64, flags: WriteFlags) {
        for s in &self.shards {
            let mut inner = s.lock().unwrap();
            let b_before = inner.bytes;
            let ev_before = inner.evictions;
            inner.clear(map, stamp);
            self.sync_shard_after(&inner, b_before, ev_before);
        }
        if flags.emit_wal {
            if let Some(s) = self.wal_sink.get() {
                s.map_clear(stamp, map);
            }
        }
        if flags.emit_wan {
            if let Some(s) = self.wan_sink.get() {
                s.map_clear(stamp, map);
            }
        }
    }

    fn execute_on_key_internal<F, R>(
        &self,
        map: &str,
        key: &[u8],
        flags: WriteFlags,
        mode: LimitMode,
        f: F,
    ) -> Result<R, MemoryLimitExceeded>
    where
        F: FnOnce(Option<&[u8]>) -> (McAction, R),
    {
        let stamp = self.next_stamp();
        let schemas = self.schemas();
        enum PendingEmit {
            Put(Vec<u8>, u64, u32),
            Remove,
            None,
        }
        let s_idx = shard_of(map, key, self.shards.len());
        let (pending, r) = {
            let mut inner = self.shards[s_idx].lock().unwrap();
            let b_before = inner.bytes;
            let ev_before = inner.evictions;
            let cur = inner.get(map, key, schemas);
            self.sync_shard_after(&inner, b_before, ev_before);
            let (action, r) = f(cur.as_deref());
            let pending = match action {
                McAction::Store(val, ttl_ms) => {
                    if mode != LimitMode::Bypass {
                        let (has_limit, _, policy) = self.memory_policy();
                        if has_limit && policy != GlobalEvictionPolicy::None {
                            let b_before = inner.bytes;
                            let ev_before = inner.evictions;
                            let (delta, protected_slot) =
                                inner.estimate_put_delta(map, key, val.len(), schemas);
                            self.sync_shard_after(&inner, b_before, ev_before);
                            self.ensure_capacity_on_shard(
                                s_idx,
                                &mut inner,
                                delta,
                                protected_slot,
                                mode,
                                schemas,
                            )?;
                        }
                    }
                    let b_before = inner.bytes;
                    let ev_before = inner.evictions;
                    let (_, hits) =
                        inner.put_with_hits(map, key, &val, (ttl_ms, stamp, None), schemas);
                    self.sync_shard_after(&inner, b_before, ev_before);
                    PendingEmit::Put(val, ttl_ms, hits)
                }
                McAction::Remove => {
                    let b_before = inner.bytes;
                    let ev_before = inner.evictions;
                    inner.remove_merge(map, key, stamp, false, schemas);
                    self.sync_shard_after(&inner, b_before, ev_before);
                    PendingEmit::Remove
                }
                McAction::Keep => PendingEmit::None,
            };
            (pending, r)
        };
        match pending {
            PendingEmit::Put(val, ttl_ms, hits) => {
                self.emit_map_put(flags, (stamp, ttl_ms, hits), map, key, &val);
            }
            PendingEmit::Remove => {
                self.emit_map_remove(flags, stamp, map, key);
            }
            PendingEmit::None => {}
        }
        Ok(r)
    }

    /// Apply an inbound WAN record with the HLC merge, WITHOUT re-publishing it to
    /// the WAN sink (loop prevention) or `map_stores`. It still emits to the
    /// persistence sink so a WAN-applied write survives restart.
    pub fn apply_wan(
        &self,
        op_is_put: bool,
        map: &str,
        key: &[u8],
        value: &[u8],
        ttl_ms: u64,
        stamp: u64,
    ) {
        let op = if op_is_put {
            WanOpRef::Put {
                value,
                ttl_ms,
                hits: 1,
            }
        } else {
            WanOpRef::Remove
        };
        self.apply_wan_with_policy(map, key, stamp, op, WanMergePolicy::LatestUpdate);
    }

    /// Apply an inbound WAN record under the configured [`WanMergePolicy`],
    /// WITHOUT re-publishing to `wan_sink` or `map_stores`.
    pub fn apply_wan_with_policy(
        &self,
        map: &str,
        key: &[u8],
        stamp: u64,
        op: WanOpRef<'_>,
        policy: WanMergePolicy,
    ) {
        if policy == WanMergePolicy::Discard {
            return;
        }
        self.observe_stamp(stamp);
        let schemas = self.schemas();
        match op {
            WanOpRef::Put {
                value,
                ttl_ms,
                hits,
            } => {
                let applied = {
                    let mut inner = self.shard(map, key).lock().unwrap();
                    let b_before = inner.bytes;
                    let ev_before = inner.evictions;
                    let (applied, _) = inner.put_wan_with_policy(
                        map,
                        key,
                        value,
                        WanPutSpec {
                            ttl_ms,
                            stamp,
                            hits,
                            policy,
                        },
                        schemas,
                    );
                    self.sync_shard_after(&inner, b_before, ev_before);
                    applied
                };
                if applied {
                    self.emit_map_put(WriteFlags::WAN, (stamp, ttl_ms, hits), map, key, value);
                }
            }
            WanOpRef::Remove => {
                let applied = {
                    let mut inner = self.shard(map, key).lock().unwrap();
                    let b_before = inner.bytes;
                    let ev_before = inner.evictions;
                    let (applied, _) =
                        inner.remove_wan_with_policy(map, key, stamp, policy, schemas);
                    self.sync_shard_after(&inner, b_before, ev_before);
                    applied
                };
                if applied {
                    self.emit_map_remove(WriteFlags::WAN, stamp, map, key);
                }
            }
        }
    }

    /// Refresh TTL in-place on an existing live entry without cloning or WAL/WAN/MapStore emission.
    pub fn touch_ttl(&self, map: &str, key: &[u8], ttl_ms: u64) {
        let _ = self.update_ttl_if_present(map, key, ttl_ms);
    }

    /// Update TTL in-place on an existing live entry if present and not expired,
    /// without cloning or emitting WAL/WAN/MapStore records.
    pub fn update_ttl_if_present(&self, map: &str, key: &[u8], ttl_ms: u64) -> bool {
        let schemas = self.schemas();
        let mut inner = self.shard(map, key).lock().unwrap();
        let b_before = inner.bytes;
        let ev_before = inner.evictions;
        let updated = inner.update_ttl_if_present(map, key, ttl_ms, schemas);
        self.sync_shard_after(&inner, b_before, ev_before);
        updated
    }

    /// Insert an entry only if absent and not blocked by a WAL/clear tombstone,
    /// without re-emitting to WAL, WAN, or `map_stores` (used for startup `loadAll`).
    pub fn insert_if_absent_not_tombstoned(
        &self,
        map: &str,
        key: Vec<u8>,
        val: Vec<u8>,
        ttl_ms: u64,
        stamp: u64,
    ) -> bool {
        let schemas = self.schemas();
        let mut inner = self.shard(map, &key).lock().unwrap();
        let b_before = inner.bytes;
        let ev_before = inner.evictions;
        let inserted =
            inner.insert_if_absent_not_tombstoned(map, &key, &val, ttl_ms, stamp, schemas);
        self.sync_shard_after(&inner, b_before, ev_before);
        inserted
    }

    /// Apply an inbound WAN map clear without re-publishing to WAN.
    pub fn apply_wan_clear(&self, map: &str, stamp: u64) {
        self.observe_stamp(stamp);
        self.clear_internal(map, stamp, WriteFlags::WAN);
    }

    /// Apply an inbound backup replication record with HLC merge, persisting to
    /// local WAL without re-emitting to `wan_sink` or `map_stores`.
    pub fn apply_backup(
        &self,
        op_is_put: bool,
        map: &str,
        key: &[u8],
        value: &[u8],
        ttl_ms: u64,
        stamp: u64,
    ) {
        self.observe_stamp(stamp);
        if op_is_put {
            let _ = self.put_internal(
                PutOp {
                    map,
                    key,
                    val: value,
                    ttl_ms,
                    stamp,
                    latest_update: true,
                    flags: WriteFlags::BACKUP,
                },
                LimitMode::Bypass,
            );
        } else {
            self.remove_internal(map, key, stamp, WriteFlags::BACKUP);
        }
    }

    /// Apply a migrated partition entry, preserving its TTL and HLC stamp,
    /// without re-emitting to `wan_sink` or `map_stores`.
    pub fn apply_migrated(
        &self,
        map: &str,
        key: &[u8],
        val: &[u8],
        ttl_ms: u64,
        stamp: u64,
        latest_update: bool,
    ) {
        self.observe_stamp(stamp);
        let _ = self.put_internal(
            PutOp {
                map,
                key,
                val,
                ttl_ms,
                stamp,
                latest_update,
                flags: WriteFlags::MIGRATED,
            },
            LimitMode::Bypass,
        );
    }

    /// Replay a persisted PUT record during recovery (no WAL/WAN/MapStore side effects).
    pub fn recover_put(&self, map: &str, key: &[u8], val: &[u8], ttl_ms: u64, stamp: u64) {
        self.observe_stamp(stamp);
        let _ = self.put_internal(
            PutOp {
                map,
                key,
                val,
                ttl_ms,
                stamp,
                latest_update: true,
                flags: WriteFlags::RECOVER,
            },
            LimitMode::Bypass,
        );
    }

    /// Replay a persisted REMOVE record during recovery with LWW tombstone check
    /// (no WAL/WAN/MapStore side effects).
    pub fn recover_remove(&self, map: &str, key: &[u8], stamp: u64) -> bool {
        self.observe_stamp(stamp);
        self.remove_internal(map, key, stamp, WriteFlags::RECOVER).0
    }

    /// Replay a persisted CLEAR record during recovery (no WAL/WAN/MapStore side effects).
    pub fn recover_clear(&self, map: &str, stamp: u64) {
        self.observe_stamp(stamp);
        self.clear_internal(map, stamp, WriteFlags::RECOVER);
    }

    pub fn set_schemas(&self, schemas: serialization::schema::SchemaService) {
        let _ = self.schemas.set(schemas);
    }

    pub fn configure_map_store(
        &self,
        map: &str,
        store: std::sync::Arc<dyn crate::mapstore::MapStore>,
    ) {
        self.map_stores
            .lock()
            .unwrap()
            .insert(map.to_string(), store);
    }

    pub fn schemas(&self) -> &serialization::schema::SchemaService {
        self.schemas
            .get_or_init(serialization::schema::SchemaService::new)
    }

    pub fn add_index(&self, map: &str, config: query::index::IndexConfig) {
        let schemas = self.schemas();
        for s in &self.shards {
            let mut inner = s.lock().unwrap();
            let b_before = inner.bytes;
            let ev_before = inner.evictions;
            inner.add_index(map, config.clone(), schemas);
            self.sync_shard_after(&inner, b_before, ev_before);
        }
    }

    fn shard(&self, map: &str, key: &[u8]) -> &Mutex<Inner> {
        &self.shards[shard_of(map, key, self.shards.len())]
    }

    pub fn put(&self, map: &str, key: Vec<u8>, val: Vec<u8>) -> Option<Vec<u8>> {
        self.put_ttl(map, key, val, 0)
    }

    pub fn try_put(
        &self,
        map: &str,
        key: Vec<u8>,
        val: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, MemoryLimitExceeded> {
        self.try_put_ttl(map, key, val, 0)
    }

    /// Put with TTL in milliseconds (0 == no expiry).
    pub fn put_ttl(&self, map: &str, key: Vec<u8>, val: Vec<u8>, ttl_ms: u64) -> Option<Vec<u8>> {
        let stamp = self.next_stamp();
        self.put_internal(
            PutOp {
                map,
                key: &key,
                val: &val,
                ttl_ms,
                stamp,
                latest_update: false,
                flags: WriteFlags::LOCAL,
            },
            LimitMode::EvictOnly,
        )
        .expect("evict-only put cannot reject")
        .1
    }

    /// Fallible put with TTL in milliseconds (0 == no expiry).
    pub fn try_put_ttl(
        &self,
        map: &str,
        key: Vec<u8>,
        val: Vec<u8>,
        ttl_ms: u64,
    ) -> Result<Option<Vec<u8>>, MemoryLimitExceeded> {
        let stamp = self.next_stamp();
        Ok(self
            .put_internal(
                PutOp {
                    map,
                    key: &key,
                    val: &val,
                    ttl_ms,
                    stamp,
                    latest_update: false,
                    flags: WriteFlags::LOCAL,
                },
                LimitMode::Enforce,
            )?
            .1)
    }

    /// Configure per-map eviction and idle expiry. `config.max_size` is a
    /// cluster-node-wide budget distributed across shards (`max_size / shards`
    /// plus remainder).
    pub fn set_config(&self, map: &str, config: MapConfig) {
        let n = self.shards.len();
        let base = config.max_size / n;
        let rem = config.max_size % n;
        for (idx, shard) in self.shards.iter().enumerate() {
            let shard_max = if config.max_size == 0 {
                None
            } else {
                Some(base + usize::from(idx < rem))
            };
            let mut inner = shard.lock().unwrap();
            inner.configs.insert(
                map.to_string(),
                ShardMapConfig {
                    max_size: shard_max,
                    eviction_policy: config.eviction_policy,
                    max_idle_ms: config.max_idle_ms,
                },
            );
        }
    }

    /// Read node-wide unsharded `MapConfig` by summing `shard_max` across all shards.
    pub fn get_config(&self, map: &str) -> MapConfig {
        let mut total_max = 0usize;
        let mut policy = EvictionPolicy::None;
        let mut max_idle_ms = 0u64;
        let mut found = false;
        for shard in &self.shards {
            let inner = shard.lock().unwrap();
            if let Some(cfg) = inner.configs.get(map) {
                total_max = total_max.saturating_add(cfg.max_size.unwrap_or(0));
                if !found {
                    policy = cfg.eviction_policy;
                    max_idle_ms = cfg.max_idle_ms;
                    found = true;
                }
            }
        }
        MapConfig {
            max_size: total_max,
            eviction_policy: policy,
            max_idle_ms,
        }
    }

    /// Put with an explicit stamp (used when installing entries with a known
    /// stamp without WAL/WAN/MapStore re-emission).
    pub fn put_stamped(
        &self,
        map: &str,
        key: Vec<u8>,
        val: Vec<u8>,
        ttl_ms: u64,
        stamp: u64,
    ) -> Option<Vec<u8>> {
        self.put_internal(
            PutOp {
                map,
                key: &key,
                val: &val,
                ttl_ms,
                stamp,
                latest_update: false,
                flags: WriteFlags::STAMPED_INSERT,
            },
            LimitMode::Bypass,
        )
        .expect("bypass put cannot reject")
        .1
    }

    /// Merge an inbound entry under the given policy (`latest_update` keeps the
    /// higher stamp; otherwise PutIfAbsent keeps any existing entry). Does not
    /// re-emit to `wan_sink` or `map_stores`.
    pub fn put_merge(
        &self,
        map: &str,
        key: &[u8],
        val: &[u8],
        ttl_ms: u64,
        stamp: u64,
        latest_update: bool,
    ) {
        // HLC receive: observing a peer's stamp advances our clock (whether or
        // not this particular entry wins the merge).
        self.observe_stamp(stamp);
        let _ = self.put_internal(
            PutOp {
                map,
                key,
                val,
                ttl_ms,
                stamp,
                latest_update,
                flags: WriteFlags::MIGRATED,
            },
            LimitMode::Bypass,
        );
    }

    /// LWW-checked remove for replication/recovery.
    pub fn remove_merge(&self, map: &str, key: &[u8], stamp: u64) -> Option<Vec<u8>> {
        self.observe_stamp(stamp);
        self.remove_internal(map, key, stamp, WriteFlags::MIGRATED)
            .1
    }

    /// Every live entry across all maps as `(map, key, value, stamp)` — the source
    /// side of a partition migration filters this by partition.
    pub fn all_entries_stamped(&self) -> Vec<(String, Vec<u8>, Vec<u8>, u64)> {
        let mut out = Vec::new();
        for s in &self.shards {
            s.lock().unwrap().collect_all_stamped(&mut out);
        }
        out
    }

    /// Every live entry across all maps as `(map, key, value, ttl_ms, stamp)`
    /// preserving remaining TTLs for migration and snapshots.
    pub fn all_entries_with_ttl(&self) -> Vec<EntryWithTtl> {
        let mut out = Vec::new();
        for s in &self.shards {
            s.lock().unwrap().collect_all_with_ttl(&mut out);
        }
        out
    }

    /// Every live entry across all maps as `(map, key, value, ttl_ms, stamp, hits)`.
    pub fn all_entries_with_ttl_and_hits(&self) -> Vec<EntryWithTtlAndHits> {
        let mut out = Vec::new();
        for s in &self.shards {
            s.lock().unwrap().collect_all_with_ttl_and_hits(&mut out);
        }
        out
    }

    pub fn get(&self, map: &str, key: &[u8]) -> Option<Vec<u8>> {
        let schemas = self.schemas();
        let val = {
            let mut inner = self.shard(map, key).lock().unwrap();
            let b_before = inner.bytes;
            let ev_before = inner.evictions;
            let v = inner.get(map, key, schemas);
            self.sync_shard_after(&inner, b_before, ev_before);
            v
        };
        if val.is_some() {
            self.hits_total.fetch_add(1, Ordering::Relaxed);
            return val;
        }
        if let Some(store) = self.map_stores.lock().unwrap().get(map).cloned() {
            if let Ok(Some(loaded_val)) = store.load(key) {
                let stamp = self.next_stamp();
                let s_idx = shard_of(map, key, self.shards.len());
                let mut inner = self.shards[s_idx].lock().unwrap();
                let can_cache = {
                    let (has_limit, _, policy) = self.memory_policy();
                    if has_limit && policy != GlobalEvictionPolicy::None {
                        let b_before = inner.bytes;
                        let ev_before = inner.evictions;
                        let (delta, protected_slot) =
                            inner.estimate_put_delta(map, key, loaded_val.len(), schemas);
                        self.sync_shard_after(&inner, b_before, ev_before);
                        self.ensure_capacity_on_shard(
                            s_idx,
                            &mut inner,
                            delta,
                            protected_slot,
                            LimitMode::Enforce,
                            schemas,
                        )
                        .is_ok()
                    } else {
                        true
                    }
                };
                if can_cache {
                    let b_before = inner.bytes;
                    let ev_before = inner.evictions;
                    inner.put(map, key, &loaded_val, 0, stamp, schemas);
                    self.sync_shard_after(&inner, b_before, ev_before);
                }
                drop(inner);
                self.hits_total.fetch_add(1, Ordering::Relaxed);
                return Some(loaded_val);
            }
        }
        self.misses_total.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Zero-copy read: runs `f` with the value slice (or None) while holding the
    /// shard lock, so the value is never copied into an intermediate `Vec`.
    pub fn get_with<R>(&self, map: &str, key: &[u8], f: impl FnOnce(Option<&[u8]>) -> R) -> R {
        let schemas = self.schemas();
        let mut inner = self.shard(map, key).lock().unwrap();
        let b_before = inner.bytes;
        let found = inner.find(map, key, schemas);
        if inner.bytes != b_before {
            self.apply_bytes_delta(inner.bytes as isize - b_before as isize);
        }
        match found {
            Some(i) => {
                self.hits_total.fetch_add(1, Ordering::Relaxed);
                let e = inner.table[i];
                let total = e.key_len as usize + e.val_len as usize;
                let val = &inner.slab.get(e.handle, total)[e.key_len as usize..];
                f(Some(val))
            }
            None => {
                drop(inner);
                if let Some(store) = self.map_stores.lock().unwrap().get(map).cloned() {
                    if let Ok(Some(loaded_val)) = store.load(key) {
                        let stamp = self.next_stamp();
                        let s_idx = shard_of(map, key, self.shards.len());
                        let mut inner = self.shards[s_idx].lock().unwrap();
                        let can_cache = {
                            let (has_limit, _, policy) = self.memory_policy();
                            if has_limit && policy != GlobalEvictionPolicy::None {
                                let b_before = inner.bytes;
                                let ev_before = inner.evictions;
                                let (delta, protected_slot) =
                                    inner.estimate_put_delta(map, key, loaded_val.len(), schemas);
                                self.sync_shard_after(&inner, b_before, ev_before);
                                self.ensure_capacity_on_shard(
                                    s_idx,
                                    &mut inner,
                                    delta,
                                    protected_slot,
                                    LimitMode::Enforce,
                                    schemas,
                                )
                                .is_ok()
                            } else {
                                true
                            }
                        };
                        if can_cache {
                            let b_before = inner.bytes;
                            let ev_before = inner.evictions;
                            inner.put(map, key, &loaded_val, 0, stamp, schemas);
                            self.sync_shard_after(&inner, b_before, ev_before);
                        }
                        drop(inner);
                        self.hits_total.fetch_add(1, Ordering::Relaxed);
                        return f(Some(&loaded_val));
                    }
                }
                self.misses_total.fetch_add(1, Ordering::Relaxed);
                f(None)
            }
        }
    }

    pub fn query(
        &self,
        map: &str,
        predicate: &query::Predicate,
        schemas: &serialization::schema::SchemaService,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        match predicate {
            query::Predicate::Paging {
                inner,
                page,
                page_size,
                iteration_type: _,
            } => {
                if *page < 0 || *page_size <= 0 {
                    return Vec::new();
                }
                let mut matched = if let Some(inner_pred) = inner {
                    self.query(map, inner_pred, schemas)
                } else {
                    self.entries(map)
                };

                matched.sort_by(|a, b| a.0.cmp(&b.0));

                let ps = *page_size as usize;
                let start = (*page as usize).saturating_mul(ps).min(matched.len());
                let end = start.saturating_add(ps).min(matched.len());
                matched[start..end].to_vec()
            }
            query::Predicate::Partition {
                partition_id,
                target,
            } => {
                let results = self.query(map, target, schemas);
                results
                    .into_iter()
                    .filter(|(k, _)| serialization::partition_id(k, 271) == *partition_id)
                    .collect()
            }
            other => {
                let mut out = Vec::new();
                for s in &self.shards {
                    let mut inner = s.lock().unwrap();
                    let b_before = inner.bytes;
                    let ev_before = inner.evictions;
                    inner.query(map, other, schemas, &mut out);
                    self.sync_shard_after(&inner, b_before, ev_before);
                }
                out
            }
        }
    }

    pub fn remove(&self, map: &str, key: &[u8]) -> Option<Vec<u8>> {
        let stamp = self.next_stamp();
        self.remove_internal(map, key, stamp, WriteFlags::LOCAL).1
    }

    /// Insert only if absent; returns the existing value if present.
    pub fn put_if_absent(
        &self,
        map: &str,
        key: Vec<u8>,
        val: Vec<u8>,
        ttl_ms: u64,
    ) -> Option<Vec<u8>> {
        self.execute_on_key_internal(map, &key, WriteFlags::LOCAL, LimitMode::EvictOnly, |cur| {
            match cur {
                Some(existing) => (McAction::Keep, Some(existing.to_vec())),
                None => (McAction::Store(val, ttl_ms), None),
            }
        })
        .expect("evict-only put_if_absent cannot reject")
    }

    /// Fallible insert only if absent; returns the existing value if present.
    pub fn try_put_if_absent(
        &self,
        map: &str,
        key: Vec<u8>,
        val: Vec<u8>,
        ttl_ms: u64,
    ) -> Result<Option<Vec<u8>>, MemoryLimitExceeded> {
        self.try_execute_on_key(map, &key, |cur| match cur {
            Some(existing) => (McAction::Keep, Some(existing.to_vec())),
            None => (McAction::Store(val, ttl_ms), None),
        })
    }

    fn replace_internal(
        &self,
        map: &str,
        key: Vec<u8>,
        val: Vec<u8>,
        mode: LimitMode,
    ) -> Result<Option<Vec<u8>>, MemoryLimitExceeded> {
        let stamp = self.next_stamp();
        let schemas = self.schemas();
        let s_idx = shard_of(map, &key, self.shards.len());
        let res = {
            let mut inner = self.shards[s_idx].lock().unwrap();
            if mode != LimitMode::Bypass {
                let (has_limit, _, policy) = self.memory_policy();
                if has_limit && policy != GlobalEvictionPolicy::None {
                    let b_before = inner.bytes;
                    let ev_before = inner.evictions;
                    let Some((delta, slot)) =
                        inner.estimate_replace_delta(map, &key, val.len(), schemas)
                    else {
                        self.sync_shard_after(&inner, b_before, ev_before);
                        return Ok(None);
                    };
                    self.sync_shard_after(&inner, b_before, ev_before);
                    self.ensure_capacity_on_shard(
                        s_idx,
                        &mut inner,
                        delta,
                        Some(slot),
                        mode,
                        schemas,
                    )?;
                }
            }
            let b_before = inner.bytes;
            let ev_before = inner.evictions;
            let out = inner.replace(map, &key, &val, stamp, schemas);
            self.sync_shard_after(&inner, b_before, ev_before);
            out
        };
        if let Some((old, ttl_ms, hits)) = res {
            self.emit_map_put(WriteFlags::LOCAL, (stamp, ttl_ms, hits), map, &key, &val);
            Ok(Some(old))
        } else {
            Ok(None)
        }
    }

    /// Replace only if present; returns the old value, or None if absent.
    pub fn replace(&self, map: &str, key: Vec<u8>, val: Vec<u8>) -> Option<Vec<u8>> {
        self.replace_internal(map, key, val, LimitMode::EvictOnly)
            .expect("evict-only replace cannot reject")
    }

    /// Fallible replace only if present; returns the old value, or None if absent.
    pub fn try_replace(
        &self,
        map: &str,
        key: Vec<u8>,
        val: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, MemoryLimitExceeded> {
        self.replace_internal(map, key, val, LimitMode::Enforce)
    }

    pub fn contains_key(&self, map: &str, key: &[u8]) -> bool {
        let schemas = self.schemas();
        let mut inner = self.shard(map, key).lock().unwrap();
        let b_before = inner.bytes;
        let ev_before = inner.evictions;
        let has = inner.contains_key(map, key, schemas);
        self.sync_shard_after(&inner, b_before, ev_before);
        has
    }

    pub fn size(&self, map: &str) -> usize {
        self.shards
            .iter()
            .map(|s| s.lock().unwrap().size(map))
            .sum()
    }

    pub fn is_empty(&self, map: &str) -> bool {
        self.size(map) == 0
    }

    pub fn clear(&self, map: &str) {
        self.clear_internal(map, self.next_stamp(), WriteFlags::LOCAL);
    }

    /// Atomic read-modify-write on one key: locks the key's shard once, reads the
    /// current live value (expired entries read as `None`), runs `f`, and applies
    /// its `McAction` under the same lock, emitting WAL/WAN/MapStore as needed.
    pub fn execute_on_key<F, R>(&self, map: &str, key: &[u8], f: F) -> R
    where
        F: FnOnce(Option<&[u8]>) -> (McAction, R),
    {
        self.execute_on_key_internal(map, key, WriteFlags::LOCAL, LimitMode::EvictOnly, f)
            .expect("evict-only execute_on_key cannot reject")
    }

    /// Fallible atomic read-modify-write on one key.
    pub fn try_execute_on_key<F, R>(
        &self,
        map: &str,
        key: &[u8],
        f: F,
    ) -> Result<R, MemoryLimitExceeded>
    where
        F: FnOnce(Option<&[u8]>) -> (McAction, R),
    {
        self.execute_on_key_internal(map, key, WriteFlags::LOCAL, LimitMode::Enforce, f)
    }

    /// Atomic read-modify-write for memcached conditional/RMW ops.
    pub fn mc_update<F, R>(&self, map: &str, key: &[u8], f: F) -> R
    where
        F: FnOnce(Option<&[u8]>) -> (McAction, R),
    {
        self.execute_on_key(map, key, f)
    }

    /// Fallible atomic read-modify-write for memcached conditional/RMW ops.
    pub fn try_mc_update<F, R>(&self, map: &str, key: &[u8], f: F) -> Result<R, MemoryLimitExceeded>
    where
        F: FnOnce(Option<&[u8]>) -> (McAction, R),
    {
        self.try_execute_on_key(map, key, f)
    }

    pub fn contains_value(&self, map: &str, val: &[u8]) -> bool {
        self.shards
            .iter()
            .any(|s| s.lock().unwrap().contains_value(map, val))
    }

    /// All live (key, value) pairs for a map, across shards.
    pub fn entries(&self, map: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        for s in &self.shards {
            s.lock().unwrap().collect_entries(map, &mut out);
        }
        out
    }

    /// Bulk get: returns the present (key, value) pairs for the requested keys.
    pub fn get_all(&self, map: &str, keys: &[Vec<u8>]) -> Vec<(Vec<u8>, Vec<u8>)> {
        keys.iter()
            .filter_map(|k| self.get(map, k).map(|v| (k.clone(), v)))
            .collect()
    }

    /// Bulk put.
    pub fn put_all(&self, map: &str, entries: Vec<(Vec<u8>, Vec<u8>)>) {
        for (k, v) in entries {
            self.put(map, k, v);
        }
    }

    #[cfg(test)]
    pub(crate) fn recompute_total_bytes(&self) -> u64 {
        let mut shard_bytes = 0u64;
        for s in &self.shards {
            let inner = s.lock().unwrap();
            let recomputed = inner.recompute_bytes();
            assert_eq!(inner.bytes, recomputed, "shard inner.bytes drifted");
            shard_bytes += recomputed as u64;
        }
        shard_bytes + self.recompute_aux_and_lock_bytes() as u64
    }
}
