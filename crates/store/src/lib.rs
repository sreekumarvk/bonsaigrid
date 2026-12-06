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
use shard::{Inner, MergeSpec};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;

pub type EntryWithTtl = (String, Vec<u8>, Vec<u8>, u64, u64);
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
}

/// Durability seam: the store emits a record for every map mutation, capturing
/// the assigned stamp. Implemented by the server's persistence layer (pushes to
/// the persistence thread); the store crate stays persistence-agnostic.
pub trait WalSink: Send + Sync {
    fn map_put(&self, stamp: u64, ttl_ms: u64, map: &str, key: &[u8], value: &[u8]);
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
        stamp: u64,
        ttl_ms: u64,
        map: &str,
        key: &[u8],
        val: &[u8],
    ) {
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
                s.map_put(stamp, ttl_ms, map, key, val);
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

    fn put_internal(&self, op: PutOp<'_>) -> (bool, Option<Vec<u8>>) {
        let schemas = self.schemas();
        let (applied, old) = {
            let mut inner = self.shard(op.map, op.key).lock().unwrap();
            if op.flags.check_lww_stamp {
                inner.put_merge_ttl(
                    op.map,
                    op.key,
                    op.val,
                    MergeSpec {
                        ttl_ms: op.ttl_ms,
                        stamp: op.stamp,
                        latest_update: op.latest_update,
                    },
                    schemas,
                )
            } else {
                (
                    true,
                    inner.put(op.map, op.key, op.val, op.ttl_ms, op.stamp, schemas),
                )
            }
        };
        if applied {
            self.emit_map_put(op.flags, op.stamp, op.ttl_ms, op.map, op.key, op.val);
        }
        (applied, old)
    }

    fn remove_internal(
        &self,
        map: &str,
        key: &[u8],
        stamp: u64,
        flags: WriteFlags,
    ) -> (bool, Option<Vec<u8>>) {
        let schemas = self.schemas();
        let (applied, old) = self.shard(map, key).lock().unwrap().remove_merge(
            map,
            key,
            stamp,
            flags.check_lww_stamp,
            schemas,
        );
        if applied {
            self.emit_map_remove(flags, stamp, map, key);
        }
        (applied, old)
    }

    fn clear_internal(&self, map: &str, stamp: u64, flags: WriteFlags) {
        for s in &self.shards {
            s.lock().unwrap().clear(map, stamp);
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

    fn execute_on_key_internal<F, R>(&self, map: &str, key: &[u8], flags: WriteFlags, f: F) -> R
    where
        F: FnOnce(Option<&[u8]>) -> (McAction, R),
    {
        let stamp = self.next_stamp();
        let schemas = self.schemas();
        enum PendingEmit {
            Put(Vec<u8>, u64),
            Remove,
            None,
        }
        let (pending, r) = {
            let mut inner = self.shard(map, key).lock().unwrap();
            let cur = inner.get(map, key, schemas);
            let (action, r) = f(cur.as_deref());
            let pending = match action {
                McAction::Store(val, ttl_ms) => {
                    inner.put(map, key, &val, ttl_ms, stamp, schemas);
                    PendingEmit::Put(val, ttl_ms)
                }
                McAction::Remove => {
                    inner.remove_merge(map, key, stamp, false, schemas);
                    PendingEmit::Remove
                }
                McAction::Keep => PendingEmit::None,
            };
            (pending, r)
        };
        match pending {
            PendingEmit::Put(val, ttl_ms) => {
                self.emit_map_put(flags, stamp, ttl_ms, map, key, &val);
            }
            PendingEmit::Remove => {
                self.emit_map_remove(flags, stamp, map, key);
            }
            PendingEmit::None => {}
        }
        r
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
        self.observe_stamp(stamp);
        if op_is_put {
            self.put_internal(PutOp {
                map,
                key,
                val: value,
                ttl_ms,
                stamp,
                latest_update: true,
                flags: WriteFlags::WAN,
            });
        } else {
            self.remove_internal(map, key, stamp, WriteFlags::WAN);
        }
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
            self.put_internal(PutOp {
                map,
                key,
                val: value,
                ttl_ms,
                stamp,
                latest_update: true,
                flags: WriteFlags::BACKUP,
            });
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
        self.put_internal(PutOp {
            map,
            key,
            val,
            ttl_ms,
            stamp,
            latest_update,
            flags: WriteFlags::MIGRATED,
        });
    }

    /// Replay a persisted PUT record during recovery (no WAL/WAN/MapStore side effects).
    pub fn recover_put(&self, map: &str, key: &[u8], val: &[u8], ttl_ms: u64, stamp: u64) {
        self.observe_stamp(stamp);
        self.put_internal(PutOp {
            map,
            key,
            val,
            ttl_ms,
            stamp,
            latest_update: true,
            flags: WriteFlags::RECOVER,
        });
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
        for s in &self.shards {
            s.lock()
                .unwrap()
                .add_index(map, config.clone(), self.schemas());
        }
    }

    fn shard(&self, map: &str, key: &[u8]) -> &Mutex<Inner> {
        &self.shards[shard_of(map, key, self.shards.len())]
    }

    pub fn put(&self, map: &str, key: Vec<u8>, val: Vec<u8>) -> Option<Vec<u8>> {
        self.put_ttl(map, key, val, 0)
    }

    /// Put with TTL in milliseconds (0 == no expiry).
    pub fn put_ttl(&self, map: &str, key: Vec<u8>, val: Vec<u8>, ttl_ms: u64) -> Option<Vec<u8>> {
        let stamp = self.next_stamp();
        self.put_internal(PutOp {
            map,
            key: &key,
            val: &val,
            ttl_ms,
            stamp,
            latest_update: false,
            flags: WriteFlags::LOCAL,
        })
        .1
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
        self.put_internal(PutOp {
            map,
            key: &key,
            val: &val,
            ttl_ms,
            stamp,
            latest_update: false,
            flags: WriteFlags::STAMPED_INSERT,
        })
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
        self.put_internal(PutOp {
            map,
            key,
            val,
            ttl_ms,
            stamp,
            latest_update,
            flags: WriteFlags::MIGRATED,
        });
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

    pub fn get(&self, map: &str, key: &[u8]) -> Option<Vec<u8>> {
        let schemas = self.schemas();
        let val = self.shard(map, key).lock().unwrap().get(map, key, schemas);
        if val.is_none() {
            if let Some(store) = self.map_stores.lock().unwrap().get(map).cloned() {
                if let Ok(Some(loaded_val)) = store.load(key) {
                    let stamp = self.next_stamp();
                    self.shard(map, key).lock().unwrap().put(
                        map,
                        key,
                        &loaded_val,
                        0,
                        stamp,
                        schemas,
                    );
                    return Some(loaded_val);
                }
            }
        }
        val
    }

    /// Zero-copy read: runs `f` with the value slice (or None) while holding the
    /// shard lock, so the value is never copied into an intermediate `Vec`.
    pub fn get_with<R>(&self, map: &str, key: &[u8], f: impl FnOnce(Option<&[u8]>) -> R) -> R {
        let schemas = self.schemas();
        let mut inner = self.shard(map, key).lock().unwrap();
        match inner.find(map, key, schemas) {
            Some(i) => {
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
                        self.shard(map, key).lock().unwrap().put(
                            map,
                            key,
                            &loaded_val,
                            0,
                            stamp,
                            schemas,
                        );
                        return f(Some(&loaded_val));
                    }
                }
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
                    s.lock().unwrap().query(map, other, schemas, &mut out);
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
        self.execute_on_key_internal(map, &key, WriteFlags::LOCAL, |cur| match cur {
            Some(existing) => (McAction::Keep, Some(existing.to_vec())),
            None => (McAction::Store(val, ttl_ms), None),
        })
    }

    /// Replace only if present; returns the old value, or None if absent.
    pub fn replace(&self, map: &str, key: Vec<u8>, val: Vec<u8>) -> Option<Vec<u8>> {
        let stamp = self.next_stamp();
        let schemas = self.schemas();
        let res = self
            .shard(map, &key)
            .lock()
            .unwrap()
            .replace(map, &key, &val, stamp, schemas);
        if let Some((old, ttl_ms)) = res {
            self.emit_map_put(WriteFlags::LOCAL, stamp, ttl_ms, map, &key, &val);
            Some(old)
        } else {
            None
        }
    }

    pub fn contains_key(&self, map: &str, key: &[u8]) -> bool {
        let schemas = self.schemas();
        self.shard(map, key)
            .lock()
            .unwrap()
            .contains_key(map, key, schemas)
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
        self.execute_on_key_internal(map, key, WriteFlags::LOCAL, f)
    }

    /// Atomic read-modify-write for memcached conditional/RMW ops.
    pub fn mc_update<F, R>(&self, map: &str, key: &[u8], f: F) -> R
    where
        F: FnOnce(Option<&[u8]>) -> (McAction, R),
    {
        self.execute_on_key(map, key, f)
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
}
