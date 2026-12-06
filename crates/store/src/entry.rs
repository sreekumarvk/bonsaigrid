use crate::slab::Handle;
use std::sync::OnceLock;
use std::time::Instant;

pub(crate) const EMPTY: u64 = 0;
pub(crate) const TOMBSTONE: u64 = 1;

/// Monotonic milliseconds since first use (for TTL).
pub(crate) fn now_ms() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as u64
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionPolicy {
    None,
    Lru,
    Lfu,
    Random,
}

#[derive(Clone, Debug)]
pub struct MapConfig {
    pub max_size: usize,
    pub eviction_policy: EvictionPolicy,
    pub max_idle_ms: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct ShardMapConfig {
    pub(crate) max_size: Option<usize>,
    pub(crate) eviction_policy: EvictionPolicy,
    pub(crate) max_idle_ms: u64,
}

impl Default for MapConfig {
    fn default() -> Self {
        MapConfig {
            max_size: 0,
            eviction_policy: EvictionPolicy::None,
            max_idle_ms: 0,
        }
    }
}

pub(crate) fn rand_idx(max: usize) -> usize {
    static SEED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(12345);
    let s = SEED.fetch_add(1103515245, std::sync::atomic::Ordering::Relaxed);
    s % max.max(1)
}

#[derive(Clone, Copy)]
pub(crate) struct Entry {
    pub(crate) hash: u64, // EMPTY / TOMBSTONE / real (MSB set)
    pub(crate) map_id: u32,
    pub(crate) handle: Handle,
    pub(crate) key_len: u32,
    pub(crate) val_len: u32,
    pub(crate) expire_at: u64, // 0 == never
    pub(crate) stamp: u64,     // monotonic update stamp (for split-brain LatestUpdate merge)
    pub(crate) last_access_ms: u64,
    pub(crate) hits: u32,
}

impl Entry {
    pub(crate) const EMPTY: Entry = Entry {
        hash: EMPTY,
        map_id: 0,
        handle: Handle { class: 0, slot: 0 },
        key_len: 0,
        val_len: 0,
        expire_at: 0,
        stamp: 0,
        last_access_ms: 0,
        hits: 0,
    };

    pub(crate) fn occupied(&self) -> bool {
        self.hash > TOMBSTONE
    }
}

/// FNV-1a over (map_id, key) with the MSB forced set, so real hashes are
/// distinct from the EMPTY(0) and TOMBSTONE(1) sentinels.
pub(crate) fn hash(map_id: u32, key: &[u8]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for b in map_id.to_le_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h | (1u64 << 63)
}

pub(crate) fn shard_of(map: &str, key: &[u8], n: usize) -> usize {
    let mut h = 0xcbf29ce484222325u64;
    for &b in map.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    (h as usize) % n
}
