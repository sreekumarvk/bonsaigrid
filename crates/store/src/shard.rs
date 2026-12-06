use crate::entry::{
    hash, now_ms, rand_idx, Entry, EvictionPolicy, ShardMapConfig, EMPTY, TOMBSTONE,
};
use crate::slab::Slab;
use serialization::compact::FieldExtractor;
use std::collections::{BTreeMap, HashMap, VecDeque};

pub(crate) const MAX_SHARD_TOMBSTONES: usize = 8_192;

pub(crate) struct MergeSpec {
    pub(crate) ttl_ms: u64,
    pub(crate) stamp: u64,
    pub(crate) latest_update: bool,
}

pub(crate) struct WanPutSpec {
    pub(crate) ttl_ms: u64,
    pub(crate) stamp: u64,
    pub(crate) hits: u32,
    pub(crate) policy: crate::WanMergePolicy,
}

type TombstoneKey = (u32, Vec<u8>);

pub(crate) struct Inner {
    pub(crate) slab: Slab,
    pub(crate) table: Vec<Entry>,
    mask: usize,
    pub(crate) len: usize,
    tombstones: usize,
    map_ids: HashMap<String, u32>,
    map_names: Vec<String>,
    counts: Vec<usize>, // live entries per map_id
    evictable: Vec<bool>,
    pub(crate) bytes: usize,
    pub(crate) evictions: u64,
    index_configs: HashMap<String, Vec<query::index::IndexConfig>>,
    indexes: HashMap<String, HashMap<String, query::index::Index>>,
    pub(crate) configs: HashMap<String, ShardMapConfig>,
    delete_stamps: HashMap<TombstoneKey, (u64, u64)>,
    delete_order: VecDeque<(TombstoneKey, u64)>,
    delete_seq: u64,
    clear_stamps: HashMap<u32, u64>,
}

impl Inner {
    pub(crate) fn new() -> Inner {
        let cap = 1024;
        Inner {
            slab: Slab::new(),
            table: vec![Entry::EMPTY; cap],
            mask: cap - 1,
            len: 0,
            tombstones: 0,
            map_ids: HashMap::new(),
            map_names: Vec::new(),
            counts: Vec::new(),
            evictable: Vec::new(),
            bytes: 0,
            evictions: 0,
            index_configs: HashMap::new(),
            indexes: HashMap::new(),
            configs: HashMap::new(),
            delete_stamps: HashMap::new(),
            delete_order: VecDeque::new(),
            delete_seq: 0,
            clear_stamps: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn table_capacity(&self) -> usize {
        self.mask + 1
    }

    #[cfg(test)]
    pub(crate) fn delete_tombstone_len(&self) -> usize {
        self.delete_stamps.len()
    }

    #[cfg(test)]
    pub(crate) fn recompute_bytes(&self) -> usize {
        let mut total = 0usize;
        for e in &self.table {
            if e.occupied() {
                let slot_bytes = self
                    .slab
                    .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
                let map = &self.map_names[e.map_id as usize];
                let idx_attrs = self.index_attr_count(map);
                total += slot_bytes
                    + std::mem::size_of::<Entry>()
                    + (e.key_len as usize + 32) * idx_attrs;
            }
        }
        for (_, k) in self.delete_stamps.keys() {
            total += k.len();
        }
        total
    }

    fn index_attr_count(&self, map: &str) -> usize {
        self.index_configs
            .get(map)
            .map_or(0, |cs| cs.iter().map(|c| c.attributes.len()).sum())
    }

    fn intern(&mut self, map: &str) -> u32 {
        if let Some(&id) = self.map_ids.get(map) {
            return id;
        }
        let id = u32::try_from(self.map_names.len()).expect("map count u32 overflow");
        self.map_names.push(map.to_string());
        self.map_ids.insert(map.to_string(), id);
        self.counts.push(0);
        self.evictable.push(!map.starts_with("\u{1}lock:"));
        id
    }

    fn record_tombstone(&mut self, map_id: u32, key: &[u8], stamp: u64) {
        self.delete_seq = self.delete_seq.wrapping_add(1);
        let seq = self.delete_seq;
        let k = (map_id, key.to_vec());
        if let Some(prev) = self.delete_stamps.get_mut(&k) {
            if stamp > prev.0 {
                prev.0 = stamp;
            }
            prev.1 = seq;
            self.delete_order.push_back((k, seq));
        } else {
            while self.delete_stamps.len() >= MAX_SHARD_TOMBSTONES {
                let Some((old_k, old_seq)) = self.delete_order.pop_front() else {
                    break;
                };
                if self
                    .delete_stamps
                    .get(&old_k)
                    .is_some_and(|&(_, s)| s == old_seq)
                    && self.delete_stamps.remove(&old_k).is_some()
                {
                    self.bytes -= old_k.1.len();
                }
            }
            self.bytes += k.1.len();
            self.delete_stamps.insert(k.clone(), (stamp, seq));
            self.delete_order.push_back((k, seq));
        }
        if self.delete_order.len() > MAX_SHARD_TOMBSTONES * 2 {
            let stamps = &self.delete_stamps;
            self.delete_order
                .retain(|(tk, s)| stamps.get(tk).is_some_and(|&(_, cur)| cur == *s));
        }
    }

    fn clear_tombstone(&mut self, map_id: u32, key: &[u8]) {
        if self.delete_stamps.remove(&(map_id, key.to_vec())).is_some() {
            self.bytes -= key.len();
        }
    }

    fn tombstone_stamp(&self, map_id: u32, key: &[u8]) -> u64 {
        let clear_ts = self.clear_stamps.get(&map_id).copied().unwrap_or(0);
        let del_ts = self
            .delete_stamps
            .get(&(map_id, key.to_vec()))
            .map(|&(s, _)| s)
            .unwrap_or(0);
        clear_ts.max(del_ts)
    }

    fn record_clear_stamp(&mut self, map_id: u32, stamp: u64) {
        let entry = self.clear_stamps.entry(map_id).or_insert(0);
        if stamp > *entry {
            *entry = stamp;
        }
        let mut removed_bytes = 0usize;
        self.delete_stamps.retain(|(mid, k), (s, _)| {
            let keep = *mid != map_id || *s > stamp;
            if !keep {
                removed_bytes += k.len();
            }
            keep
        });
        self.bytes -= removed_bytes;
    }

    fn update_indexes(
        &mut self,
        map: &str,
        key: &[u8],
        old_val: Option<&[u8]>,
        new_val: Option<&[u8]>,
        schemas: &serialization::schema::SchemaService,
    ) {
        if let Some(configs) = self.index_configs.get(map) {
            let map_indexes = self.indexes.entry(map.to_string()).or_default();
            for config in configs {
                for attr in &config.attributes {
                    let index = map_indexes
                        .entry(attr.clone())
                        .or_insert_with(|| query::index::Index::new(config.ty));
                    if let Some(old) = old_val {
                        let old_fv =
                            serialization::compact::AutoExtractor.extract(old, schemas, attr);
                        if old_fv != serialization::compact::FieldValue::Null {
                            index.remove(&old_fv, key);
                        }
                    }
                    if let Some(new) = new_val {
                        let new_fv =
                            serialization::compact::AutoExtractor.extract(new, schemas, attr);
                        if new_fv != serialization::compact::FieldValue::Null {
                            index.insert(new_fv, key.to_vec());
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn add_index(
        &mut self,
        map: &str,
        config: query::index::IndexConfig,
        schemas: &serialization::schema::SchemaService,
    ) {
        {
            let configs = self.index_configs.entry(map.to_string()).or_default();
            if configs.iter().any(|c| c.attributes == config.attributes) {
                return;
            }
        }
        let added_attrs = config.attributes.len();
        if let Some(&map_id) = self.map_ids.get(map) {
            let now = now_ms();
            let old_attr_count = self.index_attr_count(map);
            for idx in 0..self.table.len() {
                let e = self.table[idx];
                if e.occupied() && e.map_id == map_id && self.is_expired(map_id, &e, now) {
                    if old_attr_count > 0 {
                        let key = self.key_bytes(&e).to_vec();
                        let old = self.val_bytes(&e);
                        self.update_indexes(map, &key, Some(&old), None, schemas);
                    }
                    let slot_bytes = self
                        .slab
                        .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
                    let entry_bytes = slot_bytes
                        + std::mem::size_of::<Entry>()
                        + (e.key_len as usize + 32) * old_attr_count;
                    self.slab.free(e.handle);
                    self.table[idx].hash = TOMBSTONE;
                    self.len -= 1;
                    self.tombstones += 1;
                    self.counts[map_id as usize] -= 1;
                    self.bytes -= entry_bytes;
                }
            }
        }
        self.index_configs
            .get_mut(map)
            .unwrap()
            .push(config.clone());

        let Some(&map_id) = self.map_ids.get(map) else {
            return;
        };

        for idx in 0..self.table.len() {
            let e = self.table[idx];
            if e.occupied() && e.map_id == map_id {
                self.bytes += (e.key_len as usize + 32) * added_attrs;
                let key_vec = self.key_bytes(&e).to_vec();
                let val_vec = self.val_bytes(&e);
                for attr in &config.attributes {
                    let fv = serialization::compact::AutoExtractor.extract(&val_vec, schemas, attr);
                    if fv != serialization::compact::FieldValue::Null {
                        let map_indexes = self.indexes.entry(map.to_string()).or_default();
                        let index = map_indexes
                            .entry(attr.clone())
                            .or_insert_with(|| query::index::Index::new(config.ty));
                        index.insert(fv, key_vec.clone());
                    }
                }
            }
        }
    }

    fn is_expired(&self, map_id: u32, e: &Entry, now: u64) -> bool {
        if e.expire_at != 0 && now >= e.expire_at {
            return true;
        }
        let map_name = &self.map_names[map_id as usize];
        if let Some(cfg) = self.configs.get(map_name) {
            if cfg.max_idle_ms > 0 {
                let last_access_ms = e.last_access_ms;
                if now.saturating_sub(last_access_ms) > cfg.max_idle_ms {
                    return true;
                }
            }
        }
        false
    }

    fn evict_one(
        &mut self,
        map: &str,
        map_id: u32,
        policy: EvictionPolicy,
        schemas: &serialization::schema::SchemaService,
    ) {
        if policy == EvictionPolicy::None {
            return;
        }
        let candidate_idx = match policy {
            EvictionPolicy::Random => {
                let start = rand_idx(self.table.len());
                let mut found = None;
                for i in 0..self.table.len() {
                    let idx = (start + i) & self.mask;
                    let e = self.table[idx];
                    if e.occupied() && e.map_id == map_id {
                        found = Some(idx);
                        break;
                    }
                }
                found
            }
            EvictionPolicy::Lru => {
                let mut best_idx = None;
                let mut min_access = u64::MAX;
                let sample_size = 5;
                for _ in 0..sample_size {
                    let start = rand_idx(self.table.len());
                    for i in 0..self.table.len() {
                        let idx = (start + i) & self.mask;
                        let e = self.table[idx];
                        if e.occupied() && e.map_id == map_id {
                            if e.last_access_ms < min_access {
                                min_access = e.last_access_ms;
                                best_idx = Some(idx);
                            }
                            break;
                        }
                    }
                }
                best_idx
            }
            EvictionPolicy::Lfu => {
                let mut best_idx = None;
                let mut min_hits = u32::MAX;
                let sample_size = 5;
                for _ in 0..sample_size {
                    let start = rand_idx(self.table.len());
                    for i in 0..self.table.len() {
                        let idx = (start + i) & self.mask;
                        let e = self.table[idx];
                        if e.occupied() && e.map_id == map_id {
                            if e.hits < min_hits {
                                min_hits = e.hits;
                                best_idx = Some(idx);
                            }
                            break;
                        }
                    }
                }
                best_idx
            }
            EvictionPolicy::None => None,
        };
        if let Some(idx) = candidate_idx {
            let e = self.table[idx];
            if self.index_configs.contains_key(map) {
                let key = self.key_bytes(&e).to_vec();
                let old = self.val_bytes(&e);
                self.update_indexes(map, &key, Some(&old), None, schemas);
            }
            let idx_attrs = self.index_attr_count(map);
            let slot_bytes = self
                .slab
                .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
            let entry_bytes =
                slot_bytes + std::mem::size_of::<Entry>() + (e.key_len as usize + 32) * idx_attrs;
            self.slab.free(e.handle);
            self.table[idx].hash = TOMBSTONE;
            self.len -= 1;
            self.tombstones += 1;
            self.counts[map_id as usize] -= 1;
            self.bytes -= entry_bytes;
            self.evictions += 1;
        }
    }

    /// Evict one evictable entry from this shard under global `Lru` or `Lfu`
    /// policy, skipping internal `\u{1}lock:*` entries and `protected_slot`.
    /// Returns `true` if an entry was removed.
    pub(crate) fn evict_global_one(
        &mut self,
        policy: crate::GlobalEvictionPolicy,
        protected_slot: Option<usize>,
        schemas: &serialization::schema::SchemaService,
    ) -> bool {
        let evictable_count: usize = self
            .counts
            .iter()
            .enumerate()
            .filter(|(mid, _)| self.evictable[*mid])
            .map(|(_, &cnt)| cnt)
            .sum();
        let protected_is_evictable = protected_slot.is_some_and(|s| {
            let e = self.table[s];
            e.occupied() && self.evictable[e.map_id as usize]
        });
        if evictable_count <= usize::from(protected_is_evictable) {
            return false;
        }

        let sample_size = 5;
        let table_len = self.table.len();
        let candidate_idx = match policy {
            crate::GlobalEvictionPolicy::Lru => {
                let mut best_idx = None;
                let mut min_access = u64::MAX;
                for _ in 0..sample_size {
                    let start = rand_idx(table_len);
                    for i in 0..table_len {
                        let idx = (start + i) & self.mask;
                        if protected_slot == Some(idx) {
                            continue;
                        }
                        let e = self.table[idx];
                        if e.occupied() && self.evictable[e.map_id as usize] {
                            if e.last_access_ms < min_access {
                                min_access = e.last_access_ms;
                                best_idx = Some(idx);
                            }
                            break;
                        }
                    }
                }
                best_idx
            }
            crate::GlobalEvictionPolicy::Lfu => {
                let mut best_idx = None;
                let mut min_hits = u32::MAX;
                for _ in 0..sample_size {
                    let start = rand_idx(table_len);
                    for i in 0..table_len {
                        let idx = (start + i) & self.mask;
                        if protected_slot == Some(idx) {
                            continue;
                        }
                        let e = self.table[idx];
                        if e.occupied() && self.evictable[e.map_id as usize] {
                            if e.hits < min_hits {
                                min_hits = e.hits;
                                best_idx = Some(idx);
                            }
                            break;
                        }
                    }
                }
                best_idx
            }
            crate::GlobalEvictionPolicy::None | crate::GlobalEvictionPolicy::Reject => None,
        };

        let Some(idx) = candidate_idx else {
            return false;
        };
        let e = self.table[idx];
        let map = self.map_names[e.map_id as usize].clone();
        let expired = self.is_expired(e.map_id, &e, now_ms());
        if self.index_configs.contains_key(&map) {
            let key = self.key_bytes(&e).to_vec();
            let old = self.val_bytes(&e);
            self.update_indexes(&map, &key, Some(&old), None, schemas);
        }
        let idx_attrs = self.index_attr_count(&map);
        let slot_bytes = self
            .slab
            .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
        let entry_bytes =
            slot_bytes + std::mem::size_of::<Entry>() + (e.key_len as usize + 32) * idx_attrs;
        self.slab.free(e.handle);
        self.table[idx].hash = TOMBSTONE;
        self.len -= 1;
        self.tombstones += 1;
        self.counts[e.map_id as usize] -= 1;
        self.bytes -= entry_bytes;
        if !expired {
            self.evictions += 1;
        }
        true
    }

    fn key_bytes(&self, e: &Entry) -> &[u8] {
        let total = e.key_len as usize + e.val_len as usize;
        &self.slab.get(e.handle, total)[..e.key_len as usize]
    }

    fn val_bytes(&self, e: &Entry) -> Vec<u8> {
        let total = e.key_len as usize + e.val_len as usize;
        self.slab.get(e.handle, total)[e.key_len as usize..].to_vec()
    }

    fn maybe_grow(&mut self) {
        let cap = self.mask + 1;
        // Rehash at 7/8 of (live + tombstones); rehash drops tombstones.
        if (self.len + self.tombstones + 1) * 8 < cap * 7 {
            return;
        }
        // Rehash in-place at the same capacity when live entries are under half
        // the table, reclaiming tombstones without doubling memory.
        let new_cap = if self.len * 2 < cap {
            cap
        } else {
            cap.checked_mul(2).expect("shard table capacity overflow")
        };
        let mut new_table = vec![Entry::EMPTY; new_cap];
        let new_mask = new_cap - 1;
        for e in self.table.iter().filter(|e| e.occupied()) {
            let mut i = e.hash as usize & new_mask;
            while new_table[i].occupied() {
                i = (i + 1) & new_mask;
            }
            new_table[i] = *e;
        }
        self.table = new_table;
        self.mask = new_mask;
        self.tombstones = 0;
    }

    pub(crate) fn put(
        &mut self,
        map: &str,
        key: &[u8],
        val: &[u8],
        ttl_ms: u64,
        stamp: u64,
        schemas: &serialization::schema::SchemaService,
    ) -> Option<Vec<u8>> {
        self.put_with_hits(map, key, val, (ttl_ms, stamp, None), schemas)
            .0
    }

    pub(crate) fn put_with_hits(
        &mut self,
        map: &str,
        key: &[u8],
        val: &[u8],
        meta: (u64, u64, Option<u32>),
        schemas: &serialization::schema::SchemaService,
    ) -> (Option<Vec<u8>>, u32) {
        let (ttl_ms, stamp, hits_override) = meta;
        let map_id = self.intern(map);
        let h = hash(map_id, key);
        let now = now_ms();
        let expire_at = if ttl_ms > 0 {
            now.saturating_add(ttl_ms)
        } else {
            0
        };
        let key_len = u32::try_from(key.len()).expect("key length exceeds u32");
        let val_len = u32::try_from(val.len()).expect("value length exceeds u32");
        self.clear_tombstone(map_id, key);
        self.maybe_grow();
        let mut i = h as usize & self.mask;
        let mut first_free: Option<usize> = None;
        loop {
            let e = self.table[i];
            if e.hash == EMPTY {
                let slot = first_free.unwrap_or(i);
                if self.table[slot].hash == TOMBSTONE {
                    self.tombstones -= 1;
                }
                let handle = self.slab.put_two(key, val);
                let new_slot_bytes = self.slab.slot_bytes(handle, key.len() + val.len());
                let idx_attrs = self.index_attr_count(map);
                let entry_bytes =
                    new_slot_bytes + std::mem::size_of::<Entry>() + (key.len() + 32) * idx_attrs;
                let hits = hits_override.unwrap_or(1);
                self.table[slot] = Entry {
                    hash: h,
                    map_id,
                    handle,
                    key_len,
                    val_len,
                    expire_at,
                    stamp,
                    last_access_ms: now,
                    hits,
                };
                self.len += 1;
                self.counts[map_id as usize] += 1;
                self.bytes += entry_bytes;

                self.update_indexes(map, key, None, Some(val), schemas);

                if let Some(cfg) = self.configs.get(map) {
                    if let Some(max_size) = cfg.max_size {
                        if self.counts[map_id as usize] > max_size {
                            self.evict_one(map, map_id, cfg.eviction_policy, schemas);
                        }
                    }
                }

                return (None, hits);
            }
            if e.hash == TOMBSTONE {
                if first_free.is_none() {
                    first_free = Some(i);
                }
                i = (i + 1) & self.mask;
                continue;
            }
            if e.hash == h && e.map_id == map_id && self.key_bytes(&e) == key {
                let expired = self.is_expired(map_id, &e, now);
                let raw_old = if !expired || self.index_configs.contains_key(map) {
                    Some(self.val_bytes(&e))
                } else {
                    None
                };
                let old_slot_bytes = self
                    .slab
                    .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
                self.slab.free(e.handle);
                let handle = self.slab.put_two(key, val);
                let new_slot_bytes = self.slab.slot_bytes(handle, key.len() + val.len());
                self.bytes = self.bytes - old_slot_bytes + new_slot_bytes;
                let hits = hits_override.unwrap_or_else(|| {
                    if expired {
                        1
                    } else {
                        e.hits.saturating_add(1)
                    }
                });
                self.table[i] = Entry {
                    hash: h,
                    map_id,
                    handle,
                    key_len,
                    val_len,
                    expire_at,
                    stamp,
                    last_access_ms: now,
                    hits,
                };

                self.update_indexes(map, key, raw_old.as_deref(), Some(val), schemas);

                return (if expired { None } else { raw_old }, hits);
            }
            i = (i + 1) & self.mask;
        }
    }

    /// Returns the slot index of a live (non-expired) entry for (map,key), lazily
    /// reaping an expired one (and cleaning its secondary indexes).
    pub(crate) fn find(
        &mut self,
        map: &str,
        key: &[u8],
        schemas: &serialization::schema::SchemaService,
    ) -> Option<usize> {
        self.find_slot_inner(map, key, schemas, true)
    }

    fn find_slot_inner(
        &mut self,
        map: &str,
        key: &[u8],
        schemas: &serialization::schema::SchemaService,
        touch: bool,
    ) -> Option<usize> {
        let map_id = *self.map_ids.get(map)?;
        let h = hash(map_id, key);
        let now = now_ms();
        let mut i = h as usize & self.mask;
        loop {
            let e = self.table[i];
            if e.hash == EMPTY {
                return None;
            }
            if e.hash == TOMBSTONE {
                i = (i + 1) & self.mask;
                continue;
            }
            if e.hash == h && e.map_id == map_id && self.key_bytes(&e) == key {
                if self.is_expired(map_id, &e, now) {
                    if self.index_configs.contains_key(map) {
                        let old = self.val_bytes(&e);
                        self.update_indexes(map, key, Some(&old), None, schemas);
                    }
                    let idx_attrs = self.index_attr_count(map);
                    let slot_bytes = self
                        .slab
                        .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
                    let entry_bytes = slot_bytes
                        + std::mem::size_of::<Entry>()
                        + (e.key_len as usize + 32) * idx_attrs;
                    self.slab.free(e.handle);
                    self.table[i].hash = TOMBSTONE;
                    self.len -= 1;
                    self.tombstones += 1;
                    self.counts[map_id as usize] -= 1;
                    self.bytes -= entry_bytes;
                    return None;
                }
                if touch {
                    self.table[i].last_access_ms = now;
                    self.table[i].hits = self.table[i].hits.saturating_add(1);
                }
                return Some(i);
            }
            i = (i + 1) & self.mask;
        }
    }

    pub(crate) fn estimate_put_delta(
        &mut self,
        map: &str,
        key: &[u8],
        val_len: usize,
        schemas: &serialization::schema::SchemaService,
    ) -> (isize, Option<usize>) {
        let payload_len = key.len().saturating_add(val_len);
        let new_slot_bytes = Slab::predicted_slot_bytes(payload_len);
        let idx_attrs = self.index_attr_count(map);
        let idx_bytes = (key.len() + 32) * idx_attrs;

        let Some(&map_id) = self.map_ids.get(map) else {
            let new_bytes = new_slot_bytes + std::mem::size_of::<Entry>() + idx_bytes;
            return (new_bytes as isize, None);
        };

        if let Some(slot) = self.find_slot_inner(map, key, schemas, false) {
            let e = self.table[slot];
            let old_slot_bytes = self
                .slab
                .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
            (
                new_slot_bytes as isize - old_slot_bytes as isize,
                Some(slot),
            )
        } else {
            let tomb_saved = if self.delete_stamps.contains_key(&(map_id, key.to_vec())) {
                key.len()
            } else {
                0
            };
            let new_bytes = new_slot_bytes + std::mem::size_of::<Entry>() + idx_bytes;
            (new_bytes as isize - tomb_saved as isize, None)
        }
    }

    pub(crate) fn estimate_replace_delta(
        &mut self,
        map: &str,
        key: &[u8],
        val_len: usize,
        schemas: &serialization::schema::SchemaService,
    ) -> Option<(isize, usize)> {
        let slot = self.find_slot_inner(map, key, schemas, false)?;
        let e = self.table[slot];
        let old_slot_bytes = self
            .slab
            .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
        let new_slot_bytes = Slab::predicted_slot_bytes(key.len().saturating_add(val_len));
        Some((new_slot_bytes as isize - old_slot_bytes as isize, slot))
    }

    pub(crate) fn get(
        &mut self,
        map: &str,
        key: &[u8],
        schemas: &serialization::schema::SchemaService,
    ) -> Option<Vec<u8>> {
        let i = self.find(map, key, schemas)?;
        Some(self.val_bytes(&self.table[i]))
    }

    pub(crate) fn contains_key(
        &mut self,
        map: &str,
        key: &[u8],
        schemas: &serialization::schema::SchemaService,
    ) -> bool {
        self.find(map, key, schemas).is_some()
    }

    /// Remove an entry with optional LWW stamp checking and bounded delete
    /// tombstone recording. Returns `(applied, old_value)`.
    pub(crate) fn remove_merge(
        &mut self,
        map: &str,
        key: &[u8],
        stamp: u64,
        check_lww_stamp: bool,
        schemas: &serialization::schema::SchemaService,
    ) -> (bool, Option<Vec<u8>>) {
        let map_id = self.intern(map);
        if let Some(i) = self.find_slot_inner(map, key, schemas, false) {
            let e = self.table[i];
            if check_lww_stamp && stamp <= e.stamp {
                return (false, None);
            }
            let old = self.val_bytes(&e);
            self.update_indexes(map, key, Some(&old), None, schemas);
            let idx_attrs = self.index_attr_count(map);
            let slot_bytes = self
                .slab
                .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
            let entry_bytes =
                slot_bytes + std::mem::size_of::<Entry>() + (e.key_len as usize + 32) * idx_attrs;
            self.slab.free(e.handle);
            self.table[i].hash = TOMBSTONE;
            self.len -= 1;
            self.tombstones += 1;
            self.counts[e.map_id as usize] -= 1;
            self.bytes -= entry_bytes;
            self.record_tombstone(map_id, key, stamp);
            return (true, Some(old));
        }
        let tomb = self.tombstone_stamp(map_id, key);
        if check_lww_stamp && tomb > 0 && stamp <= tomb {
            return (false, None);
        }
        self.record_tombstone(map_id, key, stamp);
        (true, None)
    }

    pub(crate) fn remove_wan_with_policy(
        &mut self,
        map: &str,
        key: &[u8],
        stamp: u64,
        policy: crate::WanMergePolicy,
        schemas: &serialization::schema::SchemaService,
    ) -> (bool, Option<Vec<u8>>) {
        match policy {
            crate::WanMergePolicy::Discard => (false, None),
            crate::WanMergePolicy::PassThrough => {
                self.remove_merge(map, key, stamp, false, schemas)
            }
            crate::WanMergePolicy::LatestUpdate | crate::WanMergePolicy::HigherHits => {
                self.remove_merge(map, key, stamp, true, schemas)
            }
            crate::WanMergePolicy::PutIfAbsent => {
                let map_id = self.intern(map);
                if self.find_slot_inner(map, key, schemas, false).is_some() {
                    return (false, None);
                }
                let tomb = self.tombstone_stamp(map_id, key);
                if tomb > 0 && stamp <= tomb {
                    return (false, None);
                }
                self.record_tombstone(map_id, key, stamp);
                (true, None)
            }
        }
    }

    pub(crate) fn put_wan_with_policy(
        &mut self,
        map: &str,
        key: &[u8],
        val: &[u8],
        spec: WanPutSpec,
        schemas: &serialization::schema::SchemaService,
    ) -> (bool, Option<Vec<u8>>) {
        let WanPutSpec {
            ttl_ms,
            stamp,
            hits: remote_hits,
            policy,
        } = spec;
        match policy {
            crate::WanMergePolicy::Discard => (false, None),
            crate::WanMergePolicy::PassThrough => {
                let (old, _) =
                    self.put_with_hits(map, key, val, (ttl_ms, stamp, Some(remote_hits)), schemas);
                (true, old)
            }
            crate::WanMergePolicy::LatestUpdate => {
                let map_id = self.intern(map);
                match self.find_slot_inner(map, key, schemas, false) {
                    None => {
                        let tomb = self.tombstone_stamp(map_id, key);
                        if tomb > 0 && stamp <= tomb {
                            return (false, None);
                        }
                        let (old, _) = self.put_with_hits(
                            map,
                            key,
                            val,
                            (ttl_ms, stamp, Some(remote_hits)),
                            schemas,
                        );
                        (true, old)
                    }
                    Some(i) => {
                        if stamp > self.table[i].stamp {
                            let (old, _) = self.put_with_hits(
                                map,
                                key,
                                val,
                                (ttl_ms, stamp, Some(remote_hits)),
                                schemas,
                            );
                            (true, old)
                        } else {
                            (false, None)
                        }
                    }
                }
            }
            crate::WanMergePolicy::HigherHits => {
                let map_id = self.intern(map);
                match self.find_slot_inner(map, key, schemas, false) {
                    None => {
                        let tomb = self.tombstone_stamp(map_id, key);
                        if tomb > 0 && stamp <= tomb {
                            return (false, None);
                        }
                        let (old, _) = self.put_with_hits(
                            map,
                            key,
                            val,
                            (ttl_ms, stamp, Some(remote_hits)),
                            schemas,
                        );
                        (true, old)
                    }
                    Some(i) => {
                        let cur = self.table[i];
                        if remote_hits > cur.hits || (remote_hits == cur.hits && stamp > cur.stamp)
                        {
                            let (old, _) = self.put_with_hits(
                                map,
                                key,
                                val,
                                (ttl_ms, stamp, Some(remote_hits)),
                                schemas,
                            );
                            (true, old)
                        } else {
                            (false, None)
                        }
                    }
                }
            }
            crate::WanMergePolicy::PutIfAbsent => {
                let map_id = self.intern(map);
                match self.find_slot_inner(map, key, schemas, false) {
                    None => {
                        let tomb = self.tombstone_stamp(map_id, key);
                        if tomb > 0 && stamp <= tomb {
                            return (false, None);
                        }
                        let (old, _) = self.put_with_hits(
                            map,
                            key,
                            val,
                            (ttl_ms, stamp, Some(remote_hits)),
                            schemas,
                        );
                        (true, old)
                    }
                    Some(_) => (false, None),
                }
            }
        }
    }

    pub(crate) fn update_ttl_if_present(
        &mut self,
        map: &str,
        key: &[u8],
        ttl_ms: u64,
        schemas: &serialization::schema::SchemaService,
    ) -> bool {
        let Some(i) = self.find_slot_inner(map, key, schemas, false) else {
            return false;
        };
        let now = now_ms();
        self.table[i].expire_at = if ttl_ms > 0 {
            now.saturating_add(ttl_ms)
        } else {
            0
        };
        self.table[i].last_access_ms = now;
        true
    }

    pub(crate) fn insert_if_absent_not_tombstoned(
        &mut self,
        map: &str,
        key: &[u8],
        val: &[u8],
        ttl_ms: u64,
        stamp: u64,
        schemas: &serialization::schema::SchemaService,
    ) -> bool {
        if let Some(&map_id) = self.map_ids.get(map) {
            if self.find_slot_inner(map, key, schemas, false).is_some() {
                return false;
            }
            if self.tombstone_stamp(map_id, key) > 0 {
                return false;
            }
        }
        self.put(map, key, val, ttl_ms, stamp, schemas);
        true
    }

    /// Merge an inbound `(key, value, ttl_ms, stamp)`: checks live entry stamps
    /// and bounded delete/clear tombstones so stale puts cannot resurrect deleted
    /// keys or overwrite newer data. Returns `(applied, old_value)`.
    pub(crate) fn put_merge_ttl(
        &mut self,
        map: &str,
        key: &[u8],
        val: &[u8],
        spec: MergeSpec,
        schemas: &serialization::schema::SchemaService,
    ) -> (bool, Option<Vec<u8>>) {
        let map_id = self.intern(map);
        match self.find(map, key, schemas) {
            None => {
                let tomb = self.tombstone_stamp(map_id, key);
                if tomb > 0 && spec.stamp <= tomb {
                    return (false, None);
                }
                let old = self.put(map, key, val, spec.ttl_ms, spec.stamp, schemas);
                (true, old)
            }
            Some(i) => {
                if spec.latest_update && spec.stamp > self.table[i].stamp {
                    let old = self.put(map, key, val, spec.ttl_ms, spec.stamp, schemas);
                    (true, old)
                } else {
                    (false, None)
                }
            }
        }
    }

    /// All live entries across every map as `(map, key, value, stamp)`.
    pub(crate) fn collect_all_stamped(&self, out: &mut Vec<(String, Vec<u8>, Vec<u8>, u64)>) {
        let now = now_ms();
        for e in self.table.iter() {
            if e.occupied() && !self.is_expired(e.map_id, e, now) {
                let total = e.key_len as usize + e.val_len as usize;
                let bytes = self.slab.get(e.handle, total);
                out.push((
                    self.map_names[e.map_id as usize].clone(),
                    bytes[..e.key_len as usize].to_vec(),
                    bytes[e.key_len as usize..].to_vec(),
                    e.stamp,
                ));
            }
        }
    }

    /// All live entries across every map as `(map, key, value, ttl_ms, stamp)`.
    pub(crate) fn collect_all_with_ttl(&self, out: &mut Vec<crate::EntryWithTtl>) {
        let now = now_ms();
        for e in self.table.iter() {
            if e.occupied() && !self.is_expired(e.map_id, e, now) {
                let total = e.key_len as usize + e.val_len as usize;
                let bytes = self.slab.get(e.handle, total);
                let ttl_ms = if e.expire_at > 0 {
                    e.expire_at.saturating_sub(now).max(1)
                } else {
                    0
                };
                out.push((
                    self.map_names[e.map_id as usize].clone(),
                    bytes[..e.key_len as usize].to_vec(),
                    bytes[e.key_len as usize..].to_vec(),
                    ttl_ms,
                    e.stamp,
                ));
            }
        }
    }

    /// All live entries across every map as `(map, key, value, ttl_ms, stamp, hits)`.
    pub(crate) fn collect_all_with_ttl_and_hits(&self, out: &mut Vec<crate::EntryWithTtlAndHits>) {
        let now = now_ms();
        for e in self.table.iter() {
            if e.occupied() && !self.is_expired(e.map_id, e, now) {
                let total = e.key_len as usize + e.val_len as usize;
                let bytes = self.slab.get(e.handle, total);
                let ttl_ms = if e.expire_at > 0 {
                    e.expire_at.saturating_sub(now).max(1)
                } else {
                    0
                };
                out.push((
                    self.map_names[e.map_id as usize].clone(),
                    bytes[..e.key_len as usize].to_vec(),
                    bytes[e.key_len as usize..].to_vec(),
                    ttl_ms,
                    e.stamp,
                    e.hits,
                ));
            }
        }
    }

    pub(crate) fn replace(
        &mut self,
        map: &str,
        key: &[u8],
        val: &[u8],
        stamp: u64,
        schemas: &serialization::schema::SchemaService,
    ) -> Option<(Vec<u8>, u64, u32)> {
        let i = self.find(map, key, schemas)?;
        let e = self.table[i];
        let old = self.val_bytes(&e);
        let key_len = u32::try_from(key.len()).expect("key length exceeds u32");
        let val_len = u32::try_from(val.len()).expect("value length exceeds u32");
        let now = now_ms();
        let ttl_ms = if e.expire_at > 0 {
            e.expire_at.saturating_sub(now).max(1)
        } else {
            0
        };

        self.update_indexes(map, key, Some(&old), Some(val), schemas);

        let old_slot_bytes = self
            .slab
            .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
        self.slab.free(e.handle);
        let handle = self.slab.put_two(key, val);
        let new_slot_bytes = self.slab.slot_bytes(handle, key.len() + val.len());
        self.bytes = self.bytes - old_slot_bytes + new_slot_bytes;
        let new_hits = e.hits.saturating_add(1);
        self.table[i] = Entry {
            handle,
            key_len,
            val_len,
            stamp,
            last_access_ms: now,
            hits: new_hits,
            ..e
        };
        Some((old, ttl_ms, new_hits))
    }

    pub(crate) fn size(&self, map: &str) -> usize {
        match self.map_ids.get(map) {
            Some(&id) => self.counts[id as usize],
            None => 0,
        }
    }

    pub(crate) fn clear(&mut self, map: &str, stamp: u64) {
        let map_id = self.intern(map);
        let idx_attrs = self.index_attr_count(map);
        for i in 0..self.table.len() {
            let e = self.table[i];
            if e.occupied() && e.map_id == map_id {
                let slot_bytes = self
                    .slab
                    .slot_bytes(e.handle, e.key_len as usize + e.val_len as usize);
                let entry_bytes = slot_bytes
                    + std::mem::size_of::<Entry>()
                    + (e.key_len as usize + 32) * idx_attrs;
                self.slab.free(e.handle);
                self.table[i].hash = TOMBSTONE;
                self.tombstones += 1;
                self.len -= 1;
                self.bytes -= entry_bytes;
            }
        }
        self.counts[map_id as usize] = 0;
        self.indexes.remove(map);
        self.record_clear_stamp(map_id, stamp);
    }

    pub(crate) fn collect_map_counts(&self, out: &mut BTreeMap<String, usize>) {
        for (mid, &cnt) in self.counts.iter().enumerate() {
            if cnt > 0 {
                let name = &self.map_names[mid];
                if !name.starts_with('\u{1}') {
                    *out.entry(name.clone()).or_insert(0) += cnt;
                }
            }
        }
    }

    pub(crate) fn collect_entries(&self, map: &str, out: &mut Vec<(Vec<u8>, Vec<u8>)>) {
        let Some(&map_id) = self.map_ids.get(map) else {
            return;
        };
        let now = now_ms();
        for e in self.table.iter() {
            if e.occupied() && e.map_id == map_id && !self.is_expired(map_id, e, now) {
                let total = e.key_len as usize + e.val_len as usize;
                let bytes = self.slab.get(e.handle, total);
                out.push((
                    bytes[..e.key_len as usize].to_vec(),
                    bytes[e.key_len as usize..].to_vec(),
                ));
            }
        }
    }

    pub(crate) fn query(
        &mut self,
        map: &str,
        predicate: &query::Predicate,
        schemas: &serialization::schema::SchemaService,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) {
        let Some(&map_id) = self.map_ids.get(map) else {
            return;
        };
        let now = now_ms();
        let ex = serialization::compact::AutoExtractor;

        if let Some(map_indexes) = self.indexes.get(map) {
            if let Some(keys) = query::index::plan_and_resolve(predicate, map_indexes) {
                for key in keys {
                    if let Some(i) = self.find(map, &key, schemas) {
                        let e = self.table[i];
                        let val = self.val_bytes(&e);
                        if query::eval(predicate, &val, schemas, &ex) {
                            out.push((key, val));
                        }
                    }
                }
                return;
            }
        }

        for e in self.table.iter() {
            if e.occupied() && e.map_id == map_id && !self.is_expired(map_id, e, now) {
                let total = e.key_len as usize + e.val_len as usize;
                let bytes = self.slab.get(e.handle, total);
                let key = bytes[..e.key_len as usize].to_vec();
                let val = bytes[e.key_len as usize..].to_vec();
                if query::eval(predicate, &val, schemas, &ex) {
                    out.push((key, val));
                }
            }
        }
    }

    pub(crate) fn contains_value(&self, map: &str, val: &[u8]) -> bool {
        let Some(&map_id) = self.map_ids.get(map) else {
            return false;
        };
        let now = now_ms();
        self.table.iter().any(|e| {
            e.occupied()
                && e.map_id == map_id
                && !self.is_expired(map_id, e, now)
                && &self
                    .slab
                    .get(e.handle, e.key_len as usize + e.val_len as usize)
                    [e.key_len as usize..]
                    == val
        })
    }
}
