use crate::entry::{
    hash, now_ms, rand_idx, Entry, EvictionPolicy, ShardMapConfig, EMPTY, TOMBSTONE,
};
use crate::slab::Slab;
use serialization::compact::FieldExtractor;
use std::collections::{HashMap, VecDeque};

pub(crate) const MAX_SHARD_TOMBSTONES: usize = 8_192;

pub(crate) struct MergeSpec {
    pub(crate) ttl_ms: u64,
    pub(crate) stamp: u64,
    pub(crate) latest_update: bool,
}

type TombstoneKey = (u32, Vec<u8>);

pub(crate) struct Inner {
    pub(crate) slab: Slab,
    pub(crate) table: Vec<Entry>,
    mask: usize,
    len: usize,
    tombstones: usize,
    map_ids: HashMap<String, u32>,
    map_names: Vec<String>,
    counts: Vec<usize>, // live entries per map_id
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

    fn intern(&mut self, map: &str) -> u32 {
        if let Some(&id) = self.map_ids.get(map) {
            return id;
        }
        let id = u32::try_from(self.map_names.len()).expect("map count u32 overflow");
        self.map_names.push(map.to_string());
        self.map_ids.insert(map.to_string(), id);
        self.counts.push(0);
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
                {
                    self.delete_stamps.remove(&old_k);
                }
            }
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
        self.delete_stamps.remove(&(map_id, key.to_vec()));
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
        self.delete_stamps
            .retain(|(mid, _), (s, _)| *mid != map_id || *s > stamp);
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
        let configs = self.index_configs.entry(map.to_string()).or_default();
        if configs.iter().any(|c| c.attributes == config.attributes) {
            return;
        }
        configs.push(config.clone());

        let map_id = match self.map_ids.get(map) {
            Some(&id) => id,
            None => return,
        };

        for attr in &config.attributes {
            for idx in 0..self.table.len() {
                let e = &self.table[idx];
                if e.occupied() && e.map_id == map_id && !self.is_expired(map_id, e, now_ms()) {
                    let key_vec = self.key_bytes(e).to_vec();
                    let val_vec = self.val_bytes(e);
                    let fv = serialization::compact::AutoExtractor.extract(&val_vec, schemas, attr);
                    if fv != serialization::compact::FieldValue::Null {
                        let map_indexes = self.indexes.entry(map.to_string()).or_default();
                        let index = map_indexes
                            .entry(attr.clone())
                            .or_insert_with(|| query::index::Index::new(config.ty));
                        index.insert(fv, key_vec);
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
            let key = self.key_bytes(&e).to_vec();
            let old = self.val_bytes(&e);
            self.update_indexes(map, &key, Some(&old), None, schemas);
            self.slab.free(e.handle);
            self.table[idx].hash = TOMBSTONE;
            self.len -= 1;
            self.tombstones += 1;
            self.counts[map_id as usize] -= 1;
        }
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
                self.table[slot] = Entry {
                    hash: h,
                    map_id,
                    handle,
                    key_len,
                    val_len,
                    expire_at,
                    stamp,
                    last_access_ms: now,
                    hits: 1,
                };
                self.len += 1;
                self.counts[map_id as usize] += 1;

                self.update_indexes(map, key, None, Some(val), schemas);

                if let Some(cfg) = self.configs.get(map) {
                    if let Some(max_size) = cfg.max_size {
                        if self.counts[map_id as usize] > max_size {
                            self.evict_one(map, map_id, cfg.eviction_policy, schemas);
                        }
                    }
                }

                return None;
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
                self.slab.free(e.handle);
                let handle = self.slab.put_two(key, val);
                self.table[i] = Entry {
                    hash: h,
                    map_id,
                    handle,
                    key_len,
                    val_len,
                    expire_at,
                    stamp,
                    last_access_ms: now,
                    hits: if expired { 1 } else { e.hits.saturating_add(1) },
                };

                self.update_indexes(map, key, raw_old.as_deref(), Some(val), schemas);

                return if expired { None } else { raw_old };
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
                    self.slab.free(e.handle);
                    self.table[i].hash = TOMBSTONE;
                    self.len -= 1;
                    self.tombstones += 1;
                    self.counts[map_id as usize] -= 1;
                    return None;
                }
                self.table[i].last_access_ms = now;
                self.table[i].hits = self.table[i].hits.saturating_add(1);
                return Some(i);
            }
            i = (i + 1) & self.mask;
        }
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
        if let Some(i) = self.find(map, key, schemas) {
            let e = self.table[i];
            if check_lww_stamp && stamp <= e.stamp {
                return (false, None);
            }
            let old = self.val_bytes(&e);
            self.update_indexes(map, key, Some(&old), None, schemas);
            self.slab.free(e.handle);
            self.table[i].hash = TOMBSTONE;
            self.len -= 1;
            self.tombstones += 1;
            self.counts[e.map_id as usize] -= 1;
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

    pub(crate) fn replace(
        &mut self,
        map: &str,
        key: &[u8],
        val: &[u8],
        stamp: u64,
        schemas: &serialization::schema::SchemaService,
    ) -> Option<(Vec<u8>, u64)> {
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

        self.slab.free(e.handle);
        let handle = self.slab.put_two(key, val);
        self.table[i] = Entry {
            handle,
            key_len,
            val_len,
            stamp,
            last_access_ms: now,
            hits: e.hits.saturating_add(1),
            ..e
        };
        Some((old, ttl_ms))
    }

    pub(crate) fn size(&self, map: &str) -> usize {
        match self.map_ids.get(map) {
            Some(&id) => self.counts[id as usize],
            None => 0,
        }
    }

    pub(crate) fn clear(&mut self, map: &str, stamp: u64) {
        let map_id = self.intern(map);
        for i in 0..self.table.len() {
            let e = self.table[i];
            if e.occupied() && e.map_id == map_id {
                self.slab.free(e.handle);
                self.table[i].hash = TOMBSTONE;
                self.tombstones += 1;
                self.len -= 1;
            }
        }
        self.counts[map_id as usize] = 0;
        self.indexes.remove(map);
        self.record_clear_stamp(map_id, stamp);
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
