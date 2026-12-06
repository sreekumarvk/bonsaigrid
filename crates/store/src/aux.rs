use crate::{hll, Store};
use std::collections::{HashMap, VecDeque};

// ---- Auxiliary-state blob codec ----
pub const AUX_LIST: u8 = 1;
pub const AUX_SET: u8 = 2;
pub const AUX_QUEUE: u8 = 3;
pub const AUX_MULTIMAP: u8 = 4;
pub const AUX_RINGBUFFER: u8 = 5;
pub const AUX_PNCOUNTER: u8 = 6;
pub const AUX_FLAKE: u8 = 7;
pub const AUX_HLL: u8 = 8;

pub(crate) struct Ring {
    items: VecDeque<Vec<u8>>,
    head: i64,
    tail: i64,
    cap: i64,
}

fn enc_vecs<'a>(items: impl ExactSizeIterator<Item = &'a Vec<u8>>) -> Vec<u8> {
    let mut b = Vec::new();
    let count = u32::try_from(items.len()).unwrap_or(u32::MAX);
    b.extend_from_slice(&count.to_le_bytes());
    for it in items {
        let len = u32::try_from(it.len()).unwrap_or(u32::MAX);
        b.extend_from_slice(&len.to_le_bytes());
        b.extend_from_slice(&it[..len as usize]);
    }
    b
}

fn dec_vecs(data: &[u8], off: &mut usize) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let Some(hdr_end) = off.checked_add(4) else {
        return out;
    };
    if hdr_end > data.len() {
        return out;
    }
    let n = u32::from_le_bytes(data[*off..hdr_end].try_into().unwrap()) as usize;
    *off = hdr_end;
    let max_items = (data.len() - *off) / 4;
    out.reserve(n.min(max_items));
    for _ in 0..n {
        let Some(len_end) = off.checked_add(4) else {
            break;
        };
        if len_end > data.len() {
            break;
        }
        let l = u32::from_le_bytes(data[*off..len_end].try_into().unwrap()) as usize;
        *off = len_end;
        let Some(item_end) = off.checked_add(l) else {
            break;
        };
        if item_end > data.len() {
            break;
        }
        out.push(data[*off..item_end].to_vec());
        *off = item_end;
    }
    out
}

/// The partition a distributed object's name maps to — matching the client, which
/// hashes the name's String `Data` (`[partitionHash=0][type=-11][len][utf8]`).
pub fn partition_for_name(name: &str, count: i32) -> i32 {
    let mut data = Vec::with_capacity(12 + name.len());
    data.extend_from_slice(&0i32.to_be_bytes()); // partitionHash (0 -> murmur of payload)
    data.extend_from_slice(&(-11i32).to_be_bytes()); // STRING serializer type
    data.extend_from_slice(&(i32::try_from(name.len()).unwrap_or(i32::MAX)).to_be_bytes());
    data.extend_from_slice(name.as_bytes());
    serialization::partition_id(&data, count)
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_blob(out: &mut Vec<u8>, b: &[u8]) {
    let len = u32::try_from(b.len()).expect("aux blob exceeds u32");
    put_u32(out, len);
    out.extend_from_slice(b);
}

struct AuxReader<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> AuxReader<'a> {
    fn u8(&mut self) -> Option<u8> {
        let v = *self.b.get(self.pos)?;
        self.pos += 1;
        Some(v)
    }
    fn u32(&mut self) -> Option<u32> {
        let end = self.pos.checked_add(4)?;
        let s = self.b.get(self.pos..end)?;
        self.pos = end;
        Some(u32::from_le_bytes(s.try_into().unwrap()))
    }
    fn blob_slice(&mut self) -> Option<&'a [u8]> {
        let len = self.u32()? as usize;
        let end = self.pos.checked_add(len)?;
        let s = self.b.get(self.pos..end)?;
        self.pos = end;
        Some(s)
    }
    fn string(&mut self) -> Option<String> {
        Some(String::from_utf8_lossy(self.blob_slice()?).into_owned())
    }
}

impl Store {
    /// Emit a structure's full state to the WAL/WAN sinks after a mutation
    /// (no-op when neither sink is attached). Serializes under the structure's
    /// lock; call after mutating and releasing the structure lock.
    fn emit_aux(&self, kind: u8, name: &str) {
        if self.wal_sink.get().is_some() || self.wan_sink.get().is_some() {
            let stamp = self.next_stamp();
            let bytes = self.serialize_aux(kind, name);
            if let Some(s) = self.wal_sink.get() {
                s.aux_state(stamp, kind, name, &bytes);
            }
            if let Some(s) = self.wan_sink.get() {
                s.aux_state(stamp, kind, name, &bytes);
            }
        }
    }

    /// Serialize one non-map structure's full contents (empty if absent).
    /// Canonical single-structure format shared across WAL, WAN, snapshots,
    /// and partition-level replication/migration.
    pub fn serialize_aux(&self, kind: u8, name: &str) -> Vec<u8> {
        match kind {
            AUX_QUEUE => self
                .queues
                .lock()
                .unwrap()
                .get(name)
                .map(|q| enc_vecs(q.iter()))
                .unwrap_or_default(),
            AUX_LIST => self
                .lists
                .lock()
                .unwrap()
                .get(name)
                .map(|l| enc_vecs(l.iter()))
                .unwrap_or_default(),
            AUX_SET => self
                .sets
                .lock()
                .unwrap()
                .get(name)
                .map(|s| enc_vecs(s.iter()))
                .unwrap_or_default(),
            AUX_MULTIMAP => {
                let g = self.multimaps.lock().unwrap();
                let Some(mm) = g.get(name) else {
                    return Vec::new();
                };
                let mut b = (mm.len() as u32).to_le_bytes().to_vec();
                for (k, vs) in mm {
                    b.extend_from_slice(&(k.len() as u32).to_le_bytes());
                    b.extend_from_slice(k);
                    b.extend_from_slice(&enc_vecs(vs.iter()));
                }
                b
            }
            AUX_RINGBUFFER => {
                let g = self.ringbuffers.lock().unwrap();
                let Some(r) = g.get(name) else {
                    return Vec::new();
                };
                let mut b = Vec::new();
                b.extend_from_slice(&r.head.to_le_bytes());
                b.extend_from_slice(&r.tail.to_le_bytes());
                b.extend_from_slice(&r.cap.to_le_bytes());
                b.extend_from_slice(&enc_vecs(r.items.iter()));
                b
            }
            AUX_PNCOUNTER => self
                .pncounters
                .lock()
                .unwrap()
                .get(name)
                .map(|v| v.to_le_bytes().to_vec())
                .unwrap_or_default(),
            AUX_FLAKE => self
                .flake
                .lock()
                .unwrap()
                .get(name)
                .map(|v| v.to_le_bytes().to_vec())
                .unwrap_or_default(),
            AUX_HLL => self
                .hlls
                .lock()
                .unwrap()
                .get(name)
                .map(|h| h.to_bytes())
                .unwrap_or_default(),
            _ => Vec::new(),
        }
    }

    /// Install a structure's full state (from `serialize_aux`), replacing any
    /// existing. Used by recovery, WAN, and partition state installation.
    pub fn install_aux(&self, kind: u8, name: &str, data: &[u8]) {
        match kind {
            AUX_QUEUE => {
                let mut off = 0;
                let items = dec_vecs(data, &mut off);
                self.queues
                    .lock()
                    .unwrap()
                    .insert(name.to_string(), items.into());
            }
            AUX_LIST => {
                let mut off = 0;
                let items = dec_vecs(data, &mut off);
                self.lists.lock().unwrap().insert(name.to_string(), items);
            }
            AUX_SET => {
                let mut off = 0;
                let items = dec_vecs(data, &mut off);
                self.sets
                    .lock()
                    .unwrap()
                    .insert(name.to_string(), items.into_iter().collect());
            }
            AUX_MULTIMAP => {
                if data.len() < 4 {
                    return;
                }
                let mut off = 4;
                let n = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
                let max_entries = (data.len() - off) / 8;
                let mut mm: HashMap<Vec<u8>, Vec<Vec<u8>>> =
                    HashMap::with_capacity(n.min(max_entries));
                for _ in 0..n {
                    let Some(klen_end) = off.checked_add(4) else {
                        break;
                    };
                    if klen_end > data.len() {
                        break;
                    }
                    let kl = u32::from_le_bytes(data[off..klen_end].try_into().unwrap()) as usize;
                    off = klen_end;
                    let Some(key_end) = off.checked_add(kl) else {
                        break;
                    };
                    if key_end > data.len() {
                        break;
                    }
                    let key = data[off..key_end].to_vec();
                    off = key_end;
                    let vals = dec_vecs(data, &mut off);
                    mm.insert(key, vals);
                }
                self.multimaps.lock().unwrap().insert(name.to_string(), mm);
            }
            AUX_RINGBUFFER => {
                if data.len() < 24 {
                    return;
                }
                let head = i64::from_le_bytes(data[0..8].try_into().unwrap());
                let tail = i64::from_le_bytes(data[8..16].try_into().unwrap());
                let cap = i64::from_le_bytes(data[16..24].try_into().unwrap());
                let mut off = 24;
                let items = dec_vecs(data, &mut off);
                self.ringbuffers.lock().unwrap().insert(
                    name.to_string(),
                    Ring {
                        items: items.into(),
                        head,
                        tail,
                        cap,
                    },
                );
            }
            AUX_PNCOUNTER if data.len() >= 8 => {
                let v = i64::from_le_bytes(data[0..8].try_into().unwrap());
                self.pncounters.lock().unwrap().insert(name.to_string(), v);
            }
            AUX_FLAKE if data.len() >= 8 => {
                let v = i64::from_le_bytes(data[0..8].try_into().unwrap());
                self.flake.lock().unwrap().insert(name.to_string(), v);
            }
            AUX_HLL => {
                self.hlls
                    .lock()
                    .unwrap()
                    .insert(name.to_string(), hll::Hll::from_bytes(data));
            }
            _ => {}
        }
    }

    /// Every non-map structure as `(kind, name, serialized_state)` — the snapshot
    /// source for aux structures.
    pub fn all_aux(&self) -> Vec<(u8, String, Vec<u8>)> {
        // Snapshot the names first so per-structure `serialize_aux` calls never
        // re-lock a still-held mutex.
        let kinds: Vec<(u8, Vec<String>)> = vec![
            (
                AUX_QUEUE,
                self.queues.lock().unwrap().keys().cloned().collect(),
            ),
            (
                AUX_LIST,
                self.lists.lock().unwrap().keys().cloned().collect(),
            ),
            (AUX_SET, self.sets.lock().unwrap().keys().cloned().collect()),
            (
                AUX_MULTIMAP,
                self.multimaps.lock().unwrap().keys().cloned().collect(),
            ),
            (
                AUX_RINGBUFFER,
                self.ringbuffers.lock().unwrap().keys().cloned().collect(),
            ),
            (
                AUX_PNCOUNTER,
                self.pncounters.lock().unwrap().keys().cloned().collect(),
            ),
            (
                AUX_FLAKE,
                self.flake.lock().unwrap().keys().cloned().collect(),
            ),
            (AUX_HLL, self.hlls.lock().unwrap().keys().cloned().collect()),
        ];
        let mut out = Vec::new();
        for (kind, names) in kinds {
            for name in names {
                out.push((kind, name.clone(), self.serialize_aux(kind, &name)));
            }
        }
        out
    }

    // ---- Ringbuffer ----
    pub fn rb_add(&self, name: &str, v: Vec<u8>) -> i64 {
        let ret = self.rb_add_inner(name, v);
        self.emit_aux(AUX_RINGBUFFER, name);
        ret
    }
    fn rb_add_inner(&self, name: &str, v: Vec<u8>) -> i64 {
        let mut g = self.ringbuffers.lock().unwrap();
        let r = g.entry(name.to_string()).or_insert_with(|| Ring {
            items: VecDeque::new(),
            head: 0,
            tail: -1,
            cap: 10_000,
        });
        r.tail = r.tail.wrapping_add(1);
        r.items.push_back(v);
        if r.cap > 0 && r.items.len() as i64 > r.cap {
            r.items.pop_front();
            r.head = r.head.wrapping_add(1);
        }
        r.tail
    }
    pub fn rb_read_one(&self, name: &str, seq: i64) -> Option<Vec<u8>> {
        let g = self.ringbuffers.lock().unwrap();
        let r = g.get(name)?;
        if seq < r.head || seq > r.tail {
            return None;
        }
        let idx = seq
            .checked_sub(r.head)
            .and_then(|d| usize::try_from(d).ok())?;
        r.items.get(idx).cloned()
    }
    pub fn rb_size(&self, name: &str) -> i64 {
        self.ringbuffers
            .lock()
            .unwrap()
            .get(name)
            .map_or(0, |r| r.items.len() as i64)
    }
    pub fn rb_capacity(&self, name: &str) -> i64 {
        self.ringbuffers
            .lock()
            .unwrap()
            .get(name)
            .map_or(10_000, |r| r.cap)
    }
    pub fn rb_tail(&self, name: &str) -> i64 {
        self.ringbuffers
            .lock()
            .unwrap()
            .get(name)
            .map_or(-1, |r| r.tail)
    }
    pub fn rb_head(&self, name: &str) -> i64 {
        self.ringbuffers
            .lock()
            .unwrap()
            .get(name)
            .map_or(0, |r| r.head)
    }

    // ---- PNCounter (single-node: a plain counter + a logical clock) ----
    /// Monotonic per-process clock for this replica's CRDT timestamp.
    pub fn pn_tick(&self) -> i64 {
        use std::sync::atomic::{AtomicI64, Ordering};
        static CLOCK: AtomicI64 = AtomicI64::new(1);
        CLOCK.fetch_add(1, Ordering::Relaxed)
    }
    pub fn pn_get(&self, name: &str) -> i64 {
        *self.pncounters.lock().unwrap().get(name).unwrap_or(&0)
    }
    pub fn pn_add(&self, name: &str, delta: i64, get_before: bool) -> i64 {
        let ret = {
            let mut g = self.pncounters.lock().unwrap();
            let c = g.entry(name.to_string()).or_insert(0);
            let old = *c;
            *c = c.wrapping_add(delta);
            if get_before {
                old
            } else {
                *c
            }
        };
        self.emit_aux(AUX_PNCOUNTER, name);
        ret
    }

    /// Fold a 64-bit hash into the named CardinalityEstimator (HyperLogLog).
    pub fn hll_add(&self, name: &str, hash: u64) {
        self.hlls
            .lock()
            .unwrap()
            .entry(name.to_string())
            .or_default()
            .add(hash);
        self.emit_aux(AUX_HLL, name);
    }
    /// Estimated distinct count of the named CardinalityEstimator (0 if absent).
    pub fn hll_estimate(&self, name: &str) -> u64 {
        self.hlls
            .lock()
            .unwrap()
            .get(name)
            .map(|h| h.estimate())
            .unwrap_or(0)
    }

    // ---- FlakeIdGenerator: hand out monotonic id batches (base, increment=1, size) ----
    pub fn flake_batch(&self, name: &str, batch: i32) -> (i64, i64, i32) {
        let batch = batch.max(1);
        let base = {
            let mut g = self.flake.lock().unwrap();
            let next = g.entry(name.to_string()).or_insert(1);
            let base = *next;
            *next = next.saturating_add(batch as i64);
            base
        };
        self.emit_aux(AUX_FLAKE, name);
        (base, 1, batch)
    }

    // ---- Distributed List ----
    pub fn list_add(&self, name: &str, v: Vec<u8>) -> bool {
        self.lists
            .lock()
            .unwrap()
            .entry(name.to_string())
            .or_default()
            .push(v);
        self.emit_aux(AUX_LIST, name);
        true
    }
    pub fn list_get(&self, name: &str, index: i32) -> Option<Vec<u8>> {
        if index < 0 {
            return None;
        }
        self.lists
            .lock()
            .unwrap()
            .get(name)
            .and_then(|l| l.get(index as usize).cloned())
    }
    pub fn list_size(&self, name: &str) -> usize {
        self.lists.lock().unwrap().get(name).map_or(0, |l| l.len())
    }
    pub fn list_contains(&self, name: &str, v: &[u8]) -> bool {
        self.lists
            .lock()
            .unwrap()
            .get(name)
            .is_some_and(|l| l.iter().any(|x| x.as_slice() == v))
    }
    pub fn list_remove(&self, name: &str, v: &[u8]) -> bool {
        let removed = {
            let mut g = self.lists.lock().unwrap();
            g.get_mut(name)
                .and_then(|l| {
                    l.iter().position(|x| x.as_slice() == v).map(|i| {
                        l.remove(i);
                    })
                })
                .is_some()
        };
        if removed {
            self.emit_aux(AUX_LIST, name);
        }
        removed
    }
    pub fn list_get_all(&self, name: &str) -> Vec<Vec<u8>> {
        self.lists
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .unwrap_or_default()
    }
    pub fn list_clear(&self, name: &str) {
        if let Some(l) = self.lists.lock().unwrap().get_mut(name) {
            l.clear();
        }
        self.emit_aux(AUX_LIST, name);
    }
    pub fn list_is_empty(&self, name: &str) -> bool {
        self.list_size(name) == 0
    }

    // ---- Distributed Set ----
    pub fn set_add(&self, name: &str, v: Vec<u8>) -> bool {
        let added = self
            .sets
            .lock()
            .unwrap()
            .entry(name.to_string())
            .or_default()
            .insert(v);
        self.emit_aux(AUX_SET, name);
        added
    }
    pub fn set_remove(&self, name: &str, v: &[u8]) -> bool {
        let removed = self
            .sets
            .lock()
            .unwrap()
            .get_mut(name)
            .is_some_and(|s| s.remove(v));
        if removed {
            self.emit_aux(AUX_SET, name);
        }
        removed
    }
    pub fn set_contains(&self, name: &str, v: &[u8]) -> bool {
        self.sets
            .lock()
            .unwrap()
            .get(name)
            .is_some_and(|s| s.contains(v))
    }
    pub fn set_size(&self, name: &str) -> usize {
        self.sets.lock().unwrap().get(name).map_or(0, |s| s.len())
    }
    pub fn set_get_all(&self, name: &str) -> Vec<Vec<u8>> {
        self.sets
            .lock()
            .unwrap()
            .get(name)
            .map_or_else(Vec::new, |s| s.iter().cloned().collect())
    }
    pub fn set_clear(&self, name: &str) {
        if let Some(s) = self.sets.lock().unwrap().get_mut(name) {
            s.clear();
        }
        self.emit_aux(AUX_SET, name);
    }

    // ---- MultiMap (Set semantics) ----
    pub fn mm_put(&self, name: &str, key: Vec<u8>, value: Vec<u8>) -> bool {
        let added = {
            let mut g = self.multimaps.lock().unwrap();
            let values = g
                .entry(name.to_string())
                .or_default()
                .entry(key)
                .or_default();
            if values.contains(&value) {
                false
            } else {
                values.push(value);
                true
            }
        };
        self.emit_aux(AUX_MULTIMAP, name);
        added
    }
    pub fn mm_get(&self, name: &str, key: &[u8]) -> Vec<Vec<u8>> {
        self.multimaps
            .lock()
            .unwrap()
            .get(name)
            .and_then(|m| m.get(key))
            .cloned()
            .unwrap_or_default()
    }
    pub fn mm_remove(&self, name: &str, key: &[u8]) -> Vec<Vec<u8>> {
        let removed = self
            .multimaps
            .lock()
            .unwrap()
            .get_mut(name)
            .and_then(|m| m.remove(key))
            .unwrap_or_default();
        self.emit_aux(AUX_MULTIMAP, name);
        removed
    }
    pub fn mm_value_count(&self, name: &str, key: &[u8]) -> usize {
        self.multimaps
            .lock()
            .unwrap()
            .get(name)
            .and_then(|m| m.get(key))
            .map_or(0, |v| v.len())
    }
    pub fn mm_size(&self, name: &str) -> usize {
        self.multimaps
            .lock()
            .unwrap()
            .get(name)
            .map_or(0, |m| m.values().map(|v| v.len()).sum())
    }

    /// Install a `(name, key)` value-set (HA replication/migration). An empty set
    /// removes the key (and the map if it becomes empty).
    pub fn mm_install(&self, name: &str, key: Vec<u8>, values: Vec<Vec<u8>>) {
        let mut g = self.multimaps.lock().unwrap();
        if values.is_empty() {
            if let Some(m) = g.get_mut(name) {
                m.remove(&key);
                if m.is_empty() {
                    g.remove(name);
                }
            }
        } else {
            g.entry(name.to_string()).or_default().insert(key, values);
        }
    }

    /// Every `(name, key, values)` whose key maps to `partition` — the migration
    /// source for MultiMap (which is key-partitioned like IMap).
    pub fn mm_entries_for_partition(
        &self,
        partition: i32,
        count: i32,
    ) -> Vec<(String, Vec<u8>, Vec<Vec<u8>>)> {
        let mut out = Vec::new();
        for (name, m) in self.multimaps.lock().unwrap().iter() {
            for (key, values) in m.iter() {
                if serialization::partition_id(key, count) == partition {
                    out.push((name.clone(), key.clone(), values.clone()));
                }
            }
        }
        out
    }

    // ---- Distributed Queue ----
    pub fn queue_offer(&self, q: &str, v: Vec<u8>) -> bool {
        self.queues
            .lock()
            .unwrap()
            .entry(q.to_string())
            .or_default()
            .push_back(v);
        self.emit_aux(AUX_QUEUE, q);
        true
    }
    pub fn queue_poll(&self, q: &str) -> Option<Vec<u8>> {
        let out = self
            .queues
            .lock()
            .unwrap()
            .get_mut(q)
            .and_then(|d| d.pop_front());
        if out.is_some() {
            self.emit_aux(AUX_QUEUE, q);
        }
        out
    }
    pub fn queue_peek(&self, q: &str) -> Option<Vec<u8>> {
        self.queues.lock().unwrap().get(q)?.front().cloned()
    }
    pub fn queue_size(&self, q: &str) -> usize {
        self.queues.lock().unwrap().get(q).map_or(0, |d| d.len())
    }
    pub fn queue_remove(&self, q: &str, v: &[u8]) -> bool {
        let removed = {
            let mut g = self.queues.lock().unwrap();
            g.get_mut(q)
                .and_then(|d| {
                    d.iter()
                        .position(|x| x.as_slice() == v)
                        .map(|i| d.remove(i))
                })
                .is_some()
        };
        if removed {
            self.emit_aux(AUX_QUEUE, q);
        }
        removed
    }
    pub fn queue_contains(&self, q: &str, v: &[u8]) -> bool {
        self.queues
            .lock()
            .unwrap()
            .get(q)
            .is_some_and(|d| d.iter().any(|x| x.as_slice() == v))
    }
    pub fn queue_clear(&self, q: &str) {
        if let Some(d) = self.queues.lock().unwrap().get_mut(q) {
            d.clear();
        }
        self.emit_aux(AUX_QUEUE, q);
    }
    pub fn queue_is_empty(&self, q: &str) -> bool {
        self.queue_size(q) == 0
    }

    // ---- Auxiliary-structure HA: per-partition state snapshot / install ----

    /// Serialize every auxiliary structure whose name maps to `partition` into a
    /// single self-describing blob (for synchronous backup or migration), reusing
    /// the canonical [`Self::serialize_aux`] encoding for each structure.
    pub fn aux_state_for_partition(&self, partition: i32, count: i32) -> Vec<u8> {
        let on = |name: &str| partition_for_name(name, count) == partition;
        // NOTE: MultiMap is key-partitioned (like IMap), not name-partitioned, so
        // it is intentionally excluded from this name-based snapshot.
        let targets: Vec<(u8, Vec<String>)> = vec![
            (
                AUX_LIST,
                self.lists
                    .lock()
                    .unwrap()
                    .keys()
                    .filter(|k| on(k))
                    .cloned()
                    .collect(),
            ),
            (
                AUX_SET,
                self.sets
                    .lock()
                    .unwrap()
                    .keys()
                    .filter(|k| on(k))
                    .cloned()
                    .collect(),
            ),
            (
                AUX_QUEUE,
                self.queues
                    .lock()
                    .unwrap()
                    .keys()
                    .filter(|k| on(k))
                    .cloned()
                    .collect(),
            ),
            (
                AUX_RINGBUFFER,
                self.ringbuffers
                    .lock()
                    .unwrap()
                    .keys()
                    .filter(|k| on(k))
                    .cloned()
                    .collect(),
            ),
            (
                AUX_PNCOUNTER,
                self.pncounters
                    .lock()
                    .unwrap()
                    .keys()
                    .filter(|k| on(k))
                    .cloned()
                    .collect(),
            ),
            (
                AUX_FLAKE,
                self.flake
                    .lock()
                    .unwrap()
                    .keys()
                    .filter(|k| on(k))
                    .cloned()
                    .collect(),
            ),
            (
                AUX_HLL,
                self.hlls
                    .lock()
                    .unwrap()
                    .keys()
                    .filter(|k| on(k))
                    .cloned()
                    .collect(),
            ),
        ];

        let mut secs: Vec<u8> = Vec::new();
        let mut n: u32 = 0;
        for (kind, names) in targets {
            for name in names {
                let state = self.serialize_aux(kind, &name);
                secs.push(kind);
                put_blob(&mut secs, name.as_bytes());
                put_blob(&mut secs, &state);
                n += 1;
            }
        }

        let mut out = Vec::with_capacity(4 + secs.len());
        put_u32(&mut out, n);
        out.extend_from_slice(&secs);
        out
    }

    /// Install auxiliary structures from a blob produced by `aux_state_for_partition`,
    /// replacing each named structure via [`Self::install_aux`].
    pub fn install_aux_state(&self, bytes: &[u8]) {
        let mut r = AuxReader { b: bytes, pos: 0 };
        let Some(n) = r.u32() else { return };
        for _ in 0..n {
            let Some(kind) = r.u8() else { return };
            let Some(name) = r.string() else { return };
            let Some(state) = r.blob_slice() else { return };
            self.install_aux(kind, &name, state);
        }
    }
}
