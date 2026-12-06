use crate::{hll, GlobalEvictionPolicy, MemoryLimitExceeded, Store};
use std::collections::{HashMap, HashSet, VecDeque};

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
    pub(crate) items: VecDeque<Vec<u8>>,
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

#[inline]
pub(crate) fn vec_item_bytes(v: &[u8]) -> usize {
    v.len() + std::mem::size_of::<Vec<u8>>()
}

#[inline]
pub(crate) fn queue_entry_overhead(name: &str) -> usize {
    name.len() + std::mem::size_of::<VecDeque<Vec<u8>>>()
}

#[inline]
pub(crate) fn list_entry_overhead(name: &str) -> usize {
    name.len() + std::mem::size_of::<Vec<Vec<u8>>>()
}

#[inline]
pub(crate) fn set_entry_overhead(name: &str) -> usize {
    name.len() + std::mem::size_of::<HashSet<Vec<u8>>>()
}

#[inline]
pub(crate) fn mm_outer_overhead(name: &str) -> usize {
    name.len() + std::mem::size_of::<HashMap<Vec<u8>, Vec<Vec<u8>>>>()
}

#[inline]
pub(crate) fn mm_key_overhead(key: &[u8]) -> usize {
    key.len() + std::mem::size_of::<Vec<u8>>() + std::mem::size_of::<Vec<Vec<u8>>>()
}

#[inline]
pub(crate) fn rb_entry_overhead(name: &str) -> usize {
    name.len() + std::mem::size_of::<Ring>()
}

#[inline]
pub(crate) fn pn_entry_bytes(name: &str) -> usize {
    name.len() + std::mem::size_of::<i64>()
}

#[inline]
pub(crate) fn flake_entry_bytes(name: &str) -> usize {
    name.len() + std::mem::size_of::<i64>()
}

pub(crate) const HLL_BYTE_LEN: usize = 1 << 14;

#[inline]
pub(crate) fn hll_entry_bytes(name: &str) -> usize {
    name.len() + std::mem::size_of::<hll::Hll>() + HLL_BYTE_LEN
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
                let new_bytes = queue_entry_overhead(name)
                    + items.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
                let mut g = self.queues.lock().unwrap();
                let old_bytes = g.get(name).map_or(0, |q| {
                    queue_entry_overhead(name) + q.iter().map(|v| vec_item_bytes(v)).sum::<usize>()
                });
                g.insert(name.to_string(), items.into());
                self.apply_bytes_delta(new_bytes as isize - old_bytes as isize);
            }
            AUX_LIST => {
                let mut off = 0;
                let items = dec_vecs(data, &mut off);
                let new_bytes = list_entry_overhead(name)
                    + items.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
                let mut g = self.lists.lock().unwrap();
                let old_bytes = g.get(name).map_or(0, |l| {
                    list_entry_overhead(name) + l.iter().map(|v| vec_item_bytes(v)).sum::<usize>()
                });
                g.insert(name.to_string(), items);
                self.apply_bytes_delta(new_bytes as isize - old_bytes as isize);
            }
            AUX_SET => {
                let mut off = 0;
                let items = dec_vecs(data, &mut off);
                let set: HashSet<Vec<u8>> = items.into_iter().collect();
                let new_bytes =
                    set_entry_overhead(name) + set.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
                let mut g = self.sets.lock().unwrap();
                let old_bytes = g.get(name).map_or(0, |s| {
                    set_entry_overhead(name) + s.iter().map(|v| vec_item_bytes(v)).sum::<usize>()
                });
                g.insert(name.to_string(), set);
                self.apply_bytes_delta(new_bytes as isize - old_bytes as isize);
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
                let new_bytes = mm_outer_overhead(name)
                    + mm.iter()
                        .map(|(k, vs)| {
                            mm_key_overhead(k) + vs.iter().map(|v| vec_item_bytes(v)).sum::<usize>()
                        })
                        .sum::<usize>();
                let mut g = self.multimaps.lock().unwrap();
                let old_bytes = g.get(name).map_or(0, |old_mm| {
                    mm_outer_overhead(name)
                        + old_mm
                            .iter()
                            .map(|(k, vs)| {
                                mm_key_overhead(k)
                                    + vs.iter().map(|v| vec_item_bytes(v)).sum::<usize>()
                            })
                            .sum::<usize>()
                });
                g.insert(name.to_string(), mm);
                self.apply_bytes_delta(new_bytes as isize - old_bytes as isize);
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
                let new_bytes = rb_entry_overhead(name)
                    + items.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
                let mut g = self.ringbuffers.lock().unwrap();
                let old_bytes = g.get(name).map_or(0, |r| {
                    rb_entry_overhead(name)
                        + r.items.iter().map(|v| vec_item_bytes(v)).sum::<usize>()
                });
                g.insert(
                    name.to_string(),
                    Ring {
                        items: items.into(),
                        head,
                        tail,
                        cap,
                    },
                );
                self.apply_bytes_delta(new_bytes as isize - old_bytes as isize);
            }
            AUX_PNCOUNTER if data.len() >= 8 => {
                let v = i64::from_le_bytes(data[0..8].try_into().unwrap());
                let mut g = self.pncounters.lock().unwrap();
                if g.insert(name.to_string(), v).is_none() {
                    self.apply_bytes_delta(pn_entry_bytes(name) as isize);
                }
            }
            AUX_FLAKE if data.len() >= 8 => {
                let v = i64::from_le_bytes(data[0..8].try_into().unwrap());
                let mut g = self.flake.lock().unwrap();
                if g.insert(name.to_string(), v).is_none() {
                    self.apply_bytes_delta(flake_entry_bytes(name) as isize);
                }
            }
            AUX_HLL => {
                let h = hll::Hll::from_bytes(data);
                let new_bytes = hll_entry_bytes(name);
                let mut g = self.hlls.lock().unwrap();
                let old_bytes = g.get(name).map_or(0, |_| hll_entry_bytes(name));
                g.insert(name.to_string(), h);
                self.apply_bytes_delta(new_bytes as isize - old_bytes as isize);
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
        self.rb_add_checked(name, v, true, false)
            .expect("evict-only rb_add cannot reject")
            .expect("overwrite rb_add cannot return None")
    }
    pub fn try_rb_add(&self, name: &str, v: Vec<u8>) -> Result<i64, MemoryLimitExceeded> {
        self.rb_add_checked(name, v, false, false)
            .map(|opt| opt.expect("overwrite try_rb_add cannot return None"))
    }
    fn rb_add_checked(
        &self,
        name: &str,
        v: Vec<u8>,
        bypass_reject: bool,
        fail_on_full: bool,
    ) -> Result<Option<i64>, MemoryLimitExceeded> {
        let (has_limit, limit, policy) = self.memory_policy();
        let mut g = self.ringbuffers.lock().unwrap();
        let is_full = |g: &HashMap<String, Ring>| -> bool {
            fail_on_full
                && g.get(name)
                    .is_some_and(|r| r.cap > 0 && r.items.len() as i64 >= r.cap)
        };
        if is_full(&g) {
            return Ok(None);
        }
        let calc_delta = |g: &HashMap<String, Ring>| -> isize {
            match g.get(name) {
                None => (rb_entry_overhead(name) + vec_item_bytes(&v)) as isize,
                Some(r) => {
                    if r.cap > 0 && r.items.len() as i64 >= r.cap {
                        let evicted = r.items.front().map_or(0, |old| vec_item_bytes(old));
                        vec_item_bytes(&v) as isize - evicted as isize
                    } else {
                        vec_item_bytes(&v) as isize
                    }
                }
            }
        };
        if has_limit && policy != GlobalEvictionPolicy::None {
            let delta = calc_delta(&g);
            if delta > 0 && self.bytes_used_raw().saturating_add(delta as u64) > limit {
                if policy == GlobalEvictionPolicy::Reject {
                    if !bypass_reject {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                } else {
                    drop(g);
                    self.evict_shards_when_unlocked(delta as u64);
                    g = self.ringbuffers.lock().unwrap();
                    if is_full(&g) {
                        return Ok(None);
                    }
                    let delta2 = calc_delta(&g);
                    if !bypass_reject
                        && delta2 > 0
                        && self.bytes_used_raw().saturating_add(delta2 as u64) > limit
                    {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                }
            }
        }
        let is_new = !g.contains_key(name);
        let added = (if is_new { rb_entry_overhead(name) } else { 0 }) + vec_item_bytes(&v);
        let r = g.entry(name.to_string()).or_insert_with(|| Ring {
            items: VecDeque::new(),
            head: 0,
            tail: -1,
            cap: 10_000,
        });
        r.tail = r.tail.wrapping_add(1);
        r.items.push_back(v);
        let mut removed = 0usize;
        if r.cap > 0 && r.items.len() as i64 > r.cap {
            if let Some(old) = r.items.pop_front() {
                removed = vec_item_bytes(&old);
            }
            r.head = r.head.wrapping_add(1);
        }
        let tail = r.tail;
        self.apply_bytes_delta(added as isize - removed as isize);
        drop(g);
        self.emit_aux(AUX_RINGBUFFER, name);
        Ok(Some(tail))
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
    pub fn rb_remaining_capacity(&self, name: &str) -> i64 {
        self.ringbuffers
            .lock()
            .unwrap()
            .get(name)
            .map_or(10_000, |r| (r.cap - r.items.len() as i64).max(0))
    }
    pub fn rb_set_capacity(&self, name: &str, cap: i64) {
        let cap = cap.max(1);
        let mut g = self.ringbuffers.lock().unwrap();
        let is_new = !g.contains_key(name);
        let r = g.entry(name.to_string()).or_insert_with(|| Ring {
            items: VecDeque::new(),
            head: 0,
            tail: -1,
            cap,
        });
        r.cap = cap;
        let mut removed = 0usize;
        while r.items.len() as i64 > r.cap {
            if let Some(old) = r.items.pop_front() {
                removed += vec_item_bytes(&old);
            }
            r.head = r.head.wrapping_add(1);
        }
        let delta = (if is_new { rb_entry_overhead(name) } else { 0 }) as isize - removed as isize;
        self.apply_bytes_delta(delta);
        drop(g);
        self.emit_aux(AUX_RINGBUFFER, name);
    }
    pub fn try_rb_add_with_policy(
        &self,
        name: &str,
        v: Vec<u8>,
        overflow_policy: i32,
    ) -> Result<Option<i64>, MemoryLimitExceeded> {
        self.rb_add_checked(name, v, false, overflow_policy == 1)
    }
    pub fn try_rb_add_all(
        &self,
        name: &str,
        items: Vec<Vec<u8>>,
        overflow_policy: i32,
    ) -> Result<Option<i64>, MemoryLimitExceeded> {
        if items.is_empty() {
            return Ok(Some(self.rb_tail(name)));
        }
        let (has_limit, limit, policy) = self.memory_policy();
        let mut g = self.ringbuffers.lock().unwrap();
        let check_fail = |g: &HashMap<String, Ring>| -> bool {
            if overflow_policy != 1 {
                return false;
            }
            let (cur_len, cap) = g
                .get(name)
                .map_or((0i64, 10_000i64), |r| (r.items.len() as i64, r.cap));
            cap > 0 && cur_len.saturating_add(items.len() as i64) > cap
        };
        if check_fail(&g) {
            return Ok(None);
        }
        let calc_delta = |g: &HashMap<String, Ring>| -> isize {
            let (overhead, cap, cur_items) = match g.get(name) {
                None => (rb_entry_overhead(name), 10_000i64, None),
                Some(r) => (0usize, r.cap, Some(&r.items)),
            };
            let cap_usize = if cap > 0 { cap as usize } else { usize::MAX };
            let cur_len = cur_items.map_or(0, |q| q.len());
            let total = cur_len.saturating_add(items.len());
            let to_evict = total.saturating_sub(cap_usize);
            let mut evicted_bytes = 0usize;
            let mut rem_evict = to_evict;
            if let Some(q) = cur_items {
                for old in q.iter().take(rem_evict) {
                    evicted_bytes += vec_item_bytes(old);
                }
                rem_evict = rem_evict.saturating_sub(q.len());
            }
            let mut added_bytes = overhead;
            for it in items.iter().skip(rem_evict) {
                added_bytes += vec_item_bytes(it);
            }
            added_bytes as isize - evicted_bytes as isize
        };
        if has_limit && policy != GlobalEvictionPolicy::None {
            let delta = calc_delta(&g);
            if delta > 0 && self.bytes_used_raw().saturating_add(delta as u64) > limit {
                if policy == GlobalEvictionPolicy::Reject {
                    self.record_oom_rejection();
                    return Err(MemoryLimitExceeded);
                } else {
                    drop(g);
                    self.evict_shards_when_unlocked(delta as u64);
                    g = self.ringbuffers.lock().unwrap();
                    if check_fail(&g) {
                        return Ok(None);
                    }
                    let delta2 = calc_delta(&g);
                    if delta2 > 0 && self.bytes_used_raw().saturating_add(delta2 as u64) > limit {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                }
            }
        }
        let is_new = !g.contains_key(name);
        let r = g.entry(name.to_string()).or_insert_with(|| Ring {
            items: VecDeque::new(),
            head: 0,
            tail: -1,
            cap: 10_000,
        });
        let mut added = if is_new { rb_entry_overhead(name) } else { 0 };
        let mut removed = 0usize;
        for v in items {
            added += vec_item_bytes(&v);
            r.tail = r.tail.wrapping_add(1);
            r.items.push_back(v);
            if r.cap > 0 && r.items.len() as i64 > r.cap {
                if let Some(old) = r.items.pop_front() {
                    removed += vec_item_bytes(&old);
                }
                r.head = r.head.wrapping_add(1);
            }
        }
        let tail = r.tail;
        self.apply_bytes_delta(added as isize - removed as isize);
        drop(g);
        self.emit_aux(AUX_RINGBUFFER, name);
        Ok(Some(tail))
    }
    pub fn rb_read_one_checked(&self, name: &str, seq: i64) -> Result<Option<Vec<u8>>, i32> {
        if seq < 0 {
            return Err(23); // IllegalArgumentException
        }
        let g = self.ringbuffers.lock().unwrap();
        let (head, tail, items) = match g.get(name) {
            Some(r) => (r.head, r.tail, Some(&r.items)),
            None => (0, -1, None),
        };
        if seq < head {
            return Err(51); // StaleSequenceException
        }
        if seq > tail + 1 {
            return Err(23); // IllegalArgumentException
        }
        if seq == tail + 1 {
            return Ok(None);
        }
        let Some(idx) = seq.checked_sub(head).and_then(|d| usize::try_from(d).ok()) else {
            return Err(23);
        };
        Ok(items.and_then(|q| q.get(idx).cloned()))
    }
    pub fn rb_read_many(
        &self,
        name: &str,
        start_seq: i64,
        min_count: i32,
        max_count: i32,
        items_out: &mut Vec<Vec<u8>>,
        seqs_out: &mut Vec<i64>,
    ) -> Result<i64, i32> {
        if start_seq < 0 || min_count < 0 || max_count < min_count || max_count > 1000 {
            return Err(23);
        }
        let g = self.ringbuffers.lock().unwrap();
        let (head, tail, items) = match g.get(name) {
            Some(r) => (r.head, r.tail, Some(&r.items)),
            None => (0, -1, None),
        };
        if start_seq < head {
            return Err(51);
        }
        if start_seq > tail + 1 {
            return Err(23);
        }
        let available = (tail - start_seq + 1).max(0);
        if available < min_count as i64 {
            return Err(0); // Not ready yet -> caller parks waiter
        }
        let take = available.min(max_count as i64) as usize;
        items_out.reserve(take);
        seqs_out.reserve(take);
        let mut count = 0usize;
        if let Some(q) = items {
            let start_idx = (start_seq - head) as usize;
            for offset in 0..take {
                if let Some(val) = q.get(start_idx + offset) {
                    items_out.push(val.clone());
                    seqs_out.push(start_seq + offset as i64);
                    count += 1;
                }
            }
        }
        Ok(start_seq + count as i64)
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
        self.pn_add_checked(name, delta, get_before, true)
            .expect("evict-only pn_add cannot reject")
    }
    pub fn try_pn_add(
        &self,
        name: &str,
        delta: i64,
        get_before: bool,
    ) -> Result<i64, MemoryLimitExceeded> {
        self.pn_add_checked(name, delta, get_before, false)
    }
    fn pn_add_checked(
        &self,
        name: &str,
        delta: i64,
        get_before: bool,
        bypass_reject: bool,
    ) -> Result<i64, MemoryLimitExceeded> {
        let (has_limit, limit, policy) = self.memory_policy();
        let mut g = self.pncounters.lock().unwrap();
        if has_limit && policy != GlobalEvictionPolicy::None && !g.contains_key(name) {
            let needed = pn_entry_bytes(name) as u64;
            if self.bytes_used_raw().saturating_add(needed) > limit {
                if policy == GlobalEvictionPolicy::Reject {
                    if !bypass_reject {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                } else {
                    drop(g);
                    self.evict_shards_when_unlocked(needed);
                    g = self.pncounters.lock().unwrap();
                    if !bypass_reject
                        && !g.contains_key(name)
                        && self.bytes_used_raw().saturating_add(needed) > limit
                    {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                }
            }
        }
        let is_new = !g.contains_key(name);
        let c = g.entry(name.to_string()).or_insert(0);
        let old = *c;
        *c = c.wrapping_add(delta);
        let ret = if get_before { old } else { *c };
        if is_new {
            self.apply_bytes_delta(pn_entry_bytes(name) as isize);
        }
        drop(g);
        self.emit_aux(AUX_PNCOUNTER, name);
        Ok(ret)
    }

    /// Fold a 64-bit hash into the named CardinalityEstimator (HyperLogLog).
    pub fn hll_add(&self, name: &str, hash: u64) {
        self.hll_add_checked(name, hash, true)
            .expect("evict-only hll_add cannot reject");
    }
    pub fn try_hll_add(&self, name: &str, hash: u64) -> Result<(), MemoryLimitExceeded> {
        self.hll_add_checked(name, hash, false)
    }
    fn hll_add_checked(
        &self,
        name: &str,
        hash: u64,
        bypass_reject: bool,
    ) -> Result<(), MemoryLimitExceeded> {
        let (has_limit, limit, policy) = self.memory_policy();
        let mut g = self.hlls.lock().unwrap();
        if has_limit && policy != GlobalEvictionPolicy::None && !g.contains_key(name) {
            let needed = hll_entry_bytes(name) as u64;
            if self.bytes_used_raw().saturating_add(needed) > limit {
                if policy == GlobalEvictionPolicy::Reject {
                    if !bypass_reject {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                } else {
                    drop(g);
                    self.evict_shards_when_unlocked(needed);
                    g = self.hlls.lock().unwrap();
                    if !bypass_reject
                        && !g.contains_key(name)
                        && self.bytes_used_raw().saturating_add(needed) > limit
                    {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                }
            }
        }
        let is_new = !g.contains_key(name);
        g.entry(name.to_string()).or_default().add(hash);
        if is_new {
            self.apply_bytes_delta(hll_entry_bytes(name) as isize);
        }
        drop(g);
        self.emit_aux(AUX_HLL, name);
        Ok(())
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
            let is_new = !g.contains_key(name);
            let next = g.entry(name.to_string()).or_insert(1);
            let base = *next;
            *next = next.saturating_add(batch as i64);
            if is_new {
                self.apply_bytes_delta(flake_entry_bytes(name) as isize);
            }
            base
        };
        self.emit_aux(AUX_FLAKE, name);
        (base, 1, batch)
    }

    // ---- Distributed List ----
    pub fn list_add(&self, name: &str, v: Vec<u8>) -> bool {
        self.list_add_checked(name, v, true)
            .expect("evict-only list_add cannot reject")
    }
    pub fn try_list_add(&self, name: &str, v: Vec<u8>) -> Result<bool, MemoryLimitExceeded> {
        self.list_add_checked(name, v, false)
    }
    fn list_add_checked(
        &self,
        name: &str,
        v: Vec<u8>,
        bypass_reject: bool,
    ) -> Result<bool, MemoryLimitExceeded> {
        let (has_limit, limit, policy) = self.memory_policy();
        let mut g = self.lists.lock().unwrap();
        if has_limit && policy != GlobalEvictionPolicy::None {
            let overhead = if g.contains_key(name) {
                0
            } else {
                list_entry_overhead(name)
            };
            let needed = (overhead + vec_item_bytes(&v)) as u64;
            if self.bytes_used_raw().saturating_add(needed) > limit {
                if policy == GlobalEvictionPolicy::Reject {
                    if !bypass_reject {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                } else {
                    drop(g);
                    self.evict_shards_when_unlocked(needed);
                    g = self.lists.lock().unwrap();
                    let overhead = if g.contains_key(name) {
                        0
                    } else {
                        list_entry_overhead(name)
                    };
                    let needed2 = (overhead + vec_item_bytes(&v)) as u64;
                    if !bypass_reject && self.bytes_used_raw().saturating_add(needed2) > limit {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                }
            }
        }
        let is_new = !g.contains_key(name);
        let added = (if is_new { list_entry_overhead(name) } else { 0 }) + vec_item_bytes(&v);
        g.entry(name.to_string()).or_default().push(v);
        self.apply_bytes_delta(added as isize);
        drop(g);
        self.emit_aux(AUX_LIST, name);
        Ok(true)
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
            let out = g.get_mut(name).and_then(|l| {
                l.iter()
                    .position(|x| x.as_slice() == v)
                    .map(|i| l.remove(i))
            });
            if let Some(ref item) = out {
                self.apply_bytes_delta(-(vec_item_bytes(item) as isize));
            }
            out.is_some()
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
        {
            let mut g = self.lists.lock().unwrap();
            if let Some(l) = g.get_mut(name) {
                let freed: usize = l.iter().map(|v| vec_item_bytes(v)).sum();
                l.clear();
                self.apply_bytes_delta(-(freed as isize));
            }
        }
        self.emit_aux(AUX_LIST, name);
    }
    pub fn list_is_empty(&self, name: &str) -> bool {
        self.list_size(name) == 0
    }

    // ---- Distributed Set ----
    pub fn set_add(&self, name: &str, v: Vec<u8>) -> bool {
        self.set_add_checked(name, v, true)
            .expect("evict-only set_add cannot reject")
    }
    pub fn try_set_add(&self, name: &str, v: Vec<u8>) -> Result<bool, MemoryLimitExceeded> {
        self.set_add_checked(name, v, false)
    }
    fn set_add_checked(
        &self,
        name: &str,
        v: Vec<u8>,
        bypass_reject: bool,
    ) -> Result<bool, MemoryLimitExceeded> {
        let (has_limit, limit, policy) = self.memory_policy();
        let mut g = self.sets.lock().unwrap();
        if g.get(name).is_some_and(|s| s.contains(&v)) {
            drop(g);
            self.emit_aux(AUX_SET, name);
            return Ok(false);
        }
        if has_limit && policy != GlobalEvictionPolicy::None {
            let overhead = if g.contains_key(name) {
                0
            } else {
                set_entry_overhead(name)
            };
            let needed = (overhead + vec_item_bytes(&v)) as u64;
            if self.bytes_used_raw().saturating_add(needed) > limit {
                if policy == GlobalEvictionPolicy::Reject {
                    if !bypass_reject {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                } else {
                    drop(g);
                    self.evict_shards_when_unlocked(needed);
                    g = self.sets.lock().unwrap();
                    if g.get(name).is_some_and(|s| s.contains(&v)) {
                        drop(g);
                        self.emit_aux(AUX_SET, name);
                        return Ok(false);
                    }
                    let overhead = if g.contains_key(name) {
                        0
                    } else {
                        set_entry_overhead(name)
                    };
                    let needed2 = (overhead + vec_item_bytes(&v)) as u64;
                    if !bypass_reject && self.bytes_used_raw().saturating_add(needed2) > limit {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                }
            }
        }
        let is_new = !g.contains_key(name);
        let item_bytes = vec_item_bytes(&v);
        let added = g.entry(name.to_string()).or_default().insert(v);
        let delta = (if is_new { set_entry_overhead(name) } else { 0 })
            + if added { item_bytes } else { 0 };
        self.apply_bytes_delta(delta as isize);
        drop(g);
        self.emit_aux(AUX_SET, name);
        Ok(added)
    }
    pub fn set_remove(&self, name: &str, v: &[u8]) -> bool {
        let removed = {
            let mut g = self.sets.lock().unwrap();
            let r = g.get_mut(name).is_some_and(|s| s.remove(v));
            if r {
                self.apply_bytes_delta(-(vec_item_bytes(v) as isize));
            }
            r
        };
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
        {
            let mut g = self.sets.lock().unwrap();
            if let Some(s) = g.get_mut(name) {
                let freed: usize = s.iter().map(|v| vec_item_bytes(v)).sum();
                s.clear();
                self.apply_bytes_delta(-(freed as isize));
            }
        }
        self.emit_aux(AUX_SET, name);
    }

    // ---- MultiMap (Set semantics) ----
    pub fn mm_put(&self, name: &str, key: Vec<u8>, value: Vec<u8>) -> bool {
        self.mm_put_checked(name, key, value, true)
            .expect("evict-only mm_put cannot reject")
    }
    pub fn try_mm_put(
        &self,
        name: &str,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<bool, MemoryLimitExceeded> {
        self.mm_put_checked(name, key, value, false)
    }
    fn mm_put_checked(
        &self,
        name: &str,
        key: Vec<u8>,
        value: Vec<u8>,
        bypass_reject: bool,
    ) -> Result<bool, MemoryLimitExceeded> {
        let (has_limit, limit, policy) = self.memory_policy();
        let mut g = self.multimaps.lock().unwrap();
        if g.get(name)
            .and_then(|m| m.get(&key))
            .is_some_and(|vs| vs.contains(&value))
        {
            drop(g);
            self.emit_aux(AUX_MULTIMAP, name);
            return Ok(false);
        }
        let calc_needed = |g: &crate::MultiMapTable| -> u64 {
            let outer = match g.get(name) {
                None => mm_outer_overhead(name) + mm_key_overhead(&key),
                Some(m) => {
                    if m.contains_key(&key) {
                        0
                    } else {
                        mm_key_overhead(&key)
                    }
                }
            };
            (outer + vec_item_bytes(&value)) as u64
        };
        if has_limit && policy != GlobalEvictionPolicy::None {
            let needed = calc_needed(&g);
            if self.bytes_used_raw().saturating_add(needed) > limit {
                if policy == GlobalEvictionPolicy::Reject {
                    if !bypass_reject {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                } else {
                    drop(g);
                    self.evict_shards_when_unlocked(needed);
                    g = self.multimaps.lock().unwrap();
                    if g.get(name)
                        .and_then(|m| m.get(&key))
                        .is_some_and(|vs| vs.contains(&value))
                    {
                        drop(g);
                        self.emit_aux(AUX_MULTIMAP, name);
                        return Ok(false);
                    }
                    let needed2 = calc_needed(&g);
                    if !bypass_reject && self.bytes_used_raw().saturating_add(needed2) > limit {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                }
            }
        }
        let added_bytes = calc_needed(&g);
        let values = g
            .entry(name.to_string())
            .or_default()
            .entry(key)
            .or_default();
        values.push(value);
        self.apply_bytes_delta(added_bytes as isize);
        drop(g);
        self.emit_aux(AUX_MULTIMAP, name);
        Ok(true)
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
        let removed = {
            let mut g = self.multimaps.lock().unwrap();
            let out = g.get_mut(name).and_then(|m| m.remove(key));
            if let Some(ref vs) = out {
                let freed =
                    mm_key_overhead(key) + vs.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
                self.apply_bytes_delta(-(freed as isize));
            }
            out.unwrap_or_default()
        };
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
                let mut freed = 0usize;
                if let Some(old_vs) = m.remove(&key) {
                    freed += mm_key_overhead(&key)
                        + old_vs.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
                }
                if m.is_empty() {
                    g.remove(name);
                    freed += mm_outer_overhead(name);
                }
                self.apply_bytes_delta(-(freed as isize));
            }
        } else {
            let new_vals_bytes = values.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
            let is_new_outer = !g.contains_key(name);
            let m = g.entry(name.to_string()).or_default();
            let delta = match m.insert(key.clone(), values) {
                None => {
                    (if is_new_outer {
                        mm_outer_overhead(name)
                    } else {
                        0
                    } + mm_key_overhead(&key)
                        + new_vals_bytes) as isize
                }
                Some(old_vs) => {
                    let old_vals_bytes = old_vs.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
                    new_vals_bytes as isize - old_vals_bytes as isize
                }
            };
            self.apply_bytes_delta(delta);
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
        self.queue_offer_checked(q, v, true)
            .expect("evict-only queue_offer cannot reject")
    }
    pub fn try_queue_offer(&self, q: &str, v: Vec<u8>) -> Result<bool, MemoryLimitExceeded> {
        self.queue_offer_checked(q, v, false)
    }
    fn queue_offer_checked(
        &self,
        q: &str,
        v: Vec<u8>,
        bypass_reject: bool,
    ) -> Result<bool, MemoryLimitExceeded> {
        let (has_limit, limit, policy) = self.memory_policy();
        let mut g = self.queues.lock().unwrap();
        if has_limit && policy != GlobalEvictionPolicy::None {
            let overhead = if g.contains_key(q) {
                0
            } else {
                queue_entry_overhead(q)
            };
            let needed = (overhead + vec_item_bytes(&v)) as u64;
            if self.bytes_used_raw().saturating_add(needed) > limit {
                if policy == GlobalEvictionPolicy::Reject {
                    if !bypass_reject {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                } else {
                    drop(g);
                    self.evict_shards_when_unlocked(needed);
                    g = self.queues.lock().unwrap();
                    let overhead = if g.contains_key(q) {
                        0
                    } else {
                        queue_entry_overhead(q)
                    };
                    let needed2 = (overhead + vec_item_bytes(&v)) as u64;
                    if !bypass_reject && self.bytes_used_raw().saturating_add(needed2) > limit {
                        self.record_oom_rejection();
                        return Err(MemoryLimitExceeded);
                    }
                }
            }
        }
        let is_new = !g.contains_key(q);
        let added = (if is_new { queue_entry_overhead(q) } else { 0 }) + vec_item_bytes(&v);
        g.entry(q.to_string()).or_default().push_back(v);
        self.apply_bytes_delta(added as isize);
        drop(g);
        self.emit_aux(AUX_QUEUE, q);
        Ok(true)
    }
    pub fn queue_poll(&self, q: &str) -> Option<Vec<u8>> {
        let out = {
            let mut g = self.queues.lock().unwrap();
            let item = g.get_mut(q).and_then(|d| d.pop_front());
            if let Some(ref v) = item {
                self.apply_bytes_delta(-(vec_item_bytes(v) as isize));
            }
            item
        };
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
            let out = g.get_mut(q).and_then(|d| {
                d.iter()
                    .position(|x| x.as_slice() == v)
                    .map(|i| d.remove(i))
            });
            if let Some(Some(ref item)) = out {
                self.apply_bytes_delta(-(vec_item_bytes(item) as isize));
            }
            out.is_some()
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
        {
            let mut g = self.queues.lock().unwrap();
            if let Some(d) = g.get_mut(q) {
                let freed: usize = d.iter().map(|v| vec_item_bytes(v)).sum();
                d.clear();
                self.apply_bytes_delta(-(freed as isize));
            }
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
