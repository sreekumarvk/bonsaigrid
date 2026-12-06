use crate::Store;
use std::collections::VecDeque;

pub(crate) struct LockState {
    owner: i64,
    owner_conn_id: Option<u64>,
    count: u32,
    waiters: VecDeque<(u64, i64, i64)>, // (conn_id, correlation_id, thread_id)
}

#[inline]
pub(crate) fn lock_entry_bytes(map: &str, key: &[u8]) -> usize {
    map.len() + key.len() + std::mem::size_of::<(String, Vec<u8>, LockState)>()
}

#[inline]
pub(crate) fn lock_waiter_bytes() -> usize {
    std::mem::size_of::<(u64, i64, i64)>()
}

impl Store {
    // ---- Per-key locking ----
    pub fn try_lock(&self, map: &str, key: &[u8], tid: i64) -> bool {
        self.try_lock_inner(map, key, tid, None)
    }

    /// Connection-scoped `try_lock` so disconnects via [`Self::unlock_conn`]
    /// release the lock cleanly.
    pub fn try_lock_conn(&self, map: &str, key: &[u8], tid: i64, conn_id: u64) -> bool {
        self.try_lock_inner(map, key, tid, Some(conn_id))
    }

    fn try_lock_inner(&self, map: &str, key: &[u8], tid: i64, conn_id: Option<u64>) -> bool {
        let mut g = self.locks.lock().unwrap();
        let k = (map.to_string(), key.to_vec());
        match g.get_mut(&k) {
            Some(s) => {
                if s.owner == tid
                    && (conn_id.is_none() || s.owner_conn_id.is_none_or(|c| Some(c) == conn_id))
                {
                    s.count = s.count.saturating_add(1); // reentrant
                    if s.owner_conn_id.is_none() {
                        s.owner_conn_id = conn_id;
                    }
                    true
                } else {
                    false
                }
            }
            None => {
                g.insert(
                    k,
                    LockState {
                        owner: tid,
                        owner_conn_id: conn_id,
                        count: 1,
                        waiters: VecDeque::new(),
                    },
                );
                self.apply_bytes_delta(lock_entry_bytes(map, key) as isize);
                true
            }
        }
    }

    /// Blocking lock: grant immediately if free/reentrant (returns true), else
    /// queue (conn_id, corr) and return false — the caller defers its response
    /// until granted on a later unlock.
    pub fn lock_or_wait(&self, map: &str, key: &[u8], tid: i64, conn_id: u64, corr: i64) -> bool {
        let mut g = self.locks.lock().unwrap();
        let k = (map.to_string(), key.to_vec());
        match g.get_mut(&k) {
            Some(s) => {
                if s.owner == tid && s.owner_conn_id.is_none_or(|c| c == conn_id) {
                    s.count = s.count.saturating_add(1);
                    if s.owner_conn_id.is_none() {
                        s.owner_conn_id = Some(conn_id);
                    }
                    true
                } else {
                    s.waiters.push_back((conn_id, corr, tid));
                    self.apply_bytes_delta(lock_waiter_bytes() as isize);
                    false
                }
            }
            None => {
                g.insert(
                    k,
                    LockState {
                        owner: tid,
                        owner_conn_id: Some(conn_id),
                        count: 1,
                        waiters: VecDeque::new(),
                    },
                );
                self.apply_bytes_delta(lock_entry_bytes(map, key) as isize);
                true
            }
        }
    }

    /// Release; if a waiter is granted, returns (conn_id, corr) to wake.
    pub fn unlock(&self, map: &str, key: &[u8], tid: i64) -> Option<(u64, i64)> {
        let mut g = self.locks.lock().unwrap();
        let k = (map.to_string(), key.to_vec());
        if let Some(s) = g.get_mut(&k) {
            if s.owner == tid {
                s.count = s.count.saturating_sub(1);
                if s.count == 0 {
                    if let Some((c, corr, wtid)) = s.waiters.pop_front() {
                        s.owner = wtid;
                        s.owner_conn_id = Some(c);
                        s.count = 1;
                        self.apply_bytes_delta(-(lock_waiter_bytes() as isize));
                        return Some((c, corr));
                    }
                    g.remove(&k);
                    self.apply_bytes_delta(-(lock_entry_bytes(map, key) as isize));
                }
            }
        }
        None
    }

    pub fn is_locked(&self, map: &str, key: &[u8]) -> bool {
        self.locks
            .lock()
            .unwrap()
            .contains_key(&(map.to_string(), key.to_vec()))
    }

    pub fn force_unlock(&self, map: &str, key: &[u8]) -> Option<(u64, i64)> {
        let mut g = self.locks.lock().unwrap();
        let k = (map.to_string(), key.to_vec());
        if let Some(s) = g.get_mut(&k) {
            if let Some((c, corr, wtid)) = s.waiters.pop_front() {
                s.owner = wtid;
                s.owner_conn_id = Some(c);
                s.count = 1;
                self.apply_bytes_delta(-(lock_waiter_bytes() as isize));
                return Some((c, corr));
            }
            g.remove(&k);
            self.apply_bytes_delta(-(lock_entry_bytes(map, key) as isize));
        }
        None
    }

    /// Release all locks owned by `conn_id` and remove any queued waiters from
    /// `conn_id`. Returns `(waiter_conn_id, waiter_corr)` for every waiting
    /// client granted a newly-released lock.
    pub fn unlock_conn(&self, conn_id: u64) -> Vec<(u64, i64)> {
        let mut g = self.locks.lock().unwrap();
        let mut woken = Vec::new();
        let mut freed_bytes = 0usize;
        let keys: Vec<(String, Vec<u8>)> = g.keys().cloned().collect();
        for k in keys {
            if let Some(s) = g.get_mut(&k) {
                let before_waiters = s.waiters.len();
                s.waiters.retain(|&(c, _, _)| c != conn_id);
                freed_bytes += (before_waiters - s.waiters.len()) * lock_waiter_bytes();
                if s.owner_conn_id == Some(conn_id) {
                    if let Some((wc, wcorr, wtid)) = s.waiters.pop_front() {
                        s.owner = wtid;
                        s.owner_conn_id = Some(wc);
                        s.count = 1;
                        freed_bytes += lock_waiter_bytes();
                        woken.push((wc, wcorr));
                    } else {
                        freed_bytes += lock_entry_bytes(&k.0, &k.1);
                        g.remove(&k);
                    }
                }
            }
        }
        if freed_bytes > 0 {
            self.apply_bytes_delta(-(freed_bytes as isize));
        }
        woken
    }
}

#[cfg(test)]
impl Store {
    pub(crate) fn recompute_aux_and_lock_bytes(&self) -> usize {
        use crate::aux::*;
        let mut total = 0usize;
        for (name, q) in self.queues.lock().unwrap().iter() {
            total +=
                queue_entry_overhead(name) + q.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
        }
        for (name, l) in self.lists.lock().unwrap().iter() {
            total += list_entry_overhead(name) + l.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
        }
        for (name, s) in self.sets.lock().unwrap().iter() {
            total += set_entry_overhead(name) + s.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
        }
        for (name, mm) in self.multimaps.lock().unwrap().iter() {
            total += mm_outer_overhead(name)
                + mm.iter()
                    .map(|(k, vs)| {
                        mm_key_overhead(k) + vs.iter().map(|v| vec_item_bytes(v)).sum::<usize>()
                    })
                    .sum::<usize>();
        }
        for (name, r) in self.ringbuffers.lock().unwrap().iter() {
            total +=
                rb_entry_overhead(name) + r.items.iter().map(|v| vec_item_bytes(v)).sum::<usize>();
        }
        for name in self.pncounters.lock().unwrap().keys() {
            total += pn_entry_bytes(name);
        }
        for name in self.flake.lock().unwrap().keys() {
            total += flake_entry_bytes(name);
        }
        for name in self.hlls.lock().unwrap().keys() {
            total += hll_entry_bytes(name);
        }
        for ((m, k), s) in self.locks.lock().unwrap().iter() {
            total += lock_entry_bytes(m, k) + s.waiters.len() * lock_waiter_bytes();
        }
        total
    }
}
