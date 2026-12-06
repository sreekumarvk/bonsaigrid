//! WAN consumer: apply an inbound batch to the local store via `apply_wan`
//! with HLC merge, tombstone, clear, and aux-stamp checks (loop-free because
//! `apply_wan` / `apply_wan_clear` / `install_aux` never re-emit to WAN).

use crate::record::{WanOp, WanRecord};
use std::collections::HashMap;
use store::Store;

/// Stateful WAN consumer tracking the highest applied HLC stamp per auxiliary
/// structure and per cleared map so stale out-of-order WAN batches cannot
/// overwrite newer state.
#[derive(Default)]
pub struct WanConsumer {
    aux_stamps: HashMap<(u8, String), u64>,
    clear_stamps: HashMap<String, u64>,
}

impl WanConsumer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply_batch(&mut self, store: &Store, records: &[WanRecord]) {
        for r in records {
            match r.op {
                WanOp::Aux(kind) => {
                    let key = (kind, r.map.clone());
                    let prev = self.aux_stamps.get(&key).copied().unwrap_or(0);
                    if prev > 0 && r.stamp <= prev {
                        continue;
                    }
                    store.observe_stamp(r.stamp);
                    store.install_aux(kind, &r.map, &r.value);
                    self.aux_stamps.insert(key, r.stamp);
                }
                WanOp::Put => {
                    store.apply_wan(true, &r.map, &r.key, &r.value, r.ttl_ms, r.stamp);
                }
                WanOp::Remove => {
                    store.apply_wan(false, &r.map, &r.key, &r.value, r.ttl_ms, r.stamp);
                }
                WanOp::MapClear => {
                    let prev = self.clear_stamps.get(&r.map).copied().unwrap_or(0);
                    if prev > 0 && r.stamp <= prev {
                        continue;
                    }
                    // Preserve any live entries in `r.map` whose stamp strictly exceeds
                    // this clear's HLC stamp (`clear_merge`).
                    let newer: Vec<_> = store
                        .all_entries_with_ttl()
                        .into_iter()
                        .filter(|(m, _, _, _, s)| m == &r.map && *s > r.stamp)
                        .collect();
                    store.apply_wan_clear(&r.map, r.stamp);
                    for (m, k, v, ttl, s) in newer {
                        store.put_stamped(&m, k, v, ttl, s);
                    }
                    self.clear_stamps.insert(r.map.clone(), r.stamp);
                }
            }
        }
    }
}

/// Apply one inbound WAN batch using HLC stamp checks.
pub fn apply_batch(store: &Store, records: &[WanRecord]) {
    let mut consumer = WanConsumer::new();
    consumer.apply_batch(store, records);
}
