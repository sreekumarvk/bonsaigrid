//! WAN consumer: apply an inbound batch to the local store via
//! `apply_wan_with_policy` / `apply_wan_clear` / `install_aux` (loop-free
//! because none of those methods re-emit to `wan_sink`).

use crate::record::{WanOp, WanRecord};
use std::collections::HashMap;
use store::{Store, WanMergePolicy, WanOpRef};

/// Stateful WAN consumer tracking the highest applied HLC stamp per auxiliary
/// structure and per cleared map so stale out-of-order WAN batches cannot
/// overwrite newer state, and honoring the configured [`WanMergePolicy`].
#[derive(Default)]
pub struct WanConsumer {
    aux_stamps: HashMap<(u8, String), u64>,
    clear_stamps: HashMap<String, u64>,
    policy: WanMergePolicy,
}

impl WanConsumer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_policy(policy: WanMergePolicy) -> Self {
        Self {
            aux_stamps: HashMap::new(),
            clear_stamps: HashMap::new(),
            policy,
        }
    }

    pub fn policy(&self) -> WanMergePolicy {
        self.policy
    }

    pub fn apply_batch(&mut self, store: &Store, records: &[WanRecord]) {
        self.apply_batch_with_hits(store, records, None);
    }

    pub fn apply_batch_with_hits(
        &mut self,
        store: &Store,
        records: &[WanRecord],
        hits: Option<&[u32]>,
    ) {
        if self.policy == WanMergePolicy::Discard {
            return;
        }
        for (idx, r) in records.iter().enumerate() {
            match r.op {
                WanOp::Aux(kind) => {
                    if self.policy != WanMergePolicy::PassThrough {
                        let key = (kind, r.map.clone());
                        let prev = self.aux_stamps.get(&key).copied().unwrap_or(0);
                        if prev > 0 && r.stamp <= prev {
                            continue;
                        }
                        self.aux_stamps.insert(key, r.stamp);
                    }
                    store.observe_stamp(r.stamp);
                    store.install_aux(kind, &r.map, &r.value);
                }
                WanOp::Put => {
                    let h = hits.and_then(|hs| hs.get(idx).copied()).unwrap_or(1);
                    store.apply_wan_with_policy(
                        &r.map,
                        &r.key,
                        r.stamp,
                        WanOpRef::Put {
                            value: &r.value,
                            ttl_ms: r.ttl_ms,
                            hits: h,
                        },
                        self.policy,
                    );
                }
                WanOp::Remove => {
                    store.apply_wan_with_policy(
                        &r.map,
                        &r.key,
                        r.stamp,
                        WanOpRef::Remove,
                        self.policy,
                    );
                }
                WanOp::MapClear => {
                    if self.policy == WanMergePolicy::PutIfAbsent {
                        continue;
                    }
                    if self.policy == WanMergePolicy::PassThrough {
                        store.apply_wan_clear(&r.map, r.stamp);
                        continue;
                    }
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
