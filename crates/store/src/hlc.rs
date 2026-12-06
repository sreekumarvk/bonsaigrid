use crate::Store;

/// Maximum forward physical-clock drift (in ms) accepted from an external HLC
/// stamp before clamping to `local_phys_ms + MAX_HLC_DRIFT_MS`.
pub const MAX_HLC_DRIFT_MS: u64 = 60_000;

// HLC update-stamp layout (high → low): `physical_ms:41 | counter:16 | member:7`.
// Physical time dominates so LatestUpdate merges resolve by real time; the
// counter is the cross-member causal tiebreak (advanced when a peer stamp is
// observed); member id is the final deterministic tiebreak within one tick.
const STAMP_MEMBER_BITS: u32 = 7;
const STAMP_MEMBER_MASK: u64 = 0x7F;
const STAMP_COUNTER_BITS: u32 = 16;
const STAMP_PHYS_BITS: u32 = 41;
const MAX_PHYS_MS: u64 = (1u64 << STAMP_PHYS_BITS) - 1;
const MAX_CLOCK: u64 = (1u64 << (STAMP_PHYS_BITS + STAMP_COUNTER_BITS)) - 1;

/// Wall-clock milliseconds since the Unix epoch — the physical component of an
/// HLC stamp. Unlike `now_ms` (monotonic-since-start, for TTL), this is
/// comparable *across members*, which LatestUpdate merge requires. It is the one
/// deliberate wall-clock read on the write path (a vDSO call, no allocation).
fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl Store {
    /// A fresh update stamp for the current wall-clock millisecond. Stamps are
    /// monotonic per member and time-ordered across members, so a later write
    /// always outranks an earlier one under LatestUpdate merge (regardless of
    /// which member produced it).
    pub fn next_stamp(&self) -> u64 {
        self.next_stamp_at(wall_ms())
    }

    /// Produce the next stamp for an explicit physical millisecond. Split out so
    /// the merge/failover simulations can drive time deterministically. Applies
    /// the HLC rule over the combined `ms|counter` clock: advance to `phys_ms`
    /// when it moves forward, otherwise bump the logical counter — so the stamp
    /// is always strictly greater than the previous one on this member, and
    /// (via [`observe_stamp`](Self::observe_stamp)) than any peer stamp seen.
    pub fn next_stamp_at(&self, phys_ms: u64) -> u64 {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        let clamped_ms = phys_ms.min(MAX_PHYS_MS);
        let now_clock = clamped_ms << STAMP_COUNTER_BITS; // (ms|counter) with counter=0
        let member_bits = self.member_id & STAMP_MEMBER_MASK;
        loop {
            let prev = self.stamp_seq.load(Acquire);
            let prev_clock = prev >> STAMP_MEMBER_BITS;
            // HLC: take the later of physical time and one past the last logical
            // clock (the +1 bumps the counter, carrying into ms if it overflows,
            // clamped to the 41-bit physical range).
            let bumped = prev_clock.saturating_add(1).min(MAX_CLOCK);
            let new_clock = std::cmp::max(bumped, now_clock);
            let cand = (new_clock << STAMP_MEMBER_BITS) | member_bits;
            if self
                .stamp_seq
                .compare_exchange_weak(prev, cand, AcqRel, Acquire)
                .is_ok()
            {
                return cand;
            }
        }
    }

    /// Absorb a stamp observed from another member (HLC receive rule): advance
    /// this member's clock so its next stamp strictly exceeds `external`.
    /// Forward drift beyond `MAX_HLC_DRIFT_MS` ahead of the local wall clock
    /// is clamped, and 41-bit overflow is guarded.
    pub fn observe_stamp(&self, external: u64) {
        self.observe_stamp_at(external, wall_ms());
    }

    /// Deterministic variant of [`observe_stamp`](Self::observe_stamp) using an
    /// explicit `local_phys_ms` for drift clamping.
    pub fn observe_stamp_at(&self, external: u64, local_phys_ms: u64) {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        let clamped_local = local_phys_ms.min(MAX_PHYS_MS);
        let max_ms = clamped_local
            .saturating_add(MAX_HLC_DRIFT_MS)
            .min(MAX_PHYS_MS);
        let raw_clock = external >> STAMP_MEMBER_BITS;
        let raw_ms = raw_clock >> STAMP_COUNTER_BITS;
        let ext_clock = if raw_ms > max_ms {
            max_ms << STAMP_COUNTER_BITS
        } else {
            raw_clock
        };
        let member_bits = self.member_id & STAMP_MEMBER_MASK;
        loop {
            let prev = self.stamp_seq.load(Acquire);
            if prev >> STAMP_MEMBER_BITS >= ext_clock {
                return; // already ahead of (or level with) the observed clock
            }
            let cand = (ext_clock << STAMP_MEMBER_BITS) | member_bits;
            if self
                .stamp_seq
                .compare_exchange_weak(prev, cand, AcqRel, Acquire)
                .is_ok()
            {
                return;
            }
        }
    }
}
