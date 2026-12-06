//! Size-classed slab allocator. Bytes live in contiguous per-class arenas with
//! O(1) free-list reclamation — no per-entry heap allocation, no `malloc`
//! metadata or capacity slack per object. Objects larger than the biggest class
//! fall back to an overflow list (rare).
//!
//! Increment-1 simplification: a class arena doubles when exhausted (amortized).
//! Increment 2/3 will pre-size and hard-cap per the zero-allocation guardrail.

const CLASSES: &[usize] = &[
    8, 16, 24, 32, 48, 64, 96, 128, 192, 256, 384, 512, 768, 1024, 1536, 2048, 3072, 4096, 6144,
    8192,
];
const OVERFLOW: u16 = u16::MAX;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Handle {
    pub class: u16,
    pub slot: u32,
}

struct SizeClass {
    obj: usize,
    bytes: Vec<u8>,
    free: Vec<u32>,
    allocated: Vec<u64>,
    used: u32,
    cap: u32,
}

impl SizeClass {
    fn new(obj: usize, cap: u32) -> Self {
        let words = (cap as usize).div_ceil(64);
        SizeClass {
            obj,
            bytes: vec![0u8; obj * cap as usize],
            free: Vec::new(),
            allocated: vec![0u64; words],
            used: 0,
            cap,
        }
    }

    fn is_allocated(&self, slot: u32) -> bool {
        let word = (slot as usize) / 64;
        let bit = (slot as usize) % 64;
        self.allocated
            .get(word)
            .is_some_and(|w| (w & (1u64 << bit)) != 0)
    }

    fn set_allocated(&mut self, slot: u32, val: bool) {
        let word = (slot as usize) / 64;
        let bit = (slot as usize) % 64;
        if word >= self.allocated.len() {
            self.allocated.resize(word + 1, 0);
        }
        if val {
            self.allocated[word] |= 1u64 << bit;
        } else {
            self.allocated[word] &= !(1u64 << bit);
        }
    }

    fn try_alloc(&mut self) -> Option<u32> {
        if let Some(s) = self.free.pop() {
            self.set_allocated(s, true);
            return Some(s);
        }
        if self.used == self.cap {
            if self.cap == u32::MAX {
                return None;
            }
            // Grow 1.5x to bound slack (vs doubling), guarding u32 and usize overflow.
            let half = self.cap / 2;
            let grown = self
                .cap
                .saturating_add(half)
                .max(self.cap.saturating_add(1));
            let new_bytes = self.obj.checked_mul(grown as usize)?;
            self.bytes.resize(new_bytes, 0);
            let words = (grown as usize).div_ceil(64);
            if words > self.allocated.len() {
                self.allocated.resize(words, 0);
            }
            self.cap = grown;
        }
        let s = self.used;
        self.used = self.used.checked_add(1)?;
        self.set_allocated(s, true);
        Some(s)
    }

    fn alloc(&mut self) -> u32 {
        self.try_alloc()
            .expect("slab size class u32 capacity overflow")
    }

    fn try_free(&mut self, slot: u32) -> bool {
        if slot >= self.used || !self.is_allocated(slot) {
            return false;
        }
        self.set_allocated(slot, false);
        self.free.push(slot);
        true
    }

    fn off(&self, slot: u32) -> usize {
        slot as usize * self.obj
    }
}

pub struct Slab {
    classes: Vec<SizeClass>,
    overflow: Vec<Vec<u8>>,
    overflow_free: Vec<u32>,
    overflow_allocated: Vec<bool>,
}

impl Default for Slab {
    fn default() -> Self {
        Self::new()
    }
}

impl Slab {
    pub fn new() -> Self {
        Slab {
            classes: CLASSES.iter().map(|&o| SizeClass::new(o, 64)).collect(),
            overflow: Vec::new(),
            overflow_free: Vec::new(),
            overflow_allocated: Vec::new(),
        }
    }

    fn class_for(len: usize) -> Option<usize> {
        CLASSES.iter().position(|&o| o >= len)
    }

    /// Store the concatenation `a ++ b` and return a handle to it.
    pub fn put_two(&mut self, a: &[u8], b: &[u8]) -> Handle {
        let len = a
            .len()
            .checked_add(b.len())
            .expect("slab entry length overflow");
        match Self::class_for(len) {
            Some(ci) => {
                let slot = self.classes[ci].alloc();
                let off = self.classes[ci].off(slot);
                let buf = &mut self.classes[ci].bytes[off..off + len];
                buf[..a.len()].copy_from_slice(a);
                buf[a.len()..].copy_from_slice(b);
                Handle {
                    class: ci as u16,
                    slot,
                }
            }
            None => {
                let mut v = Vec::with_capacity(len);
                v.extend_from_slice(a);
                v.extend_from_slice(b);
                let slot = if let Some(f) = self.overflow_free.pop() {
                    self.overflow[f as usize] = v;
                    self.overflow_allocated[f as usize] = true;
                    f
                } else {
                    let idx = u32::try_from(self.overflow.len())
                        .expect("slab overflow slot u32 overflow");
                    self.overflow.push(v);
                    self.overflow_allocated.push(true);
                    idx
                };
                Handle {
                    class: OVERFLOW,
                    slot,
                }
            }
        }
    }

    /// Borrow the first `len` bytes stored at `h`.
    pub fn get(&self, h: Handle, len: usize) -> &[u8] {
        if h.class == OVERFLOW {
            &self.overflow[h.slot as usize][..len]
        } else {
            let c = &self.classes[h.class as usize];
            let off = c.off(h.slot);
            &c.bytes[off..off + len]
        }
    }

    /// Return the memory footprint (in bytes) of an allocated handle.
    /// Must be called BEFORE `Slab::free(h)` so `OVERFLOW` `Vec::capacity()`
    /// is observed prior to being replaced with `Vec::new()`.
    pub fn slot_bytes(&self, h: Handle, payload_len: usize) -> usize {
        if h.class == OVERFLOW {
            self.overflow
                .get(h.slot as usize)
                .map_or(payload_len, |v| v.capacity().max(payload_len))
        } else {
            CLASSES
                .get(h.class as usize)
                .copied()
                .unwrap_or(payload_len)
        }
    }

    /// Predict the slab slot footprint (in bytes) for a payload of `payload_len`.
    pub fn predicted_slot_bytes(payload_len: usize) -> usize {
        match Self::class_for(payload_len) {
            Some(ci) => CLASSES[ci],
            None => payload_len,
        }
    }

    /// Reclaim the slot in O(1). Returns `false` (and ignores) on double-free
    /// or out-of-range handles.
    pub fn free(&mut self, h: Handle) -> bool {
        if h.class == OVERFLOW {
            let idx = h.slot as usize;
            if idx >= self.overflow.len() || !self.overflow_allocated[idx] {
                return false;
            }
            self.overflow_allocated[idx] = false;
            self.overflow[idx] = Vec::new();
            self.overflow_free.push(h.slot);
            true
        } else {
            let Some(c) = self.classes.get_mut(h.class as usize) else {
                return false;
            };
            c.try_free(h.slot)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stores_and_reads_back_concatenation() {
        let mut s = Slab::new();
        let h = s.put_two(b"key", b"value");
        assert_eq!(s.get(h, 8), b"keyvalue");
    }

    #[test]
    fn free_reuses_the_slot() {
        let mut s = Slab::new();
        let h1 = s.put_two(b"ab", b"cd"); // len 4 -> class 8
        assert!(s.free(h1));
        let h2 = s.put_two(b"ef", b"gh");
        assert_eq!(h1, h2, "freed slot is reused O(1)");
        assert_eq!(s.get(h2, 4), b"efgh");
    }

    #[test]
    fn overflow_for_large_objects() {
        let mut s = Slab::new();
        let big = vec![7u8; 20_000];
        let h = s.put_two(&big, &[]);
        assert_eq!(h.class, OVERFLOW);
        assert_eq!(s.get(h, 20_000), &big[..]);
    }

    #[test]
    fn double_free_is_ignored_without_aliasing() {
        let mut s = Slab::new();
        let h1 = s.put_two(b"aa", b"bb");
        assert!(s.free(h1));
        assert!(!s.free(h1), "second free of same handle must be rejected");

        let a = s.put_two(b"11", b"22");
        let b = s.put_two(b"33", b"44");
        assert_ne!(a, b, "double free must not hand out aliased slots");
        assert_eq!(s.get(a, 4), b"1122");
        assert_eq!(s.get(b, 4), b"3344");

        let big = vec![5u8; 20_000];
        let ho = s.put_two(&big, &[]);
        assert!(s.free(ho));
        assert!(!s.free(ho), "overflow double free must be rejected");
        let o1 = s.put_two(&vec![1u8; 20_000], &[]);
        let o2 = s.put_two(&vec![2u8; 20_000], &[]);
        assert_ne!(o1, o2);
    }

    #[test]
    fn size_class_guards_u32_overflow() {
        let mut sc = SizeClass {
            obj: 8,
            bytes: Vec::new(),
            free: Vec::new(),
            allocated: Vec::new(),
            used: u32::MAX,
            cap: u32::MAX,
        };
        assert_eq!(sc.try_alloc(), None);
    }

    #[test]
    fn slot_bytes_accounts_class_and_overflow_before_free() {
        let mut s = Slab::new();
        let h_small = s.put_two(b"abc", b"de"); // len 5 -> class 8
        assert_eq!(s.slot_bytes(h_small, 5), 8);
        assert_eq!(Slab::predicted_slot_bytes(5), 8);
        assert!(s.free(h_small));

        let big = vec![9u8; 10_000];
        let h_big = s.put_two(&big, &[]);
        assert_eq!(h_big.class, OVERFLOW);
        assert!(s.slot_bytes(h_big, 10_000) >= 10_000);
        assert_eq!(Slab::predicted_slot_bytes(10_000), 10_000);
        assert!(s.free(h_big));
        assert_eq!(s.overflow[h_big.slot as usize].capacity(), 0);
    }
}
