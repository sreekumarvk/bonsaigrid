//! Bounded, lock-free single-producer / single-consumer ring buffer, plus a
//! thread-safe multi-producer fan-in wrapper built from per-thread SPSC rings.
//!
//! For the core SPSC ring (`channel`), `head` is written only by the consumer
//! and `tail` only by the producer, placed on separate 64-byte cache lines to
//! avoid false sharing; acquire/release ordering publishes each slot's data
//! before the index that exposes it. Capacity is rounded up to a power of two.

pub mod mpsc;
pub use mpsc::{mpsc_channel, try_mpsc_channel, MpscConsumer, MpscProducer};

use std::cell::UnsafeCell;
use std::marker::PhantomData;
use std::mem::{size_of, MaybeUninit};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[repr(align(64))]
struct CachePadded<U>(U);

struct Ring<T> {
    buf: Box<[UnsafeCell<MaybeUninit<T>>]>,
    mask: usize,
    head: CachePadded<AtomicUsize>, // consumer index
    tail: CachePadded<AtomicUsize>, // producer index
}

pub(crate) fn validate_capacity<T>(capacity: usize) -> Result<usize, &'static str> {
    if capacity == 0 {
        return Err("capacity must be non-zero");
    }
    let Some(pow2) = capacity.checked_next_power_of_two() else {
        return Err("capacity overflow on next_power_of_two");
    };
    let cap = pow2.max(2);
    if cap > isize::MAX as usize {
        return Err("capacity exceeds isize::MAX");
    }
    let elem_size = size_of::<UnsafeCell<MaybeUninit<T>>>();
    if elem_size > 0
        && cap
            .checked_mul(elem_size)
            .is_none_or(|bytes| bytes > isize::MAX as usize)
    {
        return Err("ring allocation size exceeds isize::MAX");
    }
    Ok(cap)
}

/// Create a ring with at least `capacity` slots, returning an error if the
/// capacity is zero, overflows `checked_next_power_of_two`, or exceeds the
/// maximum safe allocation size.
pub fn try_channel<T>(capacity: usize) -> Result<(Producer<T>, Consumer<T>), &'static str> {
    let cap = validate_capacity::<T>(capacity)?;
    let mut v = Vec::with_capacity(cap);
    for _ in 0..cap {
        v.push(UnsafeCell::new(MaybeUninit::uninit()));
    }
    let ring = Arc::new(Ring {
        buf: v.into_boxed_slice(),
        mask: cap - 1,
        head: CachePadded(AtomicUsize::new(0)),
        tail: CachePadded(AtomicUsize::new(0)),
    });
    Ok((
        Producer {
            ring: ring.clone(),
            _not_sync: PhantomData,
        },
        Consumer {
            ring,
            _not_sync: PhantomData,
        },
    ))
}

/// Create a ring with at least `capacity` slots; returns the producer/consumer pair.
///
/// Panics if `capacity == 0` or overflows valid allocation limits; use
/// [`try_channel`] for fallible construction.
pub fn channel<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    try_channel(capacity).unwrap_or_else(|err| panic!("spsc::channel: {err}"))
}

/// Sending half of a bounded SPSC ring buffer (`Send`, `!Sync`).
///
/// `Producer<T>` cannot be shared across threads via `Arc`:
///
/// ```compile_fail
/// use std::sync::Arc;
/// let (p, _c) = spsc::channel::<u32>(4);
/// let shared = Arc::new(p);
/// std::thread::spawn(move || {
///     let _ = &shared;
/// });
/// ```
pub struct Producer<T> {
    ring: Arc<Ring<T>>,
    _not_sync: PhantomData<*const ()>,
}

/// Receiving half of a bounded SPSC ring buffer (`Send`, `!Sync`).
///
/// `Consumer<T>` cannot be shared across threads via `Arc`:
///
/// ```compile_fail
/// use std::sync::Arc;
/// let (_p, c) = spsc::channel::<u32>(4);
/// let shared = Arc::new(c);
/// std::thread::spawn(move || {
///     let _ = &shared;
/// });
/// ```
pub struct Consumer<T> {
    ring: Arc<Ring<T>>,
    _not_sync: PhantomData<*const ()>,
}

// SAFETY: Producer exclusively accesses `tail` and empty slots; T: Send allows
// transferring ownership of items across threads. Producer is `!Sync` via
// `PhantomData<*const ()>`, preventing concurrent `push` calls.
unsafe impl<T: Send> Send for Producer<T> {}

// SAFETY: Consumer exclusively accesses `head` and published slots; T: Send
// allows transferring ownership of items across threads. Consumer is `!Sync` via
// `PhantomData<*const ()>`, preventing concurrent `pop` calls.
unsafe impl<T: Send> Send for Consumer<T> {}

impl<T> Producer<T> {
    /// Push an item; returns `Err(item)` if the ring is full.
    pub fn push(&mut self, item: T) -> Result<(), T> {
        let r = &*self.ring;
        let tail = r.tail.0.load(Ordering::Relaxed);
        let head = r.head.0.load(Ordering::Acquire);
        if tail.wrapping_sub(head) == r.buf.len() {
            return Err(item); // full
        }
        // SAFETY: exclusive `&mut self` guarantees a single writer owns this
        // slot until `tail` is published with Release ordering.
        unsafe {
            (*r.buf[tail & r.mask].get()).write(item);
        }
        r.tail.0.store(tail.wrapping_add(1), Ordering::Release);
        Ok(())
    }
}

impl<T> Consumer<T> {
    /// Pop an item, or `None` if the ring is empty.
    pub fn pop(&mut self) -> Option<T> {
        let r = &*self.ring;
        let head = r.head.0.load(Ordering::Relaxed);
        let tail = r.tail.0.load(Ordering::Acquire);
        if head == tail {
            return None; // empty
        }
        // SAFETY: exclusive `&mut self` guarantees a single reader, and the
        // producer published this slot via the Release store on `tail`.
        let item = unsafe { (*r.buf[head & r.mask].get()).assume_init_read() };
        r.head.0.store(head.wrapping_add(1), Ordering::Release);
        Some(item)
    }
}

impl<T> Drop for Ring<T> {
    fn drop(&mut self) {
        // Drop any items still in the ring.
        let mut head = self.head.0.load(Ordering::Relaxed);
        let tail = self.tail.0.load(Ordering::Relaxed);
        while head != tail {
            unsafe {
                (*self.buf[head & self.mask].get()).assume_init_drop();
            }
            head = head.wrapping_add(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn single_threaded_fifo_and_full_empty() {
        let (mut p, mut c) = channel::<u32>(4); // cap rounds to 4
        assert!(c.pop().is_none());
        for i in 0..4 {
            assert!(p.push(i).is_ok());
        }
        assert!(p.push(99).is_err(), "ring is full");
        for i in 0..4 {
            assert_eq!(c.pop(), Some(i));
        }
        assert!(c.pop().is_none());
    }

    #[test]
    fn capacity_boundaries() {
        assert!(try_channel::<u32>(0).is_err());
        assert!(try_channel::<u8>(usize::MAX).is_err());
        assert!(try_channel::<u8>(usize::MAX / 2 + 2).is_err());
        assert!(try_channel::<u8>(usize::MAX / 2 + 1).is_err());
        assert!(try_channel::<()>(usize::MAX / 2 + 1).is_err());
        assert!(try_channel::<u64>(1 << (usize::BITS - 2)).is_err());

        let (mut p, mut c) = try_channel::<u32>(1).expect("cap=1 rounds up to 2");
        assert!(p.push(10).is_ok());
        assert!(p.push(20).is_ok());
        assert_eq!(p.push(30), Err(30));
        assert_eq!(c.pop(), Some(10));
        assert_eq!(c.pop(), Some(20));
        assert_eq!(c.pop(), None);
    }

    #[test]
    #[should_panic(expected = "capacity must be non-zero")]
    fn channel_zero_panics() {
        let _ = channel::<u32>(0);
    }

    #[test]
    #[should_panic]
    fn channel_half_plus_one_panics() {
        let _ = channel::<u8>(usize::MAX / 2 + 1);
    }

    #[test]
    fn head_and_tail_are_cache_line_padded() {
        assert_eq!(std::mem::align_of::<CachePadded<AtomicUsize>>(), 64);
        assert!(std::mem::size_of::<CachePadded<AtomicUsize>>() >= 64);
        let (p, _c) = channel::<u32>(4);
        let r = &*p.ring;
        let head_addr = std::ptr::addr_of!(r.head) as usize;
        let tail_addr = std::ptr::addr_of!(r.tail) as usize;
        assert_eq!(head_addr % 64, 0);
        assert_eq!(tail_addr % 64, 0);
        assert!(tail_addr.abs_diff(head_addr) >= 64);
    }

    #[test]
    fn drop_cleans_remaining_items() {
        struct CountDrop(Arc<AtomicUsize>);
        impl Drop for CountDrop {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let dropped = Arc::new(AtomicUsize::new(0));
        {
            let (mut p, mut c) = channel::<CountDrop>(4);
            assert!(p.push(CountDrop(dropped.clone())).is_ok());
            assert!(p.push(CountDrop(dropped.clone())).is_ok());
            assert!(p.push(CountDrop(dropped.clone())).is_ok());
            assert!(c.pop().is_some());
            assert_eq!(dropped.load(Ordering::Relaxed), 1);
        }
        assert_eq!(dropped.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn concurrent_producer_consumer_transfers_in_order() {
        let (mut p, mut c) = channel::<u64>(1024);
        const N: u64 = 2_000_000;
        let prod = std::thread::spawn(move || {
            let mut i = 0u64;
            while i < N {
                if p.push(i).is_ok() {
                    i += 1;
                } else {
                    std::hint::spin_loop();
                }
            }
        });
        let mut next = 0u64;
        while next < N {
            match c.pop() {
                Some(v) => {
                    assert_eq!(v, next, "items arrive in FIFO order with no loss/dup");
                    next += 1;
                }
                None => std::hint::spin_loop(),
            }
        }
        prod.join().unwrap();
        assert_eq!(next, N);
    }
}
