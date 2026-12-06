//! Thread-safe multi-producer / single-consumer fan-in built from per-thread
//! bounded SPSC rings.
//!
//! Each [`MpscProducer`] routes pushes on its calling thread to a dedicated
//! SPSC [`Producer`] cached in thread-local storage, so the push hot path is
//! lock-free with no cross-producer contention. [`MpscConsumer`] drains all
//! registered per-thread [`Consumer`] halves in round-robin order.

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::{try_channel, validate_capacity, Consumer, Producer};

static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);

trait ErasedEntry: 'static {
    fn is_alive(&self) -> bool;
    fn as_any_mut(&mut self) -> &mut dyn Any;
}

struct ThreadEntry<T: 'static> {
    pool: Weak<SharedPool<T>>,
    producer: Producer<T>,
}

impl<T: Send + 'static> ErasedEntry for ThreadEntry<T> {
    fn is_alive(&self) -> bool {
        self.pool
            .upgrade()
            .is_some_and(|pool| !pool.closed.load(Ordering::Relaxed))
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

thread_local! {
    static TLS_PRODUCERS: RefCell<HashMap<u64, Box<dyn ErasedEntry>>> = RefCell::new(HashMap::new());
}

struct SharedPool<T> {
    per_producer_cap: usize,
    has_pending: AtomicBool,
    pending_consumers: Mutex<Vec<Consumer<T>>>,
    closed: AtomicBool,
}

/// Fallible constructor for a multi-producer / single-consumer channel backed by
/// one bounded SPSC ring per producer thread.
pub fn try_mpsc_channel<T: Send>(
    per_producer_cap: usize,
) -> Result<(MpscProducer<T>, MpscConsumer<T>), &'static str> {
    let cap = validate_capacity::<T>(per_producer_cap)?;
    let pool_id = NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed);
    let pool = Arc::new(SharedPool {
        per_producer_cap: cap,
        has_pending: AtomicBool::new(false),
        pending_consumers: Mutex::new(Vec::new()),
        closed: AtomicBool::new(false),
    });
    Ok((
        MpscProducer {
            pool_id,
            pool: Arc::clone(&pool),
        },
        MpscConsumer {
            pool,
            consumers: Vec::new(),
            next_idx: 0,
            _not_sync: PhantomData,
        },
    ))
}

/// Create a multi-producer / single-consumer channel with `per_producer_cap`
/// slots per producer thread.
///
/// Panics if `per_producer_cap` is zero or exceeds valid allocation limits.
pub fn mpsc_channel<T: Send>(per_producer_cap: usize) -> (MpscProducer<T>, MpscConsumer<T>) {
    try_mpsc_channel(per_producer_cap).unwrap_or_else(|err| panic!("spsc::mpsc_channel: {err}"))
}

/// Thread-safe (`Clone + Send + Sync`) producer handle for [`mpsc_channel`].
pub struct MpscProducer<T> {
    pool_id: u64,
    pool: Arc<SharedPool<T>>,
}

impl<T> Clone for MpscProducer<T> {
    fn clone(&self) -> Self {
        Self {
            pool_id: self.pool_id,
            pool: Arc::clone(&self.pool),
        }
    }
}

impl<T: Send + 'static> MpscProducer<T> {
    /// Push an item onto the calling thread's dedicated SPSC ring.
    ///
    /// Returns `Err(item)` if the per-thread ring is full or the consumer has
    /// been dropped.
    pub fn push(&self, item: T) -> Result<(), T> {
        if self.pool.closed.load(Ordering::Acquire) {
            TLS_PRODUCERS.with(|cell| {
                cell.borrow_mut().remove(&self.pool_id);
            });
            return Err(item);
        }

        let item = match TLS_PRODUCERS.with(|cell| {
            let mut map = cell.borrow_mut();
            if let Some(entry) = map.get_mut(&self.pool_id) {
                if let Some(typed) = entry.as_any_mut().downcast_mut::<ThreadEntry<T>>() {
                    return Ok(typed.producer.push(item));
                }
            }
            Err(item)
        }) {
            Ok(res) => return res,
            Err(item) => item,
        };

        // Slow path: first push from this thread for `pool_id`.
        let (mut prod, cons) = match try_channel(self.pool.per_producer_cap) {
            Ok(pair) => pair,
            Err(_) => return Err(item),
        };
        {
            let mut pending = self
                .pool
                .pending_consumers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if self.pool.closed.load(Ordering::Acquire) {
                return Err(item);
            }
            pending.push(cons);
            self.pool.has_pending.store(true, Ordering::Release);
        }

        let res = prod.push(item);
        TLS_PRODUCERS.with(|cell| {
            let mut map = cell.borrow_mut();
            map.retain(|_, entry| entry.is_alive());
            map.insert(
                self.pool_id,
                Box::new(ThreadEntry {
                    pool: Arc::downgrade(&self.pool),
                    producer: prod,
                }),
            );
        });
        res
    }
}

/// Single-consumer (`Send`, `!Sync`) handle for [`mpsc_channel`].
///
/// `MpscConsumer<T>` cannot be shared across threads via `Arc`:
///
/// ```compile_fail
/// use std::sync::Arc;
/// let (_p, c) = spsc::mpsc_channel::<u32>(4);
/// let shared = Arc::new(c);
/// std::thread::spawn(move || {
///     let _ = &shared;
/// });
/// ```
pub struct MpscConsumer<T> {
    pool: Arc<SharedPool<T>>,
    consumers: Vec<Consumer<T>>,
    next_idx: usize,
    _not_sync: PhantomData<*const ()>,
}

// SAFETY: MpscConsumer exclusively owns its drained SPSC Consumers and `next_idx`,
// and coordinates new registrations via `SharedPool`'s Mutex/atomics.
unsafe impl<T: Send> Send for MpscConsumer<T> {}

impl<T> MpscConsumer<T> {
    fn drain_pending(&mut self) {
        if self.pool.has_pending.load(Ordering::Acquire) {
            let mut pending = self
                .pool
                .pending_consumers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            self.pool.has_pending.store(false, Ordering::Release);
            self.consumers.append(&mut *pending);
        }
    }

    fn pop_round_robin(&mut self) -> Option<T> {
        let n = self.consumers.len();
        if n == 0 {
            return None;
        }
        let start = self.next_idx % n;
        for offset in 0..n {
            let idx = (start + offset) % n;
            if let Some(item) = self.consumers[idx].pop() {
                self.next_idx = (idx + 1) % n;
                return Some(item);
            }
        }
        self.next_idx = (start + 1) % n;
        None
    }

    /// Pop an item from any registered producer ring in round-robin order.
    pub fn pop(&mut self) -> Option<T> {
        self.drain_pending();
        if let Some(item) = self.pop_round_robin() {
            return Some(item);
        }
        if self.pool.has_pending.load(Ordering::Acquire) {
            self.drain_pending();
            return self.pop_round_robin();
        }
        None
    }
}

impl<T> Drop for MpscConsumer<T> {
    fn drop(&mut self) {
        self.pool.closed.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn mpsc_capacity_boundaries() {
        assert!(try_mpsc_channel::<u32>(0).is_err());
        assert!(try_mpsc_channel::<u8>(usize::MAX).is_err());
        assert!(try_mpsc_channel::<u8>(usize::MAX / 2 + 1).is_err());
        assert!(try_mpsc_channel::<u8>(usize::MAX / 2 + 2).is_err());
    }

    #[test]
    fn mpsc_single_thread_round_trip_and_full() {
        let (p, mut c) = mpsc_channel::<u32>(4);
        assert_eq!(c.pop(), None);
        for i in 0..4 {
            assert_eq!(p.push(i), Ok(()));
        }
        assert_eq!(p.push(99), Err(99));
        for i in 0..4 {
            assert_eq!(c.pop(), Some(i));
        }
        assert_eq!(c.pop(), None);
    }

    #[test]
    fn mpsc_multi_producer_fan_in_preserves_per_thread_fifo() {
        const THREADS: usize = 6;
        const PER_THREAD: usize = 20_000;

        let (prod, mut cons) = mpsc_channel::<(usize, usize)>(256);
        let shared = Arc::new(prod);

        let handles: Vec<_> = (0..THREADS)
            .map(|tid| {
                let p = Arc::clone(&shared);
                std::thread::spawn(move || {
                    for seq in 0..PER_THREAD {
                        let mut item = (tid, seq);
                        while let Err(back) = p.push(item) {
                            item = back;
                            std::thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        drop(shared);

        let mut next_expected = vec![0usize; THREADS];
        let mut total = 0usize;
        let expected_total = THREADS * PER_THREAD;
        while total < expected_total {
            match cons.pop() {
                Some((tid, seq)) => {
                    assert_eq!(
                        seq, next_expected[tid],
                        "out-of-order item from thread {tid}"
                    );
                    next_expected[tid] += 1;
                    total += 1;
                }
                None => std::thread::yield_now(),
            }
        }

        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(cons.pop(), None);
        assert_eq!(next_expected, vec![PER_THREAD; THREADS]);
    }

    #[test]
    fn mpsc_producer_thread_exit_preserves_buffered_items() {
        let (prod, mut cons) = mpsc_channel::<u64>(16);
        let h = std::thread::spawn(move || {
            for i in 0..10 {
                assert_eq!(prod.push(i), Ok(()));
            }
        });
        h.join().unwrap();

        let mut got = Vec::new();
        while let Some(v) = cons.pop() {
            got.push(v);
        }
        assert_eq!(got, (0..10).collect::<Vec<_>>());
    }

    #[test]
    fn mpsc_prunes_expired_tls_entries_and_handles_closed_consumer() {
        struct DropCount(Arc<AtomicUsize>);
        impl Drop for DropCount {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let dropped = Arc::new(AtomicUsize::new(0));
        {
            let (p1, c1) = mpsc_channel::<DropCount>(4);
            assert!(p1.push(DropCount(dropped.clone())).is_ok());
            drop(c1);
            assert!(p1.push(DropCount(dropped.clone())).is_err());
        }
        // 1 item in ring (dropped when closed check removed TLS entry) + 1 rejected item.
        assert_eq!(dropped.load(Ordering::Relaxed), 2);

        // Drop a channel without pushing again after close; its TLS entry stays
        // until the next slow insert prunes expired Weak entries.
        let (p2, c2) = mpsc_channel::<DropCount>(4);
        assert!(p2.push(DropCount(dropped.clone())).is_ok());
        drop(c2);
        drop(p2);
        assert_eq!(dropped.load(Ordering::Relaxed), 2);

        let (p3, mut c3) = mpsc_channel::<u32>(4);
        assert_eq!(p3.push(42), Ok(()));
        assert_eq!(c3.pop(), Some(42));
        assert_eq!(dropped.load(Ordering::Relaxed), 3);
        TLS_PRODUCERS.with(|cell| {
            let map = cell.borrow();
            assert_eq!(map.len(), 1);
            assert!(map.contains_key(&p3.pool_id));
        });
    }

    #[test]
    fn mpsc_consumer_is_send_and_handles_non_clone_items() {
        let (p1, mut c) = mpsc_channel::<Box<u32>>(4);
        let p2 = p1.clone();

        let t1 = std::thread::spawn(move || {
            p1.push(Box::new(1)).unwrap();
            p1.push(Box::new(2)).unwrap();
        });
        let t2 = std::thread::spawn(move || {
            p2.push(Box::new(3)).unwrap();
            p2.push(Box::new(4)).unwrap();
        });
        t1.join().unwrap();
        t2.join().unwrap();

        let consumer_thread = std::thread::spawn(move || {
            let mut sum = 0u32;
            while let Some(v) = c.pop() {
                sum += *v;
            }
            sum
        });
        assert_eq!(consumer_thread.join().unwrap(), 10);
    }

    #[test]
    fn mpsc_drains_round_robin_across_threads() {
        let (p, mut c) = mpsc_channel::<(&'static str, usize)>(8);
        let p_a = p.clone();
        let p_b = p;

        let t_a = std::thread::spawn(move || {
            for i in 0..4 {
                p_a.push(("a", i)).unwrap();
            }
        });
        let t_b = std::thread::spawn(move || {
            for i in 0..4 {
                p_b.push(("b", i)).unwrap();
            }
        });
        t_a.join().unwrap();
        t_b.join().unwrap();

        let mut popped = Vec::new();
        while let Some(item) = c.pop() {
            popped.push(item);
        }
        assert_eq!(popped.len(), 8);
        // Round-robin alternates between the two producer rings.
        for pair in popped.chunks_exact(2) {
            assert_ne!(pair[0].0, pair[1].0, "expected alternating round-robin pop");
        }
    }

    #[test]
    fn mpsc_thread_churn_under_tight_capacity_backpressure() {
        const WAVES: usize = 4;
        const THREADS_PER_WAVE: usize = 8;
        const PER_THREAD: usize = 1000;
        const TOTAL_THREADS: usize = WAVES * THREADS_PER_WAVE;

        let (prod, mut cons) = mpsc_channel::<(usize, usize)>(4);
        let shared = Arc::new(prod);

        let cons_handle = std::thread::spawn(move || {
            let mut next_expected = vec![0usize; TOTAL_THREADS];
            let mut total = 0usize;
            let expected_total = TOTAL_THREADS * PER_THREAD;
            while total < expected_total {
                match cons.pop() {
                    Some((tid, seq)) => {
                        assert_eq!(seq, next_expected[tid], "FIFO violated for thread {tid}");
                        next_expected[tid] += 1;
                        total += 1;
                    }
                    None => std::thread::yield_now(),
                }
            }
            assert_eq!(cons.pop(), None);
            next_expected
        });

        for wave in 0..WAVES {
            let handles: Vec<_> = (0..THREADS_PER_WAVE)
                .map(|i| {
                    let tid = wave * THREADS_PER_WAVE + i;
                    let p = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        for seq in 0..PER_THREAD {
                            let mut item = (tid, seq);
                            while let Err(back) = p.push(item) {
                                item = back;
                                std::thread::yield_now();
                            }
                        }
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
        }
        drop(shared);

        let next_expected = cons_handle.join().unwrap();
        assert_eq!(next_expected, vec![PER_THREAD; TOTAL_THREADS]);
    }
}
