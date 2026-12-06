//! Entry-listener event broker.
//!
//! Clients register entry listeners per map; mutations publish entry events that
//! are queued per connection and flushed to that connection by the reactor.
//!
//! The broker is shared across reactor threads, so it supports cross-connection
//! delivery (client B's mutation → client A's listener). Increment scope wires
//! *same-connection* flushing (events drained right after a connection is
//! processed); periodic cross-connection flushing needs a reactor timer and is
//! the documented next step. The queue/registry here already supports it.

use codecs::cache::{
    encode_cache_entry_event, encode_near_cache_invalidation_event, CacheEventData,
};
use codecs::map::{encode_entry_event, encode_invalidation_event, encode_topic_event};
use codecs::replicated_map::encode_entry_event as encode_rmap_entry_event;
use codecs::topic_rb::encode_rb_read_many_response;
use protocol::fixed::write_i32_le;
use protocol::frame::{write_message, Frame, UNFRAGMENTED};
use protocol::message::set_correlation_id;
use std::collections::HashMap;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// RAII wrapper around a Linux non-blocking `eventfd(2)` used to wake an
/// `io_uring` reactor thread immediately when cross-thread events or async auth
/// completions arrive.
pub struct EventFd {
    fd: RawFd,
}

impl EventFd {
    pub fn new() -> std::io::Result<Self> {
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(Self { fd })
    }

    pub fn raw_fd(&self) -> RawFd {
        self.fd
    }

    pub fn notify(&self) {
        let val: u64 = 1;
        let _ = unsafe { libc::write(self.fd, (&val as *const u64).cast(), 8) };
    }
}

impl Drop for EventFd {
    fn drop(&mut self) {
        unsafe { libc::close(self.fd) };
    }
}

struct Listener {
    conn_id: u64,
    corr: i64,
    flags: i32,
    include_value: bool,
    predicate: Option<query::Predicate>,
}

struct TopicSub {
    reg_id: (i64, i64),
    conn_id: u64,
    corr: i64,
}

struct RmapListener {
    reg_id: (i64, i64),
    conn_id: u64,
    corr: i64,
    event_msg_type: i32,
    include_value: bool,
    key: Option<Vec<u8>>,
    predicate: Option<query::Predicate>,
}

pub struct RmapListenerSpec<'a> {
    pub conn_id: u64,
    pub corr: i64,
    pub event_msg_type: i32,
    pub include_value: bool,
    pub key: Option<Vec<u8>>,
    pub predicate_data: Option<&'a [u8]>,
}

pub struct RbWaiter {
    pub conn_id: u64,
    pub corr: i64,
    pub start_sequence: i64,
    pub min_count: i32,
    pub max_count: i32,
}

struct Inner {
    listeners: HashMap<String, Vec<Listener>>, // map name -> entry listeners
    rmap_listeners: HashMap<String, Vec<RmapListener>>, // \u{1}repl:name -> ReplicatedMap listeners
    cache_listeners: HashMap<String, Vec<TopicSub>>, // \u{1}cache:name -> Cache entry listeners
    cache_near_caches: HashMap<String, Vec<TopicSub>>, // \u{1}cache:name -> Cache invalidation listeners
    topics: HashMap<String, Vec<TopicSub>>,            // topic name -> subscribers
    near_caches: HashMap<String, Vec<TopicSub>>, // map name -> near-cache invalidation listeners
    rb_waiters: HashMap<String, Vec<RbWaiter>>,  // ringbuffer name -> deferred ReadMany waiters
    queues: HashMap<u64, Vec<Vec<u8>>>,          // conn id -> pending event messages
    cluster_view: HashMap<u64, i64>,             // conn id -> cluster-view listener correlation id
}

pub struct EventBroker {
    inner: Mutex<Inner>,
    member_uuid: (i64, i64),
    nc_seq: AtomicI64,  // monotonic invalidation sequence
    reg_seq: AtomicI64, // monotonic listener registration id
    has_wakeups: AtomicBool,
    wakeups: Mutex<Vec<Weak<EventFd>>>,
}

impl EventBroker {
    pub fn new(member_uuid: (i64, i64)) -> EventBroker {
        EventBroker {
            inner: Mutex::new(Inner {
                listeners: HashMap::new(),
                rmap_listeners: HashMap::new(),
                cache_listeners: HashMap::new(),
                cache_near_caches: HashMap::new(),
                topics: HashMap::new(),
                near_caches: HashMap::new(),
                rb_waiters: HashMap::new(),
                queues: HashMap::new(),
                cluster_view: HashMap::new(),
            }),
            member_uuid,
            nc_seq: AtomicI64::new(1),
            reg_seq: AtomicI64::new(10),
            has_wakeups: AtomicBool::new(false),
            wakeups: Mutex::new(Vec::new()),
        }
    }

    fn next_reg_id(&self) -> (i64, i64) {
        (3, self.reg_seq.fetch_add(1, Ordering::Relaxed))
    }

    pub fn register_wakeup(&self, efd: &Arc<EventFd>) {
        let mut g = self.wakeups.lock().unwrap();
        g.retain(|w| w.strong_count() > 0);
        if !g
            .iter()
            .any(|w| w.upgrade().is_some_and(|e| e.raw_fd() == efd.raw_fd()))
        {
            g.push(Arc::downgrade(efd));
        }
        self.has_wakeups.store(true, Ordering::Release);
    }

    pub fn unregister_wakeup(&self, fd: RawFd) {
        let mut g = self.wakeups.lock().unwrap();
        g.retain(|w| w.upgrade().is_some_and(|e| e.raw_fd() != fd));
        if g.is_empty() {
            self.has_wakeups.store(false, Ordering::Release);
        }
    }

    pub fn wake_reactors(&self) {
        if !self.has_wakeups.load(Ordering::Acquire) {
            return;
        }
        let mut g = self.wakeups.lock().unwrap();
        g.retain(|w| {
            if let Some(efd) = w.upgrade() {
                efd.notify();
                true
            } else {
                false
            }
        });
        if g.is_empty() {
            self.has_wakeups.store(false, Ordering::Release);
        }
    }

    // ---- Near-cache invalidation ----
    pub fn register_near_cache(&self, map: &str, conn_id: u64, corr: i64) {
        self.inner
            .lock()
            .unwrap()
            .near_caches
            .entry(map.to_string())
            .or_default()
            .push(TopicSub {
                reg_id: (3, 3),
                conn_id,
                corr,
            });
    }

    pub fn has_near_cache(&self, map: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .near_caches
            .get(map)
            .map(|v| !v.is_empty())
            .unwrap_or(false)
    }

    pub fn invalidate(&self, map: &str, key: &[u8]) {
        let seq = self.nc_seq.fetch_add(1, Ordering::Relaxed);
        let uuid = self.member_uuid;
        let queued = {
            let mut g = self.inner.lock().unwrap();
            let Some(subs) = g.near_caches.get(map) else {
                return;
            };
            let to_queue: Vec<(u64, Vec<u8>)> = subs
                .iter()
                .map(|s| {
                    (
                        s.conn_id,
                        encode_invalidation_event(s.corr, uuid, uuid, seq, key),
                    )
                })
                .collect();
            let any = !to_queue.is_empty();
            for (conn_id, bytes) in to_queue {
                g.queues.entry(conn_id).or_default().push(bytes);
            }
            any
        };
        if queued {
            self.wake_reactors();
        }
    }

    pub fn register(&self, map: &str, conn_id: u64, corr: i64, flags: i32, include_value: bool) {
        self.inner
            .lock()
            .unwrap()
            .listeners
            .entry(map.to_string())
            .or_default()
            .push(Listener {
                conn_id,
                corr,
                flags,
                include_value,
                predicate: None,
            });
    }

    pub fn register_with_predicate(
        &self,
        map: &str,
        conn_id: u64,
        corr: i64,
        flags: i32,
        include_value: bool,
        predicate_data: &[u8],
    ) {
        let predicate = query::decode(predicate_data);
        self.inner
            .lock()
            .unwrap()
            .listeners
            .entry(map.to_string())
            .or_default()
            .push(Listener {
                conn_id,
                corr,
                flags,
                include_value,
                predicate: Some(predicate),
            });
    }

    pub fn has_listeners(&self, map: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .listeners
            .get(map)
            .map(|v| !v.is_empty())
            .unwrap_or(false)
    }

    /// Publish an entry event to every matching listener's connection queue.
    pub fn publish(
        &self,
        map: &str,
        event_type: i32,
        key: &[u8],
        value: Option<&[u8]>,
        old: Option<&[u8]>,
        schemas: &serialization::schema::SchemaService,
    ) {
        let queued = {
            let mut g = self.inner.lock().unwrap();
            let uuid = self.member_uuid;
            let Some(listeners) = g.listeners.get(map) else {
                return;
            };
            // Encode per listener (each needs its own correlation id), then queue.
            let mut to_queue: Vec<(u64, Vec<u8>)> = Vec::new();
            for l in listeners {
                if event_type & l.flags == 0 {
                    continue;
                }
                if let Some(pred) = &l.predicate {
                    // If the predicate doesn't match the new value (or old for remove), skip.
                    let val_to_check = if event_type == codecs::map::REMOVED {
                        old
                    } else {
                        value
                    };
                    if let Some(v) = val_to_check {
                        let ex = serialization::compact::AutoExtractor;
                        if !query::eval(pred, v, schemas, &ex) {
                            continue;
                        }
                    } else {
                        continue; // can't evaluate without value
                    }
                }
                let (v, o) = if l.include_value {
                    (value, old)
                } else {
                    (None, None)
                };
                let bytes = encode_entry_event(l.corr, event_type, uuid, Some(key), v, o);
                to_queue.push((l.conn_id, bytes));
            }
            let any = !to_queue.is_empty();
            for (conn_id, bytes) in to_queue {
                g.queues.entry(conn_id).or_default().push(bytes);
            }
            any
        };
        if queued {
            self.wake_reactors();
        }
    }

    // ---- ReplicatedMap listeners ----
    pub fn register_rmap_listener(
        &self,
        store_name: &str,
        spec: RmapListenerSpec<'_>,
    ) -> (i64, i64) {
        let reg_id = self.next_reg_id();
        let predicate = spec.predicate_data.map(query::decode);
        self.inner
            .lock()
            .unwrap()
            .rmap_listeners
            .entry(store_name.to_string())
            .or_default()
            .push(RmapListener {
                reg_id,
                conn_id: spec.conn_id,
                corr: spec.corr,
                event_msg_type: spec.event_msg_type,
                include_value: spec.include_value,
                key: spec.key,
                predicate,
            });
        reg_id
    }

    pub fn remove_rmap_listener(&self, store_name: &str, reg_id: (i64, i64)) -> bool {
        let mut g = self.inner.lock().unwrap();
        let Some(list) = g.rmap_listeners.get_mut(store_name) else {
            return false;
        };
        let before = list.len();
        list.retain(|l| l.reg_id != reg_id);
        let removed = list.len() != before;
        if list.is_empty() {
            g.rmap_listeners.remove(store_name);
        }
        removed
    }

    pub fn has_rmap_listeners(&self, store_name: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .rmap_listeners
            .get(store_name)
            .is_some_and(|v| !v.is_empty())
    }

    pub fn publish_rmap(
        &self,
        store_name: &str,
        event_type: i32,
        key: &[u8],
        value: Option<&[u8]>,
        old: Option<&[u8]>,
        schemas: &serialization::schema::SchemaService,
    ) {
        let queued = {
            let mut g = self.inner.lock().unwrap();
            let uuid = self.member_uuid;
            let Some(listeners) = g.rmap_listeners.get(store_name) else {
                return;
            };
            let mut to_queue: Vec<(u64, Vec<u8>)> = Vec::new();
            for l in listeners {
                if let Some(ref kfilter) = l.key {
                    if kfilter.as_slice() != key {
                        continue;
                    }
                }
                if let Some(pred) = &l.predicate {
                    let val_to_check = if event_type == codecs::map::REMOVED {
                        old
                    } else {
                        value
                    };
                    if let Some(v) = val_to_check {
                        let ex = serialization::compact::AutoExtractor;
                        if !query::eval(pred, v, schemas, &ex) {
                            continue;
                        }
                    } else {
                        continue;
                    }
                }
                let (v, o) = if l.include_value {
                    (value, old)
                } else {
                    (None, None)
                };
                let bytes = encode_rmap_entry_event(
                    l.event_msg_type,
                    l.corr,
                    event_type,
                    uuid,
                    Some(key),
                    v,
                    o,
                );
                to_queue.push((l.conn_id, bytes));
            }
            let any = !to_queue.is_empty();
            for (conn_id, bytes) in to_queue {
                g.queues.entry(conn_id).or_default().push(bytes);
            }
            any
        };
        if queued {
            self.wake_reactors();
        }
    }

    // ---- JCache listeners & near-cache invalidation ----
    pub fn register_cache_listener(&self, store_name: &str, conn_id: u64, corr: i64) -> (i64, i64) {
        let reg_id = self.next_reg_id();
        self.register_cache_listener_with_id(store_name, reg_id, conn_id, corr);
        reg_id
    }

    pub fn register_cache_listener_with_id(
        &self,
        store_name: &str,
        reg_id: (i64, i64),
        conn_id: u64,
        corr: i64,
    ) {
        self.inner
            .lock()
            .unwrap()
            .cache_listeners
            .entry(store_name.to_string())
            .or_default()
            .push(TopicSub {
                reg_id,
                conn_id,
                corr,
            });
    }

    pub fn remove_cache_listener(&self, store_name: &str, reg_id: (i64, i64)) -> bool {
        let mut g = self.inner.lock().unwrap();
        let Some(list) = g.cache_listeners.get_mut(store_name) else {
            return false;
        };
        let before = list.len();
        list.retain(|l| l.reg_id != reg_id);
        let removed = list.len() != before;
        if list.is_empty() {
            g.cache_listeners.remove(store_name);
        }
        removed
    }

    pub fn has_cache_listeners(&self, store_name: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .cache_listeners
            .get(store_name)
            .is_some_and(|v| !v.is_empty())
    }

    pub fn publish_cache(
        &self,
        store_name: &str,
        cache_name: &str,
        event_type: i32,
        key: &[u8],
        value: Option<&[u8]>,
        old: Option<&[u8]>,
    ) {
        let queued = {
            let mut g = self.inner.lock().unwrap();
            let Some(subs) = g.cache_listeners.get(store_name) else {
                return;
            };
            let ev = CacheEventData {
                event_type,
                is_old_value_available: old.is_some(),
                name: cache_name.to_string(),
                key: key.to_vec(),
                value: value.map(|b| b.to_vec()),
                old_value: old.map(|b| b.to_vec()),
            };
            let ev_slice = [ev];
            let to_queue: Vec<(u64, Vec<u8>)> = subs
                .iter()
                .map(|s| {
                    (
                        s.conn_id,
                        encode_cache_entry_event(s.corr, event_type, 0, &ev_slice),
                    )
                })
                .collect();
            let any = !to_queue.is_empty();
            for (conn_id, bytes) in to_queue {
                g.queues.entry(conn_id).or_default().push(bytes);
            }
            any
        };
        if queued {
            self.wake_reactors();
        }
    }

    pub fn register_cache_near_cache(
        &self,
        store_name: &str,
        conn_id: u64,
        corr: i64,
    ) -> (i64, i64) {
        let reg_id = self.next_reg_id();
        self.inner
            .lock()
            .unwrap()
            .cache_near_caches
            .entry(store_name.to_string())
            .or_default()
            .push(TopicSub {
                reg_id,
                conn_id,
                corr,
            });
        reg_id
    }

    pub fn remove_cache_near_cache(&self, store_name: &str, reg_id: (i64, i64)) -> bool {
        let mut g = self.inner.lock().unwrap();
        let Some(list) = g.cache_near_caches.get_mut(store_name) else {
            return false;
        };
        let before = list.len();
        list.retain(|l| l.reg_id != reg_id);
        let removed = list.len() != before;
        if list.is_empty() {
            g.cache_near_caches.remove(store_name);
        }
        removed
    }

    pub fn has_cache_near_cache(&self, store_name: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .cache_near_caches
            .get(store_name)
            .is_some_and(|v| !v.is_empty())
    }

    pub fn invalidate_cache(&self, store_name: &str, cache_name: &str, key: &[u8]) {
        let seq = self.nc_seq.fetch_add(1, Ordering::Relaxed);
        let uuid = self.member_uuid;
        let queued = {
            let mut g = self.inner.lock().unwrap();
            let Some(subs) = g.cache_near_caches.get(store_name) else {
                return;
            };
            let to_queue: Vec<(u64, Vec<u8>)> = subs
                .iter()
                .map(|s| {
                    (
                        s.conn_id,
                        encode_near_cache_invalidation_event(
                            s.corr, uuid, uuid, seq, cache_name, key,
                        ),
                    )
                })
                .collect();
            let any = !to_queue.is_empty();
            for (conn_id, bytes) in to_queue {
                g.queues.entry(conn_id).or_default().push(bytes);
            }
            any
        };
        if queued {
            self.wake_reactors();
        }
    }

    pub fn clear_cache_listeners(&self, store_name: &str) {
        let mut g = self.inner.lock().unwrap();
        g.cache_listeners.remove(store_name);
        g.cache_near_caches.remove(store_name);
    }

    // ---- Topic pub/sub ----
    pub fn register_topic(&self, name: &str, conn_id: u64, corr: i64) {
        self.inner
            .lock()
            .unwrap()
            .topics
            .entry(name.to_string())
            .or_default()
            .push(TopicSub {
                reg_id: (3, 3),
                conn_id,
                corr,
            });
    }

    pub fn register_topic_with_id(&self, name: &str, conn_id: u64, corr: i64) -> (i64, i64) {
        let reg_id = self.next_reg_id();
        self.inner
            .lock()
            .unwrap()
            .topics
            .entry(name.to_string())
            .or_default()
            .push(TopicSub {
                reg_id,
                conn_id,
                corr,
            });
        reg_id
    }

    pub fn remove_topic_listener(&self, name: &str, reg_id: (i64, i64)) -> bool {
        let mut g = self.inner.lock().unwrap();
        let Some(subs) = g.topics.get_mut(name) else {
            return false;
        };
        let before = subs.len();
        subs.retain(|s| s.reg_id != reg_id);
        let removed = subs.len() != before;
        if subs.is_empty() {
            g.topics.remove(name);
        }
        removed
    }

    // ---- Ringbuffer deferred ReadMany waiters ----
    pub fn register_rb_waiter(&self, name: &str, waiter: RbWaiter, store: &store::Store) {
        self.inner
            .lock()
            .unwrap()
            .rb_waiters
            .entry(name.to_string())
            .or_default()
            .push(waiter);
        // Re-check immediately in case an item arrived concurrently before registration.
        self.notify_rb_waiters(name, store);
    }

    pub fn notify_rb_waiters(&self, name: &str, store: &store::Store) {
        let waiters = {
            let mut g = self.inner.lock().unwrap();
            let Some(ws) = g.rb_waiters.remove(name) else {
                return;
            };
            ws
        };
        if waiters.is_empty() {
            return;
        }
        let mut remaining = Vec::new();
        let mut ready: Vec<(u64, Vec<u8>)> = Vec::new();
        for w in waiters {
            let mut items = Vec::new();
            let mut seqs = Vec::new();
            match store.rb_read_many(
                name,
                w.start_sequence,
                w.min_count,
                w.max_count,
                &mut items,
                &mut seqs,
            ) {
                Ok(next_seq) => {
                    let mut resp =
                        encode_rb_read_many_response(items.len() as i32, next_seq, &items, &seqs);
                    set_correlation_id(&mut resp, w.corr);
                    ready.push((w.conn_id, write_message(&resp)));
                }
                Err(51) => {
                    let mut err = make_error_message(
                        51,
                        "com.hazelcast.ringbuffer.StaleSequenceException",
                        "Sequence is stale",
                    );
                    set_correlation_id(&mut err, w.corr);
                    ready.push((w.conn_id, write_message(&err)));
                }
                Err(23) => {
                    let mut err = make_error_message(
                        23,
                        "java.lang.IllegalArgumentException",
                        "Invalid RingbufferReadMany sequence",
                    );
                    set_correlation_id(&mut err, w.corr);
                    ready.push((w.conn_id, write_message(&err)));
                }
                Err(_) => {
                    remaining.push(w);
                }
            }
        }
        let wake = !ready.is_empty();
        {
            let mut g = self.inner.lock().unwrap();
            if !remaining.is_empty() {
                g.rb_waiters
                    .entry(name.to_string())
                    .or_default()
                    .extend(remaining);
            }
            for (conn_id, bytes) in ready {
                g.queues.entry(conn_id).or_default().push(bytes);
            }
        }
        if wake {
            self.wake_reactors();
        }
    }

    pub fn publish_topic(&self, name: &str, item: &[u8]) {
        let queued = {
            let mut g = self.inner.lock().unwrap();
            let uuid = self.member_uuid;
            let Some(subs) = g.topics.get(name) else {
                return;
            };
            let to_queue: Vec<(u64, Vec<u8>)> = subs
                .iter()
                .map(|s| (s.conn_id, encode_topic_event(s.corr, 0, uuid, item)))
                .collect();
            let any = !to_queue.is_empty();
            for (conn_id, bytes) in to_queue {
                g.queues.entry(conn_id).or_default().push(bytes);
            }
            any
        };
        if queued {
            self.wake_reactors();
        }
    }

    /// Queue an already-encoded message for a connection (e.g. a deferred
    /// blocking-lock grant). Delivered by the reactor like any other event.
    pub fn enqueue(&self, conn_id: u64, bytes: Vec<u8>) {
        {
            self.inner
                .lock()
                .unwrap()
                .queues
                .entry(conn_id)
                .or_default()
                .push(bytes);
        }
        self.wake_reactors();
    }

    // ---- Cluster-view listeners (membership-change push) ----
    /// Register a connection's cluster-view listener (its `corr` is echoed on
    /// every pushed members/partitions view event).
    pub fn register_cluster_view(&self, conn_id: u64, corr: i64) {
        self.inner
            .lock()
            .unwrap()
            .cluster_view
            .insert(conn_id, corr);
    }

    /// All current cluster-view listeners as `(conn_id, corr)`.
    pub fn cluster_view_listeners(&self) -> Vec<(u64, i64)> {
        self.inner
            .lock()
            .unwrap()
            .cluster_view
            .iter()
            .map(|(&c, &k)| (c, k))
            .collect()
    }

    /// Take all pending event-message bytes for a connection.
    pub fn drain(&self, conn_id: u64) -> Vec<Vec<u8>> {
        self.inner
            .lock()
            .unwrap()
            .queues
            .remove(&conn_id)
            .unwrap_or_default()
    }

    pub fn drop_conn(&self, conn_id: u64) {
        let mut g = self.inner.lock().unwrap();
        g.queues.remove(&conn_id);
        for v in g.listeners.values_mut() {
            v.retain(|l| l.conn_id != conn_id);
        }
        for v in g.rmap_listeners.values_mut() {
            v.retain(|l| l.conn_id != conn_id);
        }
        g.rmap_listeners.retain(|_, v| !v.is_empty());
        for v in g.cache_listeners.values_mut() {
            v.retain(|l| l.conn_id != conn_id);
        }
        g.cache_listeners.retain(|_, v| !v.is_empty());
        for v in g.cache_near_caches.values_mut() {
            v.retain(|l| l.conn_id != conn_id);
        }
        g.cache_near_caches.retain(|_, v| !v.is_empty());
        for v in g.topics.values_mut() {
            v.retain(|s| s.conn_id != conn_id);
        }
        for v in g.near_caches.values_mut() {
            v.retain(|s| s.conn_id != conn_id);
        }
        for v in g.rb_waiters.values_mut() {
            v.retain(|w| w.conn_id != conn_id);
        }
        g.rb_waiters.retain(|_, v| !v.is_empty());
        g.cluster_view.remove(&conn_id);
    }
}

fn make_error_message(error_code: i32, class_name: &str, message: &str) -> Vec<Frame> {
    use codecs::{begin_frame, end_frame};
    use protocol::primitives::string_frame;
    let mut hdr = vec![0u8; 13];
    write_i32_le(&mut hdr, 0, 0);
    let mut code = vec![0u8; 4];
    write_i32_le(&mut code, 0, error_code);
    vec![
        Frame {
            flags: UNFRAGMENTED,
            content: hdr,
        },
        begin_frame(),
        begin_frame(),
        Frame {
            flags: 0,
            content: code,
        },
        string_frame(class_name),
        string_frame(message),
        begin_frame(),
        end_frame(),
        end_frame(),
        end_frame(),
    ]
}
