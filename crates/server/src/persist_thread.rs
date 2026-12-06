//! Persistence thread: drains WAL records from the reactor cores over a
//! per-thread SPSC fan-in ring (`spsc::mpsc_channel`), appends them to a WAL
//! segment, group-commit fsyncs on a cadence (or immediately when
//! `Durability::Sync` waiters are queued), and periodically snapshots +
//! truncates.

use crate::events::EventBroker;
use persistence::record::{encode_aux_state, encode_map_clear, encode_map_put, encode_map_remove};
use persistence::{snapshot, wal::WalSegment};
use std::cell::Cell;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use store::{Store, WalSink};

/// RAII guard incrementing a shared in-flight counter on construction and
/// decrementing it with `Release` ordering on drop.
pub struct PersistInflightGuard(Arc<AtomicUsize>);

impl PersistInflightGuard {
    pub fn new(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter.clone())
    }
}

impl Drop for PersistInflightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

thread_local! {
    /// Per-thread count of WAL records pushed by this thread's `Persister`.
    /// Lets `dispatch_bytes` tell with zero contention whether a request emitted
    /// a WAL mutation when `Durability::Sync` is active.
    static WAL_PUSHES: Cell<u64> = const { Cell::new(0) };
    /// Per-thread count of WAL records dropped because the per-thread ring was
    /// full. Lets `dispatch_bytes` fail closed with `IOException` under
    /// `Durability::Sync` instead of returning silent success.
    static WAL_DROPPED: Cell<u64> = const { Cell::new(0) };
}

struct GatePayloads {
    reply: Vec<u8>,
    err_reply: Option<Vec<u8>>,
    has_override: bool,
}

/// Coordination barrier for operations that must await both `Durability::Sync`
/// WAL fsync and another async completion (such as backup replication) before
/// releasing the single deferred client reply to `EventBroker`.
pub struct SyncGate {
    remaining: AtomicU8,
    failed: AtomicBool,
    conn_id: u64,
    payloads: Mutex<Option<GatePayloads>>,
    inflight: Mutex<Option<PersistInflightGuard>>,
}

impl SyncGate {
    pub fn new(parties: u8, conn_id: u64, reply: Vec<u8>, err_reply: Vec<u8>) -> Arc<SyncGate> {
        Arc::new(SyncGate {
            remaining: AtomicU8::new(parties.max(1)),
            failed: AtomicBool::new(false),
            conn_id,
            payloads: Mutex::new(Some(GatePayloads {
                reply,
                err_reply: (!err_reply.is_empty()).then_some(err_reply),
                has_override: false,
            })),
            inflight: Mutex::new(None),
        })
    }

    /// Remaining parties that have not yet called [`Self::complete`].
    pub fn remaining(&self) -> u8 {
        self.remaining.load(Ordering::Acquire)
    }

    /// Attach an in-flight counter guard released once the final party completes.
    pub fn attach_inflight(&self, counter: &Arc<AtomicUsize>) {
        let mut g = self.inflight.lock().unwrap();
        if g.is_none() {
            *g = Some(PersistInflightGuard::new(counter));
        }
    }

    /// Signal completion of one party (`ok = true` on success, `false` on I/O or
    /// replication failure). The last party to complete enqueues either `reply`
    /// (if all succeeded) or `err_override` / `err_reply` (if any failed) via
    /// `broker`.
    pub fn complete(&self, ok: bool, err_override: Option<Vec<u8>>, broker: Option<&EventBroker>) {
        if !ok {
            self.failed.store(true, Ordering::Release);
            if let Some(ov) = err_override {
                let mut g = self.payloads.lock().unwrap();
                if let Some(p) = g.as_mut() {
                    if !p.has_override {
                        p.err_reply = Some(ov);
                        p.has_override = true;
                    }
                }
            }
        }
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            let taken = self.payloads.lock().unwrap().take();
            if let (Some(b), Some(p)) = (broker, taken) {
                let bytes = if self.failed.load(Ordering::Acquire) {
                    p.err_reply.unwrap_or_else(|| default_io_err(&p.reply))
                } else {
                    p.reply
                };
                b.enqueue(self.conn_id, bytes);
            }
            drop(self.inflight.lock().unwrap().take());
        }
    }
}

/// An item queued to the persistence thread.
pub enum PersistJob {
    /// A framed WAL record awaiting append + fsync.
    Record(Vec<u8>),
    /// Sync-durability fence: deliver `reply` (or `err_reply` on I/O failure)
    /// to `conn_id` via `EventBroker` only after all preceding `Record`s have
    /// been `fsync`'d to disk.
    SyncAck {
        conn_id: u64,
        reply: Vec<u8>,
        err_reply: Vec<u8>,
        inflight: Option<PersistInflightGuard>,
    },
    /// Coordinated sync + replication barrier notified after preceding `Record`s
    /// have been `fsync`'d to disk.
    SyncGate(Arc<SyncGate>),
    /// Flush remaining queued records/waiters, write a final snapshot, and exit.
    Shutdown(std::sync::mpsc::SyncSender<()>),
}

/// The store-side durability sink: encodes each mutation into a framed record and
/// hands it to the persistence thread via a per-thread SPSC ring. A full ring
/// drops the record in async mode and increments [`Self::dropped_records`].
#[derive(Clone)]
pub struct Persister {
    tx: spsc::MpscProducer<PersistJob>,
    dropped_records: Arc<AtomicU64>,
    sync_mode: bool,
    inflight_counter: Option<Arc<AtomicUsize>>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
}

impl Persister {
    pub fn channel(cap: usize) -> (Persister, spsc::MpscConsumer<PersistJob>) {
        let (tx, rx) = spsc::mpsc_channel(cap);
        (Self::new(tx), rx)
    }

    pub fn sync_channel(cap: usize) -> (Persister, spsc::MpscConsumer<PersistJob>) {
        let (p, rx) = Self::channel(cap);
        (p.with_sync_mode(true), rx)
    }

    pub fn new(tx: spsc::MpscProducer<PersistJob>) -> Persister {
        Persister {
            tx,
            dropped_records: Arc::new(AtomicU64::new(0)),
            sync_mode: false,
            inflight_counter: None,
            metrics: None,
        }
    }

    pub fn with_sync_mode(mut self, sync: bool) -> Persister {
        self.sync_mode = sync;
        self
    }

    /// Attach an optional shared counter tracking deferred `SyncAck`/`SyncGate`
    /// operations across graceful shutdown.
    pub fn with_inflight_counter(mut self, inflight: Option<Arc<AtomicUsize>>) -> Persister {
        self.inflight_counter = inflight;
        self
    }

    /// Attach an optional shared metrics registry for reporting dropped WAL records.
    pub fn with_metrics(mut self, metrics: Option<Arc<crate::metrics::Metrics>>) -> Persister {
        self.metrics = metrics;
        self
    }

    /// Number of WAL records pushed by the calling thread so far.
    pub fn thread_push_count() -> u64 {
        WAL_PUSHES.with(|c| c.get())
    }

    /// Number of WAL records dropped on the calling thread due to a full ring.
    pub fn thread_dropped_count() -> u64 {
        WAL_DROPPED.with(|c| c.get())
    }

    /// Total WAL records dropped because the per-thread SPSC ring was full.
    pub fn dropped_records(&self) -> u64 {
        self.dropped_records.load(Ordering::Relaxed)
    }

    /// Defer a client's encoded response until the persistence thread completes
    /// `fsync` of all WAL records pushed before this call on this thread.
    /// Uses bounded spin/yield backpressure on a full ring and returns `false`
    /// only if persistently full.
    pub fn defer_until_fsync(&self, conn_id: u64, reply: Vec<u8>) -> bool {
        self.defer_until_fsync_with_err(conn_id, reply, Vec::new())
    }

    /// Like [`Self::defer_until_fsync`], delivering `err_reply` if `append` or
    /// `fsync` fails on the persistence thread.
    pub fn defer_until_fsync_with_err(
        &self,
        conn_id: u64,
        reply: Vec<u8>,
        err_reply: Vec<u8>,
    ) -> bool {
        let inflight = self
            .inflight_counter
            .as_ref()
            .map(PersistInflightGuard::new);
        self.push_with_backoff(PersistJob::SyncAck {
            conn_id,
            reply,
            err_reply,
            inflight,
        })
    }

    /// Queue a [`SyncGate`] fence after preceding WAL records on this thread.
    pub fn defer_gate(&self, gate: Arc<SyncGate>) -> bool {
        if let Some(counter) = self.inflight_counter.as_ref() {
            gate.attach_inflight(counter);
        }
        self.push_with_backoff(PersistJob::SyncGate(gate))
    }

    /// Request graceful shutdown of the persistence thread, flushing all queued
    /// records/waiters and writing a final CRC-verified snapshot before returning.
    pub fn shutdown(&self) {
        let _ = self.shutdown_timeout(Duration::from_secs(30));
    }

    /// Like [`Self::shutdown`], bounded by `timeout`. Returns `true` if the
    /// persistence thread acknowledged completion before `timeout` elapsed.
    pub fn shutdown_timeout(&self, timeout: Duration) -> bool {
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        let deadline = Instant::now() + timeout;
        let mut job = PersistJob::Shutdown(ack_tx);
        loop {
            match self.tx.push(job) {
                Ok(()) => break,
                Err(returned) => {
                    job = returned;
                    if Instant::now() >= deadline {
                        return false;
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        ack_rx.recv_timeout(rem).is_ok()
    }

    fn push_with_backoff(&self, mut job: PersistJob) -> bool {
        for attempt in 0..340u32 {
            match self.tx.push(job) {
                Ok(()) => return true,
                Err(returned) => {
                    job = returned;
                    if attempt < 64 {
                        std::hint::spin_loop();
                    } else if attempt < 320 {
                        std::thread::yield_now();
                    } else {
                        std::thread::sleep(Duration::from_micros(100));
                    }
                }
            }
        }
        false
    }

    fn push_record(&self, buf: Vec<u8>) {
        let ok = if self.sync_mode {
            self.push_with_backoff(PersistJob::Record(buf))
        } else {
            self.tx.push(PersistJob::Record(buf)).is_ok()
        };
        if ok {
            WAL_PUSHES.with(|c| c.set(c.get().wrapping_add(1)));
        } else {
            WAL_DROPPED.with(|c| c.set(c.get().wrapping_add(1)));
            self.dropped_records.fetch_add(1, Ordering::Relaxed);
            if let Some(ref m) = self.metrics {
                m.record_wal_dropped(1);
            }
        }
    }
}

impl WalSink for Persister {
    fn map_put(&self, stamp: u64, ttl_ms: u64, map: &str, key: &[u8], value: &[u8]) {
        let mut buf = Vec::new();
        encode_map_put(&mut buf, stamp, ttl_ms, map, key, value);
        self.push_record(buf);
    }

    fn map_remove(&self, stamp: u64, map: &str, key: &[u8]) {
        let mut buf = Vec::new();
        encode_map_remove(&mut buf, stamp, map, key);
        self.push_record(buf);
    }

    fn aux_state(&self, stamp: u64, kind: u8, name: &str, state: &[u8]) {
        let mut buf = Vec::new();
        encode_aux_state(&mut buf, stamp, kind, name, state);
        self.push_record(buf);
    }

    fn map_clear(&self, stamp: u64, map: &str) {
        let mut buf = Vec::new();
        encode_map_clear(&mut buf, stamp, map);
        self.push_record(buf);
    }
}

enum Waiter {
    Ack {
        conn_id: u64,
        reply: Vec<u8>,
        err_reply: Vec<u8>,
        inflight: Option<PersistInflightGuard>,
    },
    Gate(Arc<SyncGate>),
}

fn default_io_err(reply: &[u8]) -> Vec<u8> {
    use codecs::{begin_frame, end_frame};
    use protocol::fixed::{read_i64_le, write_i32_le, write_i64_le};
    use protocol::frame::{write_message, Frame, UNFRAGMENTED};
    use protocol::primitives::string_frame;

    let corr = if reply.len() >= 18 {
        read_i64_le(reply, 10)
    } else {
        0
    };
    let mut hdr = vec![0u8; 13];
    write_i32_le(&mut hdr, 0, 0);
    write_i64_le(&mut hdr, 4, corr);
    let mut code = vec![0u8; 4];
    write_i32_le(&mut code, 0, -1);
    write_message(&[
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
        string_frame("java.io.IOException"),
        string_frame("WAL persistence failed"),
        begin_frame(),
        end_frame(),
        end_frame(),
        end_frame(),
    ])
}

fn deliver_waiters(waiters: &mut Vec<Waiter>, ok: bool, broker: Option<&EventBroker>) {
    for w in waiters.drain(..) {
        match w {
            Waiter::Ack {
                conn_id,
                reply,
                err_reply,
                inflight,
            } => {
                if let Some(b) = broker {
                    let msg = if ok {
                        reply
                    } else if !err_reply.is_empty() {
                        err_reply
                    } else {
                        default_io_err(&reply)
                    };
                    b.enqueue(conn_id, msg);
                }
                drop(inflight);
            }
            Waiter::Gate(gate) => {
                gate.complete(ok, None, broker);
            }
        }
    }
}

/// Spawn the persistence thread (async mode — no deferred-ack broker).
pub fn spawn_persistence(
    dir: PathBuf,
    store: Arc<Store>,
    rx: spsc::MpscConsumer<PersistJob>,
    flush_ms: u64,
    snapshot_bytes: u64,
) -> std::thread::JoinHandle<()> {
    spawn_persistence_with_broker(dir, store, rx, flush_ms, snapshot_bytes, None)
}

/// Spawn the persistence thread with an optional [`EventBroker`] for
/// `Durability::Sync` deferred-ack delivery after each group-commit `fsync`.
pub fn spawn_persistence_with_broker(
    dir: PathBuf,
    store: Arc<Store>,
    rx: spsc::MpscConsumer<PersistJob>,
    flush_ms: u64,
    snapshot_bytes: u64,
    broker: Option<Arc<EventBroker>>,
) -> std::thread::JoinHandle<()> {
    spawn_persistence_with_metrics(dir, store, rx, flush_ms, snapshot_bytes, broker, None)
}

/// Spawn the persistence thread with an optional [`EventBroker`] and [`Metrics`]
/// registry recording WAL writes, fsync latency, and snapshot counts/errors.
pub fn spawn_persistence_with_metrics(
    dir: PathBuf,
    store: Arc<Store>,
    mut rx: spsc::MpscConsumer<PersistJob>,
    flush_ms: u64,
    snapshot_bytes: u64,
    broker: Option<Arc<EventBroker>>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        if let Err(e) = std::fs::create_dir_all(&dir) {
            crate::logging::log_error!(
                "server::persist",
                "cannot create persistence dir",
                dir = %dir.display(),
                err = %e,
            );
            return;
        }
        // Start a fresh generation above anything recovery replayed.
        let mut generation = persistence::latest_generation(&dir) + 1;
        let mut seg =
            match WalSegment::open(&dir.join(format!("{}{generation}", persistence::WAL_PREFIX))) {
                Ok(s) => s,
                Err(e) => {
                    crate::logging::log_error!(
                        "server::persist",
                        "cannot open WAL segment",
                        err = %e,
                    );
                    return;
                }
            };
        let mut dirty = false;
        let mut batch_err = false;
        let mut last_flush = Instant::now();
        let mut waiters: Vec<Waiter> = Vec::new();
        let mut shutdown_acks: Vec<std::sync::mpsc::SyncSender<()>> = Vec::new();

        loop {
            // Drain everything available into the current segment.
            let mut drained = false;
            while let Some(job) = rx.pop() {
                match job {
                    PersistJob::Record(bytes) => {
                        match seg.append(&bytes) {
                            Ok(()) => {
                                if let Some(ref m) = metrics {
                                    m.record_wal_written(1);
                                }
                            }
                            Err(e) => {
                                crate::logging::log_error!(
                                    "server::persist",
                                    "WAL append failed",
                                    err = %e,
                                );
                                batch_err = true;
                            }
                        }
                        dirty = true;
                    }
                    PersistJob::SyncAck {
                        conn_id,
                        reply,
                        err_reply,
                        inflight,
                    } => {
                        waiters.push(Waiter::Ack {
                            conn_id,
                            reply,
                            err_reply,
                            inflight,
                        });
                    }
                    PersistJob::SyncGate(gate) => {
                        waiters.push(Waiter::Gate(gate));
                    }
                    PersistJob::Shutdown(ack_tx) => {
                        shutdown_acks.push(ack_tx);
                    }
                }
                drained = true;
            }

            if !shutdown_acks.is_empty() {
                if dirty {
                    let t0 = Instant::now();
                    match seg.fsync() {
                        Ok(()) => {
                            if let Some(ref m) = metrics {
                                m.record_fsync(t0.elapsed());
                            }
                        }
                        Err(e) => {
                            crate::logging::log_error!(
                                "server::persist",
                                "shutdown WAL fsync failed",
                                err = %e,
                            );
                            batch_err = true;
                        }
                    }
                }
                let ok = !batch_err;
                deliver_waiters(&mut waiters, ok, broker.as_deref());

                let old = seg.path().to_path_buf();
                let new_gen = generation + 1;
                let rolled = match WalSegment::open(
                    &dir.join(format!("{}{new_gen}", persistence::WAL_PREFIX)),
                ) {
                    Ok(s) => {
                        seg = s;
                        true
                    }
                    Err(e) => {
                        crate::logging::log_error!(
                            "server::persist",
                            "cannot roll WAL on shutdown",
                            err = %e,
                        );
                        false
                    }
                };
                if rolled {
                    let snap = dir.join(format!("{}{new_gen}", persistence::SNAPSHOT_PREFIX));
                    match snapshot::write_snapshot(&snap, &store) {
                        Ok(()) => {
                            if let Some(ref m) = metrics {
                                m.record_snapshot(true);
                            }
                            if let Err(e) = std::fs::remove_file(&old) {
                                crate::logging::log_warn!(
                                    "server::persist",
                                    "cannot remove old WAL",
                                    path = %old.display(),
                                    err = %e,
                                );
                            }
                            if let Err(e) = persistence::prune_below(&dir, new_gen) {
                                crate::logging::log_warn!(
                                    "server::persist",
                                    "prune_below failed",
                                    generation = new_gen,
                                    err = %e,
                                );
                            }
                        }
                        Err(e) => {
                            if let Some(ref m) = metrics {
                                m.record_snapshot(false);
                            }
                            crate::logging::log_error!(
                                "server::persist",
                                "shutdown snapshot failed; keeping old WAL",
                                snapshot = %snap.display(),
                                wal = %old.display(),
                                err = %e,
                            );
                        }
                    }
                }
                drop(seg);
                for ack_tx in shutdown_acks.drain(..) {
                    let _ = ack_tx.send(());
                }
                return;
            }

            // Group-commit fsync: flush immediately when any SyncAck/SyncGate
            // waiter is waiting, or on the periodic cadence for async durability.
            let sync_due = !waiters.is_empty();
            let async_due = dirty && last_flush.elapsed() >= Duration::from_millis(flush_ms);
            if sync_due || async_due {
                if dirty {
                    let t0 = Instant::now();
                    match seg.fsync() {
                        Ok(()) => {
                            if let Some(ref m) = metrics {
                                m.record_fsync(t0.elapsed());
                            }
                        }
                        Err(e) => {
                            crate::logging::log_error!(
                                "server::persist",
                                "WAL fsync failed",
                                err = %e,
                            );
                            batch_err = true;
                        }
                    }
                    dirty = false;
                    last_flush = Instant::now();
                }
                let ok = !batch_err;
                batch_err = false;
                deliver_waiters(&mut waiters, ok, broker.as_deref());
            }

            // Snapshot + truncate once the segment grows past the threshold.
            if seg.len() >= snapshot_bytes {
                if dirty {
                    let t0 = Instant::now();
                    match seg.fsync() {
                        Ok(()) => {
                            if let Some(ref m) = metrics {
                                m.record_fsync(t0.elapsed());
                            }
                        }
                        Err(e) => {
                            crate::logging::log_error!(
                                "server::persist",
                                "pre-snapshot WAL fsync failed",
                                err = %e,
                            );
                            batch_err = true;
                        }
                    }
                    dirty = false;
                    last_flush = Instant::now();
                }
                let ok = !batch_err;
                batch_err = false;
                deliver_waiters(&mut waiters, ok, broker.as_deref());

                let old = seg.path().to_path_buf();
                let new_gen = generation + 1;
                // 1) Roll FIRST so subsequent records land in the new segment.
                match WalSegment::open(&dir.join(format!("{}{new_gen}", persistence::WAL_PREFIX))) {
                    Ok(s) => {
                        seg = s;
                        generation = new_gen;
                    }
                    Err(e) => {
                        crate::logging::log_error!(
                            "server::persist",
                            "cannot roll WAL",
                            err = %e,
                        );
                        continue;
                    }
                }
                // 2) Snapshot AFTER the roll captures everything up to now,
                //    including the just-closed segment's records.
                let snap = dir.join(format!("{}{new_gen}", persistence::SNAPSHOT_PREFIX));
                match snapshot::write_snapshot(&snap, &store) {
                    Ok(()) => {
                        if let Some(ref m) = metrics {
                            m.record_snapshot(true);
                        }
                        // 3) Only remove the superseded segment and older files
                        //    after the snapshot and its directory entry are durable.
                        if let Err(e) = std::fs::remove_file(&old) {
                            crate::logging::log_warn!(
                                "server::persist",
                                "cannot remove old WAL",
                                path = %old.display(),
                                err = %e,
                            );
                        }
                        if let Err(e) = persistence::prune_below(&dir, new_gen) {
                            crate::logging::log_warn!(
                                "server::persist",
                                "prune_below failed",
                                generation = new_gen,
                                err = %e,
                            );
                        }
                    }
                    Err(e) => {
                        if let Some(ref m) = metrics {
                            m.record_snapshot(false);
                        }
                        crate::logging::log_error!(
                            "server::persist",
                            "snapshot failed; keeping old WAL",
                            snapshot = %snap.display(),
                            wal = %old.display(),
                            err = %e,
                        );
                    }
                }
                dirty = false;
            }

            if !drained {
                std::thread::sleep(Duration::from_millis(1)); // idle backoff
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_gate_coordinates_two_parties_and_propagates_failure() {
        let broker = EventBroker::new((1, 1));

        // 1) Both succeed -> delivers success reply once.
        let gate_ok = SyncGate::new(2, 10, b"OK".to_vec(), b"ERR".to_vec());
        gate_ok.complete(true, None, Some(&broker));
        assert!(broker.drain(10).is_empty(), "one party remaining");
        gate_ok.complete(true, None, Some(&broker));
        assert_eq!(broker.drain(10), vec![b"OK".to_vec()]);

        // 2) Persistence fails, replication succeeds -> delivers err_reply.
        let gate_err = SyncGate::new(2, 11, b"OK".to_vec(), b"IOERR".to_vec());
        gate_err.complete(false, None, Some(&broker));
        assert!(broker.drain(11).is_empty());
        gate_err.complete(true, None, Some(&broker));
        assert_eq!(broker.drain(11), vec![b"IOERR".to_vec()]);

        // 3) Override error (e.g. TimeoutException) wins over default err_reply.
        let gate_ov = SyncGate::new(2, 12, b"OK".to_vec(), b"IOERR".to_vec());
        gate_ov.complete(true, None, Some(&broker));
        gate_ov.complete(false, Some(b"TIMEOUT".to_vec()), Some(&broker));
        assert_eq!(broker.drain(12), vec![b"TIMEOUT".to_vec()]);
    }

    #[test]
    fn deliver_waiters_propagates_fsync_failure_as_err_reply() {
        let broker = EventBroker::new((1, 1));
        let mut waiters = vec![
            Waiter::Ack {
                conn_id: 21,
                reply: b"OK".to_vec(),
                err_reply: b"EXPLICIT_IO_ERR".to_vec(),
                inflight: None,
            },
            Waiter::Ack {
                conn_id: 22,
                reply: vec![0u8; 20],
                err_reply: Vec::new(),
                inflight: None,
            },
        ];
        deliver_waiters(&mut waiters, false, Some(&broker));
        assert_eq!(broker.drain(21), vec![b"EXPLICIT_IO_ERR".to_vec()]);
        let fallback = broker.drain(22);
        assert_eq!(fallback.len(), 1);
        assert!(
            fallback[0]
                .windows(b"java.io.IOException".len())
                .any(|w| w == b"java.io.IOException"),
            "fallback error must encode java.io.IOException"
        );
    }

    #[test]
    fn persister_tracks_dropped_records_and_sync_backpressure_returns_false_when_full() {
        let (p, _rx) = Persister::channel(2);
        assert_eq!(p.dropped_records(), 0);
        let d0 = Persister::thread_dropped_count();
        p.map_put(1, 0, "m", b"k1", b"v1");
        p.map_put(2, 0, "m", b"k2", b"v2");
        p.map_put(3, 0, "m", b"k3", b"v3");
        assert_eq!(p.dropped_records(), 1);
        assert_eq!(Persister::thread_dropped_count(), d0 + 1);
        assert!(!p.defer_until_fsync(1, b"ack".to_vec()));

        let (sp, _srx) = Persister::sync_channel(2);
        let d1 = Persister::thread_dropped_count();
        sp.map_put(1, 0, "m", b"a", b"1");
        sp.map_put(2, 0, "m", b"b", b"2");
        sp.map_put(3, 0, "m", b"c", b"3");
        assert_eq!(sp.dropped_records(), 1);
        assert_eq!(Persister::thread_dropped_count(), d1 + 1);
    }

    #[test]
    fn shutdown_flushes_wal_writes_final_snapshot_and_recovers_all_records() {
        let dir = std::env::temp_dir().join(format!(
            "bonsai-persist-unit-shutdown-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let store = Arc::new(Store::new());
        let broker = Arc::new(EventBroker::new((1, 1)));
        let inflight = Arc::new(AtomicUsize::new(0));
        let (persister, rx) = Persister::sync_channel(4096);
        let persister = Arc::new(persister.with_inflight_counter(Some(inflight.clone())));
        store.set_wal_sink(persister.clone());

        // Huge flush interval + huge snapshot threshold so neither fires before shutdown().
        let handle = spawn_persistence_with_broker(
            dir.clone(),
            store.clone(),
            rx,
            60_000,
            1024 * 1024 * 1024,
            Some(broker.clone()),
        );

        for i in 0..50 {
            store.put(
                "m",
                format!("key-{i}").into_bytes(),
                format!("val-{i}").into_bytes(),
            );
        }
        assert!(persister.defer_until_fsync(77, b"FINAL_ACK".to_vec()));
        assert_eq!(inflight.load(Ordering::Acquire), 1);

        persister.shutdown();
        handle.join().unwrap();

        assert_eq!(inflight.load(Ordering::Acquire), 0);
        assert_eq!(broker.drain(77), vec![b"FINAL_ACK".to_vec()]);

        let snaps: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("snapshot."))
            .collect();
        assert_eq!(snaps.len(), 1, "expected final snapshot on shutdown");
        assert!(
            !dir.join("wal.1").exists(),
            "superseded wal.1 should be pruned after final snapshot"
        );

        let recovered = Store::new();
        persistence::recover(&dir, &recovered).unwrap();
        for i in 0..50 {
            assert_eq!(
                recovered.get("m", format!("key-{i}").as_bytes()),
                Some(format!("val-{i}").into_bytes())
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persister_and_thread_record_wal_fsync_snapshot_and_drop_metrics() {
        let metrics = Arc::new(crate::metrics::Metrics::new());

        // Dropped record metric via Persister::with_metrics
        let (drop_p, _rx_full) = Persister::channel(2);
        let drop_p = drop_p.with_metrics(Some(metrics.clone()));
        drop_p.map_put(1, 0, "m", b"k1", b"v1");
        drop_p.map_put(2, 0, "m", b"k2", b"v2");
        drop_p.map_put(3, 0, "m", b"k3", b"v3");
        assert_eq!(metrics.persistence_snapshot().wal_records_dropped, 1);

        // Written WAL, fsync, and shutdown snapshot metrics via spawn_persistence_with_metrics
        let dir = std::env::temp_dir().join(format!(
            "bonsai-persist-unit-metrics-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let store = Arc::new(Store::new());
        let (p, rx) = Persister::channel(64);
        let p = Arc::new(p.with_metrics(Some(metrics.clone())));
        store.set_wal_sink(p.clone());
        let handle = spawn_persistence_with_metrics(
            dir.clone(),
            store.clone(),
            rx,
            5,
            1024 * 1024,
            None,
            Some(metrics.clone()),
        );
        for i in 0..5 {
            store.put("m", format!("k{i}").into_bytes(), b"val".to_vec());
        }
        p.shutdown();
        handle.join().unwrap();

        let snap = metrics.persistence_snapshot();
        assert_eq!(snap.wal_records_written, 5);
        assert!(snap.fsync_total >= 1);
        assert_eq!(snap.snapshots_total, 1);
        assert_eq!(snap.snapshot_errors_total, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
