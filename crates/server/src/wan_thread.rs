//! WAN thread: the only WAN disk+socket writer. It drains captured mutations from
//! the reactor cores over a per-thread SPSC fan-in ring (`spsc::MpscConsumer`)
//! into a durable outbound queue, ships unacked batches to each remote cluster
//! over persistent pooled TCP/kTLS connections with optional shared-token auth,
//! and applies inbound batches via `WanConsumer` (HLC merge).

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use security::tls::{self, Handshake, MemberTls, TlsMode};
use store::{Store, WanMergePolicy};
use wan::{
    decode_msg, decode_msg_with_hits, encode_msg, encode_sync_batch_framed, DecodedWanMsg,
    WanConsumer, WanEnvelope, WanMsg, WanOp, WanQueue, WanRecord,
};

/// Maximum concurrent inbound WAN connections accepted by the listener.
pub const MAX_INBOUND_WAN_CONNS: usize = 64;

/// Maximum framed WAN wire message size (64 MiB).
pub const MAX_WAN_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Default inbound WAN listener port (7801, distinct from member mesh 7701).
pub const DEFAULT_WAN_PORT: u16 = 7801;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const IO_TIMEOUT: Duration = Duration::from_secs(10);
const AUTH_MAGIC: &[u8; 4] = b"WAUT";
const AUTH_OK: &[u8; 4] = b"WAOK";
const MAX_WAN_TOKEN_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backpressure {
    Throw,
    DropOldest,
}

#[derive(Clone)]
pub struct WanConfig {
    pub targets: Vec<String>, // remote WAN endpoints, host:port
    pub listen: u16,          // this cluster's inbound WAN port
    pub batch: usize,         // max records per shipped batch
    pub queue_bytes: u64,     // outbound queue byte bound
    pub backpressure: Backpressure,
    pub poll_ms: u64,
    pub tls: Option<MemberTls>,
    pub token: Option<String>,
}

impl Default for WanConfig {
    fn default() -> Self {
        Self {
            targets: Vec::new(),
            listen: DEFAULT_WAN_PORT,
            batch: 256,
            queue_bytes: 256 * 1024 * 1024,
            backpressure: Backpressure::Throw,
            poll_ms: 50,
            tls: None,
            token: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct WanOptions {
    pub merge_policy: WanMergePolicy,
    pub compression: bool,
    pub delta_encoding: bool,
    pub initial_sync: bool,
    pub enabled: bool,
}

impl Default for WanOptions {
    fn default() -> Self {
        Self {
            merge_policy: WanMergePolicy::LatestUpdate,
            compression: true,
            delta_encoding: true,
            initial_sync: false,
            enabled: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WanTargetStatus {
    pub target: String,
    pub paused: bool,
    pub acked_seq: u64,
    pub lag: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WanRuntimeStatus {
    pub enabled: bool,
    pub listen_port: u16,
    pub merge_policy: WanMergePolicy,
    pub compression: bool,
    pub delta_encoding: bool,
    pub initial_sync: bool,
    pub bytes_raw: u64,
    pub bytes_compressed: u64,
    pub queued_records: u64,
    pub queued_bytes: u64,
    pub shipped_batches: u64,
    pub errors: u64,
    pub targets: Vec<WanTargetStatus>,
}

#[derive(Default)]
struct WanCounters {
    bytes_raw: AtomicU64,
    bytes_compressed: AtomicU64,
    shipped_batches: AtomicU64,
    errors: AtomicU64,
}

struct WanControlState {
    targets: Vec<String>,
    paused: HashSet<String>,
    pending_initial_sync: HashSet<String>,
    conn_gen: HashMap<String, u64>,
    next_gen: u64,
}

impl WanControlState {
    fn new(targets: Vec<String>, initial_sync: bool) -> Self {
        let mut conn_gen = HashMap::new();
        let mut next_gen = 1u64;
        for t in &targets {
            conn_gen.insert(t.clone(), next_gen);
            next_gen += 1;
        }
        let pending_initial_sync = if initial_sync {
            targets.iter().cloned().collect()
        } else {
            HashSet::new()
        };
        Self {
            targets,
            paused: HashSet::new(),
            pending_initial_sync,
            conn_gen,
            next_gen,
        }
    }
}

struct SyncRequest {
    target: Option<String>,
    map: Option<String>,
    on_done: Box<dyn FnOnce(Result<u64, String>) + Send + 'static>,
}

/// Thread-safe runtime control handle for dynamic WAN topology management and
/// bootstrap full-state sync. All topology and queue operations run strictly
/// in-memory / local-disk and never block behind remote TCP I/O.
#[derive(Clone)]
pub struct WanControlHandle {
    state: Arc<Mutex<WanControlState>>,
    queue: Arc<Mutex<Option<WanQueue>>>,
    rx: Arc<Mutex<RxSource>>,
    sync_requests: Arc<Mutex<VecDeque<SyncRequest>>>,
    out_wake: Arc<(Mutex<()>, Condvar)>,
    sync_wake: Arc<(Mutex<()>, Condvar)>,
    counters: Arc<WanCounters>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
    listen_port: u16,
    options: WanOptions,
}

impl WanControlHandle {
    pub fn add_target(&self, target: String, initial_sync: bool) -> Result<(), String> {
        let t = target.trim().to_string();
        if t.is_empty() {
            return Err("WAN target cannot be empty".to_string());
        }
        {
            let mut st = self.state.lock().unwrap();
            if !st.targets.iter().any(|x| x == &t) {
                st.targets.push(t.clone());
                let g = st.next_gen;
                st.next_gen += 1;
                st.conn_gen.insert(t.clone(), g);
                let mut q_guard = self.queue.lock().unwrap();
                if let Some(ref mut q) = *q_guard {
                    q.add_target(&t);
                }
            }
            if initial_sync {
                st.pending_initial_sync.insert(t);
            }
            let q_guard = self.queue.lock().unwrap();
            if let Some(ref q) = *q_guard {
                publish_wan_metrics(self.metrics.as_deref(), q, &st.targets);
            }
        }
        self.out_wake.1.notify_all();
        if initial_sync {
            self.sync_wake.1.notify_all();
        }
        Ok(())
    }

    pub fn remove_target(&self, target: &str) -> Result<bool, String> {
        let existed = {
            let mut st = self.state.lock().unwrap();
            let before = st.targets.len();
            st.targets.retain(|x| x != target);
            st.paused.remove(target);
            st.pending_initial_sync.remove(target);
            st.conn_gen.remove(target);
            let mut q_guard = self.queue.lock().unwrap();
            let q_removed = q_guard
                .as_mut()
                .map(|q| q.remove_target(target))
                .unwrap_or(false);
            if let Some(ref q) = *q_guard {
                publish_wan_metrics(self.metrics.as_deref(), q, &st.targets);
            }
            st.targets.len() != before || q_removed
        };
        self.out_wake.1.notify_all();
        Ok(existed)
    }

    pub fn pause_target(&self, target: Option<&str>) -> Result<(), String> {
        let mut st = self.state.lock().unwrap();
        match target {
            Some(t) => {
                if st.targets.iter().any(|x| x == t) {
                    st.paused.insert(t.to_string());
                } else {
                    return Err(format!("unknown WAN target: {t}"));
                }
            }
            None => {
                let all = st.targets.clone();
                for t in all {
                    st.paused.insert(t);
                }
            }
        }
        Ok(())
    }

    pub fn resume_target(&self, target: Option<&str>) -> Result<(), String> {
        {
            let mut st = self.state.lock().unwrap();
            match target {
                Some(t) => {
                    if st.targets.iter().any(|x| x == t) {
                        st.paused.remove(t);
                    } else {
                        return Err(format!("unknown WAN target: {t}"));
                    }
                }
                None => {
                    st.paused.clear();
                }
            }
        }
        self.out_wake.1.notify_all();
        self.sync_wake.1.notify_all();
        Ok(())
    }

    /// Enqueue an asynchronous full-state bootstrap sync onto the dedicated
    /// sync worker thread without blocking the caller.
    pub fn schedule_sync<F>(
        &self,
        target: Option<&str>,
        map: Option<&str>,
        on_done: F,
    ) -> Result<(), String>
    where
        F: FnOnce(Result<u64, String>) + Send + 'static,
    {
        if let Some(t) = target {
            let st = self.state.lock().unwrap();
            if !st.targets.iter().any(|x| x == t) {
                return Err(format!("unknown WAN target: {t}"));
            }
        }
        {
            let mut reqs = self.sync_requests.lock().unwrap();
            reqs.push_back(SyncRequest {
                target: target.map(str::to_string),
                map: map.map(str::to_string),
                on_done: Box::new(on_done),
            });
        }
        self.sync_wake.1.notify_all();
        Ok(())
    }

    /// Execute a full-state bootstrap sync on the dedicated sync worker thread
    /// and wait (bounded) for its completion.
    pub fn trigger_sync(&self, target: Option<&str>, map: Option<&str>) -> Result<u64, String> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.schedule_sync(target, map, move |res| {
            let _ = tx.send(res);
        })?;
        rx.recv_timeout(Duration::from_secs(30))
            .map_err(|_| "WAN trigger_sync timed out".to_string())?
    }

    pub fn clear_queues(&self) -> Result<(), String> {
        {
            let mut rx_guard = self.rx.lock().unwrap();
            while rx_guard.pop_envelope().is_some() {}
        }
        let st = self.state.lock().unwrap();
        let mut q_guard = self.queue.lock().unwrap();
        if let Some(ref mut q) = *q_guard {
            q.clear().map_err(|e| format!("WAN clear failed: {e}"))?;
            publish_wan_metrics(self.metrics.as_deref(), q, &st.targets);
        }
        Ok(())
    }

    pub fn status(&self) -> WanRuntimeStatus {
        let (targets_list, paused) = {
            let st = self.state.lock().unwrap();
            (st.targets.clone(), st.paused.clone())
        };
        let (queued_records, queued_bytes, targets) = {
            let q_guard = self.queue.lock().unwrap();
            match *q_guard {
                Some(ref q) => {
                    let ts = targets_list
                        .iter()
                        .map(|t| WanTargetStatus {
                            target: t.clone(),
                            paused: paused.contains(t),
                            acked_seq: q.target_acked(t),
                            lag: q.target_lag(t) as u64,
                        })
                        .collect();
                    (q.len() as u64, q.bytes(), ts)
                }
                None => {
                    let ts = targets_list
                        .iter()
                        .map(|t| WanTargetStatus {
                            target: t.clone(),
                            paused: paused.contains(t),
                            acked_seq: 0,
                            lag: 0,
                        })
                        .collect();
                    (0, 0, ts)
                }
            }
        };
        WanRuntimeStatus {
            enabled: self.options.enabled,
            listen_port: self.listen_port,
            merge_policy: self.options.merge_policy,
            compression: self.options.compression,
            delta_encoding: self.options.delta_encoding,
            initial_sync: self.options.initial_sync,
            bytes_raw: self.counters.bytes_raw.load(Ordering::Relaxed),
            bytes_compressed: self.counters.bytes_compressed.load(Ordering::Relaxed),
            queued_records,
            queued_bytes,
            shipped_batches: self.counters.shipped_batches.load(Ordering::Relaxed),
            errors: self.counters.errors.load(Ordering::Relaxed),
            targets,
        }
    }
}

fn env_u64(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn read_pem(primary: &str, fallback: &str) -> Vec<u8> {
    let path = std::env::var(primary)
        .or_else(|_| std::env::var(fallback))
        .unwrap_or_else(|_| panic!("{primary} (or {fallback}) required when WAN TLS is enabled"));
    std::fs::read(&path).unwrap_or_else(|e| panic!("cannot read {path}: {e}"))
}

/// Parse WAN config from the environment. Returns `None` (WAN disabled) unless
/// `BONSAI_WAN_TARGETS` is set.
pub fn wan_config() -> Option<WanConfig> {
    let targets: Vec<String> = std::env::var("BONSAI_WAN_TARGETS")
        .ok()?
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if targets.is_empty() {
        return None;
    }
    let tls_mode = TlsMode::from_env(std::env::var("BONSAI_WAN_TLS").ok().as_deref())
        .unwrap_or_else(|e| panic!("invalid BONSAI_WAN_TLS: {e}"));
    let tls = if tls_mode.tls_enabled() {
        let certs = tls::load_certs(&read_pem("BONSAI_WAN_TLS_CERT", "BONSAI_TLS_CERT"))
            .expect("invalid WAN TLS cert");
        let key = tls::load_private_key(&read_pem("BONSAI_WAN_TLS_KEY", "BONSAI_TLS_KEY"))
            .expect("invalid WAN TLS key");
        let ca = tls::load_ca(&read_pem("BONSAI_WAN_TLS_CA", "BONSAI_TLS_CA"))
            .expect("invalid WAN TLS CA");
        Some(MemberTls::new(tls_mode, certs, key, ca).expect("build WAN mTLS"))
    } else {
        None
    };
    let token = std::env::var("BONSAI_WAN_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    Some(WanConfig {
        targets,
        listen: env_u64("BONSAI_WAN_PORT", u64::from(DEFAULT_WAN_PORT)) as u16,
        batch: env_u64("BONSAI_WAN_BATCH", 256) as usize,
        queue_bytes: env_u64("BONSAI_WAN_QUEUE_MB", 256) * 1024 * 1024,
        backpressure: match std::env::var("BONSAI_WAN_BACKPRESSURE").as_deref() {
            Ok("drop-oldest") => Backpressure::DropOldest,
            _ => Backpressure::Throw,
        },
        poll_ms: env_u64("BONSAI_WAN_POLL_MS", 50),
        tls,
        token,
    })
}

/// Constant-time byte-slice comparison for WAN shared token verification.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let max_len = a.len().max(b.len());
    for i in 0..max_len {
        let x = if i < a.len() { a[i] } else { 0 };
        let y = if i < b.len() { b[i] } else { 0 };
        diff |= (x ^ y) as usize;
    }
    std::hint::black_box(diff) == 0
}

fn read_retry_eintr(sock: &TcpStream, buf: &mut [u8]) -> io::Result<usize> {
    loop {
        match (&*sock).read(buf) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            res => return res,
        }
    }
}

struct WanStream {
    sock: TcpStream,
    hs: Option<Handshake>,
    pending_plain: Vec<u8>,
    plain_pos: usize,
}

impl WanStream {
    fn plain(sock: TcpStream) -> Self {
        Self {
            sock,
            hs: None,
            pending_plain: Vec::new(),
            plain_pos: 0,
        }
    }

    fn drive_handshake(sock: TcpStream, mut hs: Handshake, client_first: bool) -> io::Result<Self> {
        let mut send = Vec::new();
        let mut plain = Vec::new();
        let mut tmp = [0u8; 16 * 1024];

        if client_first {
            let done = hs.pump(&[], &mut send, &mut plain)?;
            if !send.is_empty() {
                (&sock).write_all(&send)?;
                (&sock).flush()?;
                send.clear();
            }
            if done {
                let hs = hs.try_into_ktls(sock.as_raw_fd())?;
                return Ok(Self {
                    sock,
                    hs,
                    pending_plain: plain,
                    plain_pos: 0,
                });
            }
        }

        loop {
            let n = read_retry_eintr(&sock, &mut tmp)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "WAN TLS handshake closed by peer",
                ));
            }
            let done = hs.pump(&tmp[..n], &mut send, &mut plain)?;
            if !send.is_empty() {
                (&sock).write_all(&send)?;
                (&sock).flush()?;
                send.clear();
            }
            if done {
                let hs = hs.try_into_ktls(sock.as_raw_fd())?;
                return Ok(Self {
                    sock,
                    hs,
                    pending_plain: plain,
                    plain_pos: 0,
                });
            }
        }
    }
}

impl Read for WanStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.plain_pos < self.pending_plain.len() {
            let avail = &self.pending_plain[self.plain_pos..];
            let n = avail.len().min(buf.len());
            buf[..n].copy_from_slice(&avail[..n]);
            self.plain_pos += n;
            if self.plain_pos == self.pending_plain.len() {
                self.pending_plain.clear();
                self.plain_pos = 0;
            }
            return Ok(n);
        }
        if let Some(ref mut hs) = self.hs {
            if buf.is_empty() {
                return Ok(0);
            }
            let mut tmp = [0u8; 16 * 1024];
            let mut send = Vec::new();
            loop {
                if hs.peer_closed() {
                    return Ok(0);
                }
                let n = read_retry_eintr(&self.sock, &mut tmp)?;
                if n == 0 {
                    if hs.has_buffered_tls() {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "truncated TLS record",
                        ));
                    }
                    return Ok(0);
                }
                hs.pump(&tmp[..n], &mut send, &mut self.pending_plain)?;
                if !send.is_empty() {
                    (&self.sock).write_all(&send)?;
                    (&self.sock).flush()?;
                    send.clear();
                }
                if !self.pending_plain.is_empty() {
                    let avail = &self.pending_plain[self.plain_pos..];
                    let copied = avail.len().min(buf.len());
                    buf[..copied].copy_from_slice(&avail[..copied]);
                    self.plain_pos += copied;
                    if self.plain_pos == self.pending_plain.len() {
                        self.pending_plain.clear();
                        self.plain_pos = 0;
                    }
                    return Ok(copied);
                }
                if hs.peer_closed() {
                    return Ok(0);
                }
            }
        } else {
            read_retry_eintr(&self.sock, buf)
        }
    }
}

impl Write for WanStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(ref mut hs) = self.hs {
            if buf.is_empty() {
                return Ok(0);
            }
            let mut cipher = Vec::new();
            hs.encrypt(buf, &mut cipher)?;
            (&self.sock).write_all(&cipher)?;
            Ok(buf.len())
        } else {
            loop {
                match self.sock.write(buf) {
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    res => return res,
                }
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.sock.flush()
    }
}

// ---- length-prefixed framing over TCP/kTLS: [len:u32-le][payload] ----
fn write_frame(w: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAN frame exceeds u32"))?;
    if bytes.len() > MAX_WAN_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "WAN frame exceeds MAX_WAN_FRAME_BYTES",
        ));
    }
    w.write_all(&len.to_le_bytes())?;
    w.write_all(bytes)?;
    w.flush()
}

fn read_frame_bounded(r: &mut impl Read, max_bytes: usize) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf)?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("WAN frame length {len} out of bounds (max {max_bytes})"),
        ));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    Ok(buf)
}

fn connect_target_with_timeout(
    target: &str,
    tls: Option<&MemberTls>,
    token: Option<&str>,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> io::Result<WanStream> {
    let mut last_err = None;
    let mut stream_opt = None;
    for addr in target.to_socket_addrs()? {
        match TcpStream::connect_timeout(&addr, connect_timeout) {
            Ok(s) => {
                stream_opt = Some(s);
                break;
            }
            Err(e) => last_err = Some(e),
        }
    }
    let sock = match stream_opt {
        Some(s) => s,
        None => {
            return Err(last_err.unwrap_or_else(|| {
                io::Error::new(io::ErrorKind::AddrNotAvailable, "no resolved WAN target")
            }))
        }
    };
    sock.set_read_timeout(Some(io_timeout))?;
    sock.set_write_timeout(Some(io_timeout))?;
    let _ = sock.set_nodelay(true);

    let mut stream = match tls {
        Some(mtls) if mtls.mode().tls_enabled() => {
            let hs = mtls.dial()?;
            WanStream::drive_handshake(sock, hs, true)?
        }
        _ => WanStream::plain(sock),
    };

    if let Some(tok) = token {
        let mut auth_frame = Vec::with_capacity(AUTH_MAGIC.len() + tok.len());
        auth_frame.extend_from_slice(AUTH_MAGIC);
        auth_frame.extend_from_slice(tok.as_bytes());
        write_frame(&mut stream, &auth_frame)?;
        let ack = read_frame_bounded(&mut stream, 64)?;
        if ack != AUTH_OK {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "WAN target rejected auth token",
            ));
        }
    }

    Ok(stream)
}

fn connect_target(
    target: &str,
    tls: Option<&MemberTls>,
    token: Option<&str>,
) -> io::Result<WanStream> {
    connect_target_with_timeout(target, tls, token, CONNECT_TIMEOUT, IO_TIMEOUT)
}

/// Ship one already-encoded `WanMsg::Batch` over a persistent pooled `WanStream`.
fn ship_batch_on(stream: &mut WanStream, wire_bytes: &[u8]) -> io::Result<u64> {
    write_frame(stream, wire_bytes)?;
    match decode_msg(&read_frame_bounded(stream, MAX_WAN_FRAME_BYTES)?) {
        Some(WanMsg::Ack { up_to_seq }) => Ok(up_to_seq),
        _ => Err(io::Error::new(io::ErrorKind::InvalidData, "bad WAN ack")),
    }
}

fn ship_sync_batch_on(
    stream: &mut WanStream,
    wire_bytes: &[u8],
    expected_batch_id: u64,
) -> io::Result<()> {
    write_frame(stream, wire_bytes)?;
    match decode_msg(&read_frame_bounded(stream, MAX_WAN_FRAME_BYTES)?) {
        Some(WanMsg::SyncAck { batch_id }) if batch_id == expected_batch_id => Ok(()),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad WAN sync ack",
        )),
    }
}

struct ConnGuard(Arc<AtomicUsize>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Handle for requesting graceful shutdown of inbound, outbound, and sync WAN threads.
#[derive(Clone)]
pub struct WanShutdownHandle {
    stop: Arc<AtomicBool>,
    inbound_handle: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
    sync_handle: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
    out_wake: Arc<(Mutex<()>, Condvar)>,
    sync_wake: Arc<(Mutex<()>, Condvar)>,
}

impl WanShutdownHandle {
    /// Signal the WAN inbound listener, outbound drain/ship loop, and sync worker to shut down.
    pub fn request_shutdown(&self) {
        self.stop.store(true, Ordering::Release);
        self.out_wake.1.notify_all();
        self.sync_wake.1.notify_all();
    }

    /// Returns `true` once shutdown has been requested.
    pub fn is_shutdown(&self) -> bool {
        self.stop.load(Ordering::Acquire)
    }

    /// Join the WAN sync worker thread if not already joined.
    pub fn join_sync(&self) {
        if let Some(h) = self.sync_handle.lock().unwrap().take() {
            let _ = h.join();
        }
    }

    /// Join the inbound WAN listener and sync worker threads if not already joined.
    pub fn join_inbound(&self) {
        if let Some(h) = self.inbound_handle.lock().unwrap().take() {
            let _ = h.join();
        }
        self.join_sync();
    }
}

struct InboundConfig {
    listen: u16,
    store: Arc<Store>,
    tls: Option<MemberTls>,
    token: Option<String>,
    merge_policy: WanMergePolicy,
    stop: Arc<AtomicBool>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
    counters: Arc<WanCounters>,
}

/// Inbound listener: enforce bounded concurrency, optional TLS/auth, and apply
/// each received batch via `WanConsumer`.
fn inbound_loop(cfg: InboundConfig) {
    let InboundConfig {
        listen,
        store,
        tls,
        token,
        merge_policy,
        stop,
        metrics,
        counters,
    } = cfg;
    let l = match TcpListener::bind(("0.0.0.0", listen)) {
        Ok(l) => l,
        Err(e) => {
            counters.errors.fetch_add(1, Ordering::Relaxed);
            if let Some(ref m) = metrics {
                m.inc_wan_errors();
            }
            crate::logging::log_error!(
                "server::wan",
                "WAN inbound bind failed",
                port = listen,
                err = %e,
            );
            return;
        }
    };
    if let Err(e) = l.set_nonblocking(true) {
        counters.errors.fetch_add(1, Ordering::Relaxed);
        if let Some(ref m) = metrics {
            m.inc_wan_errors();
        }
        crate::logging::log_error!(
            "server::wan",
            "WAN inbound set_nonblocking failed",
            err = %e,
        );
        return;
    }
    let active = Arc::new(AtomicUsize::new(0));
    let consumer = Arc::new(Mutex::new(WanConsumer::with_policy(merge_policy)));
    loop {
        if stop.load(Ordering::Acquire) {
            return;
        }
        loop {
            if stop.load(Ordering::Acquire) {
                return;
            }
            match l.accept() {
                Ok((conn, _)) => {
                    let _ = conn.set_nonblocking(false);
                    let prev = active.fetch_add(1, Ordering::AcqRel);
                    if prev >= MAX_INBOUND_WAN_CONNS {
                        active.fetch_sub(1, Ordering::AcqRel);
                        drop(conn);
                        continue;
                    }
                    let guard = ConnGuard(active.clone());
                    let store = store.clone();
                    let consumer = consumer.clone();
                    let tls = tls.clone();
                    let token = token.clone();
                    std::thread::spawn(move || {
                        let _guard = guard;
                        handle_inbound(conn, store, consumer, tls, token);
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
        if stop.load(Ordering::Acquire) {
            return;
        }
        let mut pfd = libc::pollfd {
            fd: l.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` is a valid single-element `pollfd` referencing live listener `l`.
        let _ = unsafe { libc::poll(&mut pfd, 1, 50) };
    }
}

fn handle_inbound(
    sock: TcpStream,
    store: Arc<Store>,
    consumer: Arc<Mutex<WanConsumer>>,
    tls: Option<MemberTls>,
    token: Option<String>,
) {
    if sock.set_read_timeout(Some(IO_TIMEOUT)).is_err()
        || sock.set_write_timeout(Some(IO_TIMEOUT)).is_err()
    {
        return;
    }
    let _ = sock.set_nodelay(true);

    let mut stream = match tls {
        Some(mtls) if mtls.mode().tls_enabled() => {
            let use_tls = match mtls.mode() {
                TlsMode::Disabled => false,
                TlsMode::Required => true,
                TlsMode::Permissive => {
                    let mut first = [0u8; 1];
                    loop {
                        match sock.peek(&mut first) {
                            Ok(1) => break first[0] == 0x16,
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            _ => return,
                        }
                    }
                }
            };
            if use_tls {
                let Ok(hs) = mtls.accept() else {
                    return;
                };
                match WanStream::drive_handshake(sock, hs, false) {
                    Ok(s) => s,
                    Err(_) => return,
                }
            } else {
                WanStream::plain(sock)
            }
        }
        _ => WanStream::plain(sock),
    };

    if let Some(expected) = token.as_deref() {
        let Ok(frame) = read_frame_bounded(&mut stream, MAX_WAN_TOKEN_BYTES + AUTH_MAGIC.len())
        else {
            return;
        };
        if frame.len() < AUTH_MAGIC.len()
            || &frame[..AUTH_MAGIC.len()] != AUTH_MAGIC
            || !ct_eq(&frame[AUTH_MAGIC.len()..], expected.as_bytes())
        {
            return;
        }
        if write_frame(&mut stream, AUTH_OK).is_err() {
            return;
        }
    }

    loop {
        let frame = match read_frame_bounded(&mut stream, MAX_WAN_FRAME_BYTES) {
            Ok(f) => f,
            Err(_) => return, // peer closed, timeout, or oversize frame
        };
        match decode_msg_with_hits(&frame) {
            Some(DecodedWanMsg {
                msg: WanMsg::Batch { up_to_seq, records },
                hits,
            }) => {
                consumer
                    .lock()
                    .unwrap()
                    .apply_batch_with_hits(&store, &records, hits.as_deref());
                if write_frame(&mut stream, &encode_msg(&WanMsg::Ack { up_to_seq })).is_err() {
                    return;
                }
            }
            Some(DecodedWanMsg {
                msg: WanMsg::SyncBatch { batch_id, records },
                hits,
            }) => {
                consumer
                    .lock()
                    .unwrap()
                    .apply_batch_with_hits(&store, &records, hits.as_deref());
                if write_frame(&mut stream, &encode_msg(&WanMsg::SyncAck { batch_id })).is_err() {
                    return;
                }
            }
            _ => return,
        }
    }
}

enum RxSource {
    Record(spsc::MpscConsumer<WanRecord>),
    Envelope(spsc::MpscConsumer<WanEnvelope>),
}

impl RxSource {
    fn pop_envelope(&mut self) -> Option<WanEnvelope> {
        match self {
            RxSource::Record(rx) => rx.pop().map(WanEnvelope::from),
            RxSource::Envelope(rx) => rx.pop(),
        }
    }
}

fn drain_rx_into_queue(
    rx: &Mutex<RxSource>,
    queue: &Mutex<Option<WanQueue>>,
    cfg: &WanConfig,
    metrics: Option<&crate::metrics::Metrics>,
    counters: &WanCounters,
) -> bool {
    let mut rx_guard = rx.lock().unwrap();
    let mut q_guard = queue.lock().unwrap();
    let Some(ref mut q) = *q_guard else {
        return false;
    };
    let mut appended = false;
    while let Some(env) = rx_guard.pop_envelope() {
        if q.would_exceed(cfg.queue_bytes) {
            match cfg.backpressure {
                Backpressure::Throw => break,
                Backpressure::DropOldest => {
                    if let Err(e) = q.drop_oldest_for_limit(cfg.queue_bytes) {
                        counters.errors.fetch_add(1, Ordering::Relaxed);
                        if let Some(m) = metrics {
                            m.inc_wan_errors();
                        }
                        crate::logging::log_error!(
                            "server::wan",
                            "WAN drop_oldest failed",
                            err = %e,
                        );
                        break;
                    }
                }
            }
        }
        if let Err(e) = q.append_envelope_buffered(&env) {
            counters.errors.fetch_add(1, Ordering::Relaxed);
            if let Some(m) = metrics {
                m.inc_wan_errors();
            }
            crate::logging::log_error!("server::wan", "WAN append failed", err = %e);
            break;
        }
        appended = true;
    }
    if appended {
        if let Err(e) = q.sync() {
            counters.errors.fetch_add(1, Ordering::Relaxed);
            if let Some(m) = metrics {
                m.inc_wan_errors();
            }
            crate::logging::log_error!("server::wan", "WAN sync failed", err = %e);
        }
    }
    appended
}

fn publish_wan_metrics(
    metrics: Option<&crate::metrics::Metrics>,
    q: &WanQueue,
    targets: &[String],
) {
    let Some(m) = metrics else {
        return;
    };
    let queued_records = q.len() as u64;
    let queued_bytes = q.bytes();
    let mut lag = Vec::with_capacity(targets.len());
    for t in targets {
        lag.push((t.clone(), q.target_lag(t) as u64));
    }
    m.update_wan(queued_records, queued_bytes, lag);
}

struct SyncCtx<'a> {
    store: &'a Store,
    cfg: &'a WanConfig,
    options: &'a WanOptions,
    metrics: Option<&'a crate::metrics::Metrics>,
    counters: &'a WanCounters,
}

fn sync_target_full_state(
    ctx: &SyncCtx<'_>,
    target: &str,
    map_filter: Option<&str>,
) -> Result<u64, String> {
    let entries = ctx.store.all_entries_with_ttl_and_hits();
    let mut items: Vec<(WanRecord, u32)> = entries
        .into_iter()
        .filter(|(m, ..)| map_filter.is_none_or(|f| m == f))
        .map(|(map, key, value, ttl_ms, stamp, hits)| {
            (
                WanRecord {
                    op: WanOp::Put,
                    stamp,
                    ttl_ms,
                    map,
                    key,
                    value,
                },
                hits,
            )
        })
        .collect();
    if map_filter.is_none() {
        for (kind, name, state) in ctx.store.all_aux() {
            items.push((
                WanRecord {
                    op: WanOp::Aux(kind),
                    stamp: ctx.store.next_stamp(),
                    ttl_ms: 0,
                    map: name,
                    key: Vec::new(),
                    value: state,
                },
                1,
            ));
        }
    }
    if items.is_empty() {
        return Ok(0);
    }

    let mut stream = connect_target_with_timeout(
        target,
        ctx.cfg.tls.as_ref(),
        ctx.cfg.token.as_deref(),
        Duration::from_secs(2),
        IO_TIMEOUT,
    )
    .map_err(|e| {
        ctx.counters.errors.fetch_add(1, Ordering::Relaxed);
        if let Some(m) = ctx.metrics {
            m.inc_wan_errors();
        }
        format!("WAN sync to {target} failed: {e}")
    })?;

    let batch_limit = ctx.cfg.batch.max(1);
    let mut synced = 0u64;
    for (idx, chunk) in items.chunks(batch_limit).enumerate() {
        let batch_id = (idx as u64) + 1;
        let recs: Vec<WanRecord> = chunk.iter().map(|(r, _)| r.clone()).collect();
        let hits: Vec<u32> = chunk.iter().map(|(_, h)| *h).collect();
        let (wire_bytes, raw_bytes) = encode_sync_batch_framed(
            batch_id,
            &recs,
            Some(&hits),
            ctx.options.compression,
            ctx.options.delta_encoding,
        );

        if let Err(e) = ship_sync_batch_on(&mut stream, &wire_bytes, batch_id) {
            ctx.counters.errors.fetch_add(1, Ordering::Relaxed);
            if let Some(m) = ctx.metrics {
                m.inc_wan_errors();
            }
            return Err(format!("WAN sync to {target} failed: {e}"));
        }
        ctx.counters.shipped_batches.fetch_add(1, Ordering::Relaxed);
        ctx.counters
            .bytes_raw
            .fetch_add(raw_bytes as u64, Ordering::Relaxed);
        ctx.counters
            .bytes_compressed
            .fetch_add(wire_bytes.len() as u64, Ordering::Relaxed);
        if let Some(m) = ctx.metrics {
            m.inc_wan_shipped_batches();
            m.record_wan_bytes(raw_bytes as u64, wire_bytes.len() as u64);
        }
        synced += chunk.len() as u64;
    }
    Ok(synced)
}

/// Spawn the WAN threads (inbound listener + outbound drain/ship). Owns all WAN
/// disk under `dir` and the WAN sockets. Returns the outbound thread's handle.
pub fn spawn_wan(
    dir: PathBuf,
    store: Arc<Store>,
    rx: spsc::MpscConsumer<WanRecord>,
    cfg: WanConfig,
) -> std::thread::JoinHandle<()> {
    spawn_wan_with_shutdown(dir, store, rx, cfg, 5000).0
}

/// Spawn the WAN threads with a [`WanShutdownHandle`] for graceful bounded drain.
pub fn spawn_wan_with_shutdown(
    dir: PathBuf,
    store: Arc<Store>,
    rx: spsc::MpscConsumer<WanRecord>,
    cfg: WanConfig,
    shutdown_timeout_ms: u64,
) -> (std::thread::JoinHandle<()>, WanShutdownHandle) {
    spawn_wan_with_metrics(dir, store, rx, cfg, shutdown_timeout_ms, None)
}

/// Spawn the WAN threads with a [`WanShutdownHandle`] and optional [`Metrics`]
/// registry recording queued records/bytes, per-target lag, shipped batches, and errors.
pub fn spawn_wan_with_metrics(
    dir: PathBuf,
    store: Arc<Store>,
    rx: spsc::MpscConsumer<WanRecord>,
    cfg: WanConfig,
    shutdown_timeout_ms: u64,
    metrics: Option<Arc<crate::metrics::Metrics>>,
) -> (std::thread::JoinHandle<()>, WanShutdownHandle) {
    let (jh, sh, _ctrl) = spawn_wan_inner(
        dir,
        store,
        RxSource::Record(rx),
        cfg,
        WanOptions::default(),
        shutdown_timeout_ms,
        metrics,
    );
    (jh, sh)
}

/// Spawn the WAN threads with full [`WanOptions`] (merge policy, compression,
/// delta encoding, initial bootstrap sync) and a [`WanControlHandle`] for runtime
/// topology management (`add_target`, `remove_target`, `pause_target`, `resume_target`,
/// `trigger_sync`, `clear_queues`, `status`).
pub fn spawn_wan_with_options(
    dir: PathBuf,
    store: Arc<Store>,
    rx: spsc::MpscConsumer<WanEnvelope>,
    cfg: WanConfig,
    options: WanOptions,
    shutdown_timeout_ms: u64,
    metrics: Option<Arc<crate::metrics::Metrics>>,
) -> (
    std::thread::JoinHandle<()>,
    WanShutdownHandle,
    WanControlHandle,
) {
    spawn_wan_inner(
        dir,
        store,
        RxSource::Envelope(rx),
        cfg,
        options,
        shutdown_timeout_ms,
        metrics,
    )
}

fn spawn_wan_inner(
    dir: PathBuf,
    store: Arc<Store>,
    rx: RxSource,
    cfg: WanConfig,
    options: WanOptions,
    shutdown_timeout_ms: u64,
    metrics: Option<Arc<crate::metrics::Metrics>>,
) -> (
    std::thread::JoinHandle<()>,
    WanShutdownHandle,
    WanControlHandle,
) {
    let stop = Arc::new(AtomicBool::new(false));
    let counters = Arc::new(WanCounters::default());
    let out_wake = Arc::new((Mutex::new(()), Condvar::new()));
    let sync_wake = Arc::new((Mutex::new(()), Condvar::new()));

    let inbound_cfg = InboundConfig {
        listen: cfg.listen,
        store: store.clone(),
        tls: cfg.tls.clone(),
        token: cfg.token.clone(),
        merge_policy: options.merge_policy,
        stop: stop.clone(),
        metrics: metrics.clone(),
        counters: counters.clone(),
    };
    let inbound_jh = std::thread::spawn(move || {
        inbound_loop(inbound_cfg);
    });

    // Open durable WanQueue synchronously so WanControlHandle is immediately usable
    // without waiting for outbound_jh, and log any open error once without panicking.
    let opened_queue = if let Err(e) = std::fs::create_dir_all(&dir) {
        counters.errors.fetch_add(1, Ordering::Relaxed);
        if let Some(ref m) = metrics {
            m.inc_wan_errors();
        }
        crate::logging::log_error!(
            "server::wan",
            "WAN dir create failed",
            dir = %dir.display(),
            err = %e,
        );
        None
    } else {
        match WanQueue::open(&dir) {
            Ok(mut q) => {
                q.set_targets(&cfg.targets);
                publish_wan_metrics(metrics.as_deref(), &q, &cfg.targets);
                Some(q)
            }
            Err(e) => {
                counters.errors.fetch_add(1, Ordering::Relaxed);
                if let Some(ref m) = metrics {
                    m.inc_wan_errors();
                }
                crate::logging::log_error!(
                    "server::wan",
                    "WAN queue open failed",
                    dir = %dir.display(),
                    err = %e,
                );
                None
            }
        }
    };

    let state = Arc::new(Mutex::new(WanControlState::new(
        cfg.targets.clone(),
        options.initial_sync,
    )));
    let queue = Arc::new(Mutex::new(opened_queue));
    let rx = Arc::new(Mutex::new(rx));
    let sync_requests: Arc<Mutex<VecDeque<SyncRequest>>> = Arc::new(Mutex::new(VecDeque::new()));

    let ctrl_handle = WanControlHandle {
        state: state.clone(),
        queue: queue.clone(),
        rx: rx.clone(),
        sync_requests: sync_requests.clone(),
        out_wake: out_wake.clone(),
        sync_wake: sync_wake.clone(),
        counters: counters.clone(),
        metrics: metrics.clone(),
        listen_port: cfg.listen,
        options: options.clone(),
    };

    // Dedicated sync worker thread: executes initial_sync retries and explicit
    // schedule_sync/trigger_sync requests over ephemeral WanStreams without
    // stalling outbound incremental shipping or blocking WanControlHandle.
    let sync_jh = {
        let stop = stop.clone();
        let state = state.clone();
        let sync_requests = sync_requests.clone();
        let sync_wake = sync_wake.clone();
        let store = store.clone();
        let cfg = cfg.clone();
        let options = options.clone();
        let metrics = metrics.clone();
        let counters = counters.clone();
        std::thread::spawn(move || {
            let sctx = SyncCtx {
                store: &store,
                cfg: &cfg,
                options: &options,
                metrics: metrics.as_deref(),
                counters: &counters,
            };
            loop {
                if stop.load(Ordering::Acquire) {
                    // Fail fast any unstarted explicit sync requests on shutdown
                    let mut reqs = sync_requests.lock().unwrap();
                    while let Some(req) = reqs.pop_front() {
                        (req.on_done)(Err("WAN shutting down".to_string()));
                    }
                    return;
                }

                // 1) Process explicit sync requests
                loop {
                    let next_req = sync_requests.lock().unwrap().pop_front();
                    let Some(req) = next_req else {
                        break;
                    };
                    if stop.load(Ordering::Acquire) {
                        (req.on_done)(Err("WAN shutting down".to_string()));
                        continue;
                    }
                    let target_list_res: Result<Vec<String>, String> = {
                        let st = state.lock().unwrap();
                        match req.target {
                            Some(ref t) => {
                                if st.targets.iter().any(|x| x == t) {
                                    Ok(vec![t.clone()])
                                } else {
                                    Err(format!("unknown WAN target: {t}"))
                                }
                            }
                            None => Ok(st
                                .targets
                                .iter()
                                .filter(|t| !st.paused.contains(*t))
                                .cloned()
                                .collect()),
                        }
                    };
                    let res = match target_list_res {
                        Err(e) => Err(e),
                        Ok(sync_targets) => {
                            let mut total = 0u64;
                            let mut err = None;
                            for t in &sync_targets {
                                match sync_target_full_state(&sctx, t, req.map.as_deref()) {
                                    Ok(n) => {
                                        state.lock().unwrap().pending_initial_sync.remove(t);
                                        total += n;
                                    }
                                    Err(e) => {
                                        err = Some(e);
                                        break;
                                    }
                                }
                            }
                            match err {
                                Some(e) => Err(e),
                                None => Ok(total),
                            }
                        }
                    };
                    (req.on_done)(res);
                }

                // 2) Retry pending initial bootstrap syncs for active, unpaused targets
                let due: Vec<String> = {
                    let st = state.lock().unwrap();
                    st.pending_initial_sync
                        .iter()
                        .filter(|t| !st.paused.contains(*t) && st.targets.iter().any(|x| x == *t))
                        .cloned()
                        .collect()
                };
                for t in due {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    if sync_target_full_state(&sctx, &t, None).is_ok() {
                        state.lock().unwrap().pending_initial_sync.remove(&t);
                    }
                }

                if stop.load(Ordering::Acquire) {
                    continue;
                }
                let has_more_reqs = !sync_requests.lock().unwrap().is_empty();
                if has_more_reqs {
                    continue;
                }
                let (ref lock, ref cvar) = *sync_wake;
                let guard = lock.lock().unwrap();
                let _ = cvar.wait_timeout(guard, Duration::from_millis(cfg.poll_ms.max(10)));
            }
        })
    };

    let handle = WanShutdownHandle {
        stop: stop.clone(),
        inbound_handle: Arc::new(Mutex::new(Some(inbound_jh))),
        sync_handle: Arc::new(Mutex::new(Some(sync_jh))),
        out_wake: out_wake.clone(),
        sync_wake,
    };

    // Outbound drain + incremental ship loop.
    let outbound_jh = std::thread::spawn(move || {
        if queue.lock().unwrap().is_none() {
            return;
        }
        let mut conns: HashMap<String, (u64, WanStream)> = HashMap::new();
        let batch_limit = cfg.batch.max(1);

        loop {
            // 1) Drain captured records into the durable queue (fast in-memory/file lock only).
            drain_rx_into_queue(&rx, &queue, &cfg, metrics.as_deref(), &counters);

            // 2) Snapshot active targets & connection generations; prune stale pooled conns.
            let (targets, paused, gens) = {
                let st = state.lock().unwrap();
                (st.targets.clone(), st.paused.clone(), st.conn_gen.clone())
            };
            conns.retain(|t, (g, _)| gens.get(t).is_some_and(|cur| cur == g));

            // 3) Ship each unpaused target its unacked tail (NEVER holding any mutex across TCP I/O).
            for t in &targets {
                if paused.contains(t) || stop.load(Ordering::Acquire) {
                    continue;
                }
                let target_gen = match gens.get(t) {
                    Some(&g) => g,
                    None => continue,
                };
                let mut sent_up_to = {
                    let q_guard = queue.lock().unwrap();
                    match *q_guard {
                        Some(ref q) => q.target_acked(t),
                        None => break,
                    }
                };

                loop {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    // Re-check pause/removal before pulling next batch
                    {
                        let st = state.lock().unwrap();
                        if st.paused.contains(t)
                            || st.conn_gen.get(t).is_none_or(|&g| g != target_gen)
                        {
                            break;
                        }
                    }

                    let batch_opt = {
                        let q_guard = queue.lock().unwrap();
                        q_guard.as_ref().and_then(|q| {
                            q.encode_batch_framed_for(
                                t,
                                sent_up_to,
                                batch_limit,
                                options.compression,
                                options.delta_encoding,
                                true,
                            )
                        })
                    };
                    let Some((up_to, wire_bytes, raw_bytes)) = batch_opt else {
                        break;
                    };

                    if !conns.contains_key(t) {
                        match connect_target(t, cfg.tls.as_ref(), cfg.token.as_deref()) {
                            Ok(s) => {
                                conns.insert(t.clone(), (target_gen, s));
                            }
                            Err(_) => {
                                counters.errors.fetch_add(1, Ordering::Relaxed);
                                if let Some(ref m) = metrics {
                                    m.inc_wan_errors();
                                }
                                break;
                            }
                        }
                    }
                    let (_, stream) = conns.get_mut(t).unwrap();
                    match ship_batch_on(stream, &wire_bytes) {
                        Ok(acked_seq) => {
                            {
                                let mut q_guard = queue.lock().unwrap();
                                if let Some(ref mut q) = *q_guard {
                                    let _ = q.ack_target(t, acked_seq);
                                }
                            }
                            counters.shipped_batches.fetch_add(1, Ordering::Relaxed);
                            counters
                                .bytes_raw
                                .fetch_add(raw_bytes as u64, Ordering::Relaxed);
                            counters
                                .bytes_compressed
                                .fetch_add(wire_bytes.len() as u64, Ordering::Relaxed);
                            if let Some(ref m) = metrics {
                                m.inc_wan_shipped_batches();
                                m.record_wan_bytes(raw_bytes as u64, wire_bytes.len() as u64);
                            }
                            sent_up_to = sent_up_to.max(up_to);
                            if acked_seq < up_to {
                                break;
                            }
                        }
                        Err(_) => {
                            counters.errors.fetch_add(1, Ordering::Relaxed);
                            if let Some(ref m) = metrics {
                                m.inc_wan_errors();
                            }
                            conns.remove(t);
                            break;
                        }
                    }
                }
            }

            // 4) Compact confirmed records and publish metrics (brief queue lock only).
            {
                let cur_targets = state.lock().unwrap().targets.clone();
                let mut q_guard = queue.lock().unwrap();
                if let Some(ref mut q) = *q_guard {
                    if let Err(e) = q.reclaim() {
                        counters.errors.fetch_add(1, Ordering::Relaxed);
                        if let Some(ref m) = metrics {
                            m.inc_wan_errors();
                        }
                        crate::logging::log_error!("server::wan", "WAN reclaim failed", err = %e);
                    }
                    publish_wan_metrics(metrics.as_deref(), q, &cur_targets);
                }
            }

            // 5) Graceful bounded shutdown drain.
            if stop.load(Ordering::Acquire) {
                let deadline = Instant::now() + Duration::from_millis(shutdown_timeout_ms.max(1));
                loop {
                    let appended =
                        drain_rx_into_queue(&rx, &queue, &cfg, metrics.as_deref(), &counters);
                    let (targets, paused, gens) = {
                        let st = state.lock().unwrap();
                        (st.targets.clone(), st.paused.clone(), st.conn_gen.clone())
                    };
                    conns.retain(|t, (g, _)| gens.get(t).is_some_and(|cur| cur == g));

                    let mut any_progress = false;
                    for t in &targets {
                        if paused.contains(t) {
                            continue;
                        }
                        let Some(&target_gen) = gens.get(t) else {
                            continue;
                        };
                        let now = Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let mut sent_up_to = {
                            let q_guard = queue.lock().unwrap();
                            match *q_guard {
                                Some(ref q) => q.target_acked(t),
                                None => break,
                            }
                        };
                        loop {
                            let now = Instant::now();
                            if now >= deadline {
                                break;
                            }
                            let batch_opt = {
                                let q_guard = queue.lock().unwrap();
                                q_guard.as_ref().and_then(|q| {
                                    q.encode_batch_framed_for(
                                        t,
                                        sent_up_to,
                                        batch_limit,
                                        options.compression,
                                        options.delta_encoding,
                                        true,
                                    )
                                })
                            };
                            let Some((up_to, wire_bytes, raw_bytes)) = batch_opt else {
                                break;
                            };
                            let rem = deadline.saturating_duration_since(now);
                            let io_t = rem.min(IO_TIMEOUT).max(Duration::from_millis(50));
                            if !conns.contains_key(t) {
                                let conn_t = rem.min(CONNECT_TIMEOUT);
                                match connect_target_with_timeout(
                                    t,
                                    cfg.tls.as_ref(),
                                    cfg.token.as_deref(),
                                    conn_t,
                                    io_t,
                                ) {
                                    Ok(s) => {
                                        conns.insert(t.clone(), (target_gen, s));
                                    }
                                    Err(_) => {
                                        counters.errors.fetch_add(1, Ordering::Relaxed);
                                        if let Some(ref m) = metrics {
                                            m.inc_wan_errors();
                                        }
                                        break;
                                    }
                                }
                            }
                            let (_, stream) = conns.get_mut(t).unwrap();
                            let _ = stream.sock.set_read_timeout(Some(io_t));
                            let _ = stream.sock.set_write_timeout(Some(io_t));
                            match ship_batch_on(stream, &wire_bytes) {
                                Ok(acked_seq) => {
                                    {
                                        let mut q_guard = queue.lock().unwrap();
                                        if let Some(ref mut q) = *q_guard {
                                            let _ = q.ack_target(t, acked_seq);
                                        }
                                    }
                                    counters.shipped_batches.fetch_add(1, Ordering::Relaxed);
                                    counters
                                        .bytes_raw
                                        .fetch_add(raw_bytes as u64, Ordering::Relaxed);
                                    counters
                                        .bytes_compressed
                                        .fetch_add(wire_bytes.len() as u64, Ordering::Relaxed);
                                    if let Some(ref m) = metrics {
                                        m.inc_wan_shipped_batches();
                                        m.record_wan_bytes(
                                            raw_bytes as u64,
                                            wire_bytes.len() as u64,
                                        );
                                    }
                                    sent_up_to = sent_up_to.max(up_to);
                                    any_progress = true;
                                    if acked_seq < up_to {
                                        break;
                                    }
                                }
                                Err(_) => {
                                    counters.errors.fetch_add(1, Ordering::Relaxed);
                                    if let Some(ref m) = metrics {
                                        m.inc_wan_errors();
                                    }
                                    conns.remove(t);
                                    break;
                                }
                            }
                        }
                    }

                    let q_empty = {
                        let cur_targets = state.lock().unwrap().targets.clone();
                        let mut q_guard = queue.lock().unwrap();
                        if let Some(ref mut q) = *q_guard {
                            if let Err(e) = q.reclaim() {
                                counters.errors.fetch_add(1, Ordering::Relaxed);
                                if let Some(ref m) = metrics {
                                    m.inc_wan_errors();
                                }
                                crate::logging::log_error!(
                                    "server::wan",
                                    "WAN reclaim failed",
                                    err = %e
                                );
                            }
                            publish_wan_metrics(metrics.as_deref(), q, &cur_targets);
                            q.is_empty()
                        } else {
                            true
                        }
                    };
                    if !appended && q_empty {
                        return;
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        return;
                    }
                    if !any_progress && !appended {
                        let sleep_dur = Duration::from_millis(cfg.poll_ms.min(20))
                            .min(deadline.saturating_duration_since(now));
                        if !sleep_dur.is_zero() {
                            std::thread::sleep(sleep_dur);
                        }
                    }
                }
            }

            let (ref lock, ref cvar) = *out_wake;
            let guard = lock.lock().unwrap();
            let _ = cvar.wait_timeout(guard, Duration::from_millis(cfg.poll_ms.max(1)));
        }
    });
    (outbound_jh, handle, ctrl_handle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wan_config_parses_targets_and_defaults() {
        std::env::set_var("BONSAI_WAN_TARGETS", "host-a:7801, host-b:7802");
        std::env::remove_var("BONSAI_WAN_PORT");
        std::env::remove_var("BONSAI_WAN_BATCH");
        std::env::remove_var("BONSAI_WAN_BACKPRESSURE");
        std::env::remove_var("BONSAI_WAN_TLS");
        std::env::remove_var("BONSAI_WAN_TOKEN");
        let c = wan_config().unwrap();
        assert_eq!(c.targets, vec!["host-a:7801", "host-b:7802"]);
        assert_eq!(c.listen, 7801);
        assert_eq!(c.batch, 256);
        assert_eq!(c.backpressure, Backpressure::Throw);
        assert!(c.tls.is_none());
        assert!(c.token.is_none());

        std::env::set_var("BONSAI_WAN_PORT", "7799");
        std::env::set_var("BONSAI_WAN_TOKEN", "secret-cluster-token");
        let c2 = wan_config().unwrap();
        assert_eq!(c2.listen, 7799);
        assert_eq!(c2.token.as_deref(), Some("secret-cluster-token"));

        std::env::remove_var("BONSAI_WAN_PORT");
        std::env::remove_var("BONSAI_WAN_TOKEN");
        std::env::remove_var("BONSAI_WAN_TARGETS");
        assert!(wan_config().is_none(), "WAN disabled without targets");
    }

    #[test]
    fn ct_eq_checks_exact_equality() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"ab"));
        assert!(!ct_eq(b"", b"a"));
    }

    #[test]
    fn wan_stream_userspace_tls_roundtrip_close_notify_and_truncated_eof() {
        let ck = rcgen::generate_simple_self_signed(vec![tls::MEMBER_SERVER_NAME.into()]).unwrap();
        let certs = tls::load_certs(ck.cert.pem().as_bytes()).unwrap();
        let key = tls::load_private_key(ck.key_pair.serialize_pem().as_bytes()).unwrap();
        let ca = tls::load_ca(ck.cert.pem().as_bytes()).unwrap();
        let mtls = MemberTls::new(TlsMode::Required, certs.clone(), key, ca.clone())
            .unwrap()
            .with_force_userspace(true);

        // 1) Framed roundtrip + partial pending_plain draining over forced userspace TLS.
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        let mtls_srv = mtls.clone();
        let srv_jh = std::thread::spawn(move || {
            let (sock, _) = l.accept().unwrap();
            let mut stream =
                WanStream::drive_handshake(sock, mtls_srv.accept().unwrap(), false).unwrap();
            assert!(stream.hs.is_some());
            let mut small = [0u8; 5];
            let mut got = Vec::new();
            while got.len() < 17 {
                let n = stream.read(&mut small).unwrap();
                assert!(n > 0);
                got.extend_from_slice(&small[..n]);
            }
            assert_eq!(&got, b"wan-payload-12345");
            assert!(stream.pending_plain.is_empty());
            assert_eq!(stream.plain_pos, 0);
            write_frame(&mut stream, b"wan-ack").unwrap();
        });

        let cli_sock = TcpStream::connect(addr).unwrap();
        let mut cli = WanStream::drive_handshake(cli_sock, mtls.dial().unwrap(), true).unwrap();
        assert!(cli.hs.is_some());
        cli.write_all(b"wan-payload-12345").unwrap();
        cli.flush().unwrap();
        let ack = read_frame_bounded(&mut cli, 64).unwrap();
        assert_eq!(ack, b"wan-ack");
        srv_jh.join().unwrap();

        // 2) Clean TLS close_notify yields Ok(0) from WanStream::read.
        let key2 = tls::load_private_key(ck.key_pair.serialize_pem().as_bytes()).unwrap();
        let client_cfg = tls::client_config(ca, Some((certs, key2))).unwrap();
        let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr2 = l2.local_addr().unwrap();
        let mtls_srv2 = mtls.clone();
        let srv2 = std::thread::spawn(move || {
            let (sock, _) = l2.accept().unwrap();
            let mut stream =
                WanStream::drive_handshake(sock, mtls_srv2.accept().unwrap(), false).unwrap();
            let mut buf = [0u8; 64];
            let n = stream.read(&mut buf).unwrap();
            assert_eq!(&buf[..n], b"before-close");
            let eof = stream.read(&mut buf).unwrap();
            assert_eq!(eof, 0, "close_notify must return clean EOF (0)");
        });
        let mut cli_sock2 = TcpStream::connect(addr2).unwrap();
        let mut rconn = rustls::ClientConnection::new(
            client_cfg,
            rustls::pki_types::ServerName::try_from(tls::MEMBER_SERVER_NAME).unwrap(),
        )
        .unwrap();
        loop {
            while rconn.wants_write() {
                rconn.write_tls(&mut cli_sock2).unwrap();
            }
            if !rconn.is_handshaking() {
                break;
            }
            rconn.read_tls(&mut cli_sock2).unwrap();
            rconn.process_new_packets().unwrap();
        }
        rconn.writer().write_all(b"before-close").unwrap();
        rconn.send_close_notify();
        while rconn.wants_write() {
            rconn.write_tls(&mut cli_sock2).unwrap();
        }
        cli_sock2.flush().unwrap();
        srv2.join().unwrap();

        // 3) Truncated TLS record followed by TCP EOF returns UnexpectedEof.
        let l3 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr3 = l3.local_addr().unwrap();
        let srv3 = std::thread::spawn(move || {
            let (sock, _) = l3.accept().unwrap();
            let mut stream =
                WanStream::drive_handshake(sock, mtls.accept().unwrap(), false).unwrap();
            stream.write_all(b"go").unwrap();
            stream.flush().unwrap();
            let mut buf = [0u8; 64];
            let err = stream.read(&mut buf).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        });
        let cli_sock3 = TcpStream::connect(addr3).unwrap();
        let mut cli3 = WanStream::drive_handshake(cli_sock3, mtls_srv3_dial(&ck), true).unwrap();
        let mut go = [0u8; 2];
        cli3.read_exact(&mut go).unwrap();
        assert_eq!(&go, b"go");
        // Bypass cli3.write() to send an incomplete raw TLS record header/body.
        (&cli3.sock)
            .write_all(&[0x17, 0x03, 0x03, 0x00, 0x20, 0xde, 0xad])
            .unwrap();
        (&cli3.sock).flush().unwrap();
        drop(cli3);
        srv3.join().unwrap();
    }

    fn mtls_srv3_dial(ck: &rcgen::CertifiedKey) -> Handshake {
        let certs = tls::load_certs(ck.cert.pem().as_bytes()).unwrap();
        let key = tls::load_private_key(ck.key_pair.serialize_pem().as_bytes()).unwrap();
        let ca = tls::load_ca(ck.cert.pem().as_bytes()).unwrap();
        MemberTls::new(TlsMode::Required, certs, key, ca)
            .unwrap()
            .with_force_userspace(true)
            .dial()
            .unwrap()
    }

    fn free_port() -> u16 {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    }

    #[test]
    fn wan_shutdown_drains_and_ships_to_reachable_target() {
        let dir = std::env::temp_dir().join(format!("bonsai-wan-unit-ok-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let pa = free_port();
        let pb = free_port();

        let store_b = Arc::new(Store::new());
        let (_pub_b, rx_b) = wan::WanPublisher::channel(1024);
        let (out_b, handle_b) = spawn_wan_with_shutdown(
            dir.join("b"),
            store_b.clone(),
            rx_b,
            WanConfig {
                targets: Vec::new(),
                listen: pb,
                batch: 64,
                queue_bytes: 16 * 1024 * 1024,
                backpressure: Backpressure::Throw,
                poll_ms: 20,
                tls: None,
                token: None,
            },
            2000,
        );

        std::thread::sleep(Duration::from_millis(80));

        let store_a = Arc::new(Store::new());
        let (pub_a, rx_a) = wan::WanPublisher::channel(1024);
        store_a.set_wan_sink(Arc::new(pub_a));
        let (out_a, handle_a) = spawn_wan_with_shutdown(
            dir.join("a"),
            store_a.clone(),
            rx_a,
            WanConfig {
                targets: vec![format!("127.0.0.1:{pb}")],
                listen: pa,
                batch: 64,
                queue_bytes: 16 * 1024 * 1024,
                backpressure: Backpressure::Throw,
                poll_ms: 500, // Long poll interval so shutdown wakes/drains explicitly.
                tls: None,
                token: None,
            },
            3000,
        );

        for i in 0..10 {
            store_a.put(
                "m",
                format!("wk-{i}").into_bytes(),
                format!("wv-{i}").into_bytes(),
            );
        }

        handle_a.request_shutdown();
        out_a.join().unwrap();
        handle_a.join_inbound();

        for i in 0..10 {
            assert_eq!(
                store_b.get("m", format!("wk-{i}").as_bytes()),
                Some(format!("wv-{i}").into_bytes())
            );
        }

        handle_b.request_shutdown();
        out_b.join().unwrap();
        handle_b.join_inbound();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wan_shutdown_bounds_timeout_and_preserves_unacked_records() {
        let dir =
            std::env::temp_dir().join(format!("bonsai-wan-unit-timeout-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let pa = free_port();
        let dead_port = free_port();

        let store = Arc::new(Store::new());
        let (pub_, rx) = wan::WanPublisher::channel(1024);
        store.set_wan_sink(Arc::new(pub_));
        let (out_jh, handle) = spawn_wan_with_shutdown(
            dir.clone(),
            store.clone(),
            rx,
            WanConfig {
                targets: vec![format!("127.0.0.1:{dead_port}")],
                listen: pa,
                batch: 64,
                queue_bytes: 16 * 1024 * 1024,
                backpressure: Backpressure::Throw,
                poll_ms: 20,
                tls: None,
                token: None,
            },
            120,
        );

        store.put("m", b"pending-k".to_vec(), b"pending-v".to_vec());
        std::thread::sleep(Duration::from_millis(40));

        let start = Instant::now();
        handle.request_shutdown();
        out_jh.join().unwrap();
        handle.join_inbound();
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "WAN shutdown must be bounded by shutdown_timeout_ms"
        );

        let q = WanQueue::open(&dir).unwrap();
        assert_eq!(q.unacked_for(&format!("127.0.0.1:{dead_port}")).len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wan_with_metrics_tracks_shipped_batches_and_target_lag() {
        let dir =
            std::env::temp_dir().join(format!("bonsai-wan-unit-metrics-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let pa = free_port();
        let pb = free_port();

        let store_b = Arc::new(Store::new());
        let (_pub_b, rx_b) = wan::WanPublisher::channel(1024);
        let (out_b, handle_b) = spawn_wan_with_shutdown(
            dir.join("b"),
            store_b,
            rx_b,
            WanConfig {
                targets: Vec::new(),
                listen: pb,
                batch: 64,
                queue_bytes: 16 * 1024 * 1024,
                backpressure: Backpressure::Throw,
                poll_ms: 20,
                tls: None,
                token: None,
            },
            2000,
        );
        std::thread::sleep(Duration::from_millis(80));

        let metrics = Arc::new(crate::metrics::Metrics::new());
        let store_a = Arc::new(Store::new());
        let (pub_a, rx_a) = wan::WanPublisher::channel(1024);
        store_a.set_wan_sink(Arc::new(pub_a));
        let target = format!("127.0.0.1:{pb}");
        let (out_a, handle_a) = spawn_wan_with_metrics(
            dir.join("a"),
            store_a.clone(),
            rx_a,
            WanConfig {
                targets: vec![target.clone()],
                listen: pa,
                batch: 64,
                queue_bytes: 16 * 1024 * 1024,
                backpressure: Backpressure::Throw,
                poll_ms: 20,
                tls: None,
                token: None,
            },
            3000,
            Some(metrics.clone()),
        );

        store_a.put("m", b"k1".to_vec(), b"v1".to_vec());
        handle_a.request_shutdown();
        out_a.join().unwrap();
        handle_a.join_inbound();

        let ws = metrics.wan_snapshot();
        assert!(ws.shipped_batches_total >= 1);
        assert_eq!(ws.queued_records, 0);
        assert_eq!(ws.target_ack_lag, vec![(target, 0)]);

        handle_b.request_shutdown();
        out_b.join().unwrap();
        handle_b.join_inbound();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wan_config_and_options_defaults_and_control_handle_validation() {
        let cfg = WanConfig::default();
        assert!(cfg.targets.is_empty());
        assert_eq!(cfg.listen, DEFAULT_WAN_PORT);
        assert_eq!(cfg.batch, 256);

        let opts = WanOptions::default();
        assert_eq!(opts.merge_policy, WanMergePolicy::LatestUpdate);
        assert!(opts.compression);
        assert!(opts.delta_encoding);
        assert!(!opts.initial_sync);
        assert!(opts.enabled);

        let dir = std::env::temp_dir().join(format!("bonsai-wan-unit-ctrl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let p = free_port();
        let store = Arc::new(Store::new());
        let (_pub_, rx) = wan::WanPublisher::channel_with_hits(64);
        let (out_jh, sh, ctrl) = spawn_wan_with_options(
            dir.clone(),
            store,
            rx,
            WanConfig {
                listen: p,
                ..WanConfig::default()
            },
            opts,
            500,
            None,
        );

        assert!(ctrl.add_target("   ".into(), false).is_err());
        assert!(ctrl.pause_target(Some("unknown:7801")).is_err());
        assert!(ctrl.resume_target(Some("unknown:7801")).is_err());
        assert!(ctrl.trigger_sync(Some("unknown:7801"), None).is_err());
        assert_eq!(ctrl.remove_target("unknown:7801"), Ok(false));
        assert_eq!(ctrl.status().listen_port, p);

        sh.request_shutdown();
        out_jh.join().unwrap();
        sh.join_inbound();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wan_control_handle_never_blocks_behind_stalled_peer_io() {
        let dir =
            std::env::temp_dir().join(format!("bonsai-wan-unit-nonblock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        // Stalled TCP listener: accepts connections and holds them open without sending ACK
        // so outbound_jh blocks inside ship_batch_on for up to IO_TIMEOUT (10s).
        let stall_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let stall_port = stall_listener.local_addr().unwrap().port();
        let stall_target = format!("127.0.0.1:{stall_port}");
        let stall_stop = Arc::new(AtomicBool::new(false));
        let stall_stop_t = stall_stop.clone();
        let stall_jh = std::thread::spawn(move || {
            let mut held = Vec::new();
            let _ = stall_listener.set_nonblocking(true);
            while !stall_stop_t.load(Ordering::Acquire) {
                if let Ok((s, _)) = stall_listener.accept() {
                    held.push(s);
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        let store = Arc::new(Store::new());
        let (pub_, rx) = wan::WanPublisher::channel_with_hits(64);
        store.set_wan_sink(Arc::new(pub_));
        let p = free_port();
        let (out_jh, sh, ctrl) = spawn_wan_with_options(
            dir.clone(),
            store.clone(),
            rx,
            WanConfig {
                targets: vec![stall_target.clone()],
                listen: p,
                poll_ms: 20,
                ..WanConfig::default()
            },
            WanOptions::default(),
            100,
            None,
        );

        // Enqueue a record so outbound_jh enters ship_batch_on and stalls on the silent peer.
        store.put("m", b"k".to_vec(), b"v".to_vec());
        std::thread::sleep(Duration::from_millis(80));

        // Every control-plane call and async schedule_sync must return immediately (< 100ms)
        // even while outbound_jh is blocked inside TCP read_exact!
        let start = Instant::now();
        let st = ctrl.status();
        assert_eq!(st.targets.len(), 1);
        ctrl.pause_target(Some(&stall_target)).unwrap();
        ctrl.resume_target(Some(&stall_target)).unwrap();
        let (cb_tx, cb_rx) = mpsc::sync_channel(1);
        ctrl.schedule_sync(Some(&stall_target), None, move |res| {
            let _ = cb_tx.send(res);
        })
        .unwrap();
        let dead_target = format!("127.0.0.1:{}", free_port());
        ctrl.add_target(dead_target.clone(), true).unwrap();
        assert_eq!(ctrl.remove_target(&dead_target), Ok(true));
        ctrl.clear_queues().unwrap();
        assert!(
            start.elapsed() < Duration::from_millis(250),
            "control handle calls blocked for {:?} behind stalled TCP I/O",
            start.elapsed()
        );

        // Shut down cleanly (stall_stop drops held sockets so outbound_jh & sync_jh exit fast).
        stall_stop.store(true, Ordering::Release);
        stall_jh.join().unwrap();
        sh.request_shutdown();
        out_jh.join().unwrap();
        sh.join_inbound();
        let _ = cb_rx.try_recv();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
