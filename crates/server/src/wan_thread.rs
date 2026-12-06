//! WAN thread: the only WAN disk+socket writer. It drains captured mutations from
//! the reactor cores over a per-thread SPSC fan-in ring (`spsc::MpscConsumer`)
//! into a durable outbound queue, ships unacked batches to each remote cluster
//! over persistent pooled TCP/kTLS connections with optional shared-token auth,
//! and applies inbound batches via `WanConsumer` (HLC merge).

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use security::tls::{self, Handshake, MemberTls, TlsMode};
use store::Store;
use wan::{decode_msg, encode_msg, WanConsumer, WanMsg, WanQueue, WanRecord};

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

struct ConnGuard(Arc<AtomicUsize>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Handle for requesting graceful shutdown of both inbound and outbound WAN threads.
#[derive(Clone)]
pub struct WanShutdownHandle {
    stop: Arc<AtomicBool>,
    inbound_handle: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
}

impl WanShutdownHandle {
    /// Signal the WAN inbound listener and outbound drain/ship loop to shut down.
    pub fn request_shutdown(&self) {
        self.stop.store(true, Ordering::Release);
    }

    /// Returns `true` once shutdown has been requested.
    pub fn is_shutdown(&self) -> bool {
        self.stop.load(Ordering::Acquire)
    }

    /// Join the inbound WAN listener thread if not already joined.
    pub fn join_inbound(&self) {
        if let Some(h) = self.inbound_handle.lock().unwrap().take() {
            let _ = h.join();
        }
    }
}

/// Inbound listener: enforce bounded concurrency, optional TLS/auth, and apply
/// each received batch via `WanConsumer`.
fn inbound_loop(
    listen: u16,
    store: Arc<Store>,
    tls: Option<MemberTls>,
    token: Option<String>,
    stop: Arc<AtomicBool>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
) {
    let l = match TcpListener::bind(("0.0.0.0", listen)) {
        Ok(l) => l,
        Err(e) => {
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
    let consumer = Arc::new(Mutex::new(WanConsumer::new()));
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
        if let Some(WanMsg::Batch { up_to_seq, records }) = decode_msg(&frame) {
            consumer.lock().unwrap().apply_batch(&store, &records);
            if write_frame(&mut stream, &encode_msg(&WanMsg::Ack { up_to_seq })).is_err() {
                return;
            }
        } else {
            return;
        }
    }
}

fn drain_rx_into_queue(
    rx: &mut spsc::MpscConsumer<WanRecord>,
    q: &mut WanQueue,
    cfg: &WanConfig,
    metrics: Option<&crate::metrics::Metrics>,
) -> bool {
    let mut appended = false;
    while let Some(r) = rx.pop() {
        if q.would_exceed(cfg.queue_bytes) {
            match cfg.backpressure {
                Backpressure::Throw => break,
                Backpressure::DropOldest => {
                    if let Err(e) = q.drop_oldest_for_limit(cfg.queue_bytes) {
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
        if let Err(e) = q.append_buffered(&r) {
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
    let mut lag = Vec::with_capacity(targets.len());
    for t in targets {
        lag.push((t.clone(), q.target_lag(t) as u64));
    }
    m.update_wan(q.len() as u64, q.bytes(), lag);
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
    mut rx: spsc::MpscConsumer<WanRecord>,
    cfg: WanConfig,
    shutdown_timeout_ms: u64,
    metrics: Option<Arc<crate::metrics::Metrics>>,
) -> (std::thread::JoinHandle<()>, WanShutdownHandle) {
    let stop = Arc::new(AtomicBool::new(false));
    let in_store = store.clone();
    let listen = cfg.listen;
    let in_tls = cfg.tls.clone();
    let in_token = cfg.token.clone();
    let in_stop = stop.clone();
    let in_metrics = metrics.clone();
    let inbound_jh = std::thread::spawn(move || {
        inbound_loop(listen, in_store, in_tls, in_token, in_stop, in_metrics);
    });
    let handle = WanShutdownHandle {
        stop: stop.clone(),
        inbound_handle: Arc::new(Mutex::new(Some(inbound_jh))),
    };

    // Outbound drain + ship loop.
    let outbound_jh = std::thread::spawn(move || {
        if let Err(e) = std::fs::create_dir_all(&dir) {
            if let Some(ref m) = metrics {
                m.inc_wan_errors();
            }
            crate::logging::log_error!(
                "server::wan",
                "WAN dir create failed",
                dir = %dir.display(),
                err = %e,
            );
            return;
        }
        let mut q = match WanQueue::open(&dir) {
            Ok(q) => q,
            Err(e) => {
                if let Some(ref m) = metrics {
                    m.inc_wan_errors();
                }
                crate::logging::log_error!(
                    "server::wan",
                    "WAN queue open failed",
                    dir = %dir.display(),
                    err = %e,
                );
                return;
            }
        };
        // Register active targets and prune removed targets.
        q.set_targets(&cfg.targets);
        publish_wan_metrics(metrics.as_deref(), &q, &cfg.targets);
        let mut conns: HashMap<String, WanStream> = HashMap::new();

        loop {
            // Drain captured records into the durable queue, batching fsync per tick.
            drain_rx_into_queue(&mut rx, &mut q, &cfg, metrics.as_deref());

            // Ship each target its own unacked tail over persistent pooled connections.
            let batch_limit = cfg.batch.max(1);
            for t in &cfg.targets {
                let mut sent_up_to = q.target_acked(t);
                while let Some((up_to, wire_bytes)) = q.encode_batch_for(t, sent_up_to, batch_limit)
                {
                    if !conns.contains_key(t) {
                        match connect_target(t, cfg.tls.as_ref(), cfg.token.as_deref()) {
                            Ok(s) => {
                                conns.insert(t.clone(), s);
                            }
                            Err(_) => {
                                if let Some(ref m) = metrics {
                                    m.inc_wan_errors();
                                }
                                break;
                            }
                        }
                    }
                    let stream = conns.get_mut(t).unwrap();
                    match ship_batch_on(stream, &wire_bytes) {
                        Ok(acked_seq) => {
                            let _ = q.ack_target(t, acked_seq);
                            if let Some(ref m) = metrics {
                                m.inc_wan_shipped_batches();
                            }
                            sent_up_to = sent_up_to.max(up_to);
                            if acked_seq < up_to {
                                break;
                            }
                        }
                        Err(_) => {
                            if let Some(ref m) = metrics {
                                m.inc_wan_errors();
                            }
                            conns.remove(t);
                            break;
                        }
                    }
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                }
                if stop.load(Ordering::Acquire) {
                    break;
                }
            }

            // Compact records confirmed by every target out of memory + the log.
            if let Err(e) = q.reclaim() {
                if let Some(ref m) = metrics {
                    m.inc_wan_errors();
                }
                crate::logging::log_error!("server::wan", "WAN reclaim failed", err = %e);
            }
            publish_wan_metrics(metrics.as_deref(), &q, &cfg.targets);

            if stop.load(Ordering::Acquire) {
                let deadline = Instant::now() + Duration::from_millis(shutdown_timeout_ms.max(1));
                loop {
                    let appended = drain_rx_into_queue(&mut rx, &mut q, &cfg, metrics.as_deref());
                    let mut any_progress = false;
                    for t in &cfg.targets {
                        let now = Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let mut sent_up_to = q.target_acked(t);
                        while let Some((up_to, wire_bytes)) =
                            q.encode_batch_for(t, sent_up_to, batch_limit)
                        {
                            let now = Instant::now();
                            if now >= deadline {
                                break;
                            }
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
                                        conns.insert(t.clone(), s);
                                    }
                                    Err(_) => {
                                        if let Some(ref m) = metrics {
                                            m.inc_wan_errors();
                                        }
                                        break;
                                    }
                                }
                            }
                            let stream = conns.get_mut(t).unwrap();
                            let _ = stream.sock.set_read_timeout(Some(io_t));
                            let _ = stream.sock.set_write_timeout(Some(io_t));
                            match ship_batch_on(stream, &wire_bytes) {
                                Ok(acked_seq) => {
                                    let _ = q.ack_target(t, acked_seq);
                                    if let Some(ref m) = metrics {
                                        m.inc_wan_shipped_batches();
                                    }
                                    sent_up_to = sent_up_to.max(up_to);
                                    any_progress = true;
                                    if acked_seq < up_to {
                                        break;
                                    }
                                }
                                Err(_) => {
                                    if let Some(ref m) = metrics {
                                        m.inc_wan_errors();
                                    }
                                    conns.remove(t);
                                    break;
                                }
                            }
                        }
                    }
                    if let Err(e) = q.reclaim() {
                        if let Some(ref m) = metrics {
                            m.inc_wan_errors();
                        }
                        crate::logging::log_error!("server::wan", "WAN reclaim failed", err = %e);
                    }
                    publish_wan_metrics(metrics.as_deref(), &q, &cfg.targets);
                    if !appended && q.is_empty() {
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

            std::thread::sleep(Duration::from_millis(cfg.poll_ms));
        }
    });
    (outbound_jh, handle)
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
}
