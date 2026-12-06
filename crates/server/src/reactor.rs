//! Single-core io_uring reactor.
//!
//! Replaces the blocking thread-per-connection model with one event loop driving
//! many connections via io_uring. Per-connection buffers start small and grow
//! adaptively (shrinking back once drained) so idle sockets use minimal memory
//! while the recv/parse/send hot path avoids per-request socket-buffer
//! allocations.

use crate::events::{EventBroker, EventFd};
use io_uring::{opcode, squeue, types, IoUring};
use protocol::fixed::read_u16_le;
use protocol::fragment::Reassembler;
use protocol::frame::{message_len, UNFRAGMENTED};
use security::tls::{Handshake, TlsAcceptor, TlsMode};
use std::collections::{HashMap, VecDeque};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Per-connection transport-security state.
enum ConnTls {
    /// Plaintext (TLS disabled, or a permissive connection that spoke plaintext).
    Plain,
    /// Permissive mode: decide TLS-vs-plaintext from the first received byte.
    Detect,
    /// TLS handshake in progress (userspace rustls).
    Handshaking(Box<Handshake>),
    /// Handshake finished, but final handshake bytes are still draining from
    /// `out`/`sendbuf` before we can install kTLS on the socket.
    Draining(Box<Handshake>),
    /// kTLS installed — the io_uring data path carries plaintext, kernel crypts.
    Ktls,
    /// Kernel kTLS unavailable (or forced userspace) — `Handshake` frames and
    /// encrypts/decrypts TLS records in userspace.
    Userspace(Box<Handshake>),
}

// Globally-unique connection ids, so a shared event broker can address any
// connection across reactor threads.
static CONN_SEQ: AtomicU64 = AtomicU64::new(1);

const OP_MASK: u64 = 0b111;
const OP_RECV: u64 = 0;
const OP_SEND: u64 = 1;
const OP_CANCEL: u64 = 2;
const OP_EVENTFD: u64 = 3;

// Accepts use the top of the user_data range, one slot per listener.
const ACCEPT_BASE: u64 = u64::MAX - 255;
// Periodic timer used to flush cross-connection events even when a connection
// has no socket activity of its own.
const TIMEOUT_UD: u64 = ACCEPT_BASE - 1;
const ACCEPT_CANCEL_UD: u64 = ACCEPT_BASE - 2;
const EVENTFD_UD: u64 = ((ACCEPT_BASE - 8) & !OP_MASK) | OP_EVENTFD;

const RECV_BUF: usize = 64 * 1024;
const INIT_OUT_CAP: usize = 8 * 1024;
const SHRINK_THRESHOLD: usize = 256 * 1024;
const MAX_OUT_CAP: usize = 8 * 1024 * 1024;
const MAX_ACC_LEN: usize = 64 * 1024 * 1024;
const MAX_HTTP_BUF: usize = 64 * 1024;
const SNIFF_LIMIT: usize = 64;

fn encode_ud(slot: usize, op: u64) -> u64 {
    ((slot as u64) << 3) | (op & OP_MASK)
}

#[derive(PartialEq, Eq, Clone, Copy, Debug)]
enum Mode {
    Unknown,  // haven't seen the preamble yet
    Binary,   // CP2 client protocol
    Http,     // REST (health/admin endpoints)
    Memcache, // memcached ASCII text protocol
    Resp,     // RESP2 (Redis protocol)
}

/// Bounded worker pool for offloading slow PBKDF2 authentication checks off
/// the reactor thread.
pub struct AuthPool {
    inner: Arc<AuthPoolInner>,
    workers: Vec<std::thread::JoinHandle<()>>,
}

struct AuthPoolInner {
    state: Mutex<AuthPoolState>,
    cvar: Condvar,
}

struct AuthPoolState {
    queue: VecDeque<Box<dyn FnOnce() + Send>>,
    max_queue: usize,
    shutting_down: bool,
}

impl AuthPool {
    /// Spawn `workers` background threads draining up to `max_queue` pending
    /// authentication jobs.
    pub fn new(workers: usize, max_queue: usize) -> Self {
        let workers_n = workers.max(1);
        let inner = Arc::new(AuthPoolInner {
            state: Mutex::new(AuthPoolState {
                queue: VecDeque::new(),
                max_queue: max_queue.max(1),
                shutting_down: false,
            }),
            cvar: Condvar::new(),
        });
        let mut handles = Vec::with_capacity(workers_n);
        for i in 0..workers_n {
            let inner_w = inner.clone();
            let handle = std::thread::Builder::new()
                .name(format!("bonsai-auth-{i}"))
                .spawn(move || loop {
                    let job = {
                        let mut g = inner_w.state.lock().unwrap();
                        while g.queue.is_empty() && !g.shutting_down {
                            g = inner_w.cvar.wait(g).unwrap();
                        }
                        if g.shutting_down && g.queue.is_empty() {
                            return;
                        }
                        g.queue.pop_front()
                    };
                    if let Some(j) = job {
                        j();
                    }
                })
                .expect("spawn auth worker");
            handles.push(handle);
        }
        Self {
            inner,
            workers: handles,
        }
    }

    /// Enqueue an auth job without blocking; returns `false` if the bounded
    /// queue is saturated or shutting down.
    pub fn try_spawn(&self, job: Box<dyn FnOnce() + Send>) -> bool {
        let mut g = self.inner.state.lock().unwrap();
        if g.shutting_down || g.queue.len() >= g.max_queue {
            return false;
        }
        g.queue.push_back(job);
        self.inner.cvar.notify_one();
        true
    }
}

impl Drop for AuthPool {
    fn drop(&mut self) {
        {
            let mut g = self.inner.state.lock().unwrap();
            g.shutting_down = true;
            self.inner.cvar.notify_all();
        }
        for h in self.workers.drain(..) {
            let _ = h.join();
        }
    }
}

/// Outcome of attempting to offload an incoming message/command to `AuthPool`.
pub enum OffloadResult {
    /// Not an auth command (or offloading disabled); execute synchronously.
    PassThrough,
    /// Submitted to background `AuthPool`; pause further dispatch on this
    /// connection until `drain_completions` delivers the reply.
    Submitted,
    /// Saturated or immediate error: send `Vec<u8>` immediately without pausing.
    ImmediateReply(Vec<u8>),
}

/// Optional per-reactor hook for offloading PBKDF2 authentication off the
/// `io_uring` thread.
pub trait AuthOffload {
    fn offload_binary(
        &mut self,
        conn_id: u64,
        msg: &[u8],
        peer_cert: Option<&[u8]>,
        wake: &Arc<EventFd>,
    ) -> OffloadResult;

    fn offload_memcache(
        &mut self,
        conn_id: u64,
        cmd: &[u8],
        peer_cert: Option<&[u8]>,
        wake: &Arc<EventFd>,
    ) -> OffloadResult;

    fn offload_resp(
        &mut self,
        conn_id: u64,
        cmd: &[u8],
        peer_cert: Option<&[u8]>,
        wake: &Arc<EventFd>,
    ) -> OffloadResult;

    fn drain_completions(&mut self, on_done: &mut dyn FnMut(u64, Vec<u8>));
}

/// Outcome of attempting to offload an HTTP request off the reactor thread.
pub enum HttpOffloadResult {
    /// Handle synchronously on the reactor thread.
    PassThrough,
    /// Submitted to a background worker; pause connection until `drain_completions`.
    Submitted,
    /// Immediate HTTP status/content-type/body reply without pausing.
    Immediate(u16, &'static str, String),
}

/// Optional per-reactor hook for offloading slow/blocking HTTP requests (such as
/// `POST /wan/sync`) off the `io_uring` thread.
pub trait HttpOffload {
    fn offload_http(
        &mut self,
        conn_id: u64,
        method: &str,
        path: &str,
        auth_header: Option<&str>,
        body: &[u8],
        wake: &Arc<EventFd>,
    ) -> HttpOffloadResult;

    fn drain_completions(&mut self, on_done: &mut dyn FnMut(u64, u16, &'static str, String));
}

pub type HttpBodyHandler = dyn Fn(&str, &str, Option<&str>, &[u8]) -> (u16, &'static str, String);

/// Configuration for [`run_ex`]. Construct via [`ReactorConfig::new`] so
/// closure lifetimes infer cleanly, then attach optional TLS, broker, and auth offload.
pub struct ReactorConfig<FDisp, FHttp, FMc, FResp, FDrain, FClose, FTick> {
    pub dispatch: FDisp,
    pub http: FHttp,
    pub memcache: FMc,
    pub resp: FResp,
    pub drain_events: FDrain,
    pub on_close: FClose,
    pub on_tick: FTick,
    pub tls: Option<TlsAcceptor>,
    pub broker: Option<Arc<EventBroker>>,
    pub auth_offload: Option<Box<dyn AuthOffload>>,
    pub http_offload: Option<Box<dyn HttpOffload>>,
    pub shutdown_flag: Option<Arc<AtomicBool>>,
    pub inflight_deferred: Option<Arc<AtomicUsize>>,
    pub shutdown_drain_ms: u64,
    pub metrics: Option<Arc<crate::metrics::Metrics>>,
    pub http_body: Option<Box<HttpBodyHandler>>,
}

impl<FDisp, FHttp, FMc, FResp, FDrain, FClose, FTick>
    ReactorConfig<FDisp, FHttp, FMc, FResp, FDrain, FClose, FTick>
where
    FDisp: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>),
    FHttp: Fn(&str, &str, Option<&str>) -> (u16, &'static str, String),
    FMc: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>) -> bool,
    FResp: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>) -> bool,
    FDrain: Fn(u64, &mut Vec<u8>),
    FClose: Fn(u64),
    FTick: FnMut(),
{
    pub fn new(
        dispatch: FDisp,
        http: FHttp,
        memcache: FMc,
        resp: FResp,
        drain_events: FDrain,
        on_close: FClose,
        on_tick: FTick,
    ) -> Self {
        Self {
            dispatch,
            http,
            memcache,
            resp,
            drain_events,
            on_close,
            on_tick,
            tls: None,
            broker: None,
            auth_offload: None,
            http_offload: None,
            shutdown_flag: None,
            inflight_deferred: None,
            shutdown_drain_ms: 5000,
            metrics: None,
            http_body: None,
        }
    }

    pub fn with_tls(mut self, tls: Option<TlsAcceptor>) -> Self {
        self.tls = tls;
        self
    }

    pub fn with_broker(mut self, broker: Option<Arc<EventBroker>>) -> Self {
        self.broker = broker;
        self
    }

    pub fn with_auth_offload(mut self, auth_offload: Option<Box<dyn AuthOffload>>) -> Self {
        self.auth_offload = auth_offload;
        self
    }

    pub fn with_http_offload(mut self, http_offload: Option<Box<dyn HttpOffload>>) -> Self {
        self.http_offload = http_offload;
        self
    }

    pub fn with_shutdown(mut self, shutdown_flag: Option<Arc<AtomicBool>>) -> Self {
        self.shutdown_flag = shutdown_flag;
        self
    }

    pub fn with_inflight_counter(mut self, inflight: Option<Arc<AtomicUsize>>) -> Self {
        self.inflight_deferred = inflight;
        self
    }

    pub fn with_shutdown_drain_ms(mut self, drain_ms: u64) -> Self {
        self.shutdown_drain_ms = drain_ms.max(1);
        self
    }

    pub fn with_metrics(mut self, metrics: Option<Arc<crate::metrics::Metrics>>) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn with_http_body<F>(mut self, handler: F) -> Self
    where
        F: Fn(&str, &str, Option<&str>, &[u8]) -> (u16, &'static str, String) + 'static,
    {
        self.http_body = Some(Box::new(handler));
        self
    }
}

struct Conn {
    fd: RawFd,
    conn_id: u64,
    rbuf: Box<[u8]>,
    acc: Vec<u8>,
    out: Vec<u8>,
    /// Plaintext staging buffer used only when `tls` is `ConnTls::Userspace`;
    /// remains `Vec::new()` (zero heap allocations) for `Plain` and `Ktls`.
    plain_out: Vec<u8>,
    // Bytes currently being sent. Separate from `out` so appends to `out` can't
    // reallocate the memory an in-flight io_uring Send still references.
    sendbuf: Vec<u8>,
    inflight_recv: u32,
    inflight_send: u32,
    closing: bool,
    cancel_submitted: bool,
    close_after_flush: bool,
    mode: Mode,
    http_scan_pos: usize,
    auth_inflight: bool,
    http_inflight: bool,
    frag: Reassembler,
    tls: ConnTls,
    /// The mTLS client's leaf certificate (DER), captured at handshake completion;
    /// `None` for plaintext or one-way TLS.
    peer_cert: Option<Vec<u8>>,
}

impl Conn {
    fn new(fd: RawFd, tls: ConnTls) -> Conn {
        Conn {
            fd,
            conn_id: CONN_SEQ.fetch_add(1, Ordering::Relaxed),
            rbuf: vec![0u8; RECV_BUF].into_boxed_slice(),
            acc: Vec::with_capacity(INIT_OUT_CAP),
            out: Vec::with_capacity(INIT_OUT_CAP),
            plain_out: Vec::new(),
            sendbuf: Vec::with_capacity(INIT_OUT_CAP),
            inflight_recv: 0,
            inflight_send: 0,
            closing: false,
            cancel_submitted: false,
            close_after_flush: false,
            mode: Mode::Unknown,
            http_scan_pos: 0,
            auth_inflight: false,
            http_inflight: false,
            frag: Reassembler::new(),
            tls,
            peer_cert: None,
        }
    }

    fn has_inflight(&self) -> bool {
        self.inflight_recv > 0 || self.inflight_send > 0
    }

    fn out_exceeded(&self) -> bool {
        self.out.len().saturating_add(self.sendbuf.len()) > MAX_OUT_CAP
    }

    #[inline(always)]
    fn reply_buf(&mut self) -> &mut Vec<u8> {
        if matches!(self.tls, ConnTls::Userspace(_)) {
            &mut self.plain_out
        } else {
            &mut self.out
        }
    }

    fn seal_plain_out(&mut self) -> bool {
        if let ConnTls::Userspace(ref mut hs) = self.tls {
            if !self.plain_out.is_empty() {
                let res = hs.encrypt(&self.plain_out, &mut self.out);
                self.plain_out.clear();
                shrink_if_needed(&mut self.plain_out);
                if res.is_err() {
                    return false;
                }
            }
        }
        true
    }
}

fn shrink_if_needed(buf: &mut Vec<u8>) {
    if buf.is_empty() && buf.capacity() > SHRINK_THRESHOLD {
        buf.shrink_to(INIT_OUT_CAP);
    }
}

/// The initial per-connection TLS state implied by the node's acceptor.
/// Never falls back to plaintext under `TlsMode::Required`.
fn initial_tls(acceptor: &Option<TlsAcceptor>) -> std::io::Result<ConnTls> {
    match acceptor {
        None => Ok(ConnTls::Plain),
        Some(a) => match a.mode() {
            TlsMode::Disabled => Ok(ConnTls::Plain),
            TlsMode::Permissive => Ok(ConnTls::Detect),
            TlsMode::Required => a.handshake().map(|hs| ConnTls::Handshaking(Box::new(hs))),
        },
    }
}

/// Backward-compatible reactor entrypoint used by `crates/jni` and existing
/// integration tests.
#[allow(clippy::too_many_arguments)]
pub fn run(
    listeners: Vec<std::net::TcpListener>,
    dispatch: impl FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>),
    http: impl Fn(&str) -> (u16, &'static str, String),
    mut memcache: impl FnMut(&[u8], &mut Vec<u8>) -> bool,
    mut resp: impl FnMut(&[u8], &mut Vec<u8>) -> bool,
    drain_events: impl Fn(u64, &mut Vec<u8>),
    on_close: impl Fn(u64),
    on_tick: impl FnMut(),
    tls: Option<TlsAcceptor>,
) -> std::io::Result<()> {
    run_ex(
        listeners,
        ReactorConfig::new(
            dispatch,
            move |_method, path, _auth| http(path),
            move |cmd, _conn_id, _peer_cert, out| memcache(cmd, out),
            move |cmd, _conn_id, _peer_cert, out| resp(cmd, out),
            drain_events,
            on_close,
            on_tick,
        )
        .with_tls(tls),
    )
}

struct DispatchHooks<'a, FDisp, FHttp, FMc, FResp, FDrain> {
    dispatch: &'a mut FDisp,
    http: &'a FHttp,
    http_body: Option<&'a HttpBodyHandler>,
    memcache: &'a mut FMc,
    resp: &'a mut FResp,
    drain_events: &'a FDrain,
    tls: &'a Option<TlsAcceptor>,
    wake_efd: &'a Arc<EventFd>,
    auth_offload: &'a mut Option<Box<dyn AuthOffload>>,
    http_offload: &'a mut Option<Box<dyn HttpOffload>>,
}

struct WakeupGuard<'a> {
    broker: Option<&'a EventBroker>,
    fd: RawFd,
}

impl Drop for WakeupGuard<'_> {
    fn drop(&mut self) {
        if let Some(b) = self.broker {
            b.unregister_wakeup(self.fd);
        }
    }
}

fn conn_has_complete_request(c: &Conn) -> bool {
    if c.acc.is_empty() {
        return false;
    }
    match c.mode {
        Mode::Unknown => false,
        Mode::Binary => message_len(&c.acc).is_some(),
        Mode::Http => find_subslice(&c.acc, b"\r\n\r\n").is_some(),
        Mode::Memcache => matches!(
            crate::memcache::frame(&c.acc),
            crate::memcache::Frame::Have(_)
        ),
        Mode::Resp => matches!(crate::resp::frame(&c.acc), crate::resp::Frame::Have(_)),
    }
}

/// Extended reactor entrypoint supporting HTTP `(method, path, auth_header)`,
/// per-connection Memcache/RESP `(conn_id, peer_cert)` context, `EventBroker`
/// `eventfd` wakeup, and off-reactor PBKDF2 `AuthOffload`.
pub fn run_ex<FDisp, FHttp, FMc, FResp, FDrain, FClose, FTick>(
    listeners: Vec<std::net::TcpListener>,
    mut cfg: ReactorConfig<FDisp, FHttp, FMc, FResp, FDrain, FClose, FTick>,
) -> std::io::Result<()>
where
    FDisp: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>),
    FHttp: Fn(&str, &str, Option<&str>) -> (u16, &'static str, String),
    FMc: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>) -> bool,
    FResp: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>) -> bool,
    FDrain: Fn(u64, &mut Vec<u8>),
    FClose: Fn(u64),
    FTick: FnMut(),
{
    let fds: Vec<RawFd> = listeners.iter().map(|l| l.as_raw_fd()).collect();
    // Declare connection storage before `ring` so `IoUring` drops first on forced exit.
    let mut conns: Vec<Option<Conn>> = Vec::new();
    let mut retired_conns: Vec<Conn> = Vec::new();
    let mut ring = IoUring::new(4096)?;
    let mut conn_slots: HashMap<u64, usize> = HashMap::new();
    let mut free: Vec<usize> = Vec::new();
    let mut pending: VecDeque<squeue::Entry> = VecDeque::new();
    let mut accept_active = vec![true; fds.len()];
    let mut accept_cancel_submitted = vec![false; fds.len()];

    let wake_efd = Arc::new(EventFd::new()?);
    if let Some(b) = cfg.broker.as_ref() {
        b.register_wakeup(&wake_efd);
    }
    let _wake_guard = WakeupGuard {
        broker: cfg.broker.as_deref(),
        fd: wake_efd.raw_fd(),
    };
    let mut efd_buf: u64 = 0;

    // Prime one *multishot* accept per listener: a single SQE yields a stream of
    // accept completions, cutting submission churn under connection load.
    for (i, fd) in fds.iter().enumerate() {
        pending.push_back(
            opcode::AcceptMulti::new(types::Fd(*fd))
                .build()
                .user_data(ACCEPT_BASE + i as u64),
        );
    }

    // Arm eventfd read for immediate cross-thread wakeups.
    arm_eventfd(&wake_efd, &mut efd_buf, &mut pending);

    // Periodic 20ms timer to flush queued cross-connection events / cluster views.
    let tick = types::Timespec::new().sec(0).nsec(20_000_000);
    pending.push_back(opcode::Timeout::new(&tick).build().user_data(TIMEOUT_UD));

    let mut flush_events = false;
    let mut draining = false;
    let mut drain_deadline: Option<Instant> = None;

    loop {
        if !draining
            && cfg
                .shutdown_flag
                .as_ref()
                .is_some_and(|f| f.load(Ordering::Acquire))
        {
            draining = true;
            drain_deadline =
                Some(Instant::now() + Duration::from_millis(cfg.shutdown_drain_ms.max(1)));
            for i in 0..fds.len() {
                if accept_active[i] && !accept_cancel_submitted[i] {
                    accept_cancel_submitted[i] = true;
                    pending.push_back(
                        opcode::AsyncCancel::new(ACCEPT_BASE + i as u64)
                            .build()
                            .user_data(ACCEPT_CANCEL_UD),
                    );
                }
            }
        }

        if draining {
            let deferred = cfg
                .inflight_deferred
                .as_ref()
                .map_or(0, |c| c.load(Ordering::Acquire));
            if deferred == 0 && conn_slots.is_empty() {
                let _ = flush(&mut ring, &mut pending);
                let _ = ring.submit();
                drop(ring);
                drop(retired_conns);
                return Ok(());
            }
            if drain_deadline.is_some_and(|d| Instant::now() >= d) {
                for slot in conns.iter_mut() {
                    if let Some(c) = slot.take() {
                        conn_slots.remove(&c.conn_id);
                        (cfg.on_close)(c.conn_id);
                        if let Some(m) = cfg.metrics.as_ref() {
                            m.conn_closed();
                        }
                        unsafe { libc::close(c.fd) };
                        retired_conns.push(c);
                    }
                }
                drop(ring);
                drop(retired_conns);
                return Ok(());
            }
        }

        flush(&mut ring, &mut pending)?;
        loop {
            match ring.submit_and_wait(1) {
                Ok(_) => break,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
                    let should_wake = (!draining
                        && cfg
                            .shutdown_flag
                            .as_ref()
                            .is_some_and(|f| f.load(Ordering::Acquire)))
                        || (draining && drain_deadline.is_some_and(|d| Instant::now() >= d));
                    if should_wake {
                        break;
                    }
                }
                Err(err) => return Err(err),
            }
        }

        if !draining
            && cfg
                .shutdown_flag
                .as_ref()
                .is_some_and(|f| f.load(Ordering::Acquire))
        {
            draining = true;
            drain_deadline =
                Some(Instant::now() + Duration::from_millis(cfg.shutdown_drain_ms.max(1)));
            for i in 0..fds.len() {
                if accept_active[i] && !accept_cancel_submitted[i] {
                    accept_cancel_submitted[i] = true;
                    pending.push_back(
                        opcode::AsyncCancel::new(ACCEPT_BASE + i as u64)
                            .build()
                            .user_data(ACCEPT_CANCEL_UD),
                    );
                }
            }
        }

        let cqes: Vec<(u64, i32, u32)> = ring
            .completion()
            .map(|c| (c.user_data(), c.result(), c.flags()))
            .collect();

        for (ud, res, flags) in cqes {
            if ud == TIMEOUT_UD {
                flush_events = true;
                pending.push_back(opcode::Timeout::new(&tick).build().user_data(TIMEOUT_UD));
                continue;
            }
            if ud == EVENTFD_UD {
                flush_events = true;
                arm_eventfd(&wake_efd, &mut efd_buf, &mut pending);
                continue;
            }
            if ud == ACCEPT_CANCEL_UD {
                continue;
            }
            if ud >= ACCEPT_BASE {
                let idx = (ud - ACCEPT_BASE) as usize;
                // Multishot: only re-arm if the kernel won't keep delivering and not draining.
                if !io_uring::cqueue::more(flags) {
                    if draining {
                        if idx < accept_active.len() {
                            accept_active[idx] = false;
                        }
                    } else {
                        pending.push_back(
                            opcode::AcceptMulti::new(types::Fd(fds[idx]))
                                .build()
                                .user_data(ud),
                        );
                    }
                }
                if res >= 0 {
                    let fd = res as RawFd;
                    if draining {
                        unsafe { libc::close(fd) };
                    } else {
                        match initial_tls(&cfg.tls) {
                            Ok(conn_tls) => {
                                {
                                    let s = unsafe { std::net::TcpStream::from_raw_fd(fd) };
                                    let _ = s.set_nodelay(true);
                                    let _ = s.into_raw_fd();
                                }
                                let c = Conn::new(fd, conn_tls);
                                let cid = c.conn_id;
                                let id = match free.pop() {
                                    Some(i) => {
                                        conns[i] = Some(c);
                                        i
                                    }
                                    None => {
                                        conns.push(Some(c));
                                        conns.len() - 1
                                    }
                                };
                                conn_slots.insert(cid, id);
                                if let Some(m) = cfg.metrics.as_ref() {
                                    m.conn_accepted();
                                }
                                arm_recv(&mut conns, id, &mut pending);
                            }
                            Err(_) => {
                                // Fail closed: never fall back to plaintext under Required TLS.
                                unsafe { libc::close(fd) };
                            }
                        }
                    }
                }
                continue;
            }

            let id = (ud >> 3) as usize;
            let op = ud & OP_MASK;
            if conns.get(id).and_then(|c| c.as_ref()).is_none() {
                continue;
            }

            let metrics_ref = cfg.metrics.as_deref();
            match op {
                OP_CANCEL => {
                    maybe_reap(
                        &mut conns,
                        &mut conn_slots,
                        &mut free,
                        &cfg.on_close,
                        metrics_ref,
                        id,
                    );
                }
                OP_SEND => {
                    {
                        let c = conns[id].as_mut().unwrap();
                        c.inflight_send = c.inflight_send.saturating_sub(1);
                    }
                    if conns[id].as_ref().unwrap().closing {
                        maybe_reap(
                            &mut conns,
                            &mut conn_slots,
                            &mut free,
                            &cfg.on_close,
                            metrics_ref,
                            id,
                        );
                        continue;
                    }
                    if on_send(&mut conns, id, res, &mut pending) {
                        let mut hooks = DispatchHooks {
                            dispatch: &mut cfg.dispatch,
                            http: &cfg.http,
                            http_body: cfg.http_body.as_deref(),
                            memcache: &mut cfg.memcache,
                            resp: &mut cfg.resp,
                            drain_events: &cfg.drain_events,
                            tls: &cfg.tls,
                            wake_efd: &wake_efd,
                            auth_offload: &mut cfg.auth_offload,
                            http_offload: &mut cfg.http_offload,
                        };
                        process_acc(&mut conns, id, &mut pending, &mut hooks);
                    }
                    maybe_reap(
                        &mut conns,
                        &mut conn_slots,
                        &mut free,
                        &cfg.on_close,
                        metrics_ref,
                        id,
                    );
                }
                OP_RECV => {
                    {
                        let c = conns[id].as_mut().unwrap();
                        c.inflight_recv = c.inflight_recv.saturating_sub(1);
                    }
                    if conns[id].as_ref().unwrap().closing {
                        maybe_reap(
                            &mut conns,
                            &mut conn_slots,
                            &mut free,
                            &cfg.on_close,
                            metrics_ref,
                            id,
                        );
                        continue;
                    }
                    let mut hooks = DispatchHooks {
                        dispatch: &mut cfg.dispatch,
                        http: &cfg.http,
                        http_body: cfg.http_body.as_deref(),
                        memcache: &mut cfg.memcache,
                        resp: &mut cfg.resp,
                        drain_events: &cfg.drain_events,
                        tls: &cfg.tls,
                        wake_efd: &wake_efd,
                        auth_offload: &mut cfg.auth_offload,
                        http_offload: &mut cfg.http_offload,
                    };
                    on_recv(&mut conns, id, res, &mut pending, &mut hooks);
                    maybe_reap(
                        &mut conns,
                        &mut conn_slots,
                        &mut free,
                        &cfg.on_close,
                        metrics_ref,
                        id,
                    );
                }
                _ => {}
            }
        }

        // Drain any completed off-reactor auth outcomes immediately.
        if cfg.auth_offload.is_some() {
            let mut completed = Vec::new();
            if let Some(offload) = cfg.auth_offload.as_mut() {
                offload.drain_completions(&mut |conn_id, reply| {
                    completed.push((conn_id, reply));
                });
            }
            for (conn_id, reply) in completed {
                if let Some(&id) = conn_slots.get(&conn_id) {
                    let action = if let Some(c) = conns.get_mut(id).and_then(|c| c.as_mut()) {
                        if !c.closing {
                            c.auth_inflight = false;
                            c.reply_buf().extend_from_slice(&reply);
                            let failed = !c.seal_plain_out() || c.out_exceeded();
                            Some((failed, !c.acc.is_empty()))
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    if let Some((exceeded, has_acc)) = action {
                        if exceeded {
                            start_close(&mut conns, id, &mut pending);
                        } else {
                            maybe_arm_send(&mut conns, id, &mut pending);
                            if has_acc {
                                let mut hooks = DispatchHooks {
                                    dispatch: &mut cfg.dispatch,
                                    http: &cfg.http,
                                    http_body: cfg.http_body.as_deref(),
                                    memcache: &mut cfg.memcache,
                                    resp: &mut cfg.resp,
                                    drain_events: &cfg.drain_events,
                                    tls: &cfg.tls,
                                    wake_efd: &wake_efd,
                                    auth_offload: &mut cfg.auth_offload,
                                    http_offload: &mut cfg.http_offload,
                                };
                                process_acc(&mut conns, id, &mut pending, &mut hooks);
                            }
                        }
                    }
                    maybe_reap(
                        &mut conns,
                        &mut conn_slots,
                        &mut free,
                        &cfg.on_close,
                        cfg.metrics.as_deref(),
                        id,
                    );
                }
            }
        }

        // Drain any completed off-reactor HTTP outcomes immediately.
        if cfg.http_offload.is_some() {
            let mut completed = Vec::new();
            if let Some(offload) = cfg.http_offload.as_mut() {
                offload.drain_completions(&mut |conn_id, status, ctype, body| {
                    completed.push((conn_id, status, ctype, body));
                });
            }
            for (conn_id, status, ctype, body) in completed {
                if let Some(&id) = conn_slots.get(&conn_id) {
                    let failed = if let Some(Some(c)) = conns.get_mut(id) {
                        if !c.closing {
                            c.http_inflight = false;
                            write_http_response(c.reply_buf(), status, ctype, &body);
                            c.close_after_flush = true;
                            Some(!c.seal_plain_out() || c.out_exceeded())
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    if let Some(exceeded) = failed {
                        if exceeded {
                            start_close(&mut conns, id, &mut pending);
                        } else {
                            maybe_arm_send(&mut conns, id, &mut pending);
                        }
                    }
                    maybe_reap(
                        &mut conns,
                        &mut conn_slots,
                        &mut free,
                        &cfg.on_close,
                        cfg.metrics.as_deref(),
                        id,
                    );
                }
            }
        }

        // On timer tick or eventfd wakeup, run on_tick and flush queued events.
        let drain_broker_now = flush_events || draining;
        if flush_events {
            flush_events = false;
            (cfg.on_tick)();
        }
        if drain_broker_now {
            for id in 0..conns.len() {
                let ready = matches!(
                    conns.get(id),
                    Some(Some(c))
                        if !c.closing
                            && c.mode == Mode::Binary
                            && !matches!(c.tls, ConnTls::Handshaking(_) | ConnTls::Draining(_))
                );
                if !ready {
                    continue;
                }
                let failed = {
                    let c = conns[id].as_mut().unwrap();
                    let cid = c.conn_id;
                    (cfg.drain_events)(cid, c.reply_buf());
                    !c.seal_plain_out() || c.out_exceeded()
                };
                if failed {
                    start_close(&mut conns, id, &mut pending);
                    maybe_reap(
                        &mut conns,
                        &mut conn_slots,
                        &mut free,
                        &cfg.on_close,
                        cfg.metrics.as_deref(),
                        id,
                    );
                } else {
                    maybe_arm_send(&mut conns, id, &mut pending);
                }
            }
        }

        if draining {
            let deferred = cfg
                .inflight_deferred
                .as_ref()
                .map_or(0, |c| c.load(Ordering::Acquire));
            if deferred == 0 {
                // Close idle keepalive connections promptly so they do not stall shutdown.
                for id in 0..conns.len() {
                    let idle = conns.get(id).and_then(|c| c.as_ref()).is_some_and(|c| {
                        !c.closing
                            && !c.auth_inflight
                            && !c.http_inflight
                            && c.out.is_empty()
                            && c.sendbuf.is_empty()
                            && c.inflight_send == 0
                            && !conn_has_complete_request(c)
                    });
                    if idle {
                        start_close(&mut conns, id, &mut pending);
                        maybe_reap(
                            &mut conns,
                            &mut conn_slots,
                            &mut free,
                            &cfg.on_close,
                            cfg.metrics.as_deref(),
                            id,
                        );
                    }
                }
            }
            if deferred == 0 && conn_slots.is_empty() {
                let _ = flush(&mut ring, &mut pending);
                let _ = ring.submit();
                drop(ring);
                drop(retired_conns);
                return Ok(());
            }
            if drain_deadline.is_some_and(|d| Instant::now() >= d) {
                for slot in conns.iter_mut() {
                    if let Some(c) = slot.take() {
                        conn_slots.remove(&c.conn_id);
                        (cfg.on_close)(c.conn_id);
                        if let Some(m) = cfg.metrics.as_ref() {
                            m.conn_closed();
                        }
                        unsafe { libc::close(c.fd) };
                        retired_conns.push(c);
                    }
                }
                drop(ring);
                drop(retired_conns);
                return Ok(());
            }
        }
    }
}

fn arm_eventfd(efd: &EventFd, buf: &mut u64, pending: &mut VecDeque<squeue::Entry>) {
    pending.push_back(
        opcode::Read::new(types::Fd(efd.raw_fd()), (buf as *mut u64).cast::<u8>(), 8)
            .build()
            .user_data(EVENTFD_UD),
    );
}

fn flush(ring: &mut IoUring, pending: &mut VecDeque<squeue::Entry>) -> std::io::Result<()> {
    while !pending.is_empty() {
        let pushed = {
            let mut sq = ring.submission();
            let mut count = 0usize;
            while let Some(e) = pending.front() {
                if unsafe { sq.push(e) }.is_err() {
                    break;
                }
                pending.pop_front();
                count += 1;
            }
            count
        };
        if pending.is_empty() {
            break;
        }
        if pushed == 0 {
            if let Err(err) = ring.submit() {
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                if err.raw_os_error() == Some(libc::EBUSY) {
                    // Completion queue full: drain CQEs first on next loop turn.
                    break;
                }
                return Err(err);
            }
        }
    }
    Ok(())
}

fn start_close(conns: &mut [Option<Conn>], id: usize, pending: &mut VecDeque<squeue::Entry>) {
    let Some(c) = conns.get_mut(id).and_then(|c| c.as_mut()) else {
        return;
    };
    c.closing = true;
    if c.has_inflight() && !c.cancel_submitted {
        c.cancel_submitted = true;
        let cancel_ud = encode_ud(id, OP_CANCEL);
        if c.inflight_recv > 0 {
            pending.push_back(
                opcode::AsyncCancel::new(encode_ud(id, OP_RECV))
                    .build()
                    .user_data(cancel_ud),
            );
        }
        if c.inflight_send > 0 {
            pending.push_back(
                opcode::AsyncCancel::new(encode_ud(id, OP_SEND))
                    .build()
                    .user_data(cancel_ud),
            );
        }
    }
}

fn maybe_reap(
    conns: &mut [Option<Conn>],
    conn_slots: &mut HashMap<u64, usize>,
    free: &mut Vec<usize>,
    on_close: &impl Fn(u64),
    metrics: Option<&crate::metrics::Metrics>,
    id: usize,
) {
    let ready = conns
        .get(id)
        .and_then(|c| c.as_ref())
        .is_some_and(|c| c.closing && !c.has_inflight());
    if ready {
        if let Some(c) = conns[id].take() {
            conn_slots.remove(&c.conn_id);
            on_close(c.conn_id);
            if let Some(m) = metrics {
                m.conn_closed();
            }
            unsafe { libc::close(c.fd) };
        }
        free.push(id);
    }
}

fn arm_recv(conns: &mut [Option<Conn>], id: usize, pending: &mut VecDeque<squeue::Entry>) {
    let Some(c) = conns.get_mut(id).and_then(|c| c.as_mut()) else {
        return;
    };
    if c.closing || c.inflight_recv > 0 {
        return;
    }
    c.inflight_recv += 1;
    let entry = opcode::Recv::new(types::Fd(c.fd), c.rbuf.as_mut_ptr(), c.rbuf.len() as u32)
        .build()
        .user_data(encode_ud(id, OP_RECV));
    pending.push_back(entry);
}

fn maybe_arm_send(conns: &mut [Option<Conn>], id: usize, pending: &mut VecDeque<squeue::Entry>) {
    let Some(c) = conns.get_mut(id).and_then(|c| c.as_mut()) else {
        return;
    };
    if c.closing || c.inflight_send > 0 {
        return;
    }
    if c.sendbuf.is_empty() {
        if c.out.is_empty() {
            if c.close_after_flush {
                start_close(conns, id, pending);
            }
            return;
        }
        // Move queued bytes into the stable send buffer; `out` keeps taking
        // appends without disturbing the in-flight send's memory.
        std::mem::swap(&mut c.sendbuf, &mut c.out);
    }
    c.inflight_send += 1;
    let len = c.sendbuf.len().min(u32::MAX as usize) as u32;
    let entry = opcode::Send::new(types::Fd(c.fd), c.sendbuf.as_ptr(), len)
        .build()
        .user_data(encode_ud(id, OP_SEND));
    pending.push_back(entry);
}

fn on_recv<FDisp, FHttp, FMc, FResp, FDrain>(
    conns: &mut [Option<Conn>],
    id: usize,
    res: i32,
    pending: &mut VecDeque<squeue::Entry>,
    hooks: &mut DispatchHooks<'_, FDisp, FHttp, FMc, FResp, FDrain>,
) where
    FDisp: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>),
    FHttp: Fn(&str, &str, Option<&str>) -> (u16, &'static str, String),
    FMc: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>) -> bool,
    FResp: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>) -> bool,
    FDrain: Fn(u64, &mut Vec<u8>),
{
    if res <= 0 {
        start_close(conns, id, pending);
        return;
    }
    let n = res as usize;
    // Turn this recv into plaintext in `acc` (driving the TLS handshake when
    // needed). If we're mid-handshake with nothing to dispatch yet, just wait.
    if !tls_ingest(conns, id, n, pending, hooks.tls) {
        if conns[id].as_ref().is_some_and(|c| !c.closing) {
            arm_recv(conns, id, pending);
        }
        return;
    }

    process_acc(conns, id, pending, hooks);
}

fn process_acc<FDisp, FHttp, FMc, FResp, FDrain>(
    conns: &mut [Option<Conn>],
    id: usize,
    pending: &mut VecDeque<squeue::Entry>,
    hooks: &mut DispatchHooks<'_, FDisp, FHttp, FMc, FResp, FDrain>,
) where
    FDisp: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>),
    FHttp: Fn(&str, &str, Option<&str>) -> (u16, &'static str, String),
    FMc: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>) -> bool,
    FResp: FnMut(&[u8], u64, Option<&[u8]>, &mut Vec<u8>) -> bool,
    FDrain: Fn(u64, &mut Vec<u8>),
{
    {
        let c = conns[id].as_mut().unwrap();
        if c.closing || matches!(c.tls, ConnTls::Handshaking(_) | ConnTls::Draining(_)) {
            return;
        }
        if c.mode == Mode::Unknown {
            let Some(mode) = sniff_mode(&mut c.acc) else {
                arm_recv(conns, id, pending);
                return;
            };
            c.mode = mode;
        }
        if c.auth_inflight || c.http_inflight {
            arm_recv(conns, id, pending);
            return;
        }
    }

    match conns[id].as_ref().unwrap().mode {
        Mode::Http => {
            let c = conns[id].as_mut().unwrap();
            let scan_from = c.http_scan_pos.saturating_sub(3);
            if let Some(rel) = find_subslice(&c.acc[scan_from..], b"\r\n\r\n") {
                let pos = scan_from + rel;
                if pos > MAX_HTTP_BUF {
                    write_http_response(
                        c.reply_buf(),
                        431,
                        "text/plain",
                        "Request Header Fields Too Large",
                    );
                    c.acc.clear();
                    c.http_scan_pos = 0;
                    c.close_after_flush = true;
                    if !c.seal_plain_out() || c.out_exceeded() {
                        start_close(conns, id, pending);
                    } else {
                        maybe_arm_send(conns, id, pending);
                    }
                    return;
                }
                match parse_http_request_headers(&c.acc[..pos]) {
                    Err((status, msg)) => {
                        write_http_response(c.reply_buf(), status, "text/plain", msg);
                        c.acc.clear();
                        c.http_scan_pos = 0;
                        shrink_if_needed(&mut c.acc);
                        c.close_after_flush = true;
                        if !c.seal_plain_out() || c.out_exceeded() {
                            start_close(conns, id, pending);
                        } else {
                            maybe_arm_send(conns, id, pending);
                        }
                    }
                    Ok(req_hdr) => {
                        let total_len = pos + 4 + req_hdr.content_length;
                        if c.acc.len() < total_len {
                            // Keep scan cursor at `pos` so subsequent recv finds `\r\n\r\n`
                            // instead of overflowing into 431.
                            c.http_scan_pos = pos;
                            arm_recv(conns, id, pending);
                            return;
                        }
                        let req_body = &c.acc[pos + 4..total_len];
                        if let Some(offload) = hooks.http_offload.as_mut() {
                            match offload.offload_http(
                                c.conn_id,
                                &req_hdr.method,
                                &req_hdr.path,
                                req_hdr.auth.as_deref(),
                                req_body,
                                hooks.wake_efd,
                            ) {
                                HttpOffloadResult::PassThrough => {}
                                HttpOffloadResult::Submitted => {
                                    c.acc.clear();
                                    c.http_scan_pos = 0;
                                    shrink_if_needed(&mut c.acc);
                                    c.http_inflight = true;
                                    return;
                                }
                                HttpOffloadResult::Immediate(status, ctype, body) => {
                                    write_http_response(c.reply_buf(), status, ctype, &body);
                                    c.acc.clear();
                                    c.http_scan_pos = 0;
                                    shrink_if_needed(&mut c.acc);
                                    c.close_after_flush = true;
                                    if !c.seal_plain_out() || c.out_exceeded() {
                                        start_close(conns, id, pending);
                                    } else {
                                        maybe_arm_send(conns, id, pending);
                                    }
                                    return;
                                }
                            }
                        }
                        let (status, ctype, body) = if let Some(hb) = hooks.http_body {
                            (hb)(
                                &req_hdr.method,
                                &req_hdr.path,
                                req_hdr.auth.as_deref(),
                                req_body,
                            )
                        } else {
                            (hooks.http)(&req_hdr.method, &req_hdr.path, req_hdr.auth.as_deref())
                        };
                        write_http_response(c.reply_buf(), status, ctype, &body);
                        c.acc.clear();
                        c.http_scan_pos = 0;
                        shrink_if_needed(&mut c.acc);
                        c.close_after_flush = true; // HTTP/1.0-style: one request per connection
                        if !c.seal_plain_out() || c.out_exceeded() {
                            start_close(conns, id, pending);
                        } else {
                            maybe_arm_send(conns, id, pending);
                        }
                    }
                }
            } else if c.acc.len() > MAX_HTTP_BUF {
                write_http_response(
                    c.reply_buf(),
                    431,
                    "text/plain",
                    "Request Header Fields Too Large",
                );
                c.acc.clear();
                c.http_scan_pos = 0;
                c.close_after_flush = true;
                if !c.seal_plain_out() || c.out_exceeded() {
                    start_close(conns, id, pending);
                } else {
                    maybe_arm_send(conns, id, pending);
                }
            } else {
                c.http_scan_pos = c.acc.len();
                arm_recv(conns, id, pending);
            }
        }
        Mode::Binary => {
            let mut paused_for_auth = false;
            loop {
                let c = conns[id].as_mut().unwrap();
                if c.closing {
                    return;
                }
                let Some(len) = message_len(&c.acc) else {
                    break;
                };
                if read_u16_le(&c.acc, 4) & UNFRAGMENTED == UNFRAGMENTED {
                    if let Some(offload) = hooks.auth_offload.as_mut() {
                        match offload.offload_binary(
                            c.conn_id,
                            &c.acc[..len],
                            c.peer_cert.as_deref(),
                            hooks.wake_efd,
                        ) {
                            OffloadResult::PassThrough => {}
                            OffloadResult::Submitted => {
                                c.acc.drain(0..len);
                                shrink_if_needed(&mut c.acc);
                                c.auth_inflight = true;
                                paused_for_auth = true;
                                break;
                            }
                            OffloadResult::ImmediateReply(reply) => {
                                c.reply_buf().extend_from_slice(&reply);
                                c.acc.drain(0..len);
                                shrink_if_needed(&mut c.acc);
                                continue;
                            }
                        }
                    }
                    let Conn {
                        acc,
                        out,
                        plain_out,
                        tls,
                        conn_id,
                        peer_cert,
                        ..
                    } = c;
                    let dst = if matches!(tls, ConnTls::Userspace(_)) {
                        plain_out
                    } else {
                        out
                    };
                    (hooks.dispatch)(&acc[..len], *conn_id, peer_cert.as_deref(), dst);
                    acc.drain(0..len);
                } else {
                    let frag: Vec<u8> = c.acc[..len].to_vec();
                    c.acc.drain(0..len);
                    if let Some(assembled) = c.frag.push(&frag) {
                        if let Some(offload) = hooks.auth_offload.as_mut() {
                            match offload.offload_binary(
                                c.conn_id,
                                &assembled,
                                c.peer_cert.as_deref(),
                                hooks.wake_efd,
                            ) {
                                OffloadResult::PassThrough => {}
                                OffloadResult::Submitted => {
                                    shrink_if_needed(&mut c.acc);
                                    c.auth_inflight = true;
                                    paused_for_auth = true;
                                    break;
                                }
                                OffloadResult::ImmediateReply(reply) => {
                                    c.reply_buf().extend_from_slice(&reply);
                                    shrink_if_needed(&mut c.acc);
                                    continue;
                                }
                            }
                        }
                        let Conn {
                            out,
                            plain_out,
                            tls,
                            conn_id,
                            peer_cert,
                            ..
                        } = c;
                        let dst = if matches!(tls, ConnTls::Userspace(_)) {
                            plain_out
                        } else {
                            out
                        };
                        (hooks.dispatch)(&assembled, *conn_id, peer_cert.as_deref(), dst);
                    }
                }
            }
            let c = conns[id].as_mut().unwrap();
            shrink_if_needed(&mut c.acc);
            if !paused_for_auth {
                let cid = c.conn_id;
                (hooks.drain_events)(cid, c.reply_buf());
            }
            if !c.seal_plain_out() || c.out_exceeded() {
                start_close(conns, id, pending);
            } else {
                maybe_arm_send(conns, id, pending);
                arm_recv(conns, id, pending);
            }
        }
        Mode::Memcache => {
            let mut close = false;
            let mut paused_for_auth = false;
            loop {
                let c = conns[id].as_mut().unwrap();
                let crate::memcache::Frame::Have(len) = crate::memcache::frame(&c.acc) else {
                    break;
                };
                if let Some(offload) = hooks.auth_offload.as_mut() {
                    match offload.offload_memcache(
                        c.conn_id,
                        &c.acc[..len],
                        c.peer_cert.as_deref(),
                        hooks.wake_efd,
                    ) {
                        OffloadResult::PassThrough => {}
                        OffloadResult::Submitted => {
                            c.acc.drain(0..len);
                            shrink_if_needed(&mut c.acc);
                            c.auth_inflight = true;
                            paused_for_auth = true;
                            break;
                        }
                        OffloadResult::ImmediateReply(reply) => {
                            c.reply_buf().extend_from_slice(&reply);
                            c.acc.drain(0..len);
                            shrink_if_needed(&mut c.acc);
                            continue;
                        }
                    }
                }
                let cmd: Vec<u8> = c.acc[..len].to_vec();
                c.acc.drain(0..len);
                let Conn {
                    conn_id,
                    peer_cert,
                    out,
                    plain_out,
                    tls,
                    ..
                } = c;
                let dst = if matches!(tls, ConnTls::Userspace(_)) {
                    plain_out
                } else {
                    out
                };
                if (hooks.memcache)(&cmd, *conn_id, peer_cert.as_deref(), dst) {
                    close = true;
                    break;
                }
            }
            let c = conns[id].as_mut().unwrap();
            shrink_if_needed(&mut c.acc);
            if close {
                c.close_after_flush = true;
            }
            if !c.seal_plain_out() || c.out_exceeded() {
                start_close(conns, id, pending);
            } else {
                maybe_arm_send(conns, id, pending);
                if !close || paused_for_auth {
                    arm_recv(conns, id, pending);
                }
            }
        }
        Mode::Resp => {
            let mut close = false;
            let mut paused_for_auth = false;
            loop {
                let c = conns[id].as_mut().unwrap();
                let crate::resp::Frame::Have(len) = crate::resp::frame(&c.acc) else {
                    break;
                };
                if let Some(offload) = hooks.auth_offload.as_mut() {
                    match offload.offload_resp(
                        c.conn_id,
                        &c.acc[..len],
                        c.peer_cert.as_deref(),
                        hooks.wake_efd,
                    ) {
                        OffloadResult::PassThrough => {}
                        OffloadResult::Submitted => {
                            c.acc.drain(0..len);
                            shrink_if_needed(&mut c.acc);
                            c.auth_inflight = true;
                            paused_for_auth = true;
                            break;
                        }
                        OffloadResult::ImmediateReply(reply) => {
                            c.reply_buf().extend_from_slice(&reply);
                            c.acc.drain(0..len);
                            shrink_if_needed(&mut c.acc);
                            continue;
                        }
                    }
                }
                let cmd: Vec<u8> = c.acc[..len].to_vec();
                c.acc.drain(0..len);
                let Conn {
                    conn_id,
                    peer_cert,
                    out,
                    plain_out,
                    tls,
                    ..
                } = c;
                let dst = if matches!(tls, ConnTls::Userspace(_)) {
                    plain_out
                } else {
                    out
                };
                if (hooks.resp)(&cmd, *conn_id, peer_cert.as_deref(), dst) {
                    close = true;
                    break;
                }
            }
            let c = conns[id].as_mut().unwrap();
            shrink_if_needed(&mut c.acc);
            if close {
                c.close_after_flush = true;
            }
            if !c.seal_plain_out() || c.out_exceeded() {
                start_close(conns, id, pending);
            } else {
                maybe_arm_send(conns, id, pending);
                if !close || paused_for_auth {
                    arm_recv(conns, id, pending);
                }
            }
        }
        Mode::Unknown => unreachable!(),
    }
}

/// Sniff protocol mode from accumulated initial bytes. Returns `None` when more
/// bytes are needed to disambiguate cleanly.
fn sniff_mode(acc: &mut Vec<u8>) -> Option<Mode> {
    if acc.is_empty() {
        return None;
    }
    if acc[0] == b'*' {
        return Some(Mode::Resp);
    }
    if acc.len() < 3 {
        return None;
    }
    if &acc[..3] == b"CP2" {
        acc.drain(0..3);
        return Some(Mode::Binary);
    }

    // Buffer up to newline or SNIFF_LIMIT bytes before committing text protocol.
    let nl_pos = acc.iter().position(|&b| b == b'\n');
    if nl_pos.is_none() && acc.len() < SNIFF_LIMIT {
        return None;
    }
    let line_end = nl_pos.unwrap_or(acc.len().min(SNIFF_LIMIT));
    let mut line = &acc[..line_end];
    if line.ends_with(b"\r") {
        line = &line[..line.len() - 1];
    }

    if is_http_preamble(line) {
        return Some(Mode::Http);
    }
    if is_resp_inline(line) {
        return Some(Mode::Resp);
    }
    if is_memcache_verb(line) {
        return Some(Mode::Memcache);
    }
    if find_subslice(line, b" HTTP/").is_some() {
        return Some(Mode::Http);
    }
    if line.first().is_some_and(|b| b.is_ascii_uppercase()) {
        return Some(Mode::Resp);
    }
    Some(Mode::Memcache)
}

fn first_word(line: &[u8]) -> &[u8] {
    let trimmed = match line.iter().position(|&b| b != b' ') {
        Some(i) => &line[i..],
        None => &[],
    };
    match trimmed.iter().position(|&b| b == b' ') {
        Some(i) => &trimmed[..i],
        None => trimmed,
    }
}

fn is_http_preamble(line: &[u8]) -> bool {
    let mut parts = line.split(|&b| b == b' ').filter(|p| !p.is_empty());
    let Some(method) = parts.next() else {
        return false;
    };
    let is_http_method = matches!(
        method,
        b"GET" | b"POST" | b"PUT" | b"DELETE" | b"HEAD" | b"OPTIONS" | b"PATCH"
    );
    if !is_http_method {
        return false;
    }
    let Some(target) = parts.next() else {
        return false;
    };
    target.starts_with(b"/") || find_subslice(line, b" HTTP/").is_some()
}

fn is_resp_inline(line: &[u8]) -> bool {
    matches!(
        first_word(line),
        b"PING"
            | b"QUIT"
            | b"AUTH"
            | b"HELLO"
            | b"ECHO"
            | b"INFO"
            | b"COMMAND"
            | b"SET"
            | b"GET"
            | b"DEL"
            | b"EXISTS"
            | b"INCR"
            | b"DECR"
            | b"TTL"
            | b"MGET"
            | b"MSET"
            | b"FLUSHALL"
            | b"FLUSHDB"
            | b"DBSIZE"
            | b"SELECT"
            | b"CONFIG"
            | b"RESET"
            | b"CLIENT"
    )
}

fn is_memcache_verb(line: &[u8]) -> bool {
    matches!(
        first_word(line),
        b"get"
            | b"gets"
            | b"set"
            | b"add"
            | b"replace"
            | b"append"
            | b"prepend"
            | b"cas"
            | b"delete"
            | b"incr"
            | b"decr"
            | b"touch"
            | b"stats"
            | b"flush_all"
            | b"version"
            | b"verbosity"
            | b"quit"
            | b"auth"
    )
}

fn find_subslice(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

struct HttpParsedHeaders {
    method: String,
    path: String,
    auth: Option<String>,
    content_length: usize,
}

/// Extract `(method, request_target, authorization_header, content_length)` from HTTP headers.
/// Rejects invalid/conflicting `Content-Length`, `Transfer-Encoding: chunked`, and oversized payloads.
fn parse_http_request_headers(headers: &[u8]) -> Result<HttpParsedHeaders, (u16, &'static str)> {
    let mut lines = headers.split(|&b| b == b'\n');
    let first = lines.next().unwrap_or(&[]);
    let first = first.strip_suffix(b"\r").unwrap_or(first);
    let mut parts = first.split(|&b| b == b' ').filter(|p| !p.is_empty());
    let method = parts
        .next()
        .map(|m| String::from_utf8_lossy(m).into_owned())
        .unwrap_or_default();
    let path = parts
        .next()
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .unwrap_or_default();

    let mut auth = None;
    let mut content_length: Option<u128> = None;
    let mut overflow_len = false;
    let mut chunked = false;

    for raw_line in lines {
        let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line.is_empty() {
            continue;
        }
        let Some(colon) = line.iter().position(|&b| b == b':') else {
            return Err((400, "Bad Request"));
        };
        let name = std::str::from_utf8(&line[..colon])
            .map_err(|_| (400, "Bad Request"))?
            .trim();
        let val = std::str::from_utf8(&line[colon + 1..])
            .map_err(|_| (400, "Bad Request"))?
            .trim();

        if name.eq_ignore_ascii_case("authorization") {
            if auth.is_none() && !val.is_empty() {
                auth = Some(val.to_string());
            }
        } else if name.eq_ignore_ascii_case("content-length") {
            if val.is_empty() || !val.bytes().all(|b| b.is_ascii_digit()) {
                return Err((400, "Invalid Content-Length"));
            }
            match val.parse::<u128>() {
                Ok(n) => {
                    if overflow_len {
                        return Err((400, "Conflicting Content-Length"));
                    }
                    if let Some(prev) = content_length {
                        if prev != n {
                            return Err((400, "Conflicting Content-Length"));
                        }
                    } else {
                        content_length = Some(n);
                    }
                }
                Err(_) => {
                    if content_length.is_some() {
                        return Err((400, "Conflicting Content-Length"));
                    }
                    overflow_len = true;
                }
            }
        } else if name.eq_ignore_ascii_case("transfer-encoding")
            && val
                .split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("chunked"))
        {
            chunked = true;
        }
    }

    if chunked {
        if content_length.is_none() && !overflow_len {
            return Err((411, "Length Required"));
        }
        return Err((400, "Conflicting Transfer-Encoding and Content-Length"));
    }
    if overflow_len {
        return Err((413, "Payload Too Large"));
    }
    let cl = match content_length {
        Some(n) if n > MAX_HTTP_BUF as u128 => return Err((413, "Payload Too Large")),
        Some(n) => n as usize,
        None => 0,
    };

    Ok(HttpParsedHeaders {
        method,
        path,
        auth,
        content_length: cl,
    })
}

fn write_http_response(out: &mut Vec<u8>, status: u16, ctype: &str, body: &str) {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        411 => "Length Required",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "OK",
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(body.as_bytes());
}

/// Process an `OP_SEND` completion. Returns `true` when `ConnTls::Draining`
/// just transitioned to `ConnTls::Ktls` or `ConnTls::Userspace` and buffered
/// plaintext in `c.acc` is now ready to be dispatched.
fn on_send(
    conns: &mut [Option<Conn>],
    id: usize,
    res: i32,
    pending: &mut VecDeque<squeue::Entry>,
) -> bool {
    if res < 0 {
        start_close(conns, id, pending);
        return false;
    }
    let mut tls_ready_for_dispatch = false;
    {
        let c = conns[id].as_mut().unwrap();
        let sent = (res as usize).min(c.sendbuf.len());
        c.sendbuf.drain(0..sent); // consume the acknowledged prefix (handles partial sends)
        shrink_if_needed(&mut c.sendbuf);
        shrink_if_needed(&mut c.out);

        if c.sendbuf.is_empty() && c.out.is_empty() && c.inflight_send == 0 {
            if matches!(c.tls, ConnTls::Draining(_)) {
                let hs = match std::mem::replace(&mut c.tls, ConnTls::Plain) {
                    ConnTls::Draining(hs) => hs,
                    other => {
                        c.tls = other;
                        return false;
                    }
                };
                match hs.try_into_ktls(c.fd) {
                    Ok(None) => {
                        c.tls = ConnTls::Ktls;
                        tls_ready_for_dispatch = true;
                    }
                    Ok(Some(hs)) => {
                        c.tls = ConnTls::Userspace(Box::new(hs));
                        tls_ready_for_dispatch = true;
                    }
                    Err(_) => {
                        start_close(conns, id, pending);
                        return false;
                    }
                }
            }
            if c.close_after_flush {
                start_close(conns, id, pending);
                return false;
            }
        }
    }
    maybe_arm_send(conns, id, pending);
    tls_ready_for_dispatch
        && conns[id]
            .as_ref()
            .is_some_and(|c| !c.closing && !c.acc.is_empty())
}

/// Turn a recv into plaintext appended to the connection's `acc`, advancing the
/// TLS handshake or userspace TLS record pump when needed. Returns `true` if
/// there is plaintext to try dispatching, `false` if we're mid-handshake.
fn tls_ingest(
    conns: &mut [Option<Conn>],
    id: usize,
    n: usize,
    pending: &mut VecDeque<squeue::Entry>,
    tls: &Option<TlsAcceptor>,
) -> bool {
    let mut start_handshake = false;
    {
        let c = conns[id].as_mut().unwrap();
        match c.tls {
            // Plaintext (or kTLS: the kernel already decrypted the bytes).
            ConnTls::Plain | ConnTls::Ktls => {
                if c.acc.len().saturating_add(n) > MAX_ACC_LEN {
                    start_close(conns, id, pending);
                    return false;
                }
                c.acc.extend_from_slice(&c.rbuf[..n]);
                return true;
            }
            // Permissive: a leading 0x16 is a TLS handshake record; else plaintext.
            ConnTls::Detect => {
                if c.rbuf[0] == 0x16 {
                    start_handshake = true;
                } else {
                    c.tls = ConnTls::Plain;
                    if c.acc.len().saturating_add(n) > MAX_ACC_LEN {
                        start_close(conns, id, pending);
                        return false;
                    }
                    c.acc.extend_from_slice(&c.rbuf[..n]);
                    return true;
                }
            }
            ConnTls::Handshaking(_) | ConnTls::Draining(_) | ConnTls::Userspace(_) => {}
        }
    }
    if start_handshake {
        match tls.as_ref().and_then(|a| a.handshake().ok()) {
            Some(hs) => conns[id].as_mut().unwrap().tls = ConnTls::Handshaking(Box::new(hs)),
            None => {
                start_close(conns, id, pending);
                return false;
            }
        }
    }
    pump_handshake(conns, id, n, pending)
}

/// Feed a recv into the in-progress rustls handshake (or active userspace TLS
/// session); send its output; install kTLS (or fall back to `Userspace`) once
/// all handshake output has drained from `out`/`sendbuf`.
fn pump_handshake(
    conns: &mut [Option<Conn>],
    id: usize,
    n: usize,
    pending: &mut VecDeque<squeue::Entry>,
) -> bool {
    let mut failed = false;
    let mut peer_closed = false;
    {
        let c = conns[id].as_mut().unwrap();
        let (mut hs, already_draining, in_userspace) =
            match std::mem::replace(&mut c.tls, ConnTls::Plain) {
                ConnTls::Handshaking(hs) => (hs, false, false),
                ConnTls::Draining(hs) => (hs, true, false),
                ConnTls::Userspace(hs) => (hs, false, true),
                other => {
                    c.tls = other;
                    return true;
                }
            };
        let (mut send, mut plain) = (Vec::new(), Vec::new());
        match hs.pump(&c.rbuf[..n], &mut send, &mut plain) {
            Ok(ready) => {
                if !send.is_empty() {
                    if c.out
                        .len()
                        .saturating_add(c.sendbuf.len())
                        .saturating_add(send.len())
                        > MAX_OUT_CAP
                    {
                        failed = true;
                    } else {
                        c.out.extend_from_slice(&send);
                    }
                }
                if !failed && !plain.is_empty() {
                    if c.acc.len().saturating_add(plain.len()) > MAX_ACC_LEN {
                        failed = true;
                    } else {
                        c.acc.extend_from_slice(&plain);
                    }
                }
                if !failed {
                    peer_closed = hs.peer_closed();
                    if in_userspace {
                        c.tls = ConnTls::Userspace(hs);
                    } else if already_draining || ready {
                        if c.peer_cert.is_none() {
                            c.peer_cert = hs.peer_cert_der();
                        }
                        if c.out.is_empty() && c.sendbuf.is_empty() && c.inflight_send == 0 {
                            match hs.try_into_ktls(c.fd) {
                                Ok(None) => c.tls = ConnTls::Ktls,
                                Ok(Some(hs)) => c.tls = ConnTls::Userspace(Box::new(hs)),
                                Err(_) => failed = true,
                            }
                        } else {
                            c.tls = ConnTls::Draining(hs);
                        }
                    } else {
                        c.tls = ConnTls::Handshaking(hs);
                    }
                }
            }
            Err(_) => failed = true,
        }
    }
    if failed {
        start_close(conns, id, pending);
        return false;
    }
    maybe_arm_send(conns, id, pending);
    if peer_closed
        && conns[id]
            .as_ref()
            .is_some_and(|c| !c.closing && c.acc.is_empty())
    {
        let c = conns[id].as_mut().unwrap();
        if c.out.is_empty() && c.sendbuf.is_empty() && c.inflight_send == 0 {
            start_close(conns, id, pending);
        } else {
            c.close_after_flush = true;
        }
        return false;
    }
    // Never dispatch buffered plaintext while still draining handshake bytes
    // before `try_into_ktls()` runs; `on_send` will trigger `process_acc` once
    // kTLS or userspace TLS is active.
    conns[id].as_ref().is_some_and(|c| {
        !c.closing
            && !matches!(c.tls, ConnTls::Handshaking(_) | ConnTls::Draining(_))
            && !c.acc.is_empty()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::ServerName;
    use rustls::ClientConnection;
    use security::tls;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};

    #[test]
    fn draining_defers_pipelined_plaintext_dispatch_until_ktls_installed() {
        let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert_pem = ck.cert.pem();
        let key_pem = ck.key_pair.serialize_pem();
        let server_cfg = tls::server_config(
            tls::load_certs(cert_pem.as_bytes()).unwrap(),
            tls::load_private_key(key_pem.as_bytes()).unwrap(),
            None,
        )
        .unwrap();
        let acceptor = tls::TlsAcceptor::new(tls::TlsMode::Required, server_cfg);

        let mut roots = rustls::RootCertStore::empty();
        for c in tls::load_certs(cert_pem.as_bytes()).unwrap() {
            roots.add(c).unwrap();
        }
        let client_cfg = tls::client_config(roots, None).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client_sock = TcpStream::connect(addr).unwrap();
        let (srv_sock, _) = listener.accept().unwrap();

        let mut cli =
            ClientConnection::new(client_cfg, ServerName::try_from("localhost").unwrap()).unwrap();
        let hs = acceptor.handshake().unwrap();

        let conn = Conn::new(srv_sock.as_raw_fd(), ConnTls::Handshaking(Box::new(hs)));
        let mut conns = vec![Some(conn)];
        let mut pending = VecDeque::new();

        // 1) Client emits ClientHello -> server pumps and queues ServerHello..Finished.
        let mut c2s = Vec::new();
        while cli.wants_write() {
            cli.write_tls(&mut c2s).unwrap();
        }
        conns[0].as_mut().unwrap().rbuf[..c2s.len()].copy_from_slice(&c2s);
        assert!(!pump_handshake(&mut conns, 0, c2s.len(), &mut pending));

        // Simulate OP_SEND in flight for ServerHello..Finished: write those bytes
        // to the TCP socket, leaving `inflight_send == 1` and `sendbuf` occupied
        // until the send CQE arrives.
        let mut srv_flight = Vec::new();
        srv_flight.extend_from_slice(&conns[0].as_ref().unwrap().sendbuf);
        assert!(!srv_flight.is_empty());
        assert_eq!(conns[0].as_ref().unwrap().inflight_send, 1);

        // Client reads ServerHello..Finished, then writes ClientFinished + early
        // encrypted plaintext ("PING\r\n") in a single burst BEFORE server's send CQE!
        let mut rd = &srv_flight[..];
        cli.read_tls(&mut rd).unwrap();
        cli.process_new_packets().unwrap();
        cli.writer().write_all(b"PING\r\n").unwrap();
        c2s.clear();
        while cli.wants_write() {
            cli.write_tls(&mut c2s).unwrap();
        }

        // Server receives ClientFinished + early encrypted "PING\r\n" while
        // `inflight_send == 1` is still active.
        conns[0].as_mut().unwrap().rbuf[..c2s.len()].copy_from_slice(&c2s);
        let can_dispatch_now = pump_handshake(&mut conns, 0, c2s.len(), &mut pending);
        assert!(
            !can_dispatch_now,
            "must NOT dispatch buffered plaintext while ConnTls::Draining awaits OP_SEND"
        );
        {
            let c = conns[0].as_ref().unwrap();
            assert!(matches!(c.tls, ConnTls::Draining(_)));
            assert_eq!(c.acc, b"PING\r\n");
            assert!(
                c.out.is_empty(),
                "no plaintext reply may be queued before into_ktls()"
            );
        }

        // Complete the in-flight OP_SEND (`on_send`): kTLS (or userspace fallback)
        // is activated and `on_send` signals `c.acc` is now ready for dispatch.
        let sent_len = srv_flight.len() as i32;
        conns[0].as_mut().unwrap().inflight_send = 0;
        let ready_to_process = on_send(&mut conns, 0, sent_len, &mut pending);
        assert!(
            ready_to_process,
            "on_send must signal buffered plaintext is ready once Draining transitions"
        );
        if tls::ktls_supported() {
            assert!(matches!(conns[0].as_ref().unwrap().tls, ConnTls::Ktls));
            // Writing a reply on `srv_sock` goes through kTLS encryption and
            // the rustls client decrypts it cleanly.
            (&srv_sock).write_all(b"+PONG\r\n").unwrap();
            (&srv_sock).flush().unwrap();
        } else {
            assert!(matches!(
                conns[0].as_ref().unwrap().tls,
                ConnTls::Userspace(_)
            ));
            let c = conns[0].as_mut().unwrap();
            c.reply_buf().extend_from_slice(b"+PONG\r\n");
            assert!(c.seal_plain_out());
            (&srv_sock).write_all(&c.out).unwrap();
            (&srv_sock).flush().unwrap();
        }

        client_sock
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut decrypted = Vec::new();
        let mut tmp = [0u8; 64];
        while decrypted.len() < 7 {
            cli.read_tls(&mut client_sock).unwrap();
            cli.process_new_packets().unwrap();
            if let Ok(n) = cli.reader().read(&mut tmp) {
                if n > 0 {
                    decrypted.extend_from_slice(&tmp[..n]);
                }
            }
        }
        assert_eq!(&decrypted, b"+PONG\r\n");

        // `srv_sock` owns `fd`, so drop `conns` cleanly without double-closing.
        conns[0].take();
    }

    #[test]
    fn draining_falls_back_to_userspace_tls_when_forced() {
        let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert_pem = ck.cert.pem();
        let key_pem = ck.key_pair.serialize_pem();
        let server_cfg = tls::server_config(
            tls::load_certs(cert_pem.as_bytes()).unwrap(),
            tls::load_private_key(key_pem.as_bytes()).unwrap(),
            None,
        )
        .unwrap();
        let acceptor =
            tls::TlsAcceptor::new(tls::TlsMode::Required, server_cfg).with_force_userspace(true);

        let mut roots = rustls::RootCertStore::empty();
        for c in tls::load_certs(cert_pem.as_bytes()).unwrap() {
            roots.add(c).unwrap();
        }
        let client_cfg = tls::client_config(roots, None).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client_sock = TcpStream::connect(addr).unwrap();
        let (srv_sock, _) = listener.accept().unwrap();

        let mut cli =
            ClientConnection::new(client_cfg, ServerName::try_from("localhost").unwrap()).unwrap();
        let hs = acceptor.handshake().unwrap();

        let conn = Conn::new(srv_sock.as_raw_fd(), ConnTls::Handshaking(Box::new(hs)));
        let mut conns = vec![Some(conn)];
        let mut pending = VecDeque::new();

        let mut c2s = Vec::new();
        while cli.wants_write() {
            cli.write_tls(&mut c2s).unwrap();
        }
        conns[0].as_mut().unwrap().rbuf[..c2s.len()].copy_from_slice(&c2s);
        assert!(!pump_handshake(&mut conns, 0, c2s.len(), &mut pending));

        let srv_flight = conns[0].as_ref().unwrap().sendbuf.clone();
        assert!(!srv_flight.is_empty());
        assert_eq!(conns[0].as_ref().unwrap().inflight_send, 1);

        let mut rd = &srv_flight[..];
        cli.read_tls(&mut rd).unwrap();
        cli.process_new_packets().unwrap();
        cli.writer().write_all(b"PING\r\n").unwrap();
        c2s.clear();
        while cli.wants_write() {
            cli.write_tls(&mut c2s).unwrap();
        }

        conns[0].as_mut().unwrap().rbuf[..c2s.len()].copy_from_slice(&c2s);
        assert!(!pump_handshake(&mut conns, 0, c2s.len(), &mut pending));
        assert!(matches!(
            conns[0].as_ref().unwrap().tls,
            ConnTls::Draining(_)
        ));
        assert_eq!(conns[0].as_ref().unwrap().acc, b"PING\r\n");

        let sent_len = srv_flight.len() as i32;
        conns[0].as_mut().unwrap().inflight_send = 0;
        assert!(on_send(&mut conns, 0, sent_len, &mut pending));
        assert!(matches!(
            conns[0].as_ref().unwrap().tls,
            ConnTls::Userspace(_)
        ));

        // Outbound reply sealed via reply_buf + seal_plain_out reaches the client.
        {
            let c = conns[0].as_mut().unwrap();
            c.acc.clear();
            c.reply_buf().extend_from_slice(b"+PONG\r\n");
            assert!(c.seal_plain_out());
            assert!(c.plain_out.is_empty());
            let mut sent_buf = Vec::new();
            std::mem::swap(&mut sent_buf, &mut c.sendbuf);
            if !sent_buf.is_empty() {
                (&srv_sock).write_all(&sent_buf).unwrap();
            }
            (&srv_sock).write_all(&c.out).unwrap();
            c.out.clear();
            (&srv_sock).flush().unwrap();
        }

        client_sock
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut decrypted = Vec::new();
        let mut tmp = [0u8; 64];
        while decrypted.len() < 7 {
            cli.read_tls(&mut client_sock).unwrap();
            cli.process_new_packets().unwrap();
            if let Ok(n) = cli.reader().read(&mut tmp) {
                if n > 0 {
                    decrypted.extend_from_slice(&tmp[..n]);
                }
            }
        }
        assert_eq!(&decrypted, b"+PONG\r\n");

        // Subsequent inbound encrypted command decrypts through ConnTls::Userspace.
        cli.writer().write_all(b"ECHO hi\r\n").unwrap();
        c2s.clear();
        while cli.wants_write() {
            cli.write_tls(&mut c2s).unwrap();
        }
        conns[0].as_mut().unwrap().rbuf[..c2s.len()].copy_from_slice(&c2s);
        assert!(tls_ingest(&mut conns, 0, c2s.len(), &mut pending, &None));
        assert_eq!(conns[0].as_ref().unwrap().acc, b"ECHO hi\r\n");

        conns[0].take();
    }

    fn framed_dummy_msg() -> Vec<u8> {
        use protocol::fixed::write_i32_le;
        use protocol::frame::{write_message, Frame, UNFRAGMENTED};
        let mut c = vec![0u8; 24];
        write_i32_le(&mut c, 0, 66048);
        write_message(&[Frame {
            flags: UNFRAGMENTED,
            content: c,
        }])
    }

    #[test]
    fn run_ex_exits_cleanly_on_shutdown_with_idle_keepalive_fast_close() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let broker = Arc::new(EventBroker::new((1, 1)));
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicUsize::new(0));

        let b_srv = broker.clone();
        let sf_srv = shutdown_flag.clone();
        let cl_srv = closed.clone();
        let jh = std::thread::spawn(move || {
            run_ex(
                vec![listener],
                ReactorConfig::new(
                    |_msg, _cid, _pc, out| out.extend_from_slice(b"OK"),
                    |_m, _p, _a| (404, "text/plain", "no".into()),
                    |_cmd, _cid, _pc, _out| false,
                    |_cmd, _cid, _pc, _out| false,
                    |_cid, _out| {},
                    move |_cid| {
                        cl_srv.fetch_add(1, Ordering::Relaxed);
                    },
                    || {},
                )
                .with_broker(Some(b_srv))
                .with_shutdown(Some(sf_srv))
                .with_shutdown_drain_ms(5000),
            )
        });

        // Open an idle keepalive Binary connection and complete one request.
        let mut sock = TcpStream::connect(addr).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        sock.write_all(b"CP2").unwrap();
        sock.write_all(&framed_dummy_msg()).unwrap();
        sock.flush().unwrap();
        let mut ack = [0u8; 2];
        sock.read_exact(&mut ack).unwrap();
        assert_eq!(&ack, b"OK");

        // Trigger shutdown while the keepalive client remains connected and idle.
        let start = Instant::now();
        shutdown_flag.store(true, Ordering::Release);
        broker.wake_reactors();

        jh.join().unwrap().unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "idle keepalive connection must not stall shutdown for 5000ms (elapsed {:?})",
            start.elapsed()
        );
        assert_eq!(closed.load(Ordering::Relaxed), 1);

        // Listener must no longer accept new connections and socket should see EOF.
        let mut eof_buf = [0u8; 8];
        assert_eq!(sock.read(&mut eof_buf).unwrap_or(0), 0);
    }

    #[test]
    fn run_ex_drains_inflight_deferred_before_exiting() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let broker = Arc::new(EventBroker::new((1, 1)));
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let inflight = Arc::new(AtomicUsize::new(0));

        let b_srv = broker.clone();
        let b_disp = broker.clone();
        let b_drain = broker.clone();
        let sf_srv = shutdown_flag.clone();
        let inf_srv = inflight.clone();
        let inf_disp = inflight.clone();
        let jh = std::thread::spawn(move || {
            run_ex(
                vec![listener],
                ReactorConfig::new(
                    move |_msg, cid, _pc, _out| {
                        inf_disp.fetch_add(1, Ordering::Relaxed);
                        let b = b_disp.clone();
                        let inf = inf_disp.clone();
                        std::thread::spawn(move || {
                            std::thread::sleep(Duration::from_millis(80));
                            b.enqueue(cid, b"DEFERRED_DONE".to_vec());
                            inf.fetch_sub(1, Ordering::Release);
                        });
                    },
                    |_m, _p, _a| (404, "text/plain", "no".into()),
                    |_cmd, _cid, _pc, _out| false,
                    |_cmd, _cid, _pc, _out| false,
                    move |cid, out| {
                        for ev in b_drain.drain(cid) {
                            out.extend_from_slice(&ev);
                        }
                    },
                    |_cid| {},
                    || {},
                )
                .with_broker(Some(b_srv))
                .with_shutdown(Some(sf_srv))
                .with_inflight_counter(Some(inf_srv))
                .with_shutdown_drain_ms(5000),
            )
        });

        let mut sock = TcpStream::connect(addr).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        sock.write_all(b"CP2").unwrap();
        sock.write_all(&framed_dummy_msg()).unwrap();
        sock.flush().unwrap();

        // Give the reactor a brief moment to accept & start the deferred op, then shut down.
        std::thread::sleep(Duration::from_millis(20));
        shutdown_flag.store(true, Ordering::Release);
        broker.wake_reactors();

        let mut got = Vec::new();
        sock.read_to_end(&mut got).unwrap();
        assert_eq!(&got, b"DEFERRED_DONE");

        jh.join().unwrap().unwrap();
        assert_eq!(inflight.load(Ordering::Acquire), 0);
    }

    #[test]
    fn http_header_parser_validates_content_length_and_transfer_encoding() {
        let ok = parse_http_request_headers(
            b"POST /ui/api/sql HTTP/1.1\r\nHost: localhost\r\ncontent-length: 17\r\nAuthorization: Bearer tok",
        )
        .unwrap();
        assert_eq!(ok.method, "POST");
        assert_eq!(ok.path, "/ui/api/sql");
        assert_eq!(ok.auth.as_deref(), Some("Bearer tok"));
        assert_eq!(ok.content_length, 17);

        // Identical duplicate Content-Length is permitted per RFC 9110.
        let dup_same = parse_http_request_headers(
            b"POST /ui/api/sql HTTP/1.1\r\nContent-Length: 5\r\nContent-Length: 5",
        )
        .unwrap();
        assert_eq!(dup_same.content_length, 5);

        // Conflicting Content-Length -> 400.
        assert_eq!(
            parse_http_request_headers(
                b"POST /ui/api/sql HTTP/1.1\r\nContent-Length: 5\r\nContent-Length: 6",
            )
            .err(),
            Some((400, "Conflicting Content-Length"))
        );

        // Negative or non-numeric Content-Length -> 400.
        assert_eq!(
            parse_http_request_headers(b"POST / HTTP/1.1\r\nContent-Length: -1").err(),
            Some((400, "Invalid Content-Length"))
        );
        assert_eq!(
            parse_http_request_headers(b"POST / HTTP/1.1\r\nContent-Length: abc").err(),
            Some((400, "Invalid Content-Length"))
        );

        // Transfer-Encoding: chunked without Content-Length -> 411.
        assert_eq!(
            parse_http_request_headers(b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked").err(),
            Some((411, "Length Required"))
        );

        // Content-Length > MAX_HTTP_BUF -> 413.
        let huge = format!("POST / HTTP/1.1\r\nContent-Length: {}", MAX_HTTP_BUF + 1);
        assert_eq!(
            parse_http_request_headers(huge.as_bytes()).err(),
            Some((413, "Payload Too Large"))
        );
    }

    #[test]
    fn http_post_body_split_across_reads_and_conn_metrics_tracked() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let broker = Arc::new(EventBroker::new((1, 1)));
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let metrics = Arc::new(crate::metrics::Metrics::new());

        let b_srv = broker.clone();
        let sf_srv = shutdown_flag.clone();
        let m_srv = metrics.clone();
        let jh = std::thread::spawn(move || {
            run_ex(
                vec![listener],
                ReactorConfig::new(
                    |_msg, _cid, _pc, _out| {},
                    |_m, _p, _a| (404, "text/plain", "fallback".into()),
                    |_cmd, _cid, _pc, _out| false,
                    |_cmd, _cid, _pc, _out| false,
                    |_cid, _out| {},
                    |_cid| {},
                    || {},
                )
                .with_broker(Some(b_srv))
                .with_shutdown(Some(sf_srv))
                .with_metrics(Some(m_srv))
                .with_http_body(|method, path, auth, body| {
                    let text = String::from_utf8_lossy(body);
                    (
                        200,
                        "application/json",
                        format!(
                            "{{\"method\":\"{method}\",\"path\":\"{path}\",\"auth\":\"{}\",\"len\":{},\"body\":\"{text}\"}}",
                            auth.unwrap_or("")
                            ,
                            body.len()
                        ),
                    )
                })
                .with_shutdown_drain_ms(500),
            )
        });

        // Send HTTP headers first, then sleep briefly, then send body in two chunks.
        let payload = "{\"sql\":\"SELECT * FROM users\"}";
        let mut sock = TcpStream::connect(addr).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let hdr = format!(
            "POST /ui/api/sql HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer abc\r\nContent-Length: {}\r\n\r\n",
            payload.len()
        );
        sock.write_all(hdr.as_bytes()).unwrap();
        sock.flush().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let mid = payload.len() / 2;
        sock.write_all(&payload.as_bytes()[..mid]).unwrap();
        sock.flush().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        sock.write_all(&payload.as_bytes()[mid..]).unwrap();
        sock.flush().unwrap();

        let mut resp = String::new();
        sock.read_to_string(&mut resp).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp.contains("\"method\":\"POST\""));
        assert!(resp.contains("\"path\":\"/ui/api/sql\""));
        assert!(resp.contains("\"auth\":\"Bearer abc\""));
        assert!(resp.contains(&format!("\"len\":{}", payload.len())));

        // Verify 413 response formatting for oversized Content-Length.
        let mut sock2 = TcpStream::connect(addr).unwrap();
        sock2
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let req413 = format!(
            "POST /ui/api/sql HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            MAX_HTTP_BUF + 10
        );
        sock2.write_all(req413.as_bytes()).unwrap();
        sock2.flush().unwrap();
        let mut resp413 = String::new();
        sock2.read_to_string(&mut resp413).unwrap();
        assert!(resp413.starts_with("HTTP/1.1 413 Payload Too Large\r\n"));

        // Verify 411 response formatting for chunked encoding without Content-Length.
        let mut sock3 = TcpStream::connect(addr).unwrap();
        sock3
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        sock3
            .write_all(b"POST /ui/api/sql HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n")
            .unwrap();
        sock3.flush().unwrap();
        let mut resp411 = String::new();
        sock3.read_to_string(&mut resp411).unwrap();
        assert!(resp411.starts_with("HTTP/1.1 411 Length Required\r\n"));

        // Leave an open incomplete HTTP request to test drain-deadline forced close metrics.
        let mut stuck = TcpStream::connect(addr).unwrap();
        stuck
            .write_all(b"POST /ui/api/sql HTTP/1.1\r\nContent-Length: 100\r\n\r\npart")
            .unwrap();
        stuck.flush().unwrap();
        std::thread::sleep(Duration::from_millis(20));

        shutdown_flag.store(true, Ordering::Release);
        broker.wake_reactors();
        jh.join().unwrap().unwrap();

        let snap = metrics.connections_snapshot();
        assert_eq!(snap.accepted_total, 4);
        assert_eq!(snap.closed_total, 4);
        assert_eq!(snap.active, 0);
    }
}
