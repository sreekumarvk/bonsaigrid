//! io_uring full-mesh member transport.
//!
//! One io_uring loop per member thread. Inbound peer connections are accepted and
//! their frames decoded (data path entirely on io_uring, mirroring the client
//! reactor). Outbound connections are opened lazily with non-blocking
//! `O_NONBLOCK` sockets and `io_uring::opcode::Connect` (with a connect
//! deadline timeout), after which their send/recv runs on io_uring too.
//!
//! The transport is generic over a [`Handler`]: it calls `on_msg` for each decoded
//! inbound message and `on_tick` every ~1 ms (so the owner can drain its SPSC ring
//! and run the ack-timeout sweep). Both push outgoing `(dest_index, Msg)` pairs
//! into an outbox the transport then routes by peer index — establishing the
//! outbound connection on demand. Replies therefore travel on the sender's own
//! outbound connection to the destination, not on the inbound socket.

use crate::wire::{encode, try_decode, DecodeError, Msg, MAX_MEMBER_FRAME_LEN};
use io_uring::{opcode, squeue, types, IoUring};
use security::tls::{Handshake, MemberTls, TlsMode};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsRawFd, RawFd};
use std::rc::Rc;
use std::time::{Duration, Instant};

/// Per-connection transport-security state (mirrors the client reactor).
enum MTls {
    Plain,
    /// Permissive inbound: decide TLS-vs-plaintext from the first byte.
    Detect,
    /// TLS handshake in progress. Once the handshake completes, we keep the
    /// rustls state (so any early peer data still decrypts) and set
    /// `MConn::hs_done`, installing kTLS only once the final plaintext flight
    /// (e.g. the client's Finished) has drained — otherwise the kernel would
    /// re-encrypt that raw record.
    Handshaking(Box<Handshake>),
    Ktls,
    Userspace(Box<Handshake>),
}

/// Shared peer-address table (member index → member-port address). Updated by the
/// handler as it learns members, read by the transport when dialing.
pub type Peers = Rc<RefCell<HashMap<usize, SocketAddr>>>;

const RING_ENTRIES: u32 = 1024;
const ACCEPT_UD: u64 = u64::MAX - 1;
const TIMEOUT_UD: u64 = u64::MAX - 2;
const RECV_BUF: usize = 64 * 1024;
const MAX_MEMBER_FRAME_BUF: usize = MAX_MEMBER_FRAME_LEN + 4;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

const OP_MASK: u64 = 0b111;
const OP_RECV: u64 = 0;
const OP_SEND: u64 = 1;
const OP_CANCEL: u64 = 2;
const OP_CONNECT: u64 = 3;

fn encode_ud(slot: usize, op: u64) -> u64 {
    ((slot as u64) << 3) | (op & OP_MASK)
}

/// Member-thread logic driven by the transport.
pub trait Handler {
    /// An inbound message arrived from member `src`. Push replies to `outbox`.
    fn on_msg(&mut self, src: usize, msg: Msg, outbox: &mut Vec<(usize, Msg)>);
    /// Periodic ~1 ms tick. Push outgoing messages to `outbox`. Return `false` to
    /// stop the transport loop.
    fn on_tick(&mut self, outbox: &mut Vec<(usize, Msg)>) -> bool;
    /// Optional notification called before each `on_tick`, indicating whether
    /// all outbound connections have zero queued/in-flight send or connect bytes.
    fn on_outbound_idle(&mut self, _idle: bool) {}
    /// Optional hook: return `true` if `Transport::run` should drain remaining
    /// outbound buffers before closing sockets when `on_tick` returns `false`.
    fn wants_flush(&self) -> bool {
        false
    }
}

struct MConn {
    fd: RawFd,
    peer: Option<usize>,
    remote_addr: Option<SocketAddr>,
    is_outbound: bool,
    rbuf: Box<[u8]>,
    acc: Vec<u8>,
    /// Pending bytes to send (appended to freely).
    out: Vec<u8>,
    /// Bytes currently being sent. A separate buffer so appends to `out` can't
    /// reallocate the memory an in-flight io_uring Send still references.
    sendbuf: Vec<u8>,
    inflight_recv: u32,
    inflight_send: u32,
    inflight_connect: u32,
    closing: bool,
    cancel_submitted: bool,
    connect_addr: Option<Box<(libc::sockaddr_storage, libc::socklen_t)>>,
    connect_deadline: Option<Instant>,
    tls: MTls,
    /// Application bytes queued while the TLS handshake (or async connect) is in
    /// progress; flushed to `out` (and thereafter kernel-encrypted) once ready.
    app_out: Vec<u8>,
    /// Handshake finished but kTLS not yet installed (waiting for the final
    /// handshake flight to drain).
    hs_done: bool,
}

impl MConn {
    fn new(fd: RawFd, tls: MTls, is_outbound: bool) -> MConn {
        MConn {
            fd,
            peer: None,
            remote_addr: None,
            is_outbound,
            rbuf: vec![0u8; RECV_BUF].into_boxed_slice(),
            acc: Vec::with_capacity(4096),
            out: Vec::with_capacity(4096),
            sendbuf: Vec::with_capacity(4096),
            inflight_recv: 0,
            inflight_send: 0,
            inflight_connect: 0,
            closing: false,
            cancel_submitted: false,
            connect_addr: None,
            connect_deadline: None,
            tls,
            app_out: Vec::new(),
            hs_done: false,
        }
    }

    fn has_inflight(&self) -> bool {
        self.inflight_recv > 0 || self.inflight_send > 0 || self.inflight_connect > 0
    }

    /// Queue application bytes, honoring TLS state: sent directly when plaintext
    /// or kTLS-active, encrypted via `hs.encrypt` under userspace TLS, or held
    /// in `app_out` while the handshake/connect is in flight. Returns `false` if
    /// userspace encryption failed (connection marked `closing`).
    fn queue_app(&mut self, bytes: &[u8]) -> bool {
        match self.tls {
            MTls::Plain | MTls::Ktls => {
                self.out.extend_from_slice(bytes);
                true
            }
            MTls::Userspace(ref mut hs) => {
                if hs.encrypt(bytes, &mut self.out).is_err() {
                    self.closing = true;
                    false
                } else {
                    true
                }
            }
            MTls::Detect | MTls::Handshaking(_) => {
                self.app_out.extend_from_slice(bytes);
                true
            }
        }
    }
}

pub struct Transport {
    self_index: Rc<Cell<usize>>,
    peers: Peers,
    listener: TcpListener,
    member_tls: Option<MemberTls>,
}

impl Transport {
    /// Bind this member's inbound listener on `ports[self_index]`; seed the peer
    /// table from `ports` using `BONSAI_BIND_HOST` (default `"127.0.0.1"`).
    pub fn bind(self_index: usize, ports: &[i32]) -> io::Result<Transport> {
        Self::bind_with_host(self_index, None, ports)
    }

    /// Bind this member's inbound listener using `bind_host` (or `BONSAI_BIND_HOST`
    /// when `None`, defaulting to `"127.0.0.1"` when unset/empty).
    pub fn bind_with_host(
        self_index: usize,
        bind_host: Option<&str>,
        ports: &[i32],
    ) -> io::Result<Transport> {
        let host = bind_host
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                std::env::var("BONSAI_BIND_HOST")
                    .ok()
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_else(|| "127.0.0.1".to_string());
        let port = ports.get(self_index).copied().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "self_index out of bounds")
        })?;
        let bind_addr: SocketAddr = format!("{host}:{port}")
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let listener = TcpListener::bind(bind_addr)?;
        let is_wildcard = bind_addr.ip().is_unspecified();
        let connect_ip: std::net::IpAddr = if is_wildcard {
            if bind_addr.is_ipv6() {
                std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)
            } else {
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
            }
        } else {
            bind_addr.ip()
        };
        let mut map = HashMap::new();
        for (i, p) in ports.iter().enumerate() {
            if is_wildcard && i != self_index {
                continue;
            }
            if let Ok(port_u16) = u16::try_from(*p) {
                map.insert(i, SocketAddr::new(connect_ip, port_u16));
            }
        }
        Ok(Transport {
            self_index: Rc::new(Cell::new(self_index)),
            peers: Rc::new(RefCell::new(map)),
            listener,
            member_tls: None,
        })
    }

    /// Enable mutual TLS on the member mesh (both inbound and outbound).
    pub fn with_tls(mut self, tls: Option<MemberTls>) -> Transport {
        self.member_tls = tls;
        self
    }

    /// Handle to the shared peer table so the handler can register new members'
    /// addresses (e.g. after a runtime join).
    pub fn peers(&self) -> Peers {
        self.peers.clone()
    }

    /// Handle to the dynamic self index so the handler can update it if this
    /// member's index changes on dynamic join.
    pub fn self_index_handle(&self) -> Rc<Cell<usize>> {
        self.self_index.clone()
    }

    /// Run the loop, driving `handler`. Returns when `on_tick` returns `false`.
    pub fn run(self, mut handler: impl Handler) -> io::Result<()> {
        let Transport {
            self_index,
            peers,
            listener,
            member_tls,
        } = self;
        let lfd = listener.as_raw_fd();
        let mut conns: Vec<Option<MConn>> = Vec::new();
        let mut free: Vec<usize> = Vec::new();
        let mut outbound: HashMap<usize, usize> = HashMap::new(); // peer index -> conn slot
        let mut pending: VecDeque<squeue::Entry> = VecDeque::new();
        let mut outbox: Vec<(usize, Msg)> = Vec::new();
        let mut ring = IoUring::new(RING_ENTRIES)?;
        let mut last_self_index = self_index.get();

        pending.push_back(
            opcode::AcceptMulti::new(types::Fd(lfd))
                .flags(libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC)
                .build()
                .user_data(ACCEPT_UD),
        );
        let tick = types::Timespec::new().sec(0).nsec(1_000_000); // 1 ms
        pending.push_back(opcode::Timeout::new(&tick).build().user_data(TIMEOUT_UD));

        loop {
            flush(&mut ring, &mut pending)?;
            submit_and_wait_retry(&mut ring, 1)?;
            let cqes: Vec<(u64, i32, u32)> = ring
                .completion()
                .map(|c| (c.user_data(), c.result(), c.flags()))
                .collect();

            let mut do_tick = false;
            for (ud, res, flags) in cqes {
                if ud == TIMEOUT_UD {
                    do_tick = true;
                    pending.push_back(opcode::Timeout::new(&tick).build().user_data(TIMEOUT_UD));
                    continue;
                }
                if ud == ACCEPT_UD {
                    if !io_uring::cqueue::more(flags) {
                        pending.push_back(
                            opcode::AcceptMulti::new(types::Fd(lfd))
                                .flags(libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC)
                                .build()
                                .user_data(ACCEPT_UD),
                        );
                    }
                    if res >= 0 {
                        let fd = res as RawFd;
                        match inbound_tls(&member_tls) {
                            Ok(tls) => {
                                let slot = alloc(&mut conns, &mut free, fd, tls, false);
                                arm_recv(&mut conns, slot, &mut pending);
                            }
                            Err(_) => {
                                // Fail closed: never fall back to plaintext on TLS setup error.
                                unsafe { libc::close(fd) };
                            }
                        }
                    }
                    continue;
                }

                let slot = (ud >> 3) as usize;
                let op = ud & OP_MASK;
                if conns.get(slot).and_then(|c| c.as_ref()).is_none() {
                    continue;
                }

                match op {
                    OP_CANCEL => {
                        maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                    }
                    OP_CONNECT => {
                        {
                            let c = conns[slot].as_mut().unwrap();
                            c.inflight_connect = c.inflight_connect.saturating_sub(1);
                            c.connect_deadline = None;
                            c.connect_addr = None;
                        }
                        if conns[slot].as_ref().unwrap().closing {
                            maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                            continue;
                        }
                        if res < 0 {
                            start_close(&mut conns, slot, &mut pending);
                            maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                        } else {
                            arm_recv(&mut conns, slot, &mut pending);
                            arm_send(&mut conns, slot, &mut pending);
                        }
                    }
                    OP_SEND => {
                        {
                            let c = conns[slot].as_mut().unwrap();
                            c.inflight_send = c.inflight_send.saturating_sub(1);
                        }
                        if conns[slot].as_ref().unwrap().closing {
                            maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                            continue;
                        }
                        on_send(&mut conns, slot, res, &mut pending);
                        maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                    }
                    OP_RECV => {
                        {
                            let c = conns[slot].as_mut().unwrap();
                            c.inflight_recv = c.inflight_recv.saturating_sub(1);
                        }
                        if conns[slot].as_ref().unwrap().closing {
                            maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                            continue;
                        }
                        on_recv(
                            &mut conns,
                            slot,
                            res,
                            &mut handler,
                            &mut outbox,
                            &mut pending,
                            &member_tls,
                        );
                        deliver(
                            &mut outbox,
                            MeshCtx {
                                conns: &mut conns,
                                free: &mut free,
                                outbound: &mut outbound,
                                self_index: self_index.get(),
                                peers: &peers,
                                pending: &mut pending,
                                member_tls: &member_tls,
                            },
                        );
                        maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                    }
                    _ => {}
                }
            }

            if do_tick {
                let now = Instant::now();
                for slot in 0..conns.len() {
                    let timed_out = conns[slot].as_ref().is_some_and(|c| {
                        !c.closing
                            && c.inflight_connect > 0
                            && c.connect_deadline.is_some_and(|d| now >= d)
                    });
                    if timed_out {
                        start_close(&mut conns, slot, &mut pending);
                        maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                    }
                }

                let cur_idx = self_index.get();
                if cur_idx != last_self_index {
                    last_self_index = cur_idx;
                    let hello = encode(&Msg::Hello {
                        index: cur_idx as u32,
                    });
                    let out_slots: Vec<usize> = outbound.values().copied().collect();
                    for slot in out_slots {
                        let queued = if let Some(c) = conns.get_mut(slot).and_then(|c| c.as_mut()) {
                            if !c.closing {
                                Some(c.queue_app(&hello))
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        match queued {
                            Some(true) => arm_send(&mut conns, slot, &mut pending),
                            Some(false) => {
                                start_close(&mut conns, slot, &mut pending);
                                maybe_reap(&mut conns, &mut free, &mut outbound, slot);
                            }
                            None => {}
                        }
                    }
                }

                let outbound_idle = pending.is_empty()
                    && outbound.values().all(|&slot| {
                        conns.get(slot).and_then(|c| c.as_ref()).is_none_or(|c| {
                            c.closing
                                || (c.inflight_connect == 0
                                    && c.inflight_send == 0
                                    && c.out.is_empty()
                                    && c.sendbuf.is_empty()
                                    && c.app_out.is_empty())
                        })
                    });
                handler.on_outbound_idle(outbound_idle);

                let cont = handler.on_tick(&mut outbox);
                deliver(
                    &mut outbox,
                    MeshCtx {
                        conns: &mut conns,
                        free: &mut free,
                        outbound: &mut outbound,
                        self_index: last_self_index,
                        peers: &peers,
                        pending: &mut pending,
                        member_tls: &member_tls,
                    },
                );
                if !cont {
                    if handler.wants_flush() {
                        drain_outbound(
                            &mut ring,
                            &mut pending,
                            &mut conns,
                            &mut free,
                            &mut outbound,
                            &member_tls,
                            Duration::from_millis(200),
                        );
                    }
                    drop(ring);
                    for c in conns.into_iter().flatten() {
                        unsafe { libc::close(c.fd) };
                    }
                    return Ok(());
                }
            }
        }
    }
}

const DRAIN_TIMEOUT_UD: u64 = u64::MAX - 3;

fn outbound_has_pending(
    conns: &[Option<MConn>],
    outbound: &HashMap<usize, usize>,
    pending: &VecDeque<squeue::Entry>,
) -> bool {
    if !pending.is_empty() {
        return true;
    }
    outbound.values().any(|&slot| {
        conns.get(slot).and_then(|c| c.as_ref()).is_some_and(|c| {
            !c.closing
                && (c.inflight_connect > 0
                    || c.inflight_send > 0
                    || !c.out.is_empty()
                    || !c.sendbuf.is_empty()
                    || !c.app_out.is_empty())
        })
    })
}

fn drain_outbound(
    ring: &mut IoUring,
    pending: &mut VecDeque<squeue::Entry>,
    conns: &mut [Option<MConn>],
    free: &mut Vec<usize>,
    outbound: &mut HashMap<usize, usize>,
    member_tls: &Option<MemberTls>,
    max_wait: Duration,
) {
    let deadline = Instant::now() + max_wait;
    let step_ts = types::Timespec::new().sec(0).nsec(5_000_000);
    while outbound_has_pending(conns, outbound, pending) {
        if Instant::now() >= deadline {
            break;
        }
        pending.push_back(
            opcode::Timeout::new(&step_ts)
                .build()
                .user_data(DRAIN_TIMEOUT_UD),
        );
        if flush(ring, pending).is_err() {
            break;
        }
        if submit_and_wait_until(ring, 1, deadline).is_err() {
            break;
        }
        let cqes: Vec<(u64, i32, u32)> = ring
            .completion()
            .map(|c| (c.user_data(), c.result(), c.flags()))
            .collect();
        for (ud, res, _flags) in cqes {
            if ud == ACCEPT_UD || ud == TIMEOUT_UD || ud == DRAIN_TIMEOUT_UD {
                continue;
            }
            let slot = (ud >> 3) as usize;
            let op = ud & OP_MASK;
            if conns.get(slot).and_then(|c| c.as_ref()).is_none() {
                continue;
            }
            match op {
                OP_CANCEL => maybe_reap(conns, free, outbound, slot),
                OP_CONNECT => {
                    {
                        let c = conns[slot].as_mut().unwrap();
                        c.inflight_connect = c.inflight_connect.saturating_sub(1);
                        c.connect_deadline = None;
                        c.connect_addr = None;
                    }
                    if conns[slot].as_ref().unwrap().closing {
                        maybe_reap(conns, free, outbound, slot);
                        continue;
                    }
                    if res < 0 {
                        start_close(conns, slot, pending);
                        maybe_reap(conns, free, outbound, slot);
                    } else {
                        arm_recv(conns, slot, pending);
                        arm_send(conns, slot, pending);
                    }
                }
                OP_SEND => {
                    {
                        let c = conns[slot].as_mut().unwrap();
                        c.inflight_send = c.inflight_send.saturating_sub(1);
                    }
                    if conns[slot].as_ref().unwrap().closing {
                        maybe_reap(conns, free, outbound, slot);
                        continue;
                    }
                    on_send(conns, slot, res, pending);
                    maybe_reap(conns, free, outbound, slot);
                }
                OP_RECV => {
                    {
                        let c = conns[slot].as_mut().unwrap();
                        c.inflight_recv = c.inflight_recv.saturating_sub(1);
                    }
                    if conns[slot].as_ref().unwrap().closing {
                        maybe_reap(conns, free, outbound, slot);
                        continue;
                    }
                    if res <= 0 {
                        start_close(conns, slot, pending);
                        maybe_reap(conns, free, outbound, slot);
                    } else {
                        let _ = mtls_ingest(conns, slot, res as usize, pending, member_tls);
                        if conns[slot].as_ref().is_some_and(|c| !c.closing) {
                            arm_recv(conns, slot, pending);
                        }
                        maybe_reap(conns, free, outbound, slot);
                    }
                }
                _ => {}
            }
        }
        let now = Instant::now();
        for slot in 0..conns.len() {
            let timed_out = conns[slot].as_ref().is_some_and(|c| {
                !c.closing && c.inflight_connect > 0 && c.connect_deadline.is_some_and(|d| now >= d)
            });
            if timed_out {
                start_close(conns, slot, pending);
                maybe_reap(conns, free, outbound, slot);
            }
        }
    }
}

fn alloc(
    conns: &mut Vec<Option<MConn>>,
    free: &mut Vec<usize>,
    fd: RawFd,
    tls: MTls,
    is_outbound: bool,
) -> usize {
    match free.pop() {
        Some(i) => {
            conns[i] = Some(MConn::new(fd, tls, is_outbound));
            i
        }
        None => {
            conns.push(Some(MConn::new(fd, tls, is_outbound)));
            conns.len() - 1
        }
    }
}

fn start_close(conns: &mut [Option<MConn>], slot: usize, pending: &mut VecDeque<squeue::Entry>) {
    let Some(c) = conns.get_mut(slot).and_then(|c| c.as_mut()) else {
        return;
    };
    c.closing = true;
    if c.has_inflight() && !c.cancel_submitted {
        c.cancel_submitted = true;
        let cancel_ud = encode_ud(slot, OP_CANCEL);
        if c.inflight_recv > 0 {
            pending.push_back(
                opcode::AsyncCancel::new(encode_ud(slot, OP_RECV))
                    .build()
                    .user_data(cancel_ud),
            );
        }
        if c.inflight_send > 0 {
            pending.push_back(
                opcode::AsyncCancel::new(encode_ud(slot, OP_SEND))
                    .build()
                    .user_data(cancel_ud),
            );
        }
        if c.inflight_connect > 0 {
            pending.push_back(
                opcode::AsyncCancel::new(encode_ud(slot, OP_CONNECT))
                    .build()
                    .user_data(cancel_ud),
            );
        }
    }
}

fn maybe_reap(
    conns: &mut [Option<MConn>],
    free: &mut Vec<usize>,
    outbound: &mut HashMap<usize, usize>,
    slot: usize,
) {
    let ready = conns
        .get(slot)
        .and_then(|c| c.as_ref())
        .is_some_and(|c| c.closing && !c.has_inflight());
    if ready {
        if let Some(c) = conns[slot].take() {
            unsafe { libc::close(c.fd) };
            if c.is_outbound {
                if let Some(p) = c.peer {
                    if outbound.get(&p) == Some(&slot) {
                        outbound.remove(&p);
                    }
                }
            }
            free.push(slot);
        }
    }
}

/// TLS state for a newly-accepted inbound peer connection (we are the server).
/// Never falls back to plaintext under `TlsMode::Required`.
fn inbound_tls(t: &Option<MemberTls>) -> io::Result<MTls> {
    match t {
        None => Ok(MTls::Plain),
        Some(m) => match m.mode() {
            TlsMode::Disabled => Ok(MTls::Plain),
            TlsMode::Permissive => Ok(MTls::Detect),
            TlsMode::Required => m.accept().map(|hs| MTls::Handshaking(Box::new(hs))),
        },
    }
}

/// TLS state for a newly-dialed outbound peer connection (we are the client).
/// Never falls back to plaintext under `TlsMode::Permissive` or `Required`.
fn outbound_tls(t: &Option<MemberTls>) -> io::Result<MTls> {
    match t {
        None => Ok(MTls::Plain),
        Some(m) => match m.mode() {
            TlsMode::Disabled => Ok(MTls::Plain),
            TlsMode::Permissive | TlsMode::Required => {
                m.dial().map(|hs| MTls::Handshaking(Box::new(hs)))
            }
        },
    }
}

fn submit_and_wait_retry(ring: &mut IoUring, want: usize) -> io::Result<()> {
    loop {
        match ring.submit_and_wait(want) {
            Ok(_) => return Ok(()),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
}

fn submit_and_wait_until(ring: &mut IoUring, want: usize, deadline: Instant) -> io::Result<()> {
    loop {
        match ring.submit_and_wait(want) {
            Ok(_) => return Ok(()),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                if Instant::now() >= deadline {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        }
    }
}

fn flush(ring: &mut IoUring, pending: &mut VecDeque<squeue::Entry>) -> io::Result<()> {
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
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if err.raw_os_error() == Some(libc::EBUSY) {
                    // Completion queue is full; drain CQEs first and retry next loop.
                    break;
                }
                return Err(err);
            }
        }
    }
    Ok(())
}

fn arm_recv(conns: &mut [Option<MConn>], slot: usize, pending: &mut VecDeque<squeue::Entry>) {
    let Some(c) = conns.get_mut(slot).and_then(|c| c.as_mut()) else {
        return;
    };
    if c.closing || c.inflight_recv > 0 || c.inflight_connect > 0 {
        return;
    }
    c.inflight_recv += 1;
    pending.push_back(
        opcode::Recv::new(types::Fd(c.fd), c.rbuf.as_mut_ptr(), c.rbuf.len() as u32)
            .build()
            .user_data(encode_ud(slot, OP_RECV)),
    );
}

fn arm_send(conns: &mut [Option<MConn>], slot: usize, pending: &mut VecDeque<squeue::Entry>) {
    let Some(c) = conns.get_mut(slot).and_then(|c| c.as_mut()) else {
        return;
    };
    if c.closing || c.inflight_send > 0 || c.inflight_connect > 0 {
        return;
    }
    if c.sendbuf.is_empty() {
        if c.out.is_empty() {
            return;
        }
        // Move queued bytes into the stable send buffer; `out` keeps taking
        // appends without disturbing the in-flight send's memory.
        std::mem::swap(&mut c.sendbuf, &mut c.out);
    }
    c.inflight_send += 1;
    pending.push_back(
        opcode::Send::new(types::Fd(c.fd), c.sendbuf.as_ptr(), c.sendbuf.len() as u32)
            .build()
            .user_data(encode_ud(slot, OP_SEND)),
    );
}

fn on_send(
    conns: &mut [Option<MConn>],
    slot: usize,
    res: i32,
    pending: &mut VecDeque<squeue::Entry>,
) {
    if res < 0 {
        start_close(conns, slot, pending);
        return;
    }
    {
        let c = conns[slot].as_mut().unwrap();
        let n = (res as usize).min(c.sendbuf.len());
        c.sendbuf.drain(0..n); // consume the acknowledged prefix (handles partial sends)
    }
    // If a completed handshake's final flight has now fully drained, install kTLS.
    if !maybe_install_ktls(conns[slot].as_mut().unwrap()) {
        start_close(conns, slot, pending);
        return;
    }
    arm_send(conns, slot, pending); // finish sendbuf, then swap in any newly-queued `out`
}

/// If the handshake is complete and its final plaintext flight has fully
/// drained, attempt non-destructive kTLS handoff via `try_into_ktls`.
/// - `Ok(None)` => kTLS active (`MTls::Ktls`), release `app_out` to `c.out`.
/// - `Ok(Some(hs))` => userspace TLS fallback (`MTls::Userspace`), encrypt `app_out` into `c.out`.
/// - `Err(_)` / encrypt failure => mark `c.closing = true` and return `false`.
fn maybe_install_ktls(c: &mut MConn) -> bool {
    if !c.hs_done {
        return true;
    }
    if !(c.sendbuf.is_empty() && c.out.is_empty() && c.inflight_send == 0) {
        return true; // final handshake flight still in flight
    }
    if let MTls::Handshaking(hs) = std::mem::replace(&mut c.tls, MTls::Plain) {
        match hs.try_into_ktls(c.fd) {
            Ok(None) => {
                c.tls = MTls::Ktls;
                let app = std::mem::take(&mut c.app_out);
                c.out.extend_from_slice(&app);
                true
            }
            Ok(Some(mut hs)) => {
                let app = std::mem::take(&mut c.app_out);
                if hs.encrypt(&app, &mut c.out).is_err() {
                    c.closing = true;
                    false
                } else {
                    c.tls = MTls::Userspace(Box::new(hs));
                    true
                }
            }
            Err(_) => {
                c.closing = true;
                false
            }
        }
    } else {
        true
    }
}

fn on_recv(
    conns: &mut [Option<MConn>],
    slot: usize,
    res: i32,
    handler: &mut impl Handler,
    outbox: &mut Vec<(usize, Msg)>,
    pending: &mut VecDeque<squeue::Entry>,
    member_tls: &Option<MemberTls>,
) {
    if res <= 0 {
        start_close(conns, slot, pending);
        return;
    }
    // Turn this recv into plaintext in `acc`, driving the TLS handshake when
    // needed. If still mid-handshake, just wait for more.
    if !mtls_ingest(conns, slot, res as usize, pending, member_tls) {
        if conns[slot].as_ref().is_some_and(|c| !c.closing) {
            arm_recv(conns, slot, pending);
        }
        return;
    }
    loop {
        let c = conns[slot].as_mut().unwrap();
        match try_decode(&c.acc) {
            Ok((msg, n)) => {
                c.acc.drain(0..n);
                match msg {
                    Msg::Hello { index } => c.peer = Some(index as usize),
                    other => {
                        let src = c.peer.unwrap_or(usize::MAX);
                        handler.on_msg(src, other, outbox);
                    }
                }
            }
            Err(DecodeError::Incomplete) => {
                if c.acc.len() > MAX_MEMBER_FRAME_BUF {
                    start_close(conns, slot, pending);
                    return;
                }
                break;
            }
            Err(DecodeError::Malformed(_)) => {
                start_close(conns, slot, pending);
                return;
            }
        }
    }
    arm_recv(conns, slot, pending);
}

/// Convert a recv into plaintext in `acc`, advancing the TLS handshake as
/// needed. Returns `true` if there is plaintext to decode, `false` mid-handshake
/// or on error/close.
fn mtls_ingest(
    conns: &mut [Option<MConn>],
    slot: usize,
    n: usize,
    pending: &mut VecDeque<squeue::Entry>,
    member_tls: &Option<MemberTls>,
) -> bool {
    let mut start_hs = false;
    {
        let c = conns[slot].as_mut().unwrap();
        match c.tls {
            MTls::Plain | MTls::Ktls => {
                if c.acc.len().saturating_add(n) > MAX_MEMBER_FRAME_BUF {
                    start_close(conns, slot, pending);
                    return false;
                }
                c.acc.extend_from_slice(&c.rbuf[..n]);
                return true;
            }
            MTls::Detect => {
                if n > 0 && c.rbuf[0] == 0x16 {
                    start_hs = true;
                } else {
                    if c.acc.len().saturating_add(n) > MAX_MEMBER_FRAME_BUF {
                        start_close(conns, slot, pending);
                        return false;
                    }
                    c.tls = MTls::Plain;
                    c.acc.extend_from_slice(&c.rbuf[..n]);
                    return true;
                }
            }
            MTls::Handshaking(_) | MTls::Userspace(_) => {}
        }
    }
    if start_hs {
        match member_tls.as_ref().and_then(|m| m.accept().ok()) {
            Some(hs) => conns[slot].as_mut().unwrap().tls = MTls::Handshaking(Box::new(hs)),
            None => {
                start_close(conns, slot, pending);
                return false;
            }
        }
    }
    mtls_pump(conns, slot, n, pending)
}

/// Drive the in-progress handshake (or userspace TLS data path) with a recv.
/// Installs kTLS or transitions to userspace TLS at a record boundary. Returns
/// `true` if application plaintext was produced.
fn mtls_pump(
    conns: &mut [Option<MConn>],
    slot: usize,
    n: usize,
    pending: &mut VecDeque<squeue::Entry>,
) -> bool {
    let mut close_now = false;
    let mut peer_closed = false;
    {
        let c = conns[slot].as_mut().unwrap();
        let (mut hs, in_userspace) = match std::mem::replace(&mut c.tls, MTls::Plain) {
            MTls::Handshaking(hs) => (hs, false),
            MTls::Userspace(hs) => (hs, true),
            other => {
                c.tls = other;
                return true;
            }
        };
        let (mut send, mut plain) = (Vec::new(), Vec::new());
        match hs.pump(&c.rbuf[..n], &mut send, &mut plain) {
            Ok(ready) => {
                if c.acc.len().saturating_add(plain.len()) > MAX_MEMBER_FRAME_BUF {
                    close_now = true;
                } else {
                    if !send.is_empty() {
                        c.out.extend_from_slice(&send);
                    }
                    if !plain.is_empty() {
                        c.acc.extend_from_slice(&plain);
                    }
                    peer_closed = hs.peer_closed();
                    if in_userspace {
                        c.tls = MTls::Userspace(hs);
                    } else {
                        // Keep the rustls state either way; on completion set `hs_done`
                        // and attempt kTLS / userspace fallback once the final flight
                        // has drained (below / in on_send).
                        c.hs_done = c.hs_done || ready;
                        c.tls = MTls::Handshaking(hs);
                        if !maybe_install_ktls(c) {
                            close_now = true;
                        }
                    }
                }
            }
            Err(_) => close_now = true,
        }
    }
    if close_now {
        start_close(conns, slot, pending);
        return false;
    }
    arm_send(conns, slot, pending);
    let has_acc = conns[slot]
        .as_ref()
        .is_some_and(|c| !c.closing && !c.acc.is_empty());
    if peer_closed
        && !has_acc
        && conns[slot]
            .as_ref()
            .is_some_and(|c| c.out.is_empty() && c.sendbuf.is_empty() && c.inflight_send == 0)
    {
        start_close(conns, slot, pending);
        return false;
    }
    has_acc
}

struct MeshCtx<'a> {
    conns: &'a mut Vec<Option<MConn>>,
    free: &'a mut Vec<usize>,
    outbound: &'a mut HashMap<usize, usize>,
    self_index: usize,
    peers: &'a Peers,
    pending: &'a mut VecDeque<squeue::Entry>,
    member_tls: &'a Option<MemberTls>,
}

/// Route every queued `(dest, msg)` to the destination's outbound connection,
/// opening it if needed, then arm sends.
fn deliver(outbox: &mut Vec<(usize, Msg)>, mut ctx: MeshCtx<'_>) {
    for (dest, msg) in outbox.drain(..) {
        let Some(slot) = ensure_outbound(dest, &mut ctx) else {
            continue; // peer not reachable yet; ack-timeout / retry will cover it
        };
        let bytes = encode(&msg);
        // Held behind the handshake/connect if still negotiating; else sent now.
        if ctx.conns[slot].as_mut().unwrap().queue_app(&bytes) {
            arm_send(ctx.conns, slot, ctx.pending);
        } else {
            start_close(ctx.conns, slot, ctx.pending);
            maybe_reap(ctx.conns, ctx.free, ctx.outbound, slot);
        }
    }
}

fn sockaddr_from_std(addr: SocketAddr) -> (libc::sockaddr_storage, libc::socklen_t) {
    unsafe {
        let mut storage: libc::sockaddr_storage = std::mem::zeroed();
        match addr {
            SocketAddr::V4(v4) => {
                let sin = libc::sockaddr_in {
                    sin_family: libc::AF_INET as libc::sa_family_t,
                    sin_port: v4.port().to_be(),
                    sin_addr: libc::in_addr {
                        s_addr: u32::from_ne_bytes(v4.ip().octets()),
                    },
                    sin_zero: [0; 8],
                };
                std::ptr::write(&mut storage as *mut _ as *mut libc::sockaddr_in, sin);
                (
                    storage,
                    std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                )
            }
            SocketAddr::V6(v6) => {
                let sin6 = libc::sockaddr_in6 {
                    sin6_family: libc::AF_INET6 as libc::sa_family_t,
                    sin6_port: v6.port().to_be(),
                    sin6_flowinfo: v6.flowinfo(),
                    sin6_addr: libc::in6_addr {
                        s6_addr: v6.ip().octets(),
                    },
                    sin6_scope_id: v6.scope_id(),
                };
                std::ptr::write(&mut storage as *mut _ as *mut libc::sockaddr_in6, sin6);
                (
                    storage,
                    std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
                )
            }
        }
    }
}

fn ensure_outbound(dest: usize, ctx: &mut MeshCtx<'_>) -> Option<usize> {
    let addr = *ctx.peers.borrow().get(&dest)?;
    if let Some(&slot) = ctx.outbound.get(&dest) {
        let reuse = ctx
            .conns
            .get(slot)
            .and_then(|c| c.as_ref())
            .is_some_and(|c| !c.closing && c.remote_addr == Some(addr));
        if reuse {
            return Some(slot);
        }
        start_close(ctx.conns, slot, ctx.pending);
        maybe_reap(ctx.conns, ctx.free, ctx.outbound, slot);
        ctx.outbound.remove(&dest);
    }
    let tls = outbound_tls(ctx.member_tls).ok()?;
    let domain = if addr.is_ipv4() {
        libc::AF_INET
    } else {
        libc::AF_INET6
    };
    let fd = unsafe {
        libc::socket(
            domain,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    };
    if fd < 0 {
        return None;
    }
    let nodelay: libc::c_int = 1;
    unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            &nodelay as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
    let mut boxed_addr = Box::new(sockaddr_from_std(addr));
    let addr_ptr = (&mut boxed_addr.0 as *mut libc::sockaddr_storage).cast::<libc::sockaddr>();
    let addr_len = boxed_addr.1;

    let slot = alloc(ctx.conns, ctx.free, fd, tls, true);
    {
        let c = ctx.conns[slot].as_mut().unwrap();
        c.peer = Some(dest);
        c.remote_addr = Some(addr);
        c.connect_addr = Some(boxed_addr);
        c.inflight_connect = 1;
        c.connect_deadline = Some(Instant::now() + CONNECT_TIMEOUT);

        // For a TLS dial, queue ClientHello now (emitted once OP_CONNECT completes).
        if let MTls::Handshaking(_) = c.tls {
            if let MTls::Handshaking(mut hs) = std::mem::replace(&mut c.tls, MTls::Plain) {
                let (mut send, mut plain) = (Vec::new(), Vec::new());
                if hs.pump(&[], &mut send, &mut plain).is_err() {
                    c.closing = true;
                } else {
                    c.out.extend_from_slice(&send);
                    c.tls = MTls::Handshaking(hs);
                }
            }
        }
        if c.closing {
            c.inflight_connect = 0;
            c.connect_addr = None;
            c.connect_deadline = None;
            maybe_reap(ctx.conns, ctx.free, ctx.outbound, slot);
            return None;
        }
        // Identify ourselves; held until connect completes and kTLS/userspace TLS is active.
        let hello = encode(&Msg::Hello {
            index: ctx.self_index as u32,
        });
        if !c.queue_app(&hello) {
            c.inflight_connect = 0;
            c.connect_addr = None;
            c.connect_deadline = None;
            maybe_reap(ctx.conns, ctx.free, ctx.outbound, slot);
            return None;
        }
    }
    ctx.outbound.insert(dest, slot);
    ctx.pending.push_back(
        opcode::Connect::new(types::Fd(fd), addr_ptr, addr_len)
            .build()
            .user_data(encode_ud(slot, OP_CONNECT)),
    );
    Some(slot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::TcpStream;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;

    struct DummyHandler {
        ticks: Arc<AtomicUsize>,
        msgs: Arc<AtomicUsize>,
        stop: Arc<AtomicBool>,
    }
    impl Handler for DummyHandler {
        fn on_msg(&mut self, _src: usize, _msg: Msg, _outbox: &mut Vec<(usize, Msg)>) {
            self.msgs.fetch_add(1, SeqCst);
        }
        fn on_tick(&mut self, _outbox: &mut Vec<(usize, Msg)>) -> bool {
            self.ticks.fetch_add(1, SeqCst);
            !self.stop.load(SeqCst)
        }
    }

    fn test_member_tls(mode: TlsMode) -> MemberTls {
        let ck = rcgen::generate_simple_self_signed(vec![security::tls::MEMBER_SERVER_NAME.into()])
            .unwrap();
        MemberTls::new(
            mode,
            security::tls::load_certs(ck.cert.pem().as_bytes()).unwrap(),
            security::tls::load_private_key(ck.key_pair.serialize_pem().as_bytes()).unwrap(),
            security::tls::load_ca(ck.cert.pem().as_bytes()).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn tls_required_rejects_plaintext_peer_fail_closed() {
        let ports = [17831, 17832];
        let stop = Arc::new(AtomicBool::new(false));
        let msgs = Arc::new(AtomicUsize::new(0));
        let ticks = Arc::new(AtomicUsize::new(0));
        let (s2, m2, tk2) = (stop.clone(), msgs.clone(), ticks.clone());
        let jh = std::thread::spawn(move || {
            let t = Transport::bind(1, &ports)
                .unwrap()
                .with_tls(Some(test_member_tls(TlsMode::Required)));
            t.run(DummyHandler {
                ticks: tk2,
                msgs: m2,
                stop: s2,
            })
            .unwrap();
        });
        std::thread::sleep(Duration::from_millis(100));

        // Connect with a raw plaintext frame (non-0x16 first byte).
        let mut s = TcpStream::connect(format!("127.0.0.1:{}", ports[1])).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let frame = encode(&Msg::Ack { op_id: 42 });
        let _ = s.write_all(&frame);
        let _ = s.flush();
        // Server must close the connection (EOF or reset), NOT decode Msg::Ack.
        let mut buf = [0u8; 64];
        let mut closed = false;
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            match std::io::Read::read(&mut s, &mut buf) {
                Ok(0) | Err(_) => {
                    closed = true;
                    break;
                }
                Ok(_) => {}
            }
        }
        assert!(closed, "TlsMode::Required must close plaintext connections");
        assert_eq!(
            msgs.load(SeqCst),
            0,
            "TlsMode::Required must never decode plaintext frames"
        );
        stop.store(true, SeqCst);
        jh.join().unwrap();
    }

    #[test]
    fn malformed_oversize_frame_closes_without_unbounded_acc() {
        let ports = [17833, 17834];
        let stop = Arc::new(AtomicBool::new(false));
        let msgs = Arc::new(AtomicUsize::new(0));
        let ticks = Arc::new(AtomicUsize::new(0));
        let (s2, m2, tk2) = (stop.clone(), msgs.clone(), ticks.clone());
        let jh = std::thread::spawn(move || {
            let t = Transport::bind_with_host(0, Some("127.0.0.1"), &ports).unwrap();
            t.run(DummyHandler {
                ticks: tk2,
                msgs: m2,
                stop: s2,
            })
            .unwrap();
        });
        std::thread::sleep(Duration::from_millis(100));

        let mut s = TcpStream::connect(format!("127.0.0.1:{}", ports[0])).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        // Send an invalid length > MAX_MEMBER_FRAME_LEN.
        let bad_hdr = ((MAX_MEMBER_FRAME_LEN + 100) as u32).to_be_bytes();
        let _ = s.write_all(&bad_hdr);
        let _ = s.flush();
        let mut buf = [0u8; 16];
        let res = std::io::Read::read(&mut s, &mut buf);
        assert!(
            matches!(res, Ok(0) | Err(_)),
            "malformed frame must close the connection immediately"
        );
        assert_eq!(msgs.load(SeqCst), 0);
        stop.store(true, SeqCst);
        jh.join().unwrap();
    }

    #[test]
    fn nonblocking_connect_failure_does_not_wedge_loop() {
        struct DialMissing {
            sent: bool,
            ticks: Arc<AtomicUsize>,
            stop: Arc<AtomicBool>,
        }
        impl Handler for DialMissing {
            fn on_msg(&mut self, _src: usize, _msg: Msg, _outbox: &mut Vec<(usize, Msg)>) {}
            fn on_tick(&mut self, outbox: &mut Vec<(usize, Msg)>) -> bool {
                self.ticks.fetch_add(1, SeqCst);
                if !self.sent {
                    self.sent = true;
                    outbox.push((1, Msg::Ack { op_id: 1 }));
                }
                !self.stop.load(SeqCst)
            }
        }
        // Port 17836 has no listener; connect must fail asynchronously without blocking ticks.
        let ports = [17835, 17836];
        let stop = Arc::new(AtomicBool::new(false));
        let ticks = Arc::new(AtomicUsize::new(0));
        let (s2, tk2) = (stop.clone(), ticks.clone());
        let jh = std::thread::spawn(move || {
            let t = Transport::bind(0, &ports).unwrap();
            t.run(DialMissing {
                sent: false,
                ticks: tk2,
                stop: s2,
            })
            .unwrap();
        });
        std::thread::sleep(Duration::from_millis(150));
        assert!(
            ticks.load(SeqCst) >= 5,
            "ticks must continue smoothly despite failed outbound connect"
        );
        stop.store(true, SeqCst);
        jh.join().unwrap();
    }

    #[test]
    fn forced_userspace_tls_exchanges_messages_between_members() {
        struct PingPongHandler {
            is_sender: bool,
            sent: bool,
            got_ack: Arc<AtomicBool>,
            stop: Arc<AtomicBool>,
        }
        impl Handler for PingPongHandler {
            fn on_msg(&mut self, src: usize, msg: Msg, outbox: &mut Vec<(usize, Msg)>) {
                match (self.is_sender, msg) {
                    (false, Msg::Ack { op_id: 77 }) => {
                        outbox.push((src, Msg::Ack { op_id: 88 }));
                    }
                    (true, Msg::Ack { op_id: 88 }) => {
                        self.got_ack.store(true, SeqCst);
                        self.stop.store(true, SeqCst);
                    }
                    _ => {}
                }
            }
            fn on_tick(&mut self, outbox: &mut Vec<(usize, Msg)>) -> bool {
                if self.is_sender && !self.sent {
                    self.sent = true;
                    outbox.push((1, Msg::Ack { op_id: 77 }));
                }
                !self.stop.load(SeqCst)
            }
        }

        let ports = [17837, 17838];
        let tls = test_member_tls(TlsMode::Required).with_force_userspace(true);
        let stop0 = Arc::new(AtomicBool::new(false));
        let stop1 = Arc::new(AtomicBool::new(false));
        let got_ack = Arc::new(AtomicBool::new(false));

        let tls1 = tls.clone();
        let stop1_c = stop1.clone();
        let got_ack_c = got_ack.clone();
        let jh1 = std::thread::spawn(move || {
            let t = Transport::bind(1, &ports).unwrap().with_tls(Some(tls1));
            t.run(PingPongHandler {
                is_sender: false,
                sent: false,
                got_ack: got_ack_c,
                stop: stop1_c,
            })
            .unwrap();
        });

        std::thread::sleep(Duration::from_millis(50));

        let stop0_c = stop0.clone();
        let got_ack_c = got_ack.clone();
        let jh0 = std::thread::spawn(move || {
            let t = Transport::bind(0, &ports).unwrap().with_tls(Some(tls));
            t.run(PingPongHandler {
                is_sender: true,
                sent: false,
                got_ack: got_ack_c,
                stop: stop0_c,
            })
            .unwrap();
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        while !got_ack.load(SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let ok = got_ack.load(SeqCst);
        stop0.store(true, SeqCst);
        stop1.store(true, SeqCst);
        jh0.join().unwrap();
        jh1.join().unwrap();
        assert!(
            ok,
            "members must exchange messages over forced userspace mTLS"
        );
    }

    #[test]
    fn wildcard_bind_does_not_seed_loopback_for_remote_peers() {
        let ports = [17861, 17862, 17863];
        let t = Transport::bind_with_host(1, Some("0.0.0.0"), &ports).unwrap();
        let peers = t.peers();
        let p = peers.borrow();
        assert_eq!(p.get(&1), Some(&"127.0.0.1:17862".parse().unwrap()));
        assert!(!p.contains_key(&0), "remote peer 0 must remain unset");
        assert!(!p.contains_key(&2), "remote peer 2 must remain unset");

        // Regular numeric bind preserves seeding all indices for test compatibility.
        let t_local = Transport::bind_with_host(0, Some("127.0.0.1"), &[17864, 17865]).unwrap();
        let p_local = t_local.peers();
        assert_eq!(p_local.borrow().len(), 2);
    }

    #[test]
    fn ensure_outbound_replaces_connection_when_peer_addr_changes() {
        struct RecvRecorder {
            got: Arc<std::sync::Mutex<Vec<u64>>>,
            stop: Arc<AtomicBool>,
        }
        impl Handler for RecvRecorder {
            fn on_msg(&mut self, _src: usize, msg: Msg, _outbox: &mut Vec<(usize, Msg)>) {
                if let Msg::Ack { op_id } = msg {
                    self.got.lock().unwrap().push(op_id);
                }
            }
            fn on_tick(&mut self, _outbox: &mut Vec<(usize, Msg)>) -> bool {
                !self.stop.load(SeqCst)
            }
        }
        struct SenderHandler {
            peers: Peers,
            next_addr: Arc<std::sync::Mutex<Option<SocketAddr>>>,
            step: Arc<AtomicUsize>,
            sent_step: usize,
            stop: Arc<AtomicBool>,
        }
        impl Handler for SenderHandler {
            fn on_msg(&mut self, _src: usize, _msg: Msg, _outbox: &mut Vec<(usize, Msg)>) {}
            fn on_tick(&mut self, outbox: &mut Vec<(usize, Msg)>) -> bool {
                if let Some(addr) = self.next_addr.lock().unwrap().take() {
                    self.peers.borrow_mut().insert(1, addr);
                }
                let s = self.step.load(SeqCst);
                if s != self.sent_step {
                    self.sent_step = s;
                    outbox.push((1, Msg::Ack { op_id: s as u64 }));
                }
                !self.stop.load(SeqCst)
            }
        }

        let got_a = Arc::new(std::sync::Mutex::new(Vec::new()));
        let got_b = Arc::new(std::sync::Mutex::new(Vec::new()));
        let stop_a = Arc::new(AtomicBool::new(false));
        let stop_b = Arc::new(AtomicBool::new(false));
        let stop_s = Arc::new(AtomicBool::new(false));

        let (ga, sa) = (got_a.clone(), stop_a.clone());
        let ja = std::thread::spawn(move || {
            let ta = Transport::bind_with_host(0, Some("127.0.0.1"), &[17871]).unwrap();
            ta.run(RecvRecorder { got: ga, stop: sa }).unwrap();
        });
        let (gb, sb) = (got_b.clone(), stop_b.clone());
        let jb = std::thread::spawn(move || {
            let tb = Transport::bind_with_host(0, Some("127.0.0.1"), &[17872]).unwrap();
            tb.run(RecvRecorder { got: gb, stop: sb }).unwrap();
        });
        std::thread::sleep(Duration::from_millis(50));

        let next_addr = Arc::new(std::sync::Mutex::new(None));
        let next_addr_c = next_addr.clone();
        let step = Arc::new(AtomicUsize::new(1));
        let step_c = step.clone();
        let ss = stop_s.clone();
        let js = std::thread::spawn(move || {
            let ts = Transport::bind_with_host(0, Some("127.0.0.1"), &[17870, 17871]).unwrap();
            let peers = ts.peers();
            ts.run(SenderHandler {
                peers,
                next_addr: next_addr_c,
                step: step_c,
                sent_step: 0,
                stop: ss,
            })
            .unwrap();
        });

        let deadline = Instant::now() + Duration::from_secs(3);
        while got_a.lock().unwrap().is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(*got_a.lock().unwrap(), vec![1]);

        // Update peer 1's SocketAddr to listener B and trigger another send.
        *next_addr.lock().unwrap() = Some("127.0.0.1:17872".parse().unwrap());
        step.store(2, SeqCst);

        let deadline = Instant::now() + Duration::from_secs(3);
        while got_b.lock().unwrap().is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(*got_b.lock().unwrap(), vec![2]);

        stop_s.store(true, SeqCst);
        stop_a.store(true, SeqCst);
        stop_b.store(true, SeqCst);
        js.join().unwrap();
        ja.join().unwrap();
        jb.join().unwrap();
    }

    #[test]
    fn wants_flush_drains_final_frame_before_exit() {
        struct FlushOnExit {
            tick: usize,
        }
        impl Handler for FlushOnExit {
            fn on_msg(&mut self, _src: usize, _msg: Msg, _outbox: &mut Vec<(usize, Msg)>) {}
            fn on_tick(&mut self, outbox: &mut Vec<(usize, Msg)>) -> bool {
                self.tick += 1;
                if self.tick == 2 {
                    outbox.push((
                        1,
                        Msg::Leave {
                            uuid: (1, 1),
                            join_id: 0,
                        },
                    ));
                    return false;
                }
                true
            }
            fn wants_flush(&self) -> bool {
                true
            }
        }
        struct LeaveReceiver {
            got_leave: Arc<AtomicBool>,
            stop: Arc<AtomicBool>,
        }
        impl Handler for LeaveReceiver {
            fn on_msg(&mut self, _src: usize, msg: Msg, _outbox: &mut Vec<(usize, Msg)>) {
                if matches!(
                    msg,
                    Msg::Leave {
                        uuid: (1, 1),
                        join_id: 0
                    }
                ) {
                    self.got_leave.store(true, SeqCst);
                }
            }
            fn on_tick(&mut self, _outbox: &mut Vec<(usize, Msg)>) -> bool {
                !self.stop.load(SeqCst)
            }
        }

        let ports = [17875, 17876];
        let got_leave = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let (gl, st) = (got_leave.clone(), stop.clone());
        let j1 = std::thread::spawn(move || {
            let t1 = Transport::bind(1, &ports).unwrap();
            t1.run(LeaveReceiver {
                got_leave: gl,
                stop: st,
            })
            .unwrap();
        });
        std::thread::sleep(Duration::from_millis(50));

        let t0 = Transport::bind(0, &ports).unwrap();
        t0.run(FlushOnExit { tick: 0 }).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while !got_leave.load(SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, SeqCst);
        j1.join().unwrap();
        assert!(
            got_leave.load(SeqCst),
            "wants_flush must flush Msg::Leave before Transport::run exits"
        );
    }
}
