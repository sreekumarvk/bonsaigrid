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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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

struct WanStream {
    sock: TcpStream,
    pending_plain: Vec<u8>,
    plain_pos: usize,
}

impl WanStream {
    fn plain(sock: TcpStream) -> Self {
        Self {
            sock,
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
                hs.into_ktls(sock.as_raw_fd())?;
                return Ok(Self {
                    sock,
                    pending_plain: plain,
                    plain_pos: 0,
                });
            }
        }

        loop {
            let n = (&sock).read(&mut tmp)?;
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
                hs.into_ktls(sock.as_raw_fd())?;
                return Ok(Self {
                    sock,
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
        self.sock.read(buf)
    }
}

impl Write for WanStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.sock.write(buf)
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

fn connect_target(
    target: &str,
    tls: Option<&MemberTls>,
    token: Option<&str>,
) -> io::Result<WanStream> {
    let mut last_err = None;
    let mut stream_opt = None;
    for addr in target.to_socket_addrs()? {
        match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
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
    sock.set_read_timeout(Some(IO_TIMEOUT))?;
    sock.set_write_timeout(Some(IO_TIMEOUT))?;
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

/// Inbound listener: enforce bounded concurrency, optional TLS/auth, and apply
/// each received batch via `WanConsumer`.
fn inbound_loop(listen: u16, store: Arc<Store>, tls: Option<MemberTls>, token: Option<String>) {
    let l = match TcpListener::bind(("0.0.0.0", listen)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("WAN inbound bind :{listen} failed: {e}");
            return;
        }
    };
    let active = Arc::new(AtomicUsize::new(0));
    let consumer = Arc::new(Mutex::new(WanConsumer::new()));
    for conn in l.incoming().flatten() {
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
                    match sock.peek(&mut first) {
                        Ok(1) => first[0] == 0x16,
                        _ => return,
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

/// Spawn the WAN threads (inbound listener + outbound drain/ship). Owns all WAN
/// disk under `dir` and the WAN sockets. Returns the outbound thread's handle.
pub fn spawn_wan(
    dir: PathBuf,
    store: Arc<Store>,
    mut rx: spsc::MpscConsumer<WanRecord>,
    cfg: WanConfig,
) -> std::thread::JoinHandle<()> {
    // Inbound listener (its own thread).
    let in_store = store.clone();
    let listen = cfg.listen;
    let in_tls = cfg.tls.clone();
    let in_token = cfg.token.clone();
    std::thread::spawn(move || inbound_loop(listen, in_store, in_tls, in_token));

    // Outbound drain + ship loop.
    std::thread::spawn(move || {
        if let Err(e) = std::fs::create_dir_all(&dir) {
            eprintln!("WAN dir create {} failed: {e}", dir.display());
            return;
        }
        let mut q = match WanQueue::open(&dir) {
            Ok(q) => q,
            Err(e) => {
                eprintln!("WAN queue open {} failed: {e}", dir.display());
                return;
            }
        };
        // Register active targets and prune removed targets.
        q.set_targets(&cfg.targets);
        let mut conns: HashMap<String, WanStream> = HashMap::new();

        loop {
            // Drain captured records into the durable queue, batching fsync per tick.
            let mut appended = false;
            while let Some(r) = rx.pop() {
                if q.would_exceed(cfg.queue_bytes) {
                    match cfg.backpressure {
                        Backpressure::Throw => break,
                        Backpressure::DropOldest => {
                            if let Err(e) = q.drop_oldest_for_limit(cfg.queue_bytes) {
                                eprintln!("WAN drop_oldest failed: {e}");
                                break;
                            }
                        }
                    }
                }
                if let Err(e) = q.append_buffered(&r) {
                    eprintln!("WAN append failed: {e}");
                    break;
                }
                appended = true;
            }
            if appended {
                if let Err(e) = q.sync() {
                    eprintln!("WAN sync failed: {e}");
                }
            }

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
                            Err(_) => break,
                        }
                    }
                    let stream = conns.get_mut(t).unwrap();
                    match ship_batch_on(stream, &wire_bytes) {
                        Ok(acked_seq) => {
                            let _ = q.ack_target(t, acked_seq);
                            sent_up_to = sent_up_to.max(up_to);
                            if acked_seq < up_to {
                                break;
                            }
                        }
                        Err(_) => {
                            conns.remove(t);
                            break;
                        }
                    }
                }
            }

            // Compact records confirmed by every target out of memory + the log.
            if let Err(e) = q.reclaim() {
                eprintln!("WAN reclaim failed: {e}");
            }
            std::thread::sleep(Duration::from_millis(cfg.poll_ms));
        }
    })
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
}
