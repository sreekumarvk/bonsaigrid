//! BonsaiGrid server binary.
//!
//! Two modes, chosen by `BONSAI_MEMBERS`:
//!   - **Single node (default, N=1):** thread-per-core. N pinned io_uring
//!     reactors over a `SO_REUSEPORT` main port + per-core TPC ports.
//!   - **Multi-node (`BONSAI_MEMBERS=K`, K>1):** this process is one member of a
//!     static K-member cluster. It binds the main port `5701 + BONSAI_MEMBER_INDEX`,
//!     advertises the full membership + deterministic partition table, and serves
//!     its own partitions (single core, no TPC). Launch K processes, one per
//!     index, to form the cluster; a stock smart client routes keys to owners.

use protocol::fixed::{read_i32_le, write_i32_le};
use protocol::frame::{write_message, Frame, UNFRAGMENTED};
use protocol::message::set_correlation_id;
use security::optable::{OP_CLIENT_AUTHENTICATION, OP_CLIENT_AUTHENTICATION_CUSTOM, OP_MAP_LOCK};
use security::{Action, Principal, ResourceType};
use server::events::EventFd;
use server::handlers::{
    encode_auth_outcome, verify_auth_message, AuthCheck, Cfg, DispatchCtx, Member,
};
use server::member_thread::MemberSpawnConfig;
use server::membership::{Cluster, MemberInfo};
use server::reactor::{AuthOffload, AuthPool, OffloadResult, ReactorConfig};
use socket2::{Domain, Protocol, Socket, Type};
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

const TPC_BASE: i32 = 12000;
const BASE_PORT: i32 = 5701;
/// Internal member-to-member port base (member i listens on MEMBER_BASE + i).
const MEMBER_BASE: i32 = 7701;

fn reuseport_listener(addr: SocketAddr) -> io::Result<TcpListener> {
    let domain = if addr.is_ipv6() {
        Domain::IPV6
    } else {
        Domain::IPV4
    };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_reuse_address(true)?;
    sock.set_reuse_port(true)?;
    sock.bind(&addr.into())?;
    sock.listen(1024)?;
    Ok(sock.into())
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn bind_host() -> String {
    std::env::var("BONSAI_BIND_HOST")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_string())
}

fn advertise_host(bind: &str) -> String {
    match bind {
        "0.0.0.0" => "127.0.0.1".to_string(),
        "::" => "::1".to_string(),
        other => other.to_string(),
    }
}

fn bind_addr(host: &str, port: i32) -> io::Result<SocketAddr> {
    let ip: IpAddr = host.parse().map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid host {host:?}: {e}"),
        )
    })?;
    let p = u16::try_from(port)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("invalid port {port}")))?;
    Ok(SocketAddr::new(ip, p))
}

/// Auth config: cluster name (default "dev") + optional username/password.
fn auth_cfg() -> (String, Option<String>, Option<String>) {
    (
        std::env::var("BONSAI_CLUSTER").unwrap_or_else(|_| "dev".into()),
        std::env::var("BONSAI_USER").ok(),
        std::env::var("BONSAI_PASS").ok(),
    )
}

/// Build the security context from `BONSAI_SECURITY_CONFIG` (a JSON file path);
/// falls back to the permissive open context when unset. A parse error is fatal
/// (we refuse to start with a broken security policy).
fn build_security() -> io::Result<Arc<security::SecurityContext>> {
    match std::env::var("BONSAI_SECURITY_CONFIG") {
        Ok(path) => {
            let json = std::fs::read_to_string(&path).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("cannot read BONSAI_SECURITY_CONFIG {path}: {e}"),
                )
            })?;
            let ctx = security::SecurityContext::from_json(&json).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid security config {path}: {e}"),
                )
            })?;
            eprintln!("BonsaiGrid security: RBAC enabled from {path}");
            Ok(Arc::new(ctx))
        }
        Err(_) => Ok(Arc::new(security::SecurityContext::open())),
    }
}

/// Build the client-protocol TLS acceptor from `BONSAI_TLS_MODE` + PEM paths.
/// `None` when TLS is disabled. Fails fast on bogus mode or invalid certs/keys.
fn build_tls_acceptor() -> io::Result<Option<security::tls::TlsAcceptor>> {
    let mode = security::tls::TlsMode::from_env(std::env::var("BONSAI_TLS_MODE").ok().as_deref())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    if !mode.tls_enabled() {
        return Ok(None);
    }
    let read = |var: &str| -> io::Result<Vec<u8>> {
        let path = std::env::var(var).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{var} required when TLS enabled"),
            )
        })?;
        std::fs::read(&path)
            .map_err(|e| io::Error::new(e.kind(), format!("cannot read {var} {path}: {e}")))
    };
    let certs = security::tls::load_certs(&read("BONSAI_TLS_CERT")?)?;
    let key = security::tls::load_private_key(&read("BONSAI_TLS_KEY")?)?;
    let client_ca = match std::env::var("BONSAI_TLS_CLIENT_CA") {
        Ok(path) if !path.trim().is_empty() => {
            let pem = std::fs::read(&path).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("cannot read BONSAI_TLS_CLIENT_CA {path}: {e}"),
                )
            })?;
            Some(security::tls::load_ca(&pem)?)
        }
        _ => None,
    };
    let config = security::tls::server_config(certs, key, client_ca)?;
    eprintln!("BonsaiGrid TLS: client protocol mode={mode:?}");
    Ok(Some(security::tls::TlsAcceptor::new(mode, config)))
}

/// Build the member-mesh mutual-TLS bundle from `BONSAI_TLS_MODE` + PEM paths.
/// `None` when TLS is disabled. Fails fast on bogus mode or invalid certs/CA.
fn build_member_tls() -> io::Result<Option<security::tls::MemberTls>> {
    let mode = security::tls::TlsMode::from_env(std::env::var("BONSAI_TLS_MODE").ok().as_deref())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    if !mode.tls_enabled() {
        return Ok(None);
    }
    let read = |var: &str| -> io::Result<Vec<u8>> {
        let path = std::env::var(var).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{var} required when TLS enabled"),
            )
        })?;
        std::fs::read(&path)
            .map_err(|e| io::Error::new(e.kind(), format!("cannot read {var} {path}: {e}")))
    };
    let tls = security::tls::MemberTls::new(
        mode,
        security::tls::load_certs(&read("BONSAI_TLS_CERT")?)?,
        security::tls::load_private_key(&read("BONSAI_TLS_KEY")?)?,
        security::tls::load_ca(&read("BONSAI_TLS_CA")?)?,
    )?;
    eprintln!("BonsaiGrid TLS: member mesh mTLS mode={mode:?}");
    Ok(Some(tls))
}

/// Set up local durability (Hot Restart) for `store` if `BONSAI_PERSISTENCE` is
/// enabled: recover from `BONSAI_PERSISTENCE_DIR` BEFORE serving, then attach the
/// multi-producer WAL sink (`Persister::channel`) and spawn the persistence thread.
fn setup_persistence(
    store: &Arc<store::Store>,
    broker: Arc<server::events::EventBroker>,
) -> (
    Option<std::thread::JoinHandle<()>>,
    Option<Arc<server::persist_thread::Persister>>,
) {
    let durability =
        persistence::Durability::parse(&std::env::var("BONSAI_PERSISTENCE").unwrap_or_default());
    if !durability.enabled() {
        return (None, None);
    }
    let dir: std::path::PathBuf = std::env::var("BONSAI_PERSISTENCE_DIR")
        .expect("BONSAI_PERSISTENCE_DIR required when persistence is enabled")
        .into();
    // Recover the in-memory state before any writes or listeners.
    persistence::recover(&dir, store).expect("recovery failed");
    let flush_ms = env_usize("BONSAI_PERSISTENCE_FLUSH_MS", 10) as u64;
    let snapshot_bytes = env_usize("BONSAI_PERSISTENCE_SNAPSHOT_MB", 64) as u64 * 1024 * 1024;
    let (persister, rx) = server::persist_thread::Persister::channel(1 << 16);
    let is_sync = matches!(durability, persistence::Durability::Sync);
    let persister = Arc::new(persister.with_sync_mode(is_sync));
    store.set_wal_sink(persister.clone());
    eprintln!(
        "BonsaiGrid persistence: {durability:?} at {}",
        dir.display()
    );
    let sync_persister = is_sync.then_some(persister);
    let handle = server::persist_thread::spawn_persistence_with_broker(
        dir,
        store.clone(),
        rx,
        flush_ms,
        snapshot_bytes,
        sync_persister.is_some().then_some(broker),
    );
    (Some(handle), sync_persister)
}

/// If WAN is configured (`BONSAI_WAN_TARGETS`), attach the multi-producer WAN
/// capture sink (`WanPublisher::channel`) and spawn the WAN thread.
fn setup_wan(store: &Arc<store::Store>) -> Option<std::thread::JoinHandle<()>> {
    let cfg = server::wan_thread::wan_config()?;
    let dir: std::path::PathBuf = std::env::var("BONSAI_WAN_DIR")
        .unwrap_or_else(|_| "./wan-data".into())
        .into();
    let (publisher, rx) = wan::WanPublisher::channel(1 << 16);
    store.set_wan_sink(Arc::new(publisher));
    eprintln!(
        "BonsaiGrid WAN: listen :{} -> targets {:?} (batch {}, queue {} MB, {:?})",
        cfg.listen,
        cfg.targets,
        cfg.batch,
        cfg.queue_bytes / (1024 * 1024),
        cfg.backpressure
    );
    Some(server::wan_thread::spawn_wan(dir, store.clone(), rx, cfg))
}

fn cluster_members(n: usize, host: &str) -> Vec<Member> {
    (0..n)
        .map(|i| Member {
            uuid: (1, (i + 1) as i64),
            host: host.to_string(),
            port: BASE_PORT + i as i32,
        })
        .collect()
}

/// Bootstrap members as `MemberInfo` (join_id = bootstrap index; member port =
/// MEMBER_BASE + index).
fn bootstrap_members(n: usize, host: &str) -> Vec<server::membership::MemberInfo> {
    (0..n)
        .map(|i| {
            server::membership::MemberInfo::new(
                (1, (i + 1) as i64),
                host.to_string(),
                BASE_PORT + i as i32,
                MEMBER_BASE + i as i32,
                i as u64,
            )
        })
        .collect()
}

fn lock_grant_message(corr: i64) -> Vec<u8> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, OP_MAP_LOCK + 1);
    let mut f = vec![Frame {
        flags: UNFRAGMENTED,
        content: c,
    }];
    set_correlation_id(&mut f, corr);
    write_message(&f)
}

enum AuthDone {
    Binary {
        conn_id: u64,
        check: Option<AuthCheck>,
    },
    Memcache {
        conn_id: u64,
        principal: Option<Arc<Principal>>,
    },
    Resp {
        conn_id: u64,
        result: Result<Arc<Principal>, &'static [u8]>,
    },
}

enum ClusterViewSource {
    Shared(Arc<Cluster>),
    Local(Rc<RefCell<Cluster>>),
}

impl ClusterViewSource {
    fn encode_outcome(&self, cfg: &Cfg, check: &AuthCheck) -> Vec<u8> {
        match self {
            ClusterViewSource::Shared(cl) => encode_auth_outcome(cfg, cl, check),
            ClusterViewSource::Local(cl) => encode_auth_outcome(cfg, &cl.borrow(), check),
        }
    }
}

struct ServerAuthOffload {
    pool: Arc<AuthPool>,
    cfg: Arc<Cfg>,
    cluster: ClusterViewSource,
    hz_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>>,
    mc_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>>,
    resp_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>>,
    completed: Arc<Mutex<VecDeque<AuthDone>>>,
}

impl AuthOffload for ServerAuthOffload {
    fn offload_binary(
        &mut self,
        conn_id: u64,
        msg: &[u8],
        peer_cert: Option<&[u8]>,
        wake: &Arc<EventFd>,
    ) -> OffloadResult {
        if msg.len() < 16 {
            return OffloadResult::PassThrough;
        }
        let first_len = read_i32_le(msg, 0);
        if first_len < 10 || (first_len as usize) > msg.len() {
            return OffloadResult::PassThrough;
        }
        let mtype = read_i32_le(msg, 6);
        if mtype != OP_CLIENT_AUTHENTICATION && mtype != OP_CLIENT_AUTHENTICATION_CUSTOM {
            return OffloadResult::PassThrough;
        }
        let inserted = !self.hz_conns.borrow().contains_key(&conn_id);
        if inserted {
            self.hz_conns
                .borrow_mut()
                .insert(conn_id, self.cfg.initial_principal());
        }
        let msg_vec = msg.to_vec();
        let cert_vec = peer_cert.map(|c| c.to_vec());
        let cfg = self.cfg.clone();
        let out_q = self.completed.clone();
        let wake_c = wake.clone();
        if !self.pool.try_spawn(Box::new(move || {
            let check = verify_auth_message(&msg_vec, &cfg, cert_vec.as_deref());
            out_q
                .lock()
                .unwrap()
                .push_back(AuthDone::Binary { conn_id, check });
            wake_c.notify();
        })) {
            if inserted {
                self.hz_conns.borrow_mut().remove(&conn_id);
            }
            return OffloadResult::ImmediateReply(encode_busy_auth_error());
        }
        OffloadResult::Submitted
    }

    fn offload_memcache(
        &mut self,
        conn_id: u64,
        cmd: &[u8],
        _peer_cert: Option<&[u8]>,
        wake: &Arc<EventFd>,
    ) -> OffloadResult {
        if !cmd.starts_with(b"auth ") {
            return OffloadResult::PassThrough;
        }
        let server::memcache::Command::Auth { user, pass } = server::memcache::parse(cmd) else {
            return OffloadResult::PassThrough;
        };
        let inserted = !self.mc_conns.borrow().contains_key(&conn_id);
        if inserted {
            self.mc_conns
                .borrow_mut()
                .insert(conn_id, self.cfg.initial_principal());
        }
        let cfg = self.cfg.clone();
        let out_q = self.completed.clone();
        let wake_c = wake.clone();
        if !self.pool.try_spawn(Box::new(move || {
            let principal = server::memcache::verify_memcache_auth(&cfg, &user, &pass);
            out_q
                .lock()
                .unwrap()
                .push_back(AuthDone::Memcache { conn_id, principal });
            wake_c.notify();
        })) {
            if inserted {
                self.mc_conns.borrow_mut().remove(&conn_id);
            }
            return OffloadResult::ImmediateReply(b"SERVER_ERROR auth queue full\r\n".to_vec());
        }
        OffloadResult::Submitted
    }

    fn offload_resp(
        &mut self,
        conn_id: u64,
        cmd: &[u8],
        _peer_cert: Option<&[u8]>,
        wake: &Arc<EventFd>,
    ) -> OffloadResult {
        let Some(args) = server::resp::parse(cmd) else {
            return OffloadResult::PassThrough;
        };
        if !args
            .first()
            .is_some_and(|v| v.eq_ignore_ascii_case(b"AUTH"))
        {
            return OffloadResult::PassThrough;
        }
        let inserted = !self.resp_conns.borrow().contains_key(&conn_id);
        if inserted {
            self.resp_conns
                .borrow_mut()
                .insert(conn_id, self.cfg.initial_principal());
        }
        let cfg = self.cfg.clone();
        let out_q = self.completed.clone();
        let wake_c = wake.clone();
        if !self.pool.try_spawn(Box::new(move || {
            let result = server::resp::verify_resp_auth(&cfg, &args);
            out_q
                .lock()
                .unwrap()
                .push_back(AuthDone::Resp { conn_id, result });
            wake_c.notify();
        })) {
            if inserted {
                self.resp_conns.borrow_mut().remove(&conn_id);
            }
            return OffloadResult::ImmediateReply(b"-ERR auth queue full\r\n".to_vec());
        }
        OffloadResult::Submitted
    }

    fn drain_completions(&mut self, on_done: &mut dyn FnMut(u64, Vec<u8>)) {
        let mut drained = Vec::new();
        {
            let mut g = self.completed.lock().unwrap();
            drained.extend(g.drain(..));
        }
        for done in drained {
            match done {
                AuthDone::Binary { conn_id, check } => {
                    let mut conns = self.hz_conns.borrow_mut();
                    let Some(slot) = conns.get_mut(&conn_id) else {
                        continue; // connection closed while auth was in flight
                    };
                    let reply = match check {
                        Some(chk) => {
                            if chk.status == 0 {
                                if let Some(p) = &chk.principal {
                                    *slot = p.clone();
                                }
                            }
                            self.cluster.encode_outcome(&self.cfg, &chk)
                        }
                        None => encode_malformed_auth_error(),
                    };
                    drop(conns);
                    on_done(conn_id, reply);
                }
                AuthDone::Memcache { conn_id, principal } => {
                    let mut conns = self.mc_conns.borrow_mut();
                    let Some(slot) = conns.get_mut(&conn_id) else {
                        continue;
                    };
                    let reply = match principal {
                        Some(p) => {
                            *slot = p;
                            b"OK\r\n".to_vec()
                        }
                        None => b"CLIENT_ERROR authentication failed\r\n".to_vec(),
                    };
                    drop(conns);
                    on_done(conn_id, reply);
                }
                AuthDone::Resp { conn_id, result } => {
                    let mut conns = self.resp_conns.borrow_mut();
                    let Some(slot) = conns.get_mut(&conn_id) else {
                        continue;
                    };
                    let reply = match result {
                        Ok(p) => {
                            *slot = p;
                            b"+OK\r\n".to_vec()
                        }
                        Err(err_bytes) => err_bytes.to_vec(),
                    };
                    drop(conns);
                    on_done(conn_id, reply);
                }
            }
        }
    }
}

fn encode_malformed_auth_error() -> Vec<u8> {
    let mut hdr = vec![0u8; 13];
    write_i32_le(&mut hdr, 0, 0);
    let mut code = vec![0u8; 4];
    write_i32_le(&mut code, 0, 23);
    write_message(&[
        Frame {
            flags: UNFRAGMENTED,
            content: hdr,
        },
        codecs::begin_frame(),
        codecs::begin_frame(),
        Frame {
            flags: 0,
            content: code,
        },
        protocol::primitives::string_frame("java.lang.IllegalArgumentException"),
        protocol::primitives::string_frame("Malformed authentication request"),
        codecs::begin_frame(),
        codecs::end_frame(),
        codecs::end_frame(),
        codecs::end_frame(),
    ])
}

fn encode_busy_auth_error() -> Vec<u8> {
    let mut hdr = vec![0u8; 13];
    write_i32_le(&mut hdr, 0, 0);
    let mut code = vec![0u8; 4];
    write_i32_le(&mut code, 0, 56);
    write_message(&[
        Frame {
            flags: UNFRAGMENTED,
            content: hdr,
        },
        codecs::begin_frame(),
        codecs::begin_frame(),
        Frame {
            flags: 0,
            content: code,
        },
        protocol::primitives::string_frame("java.util.concurrent.RejectedExecutionException"),
        protocol::primitives::string_frame("Authentication queue saturated"),
        codecs::begin_frame(),
        codecs::end_frame(),
        codecs::end_frame(),
        codecs::end_frame(),
    ])
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let bytes = input.trim().as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    fn val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.chunks_exact(4).enumerate() {
        let is_last = (idx + 1) * 4 == bytes.len();
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return None;
            }
            out.push((a << 2) | (b >> 4));
        } else if chunk[3] == b'=' {
            if !is_last {
                return None;
            }
            let c = val(chunk[2])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        } else {
            let c = val(chunk[2])?;
            let d = val(chunk[3])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
            out.push((c << 6) | d);
        }
    }
    Some(out)
}

fn authenticate_http_admin(
    cfg: &Cfg,
    auth_header: Option<&str>,
) -> Result<(), (u16, &'static str)> {
    let admin_token = std::env::var("BONSAI_ADMIN_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if !cfg.requires_auth() && admin_token.is_none() {
        return Ok(());
    }
    let Some(hdr) = auth_header else {
        return Err((401, "Unauthorized"));
    };
    if let Some(b64) = hdr
        .strip_prefix("Basic ")
        .or_else(|| hdr.strip_prefix("basic "))
    {
        let raw = decode_base64(b64).ok_or((401, "Unauthorized"))?;
        let text = std::str::from_utf8(&raw).map_err(|_| (401, "Unauthorized"))?;
        let (user, pass) = text.split_once(':').ok_or((401, "Unauthorized"))?;
        let principal = if cfg.security.requires_auth() {
            cfg.security
                .authenticate(Some(user), Some(pass))
                .ok_or((401, "Unauthorized"))?
        } else if let Some(expected_user) = &cfg.username {
            let expected_pass = cfg.password.as_deref().unwrap_or("");
            let user_ok = !expected_user.is_empty()
                && !user.is_empty()
                && ct_eq(user.as_bytes(), expected_user.as_bytes());
            let pass_ok = !expected_pass.is_empty()
                && !pass.is_empty()
                && ct_eq(pass.as_bytes(), expected_pass.as_bytes());
            if !user_ok || !pass_ok {
                return Err((401, "Unauthorized"));
            }
            Arc::new(Principal {
                name: expected_user.clone(),
                grants: Vec::new(),
                is_admin: true,
            })
        } else {
            return Err((401, "Unauthorized"));
        };
        if principal.is_admin || principal.authorize(ResourceType::Cluster, "", Action::Admin) {
            return Ok(());
        }
        return Err((403, "Forbidden"));
    }
    if let Some(tok) = hdr
        .strip_prefix("Bearer ")
        .or_else(|| hdr.strip_prefix("bearer "))
    {
        let tok = tok.trim();
        if let Some(expected) = admin_token {
            if !tok.is_empty() && ct_eq(tok.as_bytes(), expected.as_bytes()) {
                return Ok(());
            }
        }
        return Err((401, "Unauthorized"));
    }
    Err((401, "Unauthorized"))
}

fn run_multi_node(members: usize, self_index: usize) -> io::Result<()> {
    let port = BASE_PORT + self_index as i32;
    let bind = bind_host();
    let adv = advertise_host(&bind);
    let tls_acceptor = build_tls_acceptor()?;
    let member_tls = build_member_tls()?;
    let security = build_security()?;

    let joining = self_index >= members;
    let total = members.max(self_index + 1);
    let (cluster_name, username, password) = auth_cfg();
    let cfg_members = cluster_members(total, &adv);
    let self_uuid = cfg_members[self_index].uuid;
    let store = Arc::new(store::Store::with_shards_seed(1, self_index as u64));
    let broker = Arc::new(server::events::EventBroker::new(self_uuid));
    let (_persist, sync_persister) = setup_persistence(&store, broker.clone());
    let cfg = Arc::new(Cfg {
        members: cfg_members,
        self_index,
        tpc_ports: Vec::new(),
        cluster_name,
        username,
        password,
        security,
        sync_persister,
        ..Cfg::single()
    });
    let backups = env_usize("BONSAI_BACKUPS", 1).min(total.saturating_sub(1));
    let quorum = env_usize("BONSAI_QUORUM", server::membership::default_quorum(total));
    let cluster = Rc::new(RefCell::new(Cluster::new(
        bootstrap_members(total, &adv),
        backups,
        quorum,
    )));
    let join_as = if joining {
        Some(cluster.borrow().members[self_index].clone())
    } else {
        None
    };
    let _wan = setup_wan(&store);
    server::jobs::set_store(store.clone());
    let schemas = Arc::new(serialization::schema::SchemaService::new());
    let listener = reuseport_listener(bind_addr(&bind, port)?)?;
    eprintln!(
        "BonsaiGrid member {self_index} (bootstrap {members}) listening on {bind}:{port} (single core, K={backups}, quorum={quorum}, joining={joining})"
    );
    if let Some(id) = core_affinity::get_core_ids().and_then(|v| v.get(self_index % 64).copied()) {
        core_affinity::set_for_current(id);
    }

    let hb_interval = env_usize("BONSAI_HB_INTERVAL_MS", 500) as u64;
    let hb_timeout = env_usize("BONSAI_HB_TIMEOUT_MS", 3000) as u64;
    let merge_latest = server::migration::MergePolicy::parse(
        &std::env::var("BONSAI_MERGE").unwrap_or_else(|_| "LatestUpdate".into()),
    )
    .latest_update();
    let member_ports: Vec<i32> = (0..total).map(|i| MEMBER_BASE + i as i32).collect();
    let (job_tx, job_rx) = spsc::channel::<server::member_thread::MemberJob>(8192);
    let (ev_tx, mut ev_rx) = spsc::channel::<server::member_thread::ClusterEvent>(1024);
    let cp_enabled = std::env::var("BONSAI_CP").is_ok_and(|v| v != "0" && !v.is_empty());
    server::member_thread::spawn(
        MemberSpawnConfig {
            self_index,
            member_ports,
            cluster: cluster.borrow().clone(),
            self_uuid,
            hb_interval_ticks: hb_interval,
            hb_timeout_ticks: hb_timeout,
            merge_latest,
            join_as,
            member_tls,
            cp_enabled,
        },
        store.clone(),
        broker.clone(),
        job_rx,
        ev_tx,
    );
    let replicator = Rc::new(if total > 1 || backups > 0 || cp_enabled {
        Some(server::member_thread::Replicator::new(job_tx, backups))
    } else {
        None
    });

    let n = members;
    let (eb, cb) = (broker.clone(), broker.clone());
    let metrics = Arc::new(server::metrics::Metrics::new());
    let executor = server::executor::ExecutorService::new();
    let txn_service = server::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let (md, mh) = (metrics.clone(), metrics.clone());
    let cl_d = cluster.clone();
    let rep_d = replicator.clone();
    let exec_d = executor.clone();
    let txn_d = txn_service.clone();
    let jet_d = jet_service.clone();
    let rep_h = replicator.clone();
    let cfg_h = cfg.clone();
    let cfg_mc = cfg.clone();
    let cfg_resp = cfg.clone();

    let cl_e = cluster.clone();
    let eb_e = broker.clone();
    let on_cluster = move || {
        let mut applied = false;
        while let Some(ev) = ev_rx.pop() {
            let alive: Vec<bool> = ev.members.iter().map(|m| m.alive).collect();
            let infos: Vec<MemberInfo> = ev
                .members
                .into_iter()
                .map(|m| MemberInfo::new(m.uuid, m.host, m.client_port, m.member_port, m.join_id))
                .collect();
            if cl_e.borrow_mut().set_view(ev.generation, infos, alive) {
                applied = true;
            }
        }
        if applied {
            let c = cl_e.borrow();
            for (conn, corr) in eb_e.cluster_view_listeners() {
                for bytes in cluster_view_push(&c, corr) {
                    eb_e.enqueue(conn, bytes);
                }
            }
        }
    };

    let hz_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>> = Rc::new(RefCell::new(HashMap::new()));
    let mc_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>> = Rc::new(RefCell::new(HashMap::new()));
    let resp_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>> =
        Rc::new(RefCell::new(HashMap::new()));
    let hz_drop = hz_conns.clone();
    let mc_drop = mc_conns.clone();
    let resp_drop = resp_conns.clone();

    let init_princ = cfg.initial_principal();
    let init_hz = init_princ.clone();
    let init_mc = init_princ.clone();
    let init_resp = init_princ;

    let auth_offload: Option<Box<dyn AuthOffload>> = if cfg.requires_auth() {
        let pool = Arc::new(AuthPool::new(env_usize("BONSAI_AUTH_THREADS", 4), 1024));
        Some(Box::new(ServerAuthOffload {
            pool,
            cfg: cfg.clone(),
            cluster: ClusterViewSource::Local(cluster.clone()),
            hz_conns: hz_conns.clone(),
            mc_conns: mc_conns.clone(),
            resp_conns: resp_conns.clone(),
            completed: Arc::new(Mutex::new(VecDeque::new())),
        }))
    } else {
        None
    };

    let mc_store = store.clone();
    let resp_store = store.clone();
    let store_d = store.clone();
    let store_close = store.clone();
    let broker_d = broker.clone();
    let cfg_d = cfg.clone();
    let mc_cas = Arc::new(std::sync::atomic::AtomicU64::new(0));

    server::reactor::run_ex(
        vec![listener],
        ReactorConfig::new(
            move |msg, conn_id, peer_cert, out| {
                md.inc_request();
                let cluster = cl_d.borrow();
                let mut principal = hz_conns
                    .borrow()
                    .get(&conn_id)
                    .cloned()
                    .unwrap_or_else(|| init_hz.clone());
                let ctx = DispatchCtx {
                    store: &store_d,
                    cfg: &cfg_d,
                    broker: &broker_d,
                    schemas: &schemas,
                    cluster: &cluster,
                    replicator: rep_d.as_ref().as_ref(),
                    executor: &exec_d,
                    txn_service: &txn_d,
                    jet_service: &jet_d,
                };
                server::handlers::dispatch_bytes(
                    msg,
                    conn_id,
                    &ctx,
                    &mut principal,
                    peer_cert,
                    out,
                );
                hz_conns.borrow_mut().insert(conn_id, principal);
            },
            move |method, path, auth_header| {
                handle_http_request(
                    method,
                    path,
                    auth_header,
                    &cfg_h,
                    n,
                    &mh,
                    rep_h.as_ref().as_ref(),
                )
            },
            move |cmd, conn_id, peer_cert, out| {
                let now_unix = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                let mut principal = mc_conns
                    .borrow()
                    .get(&conn_id)
                    .cloned()
                    .unwrap_or_else(|| init_mc.clone());
                let (reply, close) = server::memcache::execute_with_auth(
                    &mc_store,
                    &server::memcache::parse(cmd),
                    now_unix,
                    &mc_cas,
                    env!("CARGO_PKG_VERSION"),
                    server::memcache::AuthCtx {
                        cfg: &cfg_mc,
                        principal: &mut principal,
                        peer_cert,
                    },
                );
                mc_conns.borrow_mut().insert(conn_id, principal);
                out.extend_from_slice(&reply);
                close
            },
            move |cmd, conn_id, peer_cert, out| {
                let mut principal = resp_conns
                    .borrow()
                    .get(&conn_id)
                    .cloned()
                    .unwrap_or_else(|| init_resp.clone());
                let (reply, close) = match server::resp::parse(cmd) {
                    Some(args) => server::resp::execute_with_auth(
                        &resp_store,
                        &args,
                        server::resp::AuthCtx {
                            cfg: &cfg_resp,
                            principal: &mut principal,
                            peer_cert,
                        },
                    ),
                    None => (b"-ERR protocol error\r\n".to_vec(), false),
                };
                resp_conns.borrow_mut().insert(conn_id, principal);
                out.extend_from_slice(&reply);
                close
            },
            move |conn_id, out| {
                for ev in eb.drain(conn_id) {
                    out.extend_from_slice(&ev);
                }
            },
            move |conn_id| {
                for (wc, wcorr) in store_close.unlock_conn(conn_id) {
                    cb.enqueue(wc, lock_grant_message(wcorr));
                }
                hz_drop.borrow_mut().remove(&conn_id);
                mc_drop.borrow_mut().remove(&conn_id);
                resp_drop.borrow_mut().remove(&conn_id);
                cb.drop_conn(conn_id);
            },
            on_cluster,
        )
        .with_tls(tls_acceptor)
        .with_broker(Some(broker))
        .with_auth_offload(auth_offload),
    )
}

/// Build the (correlation-stamped) members + partitions view event messages to
/// push to a cluster-view listener on a membership change.
fn cluster_view_push(cluster: &Cluster, corr: i64) -> Vec<Vec<u8>> {
    use protocol::frame::write_message;
    use protocol::message::set_correlation_id;
    let mut mv = codecs::cluster_view::members_view_event(
        cluster.member_list_version,
        &cluster.member_tuples(),
    );
    set_correlation_id(&mut mv, corr);
    let mut pv = codecs::cluster_view::partitions_view_event(
        cluster.partition_list_version,
        &cluster.partition_table(),
    );
    set_correlation_id(&mut pv, corr);
    vec![write_message(&mv), write_message(&pv)]
}

/// Parse `/cluster/promote?dead=<index>`.
fn parse_promote(path: &str) -> Option<usize> {
    let rest = path.strip_prefix("/cluster/promote")?;
    let q = rest
        .strip_prefix("?dead=")
        .or_else(|| rest.strip_prefix("/?dead="))?;
    q.parse().ok()
}

/// HTTP request router for health, `/metrics`, and admin `/cluster/promote`.
fn handle_http_request(
    method: &str,
    path: &str,
    auth_header: Option<&str>,
    cfg: &Cfg,
    cluster_size: usize,
    metrics: &server::metrics::Metrics,
    replicator: Option<&server::member_thread::Replicator>,
) -> (u16, &'static str, String) {
    if path.starts_with("/cluster/promote") {
        if method != "POST" {
            return (405, "text/plain", "Method Not Allowed".into());
        }
        if let Err((status, msg)) = authenticate_http_admin(cfg, auth_header) {
            return (status, "text/plain", msg.into());
        }
        let Some(dead) = parse_promote(path) else {
            return (400, "text/plain", "Invalid dead member index".into());
        };
        if let Some(r) = replicator {
            if r.promote(dead) {
                return (200, "application/json", format!("{{\"promoting\":{dead}}}"));
            }
        }
        return (503, "text/plain", "Promote unavailable".into());
    }
    http_route(path, cluster_size, metrics)
}

/// HTTP routing on the main port: health endpoints + Prometheus `/metrics`.
fn http_route(
    path: &str,
    cluster_size: usize,
    metrics: &server::metrics::Metrics,
) -> (u16, &'static str, String) {
    if path == "/metrics" {
        (200, "text/plain", metrics.prometheus(cluster_size))
    } else {
        server::handlers::http_health(path, cluster_size)
    }
}

fn run_single_node() -> io::Result<()> {
    let detected = core_affinity::get_core_ids().map(|v| v.len()).unwrap_or(1);
    let cores = detected.min(env_usize("BONSAI_CORES", 8)).max(1);

    let bind = bind_host();
    let adv = advertise_host(&bind);
    let addr = bind_addr(&bind, BASE_PORT)?;
    let tls_acceptor = build_tls_acceptor()?;
    let security = build_security()?;

    let tpc_ports: Vec<i32> = (0..cores as i32).map(|i| TPC_BASE + i).collect();
    let (cluster_name, username, password) = auth_cfg();
    let store = Arc::new(store::Store::with_shards(cores));
    let broker = Arc::new(server::events::EventBroker::new((1, 1)));
    let (_persist, sync_persister) = setup_persistence(&store, broker.clone());
    let cfg = Arc::new(Cfg {
        members: vec![Member {
            uuid: (1, 1),
            host: adv.clone(),
            port: BASE_PORT,
        }],
        self_index: 0,
        tpc_ports: tpc_ports.clone(),
        cluster_name,
        username,
        password,
        security,
        sync_persister,
        ..Cfg::single()
    });
    let _wan = setup_wan(&store);
    server::jobs::set_store(store.clone());
    let cluster = Arc::new(Cluster::new(bootstrap_members(1, &adv), 0, 1));
    let metrics = Arc::new(server::metrics::Metrics::new());
    let schemas = Arc::new(serialization::schema::SchemaService::new());
    let executor = server::executor::ExecutorService::new();
    let txn_service = server::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let core_ids = core_affinity::get_core_ids().unwrap_or_default();
    let auth_pool = if cfg.requires_auth() {
        Some(Arc::new(AuthPool::new(
            env_usize("BONSAI_AUTH_THREADS", 4),
            1024,
        )))
    } else {
        None
    };

    eprintln!(
        "BonsaiGrid listening on {addr} (thread-per-core, {cores} cores, io_uring); TPC ports {:?}",
        tpc_ports
    );

    let mut handles = Vec::new();
    let mc_cas = Arc::new(std::sync::atomic::AtomicU64::new(0));
    for i in 0..cores {
        let store = store.clone();
        let cfg = cfg.clone();
        let broker = broker.clone();
        let metrics = metrics.clone();
        let schemas = schemas.clone();
        let executor = executor.clone();
        let txn_service = txn_service.clone();
        let jet_service = jet_service.clone();
        let cluster = cluster.clone();
        let tls_acceptor = tls_acceptor.clone();
        let mc_cas = mc_cas.clone();
        let auth_pool = auth_pool.clone();
        let main_listener = reuseport_listener(addr)?;
        let tpc_addr = bind_addr(&bind, TPC_BASE + i as i32)?;
        let tpc_listener = reuseport_listener(tpc_addr)?;
        let core_id = core_ids.get(i).copied();
        handles.push(std::thread::spawn(move || {
            if let Some(id) = core_id {
                core_affinity::set_for_current(id);
            }
            let (eb, cb) = (broker.clone(), broker.clone());
            let (md, mh) = (metrics.clone(), metrics.clone());
            let exec_d = executor.clone();
            let txn_d = txn_service.clone();
            let jet_d = jet_service.clone();

            let hz_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>> =
                Rc::new(RefCell::new(HashMap::new()));
            let mc_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>> =
                Rc::new(RefCell::new(HashMap::new()));
            let resp_conns: Rc<RefCell<HashMap<u64, Arc<Principal>>>> =
                Rc::new(RefCell::new(HashMap::new()));
            let hz_drop = hz_conns.clone();
            let mc_drop = mc_conns.clone();
            let resp_drop = resp_conns.clone();

            let init_princ = cfg.initial_principal();
            let init_hz = init_princ.clone();
            let init_mc = init_princ.clone();
            let init_resp = init_princ;

            let auth_offload: Option<Box<dyn AuthOffload>> = auth_pool.map(|pool| {
                Box::new(ServerAuthOffload {
                    pool,
                    cfg: cfg.clone(),
                    cluster: ClusterViewSource::Shared(cluster.clone()),
                    hz_conns: hz_conns.clone(),
                    mc_conns: mc_conns.clone(),
                    resp_conns: resp_conns.clone(),
                    completed: Arc::new(Mutex::new(VecDeque::new())),
                }) as Box<dyn AuthOffload>
            });

            let mc_store = store.clone();
            let resp_store = store.clone();
            let store_d = store.clone();
            let store_close = store.clone();
            let cfg_d = cfg.clone();
            let cfg_h = cfg.clone();
            let cfg_mc = cfg.clone();
            let cfg_resp = cfg.clone();
            let broker_d = broker.clone();

            let _ = server::reactor::run_ex(
                vec![main_listener, tpc_listener],
                ReactorConfig::new(
                    move |msg, conn_id, peer_cert, out| {
                        md.inc_request();
                        let mut principal = hz_conns
                            .borrow()
                            .get(&conn_id)
                            .cloned()
                            .unwrap_or_else(|| init_hz.clone());
                        let ctx = DispatchCtx {
                            store: &store_d,
                            cfg: &cfg_d,
                            broker: &broker_d,
                            schemas: &schemas,
                            cluster: &cluster,
                            replicator: None,
                            executor: &exec_d,
                            txn_service: &txn_d,
                            jet_service: &jet_d,
                        };
                        server::handlers::dispatch_bytes(
                            msg,
                            conn_id,
                            &ctx,
                            &mut principal,
                            peer_cert,
                            out,
                        );
                        hz_conns.borrow_mut().insert(conn_id, principal);
                    },
                    move |method, path, auth_header| {
                        handle_http_request(method, path, auth_header, &cfg_h, 1, &mh, None)
                    },
                    move |cmd, conn_id, peer_cert, out| {
                        let now_unix = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs())
                            .unwrap_or(0);
                        let mut principal = mc_conns
                            .borrow()
                            .get(&conn_id)
                            .cloned()
                            .unwrap_or_else(|| init_mc.clone());
                        let (reply, close) = server::memcache::execute_with_auth(
                            &mc_store,
                            &server::memcache::parse(cmd),
                            now_unix,
                            &mc_cas,
                            env!("CARGO_PKG_VERSION"),
                            server::memcache::AuthCtx {
                                cfg: &cfg_mc,
                                principal: &mut principal,
                                peer_cert,
                            },
                        );
                        mc_conns.borrow_mut().insert(conn_id, principal);
                        out.extend_from_slice(&reply);
                        close
                    },
                    move |cmd, conn_id, peer_cert, out| {
                        let mut principal = resp_conns
                            .borrow()
                            .get(&conn_id)
                            .cloned()
                            .unwrap_or_else(|| init_resp.clone());
                        let (reply, close) = match server::resp::parse(cmd) {
                            Some(args) => server::resp::execute_with_auth(
                                &resp_store,
                                &args,
                                server::resp::AuthCtx {
                                    cfg: &cfg_resp,
                                    principal: &mut principal,
                                    peer_cert,
                                },
                            ),
                            None => (b"-ERR protocol error\r\n".to_vec(), false),
                        };
                        resp_conns.borrow_mut().insert(conn_id, principal);
                        out.extend_from_slice(&reply);
                        close
                    },
                    move |conn_id, out| {
                        for ev in eb.drain(conn_id) {
                            out.extend_from_slice(&ev);
                        }
                    },
                    move |conn_id| {
                        for (wc, wcorr) in store_close.unlock_conn(conn_id) {
                            cb.enqueue(wc, lock_grant_message(wcorr));
                        }
                        hz_drop.borrow_mut().remove(&conn_id);
                        mc_drop.borrow_mut().remove(&conn_id);
                        resp_drop.borrow_mut().remove(&conn_id);
                        cb.drop_conn(conn_id);
                    },
                    || {},
                )
                .with_tls(tls_acceptor)
                .with_broker(Some(broker))
                .with_auth_offload(auth_offload),
            );
        }));
    }
    for h in handles {
        let _ = h.join();
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let members = env_usize("BONSAI_MEMBERS", 1);
    if members > 1 {
        let self_index = env_usize("BONSAI_MEMBER_INDEX", 0);
        run_multi_node(members, self_index)
    } else {
        run_single_node()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use security::credential::{bytes_to_hex, hash_password, MIN_PBKDF2_ITERATIONS};
    use security::SecurityContext;

    fn basic_header(user: &str, pass: &str) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let raw = format!("{user}:{pass}");
        let b = raw.as_bytes();
        let mut enc = String::new();
        for chunk in b.chunks(3) {
            let b0 = chunk[0];
            let b1 = chunk.get(1).copied().unwrap_or(0);
            let b2 = chunk.get(2).copied().unwrap_or(0);
            enc.push(TABLE[(b0 >> 2) as usize] as char);
            enc.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
            if chunk.len() > 1 {
                enc.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
            } else {
                enc.push('=');
            }
            if chunk.len() > 2 {
                enc.push(TABLE[(b2 & 0x3f) as usize] as char);
            } else {
                enc.push('=');
            }
        }
        format!("Basic {enc}")
    }

    fn rbac_cfg() -> Cfg {
        let salt = [5u8; 16];
        let hash = hash_password(b"pw", &salt, MIN_PBKDF2_ITERATIONS);
        let json = format!(
            r#"{{"principals":[
                {{"name":"ops","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"permissions":[{{"resource_type":"map","name":"*","actions":["read"]}}]}},
                {{"name":"boss","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"admin":true,"permissions":[]}}
            ]}}"#,
            bytes_to_hex(&salt),
            bytes_to_hex(&hash),
            MIN_PBKDF2_ITERATIONS,
            bytes_to_hex(&salt),
            bytes_to_hex(&hash),
            MIN_PBKDF2_ITERATIONS,
        );
        Cfg {
            security: Arc::new(SecurityContext::from_json(&json).unwrap()),
            ..Cfg::single()
        }
    }

    #[test]
    fn promote_endpoint_gates_method_auth_and_admin_rbac() {
        let cfg = rbac_cfg();
        let metrics = server::metrics::Metrics::new();
        let (tx, mut rx) = spsc::channel::<server::member_thread::MemberJob>(8);
        let rep = server::member_thread::Replicator::new(tx, 1);

        // GET is rejected with 405 even with valid admin creds.
        let admin_hdr = basic_header("boss", "pw");
        let (status, _, _) = handle_http_request(
            "GET",
            "/cluster/promote?dead=1",
            Some(&admin_hdr),
            &cfg,
            3,
            &metrics,
            Some(&rep),
        );
        assert_eq!(status, 405);

        // Unauthenticated POST is rejected with 401.
        let (status, _, _) = handle_http_request(
            "POST",
            "/cluster/promote?dead=1",
            None,
            &cfg,
            3,
            &metrics,
            Some(&rep),
        );
        assert_eq!(status, 401);

        // Wrong password POST is rejected with 401.
        let bad_hdr = basic_header("boss", "wrong");
        let (status, _, _) = handle_http_request(
            "POST",
            "/cluster/promote?dead=1",
            Some(&bad_hdr),
            &cfg,
            3,
            &metrics,
            Some(&rep),
        );
        assert_eq!(status, 401);

        // Authenticated non-admin POST is rejected with 403.
        let non_admin_hdr = basic_header("ops", "pw");
        let (status, _, _) = handle_http_request(
            "POST",
            "/cluster/promote?dead=1",
            Some(&non_admin_hdr),
            &cfg,
            3,
            &metrics,
            Some(&rep),
        );
        assert_eq!(status, 403);

        // Admin POST with replicator returns 200 and enqueues MemberJob::Promote(1).
        let (status, _, body) = handle_http_request(
            "POST",
            "/cluster/promote?dead=1",
            Some(&admin_hdr),
            &cfg,
            3,
            &metrics,
            Some(&rep),
        );
        assert_eq!(status, 200);
        assert!(body.contains("\"promoting\":1"));
        assert!(matches!(
            rx.pop(),
            Some(server::member_thread::MemberJob::Promote(1))
        ));

        // Admin POST without replicator (single node) returns 503.
        let (status, _, _) = handle_http_request(
            "POST",
            "/cluster/promote?dead=1",
            Some(&admin_hdr),
            &cfg,
            1,
            &metrics,
            None,
        );
        assert_eq!(status, 503);
    }

    #[test]
    fn auth_offload_does_not_reinsert_closed_connection_on_completion() {
        let cfg = Arc::new(rbac_cfg());
        let cluster = Arc::new(Cluster::new(bootstrap_members(1, "127.0.0.1"), 0, 1));
        let hz_conns = Rc::new(RefCell::new(HashMap::new()));
        let mc_conns = Rc::new(RefCell::new(HashMap::new()));
        let resp_conns = Rc::new(RefCell::new(HashMap::new()));
        let completed = Arc::new(Mutex::new(VecDeque::new()));
        let pool = Arc::new(AuthPool::new(1, 16));

        let mut offload = ServerAuthOffload {
            pool,
            cfg: cfg.clone(),
            cluster: ClusterViewSource::Shared(cluster),
            hz_conns: hz_conns.clone(),
            mc_conns: mc_conns.clone(),
            resp_conns: resp_conns.clone(),
            completed: completed.clone(),
        };

        // Seed connection 42 via offload_resp, then simulate on_close(42) before
        // the background completion drains.
        let wake = Arc::new(EventFd::new().unwrap());
        assert!(matches!(
            offload.offload_resp(
                42,
                b"*3\r\n$4\r\nAUTH\r\n$3\r\nops\r\n$2\r\npw\r\n",
                None,
                &wake
            ),
            OffloadResult::Submitted
        ));
        assert!(resp_conns.borrow().contains_key(&42));

        // Wait for worker completion, then close connection 42 BEFORE drain_completions.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while completed.lock().unwrap().is_empty() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        resp_conns.borrow_mut().remove(&42);

        let mut emitted = Vec::new();
        offload.drain_completions(&mut |cid, reply| emitted.push((cid, reply)));
        assert!(emitted.is_empty(), "closed conn must not emit auth reply");
        assert!(
            !resp_conns.borrow().contains_key(&42),
            "drain_completions must NOT re-insert a closed conn_id"
        );

        // Same guard for Binary & Memcache when on_close raced ahead.
        completed.lock().unwrap().push_back(AuthDone::Binary {
            conn_id: 99,
            check: None,
        });
        completed.lock().unwrap().push_back(AuthDone::Memcache {
            conn_id: 100,
            principal: Some(Arc::new(Principal::anonymous_full())),
        });
        offload.drain_completions(&mut |cid, reply| emitted.push((cid, reply)));
        assert!(emitted.is_empty());
        assert!(!hz_conns.borrow().contains_key(&99));
        assert!(!mc_conns.borrow().contains_key(&100));
    }
}
