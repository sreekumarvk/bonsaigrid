//! BonsaiGrid server runtime bootstrap, multi-core reactor wiring, and
//! graceful shutdown coordinator.

use crate::config::{CliAction, ClusterMode, ClusterPlan, McRuntimeState, ServerConfig};
use crate::discovery::{self, DnsRefreshConfig, StdDnsResolver};
use crate::events::{EventBroker, EventFd};
use crate::handlers::{
    encode_auth_outcome, http_health_with_state, try_fast_get, verify_auth_message, AuthCheck, Cfg,
    DispatchCtx, Member,
};
use crate::logging::log_info;
use crate::member_thread::{
    spawn_with_opts_and_metrics, ClusterEvent, MemberJob, MemberJobRx, MemberSpawnOpts, Replicator,
    SharedCluster,
};
use crate::membership::Cluster;
use crate::metrics::{op_kind_for_msg, Metrics, OpKind, StoreMemorySnapshot};
use crate::persist_thread::{spawn_persistence_with_metrics, Persister};
use crate::reactor::{self, AuthOffload, AuthPool, OffloadResult, ReactorConfig};
use crate::shutdown::{ShutdownFlag, ShutdownHandle};
use crate::wan_thread::{spawn_wan_with_metrics, WanConfig, WanShutdownHandle};
use protocol::fixed::{read_i32_le, write_i32_le};
use protocol::frame::{write_message, Frame, UNFRAGMENTED};
use protocol::message::set_correlation_id;
use security::optable::{OP_CLIENT_AUTHENTICATION, OP_CLIENT_AUTHENTICATION_CUSTOM, OP_MAP_LOCK};
use security::{Action, Principal, ResourceType};
use socket2::{Domain, Protocol, Socket, Type};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr, TcpListener, ToSocketAddrs};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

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

fn bind_addr(host: &str, port: u16) -> io::Result<SocketAddr> {
    if port == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid port {port}"),
        ));
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }
    let mut addrs: Vec<SocketAddr> = (host, port).to_socket_addrs()?.collect();
    addrs.sort_by_key(|a| a.is_ipv6());
    addrs.into_iter().next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("host {host:?} resolved to no socket addresses"),
        )
    })
}

struct PersistenceSetup {
    handle: Option<JoinHandle<()>>,
    persister: Option<Arc<Persister>>,
    sync_persister: Option<Arc<Persister>>,
}

fn convert_eviction_policy(
    policy: crate::config::GlobalEvictionPolicy,
) -> store::GlobalEvictionPolicy {
    match policy {
        crate::config::GlobalEvictionPolicy::None => store::GlobalEvictionPolicy::None,
        crate::config::GlobalEvictionPolicy::Lru => store::GlobalEvictionPolicy::Lru,
        crate::config::GlobalEvictionPolicy::Lfu => store::GlobalEvictionPolicy::Lfu,
        crate::config::GlobalEvictionPolicy::Reject => store::GlobalEvictionPolicy::Reject,
    }
}

fn setup_persistence(
    cfg: &ServerConfig,
    store: &Arc<store::Store>,
    broker: Arc<EventBroker>,
    inflight_ops: Option<Arc<AtomicUsize>>,
    metrics: &Arc<Metrics>,
) -> io::Result<PersistenceSetup> {
    let durability = cfg.persistence.mode;
    if !durability.enabled() {
        return Ok(PersistenceSetup {
            handle: None,
            persister: None,
            sync_persister: None,
        });
    }
    let dir = cfg.persistence.dir.clone().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "persistence.dir required when persistence is enabled",
        )
    })?;
    persistence::recover(&dir, store)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("recovery failed: {e}")))?;

    let flush_ms = cfg.persistence.flush_ms;
    let snapshot_bytes = cfg.persistence.snapshot_mb.saturating_mul(1024 * 1024);
    let (persister, rx) = Persister::channel(1 << 16);
    let is_sync = matches!(durability, persistence::Durability::Sync);
    let persister = Arc::new(
        persister
            .with_sync_mode(is_sync)
            .with_inflight_counter(inflight_ops)
            .with_metrics(Some(metrics.clone())),
    );
    store.set_wal_sink(persister.clone());
    log_info!(
        "server::bootstrap",
        "BonsaiGrid persistence enabled",
        mode = ?durability,
        dir = %dir.display(),
    );
    let sync_persister = is_sync.then(|| persister.clone());
    let handle = spawn_persistence_with_metrics(
        dir,
        store.clone(),
        rx,
        flush_ms,
        snapshot_bytes,
        is_sync.then_some(broker),
        Some(metrics.clone()),
    );
    Ok(PersistenceSetup {
        handle: Some(handle),
        persister: Some(persister),
        sync_persister,
    })
}

fn setup_wan(
    cfg: &ServerConfig,
    store: &Arc<store::Store>,
    wan_cfg: Option<WanConfig>,
    metrics: &Arc<Metrics>,
) -> (Option<JoinHandle<()>>, Option<WanShutdownHandle>) {
    let Some(wc) = wan_cfg else {
        return (None, None);
    };
    let dir = cfg.wan.dir.clone();
    let (publisher, rx) = wan::WanPublisher::channel(1 << 16);
    store.set_wan_sink(Arc::new(publisher));
    log_info!(
        "server::bootstrap",
        "BonsaiGrid WAN enabled",
        listen = wc.listen,
        targets = ?wc.targets,
        batch = wc.batch,
        queue_mb = wc.queue_bytes / (1024 * 1024),
        backpressure = ?wc.backpressure,
    );
    let (jh, sh) = spawn_wan_with_metrics(
        dir,
        store.clone(),
        rx,
        wc,
        cfg.server.shutdown_wan_timeout_ms,
        Some(metrics.clone()),
    );
    (Some(jh), Some(sh))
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
    SharedRw(Arc<SharedCluster>),
}

impl ClusterViewSource {
    fn encode_outcome(&self, cfg: &Cfg, check: &AuthCheck) -> Vec<u8> {
        match self {
            ClusterViewSource::Shared(cl) => encode_auth_outcome(cfg, cl, check),
            ClusterViewSource::SharedRw(sc) => {
                sc.read_with(|cl| encode_auth_outcome(cfg, cl, check))
            }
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
        let crate::memcache::Command::Auth { user, pass } = crate::memcache::parse(cmd) else {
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
            let principal = crate::memcache::verify_memcache_auth(&cfg, &user, &pass);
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
        let Some(args) = crate::resp::parse(cmd) else {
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
            let result = crate::resp::verify_resp_auth(&cfg, &args);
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
    let admin_token = cfg
        .admin_token
        .as_deref()
        .map(str::trim)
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

fn parse_promote(path: &str) -> Option<usize> {
    let rest = path.strip_prefix("/cluster/promote")?;
    let q = rest
        .strip_prefix("?dead=")
        .or_else(|| rest.strip_prefix("/?dead="))?;
    q.parse().ok()
}

struct HttpReq<'a> {
    method: &'a str,
    path: &'a str,
    auth_header: Option<&'a str>,
    cfg: &'a Cfg,
    cluster_size: usize,
    metrics: &'a crate::metrics::Metrics,
    replicator: Option<&'a Replicator>,
    draining: bool,
}

/// HTTP request router for health, `/metrics`, and admin `/cluster/promote`.
fn handle_http_request_with_state(req: HttpReq<'_>) -> (u16, &'static str, String) {
    if req.path.starts_with("/cluster/promote") {
        if req.method != "POST" {
            return (405, "text/plain", "Method Not Allowed".into());
        }
        if let Err((status, msg)) = authenticate_http_admin(req.cfg, req.auth_header) {
            return (status, "text/plain", msg.into());
        }
        let Some(dead) = parse_promote(req.path) else {
            return (400, "text/plain", "Invalid dead member index".into());
        };
        if let Some(r) = req.replicator {
            if r.promote(dead) {
                return (200, "application/json", format!("{{\"promoting\":{dead}}}"));
            }
        }
        return (503, "text/plain", "Promote unavailable".into());
    }
    if req.path == "/metrics" {
        (200, "text/plain", req.metrics.prometheus(req.cluster_size))
    } else {
        http_health_with_state(req.path, req.cluster_size, req.draining)
    }
}

#[cfg(test)]
fn handle_http_request(
    method: &str,
    path: &str,
    auth_header: Option<&str>,
    cfg: &Cfg,
    cluster_size: usize,
    metrics: &crate::metrics::Metrics,
    replicator: Option<&Replicator>,
) -> (u16, &'static str, String) {
    handle_http_request_with_state(HttpReq {
        method,
        path,
        auth_header,
        cfg,
        cluster_size,
        metrics,
        replicator,
        draining: false,
    })
}

fn build_runtime_cfg(
    server_cfg: &ServerConfig,
    plan: &ClusterPlan,
    security: Arc<security::SecurityContext>,
    sync_persister: Option<Arc<Persister>>,
    metrics: Arc<Metrics>,
    shutdown_flag: ShutdownFlag,
    shutdown_handle: ShutdownHandle,
) -> Arc<Cfg> {
    let cfg_members: Vec<Member> = plan
        .bootstrap_members
        .iter()
        .map(|m| Member {
            uuid: m.uuid,
            host: m.host.clone(),
            port: m.client_port,
        })
        .collect();
    Arc::new(Cfg {
        members: cfg_members,
        self_index: plan.self_index,
        self_uuid: Some(plan.self_uuid),
        tpc_ports: plan.tpc_ports.clone(),
        cluster_name: server_cfg.cluster.name.clone(),
        username: server_cfg.security.user.clone(),
        password: server_cfg.security.pass.clone(),
        admin_token: server_cfg.security.admin_token.clone(),
        security,
        sync_persister,
        verify_partition: server_cfg.server.verify_partition,
        metrics: Some(metrics),
        max_memory: server_cfg.server.max_memory,
        eviction_policy: server_cfg.effective_eviction_policy(),
        shutdown_flag: Some(shutdown_flag),
        shutdown_handle: Some(shutdown_handle),
        mc_state: Arc::new(McRuntimeState::new()),
        ..Cfg::single()
    })
}

fn prebind_listeners(
    bind_host: &str,
    client_port: u16,
    tpc_ports: &[i32],
    cores: usize,
) -> io::Result<Vec<Vec<TcpListener>>> {
    let main_addr = bind_addr(bind_host, client_port)?;
    let mut per_core = Vec::with_capacity(cores);
    for i in 0..cores {
        let mut listeners = Vec::with_capacity(2);
        listeners.push(reuseport_listener(main_addr)?);
        if let Some(&tp) = tpc_ports.get(i) {
            let tpc_u16 = u16::try_from(tp).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid TPC port {tp}"),
                )
            })?;
            let tpc_addr = bind_addr(bind_host, tpc_u16)?;
            listeners.push(reuseport_listener(tpc_addr)?);
        }
        per_core.push(listeners);
    }
    Ok(per_core)
}

#[derive(Clone)]
struct ReactorRuntime {
    cfg: Arc<Cfg>,
    store: Arc<store::Store>,
    schemas: Arc<serialization::schema::SchemaService>,
    metrics: Arc<Metrics>,
    broker: Arc<EventBroker>,
    tls_acceptor: Option<security::tls::TlsAcceptor>,
    auth_pool: Option<Arc<AuthPool>>,
    shutdown_flag: ShutdownFlag,
    inflight_ops: Arc<AtomicUsize>,
    drain_ms: u64,
    started_at: Instant,
    cp_enabled: bool,
    wan_enabled: bool,
    member_port: u16,
}

fn spawn_single_node_reactors(
    plan: &ClusterPlan,
    rt: &ReactorRuntime,
    per_core_listeners: Vec<Vec<TcpListener>>,
) -> Vec<JoinHandle<()>> {
    let cluster = Arc::new(Cluster::new(plan.bootstrap_members.clone(), 0, 1));
    let executor = crate::executor::ExecutorService::new();
    let txn_service = crate::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let core_ids = core_affinity::get_core_ids().unwrap_or_default();
    let mc_cas = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let drain_ms = rt.drain_ms;

    let mut handles = Vec::with_capacity(per_core_listeners.len());
    for (i, listeners) in per_core_listeners.into_iter().enumerate() {
        let store = rt.store.clone();
        let cfg = rt.cfg.clone();
        let broker = rt.broker.clone();
        let metrics = rt.metrics.clone();
        let schemas = rt.schemas.clone();
        let executor = executor.clone();
        let txn_service = txn_service.clone();
        let jet_service = jet_service.clone();
        let cluster = cluster.clone();
        let tls_acceptor = rt.tls_acceptor.clone();
        let mc_cas = mc_cas.clone();
        let auth_pool = rt.auth_pool.clone();
        let shutdown_arc = rt.shutdown_flag.clone_arc();
        let shutdown_h = rt.shutdown_flag.clone();
        let inflight = rt.inflight_ops.clone();
        let started_at = rt.started_at;
        let cp_enabled = rt.cp_enabled;
        let wan_enabled = rt.wan_enabled;
        let member_port = rt.member_port;
        let core_id = if core_ids.is_empty() {
            None
        } else {
            Some(core_ids[i % core_ids.len()])
        };

        handles.push(std::thread::spawn(move || {
            if let Some(id) = core_id {
                core_affinity::set_for_current(id);
            }
            let (eb, cb) = (broker.clone(), broker.clone());
            let (md, mh, mmc, mresp) = (
                metrics.clone(),
                metrics.clone(),
                metrics.clone(),
                metrics.clone(),
            );
            let mh_body = metrics.clone();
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
            let store_h = store.clone();
            let store_close = store.clone();
            let schemas_d = schemas.clone();
            let schemas_h = schemas.clone();
            let cluster_d = cluster.clone();
            let cluster_h = cluster.clone();
            let cfg_d = cfg.clone();
            let cfg_h = cfg.clone();
            let cfg_hb = cfg.clone();
            let cfg_mc = cfg.clone();
            let cfg_resp = cfg.clone();
            let broker_d = broker.clone();
            let shutdown_hb = shutdown_h.clone();

            let _ = reactor::run_ex(
                listeners,
                ReactorConfig::new(
                    move |msg, conn_id, peer_cert, out| {
                        md.inc_request();
                        let mut principal = hz_conns
                            .borrow()
                            .get(&conn_id)
                            .cloned()
                            .unwrap_or_else(|| init_hz.clone());
                        let t0 = Instant::now();
                        if try_fast_get(msg, &store_d, &principal, out) {
                            md.record_op(OpKind::MapGet, t0.elapsed());
                            return;
                        }
                        let ctx = DispatchCtx {
                            store: &store_d,
                            cfg: &cfg_d,
                            broker: &broker_d,
                            schemas: &schemas_d,
                            cluster: &cluster_d,
                            replicator: None,
                            executor: &exec_d,
                            txn_service: &txn_d,
                            jet_service: &jet_d,
                        };
                        crate::handlers::dispatch_bytes(
                            msg,
                            conn_id,
                            &ctx,
                            &mut principal,
                            peer_cert,
                            out,
                        );
                        md.record_op(op_kind_for_msg(msg), t0.elapsed());
                        hz_conns.borrow_mut().insert(conn_id, principal);
                    },
                    move |method, path, auth_header| {
                        let draining = shutdown_h.is_draining();
                        let live = if draining { 0 } else { 1 };
                        handle_http_request_with_state(HttpReq {
                            method,
                            path,
                            auth_header,
                            cfg: &cfg_h,
                            cluster_size: live,
                            metrics: &mh,
                            replicator: None,
                            draining,
                        })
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
                        let t0 = Instant::now();
                        let (reply, close) = crate::memcache::execute_with_auth(
                            &mc_store,
                            &crate::memcache::parse(cmd),
                            now_unix,
                            &mc_cas,
                            env!("CARGO_PKG_VERSION"),
                            crate::memcache::AuthCtx {
                                cfg: &cfg_mc,
                                principal: &mut principal,
                                peer_cert,
                            },
                        );
                        mmc.record_op(OpKind::Memcache, t0.elapsed());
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
                        let t0 = Instant::now();
                        let (reply, close) = match crate::resp::parse(cmd) {
                            Some(args) => crate::resp::execute_with_auth(
                                &resp_store,
                                &args,
                                crate::resp::AuthCtx {
                                    cfg: &cfg_resp,
                                    principal: &mut principal,
                                    peer_cert,
                                },
                            ),
                            None => (b"-ERR protocol error\r\n".to_vec(), false),
                        };
                        mresp.record_op(OpKind::Resp, t0.elapsed());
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
                .with_auth_offload(auth_offload)
                .with_shutdown(Some(shutdown_arc))
                .with_inflight_counter(Some(inflight))
                .with_shutdown_drain_ms(drain_ms)
                .with_metrics(Some(metrics))
                .with_http_body(move |method, path, auth_header, body| {
                    let draining = shutdown_hb.is_draining();
                    if crate::ui::is_ui_path(path) {
                        let ui_ctx = crate::ui::UiContext {
                            cfg: &cfg_hb,
                            cluster: &cluster_h,
                            store: &store_h,
                            schemas: &schemas_h,
                            metrics: &mh_body,
                            draining,
                            cp_enabled,
                            wan_enabled,
                            uptime_seconds: started_at.elapsed().as_secs(),
                            member_port,
                        };
                        return crate::ui::handle_ui(method, path, auth_header, body, &ui_ctx);
                    }
                    let live = if draining { 0 } else { 1 };
                    handle_http_request_with_state(HttpReq {
                        method,
                        path,
                        auth_header,
                        cfg: &cfg_hb,
                        cluster_size: live,
                        metrics: &mh_body,
                        replicator: None,
                        draining,
                    })
                }),
            );
        }));
    }
    handles
}

fn spawn_multi_node_reactors(
    plan: &ClusterPlan,
    rt: &ReactorRuntime,
    shared_cluster: &Arc<SharedCluster>,
    mpsc_tx: &spsc::MpscProducer<MemberJob>,
    ev_rx: spsc::Consumer<ClusterEvent>,
    per_core_listeners: Vec<Vec<TcpListener>>,
) -> Vec<JoinHandle<()>> {
    let executor = crate::executor::ExecutorService::new();
    let txn_service = crate::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let core_ids = core_affinity::get_core_ids().unwrap_or_default();
    let mc_cas = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let drain_ms = rt.drain_ms;
    let mut ev_rx_opt = Some(ev_rx);

    let mut handles = Vec::with_capacity(per_core_listeners.len());
    for (i, listeners) in per_core_listeners.into_iter().enumerate() {
        let store = rt.store.clone();
        let cfg = rt.cfg.clone();
        let broker = rt.broker.clone();
        let metrics = rt.metrics.clone();
        let schemas = rt.schemas.clone();
        let executor = executor.clone();
        let txn_service = txn_service.clone();
        let jet_service = jet_service.clone();
        let shared = shared_cluster.clone();
        let mpsc_tx_i = mpsc_tx.clone();
        let tls_acceptor = rt.tls_acceptor.clone();
        let mc_cas = mc_cas.clone();
        let auth_pool = rt.auth_pool.clone();
        let shutdown_arc = rt.shutdown_flag.clone_arc();
        let shutdown_h = rt.shutdown_flag.clone();
        let inflight = rt.inflight_ops.clone();
        let started_at = rt.started_at;
        let cp_enabled = rt.cp_enabled;
        let wan_enabled = rt.wan_enabled;
        let member_port = rt.member_port;
        let backups = plan.backups;
        let mut ev_drain = ev_rx_opt.take();
        let core_id = if core_ids.is_empty() {
            None
        } else {
            Some(core_ids[i % core_ids.len()])
        };

        handles.push(std::thread::spawn(move || {
            if let Some(id) = core_id {
                core_affinity::set_for_current(id);
            }
            let local_cluster = Rc::new(RefCell::new(shared.snapshot()));
            let local_gen = Rc::new(Cell::new(shared.generation()));
            let replicator = Rc::new(Some(
                Replicator::new_mpsc(mpsc_tx_i, backups, i).with_inflight(Some(inflight.clone())),
            ));

            let (eb, cb) = (broker.clone(), broker.clone());
            let (md, mh, mmc, mresp) = (
                metrics.clone(),
                metrics.clone(),
                metrics.clone(),
                metrics.clone(),
            );
            let mh_body = metrics.clone();
            let exec_d = executor.clone();
            let txn_d = txn_service.clone();
            let jet_d = jet_service.clone();
            let rep_d = replicator.clone();
            let rep_h = replicator.clone();
            let rep_hb = replicator.clone();
            let cl_d = local_cluster.clone();
            let gen_d = local_gen.clone();
            let shared_d = shared.clone();
            let cl_t = local_cluster.clone();
            let gen_t = local_gen.clone();
            let shared_t = shared.clone();
            let shared_h = shared.clone();
            let shared_hb = shared.clone();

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
                    cluster: ClusterViewSource::SharedRw(shared.clone()),
                    hz_conns: hz_conns.clone(),
                    mc_conns: mc_conns.clone(),
                    resp_conns: resp_conns.clone(),
                    completed: Arc::new(Mutex::new(VecDeque::new())),
                }) as Box<dyn AuthOffload>
            });

            let mc_store = store.clone();
            let resp_store = store.clone();
            let store_d = store.clone();
            let store_hb = store.clone();
            let store_close = store.clone();
            let schemas_d = schemas.clone();
            let schemas_hb = schemas.clone();
            let cfg_d = cfg.clone();
            let cfg_h = cfg.clone();
            let cfg_hb = cfg.clone();
            let cfg_mc = cfg.clone();
            let cfg_resp = cfg.clone();
            let broker_d = broker.clone();
            let shutdown_hb = shutdown_h.clone();

            let _ = reactor::run_ex(
                listeners,
                ReactorConfig::new(
                    move |msg, conn_id, peer_cert, out| {
                        md.inc_request();
                        let mut principal = hz_conns
                            .borrow()
                            .get(&conn_id)
                            .cloned()
                            .unwrap_or_else(|| init_hz.clone());
                        let t0 = Instant::now();
                        // Zero-alloc MapGet hot path executes before any SharedCluster check.
                        if try_fast_get(msg, &store_d, &principal, out) {
                            md.record_op(OpKind::MapGet, t0.elapsed());
                            return;
                        }
                        let mut g = gen_d.get();
                        if let Some(snap) = shared_d.snapshot_if_stale(&mut g) {
                            *cl_d.borrow_mut() = snap;
                            gen_d.set(g);
                        }
                        let cluster = cl_d.borrow();
                        let ctx = DispatchCtx {
                            store: &store_d,
                            cfg: &cfg_d,
                            broker: &broker_d,
                            schemas: &schemas_d,
                            cluster: &cluster,
                            replicator: rep_d.as_ref().as_ref(),
                            executor: &exec_d,
                            txn_service: &txn_d,
                            jet_service: &jet_d,
                        };
                        crate::handlers::dispatch_bytes(
                            msg,
                            conn_id,
                            &ctx,
                            &mut principal,
                            peer_cert,
                            out,
                        );
                        md.record_op(op_kind_for_msg(msg), t0.elapsed());
                        hz_conns.borrow_mut().insert(conn_id, principal);
                    },
                    move |method, path, auth_header| {
                        let draining = shutdown_h.is_draining();
                        let live = if draining { 0 } else { shared_h.live_count() };
                        handle_http_request_with_state(HttpReq {
                            method,
                            path,
                            auth_header,
                            cfg: &cfg_h,
                            cluster_size: live,
                            metrics: &mh,
                            replicator: rep_h.as_ref().as_ref(),
                            draining,
                        })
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
                        let t0 = Instant::now();
                        let (reply, close) = crate::memcache::execute_with_auth(
                            &mc_store,
                            &crate::memcache::parse(cmd),
                            now_unix,
                            &mc_cas,
                            env!("CARGO_PKG_VERSION"),
                            crate::memcache::AuthCtx {
                                cfg: &cfg_mc,
                                principal: &mut principal,
                                peer_cert,
                            },
                        );
                        mmc.record_op(OpKind::Memcache, t0.elapsed());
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
                        let t0 = Instant::now();
                        let (reply, close) = match crate::resp::parse(cmd) {
                            Some(args) => crate::resp::execute_with_auth(
                                &resp_store,
                                &args,
                                crate::resp::AuthCtx {
                                    cfg: &cfg_resp,
                                    principal: &mut principal,
                                    peer_cert,
                                },
                            ),
                            None => (b"-ERR protocol error\r\n".to_vec(), false),
                        };
                        mresp.record_op(OpKind::Resp, t0.elapsed());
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
                    move || {
                        if let Some(rx) = ev_drain.as_mut() {
                            while rx.pop().is_some() {}
                        }
                        let mut g = gen_t.get();
                        if let Some(snap) = shared_t.snapshot_if_stale(&mut g) {
                            *cl_t.borrow_mut() = snap;
                            gen_t.set(g);
                        }
                    },
                )
                .with_tls(tls_acceptor)
                .with_broker(Some(broker))
                .with_auth_offload(auth_offload)
                .with_shutdown(Some(shutdown_arc))
                .with_inflight_counter(Some(inflight))
                .with_shutdown_drain_ms(drain_ms)
                .with_metrics(Some(metrics))
                .with_http_body(move |method, path, auth_header, body| {
                    let draining = shutdown_hb.is_draining();
                    if crate::ui::is_ui_path(path) {
                        let snap = shared_hb.snapshot();
                        let ui_ctx = crate::ui::UiContext {
                            cfg: &cfg_hb,
                            cluster: &snap,
                            store: &store_hb,
                            schemas: &schemas_hb,
                            metrics: &mh_body,
                            draining,
                            cp_enabled,
                            wan_enabled,
                            uptime_seconds: started_at.elapsed().as_secs(),
                            member_port,
                        };
                        return crate::ui::handle_ui(method, path, auth_header, body, &ui_ctx);
                    }
                    let live = if draining { 0 } else { shared_hb.live_count() };
                    handle_http_request_with_state(HttpReq {
                        method,
                        path,
                        auth_header,
                        cfg: &cfg_hb,
                        cluster_size: live,
                        metrics: &mh_body,
                        replicator: rep_hb.as_ref().as_ref(),
                        draining,
                    })
                }),
            );
        }));
    }
    handles
}

fn send_graceful_leave(tx: &spsc::MpscProducer<MemberJob>) {
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
    let mut job = MemberJob::GracefulLeave(done_tx);
    let push_deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match tx.push(job) {
            Ok(()) => break,
            Err(returned) => {
                job = returned;
                if Instant::now() >= push_deadline {
                    return;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
    let _ = done_rx.recv_timeout(Duration::from_secs(2));
}

/// Entrypoint shared by both `bonsaigrid` and `server` binaries.
pub fn main() -> io::Result<()> {
    let server_cfg = match ServerConfig::parse_cli() {
        Ok(CliAction::Run(cfg)) => *cfg,
        Ok(CliAction::Help(text)) => {
            print!("{text}");
            return Ok(());
        }
        Ok(CliAction::Version(text)) => {
            print!("{text}");
            return Ok(());
        }
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    };

    let security = server_cfg.build_security().unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2);
    });
    let tls_acceptor = server_cfg.build_tls_acceptor().unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2);
    });
    let member_tls = if server_cfg.is_multi_node() {
        server_cfg.build_member_tls().unwrap_or_else(|e| {
            eprintln!("{e}");
            std::process::exit(2);
        })
    } else {
        None
    };
    let wan_cfg = server_cfg.build_wan_config().unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2);
    });

    crate::logging::init(server_cfg.server.log_level, server_cfg.server.log_format);

    if tls_acceptor.is_some() {
        log_info!(
            "server::bootstrap",
            "BonsaiGrid TLS client protocol enabled",
            mode = ?server_cfg.security.tls_mode,
        );
    }
    if member_tls.is_some() {
        log_info!(
            "server::bootstrap",
            "BonsaiGrid TLS member mesh mTLS enabled",
            mode = ?server_cfg.security.tls_mode,
        );
    }
    if let Some(ref sec_path) = server_cfg.security.config {
        log_info!(
            "server::bootstrap",
            "BonsaiGrid security RBAC enabled",
            path = %sec_path.display(),
        );
    }

    let shutdown_handle = ShutdownHandle::install()?;
    let shutdown_flag = ShutdownFlag::new();

    let (plan, dns_self_ips) = if server_cfg.cluster_mode() == ClusterMode::DnsDiscovery {
        let (p, ips) = discovery::bootstrap_dns_cluster(&server_cfg, &StdDnsResolver);
        (p, Some(ips))
    } else {
        (server_cfg.resolve_cluster_plan(), None)
    };

    let cores = plan.cores;
    let per_core_listeners = prebind_listeners(
        &server_cfg.server.bind_host,
        plan.client_port,
        &plan.tpc_ports,
        cores,
    )?;

    let eviction_policy = server_cfg.effective_eviction_policy();
    let store = Arc::new(store::Store::with_shards_seed_and_limit(
        cores,
        plan.self_index as u64,
        server_cfg.server.max_memory,
        convert_eviction_policy(eviction_policy),
    ));
    let schemas = Arc::new(serialization::schema::SchemaService::new());
    let metrics = Arc::new(Metrics::new());
    {
        let s = store.clone();
        metrics.attach_store_reader(move || {
            let stats = s.memory_stats();
            StoreMemorySnapshot {
                bytes_used: stats.bytes_used,
                bytes_limit: stats.bytes_limit,
                entries_total: stats.entries_total,
                maps_total: stats.maps_total,
                evictions_total: stats.evictions_total,
                oom_rejections_total: stats.oom_rejections_total,
                hits_total: stats.hits_total,
                misses_total: stats.misses_total,
            }
        });
    }
    metrics.set_persistence_mode(server_cfg.persistence.mode);

    let broker = Arc::new(EventBroker::new(plan.self_uuid));
    let inflight_ops = Arc::new(AtomicUsize::new(0));
    let PersistenceSetup {
        handle: persist_handle,
        persister,
        sync_persister,
    } = setup_persistence(
        &server_cfg,
        &store,
        broker.clone(),
        Some(inflight_ops.clone()),
        &metrics,
    )?;
    let wan_enabled = wan_cfg.is_some();
    let (wan_handle, wan_shutdown) = setup_wan(&server_cfg, &store, wan_cfg, &metrics);
    crate::jobs::set_store(store.clone());

    let cfg = build_runtime_cfg(
        &server_cfg,
        &plan,
        security,
        sync_persister,
        metrics.clone(),
        shutdown_flag.clone(),
        shutdown_handle.clone(),
    );
    let mut auth_pool = if cfg.requires_auth() {
        Some(Arc::new(AuthPool::new(
            server_cfg.security.auth_threads,
            1024,
        )))
    } else {
        None
    };

    let rt = ReactorRuntime {
        cfg,
        store: store.clone(),
        schemas,
        metrics: metrics.clone(),
        broker: broker.clone(),
        tls_acceptor,
        auth_pool: auth_pool.clone(),
        shutdown_flag: shutdown_flag.clone(),
        inflight_ops: inflight_ops.clone(),
        drain_ms: server_cfg.server.shutdown_drain_ms,
        started_at: Instant::now(),
        cp_enabled: server_cfg.cp.enabled,
        wan_enabled,
        member_port: plan.member_port,
    };

    let mut dns_stop: Option<Arc<AtomicBool>> = None;
    let mut dns_handle: Option<JoinHandle<()>> = None;
    let mut member_tx: Option<spsc::MpscProducer<MemberJob>> = None;
    let mut member_handle: Option<JoinHandle<()>> = None;

    let reactor_handles = if server_cfg.is_multi_node() {
        let initial_cluster =
            Cluster::new(plan.bootstrap_members.clone(), plan.backups, plan.quorum);
        let shared_cluster = Arc::new(SharedCluster::new(initial_cluster.clone()));
        let member_ports: Vec<i32> = plan
            .bootstrap_members
            .iter()
            .map(|m| m.member_port)
            .collect();
        let (mpsc_tx, mpsc_rx) = spsc::mpsc_channel::<MemberJob>(8192);
        let (ev_tx, ev_rx) = spsc::channel::<ClusterEvent>(1024);
        let merge_latest = server_cfg.cluster.merge_policy.latest_update();

        let mh = spawn_with_opts_and_metrics(
            MemberSpawnOpts {
                self_index: plan.self_index,
                member_ports,
                cluster: initial_cluster,
                self_uuid: plan.self_uuid,
                hb_interval_ticks: server_cfg.cluster.hb_interval_ms,
                hb_timeout_ticks: server_cfg.cluster.hb_timeout_ms,
                merge_latest,
                join_as: plan.join_as.clone(),
                member_tls,
                cp_enabled: server_cfg.cp.enabled,
                bind_host: Some(server_cfg.server.bind_host.clone()),
                cp_group_size: server_cfg.cp.group_size,
                cp_dir: server_cfg.effective_cp_dir(plan.self_index),
                persistence_dir: server_cfg.persistence.dir.clone(),
                shared_cluster: Some(shared_cluster.clone()),
                inflight_ops: Some(inflight_ops),
            },
            store,
            broker.clone(),
            MemberJobRx::Mpsc(mpsc_rx),
            ev_tx,
            Some(metrics),
        );
        member_handle = Some(mh);
        member_tx = Some(mpsc_tx.clone());

        if let Some(self_ips) = dns_self_ips {
            let stop = Arc::new(AtomicBool::new(false));
            let refresh_tx = mpsc_tx.clone();
            let cp = plan.client_port;
            let mp = plan.member_port;
            let jh = discovery::spawn_dns_refresh(
                Arc::new(StdDnsResolver),
                DnsRefreshConfig {
                    target: server_cfg.cluster.discover_dns.clone().unwrap_or_default(),
                    advertise_host: plan.advertise_host.clone(),
                    bind_host: server_cfg.server.bind_host.clone(),
                    client_port: cp,
                    member_port: mp,
                    self_ips,
                    interval: Duration::from_millis(server_cfg.cluster.discover_interval_ms),
                    stop: stop.clone(),
                },
                move |addrs| {
                    let peers: Vec<(SocketAddr, u16, u16)> =
                        addrs.into_iter().map(|a| (a, cp, mp)).collect();
                    let _ = refresh_tx.push(MemberJob::DiscoveredPeers(peers));
                },
            );
            dns_stop = Some(stop);
            dns_handle = Some(jh);
        }

        log_info!(
            "server::bootstrap",
            "BonsaiGrid member started",
            member_index = plan.self_index,
            mode = ?plan.mode,
            cores = cores,
            bind_host = server_cfg.server.bind_host,
            client_port = plan.client_port,
            member_port = plan.member_port,
            backups = plan.backups,
            quorum = plan.quorum,
            joining = plan.joining,
            tpc_ports = ?plan.tpc_ports,
        );

        spawn_multi_node_reactors(
            &plan,
            &rt,
            &shared_cluster,
            &mpsc_tx,
            ev_rx,
            per_core_listeners,
        )
    } else {
        log_info!(
            "server::bootstrap",
            "BonsaiGrid listening",
            bind_host = server_cfg.server.bind_host,
            client_port = plan.client_port,
            cores = cores,
            tpc_ports = ?plan.tpc_ports,
        );
        spawn_single_node_reactors(&plan, &rt, per_core_listeners)
    };
    drop(rt);

    // Wait for SIGTERM or SIGINT, then execute strict shutdown sequence.
    shutdown_handle.wait_blocking();

    // 1. Mark draining (readiness -> 503) + wake all reactors immediately.
    shutdown_flag.set_draining();
    broker.wake_reactors();

    // 2. Stop DNS refresh (if running), join all N client reactors, drop AuthPool.
    if let Some(stop) = dns_stop.take() {
        stop.store(true, Ordering::Release);
    }
    if let Some(jh) = dns_handle.take() {
        let _ = jh.join();
    }
    for h in reactor_handles {
        let _ = h.join();
    }
    drop(auth_pool.take());

    // 3. Multi-node: graceful leave + join member thread.
    if let Some(tx) = member_tx.take() {
        send_graceful_leave(&tx);
    }
    if let Some(mh) = member_handle.take() {
        let _ = mh.join();
    }

    // 4. Persistence: flush WAL + final snapshot + join persistence thread.
    if let Some(p) = persister {
        p.shutdown();
    }
    if let Some(ph) = persist_handle {
        let _ = ph.join();
    }

    // 5. WAN: stop inbound + bounded flush/ship outbound + join WAN threads.
    if let Some(ws) = wan_shutdown {
        ws.request_shutdown();
        ws.join_inbound();
    }
    if let Some(wh) = wan_handle {
        let _ = wh.join();
    }

    // 6. Clean exit 0.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::MemberInfo;
    use security::credential::{bytes_to_hex, hash_password, MIN_PBKDF2_ITERATIONS};
    use security::SecurityContext;

    fn bootstrap_members(n: usize, host: &str) -> Vec<MemberInfo> {
        (0..n)
            .map(|i| {
                MemberInfo::new(
                    (1, (i + 1) as i64),
                    host.to_string(),
                    5701 + i as i32,
                    7701 + i as i32,
                    i as u64,
                )
            })
            .collect()
    }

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
        let metrics = crate::metrics::Metrics::new();
        let (tx, mut rx) = spsc::channel::<MemberJob>(8);
        let rep = Replicator::new(tx, 1);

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
        assert!(matches!(rx.pop(), Some(MemberJob::Promote(1))));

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
    fn promote_endpoint_accepts_bearer_admin_token_from_cfg() {
        let mut cfg = rbac_cfg();
        cfg.admin_token = Some("super-secret-token".into());
        let metrics = crate::metrics::Metrics::new();
        let (tx, mut rx) = spsc::channel::<MemberJob>(8);
        let rep = Replicator::new(tx, 1);

        let (bad_status, _, _) = handle_http_request_with_state(HttpReq {
            method: "POST",
            path: "/cluster/promote?dead=2",
            auth_header: Some("Bearer wrong-token"),
            cfg: &cfg,
            cluster_size: 3,
            metrics: &metrics,
            replicator: Some(&rep),
            draining: false,
        });
        assert_eq!(bad_status, 401);

        let (ok_status, _, body) = handle_http_request_with_state(HttpReq {
            method: "POST",
            path: "/cluster/promote?dead=2",
            auth_header: Some("Bearer super-secret-token"),
            cfg: &cfg,
            cluster_size: 3,
            metrics: &metrics,
            replicator: Some(&rep),
            draining: false,
        });
        assert_eq!(ok_status, 200);
        assert!(body.contains("\"promoting\":2"));
        assert!(matches!(rx.pop(), Some(MemberJob::Promote(2))));

        // Readiness transitions to 503 when draining = true.
        let (ready_status, _, ready_body) = handle_http_request_with_state(HttpReq {
            method: "GET",
            path: "/hazelcast/health/ready",
            auth_header: None,
            cfg: &cfg,
            cluster_size: 0,
            metrics: &metrics,
            replicator: Some(&rep),
            draining: true,
        });
        assert_eq!(ready_status, 503);
        assert_eq!(ready_body, "NOT READY");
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
