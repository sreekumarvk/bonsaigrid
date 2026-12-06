use crate::handlers::{
    empty_response, error_response, Cfg, CLUSTER_ID, PARTITION_COUNT, SERVER_VERSION,
};
use crate::membership::Cluster;
use codecs::auth::{self, AuthResponse};
use protocol::fixed::{read_uuid, write_i32_le};
use protocol::frame::{read_message, write_message, Frame};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use protocol::primitives::decode_string;
use security::optable::*;
use security::permission::{Action, ResourceType};
use security::{check_sql_access, classify, classify_create_proxy, Decision, Principal, SqlOpKind};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

const MAX_TPC_SESSIONS: usize = 16_384;

type TpcSessionKey = ([u8; 16], (i64, i64));

fn tpc_sessions() -> &'static Mutex<HashMap<TpcSessionKey, Arc<Principal>>> {
    static SESSIONS: OnceLock<Mutex<HashMap<TpcSessionKey, Arc<Principal>>>> = OnceLock::new();
    SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn record_tpc_session(
    token: [u8; 16],
    client_uuid: Option<(i64, i64)>,
    principal: &Arc<Principal>,
) {
    let Some(uuid) = client_uuid else {
        return;
    };
    let mut g = tpc_sessions().lock().unwrap();
    if g.len() >= MAX_TPC_SESSIONS && !g.contains_key(&(token, uuid)) {
        if let Some(evict_key) = g.keys().next().copied() {
            g.remove(&evict_key);
        }
    }
    g.insert((token, uuid), principal.clone());
}

fn lookup_tpc_session(token: [u8; 16], client_uuid: Option<(i64, i64)>) -> Option<Arc<Principal>> {
    let uuid = client_uuid?;
    tpc_sessions().lock().unwrap().get(&(token, uuid)).cloned()
}

/// Generate 16 cryptographically random bytes via OS `getrandom(2)`.
pub fn generate_tpc_token() -> [u8; 16] {
    let mut buf = [0u8; 16];
    let mut off = 0;
    while off < buf.len() {
        let n = unsafe {
            libc::getrandom(
                buf[off..].as_mut_ptr().cast::<libc::c_void>(),
                buf.len() - off,
                0,
            )
        };
        if n > 0 {
            off += n as usize;
        } else if n == -1 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            panic!("getrandom failed for tpc_token: {err}");
        }
    }
    buf
}

/// Constant-time slice equality.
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

impl Cfg {
    /// Open single-node config (alias for [`Cfg::single`]).
    pub fn open() -> Cfg {
        Self::single()
    }

    /// Single-node, single-member cluster (no security).
    pub fn single() -> Cfg {
        Cfg {
            members: vec![crate::handlers::Member {
                uuid: (1, 1),
                host: "127.0.0.1".into(),
                port: 5701,
            }],
            self_index: 0,
            self_uuid: None,
            tpc_ports: Vec::new(),
            cluster_name: "dev".into(),
            username: None,
            password: None,
            admin_token: None,
            security: Arc::new(security::SecurityContext::open()),
            sync_persister: None,
            verify_partition: std::env::var_os("BONSAI_VERIFY_PARTITION").is_some(),
            tpc_token: generate_tpc_token(),
            metrics: None,
            max_memory: None,
            eviction_policy: crate::config::GlobalEvictionPolicy::None,
            shutdown_flag: None,
            shutdown_handle: None,
            mc_state: Arc::new(crate::config::McRuntimeState::default()),
            wan_control: None,
        }
    }

    /// Resolve this member's UUID: prefers explicit `self_uuid`, then
    /// `members[self_index]`, then `members.first()`, then `(1, 1)`.
    pub fn resolved_self_uuid(&self) -> (i64, i64) {
        self.self_uuid
            .or_else(|| self.members.get(self.self_index).map(|m| m.uuid))
            .or_else(|| self.members.first().map(|m| m.uuid))
            .unwrap_or((1, 1))
    }

    /// True if clients must authenticate before running operations.
    pub fn requires_auth(&self) -> bool {
        self.username.is_some() || self.security.requires_auth()
    }

    /// Initial principal for a newly accepted connection before authentication.
    pub fn initial_principal(&self) -> Arc<Principal> {
        if self.requires_auth() {
            Arc::new(Principal::unauthenticated())
        } else {
            self.security.anonymous()
        }
    }

    /// Authentication status for a request (0 AUTHENTICATED, 1 CREDENTIALS_FAILED,
    /// 3 NOT_ALLOWED_IN_CLUSTER), honoring an optional verified mTLS client cert.
    pub fn auth_status_with_cert(
        &self,
        req: &codecs::auth::AuthRequest,
        peer_cert: Option<&[u8]>,
    ) -> u8 {
        self.evaluate_credentials(
            &req.cluster_name,
            req.username.as_deref(),
            req.password.as_deref(),
            peer_cert,
        )
        .0
    }

    /// Authentication status for a request (0 AUTHENTICATED, 1 CREDENTIALS_FAILED,
    /// 3 NOT_ALLOWED_IN_CLUSTER).
    pub fn auth_status(&self, req: &codecs::auth::AuthRequest) -> u8 {
        self.auth_status_with_cert(req, None)
    }

    /// Evaluate credentials ONCE and return `(status, resolved_principal_on_success)`.
    fn evaluate_credentials(
        &self,
        cluster_name: &str,
        username: Option<&str>,
        password: Option<&str>,
        peer_cert: Option<&[u8]>,
    ) -> (u8, Option<Arc<Principal>>) {
        if cluster_name != self.cluster_name {
            return (3, None);
        }
        if self.security.requires_auth() {
            if username.is_some() {
                return match self.security.authenticate(username, password) {
                    Some(p) => (0, Some(p)),
                    None => (1, None),
                };
            }
            if let Some(der) = peer_cert {
                if let Some(p) = self.security.authenticate_cert(der) {
                    return (0, Some(p));
                }
            }
            return (1, None);
        }
        // Legacy username/password gate: require exact non-empty match on both.
        if let Some(expected_user) = &self.username {
            let expected_pass = self.password.as_deref().unwrap_or("");
            let user_ok = !expected_user.is_empty()
                && username.is_some_and(|u| {
                    !u.is_empty() && ct_eq(u.as_bytes(), expected_user.as_bytes())
                });
            let pass_ok = !expected_pass.is_empty()
                && password.is_some_and(|p| {
                    !p.is_empty() && ct_eq(p.as_bytes(), expected_pass.as_bytes())
                });
            if user_ok && pass_ok {
                let p = Arc::new(Principal {
                    name: expected_user.clone(),
                    grants: Vec::new(),
                    is_admin: true,
                });
                return (0, Some(p));
            }
            return (1, None);
        }
        (0, Some(self.security.anonymous()))
    }
}

/// Result of verifying a `ClientAuthentication (256)` or `ClientAuthenticationCustom (512)`
/// request once (without double PBKDF2).
pub struct AuthCheck {
    pub req_type: i32,
    pub status: u8,
    pub principal: Option<Arc<Principal>>,
    pub client_uuid: Option<(i64, i64)>,
    pub correlation_id: i64,
}

/// Complete authentication outcome including encoded wire reply (for off-reactor `AuthPool`).
pub struct AuthOutcome {
    pub status: u8,
    pub principal: Option<Arc<Principal>>,
    pub correlation_id: i64,
    pub response: Vec<u8>,
}

/// Verify a raw `ClientAuthentication (256)` or `ClientAuthenticationCustom (512)`
/// message once (suitable for worker-thread offloading).
pub fn verify_auth_message(msg: &[u8], cfg: &Cfg, peer_cert: Option<&[u8]>) -> Option<AuthCheck> {
    let (frames, _) = read_message(msg)?;
    let mtype = msg_type(&frames);
    verify_auth_frames(mtype, &frames, cfg, peer_cert)
}

/// Encode the auth response wire message for a completed [`AuthCheck`] and
/// record any TPC session binding when authentication succeeded.
pub fn encode_auth_outcome(cfg: &Cfg, cluster: &Cluster, check: &AuthCheck) -> Vec<u8> {
    if check.status == 0 {
        if let Some(p) = &check.principal {
            record_tpc_session(cfg.tpc_token, check.client_uuid, p);
        }
    }
    let mut frames = auth_response_for(check.req_type, cfg, cluster, check.status);
    set_correlation_id(&mut frames, check.correlation_id);
    write_message(&frames)
}

/// Single-call off-reactor helper for `AuthPool`: verifies credentials once and
/// builds the complete wire reply.
pub fn authenticate_async_payload(
    msg: &[u8],
    cfg: &Cfg,
    cluster: &Cluster,
    peer_cert: Option<&[u8]>,
) -> Option<AuthOutcome> {
    let check = verify_auth_message(msg, cfg, peer_cert)?;
    let response = encode_auth_outcome(cfg, cluster, &check);
    Some(AuthOutcome {
        status: check.status,
        principal: check.principal,
        correlation_id: check.correlation_id,
        response,
    })
}

fn decode_custom_auth(frames: &[Frame]) -> Option<(String, Option<String>, Option<String>)> {
    let init = &frames.first()?.content;
    if init.len() < 34 {
        return None;
    }
    let cluster_name = decode_string(frames.get(1)?).ok()?;
    let creds = frames.get(2)?;
    if creds.is_null() || creds.content.is_empty() {
        return Some((cluster_name, None, None));
    }
    let raw = std::str::from_utf8(&creds.content).ok()?;
    if let Some((u, p)) = raw.split_once(':') {
        Some((cluster_name, Some(u.to_string()), Some(p.to_string())))
    } else {
        Some((cluster_name, Some(raw.to_string()), None))
    }
}

fn verify_auth_frames(
    mtype: i32,
    frames: &[Frame],
    cfg: &Cfg,
    peer_cert: Option<&[u8]>,
) -> Option<AuthCheck> {
    let corr = correlation_id(frames);
    let client_uuid = frames.first().and_then(|f| read_uuid(&f.content, 16));
    let (cluster_name, username, password) = match mtype {
        OP_CLIENT_AUTHENTICATION => {
            let req = auth::decode_request(frames)?;
            (req.cluster_name, req.username, req.password)
        }
        OP_CLIENT_AUTHENTICATION_CUSTOM => decode_custom_auth(frames)?,
        _ => return None,
    };
    let (status, principal) = cfg.evaluate_credentials(
        &cluster_name,
        username.as_deref(),
        password.as_deref(),
        peer_cert,
    );
    Some(AuthCheck {
        req_type: mtype,
        status,
        principal,
        client_uuid,
        correlation_id: corr,
    })
}

pub(super) fn authenticate_and_reply(
    mtype: i32,
    frames: &[Frame],
    cfg: &Cfg,
    cluster: &Cluster,
    peer_cert: Option<&[u8]>,
    principal: &mut Arc<Principal>,
) -> Vec<Frame> {
    let Some(check) = verify_auth_frames(mtype, frames, cfg, peer_cert) else {
        return error_response(
            23,
            "java.lang.IllegalArgumentException",
            "Malformed authentication request",
        );
    };
    if check.status == 0 {
        if let Some(p) = check.principal {
            record_tpc_session(cfg.tpc_token, check.client_uuid, &p);
            *principal = p;
        }
    }
    auth_response_for(mtype, cfg, cluster, check.status)
}

pub(super) fn handle_tpc_auth(
    frames: &[Frame],
    cfg: &Cfg,
    peer_cert: Option<&[u8]>,
    principal: &mut Arc<Principal>,
) -> Vec<Frame> {
    let presented = frames
        .get(1)
        .filter(|f| !f.is_null() && f.content.len() == 16)
        .map(|f| f.content.as_slice());

    let token_valid = match presented {
        Some(tok) => ct_eq(tok, &cfg.tpc_token),
        None => false,
    };

    if !token_valid && (cfg.requires_auth() || frames.get(1).is_some()) {
        return error_response(
            64,
            "java.security.AccessControlException",
            "Invalid TPC authentication token",
        );
    }

    if token_valid {
        let client_uuid = frames.first().and_then(|f| read_uuid(&f.content, 16));
        if let Some(p) = lookup_tpc_session(cfg.tpc_token, client_uuid) {
            *principal = p;
        } else if let Some(p) = peer_cert.and_then(|c| cfg.security.authenticate_cert(c)) {
            *principal = p;
        } else if !cfg.requires_auth() {
            *principal = cfg.security.anonymous();
        } else {
            // Valid TPC token without a matching session UUID: bind an
            // authenticated zero-grant principal (never escalate to admin).
            *principal = Arc::new(Principal::empty("tpc"));
        }
    }
    empty_response(OP_CLIENT_TPC_AUTHENTICATION + 1)
}

fn auth_response_for(req_type: i32, cfg: &Cfg, cluster: &Cluster, status: u8) -> Vec<Frame> {
    let resp_type = if req_type == OP_CLIENT_AUTHENTICATION_CUSTOM {
        OP_CLIENT_AUTHENTICATION_CUSTOM + 1
    } else {
        OP_CLIENT_AUTHENTICATION + 1
    };

    if status != 0 {
        // Failed auth: NEVER leak cluster topology, member UUID/address, or real tpc_token.
        let zero_token = [0u8; 16];
        let mut resp = auth::encode_response(&AuthResponse {
            status,
            member_uuid: (0, 0),
            serialization_version: 1,
            partition_count: 0,
            cluster_id: (0, 0),
            server_version: "",
            address_host: "",
            address_port: 0,
            member_list_version: 0,
            members: &[],
            partition_list_version: 0,
            partitions: &[],
            tpc_ports: Some(&[]),
            tpc_token: Some(&zero_token),
        });
        if let Some(f0) = resp.first_mut() {
            if f0.content.len() >= 4 {
                write_i32_le(&mut f0.content, 0, resp_type);
            }
        }
        return resp;
    }

    let mem = cluster.member_tuples();
    let parts = cluster.partition_table();
    let my_uuid = cfg.resolved_self_uuid();
    let cfg_self = cfg
        .members
        .iter()
        .find(|m| m.uuid == my_uuid)
        .or_else(|| cfg.members.get(cfg.self_index))
        .or_else(|| cfg.members.first());
    let me = cluster.members.iter().find(|m| m.uuid == my_uuid);
    let (me_uuid, me_host, me_port) = match me {
        Some(m) => (m.uuid, m.host.as_str(), m.client_port),
        None => match cfg_self {
            Some(m) => (my_uuid, m.host.as_str(), m.port),
            None => (my_uuid, "127.0.0.1", 5701),
        },
    };
    let tpc = if cfg.tpc_ports.is_empty() {
        (None, None)
    } else {
        (Some(cfg.tpc_ports.as_slice()), Some(&cfg.tpc_token[..]))
    };
    let mut resp = auth::encode_response(&AuthResponse {
        status,
        member_uuid: me_uuid,
        serialization_version: 1,
        partition_count: PARTITION_COUNT,
        cluster_id: CLUSTER_ID,
        server_version: SERVER_VERSION,
        address_host: me_host,
        address_port: me_port,
        member_list_version: cluster.member_list_version,
        members: &mem,
        partition_list_version: cluster.partition_list_version,
        partitions: &parts,
        tpc_ports: tpc.0,
        tpc_token: tpc.1,
    });
    if let Some(f0) = resp.first_mut() {
        if f0.content.len() >= 4 {
            write_i32_le(&mut f0.content, 0, resp_type);
        }
    }
    resp
}

fn cp_or_standard_resource_name(mtype: i32, frames: &[Frame]) -> &str {
    if mtype == OP_CACHE_CREATE_CONFIG {
        return frames
            .get(3)
            .and_then(|f| std::str::from_utf8(&f.content).ok())
            .unwrap_or("");
    }
    let svc = mtype >> 16;
    match svc {
        SVC_FENCED_LOCK | SVC_ATOMIC_LONG | SVC_COUNT_DOWN_LATCH | SVC_SEMAPHORE => frames
            .last()
            .and_then(|f| std::str::from_utf8(&f.content).ok())
            .unwrap_or(""),
        SVC_ATOMIC_REF | SVC_CP_MAP => frames
            .get(5)
            .and_then(|f| std::str::from_utf8(&f.content).ok())
            .unwrap_or(""),
        _ => frames
            .get(1)
            .and_then(|f| std::str::from_utf8(&f.content).ok())
            .unwrap_or(""),
    }
}

fn sql_op_and_tables(sql: &str) -> Option<(SqlOpKind, Vec<String>)> {
    use query::sql::Statement;
    let stmt = query::sql::parse_result(sql).ok()?;
    Some(match stmt {
        Statement::Select(sel) => {
            let mut tables = vec![sel.map];
            if let Some(j) = sel.join {
                tables.push(j.right);
            }
            (SqlOpKind::Select, tables)
        }
        Statement::Insert(ins) => (SqlOpKind::Insert, vec![ins.mapping]),
        Statement::CreateMapping(m) => (SqlOpKind::CreateMapping, vec![m.name]),
        Statement::CreateJob(job) => {
            let mut tables = vec![job.select.map, job.sink];
            if let Some(j) = job.select.join {
                tables.push(j.right);
            }
            (SqlOpKind::CreateJob, tables)
        }
        Statement::DropJob { .. } => (SqlOpKind::DropJob, Vec::new()),
    })
}

fn authorize_name_list(
    frames: &[Frame],
    principal: &Principal,
    rt: ResourceType,
    action: Action,
) -> bool {
    if !principal.is_authenticated() {
        return false;
    }
    if principal.is_admin {
        return true;
    }
    if !frames.get(1).is_some_and(Frame::is_begin) {
        return false;
    }
    let mut i = 2;
    let mut has_any = false;
    while i < frames.len() {
        let f = &frames[i];
        if f.is_end() {
            return has_any
                || principal
                    .grants
                    .iter()
                    .any(|g| g.resource_type == rt && g.actions.contains(action));
        }
        if f.is_begin() || f.is_null() {
            return false;
        }
        let Ok(name) = std::str::from_utf8(&f.content) else {
            return false;
        };
        if !principal.authorize(rt, name, action) {
            return false;
        }
        has_any = true;
        i += 1;
    }
    false
}

/// RBAC gate. Returns `Some(reply)` — a Hazelcast `AccessControlException` frame
/// carrying the request's correlation id — when `principal` may not perform the
/// operation; `None` when it is authorized. Allocation-free on the allow path.
pub(super) fn authz_denial(frames: &[Frame], principal: &Principal) -> Option<Vec<Frame>> {
    let mtype = msg_type(frames);

    if mtype == OP_CLIENT_CREATE_PROXY {
        let allowed = if !principal.is_authenticated() {
            false
        } else if principal.is_admin {
            true
        } else {
            let obj_name = frames
                .get(1)
                .and_then(|f| std::str::from_utf8(&f.content).ok())
                .unwrap_or("");
            let svc_name = frames
                .get(2)
                .and_then(|f| std::str::from_utf8(&f.content).ok());
            match svc_name.and_then(classify_create_proxy) {
                Some((rt, action)) => principal.authorize(rt, obj_name, action),
                None => false,
            }
        };
        if allowed {
            return None;
        }
        let mut e = error_response(
            64,
            "java.security.AccessControlException",
            "Permission denied",
        );
        set_correlation_id(&mut e, correlation_id(frames));
        return Some(e);
    }

    if mtype == OP_SQL_EXECUTE {
        let allowed = if !principal.is_authenticated() {
            false
        } else if principal.is_admin {
            true
        } else {
            let Some(sql) = codecs::sql::decode_execute_sql(frames) else {
                let mut e = error_response(
                    64,
                    "java.security.AccessControlException",
                    "Permission denied",
                );
                set_correlation_id(&mut e, correlation_id(frames));
                return Some(e);
            };
            match sql_op_and_tables(&sql) {
                Some((op, tables)) => check_sql_access(principal, op, &tables),
                None => false,
            }
        };
        if allowed {
            return None;
        }
        let mut e = error_response(
            64,
            "java.security.AccessControlException",
            "Permission denied",
        );
        set_correlation_id(&mut e, correlation_id(frames));
        return Some(e);
    }

    let allowed = match classify(mtype) {
        Decision::Data(rt, action) => {
            if matches!(
                mtype,
                OP_CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA | OP_MAP_FETCH_NEAR_CACHE_METADATA
            ) {
                authorize_name_list(frames, principal, rt, action)
            } else {
                let name = if rt == ResourceType::Sql {
                    ""
                } else {
                    cp_or_standard_resource_name(mtype, frames)
                };
                principal.authorize(rt, name, action)
            }
        }
        Decision::Infra => true,
        Decision::Authenticated => principal.is_authenticated(),
        Decision::AdminOnly => principal.is_admin,
        // Unmapped op: fail closed — only admin may run it.
        Decision::Unknown => principal.is_admin,
    };
    if allowed {
        return None;
    }
    let mut e = error_response(
        64, // ClientProtocolErrorCodes.ACCESS_CONTROL
        "java.security.AccessControlException",
        "Permission denied",
    );
    set_correlation_id(&mut e, correlation_id(frames));
    Some(e)
}

pub(super) fn handle_auth(
    msg_type: i32,
    req: &[Frame],
    cfg: &Cfg,
    cluster: &Cluster,
) -> Option<Vec<Vec<Frame>>> {
    match msg_type {
        OP_CLIENT_AUTHENTICATION | OP_CLIENT_AUTHENTICATION_CUSTOM => {
            let Some(check) = verify_auth_frames(msg_type, req, cfg, None) else {
                return Some(vec![error_response(
                    23,
                    "java.lang.IllegalArgumentException",
                    "Malformed authentication request",
                )]);
            };
            Some(vec![auth_response_for(
                msg_type,
                cfg,
                cluster,
                check.status,
            )])
        }
        OP_CLIENT_TPC_AUTHENTICATION => {
            let mut dummy = cfg.initial_principal();
            Some(vec![handle_tpc_auth(req, cfg, None, &mut dummy)])
        }
        _ => None,
    }
}
