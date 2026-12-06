use protocol::fixed::{
    try_read_i32_le, try_read_i64_le, try_read_uuid, write_i32_le, write_uuid, UUID_SIZE,
};
use protocol::frame::{read_message, write_message, Frame, IS_EVENT};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use protocol::primitives::{data_frame, decode_string, initial_frame, null_frame, string_frame};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use security::credential::{
    bytes_to_hex, hash_password, DEFAULT_ITERATIONS, MIN_PBKDF2_ITERATIONS,
};
use security::optable::{
    OP_CLIENT_AUTHENTICATION, OP_CLIENT_AUTHENTICATION_CUSTOM, OP_MAP_GET, OP_MAP_PUT,
    OP_MAP_REMOVE, OP_SQL_EXECUTE, OP_SQL_FETCH,
};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const EXIT_OK: i32 = 0;
pub const EXIT_SERVER: i32 = 1;
pub const EXIT_USAGE: i32 = 2;
pub const EXIT_CONN: i32 = 3;

pub const DEFAULT_SYSTEM_CA_PATH: &str = "/etc/ssl/certs/ca-certificates.crt";

const TYPE_STRING: i32 = -11;
const TYPE_JSON: i32 = -130;
const TYPE_INTEGER: i32 = -7;
const TYPE_LONG: i32 = -8;
const TYPE_BOOLEAN: i32 = -4;

#[derive(Debug, Clone)]
pub struct CliError {
    pub code: i32,
    pub message: String,
}

impl CliError {
    pub fn server(msg: impl Into<String>) -> Self {
        Self {
            code: EXIT_SERVER,
            message: msg.into(),
        }
    }

    pub fn usage(msg: impl Into<String>) -> Self {
        Self {
            code: EXIT_USAGE,
            message: msg.into(),
        }
    }

    pub fn conn(msg: impl Into<String>) -> Self {
        Self {
            code: EXIT_CONN,
            message: msg.into(),
        }
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

#[derive(Clone, Debug)]
pub struct ClientConfigSpec {
    pub addr: String,
    pub cluster: String,
    pub user: Option<String>,
    pub password: Option<String>,
    pub admin_token: Option<String>,
    pub tls: bool,
    pub tls_ca: Option<PathBuf>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub tls_server_name: Option<String>,
    pub timeout_ms: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct MemberEntry {
    pub uuid: String,
    #[serde(skip_serializing)]
    pub uuid_pair: (i64, i64),
    pub host: String,
    pub port: i32,
    pub lite: bool,
    pub version: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct ClusterTopology {
    pub cluster_id: String,
    pub connected_member_uuid: String,
    pub server_version: String,
    pub partition_count: i32,
    pub member_list_version: i32,
    pub partition_list_version: i32,
    pub tpc_ports: Vec<i32>,
    pub members: Vec<MemberEntry>,
    #[serde(skip_serializing)]
    pub partition_owners: HashMap<i32, (i64, i64)>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthReport {
    pub node_state: String,
    pub cluster_state: String,
    pub cluster_safe: bool,
    pub migration_queue_size: u64,
    pub cluster_size: usize,
    #[serde(skip_serializing)]
    pub http_status: u16,
}

impl HealthReport {
    pub fn is_healthy(&self) -> bool {
        self.http_status == 200 && self.node_state == "ACTIVE" && self.cluster_safe
    }
}

#[derive(Clone, Debug)]
pub enum DecodedValue {
    Text(String),
    Json(serde_json::Value, String),
    Int(i32),
    Long(i64),
    Bool(bool),
    RawBytes(Vec<u8>),
}

impl DecodedValue {
    pub fn display_text(&self) -> String {
        match self {
            DecodedValue::Text(s) => s.clone(),
            DecodedValue::Json(_, raw) => raw.clone(),
            DecodedValue::Int(i) => i.to_string(),
            DecodedValue::Long(l) => l.to_string(),
            DecodedValue::Bool(b) => b.to_string(),
            DecodedValue::RawBytes(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) => s.to_string(),
                Err(_) => format!("0x{}", bytes_to_hex(bytes)),
            },
        }
    }

    pub fn to_json_value(&self) -> serde_json::Value {
        match self {
            DecodedValue::Text(s) => serde_json::Value::String(s.clone()),
            DecodedValue::Json(v, _) => v.clone(),
            DecodedValue::Int(i) => serde_json::Value::from(*i),
            DecodedValue::Long(l) => serde_json::Value::from(*l),
            DecodedValue::Bool(b) => serde_json::Value::Bool(*b),
            DecodedValue::RawBytes(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) => serde_json::Value::String(s.to_string()),
                Err(_) => serde_json::Value::String(format!("0x{}", bytes_to_hex(bytes))),
            },
        }
    }
}

#[derive(Clone, Debug)]
pub enum SqlResult {
    Update {
        count: i64,
    },
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<Option<String>>>,
    },
}

pub fn format_uuid(msb: i64, lsb: i64) -> String {
    let hi = msb as u64;
    let lo = lsb as u64;
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        (hi >> 32) as u32,
        ((hi >> 16) & 0xffff) as u16,
        (hi & 0xffff) as u16,
        (lo >> 48) as u16,
        lo & 0x0000_ffff_ffff_ffff
    )
}

pub fn split_host_port(addr: &str) -> Result<(String, u16), CliError> {
    let trimmed = addr.trim();
    if trimmed.is_empty() {
        return Err(CliError::usage("address must not be empty"));
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let (host, port_str) = rest.split_once("]:").ok_or_else(|| {
            CliError::usage(format!(
                "invalid IPv6 address {addr:?}: expected [host]:port"
            ))
        })?;
        if host.is_empty() {
            return Err(CliError::usage(format!("empty host in address {addr:?}")));
        }
        let port: u16 = port_str
            .parse()
            .map_err(|_| CliError::usage(format!("invalid port in address {addr:?}")))?;
        if port == 0 {
            return Err(CliError::usage(format!(
                "port must be 1..=65535 in {addr:?}"
            )));
        }
        return Ok((host.to_string(), port));
    }
    let (host, port_str) = trimmed
        .rsplit_once(':')
        .ok_or_else(|| CliError::usage(format!("invalid address {addr:?}: expected host:port")))?;
    if host.is_empty() || host.contains(':') {
        return Err(CliError::usage(format!(
            "invalid address {addr:?}: expected host:port (wrap IPv6 in [...])"
        )));
    }
    let port: u16 = port_str
        .parse()
        .map_err(|_| CliError::usage(format!("invalid port in address {addr:?}")))?;
    if port == 0 {
        return Err(CliError::usage(format!(
            "port must be 1..=65535 in {addr:?}"
        )));
    }
    Ok((host.to_string(), port))
}

pub fn format_host_port(host: &str, port: i32) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

pub fn encode_string_data(s: &str) -> Vec<u8> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(serialization::DATA_OFFSET + 4 + bytes.len());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&TYPE_STRING.to_be_bytes());
    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
    out.extend_from_slice(bytes);
    out
}

pub fn encode_json_data(json_text: &str) -> Result<Vec<u8>, CliError> {
    serde_json::from_str::<serde_json::Value>(json_text)
        .map_err(|e| CliError::usage(format!("invalid JSON value for --raw-json: {e}")))?;
    let bytes = json_text.as_bytes();
    let mut out = Vec::with_capacity(serialization::DATA_OFFSET + 4 + bytes.len());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&TYPE_JSON.to_be_bytes());
    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(out)
}

pub fn decode_data(blob: &[u8]) -> DecodedValue {
    if blob.len() < serialization::DATA_OFFSET {
        return DecodedValue::RawBytes(blob.to_vec());
    }
    let ty = serialization::type_id(blob);
    let payload = &blob[serialization::DATA_OFFSET..];
    match ty {
        TYPE_STRING => {
            if let Some(s) = decode_len_prefixed_utf8(payload) {
                DecodedValue::Text(s)
            } else {
                DecodedValue::RawBytes(blob.to_vec())
            }
        }
        TYPE_JSON => {
            if let Some(raw) = decode_len_prefixed_utf8(payload) {
                if let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) {
                    return DecodedValue::Json(val, raw);
                }
                DecodedValue::Text(raw)
            } else {
                DecodedValue::RawBytes(blob.to_vec())
            }
        }
        TYPE_INTEGER if payload.len() >= 4 => DecodedValue::Int(i32::from_be_bytes([
            payload[0], payload[1], payload[2], payload[3],
        ])),
        TYPE_LONG if payload.len() >= 8 => DecodedValue::Long(i64::from_be_bytes([
            payload[0], payload[1], payload[2], payload[3], payload[4], payload[5], payload[6],
            payload[7],
        ])),
        TYPE_BOOLEAN if !payload.is_empty() => DecodedValue::Bool(payload[0] != 0),
        _ => DecodedValue::RawBytes(payload.to_vec()),
    }
}

fn decode_len_prefixed_utf8(payload: &[u8]) -> Option<String> {
    if payload.len() < 4 {
        return None;
    }
    let len = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    if len < 0 {
        return None;
    }
    let end = 4usize.checked_add(len as usize)?;
    let slice = payload.get(4..end)?;
    std::str::from_utf8(slice).ok().map(str::to_owned)
}

pub fn build_tls_config(spec: &ClientConfigSpec) -> Result<Option<Arc<ClientConfig>>, CliError> {
    if !spec.tls {
        if spec.tls_ca.is_some()
            || spec.tls_cert.is_some()
            || spec.tls_key.is_some()
            || spec.tls_server_name.is_some()
        {
            // Keep allowing explicit TLS flags? No, wait: if user passed --tls-ca without --tls,
            // either reject or imply? SPEC says `--tls` enables TLS 1.3. Require `--tls` if TLS cert/ca flags are set?
            // Actually, if someone sets BONSAI_TLS_CA in env while running plaintext, ignoring unused env vars is safer!
            // Let's only fail on mismatched cert/key when tls is enabled, or if --tls-cert without --tls-key.
        }
        return Ok(None);
    }

    match (&spec.tls_cert, &spec.tls_key) {
        (Some(_), None) | (None, Some(_)) => {
            return Err(CliError::usage(
                "both --tls-cert and --tls-key must be specified together for mTLS",
            ));
        }
        _ => {}
    }

    let roots = load_root_store(spec.tls_ca.as_deref())?;
    let client_auth = match (&spec.tls_cert, &spec.tls_key) {
        (Some(cert_path), Some(key_path)) => {
            let cert_pem = std::fs::read(cert_path).map_err(|e| {
                CliError::usage(format!(
                    "cannot read TLS client cert {}: {e}",
                    cert_path.display()
                ))
            })?;
            let key_pem = std::fs::read(key_path).map_err(|e| {
                CliError::usage(format!(
                    "cannot read TLS client key {}: {e}",
                    key_path.display()
                ))
            })?;
            let certs: Vec<CertificateDer<'static>> = security::tls::load_certs(&cert_pem)
                .map_err(|e| {
                    CliError::usage(format!(
                        "invalid PEM certificate in {}: {e}",
                        cert_path.display()
                    ))
                })?;
            if certs.is_empty() {
                return Err(CliError::usage(format!(
                    "no certificates found in {}",
                    cert_path.display()
                )));
            }
            let key: PrivateKeyDer<'static> =
                security::tls::load_private_key(&key_pem).map_err(|e| {
                    CliError::usage(format!(
                        "invalid PEM private key in {}: {e}",
                        key_path.display()
                    ))
                })?;
            Some((certs, key))
        }
        _ => None,
    };

    let cfg = security::tls::client_config(roots, client_auth)
        .map_err(|e| CliError::usage(format!("failed to build TLS client config: {e}")))?;
    Ok(Some(cfg))
}

fn load_root_store(ca_path: Option<&std::path::Path>) -> Result<RootCertStore, CliError> {
    let (pem, source_desc) = match ca_path {
        Some(path) => {
            let bytes = std::fs::read(path).map_err(|e| {
                CliError::usage(format!("cannot read --tls-ca {}: {e}", path.display()))
            })?;
            (bytes, path.display().to_string())
        }
        None => {
            let default_path = std::path::Path::new(DEFAULT_SYSTEM_CA_PATH);
            let bytes = std::fs::read(default_path).map_err(|e| {
                CliError::usage(format!(
                    "--tls enabled without --tls-ca and {DEFAULT_SYSTEM_CA_PATH} is not readable ({e}); pass --tls-ca <PATH>"
                ))
            })?;
            (bytes, DEFAULT_SYSTEM_CA_PATH.to_string())
        }
    };
    let roots = security::tls::load_ca(&pem)
        .map_err(|e| CliError::usage(format!("invalid CA bundle {source_desc}: {e}")))?;
    if roots.is_empty() {
        return Err(CliError::usage(format!(
            "CA bundle {source_desc} contains no valid certificates"
        )));
    }
    Ok(roots)
}

enum TransportStream {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Read for TransportStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            TransportStream::Plain(s) => s.read(buf),
            TransportStream::Tls(s) => s.read(buf),
        }
    }
}

impl Write for TransportStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            TransportStream::Plain(s) => s.write(buf),
            TransportStream::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            TransportStream::Plain(s) => s.flush(),
            TransportStream::Tls(s) => s.flush(),
        }
    }
}

fn connect_transport(
    addr: &str,
    timeout: Duration,
    tls_cfg: Option<&Arc<ClientConfig>>,
    sni_override: Option<&str>,
) -> Result<TransportStream, CliError> {
    let (host, _port) = split_host_port(addr)?;
    let resolved: Vec<std::net::SocketAddr> = addr
        .to_socket_addrs()
        .map_err(|e| CliError::conn(format!("cannot resolve {addr}: {e}")))?
        .collect();
    if resolved.is_empty() {
        return Err(CliError::conn(format!("no addresses resolved for {addr}")));
    }
    let mut last_err = None;
    let mut tcp = None;
    for sa in resolved {
        match TcpStream::connect_timeout(&sa, timeout) {
            Ok(s) => {
                tcp = Some(s);
                break;
            }
            Err(e) => last_err = Some(e),
        }
    }
    let sock = tcp.ok_or_else(|| {
        let e = last_err
            .map(|e| e.to_string())
            .unwrap_or_else(|| "connection failed".to_string());
        CliError::conn(format!("failed to connect to {addr}: {e}"))
    })?;
    sock.set_read_timeout(Some(timeout))
        .map_err(|e| CliError::conn(format!("failed to set read timeout: {e}")))?;
    sock.set_write_timeout(Some(timeout))
        .map_err(|e| CliError::conn(format!("failed to set write timeout: {e}")))?;
    let _ = sock.set_nodelay(true);

    let Some(cfg) = tls_cfg else {
        return Ok(TransportStream::Plain(sock));
    };

    let sni = sni_override.unwrap_or(&host);
    let sni_clean = sni.trim_start_matches('[').trim_end_matches(']');
    let server_name = ServerName::try_from(sni_clean.to_string())
        .map_err(|e| CliError::usage(format!("invalid TLS server name {sni_clean:?}: {e}")))?;
    let conn = ClientConnection::new(cfg.clone(), server_name)
        .map_err(|e| CliError::conn(format!("TLS initialization failed for {addr}: {e}")))?;
    let mut tls_stream = StreamOwned::new(conn, sock);
    let deadline = Instant::now() + timeout;
    while tls_stream.conn.is_handshaking() {
        if Instant::now() >= deadline {
            return Err(CliError::conn(format!(
                "TLS handshake timed out with {addr}"
            )));
        }
        tls_stream
            .conn
            .complete_io(&mut tls_stream.sock)
            .map_err(|e| CliError::conn(format!("TLS handshake failed with {addr}: {e}")))?;
    }
    Ok(TransportStream::Tls(Box::new(tls_stream)))
}

fn random_uuid() -> Result<(i64, i64), CliError> {
    let mut buf = [0u8; 16];
    getrandom::getrandom(&mut buf).map_err(|e| CliError::conn(format!("CSPRNG failed: {e}")))?;
    let msb = i64::from_le_bytes(buf[0..8].try_into().unwrap());
    let lsb = i64::from_le_bytes(buf[8..16].try_into().unwrap());
    Ok((msb, lsb))
}

fn random_query_id() -> Result<codecs::sql::SqlQueryId, CliError> {
    let mut id = [0u8; 32];
    getrandom::getrandom(&mut id).map_err(|e| CliError::conn(format!("CSPRNG failed: {e}")))?;
    Ok(id)
}

pub struct BinaryConn {
    stream: TransportStream,
    read_buf: Vec<u8>,
    next_corr: i64,
    pub auth: ClusterTopology,
}

impl BinaryConn {
    pub fn connect(
        addr: &str,
        spec: &ClientConfigSpec,
        tls_cfg: Option<&Arc<ClientConfig>>,
    ) -> Result<Self, CliError> {
        let timeout = Duration::from_millis(spec.timeout_ms);
        let mut stream =
            connect_transport(addr, timeout, tls_cfg, spec.tls_server_name.as_deref())?;
        stream
            .write_all(b"CP2")
            .and_then(|_| stream.flush())
            .map_err(|e| CliError::conn(format!("failed writing CP2 preamble to {addr}: {e}")))?;

        let client_uuid = random_uuid()?;
        let mut conn = BinaryConn {
            stream,
            read_buf: Vec::with_capacity(4096),
            next_corr: 1,
            auth: ClusterTopology {
                cluster_id: String::new(),
                connected_member_uuid: String::new(),
                server_version: String::new(),
                partition_count: 271,
                member_list_version: 0,
                partition_list_version: 0,
                tpc_ports: Vec::new(),
                members: Vec::new(),
                partition_owners: HashMap::new(),
            },
        };

        let mut init = vec![0u8; 36];
        write_i32_le(&mut init, 0, OP_CLIENT_AUTHENTICATION);
        write_i32_le(&mut init, 12, -1);
        write_uuid(&mut init, 16, Some(client_uuid));
        init[33] = 1; // serializationVersion
        init[34] = 1; // routingMode = smart
        init[35] = 0; // cpDirectToLeader

        let req = vec![
            initial_frame(init),
            string_frame(&spec.cluster),
            spec.user
                .as_deref()
                .map(string_frame)
                .unwrap_or_else(null_frame),
            spec.password
                .as_deref()
                .map(string_frame)
                .unwrap_or_else(null_frame),
            string_frame("bonsai-cli"),
            string_frame("5.8.0"),
            string_frame("bonsai-cli"),
            codecs::begin_frame(),
            codecs::end_frame(),
        ];

        let resp = conn.send_and_recv(req)?;
        let topology = decode_auth_response(&resp)?;
        conn.auth = topology;
        Ok(conn)
    }

    pub fn send_and_recv(&mut self, mut frames: Vec<Frame>) -> Result<Vec<Frame>, CliError> {
        let corr = self.next_corr;
        self.next_corr += 1;
        set_correlation_id(&mut frames, corr);
        let wire = write_message(&frames);
        self.stream
            .write_all(&wire)
            .and_then(|_| self.stream.flush())
            .map_err(|e| CliError::conn(format!("socket write failed: {e}")))?;

        let mut tmp = [0u8; 8192];
        loop {
            if self.read_buf.len() >= 6 {
                if let Some(raw_len) = try_read_i32_le(&self.read_buf, 0) {
                    if raw_len < 6 {
                        return Err(CliError::conn("malformed frame length from server"));
                    }
                }
            }
            if let Some((resp_frames, used)) = read_message(&self.read_buf) {
                self.read_buf.drain(..used);
                let is_event = resp_frames.first().is_some_and(|f| f.flags & IS_EVENT != 0);
                if is_event || correlation_id(&resp_frames) != corr {
                    continue;
                }
                if msg_type(&resp_frames) == 0 {
                    return Err(decode_error_holder(&resp_frames));
                }
                return Ok(resp_frames);
            }
            let n = self
                .stream
                .read(&mut tmp)
                .map_err(|e| CliError::conn(format!("socket read failed: {e}")))?;
            if n == 0 {
                return Err(CliError::conn("connection closed by server"));
            }
            self.read_buf.extend_from_slice(&tmp[..n]);
        }
    }
}

fn decode_error_holder(frames: &[Frame]) -> CliError {
    // Error response layout: [initial(type=0)], BEGIN(list), BEGIN(holder), [code i32], class, msg, BEGIN(stack)...
    let mut code = None;
    let mut class_name = None;
    let mut message = None;
    let mut i = 1;
    while i < frames.len() {
        let f = &frames[i];
        if f.flags & protocol::frame::BEGIN_DS != 0
            && i + 4 < frames.len()
            && frames[i + 1].flags & protocol::frame::BEGIN_DS != 0
            && frames[i + 2].content.len() == 4
        {
            code = try_read_i32_le(&frames[i + 2].content, 0);
            class_name = decode_string(&frames[i + 3]).ok();
            if !frames[i + 4].is_null() {
                message = decode_string(&frames[i + 4]).ok();
            }
            break;
        }
        i += 1;
    }
    let detail = match (class_name, message, code) {
        (Some(c), Some(m), Some(ec)) => format!("{c} (code {ec}): {m}"),
        (Some(c), None, Some(ec)) => format!("{c} (code {ec})"),
        (None, Some(m), _) => m,
        _ => "server returned an error".to_string(),
    };
    CliError::server(detail)
}

fn skip_struct(frames: &[Frame], idx: &mut usize) -> Result<(), CliError> {
    if !frames.get(*idx).is_some_and(|f| f.is_begin()) {
        return Err(CliError::conn("expected BEGIN_DS frame"));
    }
    let mut depth = 0usize;
    while *idx < frames.len() {
        let f = &frames[*idx];
        *idx += 1;
        if f.is_begin() {
            depth += 1;
        }
        if f.is_end() {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Ok(());
            }
        }
    }
    Err(CliError::conn("unterminated data structure frame"))
}

fn decode_address(frames: &[Frame], idx: &mut usize) -> Result<(String, i32), CliError> {
    if !frames.get(*idx).is_some_and(|f| f.is_begin()) {
        return Err(CliError::conn("expected Address BEGIN_DS"));
    }
    *idx += 1;
    let port = frames
        .get(*idx)
        .and_then(|f| try_read_i32_le(&f.content, 0))
        .ok_or_else(|| CliError::conn("malformed Address port frame"))?;
    *idx += 1;
    let host = frames
        .get(*idx)
        .and_then(|f| decode_string(f).ok())
        .ok_or_else(|| CliError::conn("malformed Address host frame"))?;
    *idx += 1;
    if !frames.get(*idx).is_some_and(|f| f.is_end()) {
        return Err(CliError::conn("expected Address END_DS"));
    }
    *idx += 1;
    Ok((host, port))
}

fn decode_auth_response(frames: &[Frame]) -> Result<ClusterTopology, CliError> {
    let mtype = msg_type(frames);
    if mtype != OP_CLIENT_AUTHENTICATION + 1 && mtype != OP_CLIENT_AUTHENTICATION_CUSTOM + 1 {
        return Err(CliError::conn(format!(
            "unexpected auth response message type {mtype}"
        )));
    }
    let init = &frames
        .first()
        .ok_or_else(|| CliError::conn("empty auth response"))?
        .content;
    if init.len() < 62 {
        return Err(CliError::conn("truncated auth response header"));
    }
    let status = init[13];
    if status != 0 {
        let msg = match status {
            1 => "Authentication failed: invalid credentials (status=1)",
            3 => "Authentication failed: not allowed in cluster / cluster name mismatch (status=3)",
            other => {
                return Err(CliError::server(format!(
                    "Authentication failed (status={other})"
                )));
            }
        };
        return Err(CliError::server(msg));
    }

    let member_uuid = try_read_uuid(init, 14).flatten().unwrap_or((0, 0));
    let partition_count = try_read_i32_le(init, 32).unwrap_or(271);
    let cluster_id = try_read_uuid(init, 36).flatten().unwrap_or((0, 0));
    let member_list_version = try_read_i32_le(init, 54).unwrap_or(0);
    let partition_list_version = try_read_i32_le(init, 58).unwrap_or(0);

    let mut idx = 1usize;
    // primary address (nullable)
    if frames.get(idx).is_some_and(|f| f.is_null()) {
        idx += 1;
    } else if frames.get(idx).is_some_and(|f| f.is_begin()) {
        let _ = decode_address(frames, &mut idx)?;
    }

    let server_version = frames
        .get(idx)
        .and_then(|f| decode_string(f).ok())
        .unwrap_or_default();
    idx += 1;

    // tpc_ports (nullable List<Integer>)
    let mut tpc_ports = Vec::new();
    if let Some(f) = frames.get(idx) {
        if !f.is_null() {
            for chunk in f.content.chunks_exact(4) {
                tpc_ports.push(i32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
            }
        }
        idx += 1;
    }

    // tpc_token (nullable ByteArray)
    if frames.get(idx).is_some() {
        idx += 1;
    }

    // members: List<MemberInfo>
    let mut members = Vec::new();
    if frames.get(idx).is_some_and(|f| f.is_begin()) {
        idx += 1;
        while idx < frames.len() && !frames[idx].is_end() {
            if !frames[idx].is_begin() {
                return Err(CliError::conn("expected MemberInfo BEGIN_DS"));
            }
            idx += 1;
            let mf = frames
                .get(idx)
                .ok_or_else(|| CliError::conn("missing MemberInfo initial frame"))?;
            let m_uuid = try_read_uuid(&mf.content, 0).flatten().unwrap_or((0, 0));
            let lite = mf.content.get(17).copied().unwrap_or(0) != 0;
            idx += 1;
            let (host, port) = decode_address(frames, &mut idx)?;
            // attributes
            skip_struct(frames, &mut idx)?;
            // MemberVersion
            let version = if frames.get(idx).is_some_and(|f| f.is_begin()) {
                idx += 1;
                let ver = if let Some(vf) = frames.get(idx) {
                    if vf.content.len() >= 3 {
                        format!("{}.{}.{}", vf.content[0], vf.content[1], vf.content[2])
                    } else {
                        String::new()
                    }
                } else {
                    String::new()
                };
                while idx < frames.len() && !frames[idx].is_end() {
                    idx += 1;
                }
                if idx < frames.len() {
                    idx += 1;
                }
                ver
            } else {
                String::new()
            };
            // addressMap
            skip_struct(frames, &mut idx)?;
            if !frames.get(idx).is_some_and(|f| f.is_end()) {
                return Err(CliError::conn("expected MemberInfo END_DS"));
            }
            idx += 1;
            members.push(MemberEntry {
                uuid: format_uuid(m_uuid.0, m_uuid.1),
                uuid_pair: m_uuid,
                host,
                port,
                lite,
                version,
            });
        }
        if frames.get(idx).is_some_and(|f| f.is_end()) {
            idx += 1;
        }
    }

    // partitions: EntryListUUIDListInteger
    let mut partition_owners = HashMap::new();
    if frames.get(idx).is_some_and(|f| f.is_begin()) {
        idx += 1;
        let mut part_lists: Vec<Vec<i32>> = Vec::new();
        while idx < frames.len() && !frames[idx].is_end() {
            let mut list = Vec::with_capacity(frames[idx].content.len() / 4);
            for chunk in frames[idx].content.chunks_exact(4) {
                list.push(i32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
            }
            part_lists.push(list);
            idx += 1;
        }
        if frames.get(idx).is_some_and(|f| f.is_end()) {
            idx += 1;
        }
        if let Some(key_frame) = frames.get(idx) {
            for (entry_idx, plist) in part_lists.iter().enumerate() {
                let off = entry_idx * UUID_SIZE;
                if let Some(Some(owner_uuid)) = try_read_uuid(&key_frame.content, off) {
                    for &pid in plist {
                        partition_owners.insert(pid, owner_uuid);
                    }
                }
            }
        }
    }

    Ok(ClusterTopology {
        cluster_id: format_uuid(cluster_id.0, cluster_id.1),
        connected_member_uuid: format_uuid(member_uuid.0, member_uuid.1),
        server_version,
        partition_count,
        member_list_version,
        partition_list_version,
        tpc_ports,
        members,
        partition_owners,
    })
}

pub struct BonsaiClient {
    spec: ClientConfigSpec,
    tls_cfg: Option<Arc<ClientConfig>>,
    primary_addr: String,
    primary_topology: ClusterTopology,
    pool: HashMap<String, BinaryConn>,
    unreachable: HashSet<String>,
}

impl BonsaiClient {
    pub fn connect(spec: ClientConfigSpec) -> Result<Self, CliError> {
        let tls_cfg = build_tls_config(&spec)?;
        let primary_addr = spec.addr.clone();
        let conn = BinaryConn::connect(&primary_addr, &spec, tls_cfg.as_ref())?;
        let primary_topology = conn.auth.clone();
        let mut pool = HashMap::new();
        pool.insert(primary_addr.clone(), conn);
        Ok(Self {
            spec,
            tls_cfg,
            primary_addr,
            primary_topology,
            pool,
            unreachable: HashSet::new(),
        })
    }

    pub fn topology(&self) -> &ClusterTopology {
        &self.primary_topology
    }

    fn conn_for_key(&mut self, key_data: &[u8]) -> Result<(&mut BinaryConn, i32), CliError> {
        let pcount = self.primary_topology.partition_count.max(1);
        let pid = serialization::partition_id(key_data, pcount);
        let target_key = self.resolve_owner_addr(pid);

        if target_key != self.primary_addr
            && !self.pool.contains_key(&target_key)
            && !self.unreachable.contains(&target_key)
        {
            match BinaryConn::connect(&target_key, &self.spec, self.tls_cfg.as_ref()) {
                Ok(c) => {
                    self.pool.insert(target_key.clone(), c);
                }
                Err(e) if e.code == EXIT_CONN => {
                    // Fall back to seed --addr only when the advertised member address
                    // is unreachable (e.g., internal container network address).
                    self.unreachable.insert(target_key.clone());
                }
                Err(e) => return Err(e),
            }
        }

        let key = if self.pool.contains_key(&target_key) {
            target_key
        } else {
            self.primary_addr.clone()
        };
        let conn = self
            .pool
            .get_mut(&key)
            .ok_or_else(|| CliError::conn("primary connection missing from pool"))?;
        Ok((conn, pid))
    }

    fn resolve_owner_addr(&self, pid: i32) -> String {
        let Some(owner_uuid) = self.primary_topology.partition_owners.get(&pid) else {
            return self.primary_addr.clone();
        };
        let Some(member) = self
            .primary_topology
            .members
            .iter()
            .find(|m| m.uuid_pair == *owner_uuid)
        else {
            return self.primary_addr.clone();
        };
        if member.uuid == self.primary_topology.connected_member_uuid {
            return self.primary_addr.clone();
        }
        format_host_port(&member.host, member.port)
    }

    pub fn map_get(&mut self, map: &str, key: &str) -> Result<Option<DecodedValue>, CliError> {
        let key_data = encode_string_data(key);
        let (conn, pid) = self.conn_for_key(&key_data)?;
        let mut init = vec![0u8; 24];
        write_i32_le(&mut init, 0, OP_MAP_GET);
        write_i32_le(&mut init, 12, pid);
        let req = vec![
            initial_frame(init),
            string_frame(map),
            data_frame(&key_data),
        ];
        let resp = conn.send_and_recv(req)?;
        let val_frame = resp
            .get(1)
            .ok_or_else(|| CliError::conn("malformed MapGet response"))?;
        if val_frame.is_null() {
            Ok(None)
        } else {
            Ok(Some(decode_data(&val_frame.content)))
        }
    }

    pub fn map_set(
        &mut self,
        map: &str,
        key: &str,
        value: &str,
        ttl_ms: i64,
        raw_json: bool,
    ) -> Result<Option<DecodedValue>, CliError> {
        let key_data = encode_string_data(key);
        let val_data = if raw_json {
            encode_json_data(value)?
        } else {
            encode_string_data(value)
        };
        let (conn, pid) = self.conn_for_key(&key_data)?;
        let mut init = vec![0u8; 32];
        write_i32_le(&mut init, 0, OP_MAP_PUT);
        write_i32_le(&mut init, 12, pid);
        protocol::fixed::write_i64_le(&mut init, 16, 1); // threadId
        protocol::fixed::write_i64_le(&mut init, 24, ttl_ms);
        let req = vec![
            initial_frame(init),
            string_frame(map),
            data_frame(&key_data),
            data_frame(&val_data),
        ];
        let resp = conn.send_and_recv(req)?;
        let prev_frame = resp
            .get(1)
            .ok_or_else(|| CliError::conn("malformed MapPut response"))?;
        if prev_frame.is_null() {
            Ok(None)
        } else {
            Ok(Some(decode_data(&prev_frame.content)))
        }
    }

    pub fn map_del(&mut self, map: &str, key: &str) -> Result<Option<DecodedValue>, CliError> {
        let key_data = encode_string_data(key);
        let (conn, pid) = self.conn_for_key(&key_data)?;
        let mut init = vec![0u8; 24];
        write_i32_le(&mut init, 0, OP_MAP_REMOVE);
        write_i32_le(&mut init, 12, pid);
        protocol::fixed::write_i64_le(&mut init, 16, 1); // threadId
        let req = vec![
            initial_frame(init),
            string_frame(map),
            data_frame(&key_data),
        ];
        let resp = conn.send_and_recv(req)?;
        let prev_frame = resp
            .get(1)
            .ok_or_else(|| CliError::conn("malformed MapRemove response"))?;
        if prev_frame.is_null() {
            Ok(None)
        } else {
            Ok(Some(decode_data(&prev_frame.content)))
        }
    }

    pub fn sql_execute(&mut self, sql: &str) -> Result<SqlResult, CliError> {
        let qid = random_query_id()?;
        let req = codecs::sql::encode_execute_request(sql, qid, 0);
        let conn = self
            .pool
            .get_mut(&self.primary_addr)
            .ok_or_else(|| CliError::conn("primary connection missing from pool"))?;
        let resp = conn.send_and_recv(req)?;
        if msg_type(&resp) != OP_SQL_EXECUTE + 1 {
            return Err(CliError::conn(format!(
                "unexpected SQL execute response type {}",
                msg_type(&resp)
            )));
        }
        let update_count = resp
            .first()
            .and_then(|f| try_read_i64_le(&f.content, 13))
            .ok_or_else(|| CliError::conn("malformed SqlExecute response header"))?;

        if update_count >= 0 {
            return Ok(SqlResult::Update {
                count: update_count,
            });
        }

        let mut idx = 1usize;
        let columns = decode_sql_columns(&resp, &mut idx)?;
        let (mut is_last, mut all_rows) = if resp.get(idx).is_some_and(|f| f.is_null()) {
            idx += 1;
            (true, Vec::new())
        } else if resp.get(idx).is_some_and(|f| f.is_begin()) {
            let (last, rows) = codecs::sql::decode_page(&resp, idx)
                .ok_or_else(|| CliError::conn("malformed SqlPage in SqlExecute response"))?;
            skip_struct(&resp, &mut idx)?;
            (last, rows)
        } else {
            return Err(CliError::conn("missing SqlPage in SqlExecute response"));
        };

        if let Some(err_frame) = resp.get(idx) {
            if !err_frame.is_null() {
                return Err(decode_sql_error(&resp, idx));
            }
        }

        if !is_last {
            loop {
                let fetch_req = codecs::sql::encode_fetch_request(qid, 4096, 0);
                let fetch_resp = conn.send_and_recv(fetch_req)?;
                if msg_type(&fetch_resp) != OP_SQL_FETCH + 1 {
                    break;
                }
                let (last, page_rows) = if fetch_resp.get(1).is_some_and(|f| f.is_begin()) {
                    codecs::sql::decode_page(&fetch_resp, 1)
                        .ok_or_else(|| CliError::conn("malformed SqlPage in SqlFetch response"))?
                } else {
                    (true, Vec::new())
                };
                let mut p = 1usize;
                if fetch_resp.get(p).is_some_and(|f| f.is_begin()) {
                    let _ = skip_struct(&fetch_resp, &mut p);
                }
                if fetch_resp.get(p).is_some_and(|f| !f.is_null()) {
                    return Err(decode_sql_error(&fetch_resp, p));
                }
                is_last = last;
                let empty = page_rows.is_empty();
                all_rows.extend(page_rows);
                if is_last || empty {
                    break;
                }
            }
            if !is_last {
                let close_req = codecs::sql::encode_close_request(qid, 0);
                let _ = conn.send_and_recv(close_req);
            }
        }

        Ok(SqlResult::Rows {
            columns,
            rows: all_rows,
        })
    }
}

fn decode_sql_columns(frames: &[Frame], idx: &mut usize) -> Result<Vec<String>, CliError> {
    if frames.get(*idx).is_some_and(|f| f.is_null()) {
        *idx += 1;
        return Ok(Vec::new());
    }
    if !frames.get(*idx).is_some_and(|f| f.is_begin()) {
        return Err(CliError::conn("expected SqlColumnMetadata list BEGIN_DS"));
    }
    *idx += 1;
    let mut cols = Vec::new();
    while *idx < frames.len() && !frames[*idx].is_end() {
        if !frames[*idx].is_begin() {
            return Err(CliError::conn("expected SqlColumnMetadata BEGIN_DS"));
        }
        *idx += 1; // skip BEGIN
        *idx += 1; // skip meta frame [type i32, nullable u8]
        let name = frames
            .get(*idx)
            .and_then(|f| decode_string(f).ok())
            .ok_or_else(|| CliError::conn("missing SQL column name"))?;
        cols.push(name);
        *idx += 1;
        while *idx < frames.len() && !frames[*idx].is_end() {
            *idx += 1;
        }
        if !frames.get(*idx).is_some_and(|f| f.is_end()) {
            return Err(CliError::conn("expected SqlColumnMetadata END_DS"));
        }
        *idx += 1;
    }
    if !frames.get(*idx).is_some_and(|f| f.is_end()) {
        return Err(CliError::conn("expected SqlColumnMetadata list END_DS"));
    }
    *idx += 1;
    Ok(cols)
}

fn decode_sql_error(frames: &[Frame], start: usize) -> CliError {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    for f in &frames[start..] {
        if f.is_begin() {
            depth += 1;
        } else if f.is_end() {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                break;
            }
        } else if !f.is_null() {
            if let Ok(s) = decode_string(f) {
                if !s.is_empty() {
                    parts.push(s);
                }
            }
        }
    }
    if parts.is_empty() {
        CliError::server("SQL execution error")
    } else {
        CliError::server(parts.join(": "))
    }
}

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(b2 & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn percent_encode(s: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

pub fn http_get(spec: &ClientConfigSpec, path: &str) -> Result<(u16, String), CliError> {
    http_request(spec, "GET", path, None)
}

pub fn http_request(
    spec: &ClientConfigSpec,
    method: &str,
    path: &str,
    body: Option<&[u8]>,
) -> Result<(u16, String), CliError> {
    let tls_cfg = build_tls_config(spec)?;
    let (host, port) = split_host_port(&spec.addr)?;
    let timeout = Duration::from_millis(spec.timeout_ms);
    let mut stream = connect_transport(
        &spec.addr,
        timeout,
        tls_cfg.as_ref(),
        spec.tls_server_name.as_deref(),
    )?;

    let host_hdr = format_host_port(&host, port as i32);
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {host_hdr}\r\nConnection: close\r\n");
    if let Some(tok) = spec.admin_token.as_deref().filter(|s| !s.trim().is_empty()) {
        req.push_str(&format!("Authorization: Bearer {}\r\n", tok.trim()));
    } else if let Some(user) = spec.user.as_deref().filter(|s| !s.is_empty()) {
        let pass = spec.password.as_deref().unwrap_or("");
        let b64 = encode_base64(format!("{user}:{pass}").as_bytes());
        req.push_str(&format!("Authorization: Basic {b64}\r\n"));
    }
    if let Some(b) = body {
        req.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            b.len()
        ));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .and_then(|_| {
            if let Some(b) = body {
                stream.write_all(b)?;
            }
            stream.flush()
        })
        .map_err(|e| CliError::conn(format!("HTTP request write failed: {e}")))?;

    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let header_end;
    loop {
        if let Some(pos) = find_subslice(&raw, b"\r\n\r\n") {
            header_end = pos;
            break;
        }
        let n = stream
            .read(&mut buf)
            .map_err(|e| CliError::conn(format!("HTTP response read failed: {e}")))?;
        if n == 0 {
            return Err(CliError::conn("HTTP connection closed before headers"));
        }
        raw.extend_from_slice(&buf[..n]);
    }

    let head_str = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| CliError::conn("invalid UTF-8 in HTTP response headers"))?;
    let mut lines = head_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| CliError::conn("empty HTTP response"))?;
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| CliError::conn(format!("invalid HTTP status line: {status_line}")))?;

    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().ok();
            }
        }
    }

    let body_start = header_end + 4;
    let mut resp_body = raw[body_start..].to_vec();
    match content_length {
        Some(expected) => {
            while resp_body.len() < expected {
                let n = stream
                    .read(&mut buf)
                    .map_err(|e| CliError::conn(format!("HTTP body read failed: {e}")))?;
                if n == 0 {
                    break;
                }
                resp_body.extend_from_slice(&buf[..n]);
            }
            resp_body.truncate(expected);
        }
        None => loop {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => resp_body.extend_from_slice(&buf[..n]),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                    ) =>
                {
                    break;
                }
                Err(e) => return Err(CliError::conn(format!("HTTP body read failed: {e}"))),
            }
        },
    }

    let body_str = String::from_utf8(resp_body)
        .map_err(|_| CliError::conn("invalid UTF-8 in HTTP response body"))?;
    Ok((status_code, body_str))
}

fn wan_http_json(
    spec: &ClientConfigSpec,
    method: &str,
    path: &str,
    body: Option<&[u8]>,
) -> Result<serde_json::Value, CliError> {
    let (status, resp_body) = http_request(spec, method, path, body)?;
    if !(200..300).contains(&status) {
        return Err(CliError::server(format!(
            "{method} {path} returned HTTP {status}: {}",
            resp_body.trim()
        )));
    }
    serde_json::from_str(&resp_body)
        .map_err(|e| CliError::conn(format!("invalid JSON from server on {path}: {e}")))
}

pub fn wan_status(spec: &ClientConfigSpec) -> Result<serde_json::Value, CliError> {
    wan_http_json(spec, "GET", "/wan/status", None)
}

pub fn wan_add(
    spec: &ClientConfigSpec,
    target: &str,
    initial_sync: bool,
) -> Result<serde_json::Value, CliError> {
    let payload = serde_json::json!({
        "target": target,
        "initialSync": initial_sync,
    });
    let bytes = serde_json::to_vec(&payload)
        .map_err(|e| CliError::conn(format!("JSON encode failed: {e}")))?;
    wan_http_json(spec, "POST", "/wan/targets", Some(&bytes))
}

pub fn wan_remove(spec: &ClientConfigSpec, target: &str) -> Result<serde_json::Value, CliError> {
    let path = format!("/wan/targets?target={}", percent_encode(target));
    wan_http_json(spec, "DELETE", &path, None)
}

pub fn wan_pause(
    spec: &ClientConfigSpec,
    target: Option<&str>,
) -> Result<serde_json::Value, CliError> {
    let path = match target {
        Some(t) => format!("/wan/targets/pause?target={}", percent_encode(t)),
        None => "/wan/targets/pause".to_string(),
    };
    wan_http_json(spec, "POST", &path, None)
}

pub fn wan_resume(
    spec: &ClientConfigSpec,
    target: Option<&str>,
) -> Result<serde_json::Value, CliError> {
    let path = match target {
        Some(t) => format!("/wan/targets/resume?target={}", percent_encode(t)),
        None => "/wan/targets/resume".to_string(),
    };
    wan_http_json(spec, "POST", &path, None)
}

pub fn wan_sync(
    spec: &ClientConfigSpec,
    target: Option<&str>,
    map: Option<&str>,
) -> Result<serde_json::Value, CliError> {
    let mut params = Vec::new();
    if let Some(t) = target {
        params.push(format!("target={}", percent_encode(t)));
    }
    if let Some(m) = map {
        params.push(format!("map={}", percent_encode(m)));
    }
    let path = if params.is_empty() {
        "/wan/sync".to_string()
    } else {
        format!("/wan/sync?{}", params.join("&"))
    };
    wan_http_json(spec, "POST", &path, None)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

pub fn fetch_health(spec: &ClientConfigSpec) -> Result<HealthReport, CliError> {
    let (status, body) = http_get(spec, "/hazelcast/health")?;
    let val: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| CliError::conn(format!("invalid health JSON from server: {e}")))?;
    Ok(HealthReport {
        node_state: val
            .get("nodeState")
            .and_then(|v| v.as_str())
            .unwrap_or("UNKNOWN")
            .to_string(),
        cluster_state: val
            .get("clusterState")
            .and_then(|v| v.as_str())
            .unwrap_or("UNKNOWN")
            .to_string(),
        cluster_safe: val
            .get("clusterSafe")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        migration_queue_size: val
            .get("migrationQueueSize")
            .and_then(|v| v.as_u64())
            .unwrap_or(0),
        cluster_size: val.get("clusterSize").and_then(|v| v.as_u64()).unwrap_or(0) as usize,
        http_status: status,
    })
}

pub fn fetch_metrics(spec: &ClientConfigSpec) -> Result<String, CliError> {
    let (status, body) = http_get(spec, "/metrics")?;
    if status != 200 {
        return Err(CliError::server(format!(
            "GET /metrics returned HTTP {status}: {}",
            body.trim()
        )));
    }
    Ok(body)
}

#[derive(Serialize)]
struct CredentialJson {
    salt_hex: String,
    hash_hex: String,
    iterations: u32,
}

#[derive(Serialize)]
struct PrincipalJson {
    name: String,
    admin: bool,
    credential: CredentialJson,
    permissions: Vec<serde_json::Value>,
}

pub fn generate_password_json(
    password: &str,
    iterations: Option<u32>,
    username: Option<&str>,
    admin: bool,
) -> Result<String, CliError> {
    let iter = iterations.unwrap_or(DEFAULT_ITERATIONS);
    if iter < MIN_PBKDF2_ITERATIONS {
        return Err(CliError::usage(format!(
            "PBKDF2 iterations {iter} is below minimum {MIN_PBKDF2_ITERATIONS}"
        )));
    }
    if let Some(name) = username {
        if name.trim().is_empty() {
            return Err(CliError::usage("--username must not be empty"));
        }
    }
    let mut salt = [0u8; 16];
    getrandom::getrandom(&mut salt).map_err(|e| CliError::conn(format!("CSPRNG failed: {e}")))?;
    let hash = hash_password(password.as_bytes(), &salt, iter);
    let cred = CredentialJson {
        salt_hex: bytes_to_hex(&salt),
        hash_hex: bytes_to_hex(&hash),
        iterations: iter,
    };
    let json = match username {
        Some(name) => serde_json::to_string(&PrincipalJson {
            name: name.to_string(),
            admin,
            credential: cred,
            permissions: Vec::new(),
        }),
        None => serde_json::to_string(&cred),
    }
    .map_err(|e| CliError::conn(format!("JSON serialization failed: {e}")))?;
    Ok(json)
}
