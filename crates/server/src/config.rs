//! Unified server configuration: CLI flags, strict TOML parser, environment
//! overlay, fail-fast validation, and bootstrap [`ClusterPlan`] resolution.
//!
//! Precedence (highest to lowest):
//!   CLI flags > Environment variables > TOML config file > Built-in defaults.

use crate::map_store::{InitialLoadMode, MapStoreConfig, MapStoreKind, WriteMode};
use crate::membership::{default_quorum, MemberInfo};
use crate::migration::MergePolicy;
use crate::wan_thread::{Backpressure, WanConfig, WanOptions, DEFAULT_WAN_PORT};
use clap::{parser::ValueSource, Arg, ArgAction, Command};
use persistence::Durability;
use security::tls::{self, MemberTls, TlsAcceptor, TlsMode};
use security::SecurityContext;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::net::{IpAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use store::WanMergePolicy;

pub const DEFAULT_BIND_HOST: &str = "127.0.0.1";
pub const DEFAULT_CLIENT_PORT: u16 = 5701;
pub const DEFAULT_MEMBER_PORT: u16 = 7701;
pub const DEFAULT_TPC_BASE_PORT: u16 = 12000;
pub const DEFAULT_CLUSTER_NAME: &str = "dev";
pub const DEFAULT_BACKUPS: usize = 1;
pub const DEFAULT_HB_INTERVAL_MS: u64 = 500;
pub const DEFAULT_HB_TIMEOUT_MS: u64 = 3000;
pub const DEFAULT_DISCOVER_WAIT_MS: u64 = 2000;
pub const DEFAULT_DISCOVER_INTERVAL_MS: u64 = 2000;
pub const DEFAULT_SHUTDOWN_DRAIN_MS: u64 = 5000;
pub const DEFAULT_SHUTDOWN_WAN_TIMEOUT_MS: u64 = 5000;
pub const DEFAULT_PERSISTENCE_FLUSH_MS: u64 = 10;
pub const DEFAULT_PERSISTENCE_SNAPSHOT_MB: u64 = 64;
pub const DEFAULT_AUTH_THREADS: usize = 4;
pub const DEFAULT_WAN_DIR: &str = "./wan-data";
pub const DEFAULT_WAN_BATCH: usize = 256;
pub const DEFAULT_WAN_QUEUE_MB: u64 = 256;
pub const DEFAULT_WAN_POLL_MS: u64 = 50;

/// Validation, TOML, env, or CLI configuration error (maps to exit code `2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    pub line: Option<usize>,
    pub message: String,
}

impl ConfigError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            line: None,
            message: message.into(),
        }
    }

    pub fn at_line(line: usize, message: impl Into<String>) -> Self {
        Self {
            line: Some(line),
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.line {
            Some(line) => write!(f, "configuration error at line {line}: {}", self.message),
            None => write!(f, "configuration error: {}", self.message),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Outcome of CLI argument parsing.
#[derive(Debug, Clone)]
pub enum CliAction {
    Run(Box<ServerConfig>),
    Help(String),
    Version(String),
}

/// Parsed `[cluster] peers` entry before port inference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerSpec {
    pub host: String,
    pub client_port: Option<u16>,
    pub member_port: Option<u16>,
}

/// Peer entry with resolved client and member ports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPeer {
    pub host: String,
    pub client_port: u16,
    pub member_port: u16,
}

/// Global store memory eviction policy when `max_memory` is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GlobalEvictionPolicy {
    #[default]
    None,
    Lru,
    Lfu,
    Reject,
}

impl GlobalEvictionPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Lru => "lru",
            Self::Lfu => "lfu",
            Self::Reject => "reject",
        }
    }
}

/// Structured log output format (`--log-format` / `BONSAI_LOG_FORMAT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl LogFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }
}

/// Structured log verbosity level (`--log-level` / `BONSAI_LOG_LEVEL`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, PartialOrd, Ord)]
pub enum LogLevel {
    Error = 0,
    Warn = 1,
    #[default]
    Info = 2,
    Debug = 3,
    Trace = 4,
}

impl LogLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
            Self::Trace => "TRACE",
        }
    }
}

const MAX_MC_EVENTS: usize = 1024;

/// Runtime diagnostics configuration managed via Management Center `MC*` ops.
#[derive(Debug, Clone, PartialEq)]
pub struct McDiagnosticsConfig {
    pub enabled: bool,
    pub include_epoch_time: bool,
    pub max_rolled_file_size_in_mb: f32,
    pub max_rolled_file_count: i32,
    pub auto_off_duration_in_minutes: i32,
    pub output_type: String,
    pub file_name_prefix: String,
    pub directory: String,
    pub properties: Vec<(String, String)>,
}

impl Default for McDiagnosticsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            include_epoch_time: true,
            max_rolled_file_size_in_mb: 50.0,
            max_rolled_file_count: 10,
            auto_off_duration_in_minutes: -1,
            output_type: "FILE".to_string(),
            file_name_prefix: "diagnostics".to_string(),
            directory: ".".to_string(),
            properties: Vec::new(),
        }
    }
}

/// Event entry queued for `MCPollMCEvents`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McEventRecord {
    pub timestamp: i64,
    pub event_type: i32,
    pub data_json: String,
}

/// Mutable state shared across Management Center `MC*` handlers and `/ui`.
#[derive(Debug, Clone, Default)]
pub struct McRuntimeInner {
    pub cluster_state: u8,
    pub mc_config_etag: Option<String>,
    pub mc_bw_list_mode: i32,
    pub mc_bw_list_entries: Vec<String>,
    pub diagnostics: McDiagnosticsConfig,
    pub mc_events: VecDeque<McEventRecord>,
}

/// Thread-safe Management Center runtime state shared across `Cfg` and handlers.
#[derive(Debug, Default)]
pub struct McRuntimeState {
    inner: Mutex<McRuntimeInner>,
}

impl McRuntimeState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cluster_state(&self) -> u8 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cluster_state
    }

    pub fn cluster_state_name(&self) -> &'static str {
        match self.cluster_state() {
            0 => "ACTIVE",
            1 => "NO_MIGRATION",
            2 => "FROZEN",
            3 => "PASSIVE",
            4 => "IN_TRANSITION",
            _ => "ACTIVE",
        }
    }

    /// Update cluster state (`0=ACTIVE`, `1=NO_MIGRATION`, `2=FROZEN`, `3=PASSIVE`).
    pub fn set_cluster_state(&self, state: u8) -> Result<(), u8> {
        if state > 3 {
            return Err(state);
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.cluster_state = state;
        Ok(())
    }

    pub fn mc_config_etag(&self) -> Option<String> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .mc_config_etag
            .clone()
    }

    pub fn matches_mc_config(&self, etag: &str) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .mc_config_etag
            .as_deref()
            == Some(etag)
    }

    pub fn apply_mc_config(&self, etag: String, bw_list_mode: i32, bw_list_entries: Vec<String>) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.mc_config_etag = Some(etag);
        g.mc_bw_list_mode = bw_list_mode;
        g.mc_bw_list_entries = bw_list_entries;
    }

    pub fn push_event(&self, event: McEventRecord) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        while g.mc_events.len() >= MAX_MC_EVENTS {
            g.mc_events.pop_front();
        }
        g.mc_events.push_back(event);
    }

    pub fn poll_events(&self) -> Vec<McEventRecord> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.mc_events.drain(..).collect()
    }

    pub fn diagnostics_config(&self) -> McDiagnosticsConfig {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .diagnostics
            .clone()
    }

    pub fn update_diagnostics_config(&self, cfg: McDiagnosticsConfig) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.diagnostics = cfg;
    }

    pub fn with_inner<R>(&self, f: impl FnOnce(&mut McRuntimeInner) -> R) -> R {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut g)
    }
}

#[derive(Debug, Clone)]
pub struct ServerSection {
    pub bind_host: String,
    pub advertise_host: Option<String>,
    pub client_port: Option<u16>,
    pub member_port: Option<u16>,
    pub tpc_base_port: Option<u16>,
    pub cores: Option<usize>,
    pub shutdown_drain_ms: u64,
    pub shutdown_wan_timeout_ms: u64,
    pub verify_partition: bool,
    pub max_memory: Option<u64>,
    pub eviction_policy: Option<GlobalEvictionPolicy>,
    pub log_format: LogFormat,
    pub log_level: LogLevel,
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            bind_host: DEFAULT_BIND_HOST.to_string(),
            advertise_host: None,
            client_port: None,
            member_port: None,
            tpc_base_port: None,
            cores: None,
            shutdown_drain_ms: DEFAULT_SHUTDOWN_DRAIN_MS,
            shutdown_wan_timeout_ms: DEFAULT_SHUTDOWN_WAN_TIMEOUT_MS,
            verify_partition: false,
            max_memory: None,
            eviction_policy: None,
            log_format: LogFormat::Text,
            log_level: LogLevel::Info,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClusterSection {
    pub name: String,
    pub members: usize,
    pub member_index: Option<usize>,
    pub peers: Vec<PeerSpec>,
    pub discover_dns: Option<String>,
    pub discover_wait_ms: u64,
    pub discover_interval_ms: u64,
    pub backups: usize,
    pub quorum: Option<usize>,
    pub hb_interval_ms: u64,
    pub hb_timeout_ms: u64,
    pub merge_policy: MergePolicy,
}

impl Default for ClusterSection {
    fn default() -> Self {
        Self {
            name: DEFAULT_CLUSTER_NAME.to_string(),
            members: 1,
            member_index: None,
            peers: Vec::new(),
            discover_dns: None,
            discover_wait_ms: DEFAULT_DISCOVER_WAIT_MS,
            discover_interval_ms: DEFAULT_DISCOVER_INTERVAL_MS,
            backups: DEFAULT_BACKUPS,
            quorum: None,
            hb_interval_ms: DEFAULT_HB_INTERVAL_MS,
            hb_timeout_ms: DEFAULT_HB_TIMEOUT_MS,
            merge_policy: MergePolicy::LatestUpdate,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct CpSection {
    pub enabled: bool,
    pub group_size: Option<usize>,
    pub dir: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct PersistenceSection {
    pub mode: Durability,
    pub dir: Option<PathBuf>,
    pub flush_ms: u64,
    pub snapshot_mb: u64,
}

impl Default for PersistenceSection {
    fn default() -> Self {
        Self {
            mode: Durability::None,
            dir: None,
            flush_ms: DEFAULT_PERSISTENCE_FLUSH_MS,
            snapshot_mb: DEFAULT_PERSISTENCE_SNAPSHOT_MB,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SecuritySection {
    pub tls_mode: TlsMode,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub tls_ca: Option<PathBuf>,
    pub tls_client_ca: Option<PathBuf>,
    pub config: Option<PathBuf>,
    pub auth_threads: usize,
    pub user: Option<String>,
    pub pass: Option<String>,
    pub admin_token: Option<String>,
}

impl Default for SecuritySection {
    fn default() -> Self {
        Self {
            tls_mode: TlsMode::Disabled,
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
            tls_client_ca: None,
            config: None,
            auth_threads: DEFAULT_AUTH_THREADS,
            user: None,
            pass: None,
            admin_token: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WanSection {
    pub enabled: bool,
    pub port: u16,
    pub targets: Vec<String>,
    pub dir: PathBuf,
    pub batch: usize,
    pub queue_mb: u64,
    pub backpressure: Backpressure,
    pub poll_ms: u64,
    pub tls_mode: TlsMode,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub tls_ca: Option<PathBuf>,
    pub token: Option<String>,
    pub merge_policy: WanMergePolicy,
    pub initial_sync: bool,
    pub compression: bool,
    pub delta_encoding: bool,
}

impl Default for WanSection {
    fn default() -> Self {
        Self {
            enabled: false,
            port: DEFAULT_WAN_PORT,
            targets: Vec::new(),
            dir: PathBuf::from(DEFAULT_WAN_DIR),
            batch: DEFAULT_WAN_BATCH,
            queue_mb: DEFAULT_WAN_QUEUE_MB,
            backpressure: Backpressure::Throw,
            poll_ms: DEFAULT_WAN_POLL_MS,
            tls_mode: TlsMode::Disabled,
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
            token: None,
            merge_policy: WanMergePolicy::LatestUpdate,
            initial_sync: false,
            compression: true,
            delta_encoding: true,
        }
    }
}

/// Complete validated server configuration.
#[derive(Debug, Clone, Default)]
pub struct ServerConfig {
    pub server: ServerSection,
    pub cluster: ClusterSection,
    pub cp: CpSection,
    pub persistence: PersistenceSection,
    pub security: SecuritySection,
    pub wan: WanSection,
    pub map_stores: Vec<MapStoreConfig>,
}

/// Cluster formation mode selected from [`ServerConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterMode {
    DnsDiscovery,
    ExplicitPeers,
    LegacyStatic,
    SingleNode,
}

/// Resolved startup topology and port assignment for a cluster node.
#[derive(Debug, Clone)]
pub struct ClusterPlan {
    pub mode: ClusterMode,
    pub self_uuid: (i64, i64),
    pub self_index: usize,
    pub advertise_host: String,
    pub client_port: u16,
    pub member_port: u16,
    pub tpc_ports: Vec<i32>,
    pub cores: usize,
    pub backups: usize,
    pub quorum: usize,
    pub bootstrap_members: Vec<MemberInfo>,
    pub join_as: Option<MemberInfo>,
    pub joining: bool,
}

impl ServerConfig {
    /// Parse CLI arguments, load optional TOML config, overlay env vars and CLI
    /// flags, and validate all fields.
    pub fn parse_cli() -> Result<CliAction, ConfigError> {
        Self::parse_cli_from(std::env::args_os(), |k| std::env::var(k).ok())
    }

    /// Testable CLI + env + TOML entry point with injectable args and env lookup.
    pub fn parse_cli_from<I, T, F>(args: I, env_lookup: F) -> Result<CliAction, ConfigError>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
        F: Fn(&str) -> Option<String>,
    {
        let cmd = build_cli_command();
        let matches = match cmd.try_get_matches_from(args) {
            Ok(m) => m,
            Err(e) => match e.kind() {
                clap::error::ErrorKind::DisplayHelp => return Ok(CliAction::Help(e.to_string())),
                clap::error::ErrorKind::DisplayVersion => {
                    return Ok(CliAction::Version(e.to_string()));
                }
                _ => return Err(ConfigError::new(e.to_string().trim_end().to_string())),
            },
        };

        let mut cfg = ServerConfig::default();

        // Determine TOML config path: CLI `-c/--config` overrides `BONSAI_CONFIG`.
        let config_path: Option<PathBuf> =
            if matches.value_source("config") == Some(ValueSource::CommandLine) {
                let raw = matches
                    .get_one::<String>("config")
                    .ok_or_else(|| ConfigError::new("--config requires a path"))?;
                if raw.trim().is_empty() {
                    return Err(ConfigError::new("--config path must not be empty"));
                }
                Some(PathBuf::from(raw))
            } else {
                non_empty_env(&env_lookup, "BONSAI_CONFIG").map(PathBuf::from)
            };

        if let Some(path) = config_path {
            let text = std::fs::read_to_string(&path).map_err(|e| {
                ConfigError::new(format!("cannot read config file {}: {e}", path.display()))
            })?;
            cfg.apply_toml_str(&text)?;
        }

        cfg.apply_env(&env_lookup)?;
        cfg.apply_cli_matches(&matches)?;
        cfg.validate()?;
        Ok(CliAction::Run(Box::new(cfg)))
    }

    /// Parse and validate a standalone TOML string over built-in defaults.
    pub fn from_toml_str(input: &str) -> Result<Self, ConfigError> {
        let mut cfg = Self::default();
        cfg.apply_toml_str(input)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Read, parse, and validate a standalone TOML file over built-in defaults.
    pub fn from_toml_file(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            ConfigError::new(format!("cannot read config file {}: {e}", path.display()))
        })?;
        Self::from_toml_str(&text)
    }

    pub fn cluster_mode(&self) -> ClusterMode {
        if self.cluster.discover_dns.is_some() {
            ClusterMode::DnsDiscovery
        } else if !self.cluster.peers.is_empty() {
            ClusterMode::ExplicitPeers
        } else if self.cluster.members > 1 {
            ClusterMode::LegacyStatic
        } else {
            ClusterMode::SingleNode
        }
    }

    pub fn is_multi_node(&self) -> bool {
        self.cluster_mode() != ClusterMode::SingleNode
    }

    pub fn effective_eviction_policy(&self) -> GlobalEvictionPolicy {
        if let Some(p) = self.server.eviction_policy {
            p
        } else if self.server.max_memory.is_some() {
            GlobalEvictionPolicy::Lru
        } else {
            GlobalEvictionPolicy::None
        }
    }

    pub fn effective_advertise_host(&self) -> String {
        if let Some(ref adv) = self.server.advertise_host {
            return adv.clone();
        }
        match self.server.bind_host.as_str() {
            "0.0.0.0" => "127.0.0.1".to_string(),
            "::" => "::1".to_string(),
            other => other.to_string(),
        }
    }

    pub fn effective_member_index(&self) -> usize {
        self.cluster.member_index.unwrap_or(0)
    }

    pub fn effective_client_port(&self) -> u16 {
        if let Some(p) = self.server.client_port {
            return p;
        }
        if self.cluster_mode() == ClusterMode::LegacyStatic {
            let idx = self.effective_member_index();
            u16::try_from(u32::from(DEFAULT_CLIENT_PORT) + idx as u32)
                .unwrap_or(DEFAULT_CLIENT_PORT)
        } else {
            DEFAULT_CLIENT_PORT
        }
    }

    pub fn effective_member_port(&self) -> u16 {
        if let Some(p) = self.server.member_port {
            return p;
        }
        if self.cluster_mode() == ClusterMode::LegacyStatic {
            let idx = self.effective_member_index();
            u16::try_from(u32::from(DEFAULT_MEMBER_PORT) + idx as u32)
                .unwrap_or(DEFAULT_MEMBER_PORT)
        } else {
            DEFAULT_MEMBER_PORT
        }
    }

    pub fn effective_tpc_base_port(&self) -> u16 {
        if let Some(p) = self.server.tpc_base_port {
            return p;
        }
        if self.cluster_mode() == ClusterMode::LegacyStatic {
            let idx = self.effective_member_index();
            u16::try_from(u32::from(DEFAULT_TPC_BASE_PORT) + (idx as u32) * 100)
                .unwrap_or(DEFAULT_TPC_BASE_PORT)
        } else {
            DEFAULT_TPC_BASE_PORT
        }
    }

    pub fn effective_cores(&self) -> usize {
        if let Some(c) = self.server.cores {
            return c;
        }
        if self.is_multi_node() {
            1
        } else {
            let detected = core_affinity::get_core_ids().map(|v| v.len()).unwrap_or(1);
            detected.clamp(1, 8)
        }
    }

    pub fn uses_tpc_ports(&self) -> bool {
        !self.is_multi_node() || self.effective_cores() > 1 || self.server.tpc_base_port.is_some()
    }

    pub fn effective_tpc_ports(&self) -> Vec<i32> {
        if !self.uses_tpc_ports() {
            return Vec::new();
        }
        let base = i32::from(self.effective_tpc_base_port());
        let cores = self.effective_cores() as i32;
        (0..cores).map(|i| base + i).collect()
    }

    pub fn effective_cp_dir(&self, self_index: usize) -> Option<PathBuf> {
        self.cp.dir.clone().or_else(|| {
            self.persistence
                .dir
                .as_ref()
                .map(|d| d.join("cp").join(format!("member-{self_index}")))
        })
    }

    pub fn effective_wan_tls_paths(
        &self,
    ) -> (Option<&PathBuf>, Option<&PathBuf>, Option<&PathBuf>) {
        (
            self.wan
                .tls_cert
                .as_ref()
                .or(self.security.tls_cert.as_ref()),
            self.wan.tls_key.as_ref().or(self.security.tls_key.as_ref()),
            self.wan.tls_ca.as_ref().or(self.security.tls_ca.as_ref()),
        )
    }

    /// Infer client and member ports for every entry in `[cluster] peers`.
    pub fn resolve_peers(&self) -> Result<Vec<ResolvedPeer>, ConfigError> {
        if self.cluster.peers.is_empty() {
            return Ok(Vec::new());
        }
        let default_cport = self.effective_client_port();
        let default_mport = self.effective_member_port();
        let first_cport = self.cluster.peers[0].client_port.unwrap_or(default_cport);
        let all_same_cport = self
            .cluster
            .peers
            .iter()
            .all(|p| p.client_port.unwrap_or(default_cport) == first_cport);

        let mut out = Vec::with_capacity(self.cluster.peers.len());
        for p in &self.cluster.peers {
            let cport = p.client_port.unwrap_or(default_cport);
            let mport = match p.member_port {
                Some(mp) => mp,
                None if all_same_cport => default_mport,
                None => {
                    let inferred =
                        i32::from(default_mport) + (i32::from(cport) - i32::from(default_cport));
                    u16::try_from(inferred)
                        .ok()
                        .filter(|&v| v >= 1)
                        .ok_or_else(|| {
                            ConfigError::new(format!(
                                "inferred member_port {inferred} for peer {}:{} is outside 1..=65535; specify @member_port explicitly",
                                p.host, cport
                            ))
                        })?
                }
            };
            out.push(ResolvedPeer {
                host: p.host.clone(),
                client_port: cport,
                member_port: mport,
            });
        }
        Ok(out)
    }

    /// Resolve the startup [`ClusterPlan`] for Modes B, C, and D (or the
    /// initial single-member view for Mode A before DNS discovery runs).
    pub fn resolve_cluster_plan(&self) -> ClusterPlan {
        let mode = self.cluster_mode();
        let adv = self.effective_advertise_host();
        let client_port = self.effective_client_port();
        let member_port = self.effective_member_port();
        let cores = self.effective_cores();
        let tpc_ports = self.effective_tpc_ports();

        match mode {
            ClusterMode::SingleNode => {
                let self_uuid = (1, 1);
                ClusterPlan {
                    mode,
                    self_uuid,
                    self_index: 0,
                    advertise_host: adv.clone(),
                    client_port,
                    member_port,
                    tpc_ports,
                    cores,
                    backups: 0,
                    quorum: self.cluster.quorum.unwrap_or(1),
                    bootstrap_members: vec![MemberInfo::new(
                        self_uuid,
                        adv,
                        i32::from(client_port),
                        i32::from(member_port),
                        0,
                    )],
                    join_as: None,
                    joining: false,
                }
            }
            ClusterMode::LegacyStatic => {
                let self_index = self.effective_member_index();
                let joining = self_index >= self.cluster.members;
                let total = self.cluster.members.max(self_index + 1);
                let bootstrap_members: Vec<MemberInfo> = (0..total)
                    .map(|i| {
                        let cp = if i == self_index {
                            i32::from(client_port)
                        } else {
                            i32::from(DEFAULT_CLIENT_PORT) + i as i32
                        };
                        let mp = if i == self_index {
                            i32::from(member_port)
                        } else {
                            i32::from(DEFAULT_MEMBER_PORT) + i as i32
                        };
                        MemberInfo::new((1, (i + 1) as i64), adv.clone(), cp, mp, i as u64)
                    })
                    .collect();
                let self_uuid = bootstrap_members[self_index].uuid;
                let join_as = if joining {
                    Some(bootstrap_members[self_index].clone())
                } else {
                    None
                };
                ClusterPlan {
                    mode,
                    self_uuid,
                    self_index,
                    advertise_host: adv,
                    client_port,
                    member_port,
                    tpc_ports,
                    cores,
                    backups: self.cluster.backups.min(total.saturating_sub(1)),
                    quorum: self.cluster.quorum.unwrap_or_else(|| default_quorum(total)),
                    bootstrap_members,
                    join_as,
                    joining,
                }
            }
            ClusterMode::ExplicitPeers => {
                let resolved = self.resolve_peers().unwrap_or_default();
                let matched_idx = self
                    .cluster
                    .member_index
                    .or_else(|| identify_self_in_peers(&resolved, &adv, client_port));
                match matched_idx {
                    Some(idx) if idx < resolved.len() => {
                        let bootstrap_members: Vec<MemberInfo> = resolved
                            .iter()
                            .enumerate()
                            .map(|(k, p)| {
                                MemberInfo::new(
                                    (1, (k + 1) as i64),
                                    p.host.clone(),
                                    i32::from(p.client_port),
                                    i32::from(p.member_port),
                                    k as u64,
                                )
                            })
                            .collect();
                        let self_uuid = bootstrap_members[idx].uuid;
                        let total = bootstrap_members.len();
                        ClusterPlan {
                            mode,
                            self_uuid,
                            self_index: idx,
                            advertise_host: adv,
                            client_port,
                            member_port,
                            tpc_ports,
                            cores,
                            backups: self.cluster.backups.min(total.saturating_sub(1)),
                            quorum: self.cluster.quorum.unwrap_or_else(|| default_quorum(total)),
                            bootstrap_members,
                            join_as: None,
                            joining: false,
                        }
                    }
                    _ => {
                        let self_uuid = deterministic_endpoint_uuid(&adv, client_port, member_port);
                        let self_index = resolved.len();
                        let self_info = MemberInfo::new(
                            self_uuid,
                            adv.clone(),
                            i32::from(client_port),
                            i32::from(member_port),
                            self_index as u64,
                        );
                        let mut bootstrap_members: Vec<MemberInfo> = resolved
                            .iter()
                            .enumerate()
                            .map(|(k, p)| {
                                MemberInfo::new(
                                    (1, (k + 1) as i64),
                                    p.host.clone(),
                                    i32::from(p.client_port),
                                    i32::from(p.member_port),
                                    k as u64,
                                )
                            })
                            .collect();
                        bootstrap_members.push(self_info.clone());
                        let total = resolved.len().max(1);
                        ClusterPlan {
                            mode,
                            self_uuid,
                            self_index,
                            advertise_host: adv,
                            client_port,
                            member_port,
                            tpc_ports,
                            cores,
                            backups: self.cluster.backups,
                            quorum: self.cluster.quorum.unwrap_or_else(|| default_quorum(total)),
                            bootstrap_members,
                            join_as: Some(self_info),
                            joining: true,
                        }
                    }
                }
            }
            ClusterMode::DnsDiscovery => {
                let self_uuid = deterministic_endpoint_uuid(&adv, client_port, member_port);
                let total = self.cluster.members.max(1);
                ClusterPlan {
                    mode,
                    self_uuid,
                    self_index: 0,
                    advertise_host: adv.clone(),
                    client_port,
                    member_port,
                    tpc_ports,
                    cores,
                    backups: self.cluster.backups,
                    quorum: self.cluster.quorum.unwrap_or_else(|| default_quorum(total)),
                    bootstrap_members: vec![MemberInfo::new(
                        self_uuid,
                        adv,
                        i32::from(client_port),
                        i32::from(member_port),
                        0,
                    )],
                    join_as: None,
                    joining: false,
                }
            }
        }
    }

    /// Load RBAC [`SecurityContext`] from `security.config`, or open context.
    pub fn build_security(&self) -> Result<Arc<SecurityContext>, ConfigError> {
        match &self.security.config {
            Some(path) => {
                let json = std::fs::read_to_string(path).map_err(|e| {
                    ConfigError::new(format!(
                        "cannot read security.config {}: {e}",
                        path.display()
                    ))
                })?;
                let ctx = SecurityContext::from_json(&json).map_err(|e| {
                    ConfigError::new(format!("invalid security.config {}: {e}", path.display()))
                })?;
                Ok(Arc::new(ctx))
            }
            None => Ok(Arc::new(SecurityContext::open())),
        }
    }

    /// Build client-protocol [`TlsAcceptor`], or `None` when TLS is disabled.
    pub fn build_tls_acceptor(&self) -> Result<Option<TlsAcceptor>, ConfigError> {
        if !self.security.tls_mode.tls_enabled() {
            return Ok(None);
        }
        let cert_path =
            self.security.tls_cert.as_ref().ok_or_else(|| {
                ConfigError::new("security.tls_cert required when TLS is enabled")
            })?;
        let key_path = self
            .security
            .tls_key
            .as_ref()
            .ok_or_else(|| ConfigError::new("security.tls_key required when TLS is enabled"))?;
        let certs =
            tls::load_certs(&read_file_bytes(cert_path, "security.tls_cert")?).map_err(|e| {
                ConfigError::new(format!(
                    "invalid security.tls_cert {}: {e}",
                    cert_path.display()
                ))
            })?;
        let key = tls::load_private_key(&read_file_bytes(key_path, "security.tls_key")?).map_err(
            |e| {
                ConfigError::new(format!(
                    "invalid security.tls_key {}: {e}",
                    key_path.display()
                ))
            },
        )?;
        let client_ca = match &self.security.tls_client_ca {
            Some(ca_path) => {
                let bytes = read_file_bytes(ca_path, "security.tls_client_ca")?;
                Some(tls::load_ca(&bytes).map_err(|e| {
                    ConfigError::new(format!(
                        "invalid security.tls_client_ca {}: {e}",
                        ca_path.display()
                    ))
                })?)
            }
            None => None,
        };
        let server_cfg = tls::server_config(certs, key, client_ca)
            .map_err(|e| ConfigError::new(format!("failed to build TLS server config: {e}")))?;
        Ok(Some(TlsAcceptor::new(self.security.tls_mode, server_cfg)))
    }

    /// Build member-mesh mutual-TLS [`MemberTls`], or `None` when disabled.
    pub fn build_member_tls(&self) -> Result<Option<MemberTls>, ConfigError> {
        if !self.security.tls_mode.tls_enabled() {
            return Ok(None);
        }
        let cert_path =
            self.security.tls_cert.as_ref().ok_or_else(|| {
                ConfigError::new("security.tls_cert required when TLS is enabled")
            })?;
        let key_path = self
            .security
            .tls_key
            .as_ref()
            .ok_or_else(|| ConfigError::new("security.tls_key required when TLS is enabled"))?;
        let ca_path = self.security.tls_ca.as_ref().ok_or_else(|| {
            ConfigError::new("security.tls_ca required for multi-node member mTLS")
        })?;
        let certs =
            tls::load_certs(&read_file_bytes(cert_path, "security.tls_cert")?).map_err(|e| {
                ConfigError::new(format!(
                    "invalid security.tls_cert {}: {e}",
                    cert_path.display()
                ))
            })?;
        let key = tls::load_private_key(&read_file_bytes(key_path, "security.tls_key")?).map_err(
            |e| {
                ConfigError::new(format!(
                    "invalid security.tls_key {}: {e}",
                    key_path.display()
                ))
            },
        )?;
        let ca = tls::load_ca(&read_file_bytes(ca_path, "security.tls_ca")?).map_err(|e| {
            ConfigError::new(format!(
                "invalid security.tls_ca {}: {e}",
                ca_path.display()
            ))
        })?;
        let mtls = MemberTls::new(self.security.tls_mode, certs, key, ca)
            .map_err(|e| ConfigError::new(format!("failed to build member mTLS config: {e}")))?;
        Ok(Some(mtls))
    }

    /// Build [`WanConfig`] when `wan.enabled` is true or `wan.targets` is non-empty,
    /// or `None` when disabled.
    pub fn build_wan_config(&self) -> Result<Option<WanConfig>, ConfigError> {
        if !self.wan.enabled && self.wan.targets.is_empty() {
            return Ok(None);
        }
        let tls = if self.wan.tls_mode.tls_enabled() {
            let (cert_p, key_p, ca_p) = self.effective_wan_tls_paths();
            let cert_path = cert_p.ok_or_else(|| {
                ConfigError::new(
                    "wan.tls_cert (or security.tls_cert) required when wan.tls_mode is enabled",
                )
            })?;
            let key_path = key_p.ok_or_else(|| {
                ConfigError::new(
                    "wan.tls_key (or security.tls_key) required when wan.tls_mode is enabled",
                )
            })?;
            let ca_path = ca_p.ok_or_else(|| {
                ConfigError::new(
                    "wan.tls_ca (or security.tls_ca) required when wan.tls_mode is enabled",
                )
            })?;
            let certs =
                tls::load_certs(&read_file_bytes(cert_path, "wan.tls_cert")?).map_err(|e| {
                    ConfigError::new(format!("invalid WAN TLS cert {}: {e}", cert_path.display()))
                })?;
            let key =
                tls::load_private_key(&read_file_bytes(key_path, "wan.tls_key")?).map_err(|e| {
                    ConfigError::new(format!("invalid WAN TLS key {}: {e}", key_path.display()))
                })?;
            let ca = tls::load_ca(&read_file_bytes(ca_path, "wan.tls_ca")?).map_err(|e| {
                ConfigError::new(format!("invalid WAN TLS CA {}: {e}", ca_path.display()))
            })?;
            Some(
                MemberTls::new(self.wan.tls_mode, certs, key, ca)
                    .map_err(|e| ConfigError::new(format!("failed to build WAN mTLS: {e}")))?,
            )
        } else {
            None
        };
        Ok(Some(WanConfig {
            targets: self.wan.targets.clone(),
            listen: self.wan.port,
            batch: self.wan.batch,
            queue_bytes: self.wan.queue_mb.saturating_mul(1024 * 1024),
            backpressure: self.wan.backpressure,
            poll_ms: self.wan.poll_ms,
            tls,
            token: self.wan.token.clone(),
        }))
    }

    /// Build [`WanOptions`] from `[wan]` configuration.
    pub fn build_wan_options(&self) -> WanOptions {
        WanOptions {
            merge_policy: self.wan.merge_policy,
            compression: self.wan.compression,
            delta_encoding: self.wan.delta_encoding,
            initial_sync: self.wan.initial_sync,
            enabled: self.wan.enabled || !self.wan.targets.is_empty(),
        }
    }

    fn upsert_map_store(&mut self, cfg: MapStoreConfig) {
        if let Some(existing) = self
            .map_stores
            .iter_mut()
            .find(|m| m.map_name == cfg.map_name)
        {
            *existing = cfg;
        } else {
            self.map_stores.push(cfg);
        }
    }

    /// Strict semantic and cross-field validation.
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_host_or_ip(&self.server.bind_host, "server.bind_host")?;
        if let Some(ref adv) = self.server.advertise_host {
            validate_host_or_ip(adv, "server.advertise_host")?;
        }
        if let Some(p) = self.server.client_port {
            if p == 0 {
                return Err(ConfigError::new("server.client_port must be in 1..=65535"));
            }
        }
        if let Some(p) = self.server.member_port {
            if p == 0 {
                return Err(ConfigError::new("server.member_port must be in 1..=65535"));
            }
        }
        if let Some(p) = self.server.tpc_base_port {
            if p == 0 {
                return Err(ConfigError::new(
                    "server.tpc_base_port must be in 1..=65535",
                ));
            }
        }
        if let Some(cores) = self.server.cores {
            if !(1..=256).contains(&cores) {
                return Err(ConfigError::new(format!(
                    "server.cores must be in 1..=256 (got {cores})"
                )));
            }
        }
        if self.server.shutdown_drain_ms == 0 {
            return Err(ConfigError::new("server.shutdown_drain_ms must be >= 1"));
        }
        if self.server.shutdown_wan_timeout_ms == 0 {
            return Err(ConfigError::new(
                "server.shutdown_wan_timeout_ms must be >= 1",
            ));
        }
        if self.server.max_memory == Some(0) {
            return Err(ConfigError::new("server.max_memory must be >= 1 byte"));
        }

        if self.cluster.name.trim().is_empty() {
            return Err(ConfigError::new("cluster.name must be non-empty"));
        }
        if self.cluster.members == 0 {
            return Err(ConfigError::new("cluster.members must be >= 1"));
        }
        if self.cluster.discover_dns.is_some() && !self.cluster.peers.is_empty() {
            return Err(ConfigError::new(
                "cluster.discover_dns and cluster.peers are mutually exclusive",
            ));
        }
        if let Some(ref dns) = self.cluster.discover_dns {
            validate_dns_target(dns)?;
        }
        if self.cluster.discover_interval_ms < 100 {
            return Err(ConfigError::new(format!(
                "cluster.discover_interval_ms must be >= 100 (got {})",
                self.cluster.discover_interval_ms
            )));
        }
        if self.cluster.backups > 6 {
            return Err(ConfigError::new(format!(
                "cluster.backups must be in 0..=6 (got {})",
                self.cluster.backups
            )));
        }
        if let Some(q) = self.cluster.quorum {
            if q == 0 {
                return Err(ConfigError::new("cluster.quorum must be >= 1"));
            }
        }
        if self.cluster.hb_interval_ms == 0 {
            return Err(ConfigError::new("cluster.hb_interval_ms must be >= 1"));
        }
        if self.cluster.hb_timeout_ms <= self.cluster.hb_interval_ms {
            return Err(ConfigError::new(format!(
                "cluster.hb_timeout_ms ({}) must be strictly greater than cluster.hb_interval_ms ({})",
                self.cluster.hb_timeout_ms, self.cluster.hb_interval_ms
            )));
        }

        // Legacy static port bounds check.
        if self.cluster_mode() == ClusterMode::LegacyStatic {
            let idx = self.effective_member_index();
            if self.server.client_port.is_none()
                && u32::from(DEFAULT_CLIENT_PORT) + idx as u32 > 65535
            {
                return Err(ConfigError::new(
                    "legacy client_port (5701 + member_index) exceeds 65535",
                ));
            }
            if self.server.member_port.is_none()
                && u32::from(DEFAULT_MEMBER_PORT) + idx as u32 > 65535
            {
                return Err(ConfigError::new(
                    "legacy member_port (7701 + member_index) exceeds 65535",
                ));
            }
            if self.server.tpc_base_port.is_none()
                && self.uses_tpc_ports()
                && u32::from(DEFAULT_TPC_BASE_PORT) + (idx as u32).saturating_mul(100) > 65535
            {
                return Err(ConfigError::new(
                    "legacy tpc_base_port (12000 + member_index * 100) exceeds 65535",
                ));
            }
        }

        // Validate explicit peers port inference.
        let _ = self.resolve_peers()?;

        // TPC port range check when TPC ports are bound.
        if self.uses_tpc_ports() {
            let base = u32::from(self.effective_tpc_base_port());
            let cores = self.effective_cores() as u32;
            if base + cores - 1 > 65535 {
                return Err(ConfigError::new(format!(
                    "tpc_base_port ({base}) + cores ({cores}) - 1 exceeds 65535"
                )));
            }
        }

        if let Some(gs) = self.cp.group_size {
            if gs == 0 {
                return Err(ConfigError::new("cp.group_size must be >= 1"));
            }
        }

        if self.persistence.mode.enabled() {
            match &self.persistence.dir {
                Some(d) if !d.as_os_str().is_empty() => {}
                _ => {
                    return Err(ConfigError::new(
                        "persistence.dir is required when persistence.mode is not 'none'",
                    ));
                }
            }
        }
        if self.persistence.flush_ms == 0 {
            return Err(ConfigError::new("persistence.flush_ms must be >= 1"));
        }
        if self.persistence.snapshot_mb == 0 {
            return Err(ConfigError::new("persistence.snapshot_mb must be >= 1"));
        }

        if !(1..=256).contains(&self.security.auth_threads) {
            return Err(ConfigError::new(format!(
                "security.auth_threads must be in 1..=256 (got {})",
                self.security.auth_threads
            )));
        }
        if let Some(ref u) = self.security.user {
            if u.trim().is_empty() {
                return Err(ConfigError::new("security.user must be non-empty when set"));
            }
            if self.security.pass.is_none() {
                return Err(ConfigError::new(
                    "security.pass must be provided when security.user is set",
                ));
            }
        }
        if self.security.config.is_some() {
            let _ = self.build_security()?;
        }
        if self.security.tls_mode.tls_enabled() {
            let _ = self.build_tls_acceptor()?;
            if self.is_multi_node() {
                let _ = self.build_member_tls()?;
            } else if let Some(ref ca_path) = self.security.tls_ca {
                let bytes = read_file_bytes(ca_path, "security.tls_ca")?;
                tls::load_ca(&bytes).map_err(|e| {
                    ConfigError::new(format!(
                        "invalid security.tls_ca {}: {e}",
                        ca_path.display()
                    ))
                })?;
            }
        }

        if self.wan.port == 0 {
            return Err(ConfigError::new("wan.port must be in 1..=65535"));
        }
        if self.wan.dir.as_os_str().is_empty() {
            return Err(ConfigError::new("wan.dir must be non-empty"));
        }
        if self.wan.batch == 0 {
            return Err(ConfigError::new("wan.batch must be >= 1"));
        }
        if self.wan.queue_mb == 0 {
            return Err(ConfigError::new("wan.queue_mb must be >= 1"));
        }
        if self.wan.poll_ms == 0 {
            return Err(ConfigError::new("wan.poll_ms must be >= 1"));
        }
        for target in &self.wan.targets {
            validate_host_port(target, "wan.targets")?;
        }
        let _ = self.build_wan_config()?;

        for ms in &self.map_stores {
            ms.validate().map_err(ConfigError::new)?;
        }

        Ok(())
    }

    fn apply_toml_str(&mut self, input: &str) -> Result<(), ConfigError> {
        let parsed = parse_toml(input)?;
        let mut ms_drafts: BTreeMap<String, MapStoreDraft> = BTreeMap::new();
        let mut ms_order: Vec<String> = Vec::new();
        for (line, sec) in parsed.map_store_sections {
            if let Some(map_name) = sec.strip_prefix("map_stores.") {
                if !ms_drafts.contains_key(map_name) {
                    ms_drafts.insert(
                        map_name.to_string(),
                        MapStoreDraft {
                            line,
                            ..MapStoreDraft::default()
                        },
                    );
                    ms_order.push(map_name.to_string());
                }
            }
        }
        for entry in parsed.entries {
            if let Some(map_name) = entry.section.strip_prefix("map_stores.") {
                let draft =
                    ms_drafts
                        .entry(map_name.to_string())
                        .or_insert_with(|| MapStoreDraft {
                            line: entry.line,
                            ..MapStoreDraft::default()
                        });
                apply_map_store_toml_entry(map_name, draft, &entry)?;
            } else {
                self.apply_toml_entry(entry)?;
            }
        }
        for map_name in ms_order {
            if let Some(draft) = ms_drafts.remove(&map_name) {
                let cfg = finalize_map_store_draft(map_name, draft)?;
                self.upsert_map_store(cfg);
            }
        }
        Ok(())
    }

    fn apply_toml_entry(&mut self, entry: TomlEntry) -> Result<(), ConfigError> {
        let line = entry.line;
        let sec = entry.section.as_str();
        let key = entry.key.as_str();
        match (sec, key) {
            ("server", "bind_host") => {
                self.server.bind_host = entry.value.into_string(line, sec, key)?;
            }
            ("server", "advertise_host") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.server.advertise_host = non_empty_opt(s);
            }
            ("server", "client_port") => {
                self.server.client_port = Some(entry.value.into_u16_nonzero(line, sec, key)?);
            }
            ("server", "member_port") => {
                self.server.member_port = Some(entry.value.into_u16_nonzero(line, sec, key)?);
            }
            ("server", "tpc_base_port") => {
                self.server.tpc_base_port = Some(entry.value.into_u16_nonzero(line, sec, key)?);
            }
            ("server", "cores") => {
                self.server.cores = Some(entry.value.into_usize(line, sec, key)?);
            }
            ("server", "shutdown_drain_ms") => {
                self.server.shutdown_drain_ms = entry.value.into_u64(line, sec, key)?;
            }
            ("server", "shutdown_wan_timeout_ms") => {
                self.server.shutdown_wan_timeout_ms = entry.value.into_u64(line, sec, key)?;
            }
            ("server", "verify_partition") => {
                self.server.verify_partition = entry.value.into_bool(line, sec, key)?;
            }
            ("server", "max_memory") => match entry.value {
                TomlValue::Str(s) => {
                    self.server.max_memory = Some(
                        parse_memory_bytes(&s, "[server] max_memory")
                            .map_err(|e| ConfigError::at_line(line, e.message))?,
                    );
                }
                TomlValue::Int(v) => {
                    let bytes = TomlValue::Int(v).into_u64(line, sec, key)?;
                    self.server.max_memory = Some(bytes);
                }
                other => {
                    return Err(ConfigError::at_line(
                        line,
                        format!(
                            "type mismatch for [{sec}] {key}: expected size string or non-negative integer, got {}",
                            other.type_name()
                        ),
                    ));
                }
            },
            ("server", "eviction_policy") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.server.eviction_policy = Some(
                    parse_global_eviction_policy(&s)
                        .map_err(|e| ConfigError::at_line(line, e.message))?,
                );
            }
            ("server", "log_format") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.server.log_format =
                    parse_log_format(&s).map_err(|e| ConfigError::at_line(line, e.message))?;
            }
            ("server", "log_level") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.server.log_level =
                    parse_log_level(&s).map_err(|e| ConfigError::at_line(line, e.message))?;
            }

            ("cluster", "name") => {
                self.cluster.name = entry.value.into_string(line, sec, key)?;
            }
            ("cluster", "members") => {
                self.cluster.members = entry.value.into_usize(line, sec, key)?;
            }
            ("cluster", "member_index") => {
                self.cluster.member_index = Some(entry.value.into_usize(line, sec, key)?);
            }
            ("cluster", "peers") => {
                let items = entry.value.into_string_array(line, sec, key)?;
                let mut parsed = Vec::with_capacity(items.len());
                for item in items {
                    parsed.push(
                        parse_peer_spec(&item)
                            .map_err(|e| ConfigError::at_line(line, e.message))?,
                    );
                }
                self.cluster.peers = parsed;
            }
            ("cluster", "discover_dns") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.cluster.discover_dns = non_empty_opt(s);
            }
            ("cluster", "discover_wait_ms") => {
                self.cluster.discover_wait_ms = entry.value.into_u64(line, sec, key)?;
            }
            ("cluster", "discover_interval_ms") => {
                self.cluster.discover_interval_ms = entry.value.into_u64(line, sec, key)?;
            }
            ("cluster", "backups") => {
                self.cluster.backups = entry.value.into_usize(line, sec, key)?;
            }
            ("cluster", "quorum") => {
                self.cluster.quorum = Some(entry.value.into_usize(line, sec, key)?);
            }
            ("cluster", "hb_interval_ms") => {
                self.cluster.hb_interval_ms = entry.value.into_u64(line, sec, key)?;
            }
            ("cluster", "hb_timeout_ms") => {
                self.cluster.hb_timeout_ms = entry.value.into_u64(line, sec, key)?;
            }
            ("cluster", "merge_policy") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.cluster.merge_policy =
                    parse_merge_policy(&s).map_err(|e| ConfigError::at_line(line, e.message))?;
            }

            ("cp", "enabled") => {
                self.cp.enabled = entry.value.into_bool(line, sec, key)?;
            }
            ("cp", "group_size") => {
                self.cp.group_size = Some(entry.value.into_usize(line, sec, key)?);
            }
            ("cp", "dir") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.cp.dir = non_empty_opt(s).map(PathBuf::from);
            }

            ("persistence", "mode") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.persistence.mode =
                    parse_durability(&s).map_err(|e| ConfigError::at_line(line, e.message))?;
            }
            ("persistence", "dir") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.persistence.dir = non_empty_opt(s).map(PathBuf::from);
            }
            ("persistence", "flush_ms") => {
                self.persistence.flush_ms = entry.value.into_u64(line, sec, key)?;
            }
            ("persistence", "snapshot_mb") => {
                self.persistence.snapshot_mb = entry.value.into_u64(line, sec, key)?;
            }

            ("security", "tls_mode") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.tls_mode =
                    TlsMode::parse(&s).map_err(|e| ConfigError::at_line(line, e))?;
            }
            ("security", "tls_cert") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.tls_cert = non_empty_opt(s).map(PathBuf::from);
            }
            ("security", "tls_key") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.tls_key = non_empty_opt(s).map(PathBuf::from);
            }
            ("security", "tls_ca") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.tls_ca = non_empty_opt(s).map(PathBuf::from);
            }
            ("security", "tls_client_ca") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.tls_client_ca = non_empty_opt(s).map(PathBuf::from);
            }
            ("security", "config") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.config = non_empty_opt(s).map(PathBuf::from);
            }
            ("security", "auth_threads") => {
                self.security.auth_threads = entry.value.into_usize(line, sec, key)?;
            }
            ("security", "user") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.user = Some(s);
            }
            ("security", "pass") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.pass = Some(s);
            }
            ("security", "admin_token") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.security.admin_token = non_empty_opt(s);
            }

            ("wan", "enabled") => {
                self.wan.enabled = entry.value.into_bool(line, sec, key)?;
            }
            ("wan", "port") => {
                self.wan.port = entry.value.into_u16_nonzero(line, sec, key)?;
            }
            ("wan", "targets") => {
                let items = entry.value.into_string_array(line, sec, key)?;
                self.wan.targets = items;
            }
            ("wan", "dir") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.wan.dir = PathBuf::from(s);
            }
            ("wan", "batch") => {
                self.wan.batch = entry.value.into_usize(line, sec, key)?;
            }
            ("wan", "queue_mb") => {
                self.wan.queue_mb = entry.value.into_u64(line, sec, key)?;
            }
            ("wan", "backpressure") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.wan.backpressure =
                    parse_backpressure(&s).map_err(|e| ConfigError::at_line(line, e.message))?;
            }
            ("wan", "poll_ms") => {
                self.wan.poll_ms = entry.value.into_u64(line, sec, key)?;
            }
            ("wan", "tls_mode") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.wan.tls_mode =
                    TlsMode::parse(&s).map_err(|e| ConfigError::at_line(line, e))?;
            }
            ("wan", "tls_cert") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.wan.tls_cert = non_empty_opt(s).map(PathBuf::from);
            }
            ("wan", "tls_key") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.wan.tls_key = non_empty_opt(s).map(PathBuf::from);
            }
            ("wan", "tls_ca") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.wan.tls_ca = non_empty_opt(s).map(PathBuf::from);
            }
            ("wan", "token") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.wan.token = non_empty_opt(s);
            }
            ("wan", "merge_policy") => {
                let s = entry.value.into_string(line, sec, key)?;
                self.wan.merge_policy = parse_wan_merge_policy(&s)
                    .map_err(|e| ConfigError::at_line(line, e.message))?;
            }
            ("wan", "initial_sync") => {
                self.wan.initial_sync = entry.value.into_bool(line, sec, key)?;
            }
            ("wan", "compression") => {
                self.wan.compression = entry.value.into_bool(line, sec, key)?;
            }
            ("wan", "delta_encoding") => {
                self.wan.delta_encoding = entry.value.into_bool(line, sec, key)?;
            }

            _ => {
                return Err(ConfigError::at_line(
                    line,
                    format!("unknown configuration key '{key}' in section [{sec}]"),
                ));
            }
        }
        Ok(())
    }

    fn apply_env<F: Fn(&str) -> Option<String>>(&mut self, env: &F) -> Result<(), ConfigError> {
        if let Some(v) = non_empty_env(env, "BONSAI_BIND_HOST") {
            self.server.bind_host = v;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_ADVERTISE_HOST") {
            self.server.advertise_host = Some(v);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_CLIENT_PORT") {
            self.server.client_port = Some(parse_u16_nonzero(&v, "BONSAI_CLIENT_PORT")?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_MEMBER_PORT") {
            self.server.member_port = Some(parse_u16_nonzero(&v, "BONSAI_MEMBER_PORT")?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_TPC_BASE_PORT") {
            self.server.tpc_base_port = Some(parse_u16_nonzero(&v, "BONSAI_TPC_BASE_PORT")?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_CORES") {
            self.server.cores = Some(parse_usize(&v, "BONSAI_CORES")?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_SHUTDOWN_DRAIN_MS") {
            self.server.shutdown_drain_ms = parse_u64(&v, "BONSAI_SHUTDOWN_DRAIN_MS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_SHUTDOWN_WAN_TIMEOUT_MS") {
            self.server.shutdown_wan_timeout_ms = parse_u64(&v, "BONSAI_SHUTDOWN_WAN_TIMEOUT_MS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_VERIFY_PARTITION") {
            self.server.verify_partition = parse_bool(&v, "BONSAI_VERIFY_PARTITION")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_MAX_MEMORY") {
            self.server.max_memory = Some(parse_memory_bytes(&v, "BONSAI_MAX_MEMORY")?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_EVICTION_POLICY") {
            self.server.eviction_policy = Some(parse_global_eviction_policy(&v)?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_LOG_FORMAT") {
            self.server.log_format = parse_log_format(&v)?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_LOG_LEVEL") {
            self.server.log_level = parse_log_level(&v)?;
        }

        if let Some(v) = env("BONSAI_CLUSTER") {
            if v.trim().is_empty() {
                return Err(ConfigError::new("BONSAI_CLUSTER must not be empty"));
            }
            self.cluster.name = v;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_MEMBERS") {
            self.cluster.members = parse_usize(&v, "BONSAI_MEMBERS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_MEMBER_INDEX") {
            self.cluster.member_index = Some(parse_usize(&v, "BONSAI_MEMBER_INDEX")?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_PEERS") {
            self.cluster.peers = parse_peer_list(&v)?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_DISCOVER_DNS") {
            self.cluster.discover_dns = Some(v);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_DISCOVER_WAIT_MS") {
            self.cluster.discover_wait_ms = parse_u64(&v, "BONSAI_DISCOVER_WAIT_MS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_DISCOVER_INTERVAL_MS") {
            self.cluster.discover_interval_ms = parse_u64(&v, "BONSAI_DISCOVER_INTERVAL_MS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_BACKUPS") {
            self.cluster.backups = parse_usize(&v, "BONSAI_BACKUPS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_QUORUM") {
            self.cluster.quorum = Some(parse_usize(&v, "BONSAI_QUORUM")?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_HB_INTERVAL_MS") {
            self.cluster.hb_interval_ms = parse_u64(&v, "BONSAI_HB_INTERVAL_MS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_HB_TIMEOUT_MS") {
            self.cluster.hb_timeout_ms = parse_u64(&v, "BONSAI_HB_TIMEOUT_MS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_MERGE") {
            self.cluster.merge_policy = parse_merge_policy(&v)?;
        }

        if let Some(v) = non_empty_env(env, "BONSAI_CP") {
            self.cp.enabled = parse_bool(&v, "BONSAI_CP")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_CP_GROUP_SIZE") {
            self.cp.group_size = Some(parse_usize(&v, "BONSAI_CP_GROUP_SIZE")?);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_CP_DIR") {
            self.cp.dir = Some(PathBuf::from(v));
        }

        if let Some(v) = non_empty_env(env, "BONSAI_PERSISTENCE") {
            self.persistence.mode = parse_durability(&v)?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_PERSISTENCE_DIR") {
            self.persistence.dir = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_PERSISTENCE_FLUSH_MS") {
            self.persistence.flush_ms = parse_u64(&v, "BONSAI_PERSISTENCE_FLUSH_MS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_PERSISTENCE_SNAPSHOT_MB") {
            self.persistence.snapshot_mb = parse_u64(&v, "BONSAI_PERSISTENCE_SNAPSHOT_MB")?;
        }

        if let Some(v) = non_empty_env(env, "BONSAI_TLS_MODE") {
            self.security.tls_mode = TlsMode::parse(&v)
                .map_err(|e| ConfigError::new(format!("BONSAI_TLS_MODE: {e}")))?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_TLS_CERT") {
            self.security.tls_cert = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_TLS_KEY") {
            self.security.tls_key = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_TLS_CA") {
            self.security.tls_ca = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_TLS_CLIENT_CA") {
            self.security.tls_client_ca = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_SECURITY_CONFIG") {
            self.security.config = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_AUTH_THREADS") {
            self.security.auth_threads = parse_usize(&v, "BONSAI_AUTH_THREADS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_USER") {
            self.security.user = Some(v);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_PASS") {
            self.security.pass = Some(v);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_ADMIN_TOKEN") {
            self.security.admin_token = Some(v);
        }

        if let Some(v) = non_empty_env(env, "BONSAI_WAN_ENABLED") {
            self.wan.enabled = parse_bool(&v, "BONSAI_WAN_ENABLED")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_PORT") {
            self.wan.port = parse_u16_nonzero(&v, "BONSAI_WAN_PORT")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_TARGETS") {
            self.wan.targets = parse_comma_list(&v, "BONSAI_WAN_TARGETS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_DIR") {
            self.wan.dir = PathBuf::from(v);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_BATCH") {
            self.wan.batch = parse_usize(&v, "BONSAI_WAN_BATCH")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_QUEUE_MB") {
            self.wan.queue_mb = parse_u64(&v, "BONSAI_WAN_QUEUE_MB")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_BACKPRESSURE") {
            self.wan.backpressure = parse_backpressure(&v)?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_POLL_MS") {
            self.wan.poll_ms = parse_u64(&v, "BONSAI_WAN_POLL_MS")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_TLS") {
            self.wan.tls_mode =
                TlsMode::parse(&v).map_err(|e| ConfigError::new(format!("BONSAI_WAN_TLS: {e}")))?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_TLS_CERT") {
            self.wan.tls_cert = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_TLS_KEY") {
            self.wan.tls_key = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_TLS_CA") {
            self.wan.tls_ca = Some(PathBuf::from(v));
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_TOKEN") {
            self.wan.token = Some(v);
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_MERGE_POLICY") {
            self.wan.merge_policy = parse_wan_merge_policy(&v)?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_INITIAL_SYNC") {
            self.wan.initial_sync = parse_bool(&v, "BONSAI_WAN_INITIAL_SYNC")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_COMPRESSION") {
            self.wan.compression = parse_bool(&v, "BONSAI_WAN_COMPRESSION")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_WAN_DELTA") {
            self.wan.delta_encoding = parse_bool(&v, "BONSAI_WAN_DELTA")?;
        }
        if let Some(v) = non_empty_env(env, "BONSAI_MAP_STORES") {
            for cfg in parse_map_store_env_list(&v)? {
                self.upsert_map_store(cfg);
            }
        }
        Ok(())
    }

    fn apply_cli_matches(&mut self, matches: &clap::ArgMatches) -> Result<(), ConfigError> {
        let cli_val = |id: &str| -> Option<&str> {
            if matches.value_source(id) == Some(ValueSource::CommandLine) {
                matches.get_one::<String>(id).map(String::as_str)
            } else {
                None
            }
        };

        if let Some(v) = cli_val("bind-host") {
            self.server.bind_host = v.to_string();
        }
        if let Some(v) = cli_val("advertise-host") {
            self.server.advertise_host = non_empty_opt(v.to_string());
        }
        if let Some(v) = cli_val("client-port") {
            self.server.client_port = Some(parse_u16_nonzero(v, "--client-port")?);
        }
        if let Some(v) = cli_val("member-port") {
            self.server.member_port = Some(parse_u16_nonzero(v, "--member-port")?);
        }
        if let Some(v) = cli_val("tpc-base-port") {
            self.server.tpc_base_port = Some(parse_u16_nonzero(v, "--tpc-base-port")?);
        }
        if let Some(v) = cli_val("cores") {
            self.server.cores = Some(parse_usize(v, "--cores")?);
        }
        if let Some(v) = cli_val("shutdown-drain-ms") {
            self.server.shutdown_drain_ms = parse_u64(v, "--shutdown-drain-ms")?;
        }
        if let Some(v) = cli_val("shutdown-wan-timeout-ms") {
            self.server.shutdown_wan_timeout_ms = parse_u64(v, "--shutdown-wan-timeout-ms")?;
        }
        if matches.value_source("verify-partition") == Some(ValueSource::CommandLine)
            && matches.get_flag("verify-partition")
        {
            self.server.verify_partition = true;
        }
        if let Some(v) = cli_val("max-memory") {
            self.server.max_memory = Some(parse_memory_bytes(v, "--max-memory")?);
        }
        if let Some(v) = cli_val("eviction-policy") {
            self.server.eviction_policy = Some(parse_global_eviction_policy(v)?);
        }
        if let Some(v) = cli_val("log-format") {
            self.server.log_format = parse_log_format(v)?;
        }
        if let Some(v) = cli_val("log-level") {
            self.server.log_level = parse_log_level(v)?;
        }

        if let Some(v) = cli_val("cluster-name") {
            self.cluster.name = v.to_string();
        }
        if let Some(v) = cli_val("members") {
            self.cluster.members = parse_usize(v, "--members")?;
        }
        if let Some(v) = cli_val("member-index") {
            self.cluster.member_index = Some(parse_usize(v, "--member-index")?);
        }
        if let Some(v) = cli_val("peers") {
            if v.trim().is_empty() {
                self.cluster.peers.clear();
            } else {
                self.cluster.peers = parse_peer_list(v)?;
            }
        }
        if let Some(v) = cli_val("discover-dns") {
            self.cluster.discover_dns = non_empty_opt(v.to_string());
        }
        if let Some(v) = cli_val("discover-wait-ms") {
            self.cluster.discover_wait_ms = parse_u64(v, "--discover-wait-ms")?;
        }
        if let Some(v) = cli_val("discover-interval-ms") {
            self.cluster.discover_interval_ms = parse_u64(v, "--discover-interval-ms")?;
        }
        if let Some(v) = cli_val("backups") {
            self.cluster.backups = parse_usize(v, "--backups")?;
        }
        if let Some(v) = cli_val("quorum") {
            self.cluster.quorum = Some(parse_usize(v, "--quorum")?);
        }
        if let Some(v) = cli_val("hb-interval-ms") {
            self.cluster.hb_interval_ms = parse_u64(v, "--hb-interval-ms")?;
        }
        if let Some(v) = cli_val("hb-timeout-ms") {
            self.cluster.hb_timeout_ms = parse_u64(v, "--hb-timeout-ms")?;
        }
        if let Some(v) = cli_val("merge-policy") {
            self.cluster.merge_policy = parse_merge_policy(v)?;
        }

        if matches.value_source("cp") == Some(ValueSource::CommandLine) && matches.get_flag("cp") {
            self.cp.enabled = true;
        }
        if matches.value_source("no-cp") == Some(ValueSource::CommandLine)
            && matches.get_flag("no-cp")
        {
            self.cp.enabled = false;
        }
        if let Some(v) = cli_val("cp-group-size") {
            self.cp.group_size = Some(parse_usize(v, "--cp-group-size")?);
        }
        if let Some(v) = cli_val("cp-dir") {
            self.cp.dir = non_empty_opt(v.to_string()).map(PathBuf::from);
        }

        if let Some(v) = cli_val("persistence") {
            self.persistence.mode = parse_durability(v)?;
        }
        if let Some(v) = cli_val("persistence-dir") {
            self.persistence.dir = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("persistence-flush-ms") {
            self.persistence.flush_ms = parse_u64(v, "--persistence-flush-ms")?;
        }
        if let Some(v) = cli_val("persistence-snapshot-mb") {
            self.persistence.snapshot_mb = parse_u64(v, "--persistence-snapshot-mb")?;
        }

        if let Some(v) = cli_val("tls-mode") {
            self.security.tls_mode =
                TlsMode::parse(v).map_err(|e| ConfigError::new(format!("--tls-mode: {e}")))?;
        }
        if let Some(v) = cli_val("tls-cert") {
            self.security.tls_cert = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("tls-key") {
            self.security.tls_key = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("tls-ca") {
            self.security.tls_ca = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("tls-client-ca") {
            self.security.tls_client_ca = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("security-config") {
            self.security.config = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("auth-threads") {
            self.security.auth_threads = parse_usize(v, "--auth-threads")?;
        }
        if let Some(v) = cli_val("user") {
            self.security.user = Some(v.to_string());
        }
        if let Some(v) = cli_val("pass") {
            self.security.pass = Some(v.to_string());
        }
        if let Some(v) = cli_val("admin-token") {
            self.security.admin_token = non_empty_opt(v.to_string());
        }

        if let Some(v) = cli_val("wan-enabled") {
            self.wan.enabled = parse_bool(v, "--wan-enabled")?;
        }
        if let Some(v) = cli_val("wan-port") {
            self.wan.port = parse_u16_nonzero(v, "--wan-port")?;
        }
        if let Some(v) = cli_val("wan-targets") {
            if v.trim().is_empty() {
                self.wan.targets.clear();
            } else {
                self.wan.targets = parse_comma_list(v, "--wan-targets")?;
            }
        }
        if let Some(v) = cli_val("wan-dir") {
            self.wan.dir = PathBuf::from(v);
        }
        if let Some(v) = cli_val("wan-batch") {
            self.wan.batch = parse_usize(v, "--wan-batch")?;
        }
        if let Some(v) = cli_val("wan-queue-mb") {
            self.wan.queue_mb = parse_u64(v, "--wan-queue-mb")?;
        }
        if let Some(v) = cli_val("wan-backpressure") {
            self.wan.backpressure = parse_backpressure(v)?;
        }
        if let Some(v) = cli_val("wan-poll-ms") {
            self.wan.poll_ms = parse_u64(v, "--wan-poll-ms")?;
        }
        if let Some(v) = cli_val("wan-tls") {
            self.wan.tls_mode =
                TlsMode::parse(v).map_err(|e| ConfigError::new(format!("--wan-tls: {e}")))?;
        }
        if let Some(v) = cli_val("wan-tls-cert") {
            self.wan.tls_cert = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("wan-tls-key") {
            self.wan.tls_key = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("wan-tls-ca") {
            self.wan.tls_ca = non_empty_opt(v.to_string()).map(PathBuf::from);
        }
        if let Some(v) = cli_val("wan-token") {
            self.wan.token = non_empty_opt(v.to_string());
        }
        if let Some(v) = cli_val("wan-merge-policy") {
            self.wan.merge_policy = parse_wan_merge_policy(v)?;
        }
        if let Some(v) = cli_val("wan-initial-sync") {
            self.wan.initial_sync = parse_bool(v, "--wan-initial-sync")?;
        }
        if let Some(v) = cli_val("wan-compression") {
            self.wan.compression = parse_bool(v, "--wan-compression")?;
        }
        if let Some(v) = cli_val("wan-delta") {
            self.wan.delta_encoding = parse_bool(v, "--wan-delta")?;
        }
        if matches.value_source("map-store") == Some(ValueSource::CommandLine) {
            if let Some(specs) = matches.get_many::<String>("map-store") {
                for spec in specs {
                    let cfg = parse_map_store_spec(spec, "--map-store")?;
                    self.upsert_map_store(cfg);
                }
            }
        }
        Ok(())
    }
}

/// Deterministic strictly-positive 128-bit UUID `(hi, lo)` derived from an
/// endpoint tuple via two independent 64-bit FNV-1a passes.
/// `hi >= 2` and `lo >= 1` guarantees it never collides with placeholder `(0, idx)`
/// or legacy `(1, idx)` UUIDs.
pub fn deterministic_endpoint_uuid(
    advertise_host: &str,
    client_port: u16,
    member_port: u16,
) -> (i64, i64) {
    let key = format!("{advertise_host}:{client_port}:{member_port}");
    let h1 = fnv1a_64(0xcbf2_9ce4_8422_2325, key.as_bytes());
    let mut salted = Vec::with_capacity(key.len() + 4);
    salted.extend_from_slice(b"lo:");
    salted.extend_from_slice(key.as_bytes());
    let h2 = fnv1a_64(0x9e37_79b9_7f4a_7c15, &salted);
    let mut hi = (h1 & 0x7fff_ffff_ffff_ffff) as i64;
    if hi <= 1 {
        hi = 2;
    }
    let lo = ((h2 & 0x7fff_ffff_ffff_ffff) as i64).max(1);
    (hi, lo)
}

fn fnv1a_64(mut hash: u64, bytes: &[u8]) -> u64 {
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn identify_self_in_peers(
    peers: &[ResolvedPeer],
    advertise_host: &str,
    client_port: u16,
) -> Option<usize> {
    let host_matches: Vec<usize> = peers
        .iter()
        .enumerate()
        .filter(|(_, p)| {
            p.host.eq_ignore_ascii_case(advertise_host) && p.client_port == client_port
        })
        .map(|(i, _)| i)
        .collect();
    if host_matches.len() == 1 {
        return Some(host_matches[0]);
    }
    if !host_matches.is_empty() {
        return None;
    }

    let adv_ips = resolve_host_ips(advertise_host);
    if adv_ips.is_empty() {
        return None;
    }
    let ip_matches: Vec<usize> = peers
        .iter()
        .enumerate()
        .filter(|(_, p)| {
            if p.client_port != client_port {
                return false;
            }
            let p_ips = resolve_host_ips(&p.host);
            p_ips.iter().any(|ip| adv_ips.contains(ip))
        })
        .map(|(i, _)| i)
        .collect();
    if ip_matches.len() == 1 {
        Some(ip_matches[0])
    } else {
        None
    }
}

fn resolve_host_ips(host: &str) -> Vec<IpAddr> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return vec![ip];
    }
    let target = if host.contains(':') {
        format!("[{host}]:0")
    } else {
        format!("{host}:0")
    };
    let Ok(addrs) = target.to_socket_addrs() else {
        return Vec::new();
    };
    let mut ips: Vec<IpAddr> = addrs.map(|a| a.ip()).collect();
    ips.sort();
    ips.dedup();
    ips
}

fn build_cli_command() -> Command {
    let opt = |name: &'static str, value_name: &'static str, help: &'static str| {
        Arg::new(name)
            .long(name)
            .value_name(value_name)
            .action(ArgAction::Set)
            .help(help)
    };
    Command::new("bonsaigrid")
        .version(env!("CARGO_PKG_VERSION"))
        .about("BonsaiGrid distributed in-memory data grid server")
        .arg(
            Arg::new("config")
                .short('c')
                .long("config")
                .value_name("PATH")
                .action(ArgAction::Set)
                .help("Path to TOML configuration file (BONSAI_CONFIG)"),
        )
        .arg(opt("bind-host", "HOST", "Bind host/IP (BONSAI_BIND_HOST)"))
        .arg(opt(
            "advertise-host",
            "HOST",
            "Advertised host/IP/FQDN (BONSAI_ADVERTISE_HOST)",
        ))
        .arg(opt(
            "client-port",
            "PORT",
            "Client protocol port (BONSAI_CLIENT_PORT)",
        ))
        .arg(opt(
            "member-port",
            "PORT",
            "Member mesh port (BONSAI_MEMBER_PORT)",
        ))
        .arg(opt(
            "tpc-base-port",
            "PORT",
            "Base TPC listener port (BONSAI_TPC_BASE_PORT)",
        ))
        .arg(opt(
            "cores",
            "N",
            "Number of pinned reactor cores (BONSAI_CORES)",
        ))
        .arg(opt(
            "shutdown-drain-ms",
            "MS",
            "Graceful client drain timeout in ms (BONSAI_SHUTDOWN_DRAIN_MS)",
        ))
        .arg(opt(
            "shutdown-wan-timeout-ms",
            "MS",
            "Graceful WAN flush timeout in ms (BONSAI_SHUTDOWN_WAN_TIMEOUT_MS)",
        ))
        .arg(
            Arg::new("verify-partition")
                .long("verify-partition")
                .action(ArgAction::SetTrue)
                .help("Verify partition ownership on MapPut (BONSAI_VERIFY_PARTITION)"),
        )
        .arg(opt(
            "max-memory",
            "SIZE",
            "Global store memory cap, e.g. 512M, 4G, 1024MiB (BONSAI_MAX_MEMORY)",
        ))
        .arg(opt(
            "eviction-policy",
            "POLICY",
            "Global eviction policy: lru|lfu|reject|none (BONSAI_EVICTION_POLICY)",
        ))
        .arg(opt(
            "log-format",
            "FORMAT",
            "Structured log format: text|json (BONSAI_LOG_FORMAT)",
        ))
        .arg(opt(
            "log-level",
            "LEVEL",
            "Structured log level: error|warn|info|debug|trace (BONSAI_LOG_LEVEL)",
        ))
        .arg(opt("cluster-name", "NAME", "Cluster name (BONSAI_CLUSTER)"))
        .arg(opt(
            "members",
            "K",
            "Bootstrap cluster size (BONSAI_MEMBERS)",
        ))
        .arg(opt(
            "member-index",
            "I",
            "Zero-based member index (BONSAI_MEMBER_INDEX)",
        ))
        .arg(opt(
            "peers",
            "LIST",
            "Comma-separated peer list host[:client_port[@member_port]] (BONSAI_PEERS)",
        ))
        .arg(opt(
            "discover-dns",
            "NAME",
            "DNS/headless service name for peer discovery (BONSAI_DISCOVER_DNS)",
        ))
        .arg(opt(
            "discover-wait-ms",
            "MS",
            "Startup DNS discovery wait in ms (BONSAI_DISCOVER_WAIT_MS)",
        ))
        .arg(opt(
            "discover-interval-ms",
            "MS",
            "Background DNS refresh interval in ms (BONSAI_DISCOVER_INTERVAL_MS)",
        ))
        .arg(opt(
            "backups",
            "K",
            "Backup replica count 0..=6 (BONSAI_BACKUPS)",
        ))
        .arg(opt("quorum", "Q", "Minimum write quorum (BONSAI_QUORUM)"))
        .arg(opt(
            "hb-interval-ms",
            "MS",
            "Heartbeat interval in ms (BONSAI_HB_INTERVAL_MS)",
        ))
        .arg(opt(
            "hb-timeout-ms",
            "MS",
            "Heartbeat failure timeout in ms (BONSAI_HB_TIMEOUT_MS)",
        ))
        .arg(opt(
            "merge-policy",
            "P",
            "Split-brain heal policy LatestUpdate|PutIfAbsent (BONSAI_MERGE)",
        ))
        .arg(
            Arg::new("cp")
                .long("cp")
                .action(ArgAction::SetTrue)
                .overrides_with("no-cp")
                .help("Enable CP Subsystem (BONSAI_CP=1)"),
        )
        .arg(
            Arg::new("no-cp")
                .long("no-cp")
                .action(ArgAction::SetTrue)
                .overrides_with("cp")
                .help("Disable CP Subsystem (BONSAI_CP=0)"),
        )
        .arg(opt(
            "cp-group-size",
            "N",
            "CP Raft group size (BONSAI_CP_GROUP_SIZE)",
        ))
        .arg(opt(
            "cp-dir",
            "PATH",
            "CP Raft log directory (BONSAI_CP_DIR)",
        ))
        .arg(opt(
            "persistence",
            "MODE",
            "Persistence mode none|async|sync (BONSAI_PERSISTENCE)",
        ))
        .arg(opt(
            "persistence-dir",
            "PATH",
            "Persistence WAL/snapshot directory (BONSAI_PERSISTENCE_DIR)",
        ))
        .arg(opt(
            "persistence-flush-ms",
            "MS",
            "Persistence flush interval in ms (BONSAI_PERSISTENCE_FLUSH_MS)",
        ))
        .arg(opt(
            "persistence-snapshot-mb",
            "MB",
            "Persistence snapshot threshold in MiB (BONSAI_PERSISTENCE_SNAPSHOT_MB)",
        ))
        .arg(opt(
            "tls-mode",
            "MODE",
            "TLS mode disabled|permissive|required (BONSAI_TLS_MODE)",
        ))
        .arg(opt(
            "tls-cert",
            "PATH",
            "TLS certificate PEM (BONSAI_TLS_CERT)",
        ))
        .arg(opt(
            "tls-key",
            "PATH",
            "TLS private key PEM (BONSAI_TLS_KEY)",
        ))
        .arg(opt("tls-ca", "PATH", "TLS CA bundle PEM (BONSAI_TLS_CA)"))
        .arg(opt(
            "tls-client-ca",
            "PATH",
            "TLS client auth CA bundle PEM (BONSAI_TLS_CLIENT_CA)",
        ))
        .arg(opt(
            "security-config",
            "PATH",
            "RBAC security JSON config path (BONSAI_SECURITY_CONFIG)",
        ))
        .arg(opt(
            "auth-threads",
            "N",
            "Auth worker thread count (BONSAI_AUTH_THREADS)",
        ))
        .arg(opt("user", "USER", "Basic auth username (BONSAI_USER)"))
        .arg(opt("pass", "PASS", "Basic auth password (BONSAI_PASS)"))
        .arg(opt(
            "admin-token",
            "TOKEN",
            "HTTP admin Bearer token (BONSAI_ADMIN_TOKEN)",
        ))
        .arg(
            Arg::new("wan-enabled")
                .long("wan-enabled")
                .value_name("BOOL")
                .num_args(0..=1)
                .default_missing_value("true")
                .help("Enable WAN listener and runtime topology control (BONSAI_WAN_ENABLED)"),
        )
        .arg(opt(
            "wan-port",
            "PORT",
            "WAN inbound port (BONSAI_WAN_PORT)",
        ))
        .arg(opt(
            "wan-targets",
            "LIST",
            "Comma-separated WAN targets host:port (BONSAI_WAN_TARGETS)",
        ))
        .arg(opt(
            "wan-dir",
            "PATH",
            "WAN queue directory (BONSAI_WAN_DIR)",
        ))
        .arg(opt("wan-batch", "N", "WAN batch size (BONSAI_WAN_BATCH)"))
        .arg(opt(
            "wan-queue-mb",
            "MB",
            "WAN queue bound in MiB (BONSAI_WAN_QUEUE_MB)",
        ))
        .arg(opt(
            "wan-backpressure",
            "MODE",
            "WAN backpressure throw|drop-oldest (BONSAI_WAN_BACKPRESSURE)",
        ))
        .arg(opt(
            "wan-poll-ms",
            "MS",
            "WAN poll interval in ms (BONSAI_WAN_POLL_MS)",
        ))
        .arg(opt(
            "wan-tls",
            "MODE",
            "WAN TLS mode disabled|permissive|required (BONSAI_WAN_TLS)",
        ))
        .arg(opt(
            "wan-tls-cert",
            "PATH",
            "WAN TLS certificate PEM (BONSAI_WAN_TLS_CERT)",
        ))
        .arg(opt(
            "wan-tls-key",
            "PATH",
            "WAN TLS private key PEM (BONSAI_WAN_TLS_KEY)",
        ))
        .arg(opt(
            "wan-tls-ca",
            "PATH",
            "WAN TLS CA bundle PEM (BONSAI_WAN_TLS_CA)",
        ))
        .arg(opt(
            "wan-token",
            "TOKEN",
            "WAN shared auth token (BONSAI_WAN_TOKEN)",
        ))
        .arg(opt(
            "wan-merge-policy",
            "POLICY",
            "WAN conflict merge policy latest_update|higher_hits|pass_through|put_if_absent|discard (BONSAI_WAN_MERGE_POLICY)",
        ))
        .arg(
            Arg::new("wan-initial-sync")
                .long("wan-initial-sync")
                .value_name("BOOL")
                .num_args(0..=1)
                .default_missing_value("true")
                .help("Perform initial full-state bootstrap sync to WAN targets (BONSAI_WAN_INITIAL_SYNC)"),
        )
        .arg(
            Arg::new("wan-compression")
                .long("wan-compression")
                .value_name("BOOL")
                .num_args(0..=1)
                .default_missing_value("true")
                .help("Enable LZ77+RLE compression on WAN batches (BONSAI_WAN_COMPRESSION)"),
        )
        .arg(
            Arg::new("wan-delta")
                .long("wan-delta")
                .value_name("BOOL")
                .num_args(0..=1)
                .default_missing_value("true")
                .help("Enable compact delta encoding on WAN batches (BONSAI_WAN_DELTA)"),
        )
        .arg(
            Arg::new("map-store")
                .long("map-store")
                .value_name("SPEC")
                .action(ArgAction::Append)
                .help("MapStore backend spec <map>:<kind>:<target>[,opt=val...] (BONSAI_MAP_STORES)"),
        )
}

fn non_empty_env<F: Fn(&str) -> Option<String>>(env: &F, key: &str) -> Option<String> {
    env(key).filter(|s| !s.trim().is_empty())
}

fn non_empty_opt(s: String) -> Option<String> {
    if s.trim().is_empty() {
        None
    } else {
        Some(s)
    }
}

fn read_file_bytes(path: &Path, label: &str) -> Result<Vec<u8>, ConfigError> {
    std::fs::read(path)
        .map_err(|e| ConfigError::new(format!("cannot read {label} {}: {e}", path.display())))
}

fn parse_u16_nonzero(s: &str, name: &str) -> Result<u16, ConfigError> {
    let val = s
        .trim()
        .parse::<u16>()
        .map_err(|_| ConfigError::new(format!("invalid port for {name}: {s:?}")))?;
    if val == 0 {
        return Err(ConfigError::new(format!(
            "{name} must be in 1..=65535 (got 0)"
        )));
    }
    Ok(val)
}

fn parse_usize(s: &str, name: &str) -> Result<usize, ConfigError> {
    s.trim()
        .parse::<usize>()
        .map_err(|_| ConfigError::new(format!("invalid integer for {name}: {s:?}")))
}

fn parse_u64(s: &str, name: &str) -> Result<u64, ConfigError> {
    s.trim()
        .parse::<u64>()
        .map_err(|_| ConfigError::new(format!("invalid integer for {name}: {s:?}")))
}

fn parse_bool(s: &str, name: &str) -> Result<bool, ConfigError> {
    match s.trim().to_ascii_lowercase().as_str() {
        "1" | "true" => Ok(true),
        "0" | "false" => Ok(false),
        _ => Err(ConfigError::new(format!(
            "invalid boolean for {name}: {s:?} (expected 0, 1, true, or false)"
        ))),
    }
}

fn parse_durability(s: &str) -> Result<Durability, ConfigError> {
    match s.trim().to_ascii_lowercase().as_str() {
        "none" => Ok(Durability::None),
        "async" => Ok(Durability::Async),
        "sync" => Ok(Durability::Sync),
        _ => Err(ConfigError::new(format!(
            "invalid persistence mode {s:?}: expected none, async, or sync"
        ))),
    }
}

fn parse_merge_policy(s: &str) -> Result<MergePolicy, ConfigError> {
    match s.trim().to_ascii_lowercase().as_str() {
        "latestupdate" => Ok(MergePolicy::LatestUpdate),
        "putifabsent" => Ok(MergePolicy::PutIfAbsent),
        _ => Err(ConfigError::new(format!(
            "invalid merge_policy {s:?}: expected LatestUpdate or PutIfAbsent"
        ))),
    }
}

fn parse_backpressure(s: &str) -> Result<Backpressure, ConfigError> {
    match s.trim().to_ascii_lowercase().as_str() {
        "throw" => Ok(Backpressure::Throw),
        "drop-oldest" => Ok(Backpressure::DropOldest),
        _ => Err(ConfigError::new(format!(
            "invalid wan backpressure {s:?}: expected throw or drop-oldest"
        ))),
    }
}

fn parse_wan_merge_policy(s: &str) -> Result<WanMergePolicy, ConfigError> {
    WanMergePolicy::parse(s).ok_or_else(|| {
        ConfigError::new(format!(
            "invalid wan merge_policy {s:?}: expected latest_update, higher_hits, pass_through, put_if_absent, or discard"
        ))
    })
}

fn is_valid_map_store_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/'))
}

#[derive(Default)]
struct MapStoreDraft {
    line: usize,
    enabled: Option<bool>,
    kind: Option<MapStoreKind>,
    path: Option<PathBuf>,
    conn_str: Option<String>,
    table: Option<String>,
    key_column: Option<String>,
    value_column: Option<String>,
    write_mode: Option<WriteMode>,
    write_delay_ms: Option<u64>,
    write_batch_size: Option<usize>,
    write_coalescing: Option<bool>,
    load_on_miss: Option<bool>,
    initial_load_mode: Option<InitialLoadMode>,
}

fn finalize_map_store_draft(
    map_name: String,
    draft: MapStoreDraft,
) -> Result<MapStoreConfig, ConfigError> {
    let at_err = |msg: String| -> ConfigError {
        if draft.line > 0 {
            ConfigError::at_line(draft.line, msg)
        } else {
            ConfigError::new(msg)
        }
    };
    let kind = draft
        .kind
        .ok_or_else(|| at_err(format!("missing required 'kind' in map_stores.{map_name}")))?;

    let (write_mode, write_delay_ms) = match (draft.write_mode, draft.write_delay_ms) {
        (Some(WriteMode::WriteThrough), Some(d)) if d != 0 => {
            return Err(at_err(format!(
                "map_stores.{map_name}: write_delay_ms must be 0 when write_mode is write-through"
            )));
        }
        (Some(WriteMode::WriteBehind), Some(0)) => {
            return Err(at_err(format!(
                "map_stores.{map_name}: write_delay_ms must be >= 1 when write_mode is write-behind"
            )));
        }
        (Some(WriteMode::WriteThrough), _) => (WriteMode::WriteThrough, 0),
        (Some(WriteMode::WriteBehind), Some(d)) => (WriteMode::WriteBehind, d),
        (Some(WriteMode::WriteBehind), None) => (WriteMode::WriteBehind, 1000),
        (None, Some(d)) if d > 0 => (WriteMode::WriteBehind, d),
        (None, _) => (WriteMode::WriteThrough, 0),
    };

    let cfg = MapStoreConfig {
        map_name,
        enabled: draft.enabled.unwrap_or(true),
        kind,
        path: draft.path,
        conn_str: draft.conn_str,
        table: draft.table,
        key_column: draft.key_column.unwrap_or_else(|| "k".to_string()),
        value_column: draft.value_column.unwrap_or_else(|| "v".to_string()),
        write_mode,
        write_delay_ms,
        write_batch_size: draft.write_batch_size.unwrap_or(64),
        write_coalescing: draft.write_coalescing.unwrap_or(true),
        load_on_miss: draft.load_on_miss.unwrap_or(true),
        initial_load_mode: draft.initial_load_mode.unwrap_or(InitialLoadMode::Eager),
    };
    cfg.validate().map_err(at_err)?;
    Ok(cfg)
}

fn apply_map_store_toml_entry(
    map_name: &str,
    draft: &mut MapStoreDraft,
    entry: &TomlEntry,
) -> Result<(), ConfigError> {
    let line = entry.line;
    let sec = entry.section.as_str();
    let key = entry.key.as_str();
    let val = entry.value.clone();
    match key {
        "enabled" => draft.enabled = Some(val.into_bool(line, sec, key)?),
        "kind" => {
            let s = val.into_string(line, sec, key)?;
            draft.kind = Some(MapStoreKind::parse(&s).map_err(|e| ConfigError::at_line(line, e))?);
        }
        "path" => {
            let s = val.into_string(line, sec, key)?;
            draft.path = non_empty_opt(s).map(PathBuf::from);
        }
        "conn_str" => {
            let s = val.into_string(line, sec, key)?;
            draft.conn_str = non_empty_opt(s);
        }
        "table" => {
            let s = val.into_string(line, sec, key)?;
            draft.table = non_empty_opt(s);
        }
        "key_column" => {
            draft.key_column = Some(val.into_string(line, sec, key)?);
        }
        "value_column" => {
            draft.value_column = Some(val.into_string(line, sec, key)?);
        }
        "write_mode" => {
            let s = val.into_string(line, sec, key)?;
            draft.write_mode =
                Some(WriteMode::parse(&s).map_err(|e| ConfigError::at_line(line, e))?);
        }
        "write_delay_ms" => {
            draft.write_delay_ms = Some(val.into_u64(line, sec, key)?);
        }
        "write_batch_size" => {
            draft.write_batch_size = Some(val.into_usize(line, sec, key)?);
        }
        "write_coalescing" => {
            draft.write_coalescing = Some(val.into_bool(line, sec, key)?);
        }
        "load_on_miss" => {
            draft.load_on_miss = Some(val.into_bool(line, sec, key)?);
        }
        "initial_load_mode" => {
            let s = val.into_string(line, sec, key)?;
            draft.initial_load_mode =
                Some(InitialLoadMode::parse(&s).map_err(|e| ConfigError::at_line(line, e))?);
        }
        _ => {
            return Err(ConfigError::at_line(
                line,
                format!("unknown configuration key '{key}' in section [map_stores.{map_name}]"),
            ));
        }
    }
    Ok(())
}

fn parse_map_store_spec(raw: &str, source: &str) -> Result<MapStoreConfig, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ConfigError::new(format!(
            "{source} entry must not be empty"
        )));
    }
    let Some((map_name_raw, rest)) = trimmed.split_once(':') else {
        return Err(ConfigError::new(format!(
            "invalid {source} spec {raw:?}: expected <map_name>:<kind>:<target>[,<opt>=<val>...]"
        )));
    };
    let map_name = map_name_raw.trim();
    if !is_valid_map_store_name(map_name) {
        return Err(ConfigError::new(format!(
            "invalid map_name {map_name:?} in {source}"
        )));
    }
    let Some((kind_raw, target_and_opts)) = rest.split_once(':') else {
        return Err(ConfigError::new(format!(
            "invalid {source} spec {raw:?}: expected <map_name>:<kind>:<target>[,<opt>=<val>...]"
        )));
    };
    let kind =
        MapStoreKind::parse(kind_raw).map_err(|e| ConfigError::new(format!("{source}: {e}")))?;

    let mut draft = MapStoreDraft {
        kind: Some(kind),
        ..MapStoreDraft::default()
    };

    let mut parts = target_and_opts.split(',');
    let target_raw = parts.next().unwrap_or("").trim();
    if !target_raw.is_empty() {
        match kind {
            MapStoreKind::Filesystem => {
                let p = target_raw
                    .strip_prefix("path=")
                    .unwrap_or(target_raw)
                    .trim();
                if !p.is_empty() {
                    draft.path = Some(PathBuf::from(p));
                }
            }
            MapStoreKind::Postgres => {
                let cs = target_raw
                    .strip_prefix("conn_str=")
                    .or_else(|| target_raw.strip_prefix("conn="))
                    .unwrap_or(target_raw)
                    .trim();
                if !cs.is_empty() {
                    draft.conn_str = Some(cs.to_string());
                }
            }
        }
    }

    for opt_raw in parts {
        let opt = opt_raw.trim();
        if opt.is_empty() {
            return Err(ConfigError::new(format!(
                "empty option in {source} spec {raw:?}"
            )));
        }
        let Some((k, v)) = opt.split_once('=') else {
            return Err(ConfigError::new(format!(
                "invalid option {opt:?} in {source} spec {raw:?}: expected key=val"
            )));
        };
        let k = k.trim();
        let v = v.trim();
        match k {
            "enabled" => draft.enabled = Some(parse_bool(v, source)?),
            "path" => draft.path = non_empty_opt(v.to_string()).map(PathBuf::from),
            "conn" | "conn_str" => draft.conn_str = non_empty_opt(v.to_string()),
            "table" => draft.table = non_empty_opt(v.to_string()),
            "key_column" => draft.key_column = Some(v.to_string()),
            "value_column" => draft.value_column = Some(v.to_string()),
            "write_mode" => {
                draft.write_mode = Some(
                    WriteMode::parse(v).map_err(|e| ConfigError::new(format!("{source}: {e}")))?,
                );
            }
            "write_delay_ms" => draft.write_delay_ms = Some(parse_u64(v, source)?),
            "write_batch_size" => draft.write_batch_size = Some(parse_usize(v, source)?),
            "write_coalescing" => draft.write_coalescing = Some(parse_bool(v, source)?),
            "load_on_miss" => draft.load_on_miss = Some(parse_bool(v, source)?),
            "initial_load_mode" => {
                draft.initial_load_mode = Some(
                    InitialLoadMode::parse(v)
                        .map_err(|e| ConfigError::new(format!("{source}: {e}")))?,
                );
            }
            _ => {
                return Err(ConfigError::new(format!(
                    "unknown option {k:?} in {source} spec {raw:?}"
                )));
            }
        }
    }

    finalize_map_store_draft(map_name.to_string(), draft)
}

fn parse_map_store_env_list(raw: &str) -> Result<Vec<MapStoreConfig>, ConfigError> {
    let mut out = Vec::new();
    for seg in raw.split(';') {
        let trimmed = seg.trim();
        if trimmed.is_empty() {
            return Err(ConfigError::new(format!(
                "empty entry in BONSAI_MAP_STORES: {raw:?}"
            )));
        }
        out.push(parse_map_store_spec(trimmed, "BONSAI_MAP_STORES")?);
    }
    Ok(out)
}

/// Parse a human-readable memory size (e.g. `"512M"`, `"4G"`, `"1024MiB"`,
/// `"1048576"`) into bytes using checked multiplication.
pub fn parse_memory_bytes(raw: &str, name: &str) -> Result<u64, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ConfigError::new(format!("{name} must not be empty")));
    }
    let split_idx = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (digits, rest) = trimmed.split_at(split_idx);
    if digits.is_empty() {
        return Err(ConfigError::new(format!(
            "invalid memory size for {name}: {raw:?}"
        )));
    }
    let base = digits
        .parse::<u64>()
        .map_err(|_| ConfigError::new(format!("memory size overflow for {name}: {raw:?}")))?;
    let suffix = rest.trim().to_ascii_uppercase();
    let mult: u64 = match suffix.as_str() {
        "" | "B" => 1,
        "K" | "KIB" => 1024,
        "KB" => 1000,
        "M" | "MIB" => 1_048_576,
        "MB" => 1_000_000,
        "G" | "GIB" => 1_073_741_824,
        "GB" => 1_000_000_000,
        "T" | "TIB" => 1_099_511_627_776,
        "TB" => 1_000_000_000_000,
        _ => {
            return Err(ConfigError::new(format!(
                "invalid memory size unit for {name}: {raw:?} (expected B, K/KiB/KB, M/MiB/MB, G/GiB/GB, or T/TiB/TB)"
            )));
        }
    };
    base.checked_mul(mult)
        .ok_or_else(|| ConfigError::new(format!("memory size overflow for {name}: {raw:?}")))
}

/// Parse a global memory eviction policy (`lru`, `lfu`, `reject`, or `none`).
pub fn parse_global_eviction_policy(raw: &str) -> Result<GlobalEvictionPolicy, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "none" => Ok(GlobalEvictionPolicy::None),
        "lru" => Ok(GlobalEvictionPolicy::Lru),
        "lfu" => Ok(GlobalEvictionPolicy::Lfu),
        "reject" => Ok(GlobalEvictionPolicy::Reject),
        _ => Err(ConfigError::new(format!(
            "invalid eviction_policy {raw:?}: expected lru, lfu, reject, or none"
        ))),
    }
}

/// Parse a structured log format (`text` or `json`).
pub fn parse_log_format(raw: &str) -> Result<LogFormat, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "text" => Ok(LogFormat::Text),
        "json" => Ok(LogFormat::Json),
        _ => Err(ConfigError::new(format!(
            "invalid log_format {raw:?}: expected text or json"
        ))),
    }
}

/// Parse a structured log level (`error`, `warn`, `info`, `debug`, or `trace`).
pub fn parse_log_level(raw: &str) -> Result<LogLevel, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "error" => Ok(LogLevel::Error),
        "warn" => Ok(LogLevel::Warn),
        "info" => Ok(LogLevel::Info),
        "debug" => Ok(LogLevel::Debug),
        "trace" => Ok(LogLevel::Trace),
        _ => Err(ConfigError::new(format!(
            "invalid log_level {raw:?}: expected error, warn, info, debug, or trace"
        ))),
    }
}

fn parse_comma_list(s: &str, name: &str) -> Result<Vec<String>, ConfigError> {
    let mut out = Vec::new();
    for raw in s.split(',') {
        let item = raw.trim();
        if item.is_empty() {
            return Err(ConfigError::new(format!(
                "empty entry in {name} list: {s:?}"
            )));
        }
        out.push(item.to_string());
    }
    Ok(out)
}

fn parse_peer_list(s: &str) -> Result<Vec<PeerSpec>, ConfigError> {
    let items = parse_comma_list(s, "peers")?;
    items.iter().map(|it| parse_peer_spec(it)).collect()
}

/// Parse a peer entry formatted as `host`, `host:client_port`,
/// `host:client_port@member_port`, or IPv6 `[addr]`, `[addr]:port`,
/// `[addr]:port@mport`.
pub fn parse_peer_spec(raw: &str) -> Result<PeerSpec, ConfigError> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(ConfigError::new("peer entry must not be empty"));
    }
    if s.chars().any(char::is_whitespace) {
        return Err(ConfigError::new(format!(
            "peer entry must not contain whitespace: {s:?}"
        )));
    }

    if let Some(after_open) = s.strip_prefix('[') {
        let close = after_open
            .find(']')
            .ok_or_else(|| ConfigError::new(format!("unclosed '[' in IPv6 peer entry: {s:?}")))?;
        let host = &after_open[..close];
        if host.is_empty() || host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(ConfigError::new(format!(
                "invalid IPv6 host in peer entry: {s:?}"
            )));
        }
        let rest = &after_open[close + 1..];
        if rest.is_empty() {
            return Ok(PeerSpec {
                host: host.to_string(),
                client_port: None,
                member_port: None,
            });
        }
        let port_part = rest.strip_prefix(':').ok_or_else(|| {
            ConfigError::new(format!("expected ':<port>' after ']' in peer entry: {s:?}"))
        })?;
        let (cport, mport) = parse_client_member_ports(port_part, s)?;
        return Ok(PeerSpec {
            host: host.to_string(),
            client_port: Some(cport),
            member_port: mport,
        });
    }

    // Bare IPv6 address without brackets (e.g. "::1").
    if s.parse::<IpAddr>().is_ok() {
        return Ok(PeerSpec {
            host: s.to_string(),
            client_port: None,
            member_port: None,
        });
    }

    if let Some((host, port_part)) = s.split_once(':') {
        if host.is_empty() {
            return Err(ConfigError::new(format!("empty host in peer entry: {s:?}")));
        }
        if port_part.contains(':') {
            return Err(ConfigError::new(format!(
                "IPv6 address with port must be bracketed as [addr]:port in {s:?}"
            )));
        }
        validate_host_or_ip(host, "peers")?;
        let (cport, mport) = parse_client_member_ports(port_part, s)?;
        Ok(PeerSpec {
            host: host.to_string(),
            client_port: Some(cport),
            member_port: mport,
        })
    } else {
        if s.contains('@') {
            return Err(ConfigError::new(format!(
                "peer entry with @member_port must include :client_port: {s:?}"
            )));
        }
        validate_host_or_ip(s, "peers")?;
        Ok(PeerSpec {
            host: s.to_string(),
            client_port: None,
            member_port: None,
        })
    }
}

fn parse_client_member_ports(
    port_part: &str,
    full: &str,
) -> Result<(u16, Option<u16>), ConfigError> {
    if let Some((cp_s, mp_s)) = port_part.split_once('@') {
        let cp = parse_u16_nonzero(cp_s, full)?;
        let mp = parse_u16_nonzero(mp_s, full)?;
        Ok((cp, Some(mp)))
    } else {
        let cp = parse_u16_nonzero(port_part, full)?;
        Ok((cp, None))
    }
}

fn validate_host_or_ip(host: &str, field: &str) -> Result<(), ConfigError> {
    if host.is_empty() || host.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(ConfigError::new(format!(
            "{field} must be a valid non-empty IP or hostname (got {host:?})"
        )));
    }
    if host.parse::<IpAddr>().is_ok() {
        return Ok(());
    }
    if host.contains(':') || host.contains('/') {
        return Err(ConfigError::new(format!(
            "{field} must be a host/IP without port or path (got {host:?})"
        )));
    }
    if host.starts_with('.') || host.ends_with('.') || host.starts_with('-') || host.ends_with('-')
    {
        return Err(ConfigError::new(format!(
            "{field} is not a valid hostname (got {host:?})"
        )));
    }
    if !host
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_')
    {
        return Err(ConfigError::new(format!(
            "{field} contains invalid hostname characters (got {host:?})"
        )));
    }
    Ok(())
}

fn validate_host_port(target: &str, field: &str) -> Result<(), ConfigError> {
    let s = target.trim();
    if s.is_empty() || s.chars().any(char::is_whitespace) {
        return Err(ConfigError::new(format!(
            "{field} entry must be non-empty host:port (got {target:?})"
        )));
    }
    if let Some(after_open) = s.strip_prefix('[') {
        let close = after_open
            .find(']')
            .ok_or_else(|| ConfigError::new(format!("unclosed '[' in {field} entry {target:?}")))?;
        let host = &after_open[..close];
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(ConfigError::new(format!(
                "invalid IPv6 address in {field} entry {target:?}"
            )));
        }
        let port_str = after_open[close + 1..].strip_prefix(':').ok_or_else(|| {
            ConfigError::new(format!("{field} entry must include :port (got {target:?})"))
        })?;
        parse_u16_nonzero(port_str, field)?;
        return Ok(());
    }
    let (host, port_str) = s.split_once(':').ok_or_else(|| {
        ConfigError::new(format!("{field} entry must be host:port (got {target:?})"))
    })?;
    if port_str.contains(':') {
        return Err(ConfigError::new(format!(
            "IPv6 target must be bracketed as [addr]:port in {field} (got {target:?})"
        )));
    }
    validate_host_or_ip(host, field)?;
    parse_u16_nonzero(port_str, field)?;
    Ok(())
}

fn validate_dns_target(target: &str) -> Result<(), ConfigError> {
    let s = target.trim();
    if s.is_empty() || s.chars().any(char::is_whitespace) {
        return Err(ConfigError::new(
            "cluster.discover_dns must not be empty or whitespace",
        ));
    }
    if let Some((host, port_str)) = s.rsplit_once(':') {
        if s.starts_with('[') || !s[..s.len() - port_str.len() - 1].contains(':') {
            if let Some(inner) = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
                if inner.parse::<std::net::Ipv6Addr>().is_err() {
                    return Err(ConfigError::new(format!(
                        "invalid IPv6 address in cluster.discover_dns: {target:?}"
                    )));
                }
            } else {
                validate_host_or_ip(host, "cluster.discover_dns")?;
            }
            parse_u16_nonzero(port_str, "cluster.discover_dns")?;
            return Ok(());
        }
    }
    validate_host_or_ip(s, "cluster.discover_dns")
}

// ---- Strict from-scratch TOML parser ----------------------------------------

#[derive(Debug, Clone)]
enum TomlValue {
    Str(String),
    Int(i64),
    Bool(bool),
    Array(Vec<String>),
}

impl TomlValue {
    fn type_name(&self) -> &'static str {
        match self {
            TomlValue::Str(_) => "string",
            TomlValue::Int(_) => "integer",
            TomlValue::Bool(_) => "boolean",
            TomlValue::Array(_) => "array",
        }
    }

    fn into_string(self, line: usize, sec: &str, key: &str) -> Result<String, ConfigError> {
        match self {
            TomlValue::Str(s) => Ok(s),
            other => Err(ConfigError::at_line(
                line,
                format!(
                    "type mismatch for [{sec}] {key}: expected string, got {}",
                    other.type_name()
                ),
            )),
        }
    }

    fn into_bool(self, line: usize, sec: &str, key: &str) -> Result<bool, ConfigError> {
        match self {
            TomlValue::Bool(b) => Ok(b),
            other => Err(ConfigError::at_line(
                line,
                format!(
                    "type mismatch for [{sec}] {key}: expected boolean, got {}",
                    other.type_name()
                ),
            )),
        }
    }

    fn into_u64(self, line: usize, sec: &str, key: &str) -> Result<u64, ConfigError> {
        match self {
            TomlValue::Int(v) if v >= 0 => Ok(v as u64),
            TomlValue::Int(v) => Err(ConfigError::at_line(
                line,
                format!("[{sec}] {key} must be non-negative (got {v})"),
            )),
            other => Err(ConfigError::at_line(
                line,
                format!(
                    "type mismatch for [{sec}] {key}: expected non-negative integer, got {}",
                    other.type_name()
                ),
            )),
        }
    }

    fn into_usize(self, line: usize, sec: &str, key: &str) -> Result<usize, ConfigError> {
        let v = self.into_u64(line, sec, key)?;
        usize::try_from(v).map_err(|_| {
            ConfigError::at_line(line, format!("[{sec}] {key} integer {v} out of range"))
        })
    }

    fn into_u16_nonzero(self, line: usize, sec: &str, key: &str) -> Result<u16, ConfigError> {
        let v = self.into_u64(line, sec, key)?;
        if v == 0 || v > 65535 {
            return Err(ConfigError::at_line(
                line,
                format!("[{sec}] {key} must be in 1..=65535 (got {v})"),
            ));
        }
        Ok(v as u16)
    }

    fn into_string_array(
        self,
        line: usize,
        sec: &str,
        key: &str,
    ) -> Result<Vec<String>, ConfigError> {
        match self {
            TomlValue::Array(a) => Ok(a),
            other => Err(ConfigError::at_line(
                line,
                format!(
                    "type mismatch for [{sec}] {key}: expected array of strings, got {}",
                    other.type_name()
                ),
            )),
        }
    }
}

#[derive(Debug, Clone)]
struct TomlEntry {
    line: usize,
    section: String,
    key: String,
    value: TomlValue,
}

const VALID_SECTIONS: [&str; 6] = ["server", "cluster", "cp", "persistence", "security", "wan"];

struct TomlScanner<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    line: usize,
}

impl<'a> TomlScanner<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            line: 1,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn skip_horiz_ws(&mut self) {
        while let Some(b) = self.peek() {
            if b == b' ' || b == b'\t' {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn skip_ws_and_comments_multiline(&mut self) {
        loop {
            while let Some(b) = self.peek() {
                match b {
                    b' ' | b'\t' | b'\r' => self.pos += 1,
                    b'\n' => {
                        self.pos += 1;
                        self.line += 1;
                    }
                    _ => break,
                }
            }
            if self.peek() == Some(b'#') {
                while let Some(b) = self.peek() {
                    self.pos += 1;
                    if b == b'\n' {
                        self.line += 1;
                        break;
                    }
                }
            } else {
                break;
            }
        }
    }

    fn finish_line(&mut self) -> Result<(), ConfigError> {
        self.skip_horiz_ws();
        if self.peek() == Some(b'#') {
            while let Some(b) = self.peek() {
                if b == b'\n' {
                    break;
                }
                self.pos += 1;
            }
        }
        match self.peek() {
            None => Ok(()),
            Some(b'\n') => {
                self.pos += 1;
                self.line += 1;
                Ok(())
            }
            Some(b'\r') => {
                self.pos += 1;
                if self.peek() == Some(b'\n') {
                    self.pos += 1;
                }
                self.line += 1;
                Ok(())
            }
            Some(b) => Err(ConfigError::at_line(
                self.line,
                format!("unexpected trailing character '{}'", b as char),
            )),
        }
    }

    fn parse_section_header(&mut self) -> Result<String, ConfigError> {
        let start_line = self.line;
        self.pos += 1; // consume '['
        self.skip_horiz_ws();
        if self.peek() == Some(b'[') {
            return Err(ConfigError::at_line(
                start_line,
                "array-of-tables '[[' headers are not supported",
            ));
        }
        let name_start = self.pos;
        while let Some(b) = self.peek() {
            if b == b']' || b == b'\n' || b == b'\r' || b == b'#' {
                break;
            }
            self.pos += 1;
        }
        let raw_name = self.src[name_start..self.pos].trim();
        if self.peek() != Some(b']') {
            return Err(ConfigError::at_line(
                start_line,
                "unclosed [section] header",
            ));
        }
        self.pos += 1; // consume ']'
        self.finish_line()?;

        if let Some(map_name) = raw_name.strip_prefix("map_stores.") {
            if !is_valid_map_store_name(map_name) {
                return Err(ConfigError::at_line(
                    start_line,
                    format!("invalid section header [{raw_name}]"),
                ));
            }
            return Ok(raw_name.to_string());
        }

        if raw_name.is_empty()
            || !raw_name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(ConfigError::at_line(
                start_line,
                format!("invalid section header [{raw_name}]"),
            ));
        }
        if !VALID_SECTIONS.contains(&raw_name) {
            return Err(ConfigError::at_line(
                start_line,
                format!("unknown configuration section [{raw_name}]"),
            ));
        }
        Ok(raw_name.to_string())
    }

    fn parse_key(&mut self) -> Result<String, ConfigError> {
        let start_line = self.line;
        let start = self.pos;
        while let Some(b) = self.peek() {
            if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
                self.pos += 1;
            } else {
                break;
            }
        }
        if self.pos == start {
            let ch = self.peek().map(|b| b as char).unwrap_or('?');
            return Err(ConfigError::at_line(
                start_line,
                format!("expected key name, found '{ch}'"),
            ));
        }
        Ok(self.src[start..self.pos].to_string())
    }

    fn parse_value(&mut self) -> Result<TomlValue, ConfigError> {
        let line = self.line;
        match self.peek() {
            Some(b'"') => Ok(TomlValue::Str(self.parse_basic_string()?)),
            Some(b'\'') => Ok(TomlValue::Str(self.parse_literal_string()?)),
            Some(b'[') => Ok(TomlValue::Array(self.parse_string_array()?)),
            Some(b't') | Some(b'f') => Ok(TomlValue::Bool(self.parse_bool_literal()?)),
            Some(b) if b.is_ascii_digit() || b == b'+' || b == b'-' => {
                Ok(TomlValue::Int(self.parse_int_literal()?))
            }
            Some(b) => Err(ConfigError::at_line(
                line,
                format!("unexpected value starting with '{}'", b as char),
            )),
            None => Err(ConfigError::at_line(line, "missing value after '='")),
        }
    }

    fn parse_basic_string(&mut self) -> Result<String, ConfigError> {
        let start_line = self.line;
        self.pos += 1; // opening '"'
        let mut out = String::new();
        while let Some(b) = self.peek() {
            match b {
                b'"' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\n' | b'\r' => {
                    return Err(ConfigError::at_line(
                        start_line,
                        "unterminated string literal",
                    ));
                }
                b'\\' => {
                    self.pos += 1;
                    let esc = self.peek().ok_or_else(|| {
                        ConfigError::at_line(start_line, "unterminated escape in string")
                    })?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => out.push(self.parse_unicode_escape(start_line, 4)?),
                        b'U' => out.push(self.parse_unicode_escape(start_line, 8)?),
                        other => {
                            return Err(ConfigError::at_line(
                                start_line,
                                format!("invalid escape sequence '\\{}'", other as char),
                            ));
                        }
                    }
                }
                c if c < 0x20 && c != b'\t' => {
                    return Err(ConfigError::at_line(
                        start_line,
                        "unescaped control character in string",
                    ));
                }
                _ => {
                    let ch = self.src[self.pos..].chars().next().ok_or_else(|| {
                        ConfigError::at_line(start_line, "unterminated string literal")
                    })?;
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
        }
        Err(ConfigError::at_line(
            start_line,
            "unterminated string literal",
        ))
    }

    fn parse_unicode_escape(
        &mut self,
        start_line: usize,
        digits: usize,
    ) -> Result<char, ConfigError> {
        if self.pos + digits > self.bytes.len() {
            return Err(ConfigError::at_line(start_line, "truncated unicode escape"));
        }
        let hex = &self.src[self.pos..self.pos + digits];
        self.pos += digits;
        let code = u32::from_str_radix(hex, 16).map_err(|_| {
            ConfigError::at_line(start_line, format!("invalid unicode escape '{hex}'"))
        })?;
        char::from_u32(code).ok_or_else(|| {
            ConfigError::at_line(start_line, format!("invalid unicode scalar 0x{hex}"))
        })
    }

    fn parse_literal_string(&mut self) -> Result<String, ConfigError> {
        let start_line = self.line;
        self.pos += 1; // opening '\''
        let mut out = String::new();
        while let Some(b) = self.peek() {
            match b {
                b'\'' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\n' | b'\r' => {
                    return Err(ConfigError::at_line(
                        start_line,
                        "unterminated literal string",
                    ));
                }
                c if c < 0x20 && c != b'\t' => {
                    return Err(ConfigError::at_line(
                        start_line,
                        "unescaped control character in literal string",
                    ));
                }
                _ => {
                    let ch = self.src[self.pos..].chars().next().ok_or_else(|| {
                        ConfigError::at_line(start_line, "unterminated literal string")
                    })?;
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
        }
        Err(ConfigError::at_line(
            start_line,
            "unterminated literal string",
        ))
    }

    fn parse_string_array(&mut self) -> Result<Vec<String>, ConfigError> {
        let start_line = self.line;
        self.pos += 1; // '['
        let mut items = Vec::new();
        loop {
            self.skip_ws_and_comments_multiline();
            match self.peek() {
                None => {
                    return Err(ConfigError::at_line(start_line, "unterminated array '['"));
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(items);
                }
                Some(b'"') => items.push(self.parse_basic_string()?),
                Some(b'\'') => items.push(self.parse_literal_string()?),
                Some(b) => {
                    return Err(ConfigError::at_line(
                        self.line,
                        format!(
                            "expected string element or ']' in array, found '{}'",
                            b as char
                        ),
                    ));
                }
            }
            self.skip_ws_and_comments_multiline();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(items);
                }
                None => {
                    return Err(ConfigError::at_line(start_line, "unterminated array '['"));
                }
                Some(b) => {
                    return Err(ConfigError::at_line(
                        self.line,
                        format!("expected ',' or ']' in array, found '{}'", b as char),
                    ));
                }
            }
        }
    }

    fn parse_bool_literal(&mut self) -> Result<bool, ConfigError> {
        let line = self.line;
        let rest = &self.src[self.pos..];
        let (val, len) = if rest.starts_with("true") {
            (true, 4)
        } else if rest.starts_with("false") {
            (false, 5)
        } else {
            return Err(ConfigError::at_line(line, "invalid literal value"));
        };
        if let Some(next) = self.bytes.get(self.pos + len).copied() {
            if next.is_ascii_alphanumeric() || next == b'_' {
                return Err(ConfigError::at_line(line, "invalid literal value"));
            }
        }
        self.pos += len;
        Ok(val)
    }

    fn parse_int_literal(&mut self) -> Result<i64, ConfigError> {
        let line = self.line;
        let start = self.pos;
        if matches!(self.peek(), Some(b'+') | Some(b'-')) {
            self.pos += 1;
        }
        while let Some(b) = self.peek() {
            if b.is_ascii_digit() || b == b'_' {
                self.pos += 1;
            } else if b == b'.' || b == b'e' || b == b'E' || b.is_ascii_alphabetic() {
                return Err(ConfigError::at_line(
                    line,
                    "invalid integer literal (floats and suffixes are not supported)",
                ));
            } else {
                break;
            }
        }
        let raw = &self.src[start..self.pos];
        let unsigned = raw
            .strip_prefix('+')
            .or_else(|| raw.strip_prefix('-'))
            .unwrap_or(raw);
        if unsigned.is_empty()
            || unsigned.starts_with('_')
            || unsigned.ends_with('_')
            || unsigned.contains("__")
        {
            return Err(ConfigError::at_line(
                line,
                format!("invalid integer literal {raw:?}"),
            ));
        }
        if unsigned.len() > 1 && unsigned.starts_with('0') {
            return Err(ConfigError::at_line(
                line,
                format!("leading zeros are not allowed in integer {raw:?}"),
            ));
        }
        let clean: String = raw.chars().filter(|&c| c != '_').collect();
        clean.parse::<i64>().map_err(|_| {
            ConfigError::at_line(line, format!("integer literal {raw:?} out of range"))
        })
    }
}

struct ParsedToml {
    entries: Vec<TomlEntry>,
    map_store_sections: Vec<(usize, String)>,
}

fn parse_toml(input: &str) -> Result<ParsedToml, ConfigError> {
    let mut sc = TomlScanner::new(input);
    let mut entries = Vec::new();
    let mut map_store_sections = Vec::new();
    let mut current_section: Option<String> = None;
    let mut seen_sections: HashSet<String> = HashSet::new();
    let mut seen_keys: HashMap<String, HashSet<String>> = HashMap::new();

    loop {
        sc.skip_ws_and_comments_multiline();
        if sc.is_eof() {
            break;
        }
        if sc.peek() == Some(b'[') {
            let line = sc.line;
            let sec = sc.parse_section_header()?;
            if !seen_sections.insert(sec.clone()) {
                return Err(ConfigError::at_line(
                    line,
                    format!("duplicate section [{sec}]"),
                ));
            }
            if sec.starts_with("map_stores.") {
                map_store_sections.push((line, sec.clone()));
            }
            current_section = Some(sec);
            continue;
        }

        let line = sc.line;
        let sec = current_section.as_ref().ok_or_else(|| {
            ConfigError::at_line(line, "top-level keys outside any [section] are not allowed")
        })?;
        let key = sc.parse_key()?;
        sc.skip_horiz_ws();
        if sc.peek() != Some(b'=') {
            return Err(ConfigError::at_line(
                line,
                format!("expected '=' after key '{key}'"),
            ));
        }
        sc.pos += 1; // consume '='
        sc.skip_horiz_ws();
        let value = sc.parse_value()?;
        sc.finish_line()?;

        let sec_keys = seen_keys.entry(sec.clone()).or_default();
        if !sec_keys.insert(key.clone()) {
            return Err(ConfigError::at_line(
                line,
                format!("duplicate key '{key}' in section [{sec}]"),
            ));
        }
        entries.push(TomlEntry {
            line,
            section: sec.clone(),
            key,
            value,
        });
    }
    Ok(ParsedToml {
        entries,
        map_store_sections,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_path(suffix: &str) -> PathBuf {
        let id = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "bonsai_cfg_test_{}_{}_{suffix}",
            std::process::id(),
            id
        ))
    }

    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn map_env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |k: &str| map.get(k).cloned()
    }

    #[test]
    fn example_toml_parses_and_validates() {
        let raw = include_str!("../../../bonsaigrid.example.toml");
        let cfg = ServerConfig::from_toml_str(raw).expect("bonsaigrid.example.toml must be valid");
        assert_eq!(cfg.server.bind_host, "127.0.0.1");
        assert_eq!(cfg.effective_client_port(), 5701);
        assert_eq!(cfg.effective_member_port(), 7701);
        assert_eq!(cfg.cluster.name, "dev");
        assert_eq!(cfg.cluster.members, 1);
        assert_eq!(cfg.persistence.mode, Durability::None);
        assert_eq!(cfg.security.tls_mode, TlsMode::Disabled);
        assert_eq!(cfg.wan.port, 7801);
    }

    #[test]
    fn cli_help_and_version() {
        let help = ServerConfig::parse_cli_from(["bonsaigrid", "--help"], no_env).unwrap();
        assert!(matches!(help, CliAction::Help(s) if s.contains("--bind-host")));

        let ver = ServerConfig::parse_cli_from(["bonsaigrid", "--version"], no_env).unwrap();
        assert!(matches!(ver, CliAction::Version(s) if s.contains("bonsaigrid")));
    }

    #[test]
    fn precedence_cli_over_env_over_toml_over_defaults() {
        let path = temp_path("prec.toml");
        std::fs::write(
            &path,
            r#"
[server]
bind_host = "0.0.0.0"
client_port = 6100
cores = 2
shutdown_drain_ms = 2500

[cluster]
name = "from-toml"
members = 3
peers = ["node-a:6100", "node-b:6100"]

[security]
admin_token = "toml-token"
"#,
        )
        .unwrap();

        let env = map_env(&[
            ("BONSAI_CONFIG", path.to_str().unwrap()),
            ("BONSAI_CLIENT_PORT", "6200"),
            ("BONSAI_CLUSTER", "from-env"),
            ("BONSAI_ADMIN_TOKEN", ""), // empty optional env var must NOT clobber TOML
        ]);

        let action = ServerConfig::parse_cli_from(
            ["bonsaigrid", "--client-port", "6300", "--cores", "4"],
            env,
        )
        .unwrap();
        let CliAction::Run(cfg) = action else {
            panic!("expected Run");
        };
        assert_eq!(cfg.server.bind_host, "0.0.0.0");
        assert_eq!(cfg.server.client_port, Some(6300)); // CLI > env > TOML
        assert_eq!(cfg.server.cores, Some(4)); // CLI > TOML
        assert_eq!(cfg.server.shutdown_drain_ms, 2500); // TOML > default
        assert_eq!(cfg.cluster.name, "from-env"); // env > TOML
        assert_eq!(cfg.security.admin_token.as_deref(), Some("toml-token")); // empty env unset
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn strict_toml_rejects_unknown_keys_sections_dups_syntax_and_types() {
        let bad_cases = [
            "bind_host = \"127.0.0.1\"",
            "[clustre]\nname = \"x\"",
            "[server]\ncorse = 4",
            "[server]\ncores = 2\ncores = 4",
            "[server]\ncores = 2\n[server]\nbind_host = \"127.0.0.1\"",
            "[server]\ncores = \"four\"",
            "[server]\ncores = -1",
            "[server]\nbind_host = \"unterminated",
            "[cluster]\npeers = [\"a:5701\", 123]",
            "[cluster]\npeers = [\"a:5701\"",
            "[server\nbind_host = \"127.0.0.1\"",
            "[server]\nverify_partition = true trailing",
        ];
        for case in bad_cases {
            let err = ServerConfig::from_toml_str(case)
                .expect_err(&format!("expected error for:\n{case}"));
            assert!(err.line.is_some(), "expected line number in {err}");
        }
    }

    #[test]
    fn semantic_validation_rules_fail_fast() {
        // Mutual exclusion discover_dns + peers
        assert!(ServerConfig::from_toml_str(
            r#"
[cluster]
peers = ["a:5701"]
discover_dns = "svc.local"
"#
        )
        .is_err());

        // hb_timeout_ms <= hb_interval_ms
        assert!(ServerConfig::from_toml_str(
            r#"
[cluster]
hb_interval_ms = 500
hb_timeout_ms = 500
"#
        )
        .is_err());

        // persistence without dir
        assert!(ServerConfig::from_toml_str(
            r#"
[persistence]
mode = "async"
"#
        )
        .is_err());

        // cores out of range & tpc overflow
        assert!(ServerConfig::from_toml_str("[server]\ncores = 257").is_err());
        assert!(ServerConfig::from_toml_str("[server]\ncores = 4\ntpc_base_port = 65534").is_err());

        // user without pass
        assert!(ServerConfig::from_toml_str("[security]\nuser = \"alice\"").is_err());

        // empty cluster name
        assert!(ServerConfig::from_toml_str("[cluster]\nname = \"\"").is_err());

        // discover_interval_ms < 100
        assert!(ServerConfig::from_toml_str("[cluster]\ndiscover_interval_ms = 50").is_err());

        // Invalid env var values fail fast
        let bad_env = map_env(&[("BONSAI_CORES", "abc")]);
        assert!(ServerConfig::parse_cli_from(["bonsaigrid"], bad_env).is_err());

        let bad_port = map_env(&[("BONSAI_CLIENT_PORT", "0")]);
        assert!(ServerConfig::parse_cli_from(["bonsaigrid"], bad_port).is_err());

        let bad_bool = map_env(&[("BONSAI_CP", "maybe")]);
        assert!(ServerConfig::parse_cli_from(["bonsaigrid"], bad_bool).is_err());
    }

    #[test]
    fn peer_parsing_and_port_inference_and_ipv6() {
        let p1 = parse_peer_spec("node-1:5701").unwrap();
        assert_eq!(p1.host, "node-1");
        assert_eq!(p1.client_port, Some(5701));
        assert_eq!(p1.member_port, None);

        let p2 = parse_peer_spec("[::1]:15701@17701").unwrap();
        assert_eq!(p2.host, "::1");
        assert_eq!(p2.client_port, Some(15701));
        assert_eq!(p2.member_port, Some(17701));

        let p3 = parse_peer_spec("node-2").unwrap();
        assert_eq!(p3.host, "node-2");
        assert_eq!(p3.client_port, None);

        assert!(parse_peer_spec("").is_err());
        assert!(parse_peer_spec("node:0").is_err());
        assert!(parse_peer_spec("node@7701").is_err());
        assert!(parse_peer_spec("[::1:5701").is_err());
        assert!(parse_peer_spec("[not_an_ipv6]:5701").is_err());
        assert!(parse_peer_spec("[::1::2]:5701").is_err());
        assert!(parse_peer_spec("[bad!host]").is_err());
        assert!(parse_peer_spec("[127.0.0.1]:5701").is_err());
        assert!(parse_peer_spec("bad/host:5701").is_err());

        // Localhost multi-port inference: 15702 -> 17702 automatically
        let cfg = ServerConfig::parse_cli_from(
            [
                "bonsaigrid",
                "--advertise-host",
                "127.0.0.1",
                "--client-port",
                "15701",
                "--member-port",
                "17701",
                "--peers",
                "127.0.0.1:15701,127.0.0.1:15702",
            ],
            no_env,
        )
        .unwrap();
        let CliAction::Run(cfg) = cfg else {
            panic!("expected Run");
        };
        let plan = cfg.resolve_cluster_plan();
        assert_eq!(plan.mode, ClusterMode::ExplicitPeers);
        assert_eq!(plan.self_index, 0);
        assert!(!plan.joining);
        assert_eq!(plan.bootstrap_members[0].member_port, 17701);
        assert_eq!(plan.bootstrap_members[1].member_port, 17702);

        // Multi-host same-port inference: all share 5701 -> all get 7701
        let cfg_mh = ServerConfig::parse_cli_from(
            [
                "bonsaigrid",
                "--bind-host",
                "0.0.0.0",
                "--advertise-host",
                "bonsai-2",
                "--peers",
                "bonsai-1:5701,bonsai-2:5701,bonsai-3:5701",
            ],
            no_env,
        )
        .unwrap();
        let CliAction::Run(cfg_mh) = cfg_mh else {
            panic!("expected Run");
        };
        let plan_mh = cfg_mh.resolve_cluster_plan();
        assert_eq!(plan_mh.self_index, 1);
        assert!(!plan_mh.joining);
        assert_eq!(plan_mh.bootstrap_members.len(), 3);
        assert!(plan_mh
            .bootstrap_members
            .iter()
            .all(|m| m.member_port == 7701));
    }

    #[test]
    fn runtime_joiner_outside_peers_and_legacy_modes() {
        let CliAction::Run(joiner) = ServerConfig::parse_cli_from(
            [
                "bonsaigrid",
                "--advertise-host",
                "127.0.0.1",
                "--client-port",
                "5709",
                "--member-port",
                "7709",
                "--peers",
                "127.0.0.1:5701,127.0.0.1:5702",
            ],
            no_env,
        )
        .unwrap() else {
            panic!("expected Run");
        };
        let plan = joiner.resolve_cluster_plan();
        assert!(plan.joining);
        assert_eq!(plan.self_index, 2);
        assert!(plan.join_as.is_some());
        assert_ne!(plan.self_uuid, (1, 1));
        assert!(plan.self_uuid.0 > 1 && plan.self_uuid.1 > 0);

        // Legacy mode C compatibility
        let env = map_env(&[("BONSAI_MEMBERS", "3"), ("BONSAI_MEMBER_INDEX", "1")]);
        let CliAction::Run(legacy) = ServerConfig::parse_cli_from(["bonsaigrid"], env).unwrap()
        else {
            panic!("expected Run");
        };
        let lplan = legacy.resolve_cluster_plan();
        assert_eq!(lplan.mode, ClusterMode::LegacyStatic);
        assert_eq!(lplan.self_index, 1);
        assert_eq!(lplan.client_port, 5702);
        assert_eq!(lplan.member_port, 7702);
        assert_eq!(lplan.self_uuid, (1, 2));
        assert!(lplan.tpc_ports.is_empty());
        assert!(!lplan.joining);
    }

    #[test]
    fn tls_and_security_config_validation() {
        // Missing certs when TLS enabled fails fast
        assert!(ServerConfig::from_toml_str("[security]\ntls_mode = \"required\"").is_err());

        // Missing security.config file fails fast
        let missing = temp_path("missing_sec.json");
        assert!(ServerConfig::from_toml_str(&format!(
            "[security]\nconfig = \"{}\"",
            missing.display()
        ))
        .is_err());

        // Valid certs + valid security config pass
        let ck = rcgen::generate_simple_self_signed(vec!["member.bonsaigrid".into()]).unwrap();
        let cert_p = temp_path("cert.pem");
        let key_p = temp_path("key.pem");
        let ca_p = temp_path("ca.pem");
        let sec_p = temp_path("sec.json");
        std::fs::write(&cert_p, ck.cert.pem()).unwrap();
        std::fs::write(&key_p, ck.key_pair.serialize_pem()).unwrap();
        std::fs::write(&ca_p, ck.cert.pem()).unwrap();
        std::fs::write(&sec_p, r#"{"principals":[]}"#).unwrap();

        let toml = format!(
            r#"
[cluster]
members = 2
[security]
tls_mode = "required"
tls_cert = "{}"
tls_key = "{}"
tls_ca = "{}"
config = "{}"
"#,
            cert_p.display(),
            key_p.display(),
            ca_p.display(),
            sec_p.display()
        );
        let cfg = ServerConfig::from_toml_str(&toml).unwrap();
        assert!(cfg.build_tls_acceptor().unwrap().is_some());
        assert!(cfg.build_member_tls().unwrap().is_some());

        let _ = std::fs::remove_file(&cert_p);
        let _ = std::fs::remove_file(&key_p);
        let _ = std::fs::remove_file(&ca_p);
        let _ = std::fs::remove_file(&sec_p);
    }

    #[test]
    fn deterministic_uuid_is_strictly_positive_and_distinct() {
        let u1 = deterministic_endpoint_uuid("pod-0.svc", 5701, 7701);
        let u2 = deterministic_endpoint_uuid("pod-1.svc", 5701, 7701);
        assert_eq!(u1, deterministic_endpoint_uuid("pod-0.svc", 5701, 7701));
        assert_ne!(u1, u2);
        assert!(u1.0 > 1 && u1.1 > 0);
        assert!(u2.0 > 1 && u2.1 > 0);
    }

    #[test]
    fn all_cli_flags_and_cp_wan_fallback_work() {
        let ck = rcgen::generate_simple_self_signed(vec!["member.bonsaigrid".into()]).unwrap();
        let cert_p = temp_path("wan_cert.pem");
        let key_p = temp_path("wan_key.pem");
        let ca_p = temp_path("wan_ca.pem");
        std::fs::write(&cert_p, ck.cert.pem()).unwrap();
        std::fs::write(&key_p, ck.key_pair.serialize_pem()).unwrap();
        std::fs::write(&ca_p, ck.cert.pem()).unwrap();

        let action = ServerConfig::parse_cli_from(
            [
                "bonsaigrid",
                "--bind-host",
                "0.0.0.0",
                "--advertise-host",
                "node-1.internal",
                "--client-port",
                "5801",
                "--member-port",
                "7802",
                "--tpc-base-port",
                "12100",
                "--cores",
                "3",
                "--shutdown-drain-ms",
                "4000",
                "--shutdown-wan-timeout-ms",
                "3500",
                "--verify-partition",
                "--cluster-name",
                "prod",
                "--members",
                "3",
                "--member-index",
                "1",
                "--backups",
                "2",
                "--quorum",
                "2",
                "--hb-interval-ms",
                "250",
                "--hb-timeout-ms",
                "1500",
                "--merge-policy",
                "putifabsent",
                "--cp",
                "--cp-group-size",
                "3",
                "--persistence",
                "sync",
                "--persistence-dir",
                "/tmp/bonsai-persist",
                "--persistence-flush-ms",
                "5",
                "--persistence-snapshot-mb",
                "128",
                "--tls-mode",
                "permissive",
                "--tls-cert",
                cert_p.to_str().unwrap(),
                "--tls-key",
                key_p.to_str().unwrap(),
                "--tls-ca",
                ca_p.to_str().unwrap(),
                "--auth-threads",
                "8",
                "--user",
                "admin",
                "--pass",
                "secret",
                "--admin-token",
                "adm-tok",
                "--wan-port",
                "7901",
                "--wan-targets",
                "remote-1:7801,remote-2:7801",
                "--wan-dir",
                "/tmp/bonsai-wan",
                "--wan-batch",
                "512",
                "--wan-queue-mb",
                "512",
                "--wan-backpressure",
                "drop-oldest",
                "--wan-poll-ms",
                "25",
                "--wan-tls",
                "required",
                "--wan-token",
                "wan-tok",
            ],
            no_env,
        )
        .unwrap();

        let CliAction::Run(cfg) = action else {
            panic!("expected Run");
        };
        assert!(cfg.server.verify_partition);
        assert_eq!(cfg.server.shutdown_drain_ms, 4000);
        assert_eq!(cfg.server.shutdown_wan_timeout_ms, 3500);
        assert_eq!(cfg.cluster.merge_policy, MergePolicy::PutIfAbsent);
        assert!(cfg.cp.enabled);
        assert_eq!(cfg.cp.group_size, Some(3));
        assert_eq!(
            cfg.effective_cp_dir(1),
            Some(PathBuf::from("/tmp/bonsai-persist/cp/member-1"))
        );
        assert_eq!(cfg.persistence.mode, Durability::Sync);
        assert_eq!(cfg.persistence.flush_ms, 5);
        assert_eq!(cfg.persistence.snapshot_mb, 128);
        assert_eq!(cfg.security.auth_threads, 8);
        assert_eq!(cfg.security.user.as_deref(), Some("admin"));
        assert_eq!(cfg.security.pass.as_deref(), Some("secret"));
        assert_eq!(cfg.security.admin_token.as_deref(), Some("adm-tok"));

        let wan = cfg.build_wan_config().unwrap().unwrap();
        assert_eq!(wan.listen, 7901);
        assert_eq!(wan.targets, vec!["remote-1:7801", "remote-2:7801"]);
        assert_eq!(wan.batch, 512);
        assert_eq!(wan.queue_bytes, 512 * 1024 * 1024);
        assert_eq!(wan.backpressure, Backpressure::DropOldest);
        assert_eq!(wan.poll_ms, 25);
        assert!(wan.tls.is_some()); // fell back to security.tls_*
        assert_eq!(wan.token.as_deref(), Some("wan-tok"));

        let plan = cfg.resolve_cluster_plan();
        assert_eq!(plan.cores, 3);
        assert_eq!(plan.tpc_ports, vec![12100, 12101, 12102]);

        // --no-cp overrides --cp and unknown flags / missing values fail
        let CliAction::Run(nocp) =
            ServerConfig::parse_cli_from(["bonsaigrid", "--cp", "--no-cp"], no_env).unwrap()
        else {
            panic!("expected Run");
        };
        assert!(!nocp.cp.enabled);
        assert!(ServerConfig::parse_cli_from(["bonsaigrid", "--bogus-flag"], no_env).is_err());
        assert!(ServerConfig::parse_cli_from(["bonsaigrid", "--cores"], no_env).is_err());

        // WAN TLS enabled with targets but no certs fails fast
        assert!(ServerConfig::from_toml_str(
            r#"
[wan]
targets = ["remote:7801"]
tls_mode = "required"
"#
        )
        .is_err());

        let _ = std::fs::remove_file(&cert_p);
        let _ = std::fs::remove_file(&key_p);
        let _ = std::fs::remove_file(&ca_p);
    }

    #[test]
    fn toml_escapes_and_multiline_arrays() {
        let cfg = ServerConfig::from_toml_str(
            r#"
# Top comment
[cluster]
name = "esc-\"cluster\"-\\-\u0041"
peers = [
  # comment inside array
  "host-1:5701",
  'host-2:5701', # trailing comma
]
"#,
        )
        .unwrap();
        assert_eq!(cfg.cluster.name, "esc-\"cluster\"-\\-A");
        assert_eq!(cfg.cluster.peers.len(), 2);
    }

    #[test]
    fn memory_size_and_eviction_policy_parsing_and_defaults() {
        assert_eq!(parse_memory_bytes("1024", "test").unwrap(), 1024);
        assert_eq!(parse_memory_bytes(" 512b ", "test").unwrap(), 512);
        assert_eq!(parse_memory_bytes("4K", "test").unwrap(), 4 * 1024);
        assert_eq!(parse_memory_bytes("4KiB", "test").unwrap(), 4 * 1024);
        assert_eq!(parse_memory_bytes("4KB", "test").unwrap(), 4_000);
        assert_eq!(parse_memory_bytes("512M", "test").unwrap(), 512 * 1_048_576);
        assert_eq!(
            parse_memory_bytes("512MiB", "test").unwrap(),
            512 * 1_048_576
        );
        assert_eq!(parse_memory_bytes("512MB", "test").unwrap(), 512_000_000);
        assert_eq!(parse_memory_bytes("4G", "test").unwrap(), 4 * 1_073_741_824);
        assert_eq!(
            parse_memory_bytes("4GiB", "test").unwrap(),
            4 * 1_073_741_824
        );
        assert_eq!(parse_memory_bytes("4GB", "test").unwrap(), 4_000_000_000);
        assert_eq!(parse_memory_bytes("1T", "test").unwrap(), 1_099_511_627_776);
        assert_eq!(
            parse_memory_bytes("1TiB", "test").unwrap(),
            1_099_511_627_776
        );
        assert_eq!(
            parse_memory_bytes("1TB", "test").unwrap(),
            1_000_000_000_000
        );

        assert!(parse_memory_bytes("", "test").is_err());
        assert!(parse_memory_bytes("   ", "test").is_err());
        assert!(parse_memory_bytes("-512M", "test").is_err());
        assert!(parse_memory_bytes("1.5G", "test").is_err());
        assert!(parse_memory_bytes("512X", "test").is_err());
        assert!(parse_memory_bytes("999999999T", "test").is_err());

        assert_eq!(
            parse_global_eviction_policy("LRU").unwrap(),
            GlobalEvictionPolicy::Lru
        );
        assert_eq!(
            parse_global_eviction_policy("lfu").unwrap(),
            GlobalEvictionPolicy::Lfu
        );
        assert_eq!(
            parse_global_eviction_policy("Reject").unwrap(),
            GlobalEvictionPolicy::Reject
        );
        assert_eq!(
            parse_global_eviction_policy("none").unwrap(),
            GlobalEvictionPolicy::None
        );
        assert!(parse_global_eviction_policy("fifo").is_err());

        // Default effective policy: None when unlimited, Lru when max_memory is set.
        let default_cfg = ServerConfig::default();
        assert_eq!(
            default_cfg.effective_eviction_policy(),
            GlobalEvictionPolicy::None
        );

        let bounded_toml =
            ServerConfig::from_toml_str("[server]\nmax_memory = \"512M\"\n").unwrap();
        assert_eq!(bounded_toml.server.max_memory, Some(512 * 1_048_576));
        assert_eq!(
            bounded_toml.effective_eviction_policy(),
            GlobalEvictionPolicy::Lru
        );

        let bounded_int = ServerConfig::from_toml_str(
            "[server]\nmax_memory = 1048576\neviction_policy = \"reject\"\n",
        )
        .unwrap();
        assert_eq!(bounded_int.server.max_memory, Some(1_048_576));
        assert_eq!(
            bounded_int.effective_eviction_policy(),
            GlobalEvictionPolicy::Reject
        );

        // Zero max_memory must fail validation.
        assert!(ServerConfig::from_toml_str("[server]\nmax_memory = 0\n").is_err());
        assert!(ServerConfig::from_toml_str("[server]\nmax_memory = \"0M\"\n").is_err());
        assert!(ServerConfig::from_toml_str("[server]\nmax_memory = true\n").is_err());
    }

    #[test]
    fn log_format_and_level_precedence_and_validation() {
        let CliAction::Run(cfg) = ServerConfig::parse_cli_from(
            [
                "bonsaigrid",
                "--max-memory",
                "256MiB",
                "--eviction-policy",
                "lfu",
                "--log-format",
                "json",
                "--log-level",
                "debug",
            ],
            map_env(&[
                ("BONSAI_MAX_MEMORY", "128M"),
                ("BONSAI_EVICTION_POLICY", "reject"),
                ("BONSAI_LOG_FORMAT", "text"),
                ("BONSAI_LOG_LEVEL", "warn"),
            ]),
        )
        .unwrap() else {
            panic!("expected Run");
        };
        assert_eq!(cfg.server.max_memory, Some(256 * 1_048_576));
        assert_eq!(cfg.effective_eviction_policy(), GlobalEvictionPolicy::Lfu);
        assert_eq!(cfg.server.log_format, LogFormat::Json);
        assert_eq!(cfg.server.log_level, LogLevel::Debug);

        let CliAction::Run(env_cfg) = ServerConfig::parse_cli_from(
            ["bonsaigrid"],
            map_env(&[("BONSAI_LOG_FORMAT", "JSON"), ("BONSAI_LOG_LEVEL", "Trace")]),
        )
        .unwrap() else {
            panic!("expected Run");
        };
        assert_eq!(env_cfg.server.log_format, LogFormat::Json);
        assert_eq!(env_cfg.server.log_level, LogLevel::Trace);

        assert!(
            ServerConfig::parse_cli_from(["bonsaigrid", "--log-format", "xml"], no_env).is_err()
        );
        assert!(
            ServerConfig::parse_cli_from(["bonsaigrid", "--log-level", "verbose"], no_env).is_err()
        );
        assert!(ServerConfig::parse_cli_from(
            ["bonsaigrid"],
            map_env(&[("BONSAI_LOG_FORMAT", "yaml")]),
        )
        .is_err());
        assert!(ServerConfig::parse_cli_from(
            ["bonsaigrid"],
            map_env(&[("BONSAI_LOG_LEVEL", "fatal")]),
        )
        .is_err());
        assert!(ServerConfig::from_toml_str("[server]\nlog_format = \"xml\"").is_err());
        assert!(ServerConfig::from_toml_str("[server]\nlog_level = \"fatal\"").is_err());
    }

    #[test]
    fn mc_runtime_state_tracks_cluster_config_events_and_diagnostics() {
        let mc = McRuntimeState::new();
        assert_eq!(mc.cluster_state(), 0);
        assert_eq!(mc.cluster_state_name(), "ACTIVE");
        assert!(mc.set_cluster_state(2).is_ok());
        assert_eq!(mc.cluster_state_name(), "FROZEN");
        assert!(mc.set_cluster_state(9).is_err());

        assert!(!mc.matches_mc_config("etag-1"));
        mc.apply_mc_config("etag-1".into(), 1, vec!["m1".into()]);
        assert!(mc.matches_mc_config("etag-1"));
        assert!(!mc.matches_mc_config("etag-2"));

        mc.push_event(McEventRecord {
            timestamp: 100,
            event_type: 1,
            data_json: "{}".into(),
        });
        assert_eq!(mc.poll_events().len(), 1);
        assert!(mc.poll_events().is_empty());

        let mut diag = mc.diagnostics_config();
        diag.enabled = true;
        diag.max_rolled_file_count = 20;
        mc.update_diagnostics_config(diag.clone());
        assert_eq!(mc.diagnostics_config(), diag);
    }
}
