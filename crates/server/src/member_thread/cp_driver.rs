use crate::member_thread::replicator::ReplyKind;
use member::wire::Msg;
use raft::cp::{
    CpGroup, CpMsg, CpReply, OBJ_ATOMIC_LONG, OBJ_ATOMIC_REF, OBJ_COUNTDOWN_LATCH, OBJ_CP_MAP,
    OBJ_FENCED_LOCK, OBJ_SEMAPHORE,
};
use std::collections::HashMap;
use std::path::PathBuf;

/// The CP group a request targets when it names none — Hazelcast's `default` group.
pub(super) const DEFAULT_GROUP: &str = "default";

/// Maximum lazily-created named CP groups per member.
pub(super) const MAX_CP_GROUPS: usize = 256;
/// Maximum in-flight pending CP client operations tracked by `CpState`.
pub(super) const MAX_CP_PENDING: usize = 16_384;
/// Ticks before an uncommitted CP client operation is expired from `pending`.
pub(super) const CP_PENDING_TIMEOUT_TICKS: u64 = 10_000;

pub(super) struct CpReplySpec {
    pub(super) conn: u64,
    pub(super) corr: i64,
    pub(super) resp_type: i32,
    pub(super) kind: ReplyKind,
}

/// Template describing how this member participates in lazily-created named CP
/// groups: each named group picks a deterministic subset of `group_size` members
/// from `0..cluster_size`. If `self_index` is not in a group's subset, requests
/// for that group are transparently forwarded to a group member.
#[derive(Clone, Copy, Debug)]
struct CpTemplate {
    self_index: usize,
    cluster_size: usize,
    group_size: usize,
}

/// Deterministically select `group_size` distinct member indices from
/// `0..cluster_size` for `name`. `"default"` uses `0..group_size`; other groups
/// rotate their starting member by `group_seed(name)` to spread load.
pub(super) fn group_members(name: &str, cluster_size: usize, group_size: usize) -> Vec<usize> {
    let k = group_size.clamp(1, cluster_size.max(1));
    if name == DEFAULT_GROUP || k >= cluster_size {
        return (0..k).collect();
    }
    let start = (group_seed(name) as usize) % cluster_size;
    (0..k).map(|i| (start + i) % cluster_size).collect()
}

/// Encode a group name into a filesystem-safe directory name (preventing path
/// traversal on user-supplied group names).
pub(super) fn group_dir_name(name: &str) -> String {
    if name == DEFAULT_GROUP {
        return "default".to_string();
    }
    let mut s = String::with_capacity(2 + name.len() * 2);
    s.push_str("g-");
    for b in name.bytes() {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

/// CP-subsystem state owned by the member thread: one independent Raft node + SM per
/// **named CP group** this member belongs to (each its own consensus domain), plus
/// transparent proxy forwarding for groups whose membership subset excludes this
/// member.
pub(super) struct CpState {
    pub(super) groups: HashMap<String, CpGroup>,
    /// Template for lazy named-group creation + subset routing; `None` in
    /// single-group tests (an unknown group then falls back to `default`).
    template: Option<CpTemplate>,
    /// Optional base directory for durable `RaftLog::open_durable` per group.
    cp_dir: Option<PathBuf>,
    /// client_id -> (conn, correlation, response msg-type, reply shape, submitted_tick).
    pub(super) pending: HashMap<u64, (u64, i64, i32, ReplyKind, u64)>,
    /// Replies received for ops proxied to a group this member is not part of.
    proxy_completions: Vec<raft::cp::Completion>,
    /// Immediate deliveries (e.g. leader read-lease fast path or error replies).
    immediate_deliveries: Vec<(u64, Vec<u8>)>,
    tick_count: u64,
    next_client: u64,
}

impl CpState {
    /// Single default group, no lazy creation (tests). `default_group` becomes the
    /// `default` group.
    #[cfg(test)]
    pub(super) fn new(default_group: CpGroup) -> CpState {
        let mut groups = HashMap::new();
        groups.insert(DEFAULT_GROUP.to_string(), default_group);
        CpState {
            groups,
            template: None,
            cp_dir: None,
            pending: HashMap::new(),
            proxy_completions: Vec::new(),
            immediate_deliveries: Vec::new(),
            tick_count: 0,
            next_client: 1,
        }
    }

    /// Production: named groups created on demand with deterministic membership
    /// subsets of `group_size` members out of `cluster_size`. If `self_index` is
    /// in the `default` group subset, `default_group` is installed immediately.
    #[cfg(test)]
    pub(super) fn multi(
        default_group: Option<CpGroup>,
        self_index: usize,
        cluster_size: usize,
        group_size: usize,
    ) -> CpState {
        Self::multi_with_dir(default_group, self_index, cluster_size, group_size, None)
    }

    pub(super) fn multi_with_dir(
        default_group: Option<CpGroup>,
        self_index: usize,
        cluster_size: usize,
        group_size: usize,
        cp_dir: Option<PathBuf>,
    ) -> CpState {
        let mut groups = HashMap::new();
        if let Some(g) = default_group {
            groups.insert(DEFAULT_GROUP.to_string(), g);
        }
        CpState {
            groups,
            template: Some(CpTemplate {
                self_index,
                cluster_size,
                group_size: group_size.clamp(1, cluster_size.max(1)),
            }),
            cp_dir,
            pending: HashMap::new(),
            proxy_completions: Vec::new(),
            immediate_deliveries: Vec::new(),
            tick_count: 0,
            next_client: 1,
        }
    }

    pub(super) fn update_self_index(&mut self, self_index: usize) {
        if let Some(t) = self.template.as_mut() {
            t.self_index = self_index;
        }
    }

    /// The member subset for `name` (empty only if no template and no group).
    fn members_of(&self, name: &str) -> Option<Vec<usize>> {
        self.template
            .map(|t| group_members(name, t.cluster_size, t.group_size))
    }

    /// Ensure this member has a local `CpGroup` for `name` if it belongs to `name`'s
    /// subset (or if in single-group test mode without a template). Returns `None`
    /// when this member is NOT part of `name`'s subset or the group cap is reached.
    fn group_mut(&mut self, name: &str) -> Option<&mut CpGroup> {
        if self.groups.contains_key(name) {
            return self.groups.get_mut(name);
        }
        match self.template {
            Some(t) => {
                if self.groups.len() >= MAX_CP_GROUPS {
                    return None;
                }
                let peers = group_members(name, t.cluster_size, t.group_size);
                if !peers.contains(&t.self_index) {
                    return None;
                }
                let log = match &self.cp_dir {
                    Some(dir) => {
                        let gdir = dir.join(group_dir_name(name));
                        match raft::RaftLog::open_durable(&gdir) {
                            Ok(l) => l,
                            Err(e) => {
                                crate::logging::log_error!(
                                    "server::cp_driver",
                                    "durable RaftLog open failed",
                                    group = name,
                                    dir = %gdir.display(),
                                    err = %e,
                                );
                                return None;
                            }
                        }
                    }
                    None => raft::RaftLog::new(),
                };
                let seed = t.self_index as u64 + 1 + group_seed(name);
                let node = raft::RaftNode::new(t.self_index, peers, log, seed);
                self.groups.insert(name.to_string(), CpGroup::new(node));
                self.groups.get_mut(name)
            }
            None => self.groups.get_mut(DEFAULT_GROUP),
        }
    }

    /// Tag CP messages from `group` with its name so the receiver routes correctly:
    /// `[grouplen:u16-le][group][cpmsg]`.
    fn route(group: &str, cpout: Vec<(usize, CpMsg)>, outbox: &mut Vec<(usize, Msg)>) {
        for (to, m) in cpout {
            let mut payload = Vec::new();
            payload.extend_from_slice(&(group.len() as u16).to_le_bytes());
            payload.extend_from_slice(group.as_bytes());
            payload.extend_from_slice(&raft::cp::encode_msg(&m));
            outbox.push((to, Msg::Cp { payload }));
        }
    }

    /// Submit a client op to the `default` group.
    #[cfg(test)]
    pub(super) fn submit(
        &mut self,
        conn: u64,
        corr: i64,
        resp_type: i32,
        kind: ReplyKind,
        command: Vec<u8>,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        self.submit_to(
            DEFAULT_GROUP,
            CpReplySpec {
                conn,
                corr,
                resp_type,
                kind,
            },
            command,
            outbox,
        );
    }

    /// Submit a client op to a named CP group; serves linearizable read-only
    /// ops locally when the leader holds an active read lease, otherwise proposes
    /// through Raft or forwards to the group.
    pub(super) fn submit_to(
        &mut self,
        group: &str,
        spec: CpReplySpec,
        command: Vec<u8>,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        let CpReplySpec {
            conn,
            corr,
            resp_type,
            kind,
        } = spec;
        // Fast path: if this member belongs to `group` and holds a valid leader
        // read lease, serve pure read commands directly from `sm()`.
        if let Some(g) = self.group_mut(group) {
            if let Some(reply) = try_local_lease_read(g, &command) {
                self.immediate_deliveries
                    .push((conn, build_response(resp_type, kind, &reply, corr)));
                return;
            }
        }

        if self.pending.len() >= MAX_CP_PENDING {
            self.sweep_stale_pending();
            if self.pending.len() >= MAX_CP_PENDING {
                self.immediate_deliveries.push((
                    conn,
                    cp_error_response(
                        corr,
                        42,
                        "com.hazelcast.cp.exception.CPSubsystemException",
                        "CP subsystem pending operation limit reached",
                    ),
                ));
                return;
            }
        }

        let mut cpout = Vec::new();
        let client = self.next_client;
        let submitted_tick = self.tick_count;
        if let Some(g) = self.group_mut(group) {
            g.submit(client, command, &mut cpout);
            self.next_client += 1;
            self.pending
                .insert(client, (conn, corr, resp_type, kind, submitted_tick));
        } else if let (Some(t), Some(members)) = (self.template, self.members_of(group)) {
            if members.contains(&t.self_index) {
                // Local group creation failed (e.g. MAX_CP_GROUPS cap reached).
                self.immediate_deliveries.push((
                    conn,
                    cp_error_response(
                        corr,
                        42,
                        "com.hazelcast.cp.exception.CPSubsystemException",
                        "CP group limit reached",
                    ),
                ));
                return;
            }
            // This member is not in `group`'s subset — forward to a group member.
            if let Some(&target) = members.first() {
                let client = self.next_client;
                self.next_client += 1;
                self.pending
                    .insert(client, (conn, corr, resp_type, kind, self.tick_count));
                cpout.push((
                    target,
                    CpMsg::Forward {
                        client,
                        origin: t.self_index,
                        command,
                    },
                ));
            }
        } else {
            self.immediate_deliveries.push((
                conn,
                cp_error_response(
                    corr,
                    42,
                    "com.hazelcast.cp.exception.CPSubsystemException",
                    "CP group unavailable",
                ),
            ));
            return;
        }
        Self::route(group, cpout, outbox);
    }

    /// Feed an inbound (group-tagged) CP payload and emit any resulting CP messages.
    pub(super) fn step(&mut self, src: usize, payload: &[u8], outbox: &mut Vec<(usize, Msg)>) {
        if payload.len() < 2 {
            return;
        }
        let glen = u16::from_le_bytes([payload[0], payload[1]]) as usize;
        if payload.len() < 2 + glen {
            return;
        }
        let group = String::from_utf8_lossy(&payload[2..2 + glen]).into_owned();
        let Some(msg) = raft::cp::decode_msg(&payload[2 + glen..]) else {
            return;
        };
        let mut cpout = Vec::new();
        if let Some(g) = self.group_mut(&group) {
            g.step(src, msg, &mut cpout);
        } else if let CpMsg::Reply { client, reply } = msg {
            if self.pending.contains_key(&client) && self.proxy_completions.len() < MAX_CP_PENDING {
                self.proxy_completions
                    .push(raft::cp::Completion { client, reply });
            }
        }
        Self::route(&group, cpout, outbox);
    }

    /// Advance CP time across every group and sweep expired pending requests.
    pub(super) fn tick(&mut self, outbox: &mut Vec<(usize, Msg)>) {
        self.tick_count = self.tick_count.saturating_add(1);
        let names: Vec<String> = self.groups.keys().cloned().collect();
        for name in names {
            let mut cpout = Vec::new();
            self.groups.get_mut(&name).unwrap().tick(&mut cpout);
            Self::route(&name, cpout, outbox);
        }
        if !self.pending.is_empty() && self.tick_count.is_multiple_of(50) {
            self.sweep_stale_pending();
        }
    }

    fn sweep_stale_pending(&mut self) {
        let now = self.tick_count;
        let stale: Vec<u64> = self
            .pending
            .iter()
            .filter_map(|(&client, &(_, _, _, _, submitted))| {
                (now.saturating_sub(submitted) >= CP_PENDING_TIMEOUT_TICKS).then_some(client)
            })
            .collect();
        for client in stale {
            if let Some((conn, corr, _, _, _)) = self.pending.remove(&client) {
                self.immediate_deliveries.push((
                    conn,
                    cp_error_response(
                        corr,
                        59,
                        "java.util.concurrent.TimeoutException",
                        "CP operation timed out waiting for commit",
                    ),
                ));
            }
        }
    }

    /// Drain committed client ops (across every group) and immediate read-lease/
    /// error replies into `(conn_id, response_bytes)` deliveries.
    pub(super) fn drain_deliveries(&mut self) -> Vec<(u64, Vec<u8>)> {
        let mut out = std::mem::take(&mut self.immediate_deliveries);
        let names: Vec<String> = self.groups.keys().cloned().collect();
        for name in names {
            for comp in self.groups.get_mut(&name).unwrap().take_completions() {
                if let Some((conn, corr, resp_type, kind, _)) = self.pending.remove(&comp.client) {
                    out.push((conn, build_response(resp_type, kind, &comp.reply, corr)));
                }
            }
        }
        for comp in std::mem::take(&mut self.proxy_completions) {
            if let Some((conn, corr, resp_type, kind, _)) = self.pending.remove(&comp.client) {
                out.push((conn, build_response(resp_type, kind, &comp.reply, corr)));
            }
        }
        out
    }

    pub(super) fn metrics_snapshot(&self) -> Vec<crate::metrics::CpGroupMetric> {
        let mut out: Vec<crate::metrics::CpGroupMetric> = self
            .groups
            .iter()
            .map(|(name, g)| {
                let r = g.raft();
                let is_leader = r.is_leader();
                crate::metrics::CpGroupMetric {
                    group: name.clone(),
                    term: r.term(),
                    role: if is_leader { "LEADER" } else { "FOLLOWER" },
                    is_leader,
                    commit_index: r.commit_index(),
                    last_applied: r.last_applied(),
                }
            })
            .collect();
        out.sort_by(|a, b| a.group.cmp(&b.group));
        out
    }
}

/// If `group` currently holds a valid leader read lease and `command` is a
/// pure read-only CP operation, evaluate it directly against `group.sm()`.
fn try_local_lease_read(group: &CpGroup, command: &[u8]) -> Option<CpReply> {
    if !group.has_read_lease() {
        return None;
    }
    let (&obj, body) = command.split_first()?;
    match obj {
        OBJ_ATOMIC_LONG => {
            let (name, op) = raft::atomiclong::decode(body)?;
            if matches!(op, raft::atomiclong::AlOp::Get) {
                Some(CpReply::Long(group.sm().atomic_long().get(&name)))
            } else {
                None
            }
        }
        OBJ_ATOMIC_REF => {
            let (name, op) = raft::atomicref::decode(body)?;
            match op {
                raft::atomicref::ArOp::Get => {
                    Some(CpReply::Data(group.sm().atomic_ref().get(&name)))
                }
                raft::atomicref::ArOp::Contains(expected) => Some(CpReply::Bool(
                    group.sm().atomic_ref().get(&name) == expected,
                )),
                _ => None,
            }
        }
        OBJ_COUNTDOWN_LATCH => {
            let (name, op) = raft::countdownlatch::decode(body)?;
            if matches!(op, raft::countdownlatch::CdlOp::GetCount) {
                Some(CpReply::Long(
                    group.sm().countdown_latch().count(&name) as i64
                ))
            } else {
                None
            }
        }
        OBJ_SEMAPHORE => {
            let (name, op) = raft::semaphore::decode(body)?;
            if matches!(op, raft::semaphore::SemOp::AvailablePermits) {
                Some(CpReply::Long(group.sm().semaphore().available(&name) as i64))
            } else {
                None
            }
        }
        OBJ_FENCED_LOCK => {
            let (name, op) = raft::fencedlock::decode(body)?;
            if matches!(op, raft::fencedlock::FlOp::GetLockOwnershipState) {
                Some(CpReply::Data(Some(
                    group.sm().fenced_lock().ownership(&name).to_bytes(),
                )))
            } else {
                None
            }
        }
        OBJ_CP_MAP => {
            let (name, op) = raft::cpmap::decode(body)?;
            if let raft::cpmap::MapOp::Get(key) = op {
                Some(CpReply::Data(group.sm().cp_map().get(&name, &key)))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn cp_error_response(corr: i64, error_code: i32, class_name: &str, message: &str) -> Vec<u8> {
    use codecs::{begin_frame, end_frame};
    use protocol::fixed::write_i32_le;
    use protocol::frame::{write_message, Frame, UNFRAGMENTED};
    use protocol::message::set_correlation_id;
    use protocol::primitives::string_frame;

    let mut hdr = vec![0u8; 13];
    write_i32_le(&mut hdr, 0, 0);
    let mut code = vec![0u8; 4];
    write_i32_le(&mut code, 0, error_code);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: hdr,
        },
        begin_frame(),
        begin_frame(),
        Frame {
            flags: 0,
            content: code,
        },
        string_frame(class_name),
        string_frame(message),
        begin_frame(),
        end_frame(),
        end_frame(),
        end_frame(),
    ];
    set_correlation_id(&mut frames, corr);
    write_message(&frames)
}

/// A stable per-group seed offset so distinct groups don't share election-timeout
/// randomization (FNV-1a of the name).
fn group_seed(name: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in name.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// Build the AtomicLong response wire bytes for a committed reply, with the
/// request's correlation id patched into the initial frame.
pub(super) fn build_response(
    resp_type: i32,
    kind: ReplyKind,
    reply: &CpReply,
    corr: i64,
) -> Vec<u8> {
    let mut frames = match kind {
        ReplyKind::Long => {
            let v = match reply {
                CpReply::Long(v) => *v,
                _ => 0,
            };
            codecs::atomiclong::encode_long_response(resp_type, v)
        }
        ReplyKind::Bool => codecs::atomiclong::encode_bool_response(
            resp_type,
            matches!(reply, CpReply::Bool(true)),
        ),
        ReplyKind::Void => codecs::atomiclong::encode_void_response(resp_type),
        ReplyKind::Data => {
            let d = match reply {
                CpReply::Data(d) => d.clone(),
                _ => None,
            };
            codecs::atomicref::encode_data_response(resp_type, d.as_deref())
        }
        ReplyKind::Int => {
            let v = match reply {
                CpReply::Long(v) => *v as i32,
                _ => 0,
            };
            codecs::cpcount::encode_int_response(resp_type, v)
        }
        ReplyKind::Session => {
            let id = match reply {
                CpReply::Long(v) => *v,
                _ => 0,
            };
            codecs::cpsession::encode_create_response(
                resp_type,
                id,
                raft::session::TTL_MILLIS,
                raft::session::HEARTBEAT_MILLIS,
            )
        }
        ReplyKind::LockOwnership => {
            let st = match reply {
                CpReply::Data(Some(b)) => raft::fencedlock::LockOwnershipState::from_bytes(b)
                    .unwrap_or(raft::fencedlock::LockOwnershipState::UNLOCKED),
                _ => raft::fencedlock::LockOwnershipState::UNLOCKED,
            };
            codecs::fencedlock::encode_ownership_response(
                resp_type,
                st.fence,
                st.lock_count,
                st.session_id,
                st.thread_id,
            )
        }
    };
    protocol::fixed::write_i64_le(&mut frames[0].content, 4, corr);
    protocol::frame::write_message(&frames)
}
