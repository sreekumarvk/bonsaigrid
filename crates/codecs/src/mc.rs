//! Hazelcast 2.10 Management Center (`MC*`, service `32`, ops `1..=40`) codecs.
//!
//! Covers all 40 request/response pairs (`2097408..=2107393`, `0x200100..=0x202801`).
//! All decoders validate frame structure, bounds, and UTF-8 without panicking.

use crate::{begin_frame, end_frame};
use protocol::fixed::{
    try_read_i32_le, try_read_i64_le, try_read_uuid, write_i32_le, write_i64_le, write_uuid,
    UUID_SIZE,
};
use protocol::frame::{Frame, BEGIN_DS, END_DS};
use protocol::primitives::{data_frame, decode_string, initial_frame, null_frame, string_frame};

// ---- Message Type Constants (service 32, ops 1..=40) ------------------------

pub const MC_READ_METRICS_REQ: i32 = 2_097_408;
pub const MC_READ_METRICS_RESP: i32 = 2_097_409;
pub const MC_CHANGE_CLUSTER_STATE_REQ: i32 = 2_097_664;
pub const MC_CHANGE_CLUSTER_STATE_RESP: i32 = 2_097_665;
pub const MC_GET_MAP_CONFIG_REQ: i32 = 2_097_920;
pub const MC_GET_MAP_CONFIG_RESP: i32 = 2_097_921;
pub const MC_UPDATE_MAP_CONFIG_REQ: i32 = 2_098_176;
pub const MC_UPDATE_MAP_CONFIG_RESP: i32 = 2_098_177;
pub const MC_GET_MEMBER_CONFIG_REQ: i32 = 2_098_432;
pub const MC_GET_MEMBER_CONFIG_RESP: i32 = 2_098_433;
pub const MC_RUN_GC_REQ: i32 = 2_098_688;
pub const MC_RUN_GC_RESP: i32 = 2_098_689;
pub const MC_GET_THREAD_DUMP_REQ: i32 = 2_098_944;
pub const MC_GET_THREAD_DUMP_RESP: i32 = 2_098_945;
pub const MC_SHUTDOWN_MEMBER_REQ: i32 = 2_099_200;
pub const MC_SHUTDOWN_MEMBER_RESP: i32 = 2_099_201;
pub const MC_PROMOTE_LITE_MEMBER_REQ: i32 = 2_099_456;
pub const MC_PROMOTE_LITE_MEMBER_RESP: i32 = 2_099_457;
pub const MC_GET_SYSTEM_PROPERTIES_REQ: i32 = 2_099_712;
pub const MC_GET_SYSTEM_PROPERTIES_RESP: i32 = 2_099_713;
pub const MC_GET_TIMED_MEMBER_STATE_REQ: i32 = 2_099_968;
pub const MC_GET_TIMED_MEMBER_STATE_RESP: i32 = 2_099_969;
pub const MC_MATCH_MC_CONFIG_REQ: i32 = 2_100_224;
pub const MC_MATCH_MC_CONFIG_RESP: i32 = 2_100_225;
pub const MC_APPLY_MC_CONFIG_REQ: i32 = 2_100_480;
pub const MC_APPLY_MC_CONFIG_RESP: i32 = 2_100_481;
pub const MC_GET_CLUSTER_METADATA_REQ: i32 = 2_100_736;
pub const MC_GET_CLUSTER_METADATA_RESP: i32 = 2_100_737;
pub const MC_SHUTDOWN_CLUSTER_REQ: i32 = 2_100_992;
pub const MC_SHUTDOWN_CLUSTER_RESP: i32 = 2_100_993;
pub const MC_CHANGE_CLUSTER_VERSION_REQ: i32 = 2_101_248;
pub const MC_CHANGE_CLUSTER_VERSION_RESP: i32 = 2_101_249;
pub const MC_RUN_SCRIPT_REQ: i32 = 2_101_504;
pub const MC_RUN_SCRIPT_RESP: i32 = 2_101_505;
pub const MC_RUN_CONSOLE_COMMAND_REQ: i32 = 2_101_760;
pub const MC_RUN_CONSOLE_COMMAND_RESP: i32 = 2_101_761;
pub const MC_CHANGE_WAN_REPLICATION_STATE_REQ: i32 = 2_102_016;
pub const MC_CHANGE_WAN_REPLICATION_STATE_RESP: i32 = 2_102_017;
pub const MC_CLEAR_WAN_QUEUES_REQ: i32 = 2_102_272;
pub const MC_CLEAR_WAN_QUEUES_RESP: i32 = 2_102_273;
pub const MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_REQ: i32 = 2_102_528;
pub const MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_RESP: i32 = 2_102_529;
pub const MC_WAN_SYNC_MAP_REQ: i32 = 2_102_784;
pub const MC_WAN_SYNC_MAP_RESP: i32 = 2_102_785;
pub const MC_CHECK_WAN_CONSISTENCY_REQ: i32 = 2_103_040;
pub const MC_CHECK_WAN_CONSISTENCY_RESP: i32 = 2_103_041;
pub const MC_POLL_MC_EVENTS_REQ: i32 = 2_103_296;
pub const MC_POLL_MC_EVENTS_RESP: i32 = 2_103_297;
pub const MC_GET_CP_MEMBERS_REQ: i32 = 2_103_552;
pub const MC_GET_CP_MEMBERS_RESP: i32 = 2_103_553;
pub const MC_PROMOTE_TO_CP_MEMBER_REQ: i32 = 2_103_808;
pub const MC_PROMOTE_TO_CP_MEMBER_RESP: i32 = 2_103_809;
pub const MC_REMOVE_CP_MEMBER_REQ: i32 = 2_104_064;
pub const MC_REMOVE_CP_MEMBER_RESP: i32 = 2_104_065;
pub const MC_RESET_CP_SUBSYSTEM_REQ: i32 = 2_104_320;
pub const MC_RESET_CP_SUBSYSTEM_RESP: i32 = 2_104_321;
pub const MC_TRIGGER_PARTIAL_START_REQ: i32 = 2_104_576;
pub const MC_TRIGGER_PARTIAL_START_RESP: i32 = 2_104_577;
pub const MC_TRIGGER_FORCE_START_REQ: i32 = 2_104_832;
pub const MC_TRIGGER_FORCE_START_RESP: i32 = 2_104_833;
pub const MC_TRIGGER_HOT_RESTART_BACKUP_REQ: i32 = 2_105_088;
pub const MC_TRIGGER_HOT_RESTART_BACKUP_RESP: i32 = 2_105_089;
pub const MC_INTERRUPT_HOT_RESTART_BACKUP_REQ: i32 = 2_105_344;
pub const MC_INTERRUPT_HOT_RESTART_BACKUP_RESP: i32 = 2_105_345;
pub const MC_RESET_QUEUE_AGE_STATISTICS_REQ: i32 = 2_105_600;
pub const MC_RESET_QUEUE_AGE_STATISTICS_RESP: i32 = 2_105_601;
pub const MC_RELOAD_CONFIG_REQ: i32 = 2_105_856;
pub const MC_RELOAD_CONFIG_RESP: i32 = 2_105_857;
pub const MC_UPDATE_CONFIG_REQ: i32 = 2_106_112;
pub const MC_UPDATE_CONFIG_RESP: i32 = 2_106_113;
pub const MC_FORCE_CLOSE_CP_SESSION_REQ: i32 = 2_106_368;
pub const MC_FORCE_CLOSE_CP_SESSION_RESP: i32 = 2_106_369;
pub const MC_DEMOTE_DATA_MEMBER_REQ: i32 = 2_106_624;
pub const MC_DEMOTE_DATA_MEMBER_RESP: i32 = 2_106_625;
pub const MC_OP38_GET_CLUSTER_NAME_REQ: i32 = 2_106_880;
pub const MC_OP38_GET_CLUSTER_NAME_RESP: i32 = 2_106_881;
pub const MC_UPDATE_DIAGNOSTICS_CONFIG_REQ: i32 = 2_107_136;
pub const MC_UPDATE_DIAGNOSTICS_CONFIG_RESP: i32 = 2_107_137;
pub const MC_GET_DIAGNOSTICS_CONFIG_REQ: i32 = 2_107_392;
pub const MC_GET_DIAGNOSTICS_CONFIG_RESP: i32 = 2_107_393;

const REQ_HDR_LEN: usize = 16;
const RESP_HDR_LEN: usize = 13;

pub fn is_mc(msg_type: i32) -> bool {
    (msg_type >> 16) == 32
}

// ---- Composite Data Structures ----------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McCapacity {
    pub value: i64,
    pub unit: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McMemoryTierConfig {
    pub capacity: McCapacity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McBTreeIndexConfig {
    pub page_size: McCapacity,
    pub memory_tier_config: McMemoryTierConfig,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McBitmapIndexOptions {
    pub unique_key: String,
    pub unique_key_transformation: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McIndexConfig {
    pub name: Option<String>,
    pub index_type: i32,
    pub attributes: Vec<String>,
    pub bitmap_index_options: Option<McBitmapIndexOptions>,
    pub btree_index_config: Option<McBTreeIndexConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McWanReplicationRef {
    pub name: String,
    pub merge_policy_class_name: String,
    pub filters: Option<Vec<String>>,
    pub republishing_enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McMapConfigResponse {
    pub in_memory_format: i32,
    pub backup_count: i32,
    pub async_backup_count: i32,
    pub time_to_live_seconds: i32,
    pub max_idle_seconds: i32,
    pub max_size: i32,
    pub max_size_policy: i32,
    pub read_backup_data: bool,
    pub eviction_policy: i32,
    pub merge_policy: String,
    pub global_indexes: Option<Vec<McIndexConfig>>,
    pub wan_replication_ref: Option<McWanReplicationRef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McUpdateMapConfigRequest {
    pub map_name: String,
    pub time_to_live_seconds: i32,
    pub max_idle_seconds: i32,
    pub eviction_policy: i32,
    pub read_backup_data: bool,
    pub max_size: i32,
    pub max_size_policy: i32,
    pub wan_replication_ref: Option<McWanReplicationRef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McClientBwListEntry {
    pub entry_type: i32,
    pub value: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McApplyMcConfigRequest {
    pub e_tag: String,
    pub client_bw_list_mode: i32,
    pub client_bw_list_entries: Vec<McClientBwListEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McClusterMetadataResponse {
    pub current_state: u8,
    pub member_version: String,
    pub jet_version: Option<String>,
    pub cluster_time: i64,
    pub cluster_id: Option<(i64, i64)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McAddWanBatchPublisherConfigRequest {
    pub name: String,
    pub target_cluster: String,
    pub publisher_id: Option<String>,
    pub endpoints: String,
    pub queue_capacity: i32,
    pub batch_size: i32,
    pub batch_max_delay_millis: i32,
    pub response_timeout_millis: i32,
    pub ack_type: i32,
    pub queue_full_behavior: i32,
    pub consistency_check_strategy: Option<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McEvent {
    pub timestamp: i64,
    pub event_type: i32,
    pub data_json: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct McDiagnosticsConfig {
    pub enabled: bool,
    pub include_epoch_time: bool,
    pub max_rolled_file_size_mb: f32,
    pub max_rolled_file_count: i32,
    pub auto_off_duration_minutes: i32,
    pub file_name_prefix: Option<String>,
    pub output_type: String,
    pub log_directory: Option<String>,
    pub properties: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct McDiagnosticsConfigResponse {
    pub config: McDiagnosticsConfig,
    pub is_configured: bool,
}

// ---- Low-level Frame / Fixed Helpers ----------------------------------------

fn req_header(msg_type: i32, len: usize) -> Vec<u8> {
    let mut c = vec![0u8; len];
    write_i32_le(&mut c, 0, msg_type);
    write_i32_le(&mut c, 12, -1); // partition_id = -1
    c
}

fn resp_header(msg_type: i32, len: usize) -> Vec<u8> {
    let mut c = vec![0u8; len];
    write_i32_le(&mut c, 0, msg_type);
    c
}

fn write_f32_le(buf: &mut [u8], pos: usize, v: f32) {
    if let Some(end) = pos.checked_add(4) {
        if let Some(slot) = buf.get_mut(pos..end) {
            slot.copy_from_slice(&v.to_le_bytes());
        }
    }
}

fn try_read_f32_le(buf: &[u8], pos: usize) -> Option<f32> {
    let end = pos.checked_add(4)?;
    let slice = buf.get(pos..end)?;
    Some(f32::from_le_bytes(slice.try_into().ok()?))
}

fn try_read_bool(buf: &[u8], pos: usize) -> Option<bool> {
    buf.get(pos).map(|&b| b != 0)
}

fn check_initial(frames: &[Frame], expected_type: i32, min_len: usize) -> Option<&[u8]> {
    let f = frames.first()?;
    if f.content.len() < min_len {
        return None;
    }
    if try_read_i32_le(&f.content, 0)? != expected_type {
        return None;
    }
    Some(&f.content)
}

struct Cursor<'a> {
    frames: &'a [Frame],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(frames: &'a [Frame], start: usize) -> Self {
        Self { frames, pos: start }
    }

    fn peek(&self) -> Option<&'a Frame> {
        self.frames.get(self.pos)
    }

    fn next(&mut self) -> Option<&'a Frame> {
        let f = self.frames.get(self.pos)?;
        self.pos += 1;
        Some(f)
    }

    fn read_string(&mut self) -> Option<String> {
        let f = self.next()?;
        if f.is_null() {
            return None;
        }
        decode_string(f).ok()
    }

    fn read_opt_string(&mut self) -> Option<Option<String>> {
        let f = self.next()?;
        if f.is_null() {
            Some(None)
        } else {
            Some(Some(decode_string(f).ok()?))
        }
    }

    fn expect_begin(&mut self) -> Option<()> {
        let f = self.next()?;
        if f.flags & BEGIN_DS != 0 {
            Some(())
        } else {
            None
        }
    }

    /// Skip any remaining frames inside an already-entered `BEGIN` block and
    /// consume its matching `END` frame.
    fn finish_struct(&mut self) -> Option<()> {
        let mut depth = 1usize;
        while depth > 0 {
            let f = self.next()?;
            if f.flags & BEGIN_DS != 0 {
                depth += 1;
            }
            if f.flags & END_DS != 0 {
                depth -= 1;
            }
        }
        Some(())
    }

    fn read_string_list(&mut self) -> Option<Vec<String>> {
        self.expect_begin()?;
        let mut out = Vec::new();
        loop {
            let f = self.peek()?;
            if f.flags & END_DS != 0 {
                self.next()?;
                return Some(out);
            }
            out.push(self.read_string()?);
        }
    }

    fn read_opt_string_list(&mut self) -> Option<Option<Vec<String>>> {
        let f = self.peek()?;
        if f.is_null() {
            self.next()?;
            Some(None)
        } else {
            Some(Some(self.read_string_list()?))
        }
    }

    fn read_kv_list(&mut self) -> Option<Vec<(String, String)>> {
        self.expect_begin()?;
        let mut out = Vec::new();
        loop {
            let f = self.peek()?;
            if f.flags & END_DS != 0 {
                self.next()?;
                return Some(out);
            }
            let k = self.read_string()?;
            let v = self.read_string()?;
            out.push((k, v));
        }
    }
}

fn push_string_list(out: &mut Vec<Frame>, items: &[String]) {
    out.push(begin_frame());
    for s in items {
        out.push(string_frame(s));
    }
    out.push(end_frame());
}

fn push_kv_list(out: &mut Vec<Frame>, items: &[(String, String)]) {
    out.push(begin_frame());
    for (k, v) in items {
        out.push(string_frame(k));
        out.push(string_frame(v));
    }
    out.push(end_frame());
}

fn push_capacity(out: &mut Vec<Frame>, cap: &McCapacity) {
    out.push(begin_frame());
    let mut buf = vec![0u8; 12];
    write_i64_le(&mut buf, 0, cap.value);
    write_i32_le(&mut buf, 8, cap.unit);
    out.push(Frame {
        flags: 0,
        content: buf,
    });
    out.push(end_frame());
}

fn read_capacity(c: &mut Cursor<'_>) -> Option<McCapacity> {
    c.expect_begin()?;
    let f = c.next()?;
    let value = try_read_i64_le(&f.content, 0)?;
    let unit = try_read_i32_le(&f.content, 8)?;
    c.finish_struct()?;
    Some(McCapacity { value, unit })
}

fn push_memory_tier_config(out: &mut Vec<Frame>, cfg: &McMemoryTierConfig) {
    out.push(begin_frame());
    push_capacity(out, &cfg.capacity);
    out.push(end_frame());
}

fn read_memory_tier_config(c: &mut Cursor<'_>) -> Option<McMemoryTierConfig> {
    c.expect_begin()?;
    let capacity = read_capacity(c)?;
    c.finish_struct()?;
    Some(McMemoryTierConfig { capacity })
}

fn push_btree_index_config(out: &mut Vec<Frame>, cfg: &McBTreeIndexConfig) {
    out.push(begin_frame());
    push_capacity(out, &cfg.page_size);
    push_memory_tier_config(out, &cfg.memory_tier_config);
    out.push(end_frame());
}

fn read_btree_index_config(c: &mut Cursor<'_>) -> Option<McBTreeIndexConfig> {
    c.expect_begin()?;
    let page_size = read_capacity(c)?;
    let memory_tier_config = read_memory_tier_config(c)?;
    c.finish_struct()?;
    Some(McBTreeIndexConfig {
        page_size,
        memory_tier_config,
    })
}

fn push_bitmap_index_options(out: &mut Vec<Frame>, opts: &McBitmapIndexOptions) {
    out.push(begin_frame());
    let mut buf = vec![0u8; 4];
    write_i32_le(&mut buf, 0, opts.unique_key_transformation);
    out.push(Frame {
        flags: 0,
        content: buf,
    });
    out.push(string_frame(&opts.unique_key));
    out.push(end_frame());
}

fn read_bitmap_index_options(c: &mut Cursor<'_>) -> Option<McBitmapIndexOptions> {
    c.expect_begin()?;
    let f = c.next()?;
    let unique_key_transformation = try_read_i32_le(&f.content, 0)?;
    let unique_key = c.read_string()?;
    c.finish_struct()?;
    Some(McBitmapIndexOptions {
        unique_key,
        unique_key_transformation,
    })
}

fn push_index_config(out: &mut Vec<Frame>, idx: &McIndexConfig) {
    out.push(begin_frame());
    let mut buf = vec![0u8; 4];
    write_i32_le(&mut buf, 0, idx.index_type);
    out.push(Frame {
        flags: 0,
        content: buf,
    });
    match &idx.name {
        Some(n) => out.push(string_frame(n)),
        None => out.push(null_frame()),
    }
    push_string_list(out, &idx.attributes);
    match &idx.bitmap_index_options {
        Some(b) => push_bitmap_index_options(out, b),
        None => out.push(null_frame()),
    }
    match &idx.btree_index_config {
        Some(bt) => push_btree_index_config(out, bt),
        None => out.push(null_frame()),
    }
    out.push(end_frame());
}

fn read_index_config(c: &mut Cursor<'_>) -> Option<McIndexConfig> {
    c.expect_begin()?;
    let f = c.next()?;
    let index_type = try_read_i32_le(&f.content, 0)?;
    let name = c.read_opt_string()?;
    let attributes = c.read_string_list()?;
    let bitmap_index_options = if c.peek()?.is_null() {
        c.next()?;
        None
    } else {
        Some(read_bitmap_index_options(c)?)
    };
    let btree_index_config = {
        let next = c.peek()?;
        if next.flags & END_DS != 0 {
            None
        } else if next.is_null() {
            c.next()?;
            None
        } else {
            Some(read_btree_index_config(c)?)
        }
    };
    c.finish_struct()?;
    Some(McIndexConfig {
        name,
        index_type,
        attributes,
        bitmap_index_options,
        btree_index_config,
    })
}

fn push_wan_replication_ref(out: &mut Vec<Frame>, w: &McWanReplicationRef) {
    out.push(begin_frame());
    out.push(Frame {
        flags: 0,
        content: vec![w.republishing_enabled as u8],
    });
    out.push(string_frame(&w.name));
    out.push(string_frame(&w.merge_policy_class_name));
    match &w.filters {
        Some(filters) => push_string_list(out, filters),
        None => out.push(null_frame()),
    }
    out.push(end_frame());
}

fn read_wan_replication_ref(c: &mut Cursor<'_>) -> Option<McWanReplicationRef> {
    c.expect_begin()?;
    let f = c.next()?;
    let republishing_enabled = try_read_bool(&f.content, 0)?;
    let name = c.read_string()?;
    let merge_policy_class_name = c.read_string()?;
    let filters = c.read_opt_string_list()?;
    c.finish_struct()?;
    Some(McWanReplicationRef {
        name,
        merge_policy_class_name,
        filters,
        republishing_enabled,
    })
}

// ---- Generic Small Response Encoders ----------------------------------------

pub fn encode_void_response(resp_type: i32) -> Vec<Frame> {
    vec![initial_frame(resp_header(resp_type, RESP_HDR_LEN))]
}

pub fn encode_bool_response(resp_type: i32, value: bool) -> Vec<Frame> {
    let mut c = resp_header(resp_type, RESP_HDR_LEN + 1);
    c[13] = value as u8;
    vec![initial_frame(c)]
}

pub fn encode_uuid_response(resp_type: i32, uuid: Option<(i64, i64)>) -> Vec<Frame> {
    let mut c = resp_header(resp_type, RESP_HDR_LEN + UUID_SIZE);
    write_uuid(&mut c, 13, uuid);
    vec![initial_frame(c)]
}

pub fn encode_string_response(resp_type: i32, value: &str) -> Vec<Frame> {
    vec![
        initial_frame(resp_header(resp_type, RESP_HDR_LEN)),
        string_frame(value),
    ]
}

pub fn encode_opt_string_response(resp_type: i32, value: Option<&str>) -> Vec<Frame> {
    let vframe = match value {
        Some(s) => string_frame(s),
        None => null_frame(),
    };
    vec![initial_frame(resp_header(resp_type, RESP_HDR_LEN)), vframe]
}

// ---- Op 1: MCReadMetrics (2097408 / 2097409) --------------------------------

pub fn encode_read_metrics_request(uuid: Option<(i64, i64)>, from_sequence: i64) -> Vec<Frame> {
    let mut c = req_header(MC_READ_METRICS_REQ, REQ_HDR_LEN + UUID_SIZE + 8);
    write_uuid(&mut c, 16, uuid);
    write_i64_le(&mut c, 33, from_sequence);
    vec![initial_frame(c)]
}

pub fn decode_read_metrics_request(frames: &[Frame]) -> Option<(Option<(i64, i64)>, i64)> {
    let init = check_initial(frames, MC_READ_METRICS_REQ, REQ_HDR_LEN + UUID_SIZE + 8)?;
    let uuid = try_read_uuid(init, 16)?;
    let from_sequence = try_read_i64_le(init, 33)?;
    Some((uuid, from_sequence))
}

pub type MetricsElement = (i64, Vec<u8>);
pub type ReadMetricsResponse = (Vec<MetricsElement>, i64);

pub fn encode_read_metrics_response(elements: &[MetricsElement], next_sequence: i64) -> Vec<Frame> {
    let mut c = resp_header(MC_READ_METRICS_RESP, RESP_HDR_LEN + 8);
    write_i64_le(&mut c, 13, next_sequence);
    let mut out = vec![initial_frame(c), begin_frame()];
    let mut keys = Vec::with_capacity(elements.len() * 8);
    for (ts, blob) in elements {
        out.push(data_frame(blob));
        keys.extend_from_slice(&ts.to_le_bytes());
    }
    out.push(end_frame());
    out.push(Frame {
        flags: 0,
        content: keys,
    });
    out
}

pub fn decode_read_metrics_response(frames: &[Frame]) -> Option<ReadMetricsResponse> {
    let init = check_initial(frames, MC_READ_METRICS_RESP, RESP_HDR_LEN + 8)?;
    let next_sequence = try_read_i64_le(init, 13)?;
    let mut c = Cursor::new(frames, 1);
    c.expect_begin()?;
    let mut blobs = Vec::new();
    loop {
        let f = c.peek()?;
        if f.flags & END_DS != 0 {
            c.next()?;
            break;
        }
        blobs.push(c.next()?.content.clone());
    }
    let keys_frame = c.next()?;
    if keys_frame.content.len() % 8 != 0 || keys_frame.content.len() / 8 != blobs.len() {
        return None;
    }
    let mut elements = Vec::with_capacity(blobs.len());
    for (i, blob) in blobs.into_iter().enumerate() {
        let ts = try_read_i64_le(&keys_frame.content, i * 8)?;
        elements.push((ts, blob));
    }
    Some((elements, next_sequence))
}

// ---- Op 2: MCChangeClusterState (2097664 / 2097665) -------------------------

pub fn encode_change_cluster_state_request(new_state: i32) -> Vec<Frame> {
    let mut c = req_header(MC_CHANGE_CLUSTER_STATE_REQ, REQ_HDR_LEN + 4);
    write_i32_le(&mut c, 16, new_state);
    vec![initial_frame(c)]
}

pub fn decode_change_cluster_state_request(frames: &[Frame]) -> Option<i32> {
    let init = check_initial(frames, MC_CHANGE_CLUSTER_STATE_REQ, REQ_HDR_LEN + 4)?;
    try_read_i32_le(init, 16)
}

pub fn encode_change_cluster_state_response() -> Vec<Frame> {
    encode_void_response(MC_CHANGE_CLUSTER_STATE_RESP)
}

// ---- Op 3: MCGetMapConfig (2097920 / 2097921) -------------------------------

pub fn encode_get_map_config_request(map_name: &str) -> Vec<Frame> {
    vec![
        initial_frame(req_header(MC_GET_MAP_CONFIG_REQ, REQ_HDR_LEN)),
        string_frame(map_name),
    ]
}

pub fn decode_get_map_config_request(frames: &[Frame]) -> Option<String> {
    let _ = check_initial(frames, MC_GET_MAP_CONFIG_REQ, REQ_HDR_LEN)?;
    Cursor::new(frames, 1).read_string()
}

pub fn encode_get_map_config_response(resp: &McMapConfigResponse) -> Vec<Frame> {
    let mut c = resp_header(MC_GET_MAP_CONFIG_RESP, 46);
    write_i32_le(&mut c, 13, resp.in_memory_format);
    write_i32_le(&mut c, 17, resp.backup_count);
    write_i32_le(&mut c, 21, resp.async_backup_count);
    write_i32_le(&mut c, 25, resp.time_to_live_seconds);
    write_i32_le(&mut c, 29, resp.max_idle_seconds);
    write_i32_le(&mut c, 33, resp.max_size);
    write_i32_le(&mut c, 37, resp.max_size_policy);
    c[41] = resp.read_backup_data as u8;
    write_i32_le(&mut c, 42, resp.eviction_policy);

    let mut out = vec![initial_frame(c), string_frame(&resp.merge_policy)];
    match &resp.global_indexes {
        Some(indexes) => {
            out.push(begin_frame());
            for idx in indexes {
                push_index_config(&mut out, idx);
            }
            out.push(end_frame());
        }
        None => out.push(null_frame()),
    }
    match &resp.wan_replication_ref {
        Some(w) => push_wan_replication_ref(&mut out, w),
        None => out.push(null_frame()),
    }
    out
}

pub fn decode_get_map_config_response(frames: &[Frame]) -> Option<McMapConfigResponse> {
    let init = check_initial(frames, MC_GET_MAP_CONFIG_RESP, 46)?;
    let in_memory_format = try_read_i32_le(init, 13)?;
    let backup_count = try_read_i32_le(init, 17)?;
    let async_backup_count = try_read_i32_le(init, 21)?;
    let time_to_live_seconds = try_read_i32_le(init, 25)?;
    let max_idle_seconds = try_read_i32_le(init, 29)?;
    let max_size = try_read_i32_le(init, 33)?;
    let max_size_policy = try_read_i32_le(init, 37)?;
    let read_backup_data = try_read_bool(init, 41)?;
    let eviction_policy = try_read_i32_le(init, 42)?;

    let mut c = Cursor::new(frames, 1);
    let merge_policy = c.read_string()?;
    let global_indexes = if c.peek().is_some_and(|f| f.is_null()) {
        c.next()?;
        None
    } else if c.peek().is_some_and(|f| f.flags & BEGIN_DS != 0) {
        c.expect_begin()?;
        let mut indexes = Vec::new();
        loop {
            let f = c.peek()?;
            if f.flags & END_DS != 0 {
                c.next()?;
                break;
            }
            indexes.push(read_index_config(&mut c)?);
        }
        Some(indexes)
    } else {
        None
    };
    let wan_replication_ref = match c.peek() {
        None => None,
        Some(f) if f.is_null() => {
            c.next()?;
            None
        }
        Some(_) => Some(read_wan_replication_ref(&mut c)?),
    };

    Some(McMapConfigResponse {
        in_memory_format,
        backup_count,
        async_backup_count,
        time_to_live_seconds,
        max_idle_seconds,
        max_size,
        max_size_policy,
        read_backup_data,
        eviction_policy,
        merge_policy,
        global_indexes,
        wan_replication_ref,
    })
}

// ---- Op 4: MCUpdateMapConfig (2098176 / 2098177) ----------------------------

pub fn encode_update_map_config_request(req: &McUpdateMapConfigRequest) -> Vec<Frame> {
    let mut c = req_header(MC_UPDATE_MAP_CONFIG_REQ, 37);
    write_i32_le(&mut c, 16, req.time_to_live_seconds);
    write_i32_le(&mut c, 20, req.max_idle_seconds);
    write_i32_le(&mut c, 24, req.eviction_policy);
    c[28] = req.read_backup_data as u8;
    write_i32_le(&mut c, 29, req.max_size);
    write_i32_le(&mut c, 33, req.max_size_policy);

    let mut out = vec![initial_frame(c), string_frame(&req.map_name)];
    match &req.wan_replication_ref {
        Some(w) => push_wan_replication_ref(&mut out, w),
        None => out.push(null_frame()),
    }
    out
}

pub fn decode_update_map_config_request(frames: &[Frame]) -> Option<McUpdateMapConfigRequest> {
    let init = check_initial(frames, MC_UPDATE_MAP_CONFIG_REQ, 37)?;
    let time_to_live_seconds = try_read_i32_le(init, 16)?;
    let max_idle_seconds = try_read_i32_le(init, 20)?;
    let eviction_policy = try_read_i32_le(init, 24)?;
    let read_backup_data = try_read_bool(init, 28)?;
    let max_size = try_read_i32_le(init, 29)?;
    let max_size_policy = try_read_i32_le(init, 33)?;

    let mut c = Cursor::new(frames, 1);
    let map_name = c.read_string()?;
    let wan_replication_ref = match c.peek() {
        None => None,
        Some(f) if f.is_null() => {
            c.next()?;
            None
        }
        Some(_) => Some(read_wan_replication_ref(&mut c)?),
    };
    Some(McUpdateMapConfigRequest {
        map_name,
        time_to_live_seconds,
        max_idle_seconds,
        eviction_policy,
        read_backup_data,
        max_size,
        max_size_policy,
        wan_replication_ref,
    })
}

pub fn encode_update_map_config_response() -> Vec<Frame> {
    encode_void_response(MC_UPDATE_MAP_CONFIG_RESP)
}

// ---- Op 5: MCGetMemberConfig (2098432 / 2098433) ----------------------------

pub fn encode_get_member_config_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_GET_MEMBER_CONFIG_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_get_member_config_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_GET_MEMBER_CONFIG_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_get_member_config_response(config: &str) -> Vec<Frame> {
    encode_string_response(MC_GET_MEMBER_CONFIG_RESP, config)
}

pub fn decode_get_member_config_response(frames: &[Frame]) -> Option<String> {
    let _ = check_initial(frames, MC_GET_MEMBER_CONFIG_RESP, RESP_HDR_LEN)?;
    Cursor::new(frames, 1).read_string()
}

// ---- Op 6: MCRunGc (2098688 / 2098689) --------------------------------------

pub fn encode_run_gc_request() -> Vec<Frame> {
    vec![initial_frame(req_header(MC_RUN_GC_REQ, REQ_HDR_LEN))]
}

pub fn decode_run_gc_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_RUN_GC_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_run_gc_response() -> Vec<Frame> {
    encode_void_response(MC_RUN_GC_RESP)
}

// ---- Op 7: MCGetThreadDump (2098944 / 2098945) ------------------------------

pub fn encode_get_thread_dump_request(dump_deadlocks: bool) -> Vec<Frame> {
    let mut c = req_header(MC_GET_THREAD_DUMP_REQ, REQ_HDR_LEN + 1);
    c[16] = dump_deadlocks as u8;
    vec![initial_frame(c)]
}

pub fn decode_get_thread_dump_request(frames: &[Frame]) -> Option<bool> {
    let init = check_initial(frames, MC_GET_THREAD_DUMP_REQ, REQ_HDR_LEN + 1)?;
    try_read_bool(init, 16)
}

pub fn encode_get_thread_dump_response(dump: &str) -> Vec<Frame> {
    encode_string_response(MC_GET_THREAD_DUMP_RESP, dump)
}

pub fn decode_get_thread_dump_response(frames: &[Frame]) -> Option<String> {
    let _ = check_initial(frames, MC_GET_THREAD_DUMP_RESP, RESP_HDR_LEN)?;
    Cursor::new(frames, 1).read_string()
}

// ---- Op 8: MCShutdownMember (2099200 / 2099201) -----------------------------

pub fn encode_shutdown_member_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_SHUTDOWN_MEMBER_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_shutdown_member_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_SHUTDOWN_MEMBER_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_shutdown_member_response() -> Vec<Frame> {
    encode_void_response(MC_SHUTDOWN_MEMBER_RESP)
}

// ---- Op 9: MCPromoteLiteMember (2099456 / 2099457) --------------------------

pub fn encode_promote_lite_member_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_PROMOTE_LITE_MEMBER_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_promote_lite_member_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_PROMOTE_LITE_MEMBER_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_promote_lite_member_response() -> Vec<Frame> {
    encode_void_response(MC_PROMOTE_LITE_MEMBER_RESP)
}

// ---- Op 10: MCGetSystemProperties (2099712 / 2099713) -----------------------

pub fn encode_get_system_properties_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_GET_SYSTEM_PROPERTIES_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_get_system_properties_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_GET_SYSTEM_PROPERTIES_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_get_system_properties_response(props: &[(String, String)]) -> Vec<Frame> {
    let mut out = vec![initial_frame(resp_header(
        MC_GET_SYSTEM_PROPERTIES_RESP,
        RESP_HDR_LEN,
    ))];
    push_kv_list(&mut out, props);
    out
}

pub fn decode_get_system_properties_response(frames: &[Frame]) -> Option<Vec<(String, String)>> {
    let _ = check_initial(frames, MC_GET_SYSTEM_PROPERTIES_RESP, RESP_HDR_LEN)?;
    Cursor::new(frames, 1).read_kv_list()
}

// ---- Op 11: MCGetTimedMemberState (2099968 / 2099969) -----------------------

pub fn encode_get_timed_member_state_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_GET_TIMED_MEMBER_STATE_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_get_timed_member_state_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_GET_TIMED_MEMBER_STATE_REQ, REQ_HDR_LEN)?;
    Some(())
}

/// Encodes MCGetTimedMemberStateResponse (2099969) which carries a single
/// JSON string representing the TimedMemberState.
pub fn encode_get_timed_member_state_response(json_state: &str) -> Vec<Frame> {
    encode_string_response(MC_GET_TIMED_MEMBER_STATE_RESP, json_state)
}

pub fn decode_get_timed_member_state_response(frames: &[Frame]) -> Option<String> {
    let _ = check_initial(frames, MC_GET_TIMED_MEMBER_STATE_RESP, RESP_HDR_LEN)?;
    Cursor::new(frames, 1).read_string()
}

// ---- Op 12: MCMatchMCConfig (2100224 / 2100225) -----------------------------

pub fn encode_match_mc_config_request(e_tag: &str) -> Vec<Frame> {
    vec![
        initial_frame(req_header(MC_MATCH_MC_CONFIG_REQ, REQ_HDR_LEN)),
        string_frame(e_tag),
    ]
}

pub fn decode_match_mc_config_request(frames: &[Frame]) -> Option<String> {
    let _ = check_initial(frames, MC_MATCH_MC_CONFIG_REQ, REQ_HDR_LEN)?;
    Cursor::new(frames, 1).read_string()
}

pub fn encode_match_mc_config_response(matched: bool) -> Vec<Frame> {
    encode_bool_response(MC_MATCH_MC_CONFIG_RESP, matched)
}

pub fn decode_match_mc_config_response(frames: &[Frame]) -> Option<bool> {
    let init = check_initial(frames, MC_MATCH_MC_CONFIG_RESP, RESP_HDR_LEN + 1)?;
    try_read_bool(init, 13)
}

// ---- Op 13: MCApplyMCConfig (2100480 / 2100481) -----------------------------

pub fn encode_apply_mc_config_request(req: &McApplyMcConfigRequest) -> Vec<Frame> {
    let mut c = req_header(MC_APPLY_MC_CONFIG_REQ, REQ_HDR_LEN + 4);
    write_i32_le(&mut c, 16, req.client_bw_list_mode);
    let mut out = vec![initial_frame(c), string_frame(&req.e_tag), begin_frame()];
    for entry in &req.client_bw_list_entries {
        out.push(begin_frame());
        let mut eb = vec![0u8; 4];
        write_i32_le(&mut eb, 0, entry.entry_type);
        out.push(Frame {
            flags: 0,
            content: eb,
        });
        out.push(string_frame(&entry.value));
        out.push(end_frame());
    }
    out.push(end_frame());
    out
}

pub fn decode_apply_mc_config_request(frames: &[Frame]) -> Option<McApplyMcConfigRequest> {
    let init = check_initial(frames, MC_APPLY_MC_CONFIG_REQ, REQ_HDR_LEN + 4)?;
    let client_bw_list_mode = try_read_i32_le(init, 16)?;
    let mut c = Cursor::new(frames, 1);
    let e_tag = c.read_string()?;
    c.expect_begin()?;
    let mut client_bw_list_entries = Vec::new();
    loop {
        let f = c.peek()?;
        if f.flags & END_DS != 0 {
            c.next()?;
            break;
        }
        c.expect_begin()?;
        let ef = c.next()?;
        let entry_type = try_read_i32_le(&ef.content, 0)?;
        let value = c.read_string()?;
        c.finish_struct()?;
        client_bw_list_entries.push(McClientBwListEntry { entry_type, value });
    }
    Some(McApplyMcConfigRequest {
        e_tag,
        client_bw_list_mode,
        client_bw_list_entries,
    })
}

pub fn encode_apply_mc_config_response() -> Vec<Frame> {
    encode_void_response(MC_APPLY_MC_CONFIG_RESP)
}

// ---- Op 14: MCGetClusterMetadata (2100736 / 2100737) ------------------------

pub fn encode_get_cluster_metadata_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_GET_CLUSTER_METADATA_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_get_cluster_metadata_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_GET_CLUSTER_METADATA_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_get_cluster_metadata_response(resp: &McClusterMetadataResponse) -> Vec<Frame> {
    let mut c = resp_header(MC_GET_CLUSTER_METADATA_RESP, 39);
    c[13] = resp.current_state;
    write_i64_le(&mut c, 14, resp.cluster_time);
    write_uuid(&mut c, 22, resp.cluster_id);
    let jet = match &resp.jet_version {
        Some(v) => string_frame(v),
        None => null_frame(),
    };
    vec![initial_frame(c), string_frame(&resp.member_version), jet]
}

pub fn decode_get_cluster_metadata_response(frames: &[Frame]) -> Option<McClusterMetadataResponse> {
    let init = check_initial(frames, MC_GET_CLUSTER_METADATA_RESP, 22)?;
    let current_state = *init.get(13)?;
    let cluster_time = try_read_i64_le(init, 14)?;
    let cluster_id = if init.len() >= 39 {
        try_read_uuid(init, 22)?
    } else {
        None
    };
    let mut c = Cursor::new(frames, 1);
    let member_version = c.read_string()?;
    let jet_version = c.read_opt_string()?;
    Some(McClusterMetadataResponse {
        current_state,
        member_version,
        jet_version,
        cluster_time,
        cluster_id,
    })
}

// ---- Op 15: MCShutdownCluster (2100992 / 2100993) ---------------------------

pub fn encode_shutdown_cluster_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_SHUTDOWN_CLUSTER_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_shutdown_cluster_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_SHUTDOWN_CLUSTER_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_shutdown_cluster_response() -> Vec<Frame> {
    encode_void_response(MC_SHUTDOWN_CLUSTER_RESP)
}

// ---- Op 16: MCChangeClusterVersion (2101248 / 2101249) ----------------------

pub fn encode_change_cluster_version_request(major: u8, minor: u8) -> Vec<Frame> {
    let mut c = req_header(MC_CHANGE_CLUSTER_VERSION_REQ, REQ_HDR_LEN + 2);
    c[16] = major;
    c[17] = minor;
    vec![initial_frame(c)]
}

pub fn decode_change_cluster_version_request(frames: &[Frame]) -> Option<(u8, u8)> {
    let init = check_initial(frames, MC_CHANGE_CLUSTER_VERSION_REQ, REQ_HDR_LEN + 2)?;
    Some((*init.get(16)?, *init.get(17)?))
}

pub fn encode_change_cluster_version_response() -> Vec<Frame> {
    encode_void_response(MC_CHANGE_CLUSTER_VERSION_RESP)
}

// ---- Op 17: MCRunScript (2101504 / 2101505) ---------------------------------

pub fn encode_run_script_request(engine: &str, script: &str) -> Vec<Frame> {
    vec![
        initial_frame(req_header(MC_RUN_SCRIPT_REQ, REQ_HDR_LEN)),
        string_frame(engine),
        string_frame(script),
    ]
}

pub fn decode_run_script_request(frames: &[Frame]) -> Option<(String, String)> {
    let _ = check_initial(frames, MC_RUN_SCRIPT_REQ, REQ_HDR_LEN)?;
    let mut c = Cursor::new(frames, 1);
    Some((c.read_string()?, c.read_string()?))
}

pub fn encode_run_script_response(result: Option<&str>) -> Vec<Frame> {
    encode_opt_string_response(MC_RUN_SCRIPT_RESP, result)
}

pub fn decode_run_script_response(frames: &[Frame]) -> Option<Option<String>> {
    let _ = check_initial(frames, MC_RUN_SCRIPT_RESP, RESP_HDR_LEN)?;
    Cursor::new(frames, 1).read_opt_string()
}

// ---- Op 18: MCRunConsoleCommand (2101760 / 2101761) -------------------------

pub fn encode_run_console_command_request(namespace: Option<&str>, command: &str) -> Vec<Frame> {
    let ns = match namespace {
        Some(n) => string_frame(n),
        None => null_frame(),
    };
    vec![
        initial_frame(req_header(MC_RUN_CONSOLE_COMMAND_REQ, REQ_HDR_LEN)),
        ns,
        string_frame(command),
    ]
}

pub fn decode_run_console_command_request(frames: &[Frame]) -> Option<(Option<String>, String)> {
    let _ = check_initial(frames, MC_RUN_CONSOLE_COMMAND_REQ, REQ_HDR_LEN)?;
    let mut c = Cursor::new(frames, 1);
    Some((c.read_opt_string()?, c.read_string()?))
}

pub fn encode_run_console_command_response(result: Option<&str>) -> Vec<Frame> {
    encode_opt_string_response(MC_RUN_CONSOLE_COMMAND_RESP, result)
}

pub fn decode_run_console_command_response(frames: &[Frame]) -> Option<Option<String>> {
    let _ = check_initial(frames, MC_RUN_CONSOLE_COMMAND_RESP, RESP_HDR_LEN)?;
    Cursor::new(frames, 1).read_opt_string()
}

// ---- Op 19: MCChangeWanReplicationState (2102016 / 2102017) -----------------

pub fn encode_change_wan_replication_state_request(
    wan_replication_name: &str,
    wan_publisher_id: &str,
    new_state: u8,
) -> Vec<Frame> {
    let mut c = req_header(MC_CHANGE_WAN_REPLICATION_STATE_REQ, REQ_HDR_LEN + 1);
    c[16] = new_state;
    vec![
        initial_frame(c),
        string_frame(wan_replication_name),
        string_frame(wan_publisher_id),
    ]
}

pub fn decode_change_wan_replication_state_request(
    frames: &[Frame],
) -> Option<(String, String, u8)> {
    let init = check_initial(frames, MC_CHANGE_WAN_REPLICATION_STATE_REQ, REQ_HDR_LEN + 1)?;
    let new_state = *init.get(16)?;
    let mut c = Cursor::new(frames, 1);
    Some((c.read_string()?, c.read_string()?, new_state))
}

pub fn encode_change_wan_replication_state_response() -> Vec<Frame> {
    encode_void_response(MC_CHANGE_WAN_REPLICATION_STATE_RESP)
}

// ---- Op 20: MCClearWanQueues (2102272 / 2102273) ----------------------------

pub fn encode_clear_wan_queues_request(
    wan_replication_name: &str,
    wan_publisher_id: &str,
) -> Vec<Frame> {
    vec![
        initial_frame(req_header(MC_CLEAR_WAN_QUEUES_REQ, REQ_HDR_LEN)),
        string_frame(wan_replication_name),
        string_frame(wan_publisher_id),
    ]
}

pub fn decode_clear_wan_queues_request(frames: &[Frame]) -> Option<(String, String)> {
    let _ = check_initial(frames, MC_CLEAR_WAN_QUEUES_REQ, REQ_HDR_LEN)?;
    let mut c = Cursor::new(frames, 1);
    Some((c.read_string()?, c.read_string()?))
}

pub fn encode_clear_wan_queues_response() -> Vec<Frame> {
    encode_void_response(MC_CLEAR_WAN_QUEUES_RESP)
}

// ---- Op 21: MCAddWanBatchPublisherConfig (2102528 / 2102529) ----------------

pub fn encode_add_wan_batch_publisher_config_request(
    req: &McAddWanBatchPublisherConfigRequest,
) -> Vec<Frame> {
    let len = if req.consistency_check_strategy.is_some() {
        41
    } else {
        40
    };
    let mut c = req_header(MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_REQ, len);
    write_i32_le(&mut c, 16, req.queue_capacity);
    write_i32_le(&mut c, 20, req.batch_size);
    write_i32_le(&mut c, 24, req.batch_max_delay_millis);
    write_i32_le(&mut c, 28, req.response_timeout_millis);
    write_i32_le(&mut c, 32, req.ack_type);
    write_i32_le(&mut c, 36, req.queue_full_behavior);
    if let Some(strategy) = req.consistency_check_strategy {
        c[40] = strategy;
    }
    let pub_id = match &req.publisher_id {
        Some(p) => string_frame(p),
        None => null_frame(),
    };
    vec![
        initial_frame(c),
        string_frame(&req.name),
        string_frame(&req.target_cluster),
        pub_id,
        string_frame(&req.endpoints),
    ]
}

pub fn decode_add_wan_batch_publisher_config_request(
    frames: &[Frame],
) -> Option<McAddWanBatchPublisherConfigRequest> {
    let init = check_initial(frames, MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_REQ, 40)?;
    let queue_capacity = try_read_i32_le(init, 16)?;
    let batch_size = try_read_i32_le(init, 20)?;
    let batch_max_delay_millis = try_read_i32_le(init, 24)?;
    let response_timeout_millis = try_read_i32_le(init, 28)?;
    let ack_type = try_read_i32_le(init, 32)?;
    let queue_full_behavior = try_read_i32_le(init, 36)?;
    let consistency_check_strategy = init.get(40).copied();

    let mut c = Cursor::new(frames, 1);
    let name = c.read_string()?;
    let target_cluster = c.read_string()?;
    let publisher_id = c.read_opt_string()?;
    let endpoints = c.read_string()?;
    Some(McAddWanBatchPublisherConfigRequest {
        name,
        target_cluster,
        publisher_id,
        endpoints,
        queue_capacity,
        batch_size,
        batch_max_delay_millis,
        response_timeout_millis,
        ack_type,
        queue_full_behavior,
        consistency_check_strategy,
    })
}

pub fn encode_add_wan_batch_publisher_config_response(
    added: &[String],
    ignored: &[String],
) -> Vec<Frame> {
    let mut out = vec![initial_frame(resp_header(
        MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_RESP,
        RESP_HDR_LEN,
    ))];
    push_string_list(&mut out, added);
    push_string_list(&mut out, ignored);
    out
}

pub fn decode_add_wan_batch_publisher_config_response(
    frames: &[Frame],
) -> Option<(Vec<String>, Vec<String>)> {
    let _ = check_initial(frames, MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_RESP, RESP_HDR_LEN)?;
    let mut c = Cursor::new(frames, 1);
    Some((c.read_string_list()?, c.read_string_list()?))
}

// ---- Op 22: MCWanSyncMap (2102784 / 2102785) --------------------------------

pub fn encode_wan_sync_map_request(
    wan_replication_name: &str,
    wan_publisher_id: &str,
    wan_sync_type: i32,
    map_name: Option<&str>,
) -> Vec<Frame> {
    let mut c = req_header(MC_WAN_SYNC_MAP_REQ, REQ_HDR_LEN + 4);
    write_i32_le(&mut c, 16, wan_sync_type);
    let map_frame = match map_name {
        Some(m) => string_frame(m),
        None => null_frame(),
    };
    vec![
        initial_frame(c),
        string_frame(wan_replication_name),
        string_frame(wan_publisher_id),
        map_frame,
    ]
}

pub fn decode_wan_sync_map_request(
    frames: &[Frame],
) -> Option<(String, String, i32, Option<String>)> {
    let init = check_initial(frames, MC_WAN_SYNC_MAP_REQ, REQ_HDR_LEN + 4)?;
    let wan_sync_type = try_read_i32_le(init, 16)?;
    let mut c = Cursor::new(frames, 1);
    Some((
        c.read_string()?,
        c.read_string()?,
        wan_sync_type,
        c.read_opt_string()?,
    ))
}

pub fn encode_wan_sync_map_response(uuid: Option<(i64, i64)>) -> Vec<Frame> {
    encode_uuid_response(MC_WAN_SYNC_MAP_RESP, uuid)
}

pub fn decode_wan_sync_map_response(frames: &[Frame]) -> Option<Option<(i64, i64)>> {
    let init = check_initial(frames, MC_WAN_SYNC_MAP_RESP, RESP_HDR_LEN + 1)?;
    try_read_uuid(init, 13)
}

// ---- Op 23: MCCheckWanConsistency (2103040 / 2103041) -----------------------

pub fn encode_check_wan_consistency_request(
    wan_replication_name: &str,
    wan_publisher_id: &str,
    map_name: &str,
) -> Vec<Frame> {
    vec![
        initial_frame(req_header(MC_CHECK_WAN_CONSISTENCY_REQ, REQ_HDR_LEN)),
        string_frame(wan_replication_name),
        string_frame(wan_publisher_id),
        string_frame(map_name),
    ]
}

pub fn decode_check_wan_consistency_request(frames: &[Frame]) -> Option<(String, String, String)> {
    let _ = check_initial(frames, MC_CHECK_WAN_CONSISTENCY_REQ, REQ_HDR_LEN)?;
    let mut c = Cursor::new(frames, 1);
    Some((c.read_string()?, c.read_string()?, c.read_string()?))
}

pub fn encode_check_wan_consistency_response(uuid: Option<(i64, i64)>) -> Vec<Frame> {
    encode_uuid_response(MC_CHECK_WAN_CONSISTENCY_RESP, uuid)
}

pub fn decode_check_wan_consistency_response(frames: &[Frame]) -> Option<Option<(i64, i64)>> {
    let init = check_initial(frames, MC_CHECK_WAN_CONSISTENCY_RESP, RESP_HDR_LEN + 1)?;
    try_read_uuid(init, 13)
}

// ---- Op 24: MCPollMCEvents (2103296 / 2103297) ------------------------------

pub fn encode_poll_mc_events_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_POLL_MC_EVENTS_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_poll_mc_events_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_POLL_MC_EVENTS_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_poll_mc_events_response(events: &[McEvent]) -> Vec<Frame> {
    let mut out = vec![
        initial_frame(resp_header(MC_POLL_MC_EVENTS_RESP, RESP_HDR_LEN)),
        begin_frame(),
    ];
    for ev in events {
        out.push(begin_frame());
        let mut eb = vec![0u8; 12];
        write_i64_le(&mut eb, 0, ev.timestamp);
        write_i32_le(&mut eb, 8, ev.event_type);
        out.push(Frame {
            flags: 0,
            content: eb,
        });
        out.push(string_frame(&ev.data_json));
        out.push(end_frame());
    }
    out.push(end_frame());
    out
}

pub fn decode_poll_mc_events_response(frames: &[Frame]) -> Option<Vec<McEvent>> {
    let _ = check_initial(frames, MC_POLL_MC_EVENTS_RESP, RESP_HDR_LEN)?;
    let mut c = Cursor::new(frames, 1);
    c.expect_begin()?;
    let mut events = Vec::new();
    loop {
        let f = c.peek()?;
        if f.flags & END_DS != 0 {
            c.next()?;
            return Some(events);
        }
        c.expect_begin()?;
        let ef = c.next()?;
        let timestamp = try_read_i64_le(&ef.content, 0)?;
        let event_type = try_read_i32_le(&ef.content, 8)?;
        let data_json = c.read_string()?;
        c.finish_struct()?;
        events.push(McEvent {
            timestamp,
            event_type,
            data_json,
        });
    }
}

// ---- Op 25: MCGetCPMembers (2103552 / 2103553) ------------------------------

pub fn encode_get_cp_members_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_GET_CP_MEMBERS_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_get_cp_members_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_GET_CP_MEMBERS_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub type CpMemberUuidPair = (Option<(i64, i64)>, Option<(i64, i64)>);

pub fn encode_get_cp_members_response(members: &[CpMemberUuidPair]) -> Vec<Frame> {
    let entry_size = UUID_SIZE * 2;
    let mut buf = vec![0u8; members.len() * entry_size];
    for (i, (cp_uuid, member_uuid)) in members.iter().enumerate() {
        let base = i * entry_size;
        write_uuid(&mut buf, base, *cp_uuid);
        write_uuid(&mut buf, base + UUID_SIZE, *member_uuid);
    }
    vec![
        initial_frame(resp_header(MC_GET_CP_MEMBERS_RESP, RESP_HDR_LEN)),
        Frame {
            flags: 0,
            content: buf,
        },
    ]
}

pub fn decode_get_cp_members_response(frames: &[Frame]) -> Option<Vec<CpMemberUuidPair>> {
    let _ = check_initial(frames, MC_GET_CP_MEMBERS_RESP, RESP_HDR_LEN)?;
    let f = frames.get(1)?;
    let entry_size = UUID_SIZE * 2;
    if f.content.len() % entry_size != 0 {
        return None;
    }
    let count = f.content.len() / entry_size;
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let base = i * entry_size;
        let cp_uuid = try_read_uuid(&f.content, base)?;
        let member_uuid = try_read_uuid(&f.content, base + UUID_SIZE)?;
        out.push((cp_uuid, member_uuid));
    }
    Some(out)
}

// ---- Op 26: MCPromoteToCPMember (2103808 / 2103809) -------------------------

pub fn encode_promote_to_cp_member_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_PROMOTE_TO_CP_MEMBER_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_promote_to_cp_member_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_PROMOTE_TO_CP_MEMBER_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_promote_to_cp_member_response() -> Vec<Frame> {
    encode_void_response(MC_PROMOTE_TO_CP_MEMBER_RESP)
}

// ---- Op 27: MCRemoveCPMember (2104064 / 2104065) ----------------------------

pub fn encode_remove_cp_member_request(cp_member_uuid: Option<(i64, i64)>) -> Vec<Frame> {
    let mut c = req_header(MC_REMOVE_CP_MEMBER_REQ, REQ_HDR_LEN + UUID_SIZE);
    write_uuid(&mut c, 16, cp_member_uuid);
    vec![initial_frame(c)]
}

pub fn decode_remove_cp_member_request(frames: &[Frame]) -> Option<Option<(i64, i64)>> {
    let init = check_initial(frames, MC_REMOVE_CP_MEMBER_REQ, REQ_HDR_LEN + 1)?;
    try_read_uuid(init, 16)
}

pub fn encode_remove_cp_member_response() -> Vec<Frame> {
    encode_void_response(MC_REMOVE_CP_MEMBER_RESP)
}

// ---- Op 28: MCResetCPSubsystem (2104320 / 2104321) --------------------------

pub fn encode_reset_cp_subsystem_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_RESET_CP_SUBSYSTEM_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_reset_cp_subsystem_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_RESET_CP_SUBSYSTEM_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_reset_cp_subsystem_response() -> Vec<Frame> {
    encode_void_response(MC_RESET_CP_SUBSYSTEM_RESP)
}

// ---- Op 29: MCTriggerPartialStart (2104576 / 2104577) -----------------------

pub fn encode_trigger_partial_start_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_TRIGGER_PARTIAL_START_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_trigger_partial_start_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_TRIGGER_PARTIAL_START_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_trigger_partial_start_response(started: bool) -> Vec<Frame> {
    encode_bool_response(MC_TRIGGER_PARTIAL_START_RESP, started)
}

pub fn decode_trigger_partial_start_response(frames: &[Frame]) -> Option<bool> {
    let init = check_initial(frames, MC_TRIGGER_PARTIAL_START_RESP, RESP_HDR_LEN + 1)?;
    try_read_bool(init, 13)
}

// ---- Op 30: MCTriggerForceStart (2104832 / 2104833) -------------------------

pub fn encode_trigger_force_start_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_TRIGGER_FORCE_START_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_trigger_force_start_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_TRIGGER_FORCE_START_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_trigger_force_start_response(started: bool) -> Vec<Frame> {
    encode_bool_response(MC_TRIGGER_FORCE_START_RESP, started)
}

pub fn decode_trigger_force_start_response(frames: &[Frame]) -> Option<bool> {
    let init = check_initial(frames, MC_TRIGGER_FORCE_START_RESP, RESP_HDR_LEN + 1)?;
    try_read_bool(init, 13)
}

// ---- Op 31: MCTriggerHotRestartBackup (2105088 / 2105089) -------------------

pub fn encode_trigger_hot_restart_backup_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_TRIGGER_HOT_RESTART_BACKUP_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_trigger_hot_restart_backup_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_TRIGGER_HOT_RESTART_BACKUP_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_trigger_hot_restart_backup_response() -> Vec<Frame> {
    encode_void_response(MC_TRIGGER_HOT_RESTART_BACKUP_RESP)
}

// ---- Op 32: MCInterruptHotRestartBackup (2105344 / 2105345) -----------------

pub fn encode_interrupt_hot_restart_backup_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_INTERRUPT_HOT_RESTART_BACKUP_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_interrupt_hot_restart_backup_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_INTERRUPT_HOT_RESTART_BACKUP_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_interrupt_hot_restart_backup_response() -> Vec<Frame> {
    encode_void_response(MC_INTERRUPT_HOT_RESTART_BACKUP_RESP)
}

// ---- Op 33: MCResetQueueAgeStatistics (2105600 / 2105601) -------------------

pub fn encode_reset_queue_age_statistics_request(queue_name: &str) -> Vec<Frame> {
    vec![
        initial_frame(req_header(MC_RESET_QUEUE_AGE_STATISTICS_REQ, REQ_HDR_LEN)),
        string_frame(queue_name),
    ]
}

pub fn decode_reset_queue_age_statistics_request(frames: &[Frame]) -> Option<String> {
    let _ = check_initial(frames, MC_RESET_QUEUE_AGE_STATISTICS_REQ, REQ_HDR_LEN)?;
    Cursor::new(frames, 1).read_string()
}

pub fn encode_reset_queue_age_statistics_response() -> Vec<Frame> {
    encode_void_response(MC_RESET_QUEUE_AGE_STATISTICS_RESP)
}

// ---- Op 34: MCReloadConfig (2105856 / 2105857) ------------------------------

pub fn encode_reload_config_request() -> Vec<Frame> {
    vec![initial_frame(req_header(MC_RELOAD_CONFIG_REQ, REQ_HDR_LEN))]
}

pub fn decode_reload_config_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_RELOAD_CONFIG_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_reload_config_response(uuid: Option<(i64, i64)>) -> Vec<Frame> {
    encode_uuid_response(MC_RELOAD_CONFIG_RESP, uuid)
}

pub fn decode_reload_config_response(frames: &[Frame]) -> Option<Option<(i64, i64)>> {
    let init = check_initial(frames, MC_RELOAD_CONFIG_RESP, RESP_HDR_LEN + 1)?;
    try_read_uuid(init, 13)
}

// ---- Op 35: MCUpdateConfig (2106112 / 2106113) ------------------------------

pub fn encode_update_config_request(config_patch: &str) -> Vec<Frame> {
    vec![
        initial_frame(req_header(MC_UPDATE_CONFIG_REQ, REQ_HDR_LEN)),
        string_frame(config_patch),
    ]
}

pub fn decode_update_config_request(frames: &[Frame]) -> Option<String> {
    let _ = check_initial(frames, MC_UPDATE_CONFIG_REQ, REQ_HDR_LEN)?;
    Cursor::new(frames, 1).read_string()
}

pub fn encode_update_config_response(uuid: Option<(i64, i64)>) -> Vec<Frame> {
    encode_uuid_response(MC_UPDATE_CONFIG_RESP, uuid)
}

pub fn decode_update_config_response(frames: &[Frame]) -> Option<Option<(i64, i64)>> {
    let init = check_initial(frames, MC_UPDATE_CONFIG_RESP, RESP_HDR_LEN + 1)?;
    try_read_uuid(init, 13)
}

// ---- Op 36: MCForceCloseCPSession (2106368 / 2106369) -----------------------

pub fn encode_force_close_cp_session_request(group_name: &str, session_id: i64) -> Vec<Frame> {
    let mut c = req_header(MC_FORCE_CLOSE_CP_SESSION_REQ, REQ_HDR_LEN + 8);
    write_i64_le(&mut c, 16, session_id);
    vec![initial_frame(c), string_frame(group_name)]
}

pub fn decode_force_close_cp_session_request(frames: &[Frame]) -> Option<(String, i64)> {
    let init = check_initial(frames, MC_FORCE_CLOSE_CP_SESSION_REQ, REQ_HDR_LEN + 8)?;
    let session_id = try_read_i64_le(init, 16)?;
    let group_name = Cursor::new(frames, 1).read_string()?;
    Some((group_name, session_id))
}

pub fn encode_force_close_cp_session_response(closed: bool) -> Vec<Frame> {
    encode_bool_response(MC_FORCE_CLOSE_CP_SESSION_RESP, closed)
}

pub fn decode_force_close_cp_session_response(frames: &[Frame]) -> Option<bool> {
    let init = check_initial(frames, MC_FORCE_CLOSE_CP_SESSION_RESP, RESP_HDR_LEN + 1)?;
    try_read_bool(init, 13)
}

// ---- Op 37: MCDemoteDataMember (2106624 / 2106625) --------------------------

pub fn encode_demote_data_member_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_DEMOTE_DATA_MEMBER_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_demote_data_member_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_DEMOTE_DATA_MEMBER_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_demote_data_member_response() -> Vec<Frame> {
    encode_void_response(MC_DEMOTE_DATA_MEMBER_RESP)
}

// ---- Op 38: MCOp38GetClusterName (2106880 / 2106881) ------------------------

pub fn encode_op38_get_cluster_name_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_OP38_GET_CLUSTER_NAME_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_op38_get_cluster_name_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_OP38_GET_CLUSTER_NAME_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_op38_get_cluster_name_response(cluster_name: &str) -> Vec<Frame> {
    encode_string_response(MC_OP38_GET_CLUSTER_NAME_RESP, cluster_name)
}

pub fn decode_op38_get_cluster_name_response(frames: &[Frame]) -> Option<String> {
    let _ = check_initial(frames, MC_OP38_GET_CLUSTER_NAME_RESP, RESP_HDR_LEN)?;
    Cursor::new(frames, 1).read_string()
}

// ---- Op 39: MCUpdateDiagnosticsConfig (2107136 / 2107137) -------------------

pub fn encode_update_diagnostics_config_request(cfg: &McDiagnosticsConfig) -> Vec<Frame> {
    let mut c = req_header(MC_UPDATE_DIAGNOSTICS_CONFIG_REQ, 30);
    c[16] = cfg.enabled as u8;
    c[17] = cfg.include_epoch_time as u8;
    write_f32_le(&mut c, 18, cfg.max_rolled_file_size_mb);
    write_i32_le(&mut c, 22, cfg.max_rolled_file_count);
    write_i32_le(&mut c, 26, cfg.auto_off_duration_minutes);
    let prefix = match &cfg.file_name_prefix {
        Some(p) => string_frame(p),
        None => null_frame(),
    };
    let dir = match &cfg.log_directory {
        Some(d) => string_frame(d),
        None => null_frame(),
    };
    let mut out = vec![
        initial_frame(c),
        prefix,
        string_frame(&cfg.output_type),
        dir,
    ];
    push_kv_list(&mut out, &cfg.properties);
    out
}

pub fn decode_update_diagnostics_config_request(frames: &[Frame]) -> Option<McDiagnosticsConfig> {
    let init = check_initial(frames, MC_UPDATE_DIAGNOSTICS_CONFIG_REQ, 30)?;
    let enabled = try_read_bool(init, 16)?;
    let include_epoch_time = try_read_bool(init, 17)?;
    let max_rolled_file_size_mb = try_read_f32_le(init, 18)?;
    let max_rolled_file_count = try_read_i32_le(init, 22)?;
    let auto_off_duration_minutes = try_read_i32_le(init, 26)?;

    let mut c = Cursor::new(frames, 1);
    let file_name_prefix = c.read_opt_string()?;
    let output_type = c.read_string()?;
    let log_directory = c.read_opt_string()?;
    let properties = c.read_kv_list()?;
    Some(McDiagnosticsConfig {
        enabled,
        include_epoch_time,
        max_rolled_file_size_mb,
        max_rolled_file_count,
        auto_off_duration_minutes,
        file_name_prefix,
        output_type,
        log_directory,
        properties,
    })
}

pub fn encode_update_diagnostics_config_response() -> Vec<Frame> {
    encode_void_response(MC_UPDATE_DIAGNOSTICS_CONFIG_RESP)
}

// ---- Op 40: MCGetDiagnosticsConfig (2107392 / 2107393) ----------------------

pub fn encode_get_diagnostics_config_request() -> Vec<Frame> {
    vec![initial_frame(req_header(
        MC_GET_DIAGNOSTICS_CONFIG_REQ,
        REQ_HDR_LEN,
    ))]
}

pub fn decode_get_diagnostics_config_request(frames: &[Frame]) -> Option<()> {
    let _ = check_initial(frames, MC_GET_DIAGNOSTICS_CONFIG_REQ, REQ_HDR_LEN)?;
    Some(())
}

pub fn encode_get_diagnostics_config_response(resp: &McDiagnosticsConfigResponse) -> Vec<Frame> {
    let mut c = resp_header(MC_GET_DIAGNOSTICS_CONFIG_RESP, 28);
    c[13] = resp.config.enabled as u8;
    c[14] = resp.config.include_epoch_time as u8;
    write_f32_le(&mut c, 15, resp.config.max_rolled_file_size_mb);
    write_i32_le(&mut c, 19, resp.config.max_rolled_file_count);
    write_i32_le(&mut c, 23, resp.config.auto_off_duration_minutes);
    c[27] = resp.is_configured as u8;
    let prefix = match &resp.config.file_name_prefix {
        Some(p) => string_frame(p),
        None => null_frame(),
    };
    let dir = match &resp.config.log_directory {
        Some(d) => string_frame(d),
        None => null_frame(),
    };
    let mut out = vec![
        initial_frame(c),
        prefix,
        string_frame(&resp.config.output_type),
        dir,
    ];
    push_kv_list(&mut out, &resp.config.properties);
    out
}

pub fn decode_get_diagnostics_config_response(
    frames: &[Frame],
) -> Option<McDiagnosticsConfigResponse> {
    let init = check_initial(frames, MC_GET_DIAGNOSTICS_CONFIG_RESP, 28)?;
    let enabled = try_read_bool(init, 13)?;
    let include_epoch_time = try_read_bool(init, 14)?;
    let max_rolled_file_size_mb = try_read_f32_le(init, 15)?;
    let max_rolled_file_count = try_read_i32_le(init, 19)?;
    let auto_off_duration_minutes = try_read_i32_le(init, 23)?;
    let is_configured = try_read_bool(init, 27)?;

    let mut c = Cursor::new(frames, 1);
    let file_name_prefix = c.read_opt_string()?;
    let output_type = c.read_string()?;
    let log_directory = c.read_opt_string()?;
    let properties = c.read_kv_list()?;
    Some(McDiagnosticsConfigResponse {
        config: McDiagnosticsConfig {
            enabled,
            include_epoch_time,
            max_rolled_file_size_mb,
            max_rolled_file_count,
            auto_off_duration_minutes,
            file_name_prefix,
            output_type,
            log_directory,
            properties,
        },
        is_configured,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_or_mismatched_frames_fail_gracefully_without_panicking() {
        assert_eq!(decode_read_metrics_request(&[]), None);
        assert_eq!(decode_get_map_config_request(&[]), None);
        assert_eq!(decode_update_map_config_request(&[]), None);
        assert_eq!(decode_apply_mc_config_request(&[]), None);
        assert_eq!(decode_poll_mc_events_response(&[]), None);
        assert_eq!(decode_get_cp_members_response(&[]), None);
        assert_eq!(decode_update_diagnostics_config_request(&[]), None);
        assert_eq!(decode_get_diagnostics_config_response(&[]), None);
        assert!(is_mc(MC_READ_METRICS_REQ));
        assert!(is_mc(MC_GET_DIAGNOSTICS_CONFIG_RESP));
        assert!(!is_mc(66048));
    }
}
