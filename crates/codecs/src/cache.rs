//! Hazelcast 2.10 `JCache` / `ICache` (`service = 19`, `0x13____`) protocol codecs.

use crate::map::{decode_data_list, decode_entry_list};
use crate::{begin_frame, end_frame};
use protocol::fixed::{try_read_i32_le, try_read_uuid, write_i32_le, write_i64_le, write_uuid};
use protocol::frame::{write_message, Frame, IS_EVENT, UNFRAGMENTED};
use protocol::primitives::{data_frame, decode_string, initial_frame, null_frame, string_frame};

pub const CACHE_ADD_ENTRY_LISTENER_REQ: i32 = 1245440;
pub const CACHE_ADD_ENTRY_LISTENER_RESP: i32 = 1245441;
pub const CACHE_ADD_ENTRY_LISTENER_EVENT: i32 = 1245442;
pub const CACHE_CLEAR_REQ: i32 = 1245696;
pub const CACHE_CLEAR_RESP: i32 = 1245697;
pub const CACHE_REMOVE_ALL_KEYS_REQ: i32 = 1245952;
pub const CACHE_REMOVE_ALL_KEYS_RESP: i32 = 1245953;
pub const CACHE_REMOVE_ALL_REQ: i32 = 1246208;
pub const CACHE_REMOVE_ALL_RESP: i32 = 1246209;
pub const CACHE_CONTAINS_KEY_REQ: i32 = 1246464;
pub const CACHE_CONTAINS_KEY_RESP: i32 = 1246465;
pub const CACHE_CREATE_CONFIG_REQ: i32 = 1246720;
pub const CACHE_CREATE_CONFIG_RESP: i32 = 1246721;
pub const CACHE_DESTROY_REQ: i32 = 1246976;
pub const CACHE_DESTROY_RESP: i32 = 1246977;
pub const CACHE_GET_ALL_REQ: i32 = 1247488;
pub const CACHE_GET_ALL_RESP: i32 = 1247489;
pub const CACHE_GET_AND_REMOVE_REQ: i32 = 1247744;
pub const CACHE_GET_AND_REMOVE_RESP: i32 = 1247745;
pub const CACHE_GET_AND_REPLACE_REQ: i32 = 1248000;
pub const CACHE_GET_AND_REPLACE_RESP: i32 = 1248001;
pub const CACHE_GET_CONFIG_REQ: i32 = 1248256;
pub const CACHE_GET_CONFIG_RESP: i32 = 1248257;
pub const CACHE_GET_REQ: i32 = 1248512;
pub const CACHE_GET_RESP: i32 = 1248513;
pub const CACHE_ITERATE_REQ: i32 = 1248768;
pub const CACHE_ITERATE_RESP: i32 = 1248769;
pub const CACHE_LISTENER_REGISTRATION_REQ: i32 = 1249024;
pub const CACHE_LISTENER_REGISTRATION_RESP: i32 = 1249025;
pub const CACHE_PUT_IF_ABSENT_REQ: i32 = 1249792;
pub const CACHE_PUT_IF_ABSENT_RESP: i32 = 1249793;
pub const CACHE_PUT_REQ: i32 = 1250048;
pub const CACHE_PUT_RESP: i32 = 1250049;
pub const CACHE_REMOVE_ENTRY_LISTENER_REQ: i32 = 1250304;
pub const CACHE_REMOVE_ENTRY_LISTENER_RESP: i32 = 1250305;
pub const CACHE_REMOVE_INVALIDATION_LISTENER_REQ: i32 = 1250560;
pub const CACHE_REMOVE_INVALIDATION_LISTENER_RESP: i32 = 1250561;
pub const CACHE_REMOVE_REQ: i32 = 1250816;
pub const CACHE_REMOVE_RESP: i32 = 1250817;
pub const CACHE_REPLACE_REQ: i32 = 1251072;
pub const CACHE_REPLACE_RESP: i32 = 1251073;
pub const CACHE_SIZE_REQ: i32 = 1251328;
pub const CACHE_SIZE_RESP: i32 = 1251329;
pub const CACHE_PUT_ALL_REQ: i32 = 1252096;
pub const CACHE_PUT_ALL_RESP: i32 = 1252097;
pub const CACHE_ITERATE_ENTRIES_REQ: i32 = 1252352;
pub const CACHE_ITERATE_ENTRIES_RESP: i32 = 1252353;
pub const CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_REQ: i32 = 1252608;
pub const CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_RESP: i32 = 1252609;
pub const CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_EVENT: i32 = 1252610;
pub const CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA_REQ: i32 = 1252864;
pub const CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA_RESP: i32 = 1252865;
pub const CACHE_SET_EXPIRY_POLICY_REQ: i32 = 1253632;
pub const CACHE_SET_EXPIRY_POLICY_RESP: i32 = 1253633;

// CacheEventType constants (JCache / Hazelcast CacheEventData)
pub const CACHE_EVENT_CREATED: i32 = 1;
pub const CACHE_EVENT_UPDATED: i32 = 2;
pub const CACHE_EVENT_REMOVED: i32 = 3;
pub const CACHE_EVENT_EXPIRED: i32 = 4;

fn opt_data(frame: Option<&Frame>) -> Option<Vec<u8>> {
    let f = frame?;
    if f.is_null() {
        None
    } else {
        Some(f.content.clone())
    }
}

fn opt_string(frame: Option<&Frame>) -> Option<Option<String>> {
    let f = frame?;
    if f.is_null() {
        Some(None)
    } else {
        Some(Some(decode_string(f).ok()?))
    }
}

fn push_nullable_data(frames: &mut Vec<Frame>, v: Option<&[u8]>) {
    match v {
        Some(b) => frames.push(data_frame(b)),
        None => frames.push(null_frame()),
    }
}

fn push_nullable_string(frames: &mut Vec<Frame>, v: Option<&str>) {
    match v {
        Some(s) => frames.push(string_frame(s)),
        None => frames.push(null_frame()),
    }
}

// ---- Existing core ops (fixed frame sizes + optional expiryPolicy) ----------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CachePutRequest {
    pub name: String,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub get: bool,
    pub completion_id: i32,
    pub expiry_policy: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheGetRequest {
    pub name: String,
    pub key: Vec<u8>,
    pub expiry_policy: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheRemoveRequest {
    pub name: String,
    pub key: Vec<u8>,
    pub current_value: Option<Vec<u8>>,
    pub completion_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheGetAllRequest {
    pub name: String,
    pub keys: Vec<Vec<u8>>,
    pub expiry_policy: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheGetAndReplaceRequest {
    pub name: String,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub expiry_policy: Option<Vec<u8>>,
    pub completion_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CachePutIfAbsentRequest {
    pub name: String,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub expiry_policy: Option<Vec<u8>>,
    pub completion_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheReplaceRequest {
    pub name: String,
    pub key: Vec<u8>,
    pub old_value: Option<Vec<u8>>,
    pub new_value: Vec<u8>,
    pub expiry_policy: Option<Vec<u8>>,
    pub completion_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CachePutAllRequest {
    pub name: String,
    pub entries: Vec<(Vec<u8>, Vec<u8>)>,
    pub expiry_policy: Option<Vec<u8>>,
    pub completion_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheListenerRegRequest {
    pub name: String,
    pub should_register: bool,
    pub uuid: Option<(i64, i64)>,
    pub listener_config: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheIterateRequest {
    pub name: String,
    pub pointers: Vec<(i32, i32)>,
    pub batch: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NearCacheMetadataRequest {
    pub uuid: Option<(i64, i64)>,
    pub names: Vec<String>,
}

pub type RawFrameBlock = Vec<(u16, Vec<u8>)>;

pub fn decode_cache_put(frames: &[Frame]) -> Option<(String, Vec<u8>, Vec<u8>, bool)> {
    let req = decode_cache_put_with_expiry(frames)?;
    Some((req.name, req.key, req.value, req.get))
}

pub fn decode_cache_put_with_expiry(frames: &[Frame]) -> Option<CachePutRequest> {
    let c = &frames.first()?.content;
    let get = *c.get(16)? == 1;
    let completion_id = try_read_i32_le(c, 17)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let value = frames.get(3)?.content.clone();
    let expiry_policy = opt_data(frames.get(4));
    Some(CachePutRequest {
        name,
        key,
        value,
        get,
        completion_id,
        expiry_policy,
    })
}

pub fn encode_cache_put_request(
    name: &str,
    key: &[u8],
    value: &[u8],
    expiry_policy: Option<&[u8]>,
    get: bool,
    completion_id: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 21];
    write_i32_le(&mut c, 0, CACHE_PUT_REQ);
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(get);
    write_i32_le(&mut c, 17, completion_id);
    let mut out = vec![
        initial_frame(c),
        string_frame(name),
        data_frame(key),
        data_frame(value),
    ];
    push_nullable_data(&mut out, expiry_policy);
    out
}

pub fn decode_cache_get(frames: &[Frame]) -> Option<(String, Vec<u8>)> {
    let req = decode_cache_get_with_expiry(frames)?;
    Some((req.name, req.key))
}

pub fn decode_cache_get_with_expiry(frames: &[Frame]) -> Option<CacheGetRequest> {
    if frames.first()?.content.len() < 16 {
        return None;
    }
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let expiry_policy = opt_data(frames.get(3));
    Some(CacheGetRequest {
        name,
        key,
        expiry_policy,
    })
}

pub fn encode_cache_get_request(
    name: &str,
    key: &[u8],
    expiry_policy: Option<&[u8]>,
) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, CACHE_GET_REQ);
    write_i32_le(&mut c, 12, -1);
    let mut out = vec![initial_frame(c), string_frame(name), data_frame(key)];
    push_nullable_data(&mut out, expiry_policy);
    out
}

pub fn encode_cache_put_response(old: Option<&[u8]>) -> Vec<Frame> {
    encode_nullable_data_response(CACHE_PUT_RESP, old)
}

pub fn encode_cache_get_response(val: Option<&[u8]>) -> Vec<Frame> {
    encode_nullable_data_response(CACHE_GET_RESP, val)
}

pub fn decode_cache_remove(frames: &[Frame]) -> Option<(String, Vec<u8>, Option<Vec<u8>>)> {
    let req = decode_cache_remove_full(frames)?;
    Some((req.name, req.key, req.current_value))
}

pub fn decode_cache_remove_full(frames: &[Frame]) -> Option<CacheRemoveRequest> {
    let c = &frames.first()?.content;
    let completion_id = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let current_value = opt_data(frames.get(3));
    Some(CacheRemoveRequest {
        name,
        key,
        current_value,
        completion_id,
    })
}

pub fn encode_cache_remove_request(
    name: &str,
    key: &[u8],
    current_value: Option<&[u8]>,
    completion_id: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, CACHE_REMOVE_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, completion_id);
    let mut out = vec![initial_frame(c), string_frame(name), data_frame(key)];
    push_nullable_data(&mut out, current_value);
    out
}

pub fn encode_cache_remove_response(removed: bool) -> Vec<Frame> {
    encode_bool_response(CACHE_REMOVE_RESP, removed)
}

// ---- Generic response helpers -----------------------------------------------

pub fn encode_empty_response(msg_type: i32) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, msg_type);
    vec![initial_frame(c)]
}

pub fn encode_bool_response(msg_type: i32, val: bool) -> Vec<Frame> {
    let mut c = vec![0u8; 14];
    write_i32_le(&mut c, 0, msg_type);
    c[13] = u8::from(val);
    vec![initial_frame(c)]
}

pub fn encode_int_response(msg_type: i32, val: i32) -> Vec<Frame> {
    let mut c = vec![0u8; 17];
    write_i32_le(&mut c, 0, msg_type);
    write_i32_le(&mut c, 13, val);
    vec![initial_frame(c)]
}

pub fn encode_uuid_response(msg_type: i32, uuid: Option<(i64, i64)>) -> Vec<Frame> {
    let mut c = vec![0u8; 30];
    write_i32_le(&mut c, 0, msg_type);
    write_uuid(&mut c, 13, uuid);
    vec![initial_frame(c)]
}

pub fn encode_nullable_data_response(msg_type: i32, val: Option<&[u8]>) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, msg_type);
    let mut out = vec![initial_frame(c)];
    push_nullable_data(&mut out, val);
    out
}

// ---- Additional JCache / ICache request/response codecs ---------------------

pub fn decode_add_entry_listener(frames: &[Frame]) -> Option<(String, bool)> {
    let c = &frames.first()?.content;
    let local_only = *c.get(16)? != 0;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, local_only))
}

pub fn encode_add_entry_listener_request(name: &str, local_only: bool) -> Vec<Frame> {
    let mut c = vec![0u8; 17];
    write_i32_le(&mut c, 0, CACHE_ADD_ENTRY_LISTENER_REQ);
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(local_only);
    vec![initial_frame(c), string_frame(name)]
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheEventData {
    pub event_type: i32,
    pub is_old_value_available: bool,
    pub name: String,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub old_value: Option<Vec<u8>>,
}

pub fn encode_cache_entry_event_frames(
    corr: i64,
    outer_type: i32,
    completion_id: i32,
    events: &[CacheEventData],
) -> Vec<Frame> {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, CACHE_ADD_ENTRY_LISTENER_EVENT);
    write_i64_le(&mut c, 4, corr);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, outer_type);
    write_i32_le(&mut c, 20, completion_id);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED | IS_EVENT,
            content: c,
        },
        begin_frame(),
    ];
    for ev in events {
        frames.push(begin_frame());
        let mut h = vec![0u8; 5];
        write_i32_le(&mut h, 0, ev.event_type);
        h[4] = u8::from(ev.is_old_value_available);
        frames.push(Frame {
            flags: 0,
            content: h,
        });
        frames.push(string_frame(&ev.name));
        frames.push(data_frame(&ev.key));
        push_nullable_data(&mut frames, ev.value.as_deref());
        push_nullable_data(&mut frames, ev.old_value.as_deref());
        frames.push(end_frame());
    }
    frames.push(end_frame());
    frames
}

pub fn encode_cache_entry_event(
    corr: i64,
    outer_type: i32,
    completion_id: i32,
    events: &[CacheEventData],
) -> Vec<u8> {
    write_message(&encode_cache_entry_event_frames(
        corr,
        outer_type,
        completion_id,
        events,
    ))
}

pub fn decode_cache_entry_event(frames: &[Frame]) -> Option<(i32, i32, Vec<CacheEventData>)> {
    let c = &frames.first()?.content;
    let outer_type = try_read_i32_le(c, 16)?;
    let completion_id = try_read_i32_le(c, 20)?;
    if !frames.get(1)?.is_begin() {
        return None;
    }
    let mut i = 2;
    let mut events = Vec::new();
    while i < frames.len() && !frames[i].is_end() {
        if !frames[i].is_begin() {
            return None;
        }
        let h = &frames.get(i + 1)?.content;
        let event_type = try_read_i32_le(h, 0)?;
        let is_old_value_available = *h.get(4)? != 0;
        let name = decode_string(frames.get(i + 2)?).ok()?;
        let key = frames.get(i + 3)?.content.clone();
        let value = opt_data(frames.get(i + 4));
        let old_value = opt_data(frames.get(i + 5));
        if !frames.get(i + 6)?.is_end() {
            return None;
        }
        events.push(CacheEventData {
            event_type,
            is_old_value_available,
            name,
            key,
            value,
            old_value,
        });
        i += 7;
    }
    if !frames.get(i)?.is_end() {
        return None;
    }
    Some((outer_type, completion_id, events))
}

pub fn decode_name_only(frames: &[Frame]) -> Option<String> {
    if frames.first()?.content.len() < 16 {
        return None;
    }
    decode_string(frames.get(1)?).ok()
}

pub fn encode_name_only_request(msg_type: i32, name: &str) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, msg_type);
    write_i32_le(&mut c, 12, -1);
    vec![initial_frame(c), string_frame(name)]
}

pub fn decode_remove_all_keys(frames: &[Frame]) -> Option<(String, Vec<Vec<u8>>, i32)> {
    let c = &frames.first()?.content;
    let completion_id = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let keys = decode_data_list(frames, 2)?;
    Some((name, keys, completion_id))
}

pub fn encode_remove_all_keys_request(
    name: &str,
    keys: &[Vec<u8>],
    completion_id: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, CACHE_REMOVE_ALL_KEYS_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, completion_id);
    let mut out = vec![initial_frame(c), string_frame(name), begin_frame()];
    for k in keys {
        out.push(data_frame(k));
    }
    out.push(end_frame());
    out
}

pub fn decode_remove_all(frames: &[Frame]) -> Option<(String, i32)> {
    let c = &frames.first()?.content;
    let completion_id = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, completion_id))
}

pub fn encode_remove_all_request(name: &str, completion_id: i32) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, CACHE_REMOVE_ALL_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, completion_id);
    vec![initial_frame(c), string_frame(name)]
}

pub fn decode_contains_key(frames: &[Frame]) -> Option<(String, Vec<u8>)> {
    if frames.first()?.content.len() < 16 {
        return None;
    }
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    Some((name, key))
}

pub fn encode_contains_key_request(name: &str, key: &[u8]) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, CACHE_CONTAINS_KEY_REQ);
    write_i32_le(&mut c, 12, -1);
    vec![initial_frame(c), string_frame(name), data_frame(key)]
}

pub fn decode_get_all(frames: &[Frame]) -> Option<CacheGetAllRequest> {
    if frames.first()?.content.len() < 16 {
        return None;
    }
    let name = decode_string(frames.get(1)?).ok()?;
    let keys = decode_data_list(frames, 2)?;
    let expiry_idx = 4usize.checked_add(keys.len())?;
    let expiry_policy = opt_data(frames.get(expiry_idx));
    Some(CacheGetAllRequest {
        name,
        keys,
        expiry_policy,
    })
}

pub fn encode_get_all_request(
    name: &str,
    keys: &[Vec<u8>],
    expiry_policy: Option<&[u8]>,
) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, CACHE_GET_ALL_REQ);
    write_i32_le(&mut c, 12, -1);
    let mut out = vec![initial_frame(c), string_frame(name), begin_frame()];
    for k in keys {
        out.push(data_frame(k));
    }
    out.push(end_frame());
    push_nullable_data(&mut out, expiry_policy);
    out
}

pub fn decode_get_and_remove(frames: &[Frame]) -> Option<(String, Vec<u8>, i32)> {
    let c = &frames.first()?.content;
    let completion_id = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    Some((name, key, completion_id))
}

pub fn encode_get_and_remove_request(name: &str, key: &[u8], completion_id: i32) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, CACHE_GET_AND_REMOVE_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, completion_id);
    vec![initial_frame(c), string_frame(name), data_frame(key)]
}

pub fn decode_get_and_replace(frames: &[Frame]) -> Option<CacheGetAndReplaceRequest> {
    let c = &frames.first()?.content;
    let completion_id = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let value = frames.get(3)?.content.clone();
    let expiry_policy = opt_data(frames.get(4));
    Some(CacheGetAndReplaceRequest {
        name,
        key,
        value,
        expiry_policy,
        completion_id,
    })
}

pub fn encode_get_and_replace_request(
    name: &str,
    key: &[u8],
    value: &[u8],
    expiry_policy: Option<&[u8]>,
    completion_id: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, CACHE_GET_AND_REPLACE_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, completion_id);
    let mut out = vec![
        initial_frame(c),
        string_frame(name),
        data_frame(key),
        data_frame(value),
    ];
    push_nullable_data(&mut out, expiry_policy);
    out
}

pub fn decode_get_config(frames: &[Frame]) -> Option<(String, String)> {
    if frames.first()?.content.len() < 16 {
        return None;
    }
    let name = decode_string(frames.get(1)?).ok()?;
    let simple_name = decode_string(frames.get(2)?).ok()?;
    Some((name, simple_name))
}

pub fn encode_get_config_request(name: &str, simple_name: &str) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, CACHE_GET_CONFIG_REQ);
    write_i32_le(&mut c, 12, -1);
    vec![
        initial_frame(c),
        string_frame(name),
        string_frame(simple_name),
    ]
}

pub fn decode_put_if_absent(frames: &[Frame]) -> Option<CachePutIfAbsentRequest> {
    let c = &frames.first()?.content;
    let completion_id = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let value = frames.get(3)?.content.clone();
    let expiry_policy = opt_data(frames.get(4));
    Some(CachePutIfAbsentRequest {
        name,
        key,
        value,
        expiry_policy,
        completion_id,
    })
}

pub fn encode_put_if_absent_request(
    name: &str,
    key: &[u8],
    value: &[u8],
    expiry_policy: Option<&[u8]>,
    completion_id: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, CACHE_PUT_IF_ABSENT_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, completion_id);
    let mut out = vec![
        initial_frame(c),
        string_frame(name),
        data_frame(key),
        data_frame(value),
    ];
    push_nullable_data(&mut out, expiry_policy);
    out
}

pub fn decode_replace(frames: &[Frame]) -> Option<CacheReplaceRequest> {
    let c = &frames.first()?.content;
    let completion_id = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let old_value = opt_data(frames.get(3));
    let new_value = frames.get(4)?.content.clone();
    let expiry_policy = opt_data(frames.get(5));
    Some(CacheReplaceRequest {
        name,
        key,
        old_value,
        new_value,
        expiry_policy,
        completion_id,
    })
}

pub fn encode_replace_request(
    name: &str,
    key: &[u8],
    old_value: Option<&[u8]>,
    new_value: &[u8],
    expiry_policy: Option<&[u8]>,
    completion_id: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, CACHE_REPLACE_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, completion_id);
    let mut out = vec![initial_frame(c), string_frame(name), data_frame(key)];
    push_nullable_data(&mut out, old_value);
    out.push(data_frame(new_value));
    push_nullable_data(&mut out, expiry_policy);
    out
}

pub fn decode_put_all(frames: &[Frame]) -> Option<CachePutAllRequest> {
    let c = &frames.first()?.content;
    let completion_id = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let entries = decode_entry_list(frames, 2)?;
    let expiry_idx = 4usize.checked_add(entries.len().checked_mul(2)?)?;
    let expiry_policy = opt_data(frames.get(expiry_idx));
    Some(CachePutAllRequest {
        name,
        entries,
        expiry_policy,
        completion_id,
    })
}

pub fn encode_put_all_request(
    name: &str,
    entries: &[(Vec<u8>, Vec<u8>)],
    expiry_policy: Option<&[u8]>,
    completion_id: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, CACHE_PUT_ALL_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, completion_id);
    let mut out = vec![initial_frame(c), string_frame(name), begin_frame()];
    for (k, v) in entries {
        out.push(data_frame(k));
        out.push(data_frame(v));
    }
    out.push(end_frame());
    push_nullable_data(&mut out, expiry_policy);
    out
}

pub fn decode_remove_listener(frames: &[Frame]) -> Option<(String, Option<(i64, i64)>)> {
    let c = &frames.first()?.content;
    let uuid = try_read_uuid(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, uuid))
}

pub fn encode_remove_listener_request(
    msg_type: i32,
    name: &str,
    uuid: Option<(i64, i64)>,
) -> Vec<Frame> {
    let mut c = vec![0u8; 33];
    write_i32_le(&mut c, 0, msg_type);
    write_i32_le(&mut c, 12, -1);
    write_uuid(&mut c, 16, uuid);
    vec![initial_frame(c), string_frame(name)]
}

pub fn decode_listener_registration(frames: &[Frame]) -> Option<CacheListenerRegRequest> {
    let c = &frames.first()?.content;
    let should_register = *c.get(16)? != 0;
    let uuid = try_read_uuid(c, 17)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let listener_config = opt_data(frames.get(2));
    Some(CacheListenerRegRequest {
        name,
        should_register,
        uuid,
        listener_config,
    })
}

pub fn encode_listener_registration_request(
    name: &str,
    should_register: bool,
    uuid: Option<(i64, i64)>,
    listener_config: Option<&[u8]>,
) -> Vec<Frame> {
    let mut c = vec![0u8; 34];
    write_i32_le(&mut c, 0, CACHE_LISTENER_REGISTRATION_REQ);
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(should_register);
    write_uuid(&mut c, 17, uuid);
    let mut out = vec![initial_frame(c), string_frame(name)];
    push_nullable_data(&mut out, listener_config);
    out
}

fn decode_iteration_pointers(frame: &Frame) -> Option<Vec<(i32, i32)>> {
    if frame.is_null() {
        return Some(Vec::new());
    }
    if !frame.content.len().is_multiple_of(8) {
        return None;
    }
    let mut out = Vec::with_capacity(frame.content.len() / 8);
    for chunk in frame.content.chunks_exact(8) {
        let k = i32::from_le_bytes(chunk[0..4].try_into().ok()?);
        let v = i32::from_le_bytes(chunk[4..8].try_into().ok()?);
        out.push((k, v));
    }
    Some(out)
}

fn encode_iteration_pointers(ptrs: &[(i32, i32)]) -> Frame {
    let mut bytes = Vec::with_capacity(ptrs.len() * 8);
    for &(k, v) in ptrs {
        bytes.extend_from_slice(&k.to_le_bytes());
        bytes.extend_from_slice(&v.to_le_bytes());
    }
    Frame {
        flags: 0,
        content: bytes,
    }
}

pub fn decode_iterate_request(frames: &[Frame]) -> Option<CacheIterateRequest> {
    let c = &frames.first()?.content;
    let batch = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let pointers = decode_iteration_pointers(frames.get(2)?)?;
    Some(CacheIterateRequest {
        name,
        pointers,
        batch,
    })
}

pub fn encode_iterate_request(
    msg_type: i32,
    name: &str,
    ptrs: &[(i32, i32)],
    batch: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, msg_type);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, batch);
    vec![
        initial_frame(c),
        string_frame(name),
        encode_iteration_pointers(ptrs),
    ]
}

pub fn encode_iterate_keys_response(ptrs: &[(i32, i32)], keys: &[Vec<u8>]) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, CACHE_ITERATE_RESP);
    let mut out = vec![
        initial_frame(c),
        encode_iteration_pointers(ptrs),
        begin_frame(),
    ];
    for k in keys {
        out.push(data_frame(k));
    }
    out.push(end_frame());
    out
}

pub fn encode_iterate_entries_response(
    ptrs: &[(i32, i32)],
    entries: &[(Vec<u8>, Vec<u8>)],
) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, CACHE_ITERATE_ENTRIES_RESP);
    let mut out = vec![
        initial_frame(c),
        encode_iteration_pointers(ptrs),
        begin_frame(),
    ];
    for (k, v) in entries {
        out.push(data_frame(k));
        out.push(data_frame(v));
    }
    out.push(end_frame());
    out
}

pub fn decode_add_near_cache_invalidation_listener(frames: &[Frame]) -> Option<(String, bool)> {
    let c = &frames.first()?.content;
    let local_only = *c.get(16)? != 0;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, local_only))
}

pub fn encode_add_near_cache_invalidation_listener_request(
    name: &str,
    local_only: bool,
) -> Vec<Frame> {
    let mut c = vec![0u8; 17];
    write_i32_le(&mut c, 0, CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_REQ);
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(local_only);
    vec![initial_frame(c), string_frame(name)]
}

pub fn encode_near_cache_invalidation_event_frames(
    corr: i64,
    source_uuid: Option<(i64, i64)>,
    partition_uuid: Option<(i64, i64)>,
    sequence: i64,
    name: &str,
    key: Option<&[u8]>,
) -> Vec<Frame> {
    let mut c = vec![0u8; 58];
    write_i32_le(&mut c, 0, CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_EVENT);
    write_i64_le(&mut c, 4, corr);
    write_i32_le(&mut c, 12, -1);
    write_uuid(&mut c, 16, source_uuid);
    write_uuid(&mut c, 33, partition_uuid);
    write_i64_le(&mut c, 50, sequence);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED | IS_EVENT,
            content: c,
        },
        string_frame(name),
    ];
    push_nullable_data(&mut frames, key);
    frames
}

pub fn encode_near_cache_invalidation_event(
    corr: i64,
    source_uuid: (i64, i64),
    partition_uuid: (i64, i64),
    sequence: i64,
    name: &str,
    key: &[u8],
) -> Vec<u8> {
    write_message(&encode_near_cache_invalidation_event_frames(
        corr,
        Some(source_uuid),
        Some(partition_uuid),
        sequence,
        name,
        Some(key),
    ))
}

pub fn decode_fetch_near_cache_metadata(frames: &[Frame]) -> Option<NearCacheMetadataRequest> {
    let c = &frames.first()?.content;
    let uuid = try_read_uuid(c, 16)?;
    if !frames.get(1)?.is_begin() {
        return None;
    }
    let mut names = Vec::new();
    let mut i = 2;
    while i < frames.len() && !frames[i].is_end() {
        names.push(decode_string(&frames[i]).ok()?);
        i += 1;
    }
    if !frames.get(i)?.is_end() {
        return None;
    }
    Some(NearCacheMetadataRequest { uuid, names })
}

pub fn encode_fetch_near_cache_metadata_request(
    uuid: Option<(i64, i64)>,
    names: &[String],
) -> Vec<Frame> {
    let mut c = vec![0u8; 33];
    write_i32_le(&mut c, 0, CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA_REQ);
    write_i32_le(&mut c, 12, -1);
    write_uuid(&mut c, 16, uuid);
    let mut out = vec![initial_frame(c), begin_frame()];
    for n in names {
        out.push(string_frame(n));
    }
    out.push(end_frame());
    out
}

pub type NamePartitionSeqs = Vec<(String, Vec<(i32, i64)>)>;
pub type PartitionUuidEntry = (i32, Option<(i64, i64)>);

pub fn encode_fetch_near_cache_metadata_response(
    name_partition_sequences: &[(String, Vec<(i32, i64)>)],
    partition_uuids: &[PartitionUuidEntry],
) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA_RESP);
    let mut out = vec![initial_frame(c), begin_frame()];
    for (name, seqs) in name_partition_sequences {
        out.push(string_frame(name));
        let mut seq_bytes = Vec::with_capacity(seqs.len() * 12);
        for &(pid, seq) in seqs {
            seq_bytes.extend_from_slice(&pid.to_le_bytes());
            seq_bytes.extend_from_slice(&seq.to_le_bytes());
        }
        out.push(Frame {
            flags: 0,
            content: seq_bytes,
        });
    }
    out.push(end_frame());
    let mut pu_bytes = Vec::with_capacity(partition_uuids.len() * 21);
    for &(pid, uuid) in partition_uuids {
        let mut entry = [0u8; 21];
        write_i32_le(&mut entry, 0, pid);
        write_uuid(&mut entry, 4, uuid);
        pu_bytes.extend_from_slice(&entry);
    }
    out.push(Frame {
        flags: 0,
        content: pu_bytes,
    });
    out
}

pub fn decode_set_expiry_policy(frames: &[Frame]) -> Option<(String, Vec<Vec<u8>>, Vec<u8>)> {
    if frames.first()?.content.len() < 16 {
        return None;
    }
    let name = decode_string(frames.get(1)?).ok()?;
    let keys = decode_data_list(frames, 2)?;
    let policy_idx = 4usize.checked_add(keys.len())?;
    let policy = frames.get(policy_idx)?.content.clone();
    Some((name, keys, policy))
}

pub fn encode_set_expiry_policy_request(
    name: &str,
    keys: &[Vec<u8>],
    expiry_policy: &[u8],
) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, CACHE_SET_EXPIRY_POLICY_REQ);
    write_i32_le(&mut c, 12, -1);
    let mut out = vec![initial_frame(c), string_frame(name), begin_frame()];
    for k in keys {
        out.push(data_frame(k));
    }
    out.push(end_frame());
    out.push(data_frame(expiry_policy));
    out
}

// ---- CacheConfigHolder (CreateConfig / GetConfig) ---------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheEvictionConfigHolder {
    pub size: i32,
    pub max_size_policy: String,
    pub eviction_policy: String,
    pub comparator_class_name: Option<String>,
    pub comparator: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheWanReplicationRef {
    pub republishing_enabled: bool,
    pub name: String,
    pub merge_policy_class_name: String,
    pub filters: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheHotRestartConfig {
    pub enabled: bool,
    pub fsync: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheEventJournalConfig {
    pub enabled: bool,
    pub capacity: i32,
    pub time_to_live_seconds: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheMergePolicyConfig {
    pub batch_size: i32,
    pub policy: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheConfigHolder {
    pub backup_count: i32,
    pub async_backup_count: i32,
    pub statistics_enabled: bool,
    pub management_enabled: bool,
    pub read_through: bool,
    pub write_through: bool,
    pub store_by_value: bool,
    pub disable_per_entry_invalidation_events: bool,
    pub name: String,
    pub manager_prefix: Option<String>,
    pub complete_name: Option<String>,
    pub in_memory_format: Option<String>,
    pub eviction_config: Option<CacheEvictionConfigHolder>,
    pub wan_replication_ref: Option<CacheWanReplicationRef>,
    pub key_type: Option<String>,
    pub value_type: Option<String>,
    pub cache_loader_factory: Option<Vec<u8>>,
    pub cache_writer_factory: Option<Vec<u8>>,
    pub expiry_policy_factory: Option<Vec<u8>>,
    pub hot_restart_config: Option<CacheHotRestartConfig>,
    pub event_journal_config: Option<CacheEventJournalConfig>,
    pub split_brain_protection_name: Option<String>,
    pub listener_configurations: Option<Vec<Vec<u8>>>,
    pub merge_policy_config: Option<CacheMergePolicyConfig>,
    /// Raw inner frames of `NearCacheConfigHolder` (between its BEGIN/END, inclusive)
    /// when present, so arbitrary NearCacheConfigHolder variants roundtrip cleanly.
    pub near_cache_config_frames: Option<Vec<(u16, Vec<u8>)>>,
    pub merkle_tree_config: Option<(bool, i32, bool)>,
    pub data_persistence_config: Option<(bool, bool)>,
    pub user_code_namespace: Option<String>,
}

impl CacheConfigHolder {
    pub fn default_for(name: &str, simple_name: &str) -> Self {
        Self {
            backup_count: 1,
            async_backup_count: 0,
            statistics_enabled: false,
            management_enabled: false,
            read_through: false,
            write_through: false,
            store_by_value: true,
            disable_per_entry_invalidation_events: false,
            name: name.to_string(),
            manager_prefix: Some(String::new()),
            complete_name: Some(simple_name.to_string()),
            in_memory_format: Some("BINARY".to_string()),
            eviction_config: None,
            wan_replication_ref: None,
            key_type: None,
            value_type: None,
            cache_loader_factory: None,
            cache_writer_factory: None,
            expiry_policy_factory: None,
            hot_restart_config: None,
            event_journal_config: None,
            split_brain_protection_name: None,
            listener_configurations: None,
            merge_policy_config: None,
            near_cache_config_frames: None,
            merkle_tree_config: None,
            data_persistence_config: None,
            user_code_namespace: None,
        }
    }
}

fn capture_nested_block(frames: &[Frame], idx: &mut usize) -> Option<Option<RawFrameBlock>> {
    let first = frames.get(*idx)?;
    if first.is_null() {
        *idx += 1;
        return Some(None);
    }
    if !first.is_begin() {
        return None;
    }
    let mut depth = 0i32;
    let mut block = Vec::new();
    while *idx < frames.len() {
        let f = &frames[*idx];
        block.push((f.flags, f.content.clone()));
        if f.is_begin() {
            depth += 1;
        } else if f.is_end() {
            depth -= 1;
            if depth == 0 {
                *idx += 1;
                return Some(Some(block));
            }
        }
        *idx += 1;
    }
    None
}

pub fn decode_cache_config_holder(
    frames: &[Frame],
    start: usize,
) -> Option<(CacheConfigHolder, usize)> {
    let mut idx = start;
    if !frames.get(idx)?.is_begin() {
        return None;
    }
    idx += 1;
    let hdr = &frames.get(idx)?.content;
    if hdr.len() < 14 {
        return None;
    }
    let backup_count = try_read_i32_le(hdr, 0)?;
    let async_backup_count = try_read_i32_le(hdr, 4)?;
    let statistics_enabled = hdr[8] != 0;
    let management_enabled = hdr[9] != 0;
    let read_through = hdr[10] != 0;
    let write_through = hdr[11] != 0;
    let store_by_value = hdr[12] != 0;
    let disable_per_entry_invalidation_events = hdr[13] != 0;
    idx += 1;

    let name = decode_string(frames.get(idx)?).ok()?;
    idx += 1;
    let manager_prefix = opt_string(frames.get(idx))?;
    idx += 1;
    let complete_name = opt_string(frames.get(idx))?;
    idx += 1;
    let in_memory_format = opt_string(frames.get(idx))?;
    idx += 1;

    let eviction_config = if frames.get(idx)?.is_null() {
        idx += 1;
        None
    } else {
        if !frames.get(idx)?.is_begin() {
            return None;
        }
        idx += 1;
        let eh = &frames.get(idx)?.content;
        let size = try_read_i32_le(eh, 0)?;
        idx += 1;
        let max_size_policy = decode_string(frames.get(idx)?).ok()?;
        idx += 1;
        let eviction_policy = decode_string(frames.get(idx)?).ok()?;
        idx += 1;
        let comparator_class_name = opt_string(frames.get(idx))?;
        idx += 1;
        let comparator = opt_data(frames.get(idx));
        idx += 1;
        if !frames.get(idx)?.is_end() {
            return None;
        }
        idx += 1;
        Some(CacheEvictionConfigHolder {
            size,
            max_size_policy,
            eviction_policy,
            comparator_class_name,
            comparator,
        })
    };

    let wan_replication_ref = if frames.get(idx)?.is_null() {
        idx += 1;
        None
    } else {
        if !frames.get(idx)?.is_begin() {
            return None;
        }
        idx += 1;
        let republishing_enabled = *frames.get(idx)?.content.first()? != 0;
        idx += 1;
        let wname = decode_string(frames.get(idx)?).ok()?;
        idx += 1;
        let merge_policy_class_name = decode_string(frames.get(idx)?).ok()?;
        idx += 1;
        let filters = if frames.get(idx)?.is_null() {
            idx += 1;
            None
        } else {
            if !frames.get(idx)?.is_begin() {
                return None;
            }
            idx += 1;
            let mut list = Vec::new();
            while idx < frames.len() && !frames[idx].is_end() {
                list.push(decode_string(&frames[idx]).ok()?);
                idx += 1;
            }
            if !frames.get(idx)?.is_end() {
                return None;
            }
            idx += 1;
            Some(list)
        };
        if !frames.get(idx)?.is_end() {
            return None;
        }
        idx += 1;
        Some(CacheWanReplicationRef {
            republishing_enabled,
            name: wname,
            merge_policy_class_name,
            filters,
        })
    };

    let key_type = opt_string(frames.get(idx))?;
    idx += 1;
    let value_type = opt_string(frames.get(idx))?;
    idx += 1;
    let cache_loader_factory = opt_data(frames.get(idx));
    idx += 1;
    let cache_writer_factory = opt_data(frames.get(idx));
    idx += 1;
    let expiry_policy_factory = opt_data(frames.get(idx));
    idx += 1;

    let hot_restart_config = if frames.get(idx)?.is_null() {
        idx += 1;
        None
    } else {
        if !frames.get(idx)?.is_begin() {
            return None;
        }
        idx += 1;
        let hc = &frames.get(idx)?.content;
        let enabled = *hc.first()? != 0;
        let fsync = *hc.get(1)? != 0;
        idx += 1;
        if !frames.get(idx)?.is_end() {
            return None;
        }
        idx += 1;
        Some(CacheHotRestartConfig { enabled, fsync })
    };

    let event_journal_config = if frames.get(idx)?.is_null() {
        idx += 1;
        None
    } else {
        if !frames.get(idx)?.is_begin() {
            return None;
        }
        idx += 1;
        let ec = &frames.get(idx)?.content;
        let enabled = *ec.first()? != 0;
        let capacity = try_read_i32_le(ec, 1)?;
        let time_to_live_seconds = try_read_i32_le(ec, 5)?;
        idx += 1;
        if !frames.get(idx)?.is_end() {
            return None;
        }
        idx += 1;
        Some(CacheEventJournalConfig {
            enabled,
            capacity,
            time_to_live_seconds,
        })
    };

    let split_brain_protection_name = opt_string(frames.get(idx))?;
    idx += 1;

    let listener_configurations = if frames.get(idx)?.is_null() {
        idx += 1;
        None
    } else {
        let list = decode_data_list(frames, idx)?;
        idx += 2 + list.len();
        Some(list)
    };

    let merge_policy_config = if frames.get(idx)?.is_null() {
        idx += 1;
        None
    } else {
        if !frames.get(idx)?.is_begin() {
            return None;
        }
        idx += 1;
        let batch_size = try_read_i32_le(&frames.get(idx)?.content, 0)?;
        idx += 1;
        let policy = decode_string(frames.get(idx)?).ok()?;
        idx += 1;
        if !frames.get(idx)?.is_end() {
            return None;
        }
        idx += 1;
        Some(CacheMergePolicyConfig { batch_size, policy })
    };

    let near_cache_config_frames = capture_nested_block(frames, &mut idx)?;

    let merkle_tree_config = if frames.get(idx)?.is_null() {
        idx += 1;
        None
    } else {
        if !frames.get(idx)?.is_begin() {
            return None;
        }
        idx += 1;
        let mc = &frames.get(idx)?.content;
        let enabled = *mc.first()? != 0;
        let depth = try_read_i32_le(mc, 1)?;
        let enabled_set = *mc.get(5)? != 0;
        idx += 1;
        if !frames.get(idx)?.is_end() {
            return None;
        }
        idx += 1;
        Some((enabled, depth, enabled_set))
    };

    let data_persistence_config = if frames.get(idx)?.is_null() {
        idx += 1;
        None
    } else {
        if !frames.get(idx)?.is_begin() {
            return None;
        }
        idx += 1;
        let dc = &frames.get(idx)?.content;
        let enabled = *dc.first()? != 0;
        let fsync = *dc.get(1)? != 0;
        idx += 1;
        if !frames.get(idx)?.is_end() {
            return None;
        }
        idx += 1;
        Some((enabled, fsync))
    };

    let user_code_namespace = opt_string(frames.get(idx))?;
    idx += 1;
    if !frames.get(idx)?.is_end() {
        return None;
    }
    idx += 1;

    Some((
        CacheConfigHolder {
            backup_count,
            async_backup_count,
            statistics_enabled,
            management_enabled,
            read_through,
            write_through,
            store_by_value,
            disable_per_entry_invalidation_events,
            name,
            manager_prefix,
            complete_name,
            in_memory_format,
            eviction_config,
            wan_replication_ref,
            key_type,
            value_type,
            cache_loader_factory,
            cache_writer_factory,
            expiry_policy_factory,
            hot_restart_config,
            event_journal_config,
            split_brain_protection_name,
            listener_configurations,
            merge_policy_config,
            near_cache_config_frames,
            merkle_tree_config,
            data_persistence_config,
            user_code_namespace,
        },
        idx,
    ))
}

pub fn encode_cache_config_holder_frames(cfg: &CacheConfigHolder, out: &mut Vec<Frame>) {
    out.push(begin_frame());
    let mut hdr = vec![0u8; 14];
    write_i32_le(&mut hdr, 0, cfg.backup_count);
    write_i32_le(&mut hdr, 4, cfg.async_backup_count);
    hdr[8] = u8::from(cfg.statistics_enabled);
    hdr[9] = u8::from(cfg.management_enabled);
    hdr[10] = u8::from(cfg.read_through);
    hdr[11] = u8::from(cfg.write_through);
    hdr[12] = u8::from(cfg.store_by_value);
    hdr[13] = u8::from(cfg.disable_per_entry_invalidation_events);
    out.push(Frame {
        flags: 0,
        content: hdr,
    });
    out.push(string_frame(&cfg.name));
    push_nullable_string(out, cfg.manager_prefix.as_deref());
    push_nullable_string(out, cfg.complete_name.as_deref());
    push_nullable_string(out, cfg.in_memory_format.as_deref());

    match &cfg.eviction_config {
        None => out.push(null_frame()),
        Some(ev) => {
            out.push(begin_frame());
            let mut eh = vec![0u8; 4];
            write_i32_le(&mut eh, 0, ev.size);
            out.push(Frame {
                flags: 0,
                content: eh,
            });
            out.push(string_frame(&ev.max_size_policy));
            out.push(string_frame(&ev.eviction_policy));
            push_nullable_string(out, ev.comparator_class_name.as_deref());
            push_nullable_data(out, ev.comparator.as_deref());
            out.push(end_frame());
        }
    }

    match &cfg.wan_replication_ref {
        None => out.push(null_frame()),
        Some(w) => {
            out.push(begin_frame());
            out.push(Frame {
                flags: 0,
                content: vec![u8::from(w.republishing_enabled)],
            });
            out.push(string_frame(&w.name));
            out.push(string_frame(&w.merge_policy_class_name));
            match &w.filters {
                None => out.push(null_frame()),
                Some(fs) => {
                    out.push(begin_frame());
                    for f in fs {
                        out.push(string_frame(f));
                    }
                    out.push(end_frame());
                }
            }
            out.push(end_frame());
        }
    }

    push_nullable_string(out, cfg.key_type.as_deref());
    push_nullable_string(out, cfg.value_type.as_deref());
    push_nullable_data(out, cfg.cache_loader_factory.as_deref());
    push_nullable_data(out, cfg.cache_writer_factory.as_deref());
    push_nullable_data(out, cfg.expiry_policy_factory.as_deref());

    match &cfg.hot_restart_config {
        None => out.push(null_frame()),
        Some(h) => {
            out.push(begin_frame());
            out.push(Frame {
                flags: 0,
                content: vec![u8::from(h.enabled), u8::from(h.fsync)],
            });
            out.push(end_frame());
        }
    }

    match &cfg.event_journal_config {
        None => out.push(null_frame()),
        Some(ej) => {
            out.push(begin_frame());
            let mut ec = vec![0u8; 9];
            ec[0] = u8::from(ej.enabled);
            write_i32_le(&mut ec, 1, ej.capacity);
            write_i32_le(&mut ec, 5, ej.time_to_live_seconds);
            out.push(Frame {
                flags: 0,
                content: ec,
            });
            out.push(end_frame());
        }
    }

    push_nullable_string(out, cfg.split_brain_protection_name.as_deref());

    match &cfg.listener_configurations {
        None => out.push(null_frame()),
        Some(ls) => {
            out.push(begin_frame());
            for l in ls {
                out.push(data_frame(l));
            }
            out.push(end_frame());
        }
    }

    match &cfg.merge_policy_config {
        None => out.push(null_frame()),
        Some(mp) => {
            out.push(begin_frame());
            let mut mc = vec![0u8; 4];
            write_i32_le(&mut mc, 0, mp.batch_size);
            out.push(Frame {
                flags: 0,
                content: mc,
            });
            out.push(string_frame(&mp.policy));
            out.push(end_frame());
        }
    }

    match &cfg.near_cache_config_frames {
        None => out.push(null_frame()),
        Some(block) => {
            for (flags, content) in block {
                let clean_flags = *flags & !protocol::frame::IS_FINAL;
                out.push(Frame {
                    flags: clean_flags,
                    content: content.clone(),
                });
            }
        }
    }

    match cfg.merkle_tree_config {
        None => out.push(null_frame()),
        Some((enabled, depth, enabled_set)) => {
            out.push(begin_frame());
            let mut mc = vec![0u8; 6];
            mc[0] = u8::from(enabled);
            write_i32_le(&mut mc, 1, depth);
            mc[5] = u8::from(enabled_set);
            out.push(Frame {
                flags: 0,
                content: mc,
            });
            out.push(end_frame());
        }
    }

    match cfg.data_persistence_config {
        None => out.push(null_frame()),
        Some((enabled, fsync)) => {
            out.push(begin_frame());
            out.push(Frame {
                flags: 0,
                content: vec![u8::from(enabled), u8::from(fsync)],
            });
            out.push(end_frame());
        }
    }

    push_nullable_string(out, cfg.user_code_namespace.as_deref());
    out.push(end_frame());
}

pub fn decode_create_config(frames: &[Frame]) -> Option<(bool, CacheConfigHolder)> {
    let c = &frames.first()?.content;
    let create_also_on_others = *c.get(16)? != 0;
    let (holder, _) = decode_cache_config_holder(frames, 1)?;
    Some((create_also_on_others, holder))
}

pub fn encode_create_config_request(
    create_also_on_others: bool,
    cfg: &CacheConfigHolder,
) -> Vec<Frame> {
    let mut c = vec![0u8; 17];
    write_i32_le(&mut c, 0, CACHE_CREATE_CONFIG_REQ);
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(create_also_on_others);
    let mut out = vec![initial_frame(c)];
    encode_cache_config_holder_frames(cfg, &mut out);
    out
}

pub fn encode_cache_config_response(msg_type: i32, cfg: Option<&CacheConfigHolder>) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, msg_type);
    let mut out = vec![initial_frame(c)];
    match cfg {
        Some(holder) => encode_cache_config_holder_frames(holder, &mut out),
        None => out.push(null_frame()),
    }
    out
}

// ---- ExpiryPolicy decoding --------------------------------------------------

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExpiryTtl {
    pub creation_ms: Option<u64>,
    pub access_ms: Option<u64>,
    pub update_ms: Option<u64>,
}

fn duration_to_ms(amount: i64, unit_ordinal: i32) -> Option<u64> {
    if amount <= 0 {
        return None;
    }
    let a = amount as u64;
    match unit_ordinal {
        0 => Some((a / 1_000_000).max(1)),       // NANOSECONDS
        1 => Some((a / 1_000).max(1)),           // MICROSECONDS
        2 => Some(a),                            // MILLISECONDS
        3 => Some(a.saturating_mul(1_000)),      // SECONDS
        4 => Some(a.saturating_mul(60_000)),     // MINUTES
        5 => Some(a.saturating_mul(3_600_000)),  // HOURS
        6 => Some(a.saturating_mul(86_400_000)), // DAYS
        _ => None,
    }
}

fn read_be_i32(b: &[u8], pos: usize) -> Option<i32> {
    let end = pos.checked_add(4)?;
    let s = b.get(pos..end)?;
    Some(i32::from_be_bytes(s.try_into().ok()?))
}

fn read_be_i64(b: &[u8], pos: usize) -> Option<i64> {
    let end = pos.checked_add(8)?;
    let s = b.get(pos..end)?;
    Some(i64::from_be_bytes(s.try_into().ok()?))
}

fn extract_json_u64(text: &str, field: &str) -> Option<u64> {
    let needle = format!("\"{field}\"");
    let pos = text.find(&needle)?;
    let rest = text[pos + needle.len()..].trim_start();
    let rest = rest.strip_prefix(':')?.trim_start();
    let digits_len = rest.bytes().take_while(|b| b.is_ascii_digit()).count();
    if digits_len == 0 {
        return None;
    }
    rest[..digits_len].parse::<u64>().ok().filter(|&n| n > 0)
}

fn parse_json_ttl(text: &str) -> Option<ExpiryTtl> {
    let mut out = ExpiryTtl::default();
    if let Some(n) = extract_json_u64(text, "ttl_ms") {
        out.creation_ms = Some(n);
    }
    if let Some(n) = extract_json_u64(text, "creation_ms") {
        out.creation_ms = Some(n);
    }
    if let Some(n) = extract_json_u64(text, "access_ms") {
        out.access_ms = Some(n);
    }
    if let Some(n) = extract_json_u64(text, "update_ms") {
        out.update_ms = Some(n);
    }
    if out.creation_ms.is_some() || out.access_ms.is_some() || out.update_ms.is_some() {
        Some(out)
    } else {
        None
    }
}

pub fn parse_expiry_policy(data: &[u8]) -> Option<ExpiryTtl> {
    if data.is_empty() {
        return None;
    }
    // 1. Raw UTF-8 JSON {"ttl_ms": N}
    if data.starts_with(b"{") {
        if let Ok(s) = std::str::from_utf8(data) {
            if let Some(parsed) = parse_json_ttl(s) {
                return Some(parsed);
            }
        }
    }
    // 2. HazelcastJsonValue (type_id = -130, 8B header + 4B len + UTF-8 JSON)
    if data.len() >= 12 && read_be_i32(data, 4) == Some(-130) {
        if let Some(len) = read_be_i32(data, 8).filter(|&l| l > 0) {
            if let Some(slice) = data.get(12..12 + len as usize) {
                if let Ok(s) = std::str::from_utf8(slice) {
                    if let Some(parsed) = parse_json_ttl(s) {
                        return Some(parsed);
                    }
                }
            }
        }
    }
    // 3. Raw 8-byte i64 LE ms (when not a Hazelcast IDS frame)
    if data.len() == 8 && read_be_i32(data, 4) != Some(-2) {
        let ms = i64::from_le_bytes(data.try_into().ok()?);
        if ms > 0 {
            return Some(ExpiryTtl {
                creation_ms: Some(ms as u64),
                access_ms: None,
                update_ms: None,
            });
        }
        return None;
    }
    // 4. Hazelcast IdentifiedDataSerializable (type_id == -2)
    if data.len() >= 17 && read_be_i32(data, 4) == Some(-2) && data[8] == 1 {
        let _factory_id = read_be_i32(data, 9)?;
        let class_id = read_be_i32(data, 13)?;
        if class_id == 21 {
            // HazelcastExpiryPolicy: up to 3x (durationAmount: i64 BE, timeUnitOrdinal: i32 BE)
            // Either direct 3x12B (total 53B) or 3x(1B present + 12B) (total 56B),
            // or partial 1..=3 12B tuples.
            if data.len() == 56 {
                let mut out = ExpiryTtl::default();
                let slots = [&mut out.creation_ms, &mut out.access_ms, &mut out.update_ms];
                for (idx, slot) in slots.into_iter().enumerate() {
                    let base = 17 + idx * 13;
                    if data[base] != 0 {
                        let amt = read_be_i64(data, base + 1)?;
                        let unit = read_be_i32(data, base + 9)?;
                        *slot = duration_to_ms(amt, unit);
                    }
                }
                if out.creation_ms.is_some() || out.access_ms.is_some() || out.update_ms.is_some() {
                    return Some(out);
                }
                return None;
            }
            let mut out = ExpiryTtl::default();
            let slots = [&mut out.creation_ms, &mut out.access_ms, &mut out.update_ms];
            for (idx, slot) in slots.into_iter().enumerate() {
                let base = 17 + idx * 12;
                if base + 12 <= data.len() {
                    let amt = read_be_i64(data, base)?;
                    let unit = read_be_i32(data, base + 8)?;
                    *slot = duration_to_ms(amt, unit);
                }
            }
            if out.creation_ms.is_some() || out.access_ms.is_some() || out.update_ms.is_some() {
                return Some(out);
            }
            return None;
        }
        // TimedExpiryPolicyFactoryConfig: expiryType (i32 BE or UTF string) + Duration(i64 BE, i32 BE)
        if data.len() >= 17 + 4 + 12 {
            if let (Some(amt), Some(unit)) = (
                read_be_i64(data, data.len() - 12),
                read_be_i32(data, data.len() - 4),
            ) {
                if let Some(ms) = duration_to_ms(amt, unit) {
                    let kind = read_be_i32(data, 17).unwrap_or(0);
                    return match kind {
                        1 => Some(ExpiryTtl {
                            creation_ms: Some(ms),
                            access_ms: None,
                            update_ms: Some(ms),
                        }),
                        2 => Some(ExpiryTtl {
                            creation_ms: Some(ms),
                            access_ms: Some(ms),
                            update_ms: None,
                        }),
                        3 => Some(ExpiryTtl {
                            creation_ms: Some(ms),
                            access_ms: Some(ms),
                            update_ms: Some(ms),
                        }),
                        4 => None,
                        _ => Some(ExpiryTtl {
                            creation_ms: Some(ms),
                            access_ms: None,
                            update_ms: None,
                        }),
                    };
                }
            }
        }
    }
    None
}

pub fn parse_expiry_ttl_ms(data: &[u8]) -> Option<u64> {
    let e = parse_expiry_policy(data)?;
    e.creation_ms.or(e.update_ms).or(e.access_ms)
}
