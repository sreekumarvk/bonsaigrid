//! Hazelcast 2.10 `ReplicatedMap` (`service = 13`, `0x0d____`) protocol codecs.

use crate::map::{decode_entry_list, encode_entry_list_response};
use crate::{begin_frame, end_frame};
use protocol::fixed::{
    try_read_i32_le, try_read_i64_le, try_read_uuid, write_i32_le, write_i64_le, write_uuid,
};
use protocol::frame::{write_message, Frame, IS_EVENT, UNFRAGMENTED};
use protocol::primitives::{data_frame, decode_string, initial_frame, null_frame, string_frame};

pub const REPLICATED_MAP_PUT_REQ: i32 = 852224;
pub const REPLICATED_MAP_PUT_RESP: i32 = 852225;
pub const REPLICATED_MAP_PUT_ALL_REQ: i32 = 854016;
pub const REPLICATED_MAP_PUT_ALL_RESP: i32 = 854017;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_REQ: i32 = 854528;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_RESP: i32 = 854529;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_EVENT: i32 = 854530;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_REQ: i32 = 854784;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_RESP: i32 = 854785;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_EVENT: i32 = 854786;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_REQ: i32 = 855040;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_RESP: i32 = 855041;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_EVENT: i32 = 855042;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_REQ: i32 = 855296;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_RESP: i32 = 855297;
pub const REPLICATED_MAP_ADD_ENTRY_LISTENER_EVENT: i32 = 855298;
pub const REPLICATED_MAP_REMOVE_ENTRY_LISTENER_REQ: i32 = 855552;
pub const REPLICATED_MAP_REMOVE_ENTRY_LISTENER_RESP: i32 = 855553;
pub const REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_REQ: i32 = 856576;
pub const REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_RESP: i32 = 856577;
pub const REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_EVENT: i32 = 856578;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutRequest {
    pub name: String,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub ttl: i64,
}

pub fn decode_put(frames: &[Frame]) -> Option<PutRequest> {
    let c = &frames.first()?.content;
    let ttl = try_read_i64_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let value = frames.get(3)?.content.clone();
    Some(PutRequest {
        name,
        key,
        value,
        ttl,
    })
}

pub fn encode_put_request(name: &str, key: &[u8], value: &[u8], ttl: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, REPLICATED_MAP_PUT_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i64_le(&mut c, 16, ttl);
    vec![
        initial_frame(c),
        string_frame(name),
        data_frame(key),
        data_frame(value),
    ]
}

pub type EntryPairs = Vec<(Vec<u8>, Vec<u8>)>;

pub fn decode_put_all(frames: &[Frame]) -> Option<(String, EntryPairs)> {
    if frames.first()?.content.len() < 16 {
        return None;
    }
    let name = decode_string(frames.get(1)?).ok()?;
    let entries = decode_entry_list(frames, 2)?;
    Some((name, entries))
}

pub fn encode_put_all_request(name: &str, entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, REPLICATED_MAP_PUT_ALL_REQ);
    write_i32_le(&mut c, 12, -1);
    let mut out = vec![initial_frame(c), string_frame(name), begin_frame()];
    for (k, v) in entries {
        out.push(data_frame(k));
        out.push(data_frame(v));
    }
    out.push(end_frame());
    out
}

pub fn encode_empty_response(msg_type: i32) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, msg_type);
    vec![initial_frame(c)]
}

pub fn decode_add_entry_listener_to_key_with_predicate(
    frames: &[Frame],
) -> Option<(String, Vec<u8>, Vec<u8>, bool)> {
    let c = &frames.first()?.content;
    let local_only = *c.get(16)? != 0;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let predicate = frames.get(3)?.content.clone();
    Some((name, key, predicate, local_only))
}

pub fn encode_add_entry_listener_to_key_with_predicate_request(
    name: &str,
    key: &[u8],
    predicate: &[u8],
    local_only: bool,
) -> Vec<Frame> {
    let mut c = vec![0u8; 17];
    write_i32_le(
        &mut c,
        0,
        REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_REQ,
    );
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(local_only);
    vec![
        initial_frame(c),
        string_frame(name),
        data_frame(key),
        data_frame(predicate),
    ]
}

pub fn decode_add_entry_listener_with_predicate(
    frames: &[Frame],
) -> Option<(String, Vec<u8>, bool)> {
    let c = &frames.first()?.content;
    let local_only = *c.get(16)? != 0;
    let name = decode_string(frames.get(1)?).ok()?;
    let predicate = frames.get(2)?.content.clone();
    Some((name, predicate, local_only))
}

pub fn encode_add_entry_listener_with_predicate_request(
    name: &str,
    predicate: &[u8],
    local_only: bool,
) -> Vec<Frame> {
    let mut c = vec![0u8; 17];
    write_i32_le(
        &mut c,
        0,
        REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_REQ,
    );
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(local_only);
    vec![initial_frame(c), string_frame(name), data_frame(predicate)]
}

pub fn decode_add_entry_listener_to_key(frames: &[Frame]) -> Option<(String, Vec<u8>, bool)> {
    let c = &frames.first()?.content;
    let local_only = *c.get(16)? != 0;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    Some((name, key, local_only))
}

pub fn encode_add_entry_listener_to_key_request(
    name: &str,
    key: &[u8],
    local_only: bool,
) -> Vec<Frame> {
    let mut c = vec![0u8; 17];
    write_i32_le(&mut c, 0, REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_REQ);
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(local_only);
    vec![initial_frame(c), string_frame(name), data_frame(key)]
}

pub fn decode_add_entry_listener(frames: &[Frame]) -> Option<(String, bool)> {
    let c = &frames.first()?.content;
    let local_only = *c.get(16)? != 0;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, local_only))
}

pub fn encode_add_entry_listener_request(name: &str, local_only: bool) -> Vec<Frame> {
    let mut c = vec![0u8; 17];
    write_i32_le(&mut c, 0, REPLICATED_MAP_ADD_ENTRY_LISTENER_REQ);
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(local_only);
    vec![initial_frame(c), string_frame(name)]
}

pub fn decode_remove_entry_listener(frames: &[Frame]) -> Option<(String, Option<(i64, i64)>)> {
    let c = &frames.first()?.content;
    let registration_id = try_read_uuid(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, registration_id))
}

pub fn encode_remove_entry_listener_request(
    name: &str,
    registration_id: Option<(i64, i64)>,
) -> Vec<Frame> {
    let mut c = vec![0u8; 33];
    write_i32_le(&mut c, 0, REPLICATED_MAP_REMOVE_ENTRY_LISTENER_REQ);
    write_i32_le(&mut c, 12, -1);
    write_uuid(&mut c, 16, registration_id);
    vec![initial_frame(c), string_frame(name)]
}

pub fn decode_add_near_cache_entry_listener(frames: &[Frame]) -> Option<(String, bool, bool)> {
    let c = &frames.first()?.content;
    let include_value = *c.get(16)? != 0;
    let local_only = *c.get(17)? != 0;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, include_value, local_only))
}

pub fn encode_add_near_cache_entry_listener_request(
    name: &str,
    include_value: bool,
    local_only: bool,
) -> Vec<Frame> {
    let mut c = vec![0u8; 18];
    write_i32_le(&mut c, 0, REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_REQ);
    write_i32_le(&mut c, 12, -1);
    c[16] = u8::from(include_value);
    c[17] = u8::from(local_only);
    vec![initial_frame(c), string_frame(name)]
}

pub fn encode_uuid_response(msg_type: i32, uuid: Option<(i64, i64)>) -> Vec<Frame> {
    let mut c = vec![0u8; 30];
    write_i32_le(&mut c, 0, msg_type);
    write_uuid(&mut c, 13, uuid);
    vec![initial_frame(c)]
}

pub fn encode_bool_response(msg_type: i32, value: bool) -> Vec<Frame> {
    let mut c = vec![0u8; 14];
    write_i32_le(&mut c, 0, msg_type);
    c[13] = u8::from(value);
    vec![initial_frame(c)]
}

fn push_nullable(frames: &mut Vec<Frame>, v: Option<&[u8]>) {
    match v {
        Some(b) => frames.push(data_frame(b)),
        None => frames.push(null_frame()),
    }
}

pub struct EntryEvent<'a> {
    pub event_msg_type: i32,
    pub corr: i64,
    pub event_type: i32,
    pub uuid: Option<(i64, i64)>,
    pub number_of_affected_entries: i32,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub old_value: Option<&'a [u8]>,
    pub merging_value: Option<&'a [u8]>,
}

pub fn encode_entry_event_frames(ev: &EntryEvent<'_>) -> Vec<Frame> {
    let mut c = vec![0u8; 41];
    write_i32_le(&mut c, 0, ev.event_msg_type);
    write_i64_le(&mut c, 4, ev.corr);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, ev.event_type);
    write_uuid(&mut c, 20, ev.uuid);
    write_i32_le(&mut c, 37, ev.number_of_affected_entries);
    let mut frames = vec![Frame {
        flags: UNFRAGMENTED | IS_EVENT,
        content: c,
    }];
    push_nullable(&mut frames, ev.key);
    push_nullable(&mut frames, ev.value);
    push_nullable(&mut frames, ev.old_value);
    push_nullable(&mut frames, ev.merging_value);
    frames
}

pub fn encode_entry_event(
    event_msg_type: i32,
    corr: i64,
    event_type: i32,
    uuid: (i64, i64),
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    old_value: Option<&[u8]>,
) -> Vec<u8> {
    let frames = encode_entry_event_frames(&EntryEvent {
        event_msg_type,
        corr,
        event_type,
        uuid: Some(uuid),
        number_of_affected_entries: 1,
        key,
        value,
        old_value,
        merging_value: None,
    });
    write_message(&frames)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedEntryEvent {
    pub event_type: i32,
    pub uuid: Option<(i64, i64)>,
    pub number_of_affected_entries: i32,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub old_value: Option<Vec<u8>>,
    pub merging_value: Option<Vec<u8>>,
}

pub fn decode_entry_event(frames: &[Frame]) -> Option<DecodedEntryEvent> {
    let c = &frames.first()?.content;
    if c.len() < 41 {
        return None;
    }
    let event_type = try_read_i32_le(c, 16)?;
    let uuid = try_read_uuid(c, 20)?;
    let number_of_affected_entries = try_read_i32_le(c, 37)?;
    let opt = |idx: usize| -> Option<Option<Vec<u8>>> {
        let f = frames.get(idx)?;
        if f.is_null() {
            Some(None)
        } else {
            Some(Some(f.content.clone()))
        }
    };
    Some(DecodedEntryEvent {
        event_type,
        uuid,
        number_of_affected_entries,
        key: opt(1)?,
        value: opt(2)?,
        old_value: opt(3)?,
        merging_value: opt(4)?,
    })
}

pub fn encode_entry_set_response(msg_type: i32, entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<Frame> {
    encode_entry_list_response(msg_type, entries)
}
