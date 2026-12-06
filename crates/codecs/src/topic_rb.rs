//! Hazelcast 2.10 `Topic` (`service = 4`, `0x04____`) and `Ringbuffer`
//! (`service = 23`, `0x17____`) protocol codecs.

use crate::map::decode_data_list;
use crate::{begin_frame, end_frame};
use protocol::fixed::{
    try_read_i32_le, try_read_i64_le, try_read_uuid, write_i32_le, write_i64_le, write_uuid,
};
use protocol::frame::Frame;
use protocol::primitives::{data_frame, decode_string, initial_frame, null_frame, string_frame};

pub const TOPIC_PUBLISH_REQ: i32 = 262400;
pub const TOPIC_PUBLISH_RESP: i32 = 262401;
pub const TOPIC_ADD_MESSAGE_LISTENER_REQ: i32 = 262656;
pub const TOPIC_ADD_MESSAGE_LISTENER_RESP: i32 = 262657;
pub const TOPIC_ADD_MESSAGE_LISTENER_EVENT: i32 = 262658;
pub const TOPIC_REMOVE_MESSAGE_LISTENER_REQ: i32 = 262912;
pub const TOPIC_REMOVE_MESSAGE_LISTENER_RESP: i32 = 262913;
pub const TOPIC_PUBLISH_ALL_REQ: i32 = 263168;
pub const TOPIC_PUBLISH_ALL_RESP: i32 = 263169;

pub const RINGBUFFER_SIZE_REQ: i32 = 1507584;
pub const RINGBUFFER_SIZE_RESP: i32 = 1507585;
pub const RINGBUFFER_TAIL_SEQUENCE_REQ: i32 = 1507840;
pub const RINGBUFFER_TAIL_SEQUENCE_RESP: i32 = 1507841;
pub const RINGBUFFER_HEAD_SEQUENCE_REQ: i32 = 1508096;
pub const RINGBUFFER_HEAD_SEQUENCE_RESP: i32 = 1508097;
pub const RINGBUFFER_CAPACITY_REQ: i32 = 1508352;
pub const RINGBUFFER_CAPACITY_RESP: i32 = 1508353;
pub const RINGBUFFER_REMAINING_CAPACITY_REQ: i32 = 1508608;
pub const RINGBUFFER_REMAINING_CAPACITY_RESP: i32 = 1508609;
pub const RINGBUFFER_ADD_REQ: i32 = 1508864;
pub const RINGBUFFER_ADD_RESP: i32 = 1508865;
pub const RINGBUFFER_READ_ONE_REQ: i32 = 1509120;
pub const RINGBUFFER_READ_ONE_RESP: i32 = 1509121;
pub const RINGBUFFER_ADD_ALL_REQ: i32 = 1509376;
pub const RINGBUFFER_ADD_ALL_RESP: i32 = 1509377;
pub const RINGBUFFER_READ_MANY_REQ: i32 = 1509632;
pub const RINGBUFFER_READ_MANY_RESP: i32 = 1509633;

pub const OVERFLOW_POLICY_OVERWRITE: i32 = 0;
pub const OVERFLOW_POLICY_FAIL: i32 = 1;

pub fn decode_topic_remove_message_listener(
    frames: &[Frame],
) -> Option<(String, Option<(i64, i64)>)> {
    let c = &frames.first()?.content;
    let registration_id = try_read_uuid(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, registration_id))
}

pub fn encode_topic_remove_message_listener_request(
    name: &str,
    registration_id: Option<(i64, i64)>,
) -> Vec<Frame> {
    let mut c = vec![0u8; 33];
    write_i32_le(&mut c, 0, TOPIC_REMOVE_MESSAGE_LISTENER_REQ);
    write_i32_le(&mut c, 12, -1);
    write_uuid(&mut c, 16, registration_id);
    vec![initial_frame(c), string_frame(name)]
}

pub fn decode_topic_publish_all(frames: &[Frame]) -> Option<(String, Vec<Vec<u8>>)> {
    if frames.first()?.content.len() < 16 {
        return None;
    }
    let name = decode_string(frames.get(1)?).ok()?;
    let items = decode_data_list(frames, 2)?;
    Some((name, items))
}

pub fn encode_topic_publish_all_request(name: &str, items: &[Vec<u8>]) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, TOPIC_PUBLISH_ALL_REQ);
    write_i32_le(&mut c, 12, -1);
    let mut out = vec![initial_frame(c), string_frame(name), begin_frame()];
    for it in items {
        out.push(data_frame(it));
    }
    out.push(end_frame());
    out
}

pub fn decode_rb_add(frames: &[Frame]) -> Option<(String, Vec<u8>, i32)> {
    let c = &frames.first()?.content;
    let overflow_policy = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let value = frames.get(2)?.content.clone();
    Some((name, value, overflow_policy))
}

pub fn encode_rb_add_request(name: &str, value: &[u8], overflow_policy: i32) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, RINGBUFFER_ADD_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, overflow_policy);
    vec![initial_frame(c), string_frame(name), data_frame(value)]
}

pub fn decode_rb_read_one(frames: &[Frame]) -> Option<(String, i64)> {
    let c = &frames.first()?.content;
    let sequence = try_read_i64_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    Some((name, sequence))
}

pub fn encode_rb_read_one_request(name: &str, sequence: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, RINGBUFFER_READ_ONE_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i64_le(&mut c, 16, sequence);
    vec![initial_frame(c), string_frame(name)]
}

pub fn decode_rb_add_all(frames: &[Frame]) -> Option<(String, Vec<Vec<u8>>, i32)> {
    let c = &frames.first()?.content;
    let overflow_policy = try_read_i32_le(c, 16)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let items = decode_data_list(frames, 2)?;
    Some((name, items, overflow_policy))
}

pub fn encode_rb_add_all_request(
    name: &str,
    items: &[Vec<u8>],
    overflow_policy: i32,
) -> Vec<Frame> {
    let mut c = vec![0u8; 20];
    write_i32_le(&mut c, 0, RINGBUFFER_ADD_ALL_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i32_le(&mut c, 16, overflow_policy);
    let mut out = vec![initial_frame(c), string_frame(name), begin_frame()];
    for it in items {
        out.push(data_frame(it));
    }
    out.push(end_frame());
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RbReadManyRequest {
    pub name: String,
    pub start_sequence: i64,
    pub min_count: i32,
    pub max_count: i32,
    pub filter: Option<Vec<u8>>,
}

pub fn decode_rb_read_many(frames: &[Frame]) -> Option<RbReadManyRequest> {
    let c = &frames.first()?.content;
    let start_sequence = try_read_i64_le(c, 16)?;
    let min_count = try_read_i32_le(c, 24)?;
    let max_count = try_read_i32_le(c, 28)?;
    let name = decode_string(frames.get(1)?).ok()?;
    let filter = frames
        .get(2)
        .filter(|f| !f.is_null() && !f.content.is_empty())
        .map(|f| f.content.clone());
    Some(RbReadManyRequest {
        name,
        start_sequence,
        min_count,
        max_count,
        filter,
    })
}

pub fn encode_rb_read_many_request(
    name: &str,
    start_sequence: i64,
    min_count: i32,
    max_count: i32,
    filter: Option<&[u8]>,
) -> Vec<Frame> {
    let mut c = vec![0u8; 32];
    write_i32_le(&mut c, 0, RINGBUFFER_READ_MANY_REQ);
    write_i32_le(&mut c, 12, -1);
    write_i64_le(&mut c, 16, start_sequence);
    write_i32_le(&mut c, 24, min_count);
    write_i32_le(&mut c, 28, max_count);
    let filter_frame = match filter {
        Some(f) => data_frame(f),
        None => null_frame(),
    };
    vec![initial_frame(c), string_frame(name), filter_frame]
}

pub fn encode_rb_read_many_response(
    read_count: i32,
    next_seq: i64,
    items: &[Vec<u8>],
    item_seqs: &[i64],
) -> Vec<Frame> {
    let mut c = vec![0u8; 25];
    write_i32_le(&mut c, 0, RINGBUFFER_READ_MANY_RESP);
    write_i32_le(&mut c, 13, read_count);
    write_i64_le(&mut c, 17, next_seq);
    let mut out = vec![initial_frame(c), begin_frame()];
    for it in items {
        out.push(data_frame(it));
    }
    out.push(end_frame());
    let mut seqs_bytes = Vec::with_capacity(item_seqs.len() * 8);
    for &s in item_seqs {
        seqs_bytes.extend_from_slice(&s.to_le_bytes());
    }
    out.push(Frame {
        flags: 0,
        content: seqs_bytes,
    });
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RbReadManyResponse {
    pub read_count: i32,
    pub next_seq: i64,
    pub items: Vec<Vec<u8>>,
    pub item_seqs: Vec<i64>,
}

pub fn decode_rb_read_many_response(frames: &[Frame]) -> Option<RbReadManyResponse> {
    let c = &frames.first()?.content;
    let read_count = try_read_i32_le(c, 13)?;
    let next_seq = try_read_i64_le(c, 17)?;
    let items = decode_data_list(frames, 1)?;
    // After BEGIN + items.len() + END at index 1 + 1 + items.len() + 1 = items.len() + 3
    let seq_idx = 3usize.checked_add(items.len())?;
    let seq_frame = frames.get(seq_idx)?;
    if !seq_frame.content.len().is_multiple_of(8) {
        return None;
    }
    let mut item_seqs = Vec::with_capacity(seq_frame.content.len() / 8);
    for chunk in seq_frame.content.chunks_exact(8) {
        item_seqs.push(i64::from_le_bytes(chunk.try_into().ok()?));
    }
    Some(RbReadManyResponse {
        read_count,
        next_seq,
        items,
        item_seqs,
    })
}
