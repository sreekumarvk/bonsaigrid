//! Client-protocol codec for `FencedLock` (Hazelcast CP `FencedLock*` messages).
//!
//! Requests carry `sessionId`(long @16) + `threadId`(long @24) + invocationUid as
//! fixed init-frame fields; the object name is the trailing string frame. Lock /
//! tryLock respond with a `long` fence (reuse the AtomicLong long response);
//! unlock responds with a bool. v1 ignores the invocationUid (no CP sessions).

use protocol::fixed::{try_read_i32_le, try_read_i64_le, write_i32_le, write_i64_le};
use protocol::frame::Frame;
use protocol::primitives::{decode_string, initial_frame};

pub const LOCK_REQ: i32 = 459008;
pub const LOCK_RESP: i32 = 459009;
pub const TRY_LOCK_REQ: i32 = 459264;
pub const TRY_LOCK_RESP: i32 = 459265;
pub const UNLOCK_REQ: i32 = 459520;
pub const UNLOCK_RESP: i32 = 459521;
pub const GET_LOCK_OWNERSHIP_REQ: i32 = 459776;
pub const GET_LOCK_OWNERSHIP_RESP: i32 = 459777;

const SESSION_OFFSET: usize = 16;
const THREAD_OFFSET: usize = 24;

/// A decoded FencedLock request (owner identity + operation).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlReq {
    Lock,
    TryLock,
    Unlock,
    GetLockOwnershipState,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FencedLockRequest {
    pub name: String,
    pub session: i64,
    pub thread: i64,
    pub op: FlReq,
}

pub fn is_fencedlock(req_type: i32) -> bool {
    response_type(req_type).is_some()
}

pub fn response_type(req_type: i32) -> Option<i32> {
    Some(match req_type {
        LOCK_REQ => LOCK_RESP,
        TRY_LOCK_REQ => TRY_LOCK_RESP,
        UNLOCK_REQ => UNLOCK_RESP,
        GET_LOCK_OWNERSHIP_REQ => GET_LOCK_OWNERSHIP_RESP,
        _ => return None,
    })
}

fn long_at(frames: &[Frame], off: usize) -> Option<i64> {
    try_read_i64_le(&frames.first()?.content, off)
}

pub fn decode_request(req_type: i32, frames: &[Frame]) -> Option<FencedLockRequest> {
    if frames.len() < 2 {
        return None;
    }
    let init = &frames.first()?.content;
    if init.len() < 16 {
        return None;
    }
    let (op, session, thread) = match req_type {
        LOCK_REQ => (
            FlReq::Lock,
            long_at(frames, SESSION_OFFSET)?,
            long_at(frames, THREAD_OFFSET)?,
        ),
        TRY_LOCK_REQ => (
            FlReq::TryLock,
            long_at(frames, SESSION_OFFSET)?,
            long_at(frames, THREAD_OFFSET)?,
        ),
        UNLOCK_REQ => (
            FlReq::Unlock,
            long_at(frames, SESSION_OFFSET)?,
            long_at(frames, THREAD_OFFSET)?,
        ),
        GET_LOCK_OWNERSHIP_REQ => (
            FlReq::GetLockOwnershipState,
            long_at(frames, SESSION_OFFSET).unwrap_or(0),
            long_at(frames, THREAD_OFFSET).unwrap_or(0),
        ),
        _ => return None,
    };
    Some(FencedLockRequest {
        name: decode_string(frames.last()?).ok()?,
        session,
        thread,
        op,
    })
}

/// Build a request as a client would (tests / any driver).
pub fn encode_request(
    req_type: i32,
    group: &str,
    name: &str,
    session: i64,
    thread: i64,
) -> Vec<Frame> {
    use crate::{begin_frame, end_frame};
    use protocol::primitives::string_frame;
    let mut init = vec![0u8; 49]; // header + session + thread + invocation-uid space
    write_i32_le(&mut init, 0, req_type);
    write_i64_le(&mut init, SESSION_OFFSET, session);
    write_i64_le(&mut init, THREAD_OFFSET, thread);
    vec![
        initial_frame(init),
        begin_frame(),
        initial_frame(vec![0u8; 16]),
        string_frame(group),
        end_frame(),
        string_frame(name),
    ]
}

/// Encode a `FencedLockGetLockOwnershipState` response (41-byte initial frame:
/// header@0..13, fence@13, lockCount@21, sessionId@25, threadId@33).
pub fn encode_ownership_response(
    resp_type: i32,
    fence: i64,
    lock_count: i32,
    session_id: i64,
    thread_id: i64,
) -> Vec<Frame> {
    let mut c = vec![0u8; 41];
    write_i32_le(&mut c, 0, resp_type);
    write_i64_le(&mut c, 13, fence);
    write_i32_le(&mut c, 21, lock_count);
    write_i64_le(&mut c, 25, session_id);
    write_i64_le(&mut c, 33, thread_id);
    vec![initial_frame(c)]
}

/// Decode a `FencedLockGetLockOwnershipState` response initial frame.
pub fn decode_ownership_response(frames: &[Frame]) -> Option<(i64, i32, i64, i64)> {
    let f = frames.first()?;
    if f.content.len() < 41 {
        return None;
    }
    Some((
        try_read_i64_le(&f.content, 13)?,
        try_read_i32_le(&f.content, 21)?,
        try_read_i64_le(&f.content, 25)?,
        try_read_i64_le(&f.content, 33)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_roundtrip() {
        for (t, op) in [
            (LOCK_REQ, FlReq::Lock),
            (TRY_LOCK_REQ, FlReq::TryLock),
            (UNLOCK_REQ, FlReq::Unlock),
            (GET_LOCK_OWNERSHIP_REQ, FlReq::GetLockOwnershipState),
        ] {
            let f = encode_request(t, "g", "lk", 11, 22);
            let r = decode_request(t, &f).unwrap();
            assert_eq!(r.name, "lk");
            assert_eq!(r.session, 11);
            assert_eq!(r.thread, 22);
            assert_eq!(r.op, op);
        }
        assert!(is_fencedlock(LOCK_REQ));
        assert!(is_fencedlock(GET_LOCK_OWNERSHIP_REQ));
        assert!(!is_fencedlock(1));
        assert_eq!(response_type(UNLOCK_REQ), Some(UNLOCK_RESP));
        assert_eq!(
            response_type(GET_LOCK_OWNERSHIP_REQ),
            Some(GET_LOCK_OWNERSHIP_RESP)
        );
        let resp = encode_ownership_response(GET_LOCK_OWNERSHIP_RESP, 5, 2, 11, 22);
        assert_eq!(decode_ownership_response(&resp), Some((5, 2, 11, 22)));
    }
}
