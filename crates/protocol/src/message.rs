//! Accessors over a message's initial frame header.
//! Header offsets in the initial frame content: type @0 (i32), correlationId @4 (i64),
//! partitionId @12 (i32, requests) / backupAcks @12 (u8, responses).

use crate::fixed::{try_read_i32_le, try_read_i64_le, try_write_i64_le};
use crate::frame::Frame;

pub fn try_msg_type(frames: &[Frame]) -> Option<i32> {
    try_read_i32_le(&frames.first()?.content, 0)
}
pub fn try_correlation_id(frames: &[Frame]) -> Option<i64> {
    try_read_i64_le(&frames.first()?.content, 4)
}
pub fn try_set_correlation_id(frames: &mut [Frame], id: i64) -> bool {
    let Some(first) = frames.first_mut() else {
        return false;
    };
    try_write_i64_le(&mut first.content, 4, id)
}
pub fn try_partition_id(frames: &[Frame]) -> Option<i32> {
    try_read_i32_le(&frames.first()?.content, 12)
}

pub fn msg_type(frames: &[Frame]) -> i32 {
    try_msg_type(frames).unwrap_or(0)
}
pub fn correlation_id(frames: &[Frame]) -> i64 {
    try_correlation_id(frames).unwrap_or(0)
}
pub fn set_correlation_id(frames: &mut [Frame], id: i64) {
    let _ = try_set_correlation_id(frames, id);
}
pub fn partition_id(frames: &[Frame]) -> i32 {
    try_partition_id(frames).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::{Frame, UNFRAGMENTED};

    #[test]
    fn reads_type_correlation_partition_from_initial_frame() {
        let mut content = vec![0u8; 16];
        crate::fixed::write_i32_le(&mut content, 0, 66048); // type
        crate::fixed::write_i64_le(&mut content, 4, 42); // correlation
        crate::fixed::write_i32_le(&mut content, 12, 7); // partition
        let frames = vec![Frame {
            flags: UNFRAGMENTED,
            content,
        }];
        assert_eq!(msg_type(&frames), 66048);
        assert_eq!(correlation_id(&frames), 42);
        assert_eq!(partition_id(&frames), 7);
    }

    #[test]
    fn set_correlation_id_overwrites() {
        let mut frames = vec![Frame {
            flags: UNFRAGMENTED,
            content: vec![0u8; 16],
        }];
        set_correlation_id(&mut frames, 99);
        assert_eq!(correlation_id(&frames), 99);
    }

    #[test]
    fn empty_or_short_frames_do_not_panic() {
        let mut empty: Vec<Frame> = Vec::new();
        assert_eq!(try_msg_type(&empty), None);
        assert_eq!(try_correlation_id(&empty), None);
        assert_eq!(try_partition_id(&empty), None);
        assert!(!try_set_correlation_id(&mut empty, 5));
        assert_eq!(msg_type(&empty), 0);

        let mut short = vec![Frame {
            flags: UNFRAGMENTED,
            content: vec![1, 2],
        }];
        assert_eq!(try_msg_type(&short), None);
        assert_eq!(try_correlation_id(&short), None);
        assert_eq!(try_partition_id(&short), None);
        assert!(!try_set_correlation_id(&mut short, 5));
        set_correlation_id(&mut short, 5);
    }
}
