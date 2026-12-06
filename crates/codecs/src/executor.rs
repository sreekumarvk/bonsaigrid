use protocol::fixed::{try_read_i64_le, write_i32_le};
use protocol::frame::Frame;
use protocol::primitives::{data_frame, decode_string, initial_frame, null_frame};

pub fn decode_submit_to_partition(frames: &[Frame]) -> Option<(String, (i64, i64), Vec<u8>)> {
    let c = &frames.first()?.content;
    let uuid = (try_read_i64_le(c, 16)?, try_read_i64_le(c, 24)?);
    let name = decode_string(frames.get(1)?).ok()?;
    let callable = frames.get(2)?.content.clone();
    Some((name, uuid, callable))
}

pub type SubmitToMemberRequest = (String, (i64, i64), Vec<u8>, (i64, i64));

pub fn decode_submit_to_member(frames: &[Frame]) -> Option<SubmitToMemberRequest> {
    let c = &frames.first()?.content;
    let uuid = (try_read_i64_le(c, 16)?, try_read_i64_le(c, 24)?);
    let member_uuid = (try_read_i64_le(c, 32)?, try_read_i64_le(c, 40)?);
    let name = decode_string(frames.get(1)?).ok()?;
    let callable = frames.get(2)?.content.clone();
    Some((name, uuid, callable, member_uuid))
}

pub fn encode_submit_response(msg_type: i32, response_data: Option<&[u8]>) -> Vec<Frame> {
    let mut c = vec![0u8; 22]; // initial frame
    write_i32_le(&mut c, 0, msg_type);
    if let Some(data) = response_data {
        vec![initial_frame(c), data_frame(data)]
    } else {
        vec![initial_frame(c), null_frame()]
    }
}
