use protocol::fixed::{read_i64_le, write_i32_le, write_i64_le};
use protocol::frame::Frame;
use protocol::primitives::initial_frame;

// Decode JetSubmitJob (16646400)
pub fn decode_submit_job(frames: &[Frame]) -> (i64, Vec<u8>) {
    let job_id = frames
        .first()
        .filter(|f| f.content.len() >= 24)
        .map(|f| read_i64_le(&f.content, 16))
        .unwrap_or(0);
    let dag_bytes = frames.get(1).map(|f| f.content.clone()).unwrap_or_default();
    (job_id, dag_bytes)
}

pub fn encode_submit_job_response(job_id: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 22];
    write_i32_le(&mut c, 0, 16646401); // RESPONSE
    write_i64_le(&mut c, 14, job_id);
    vec![initial_frame(c)]
}

// JetGetJobStatus (16646912)
pub fn decode_get_job_status(frames: &[Frame]) -> i64 {
    frames
        .first()
        .filter(|f| f.content.len() >= 24)
        .map(|f| read_i64_le(&f.content, 16))
        .unwrap_or(0)
}

pub fn encode_get_job_status_response(status: i32) -> Vec<Frame> {
    let mut c = vec![0u8; 22];
    write_i32_le(&mut c, 0, 16646913); // RESPONSE
    write_i32_le(&mut c, 14, status); // RUNNING=1, etc.
    vec![initial_frame(c)]
}

// JetJoinSubmittedJob (16647424)
pub fn decode_join_submitted_job(frames: &[Frame]) -> i64 {
    frames
        .first()
        .filter(|f| f.content.len() >= 24)
        .map(|f| read_i64_le(&f.content, 16))
        .unwrap_or(0)
}

pub fn encode_join_submitted_job_response() -> Vec<Frame> {
    let mut c = vec![0u8; 22];
    write_i32_le(&mut c, 0, 16647425);
    vec![initial_frame(c)]
}
