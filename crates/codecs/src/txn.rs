use protocol::fixed::{try_read_i64_le, try_read_uuid, write_i32_le, write_uuid};
use protocol::frame::Frame;
use protocol::primitives::{data_frame, decode_string, initial_frame, null_frame};

pub fn decode_transaction_create(frames: &[Frame]) -> Option<(i64, i64)> {
    let _timeout = try_read_i64_le(&frames.first()?.content, 16)?;
    Some((0, 0))
}

pub fn encode_transaction_create_response(uuid: (i64, i64)) -> Vec<Frame> {
    let mut c = vec![0u8; 30];
    write_i32_le(&mut c, 0, 1376769); // RESPONSE_MESSAGE_TYPE
    write_uuid(&mut c, 13, Some(uuid));
    vec![initial_frame(c)]
}

pub fn decode_transaction_commit(frames: &[Frame]) -> Option<(i64, i64)> {
    let c = &frames.first()?.content;
    try_read_uuid(c, 16).flatten()
}

pub fn encode_transaction_commit_response() -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, 1376513); // RESPONSE_MESSAGE_TYPE
    vec![initial_frame(c)]
}

pub fn decode_transaction_rollback(frames: &[Frame]) -> Option<(i64, i64)> {
    let c = &frames.first()?.content;
    try_read_uuid(c, 16).flatten()
}

pub fn encode_transaction_rollback_response() -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, 1377025);
    vec![initial_frame(c)]
}

pub type TxnMapPutRequest = (String, (i64, i64), Vec<u8>, Vec<u8>);

pub fn decode_transactional_map_put(frames: &[Frame]) -> Option<TxnMapPutRequest> {
    let c = &frames.first()?.content;
    let txn_id = try_read_uuid(c, 16).flatten()?;
    let name = decode_string(frames.get(1)?).ok()?;
    let key = frames.get(2)?.content.clone();
    let value = frames.get(3)?.content.clone();
    Some((name, txn_id, key, value))
}

pub fn encode_transactional_map_put_response(old: Option<&[u8]>) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, 919041);
    if let Some(v) = old {
        vec![initial_frame(c), data_frame(v)]
    } else {
        vec![initial_frame(c), null_frame()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protocol::fixed::{read_i32_le, read_uuid};
    use protocol::primitives::string_frame;

    #[test]
    fn transaction_response_layouts_match_protocol() {
        let create = encode_transaction_create_response((123, 456));
        assert_eq!(create[0].content.len(), 30);
        assert_eq!(read_i32_le(&create[0].content, 0), 1376769);
        assert_eq!(read_uuid(&create[0].content, 13), Some((123, 456)));

        let commit = encode_transaction_commit_response();
        assert_eq!(commit[0].content.len(), 13);
        assert_eq!(read_i32_le(&commit[0].content, 0), 1376513);

        let rollback = encode_transaction_rollback_response();
        assert_eq!(rollback[0].content.len(), 13);
        assert_eq!(read_i32_le(&rollback[0].content, 0), 1377025);

        let put = encode_transactional_map_put_response(Some(b"old"));
        assert_eq!(put[0].content.len(), 13);
        assert_eq!(read_i32_le(&put[0].content, 0), 919041);
        assert_eq!(put[1].content, b"old");
    }

    #[test]
    fn transaction_uuid_decode_roundtrips() {
        let mut c = vec![0u8; 41];
        write_uuid(&mut c, 16, Some((11, 22)));
        assert_eq!(
            decode_transaction_commit(&[initial_frame(c.clone())]),
            Some((11, 22))
        );
        assert_eq!(
            decode_transaction_rollback(&[initial_frame(c.clone())]),
            Some((11, 22))
        );
        let frames = vec![
            initial_frame(c),
            string_frame("m"),
            data_frame(b"k"),
            data_frame(b"v"),
        ];
        assert_eq!(
            decode_transactional_map_put(&frames),
            Some(("m".into(), (11, 22), b"k".to_vec(), b"v".to_vec()))
        );
    }
}
