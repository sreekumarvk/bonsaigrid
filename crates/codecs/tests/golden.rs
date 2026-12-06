//! Conformance against Hazelcast's committed 2.10 golden fixture.
//! Decoders must recover the `ReferenceObjects` values; encoders must reproduce
//! the exact bytes. Reference values (from `ReferenceObjects.java`):
//!   aString = "localhost"; aData = b"111313123131313131"; aLong = -50992225;
//!   aByte = 113; aUUID = (123456789, 987654321).

use protocol::frame::{read_message, write_message, Frame};
use protocol::message::{msg_type, set_correlation_id};
use std::fs;

const A_STRING: &str = "localhost";
const A_DATA: &[u8] = b"111313123131313131";
const A_LONG: i64 = -50992225;
const A_BYTE: u8 = 113;

fn load_golden() -> Vec<u8> {
    fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/golden/2.10.protocol.compatibility.binary"
    ))
    .expect("golden fixture present")
}

fn message_of_type(t: i32) -> Vec<Frame> {
    let bytes = load_golden();
    let mut off = 0;
    while off < bytes.len() {
        let (frames, used) = read_message(&bytes[off..]).unwrap();
        if msg_type(&frames) == t {
            return frames;
        }
        off += used;
    }
    panic!("no message of type {t} in fixture");
}

/// Compare two messages ignoring the correlation-id field (the fixture and our
/// encoders both leave it 0 pre-dispatch, but normalize to be safe).
fn assert_same_message(mut a: Vec<Frame>, mut b: Vec<Frame>) {
    set_correlation_id(&mut a, 0);
    set_correlation_id(&mut b, 0);
    assert_eq!(write_message(&a), write_message(&b));
}

#[test]
fn auth_request_decodes_reference_values() {
    let req = codecs::auth::decode_request(&message_of_type(256)).unwrap();
    assert_eq!(req.cluster_name, A_STRING);
    assert_eq!(req.client_type, A_STRING);
    assert_eq!(req.serialization_version, A_BYTE);
    assert_eq!(req.routing_mode, A_BYTE);
}

#[test]
fn map_put_request_decodes_reference_values() {
    let req = codecs::map::decode_put(&message_of_type(65792)).unwrap();
    assert_eq!(req.name, A_STRING);
    assert_eq!(req.key, A_DATA);
    assert_eq!(req.value, A_DATA);
    assert_eq!(req.thread_id, A_LONG);
    assert_eq!(req.ttl, A_LONG);
}

#[test]
fn map_get_request_decodes_reference_values() {
    let req = codecs::map::decode_get(&message_of_type(66048)).unwrap();
    assert_eq!(req.name, A_STRING);
    assert_eq!(req.key, A_DATA);
    assert_eq!(req.thread_id, A_LONG);
}

#[test]
fn map_put_response_encodes_to_golden_bytes() {
    assert_same_message(
        codecs::map::encode_put_response(Some(A_DATA)),
        message_of_type(65793),
    );
}

#[test]
fn map_get_response_encodes_to_golden_bytes() {
    assert_same_message(
        codecs::map::encode_get_response(Some(A_DATA)),
        message_of_type(66049),
    );
}

#[test]
fn cluster_view_response_matches_golden_bytes() {
    assert_same_message(
        codecs::cluster_view::encode_response(),
        message_of_type(769),
    );
}

#[test]
fn map_remove_and_contains_and_clear_golden() {
    let rem = codecs::map::decode_get(&message_of_type(66304)).unwrap();
    assert_eq!(rem.name, A_STRING);
    assert_eq!(rem.key, A_DATA);
    assert_eq!(rem.thread_id, A_LONG);
    assert_same_message(
        codecs::map::data_response(66305, Some(A_DATA)),
        message_of_type(66305),
    );

    let ckey = codecs::map::decode_get(&message_of_type(67072)).unwrap();
    assert_eq!(ckey.name, A_STRING);
    assert_eq!(ckey.key, A_DATA);

    let cval = codecs::map::decode_name_value(&message_of_type(67328)).unwrap();
    assert_eq!(cval.0, A_STRING);
    assert_eq!(cval.1, A_DATA);

    let clear_name = codecs::map::decode_name(&message_of_type(68096)).unwrap();
    assert_eq!(clear_name, A_STRING);
}

#[test]
fn map_put_if_absent_and_replace_golden() {
    let pia = codecs::map::decode_put(&message_of_type(69120)).unwrap();
    assert_eq!(pia.name, A_STRING);
    assert_eq!(pia.key, A_DATA);
    assert_eq!(pia.value, A_DATA);
    assert_same_message(
        codecs::map::data_response(69121, Some(A_DATA)),
        message_of_type(69121),
    );

    let rep = codecs::map::decode_replace(&message_of_type(66560)).unwrap();
    assert_eq!(rep.name, A_STRING);
    assert_eq!(rep.key, A_DATA);
    assert_eq!(rep.value, A_DATA);
    assert_same_message(
        codecs::map::data_response(66561, Some(A_DATA)),
        message_of_type(66561),
    );
}

#[test]
fn map_listener_execute_project_and_mc_golden() {
    let (name, _flags, _inc) =
        codecs::map::decode_add_entry_listener(&message_of_type(71936)).unwrap();
    assert_eq!(name, A_STRING);

    let exec_frames = message_of_type(77312);
    let (exec_name, ep, key, _tid) = codecs::map::decode_execute_on_key(&exec_frames).unwrap();
    assert_eq!(exec_name, A_STRING);
    assert_eq!(ep, A_DATA);
    assert_eq!(key, A_DATA);
    assert_same_message(
        codecs::map::encode_execute_on_key_response(Some(A_DATA)),
        message_of_type(77313),
    );

    let (proj_name, proj_data) = codecs::map::decode_project(&message_of_type(80640)).unwrap();
    assert_eq!(proj_name, A_STRING);
    assert_eq!(proj_data, A_DATA);
    assert_same_message(
        codecs::map::encode_project_response(&[A_DATA.to_vec()]),
        message_of_type(80641),
    );

    assert_same_message(
        codecs::mc::encode_get_timed_member_state_response(A_STRING),
        message_of_type(2099969),
    );
}

#[test]
fn atomiclong_golden_requests_and_responses() {
    use codecs::atomiclong::*;
    for req_type in [
        GET_REQ,
        ADD_AND_GET_REQ,
        GET_AND_ADD_REQ,
        GET_AND_SET_REQ,
        COMPARE_AND_SET_REQ,
    ] {
        let dec = decode_request(req_type, &message_of_type(req_type)).unwrap();
        assert_eq!(dec.name, A_STRING);
    }
    assert_same_message(
        encode_long_response(GET_RESP, A_LONG),
        message_of_type(GET_RESP),
    );
    assert_same_message(
        encode_long_response(ADD_AND_GET_RESP, A_LONG),
        message_of_type(ADD_AND_GET_RESP),
    );
    assert_same_message(
        encode_long_response(GET_AND_ADD_RESP, A_LONG),
        message_of_type(GET_AND_ADD_RESP),
    );
    assert_same_message(
        encode_long_response(GET_AND_SET_RESP, A_LONG),
        message_of_type(GET_AND_SET_RESP),
    );
}

#[test]
fn atomicref_golden_requests_and_responses() {
    use codecs::atomicref::*;
    for req_type in [GET_REQ, SET_REQ, COMPARE_AND_SET_REQ, CONTAINS_REQ] {
        let dec = decode_request(req_type, &message_of_type(req_type)).unwrap();
        assert_eq!(dec.name, A_STRING);
    }
    assert_same_message(
        encode_data_response(GET_RESP, Some(A_DATA)),
        message_of_type(GET_RESP),
    );
    assert_same_message(
        encode_data_response(SET_RESP, Some(A_DATA)),
        message_of_type(SET_RESP),
    );
}

#[test]
fn cpcount_and_fencedlock_golden() {
    {
        use codecs::cpcount::*;
        for req_type in [
            CDL_GET_COUNT_REQ,
            CDL_COUNT_DOWN_REQ,
            CDL_TRY_SET_COUNT_REQ,
            SEM_INIT_REQ,
            SEM_ACQUIRE_REQ,
            SEM_RELEASE_REQ,
            SEM_DRAIN_REQ,
            SEM_AVAILABLE_REQ,
        ] {
            let dec = decode_request(req_type, &message_of_type(req_type)).unwrap();
            assert_eq!(dec.name, A_STRING);
        }
        assert_same_message(
            encode_void_response(CDL_COUNT_DOWN_RESP),
            message_of_type(CDL_COUNT_DOWN_RESP),
        );
    }

    {
        use codecs::fencedlock::*;
        for req_type in [LOCK_REQ, TRY_LOCK_REQ, UNLOCK_REQ, GET_LOCK_OWNERSHIP_REQ] {
            let dec = decode_request(req_type, &message_of_type(req_type)).unwrap();
            assert_eq!(dec.name, A_STRING);
        }
        assert_same_message(
            codecs::atomiclong::encode_long_response(LOCK_RESP, A_LONG),
            message_of_type(LOCK_RESP),
        );
        let ownership =
            decode_ownership_response(&message_of_type(GET_LOCK_OWNERSHIP_RESP)).unwrap();
        assert_eq!(ownership.0, A_LONG);
        assert_eq!(ownership.2, A_LONG);
        assert_eq!(ownership.3, A_LONG);
    }
}

#[test]
fn cpsession_cpmap_and_sql_golden() {
    {
        use codecs::cpsession::*;
        for req_type in [CREATE_REQ, CLOSE_REQ, HEARTBEAT_REQ, GENERATE_THREAD_ID_REQ] {
            assert!(decode_request(req_type, &message_of_type(req_type)).is_some());
        }
        assert_same_message(
            encode_create_response(CREATE_RESP, A_LONG, A_LONG, A_LONG),
            message_of_type(CREATE_RESP),
        );
        assert_same_message(
            encode_void_response(HEARTBEAT_RESP),
            message_of_type(HEARTBEAT_RESP),
        );
        assert_same_message(
            encode_long_response(GENERATE_THREAD_ID_RESP, A_LONG),
            message_of_type(GENERATE_THREAD_ID_RESP),
        );
    }

    {
        use codecs::cpmap::*;
        for req_type in [
            GET_REQ,
            PUT_REQ,
            SET_REQ,
            REMOVE_REQ,
            DELETE_REQ,
            CAS_REQ,
            PUT_IF_ABSENT_REQ,
        ] {
            let dec = decode_request(req_type, &message_of_type(req_type)).unwrap();
            assert_eq!(dec.name, A_STRING);
        }
    }

    let sql_exec = message_of_type(2163712);
    assert_eq!(
        codecs::sql::decode_execute_sql(&sql_exec).as_deref(),
        Some(A_STRING)
    );
    assert!(codecs::sql::decode_query_id(&sql_exec).is_some());
    assert!(codecs::sql::decode_query_id(&message_of_type(2163968)).is_some());
    assert!(codecs::sql::decode_query_id(&message_of_type(2163456)).is_some());
    assert_same_message(
        codecs::sql::encode_close_response(),
        message_of_type(2163457),
    );
}

#[test]
fn txn_golden_requests_and_responses() {
    const A_UUID: (i64, i64) = (123456789, 987654321);
    use codecs::txn::*;

    assert!(decode_transaction_create(&message_of_type(1376768)).is_some());
    assert_same_message(
        encode_transaction_create_response(A_UUID),
        message_of_type(1376769),
    );

    assert_eq!(
        decode_transaction_commit(&message_of_type(1376512)),
        Some(A_UUID)
    );
    assert_same_message(
        encode_transaction_commit_response(),
        message_of_type(1376513),
    );

    assert_eq!(
        decode_transaction_rollback(&message_of_type(1377024)),
        Some(A_UUID)
    );
    assert_same_message(
        encode_transaction_rollback_response(),
        message_of_type(1377025),
    );

    let put = decode_transactional_map_put(&message_of_type(919040)).unwrap();
    assert_eq!(put.0, A_STRING);
    assert_eq!(put.1, A_UUID);
    assert_eq!(put.2, A_DATA);
    assert_eq!(put.3, A_DATA);
    assert_same_message(
        encode_transactional_map_put_response(Some(A_DATA)),
        message_of_type(919041),
    );
}
