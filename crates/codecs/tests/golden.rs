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

#[test]
fn mc_all_40_ops_golden_requests_and_responses() {
    use codecs::mc::*;
    const A_UUID: (i64, i64) = (123_456_789, 987_654_321);
    const AN_INT: i32 = 25;
    const A_FLOAT: f32 = f32::from_bits(0x4048_f5c3); // 3.14f32 in ReferenceObjects

    let wan_ref = McWanReplicationRef {
        name: A_STRING.into(),
        merge_policy_class_name: A_STRING.into(),
        filters: Some(vec![A_STRING.into()]),
        republishing_enabled: true,
    };

    // 1. MCReadMetrics
    let req1 = message_of_type(MC_READ_METRICS_REQ);
    assert_eq!(
        decode_read_metrics_request(&req1),
        Some((Some(A_UUID), A_LONG))
    );
    assert_same_message(encode_read_metrics_request(Some(A_UUID), A_LONG), req1);
    let resp1 = message_of_type(MC_READ_METRICS_RESP);
    let elems1 = vec![(A_LONG, vec![A_BYTE])];
    assert_eq!(
        decode_read_metrics_response(&resp1),
        Some((elems1.clone(), A_LONG))
    );
    assert_same_message(encode_read_metrics_response(&elems1, A_LONG), resp1);

    // 2. MCChangeClusterState
    let req2 = message_of_type(MC_CHANGE_CLUSTER_STATE_REQ);
    assert_eq!(decode_change_cluster_state_request(&req2), Some(AN_INT));
    assert_same_message(encode_change_cluster_state_request(AN_INT), req2);
    assert_same_message(
        encode_change_cluster_state_response(),
        message_of_type(MC_CHANGE_CLUSTER_STATE_RESP),
    );

    // 3. MCGetMapConfig
    let req3 = message_of_type(MC_GET_MAP_CONFIG_REQ);
    assert_eq!(
        decode_get_map_config_request(&req3).as_deref(),
        Some(A_STRING)
    );
    assert_same_message(encode_get_map_config_request(A_STRING), req3);
    let resp3 = message_of_type(MC_GET_MAP_CONFIG_RESP);
    let cap = McCapacity {
        value: -A_LONG,
        unit: 3,
    };
    let expected_map_cfg = McMapConfigResponse {
        in_memory_format: AN_INT,
        backup_count: AN_INT,
        async_backup_count: AN_INT,
        time_to_live_seconds: AN_INT,
        max_idle_seconds: AN_INT,
        max_size: AN_INT,
        max_size_policy: AN_INT,
        read_backup_data: true,
        eviction_policy: AN_INT,
        merge_policy: A_STRING.into(),
        global_indexes: Some(vec![McIndexConfig {
            name: Some(A_STRING.into()),
            index_type: 1,
            attributes: vec![A_STRING.into()],
            bitmap_index_options: Some(McBitmapIndexOptions {
                unique_key: A_STRING.into(),
                unique_key_transformation: 1,
            }),
            btree_index_config: Some(McBTreeIndexConfig {
                page_size: cap.clone(),
                memory_tier_config: McMemoryTierConfig { capacity: cap },
            }),
        }]),
        wan_replication_ref: Some(wan_ref.clone()),
    };
    assert_eq!(
        decode_get_map_config_response(&resp3),
        Some(expected_map_cfg.clone())
    );
    assert_same_message(encode_get_map_config_response(&expected_map_cfg), resp3);

    // 4. MCUpdateMapConfig
    let req4 = message_of_type(MC_UPDATE_MAP_CONFIG_REQ);
    let expected_upd_map = McUpdateMapConfigRequest {
        map_name: A_STRING.into(),
        time_to_live_seconds: AN_INT,
        max_idle_seconds: AN_INT,
        eviction_policy: AN_INT,
        read_backup_data: true,
        max_size: AN_INT,
        max_size_policy: AN_INT,
        wan_replication_ref: Some(wan_ref),
    };
    assert_eq!(
        decode_update_map_config_request(&req4),
        Some(expected_upd_map.clone())
    );
    assert_same_message(encode_update_map_config_request(&expected_upd_map), req4);
    assert_same_message(
        encode_update_map_config_response(),
        message_of_type(MC_UPDATE_MAP_CONFIG_RESP),
    );

    // 5. MCGetMemberConfig
    let req5 = message_of_type(MC_GET_MEMBER_CONFIG_REQ);
    assert_eq!(decode_get_member_config_request(&req5), Some(()));
    assert_same_message(encode_get_member_config_request(), req5);
    let resp5 = message_of_type(MC_GET_MEMBER_CONFIG_RESP);
    assert_eq!(
        decode_get_member_config_response(&resp5).as_deref(),
        Some(A_STRING)
    );
    assert_same_message(encode_get_member_config_response(A_STRING), resp5);

    // 6. MCRunGc
    let req6 = message_of_type(MC_RUN_GC_REQ);
    assert_eq!(decode_run_gc_request(&req6), Some(()));
    assert_same_message(encode_run_gc_request(), req6);
    assert_same_message(encode_run_gc_response(), message_of_type(MC_RUN_GC_RESP));

    // 7. MCGetThreadDump
    let req7 = message_of_type(MC_GET_THREAD_DUMP_REQ);
    assert_eq!(decode_get_thread_dump_request(&req7), Some(true));
    assert_same_message(encode_get_thread_dump_request(true), req7);
    let resp7 = message_of_type(MC_GET_THREAD_DUMP_RESP);
    assert_eq!(
        decode_get_thread_dump_response(&resp7).as_deref(),
        Some(A_STRING)
    );
    assert_same_message(encode_get_thread_dump_response(A_STRING), resp7);

    // 8. MCShutdownMember
    let req8 = message_of_type(MC_SHUTDOWN_MEMBER_REQ);
    assert_eq!(decode_shutdown_member_request(&req8), Some(()));
    assert_same_message(encode_shutdown_member_request(), req8);
    assert_same_message(
        encode_shutdown_member_response(),
        message_of_type(MC_SHUTDOWN_MEMBER_RESP),
    );

    // 9. MCPromoteLiteMember
    let req9 = message_of_type(MC_PROMOTE_LITE_MEMBER_REQ);
    assert_eq!(decode_promote_lite_member_request(&req9), Some(()));
    assert_same_message(encode_promote_lite_member_request(), req9);
    assert_same_message(
        encode_promote_lite_member_response(),
        message_of_type(MC_PROMOTE_LITE_MEMBER_RESP),
    );

    // 10. MCGetSystemProperties
    let req10 = message_of_type(MC_GET_SYSTEM_PROPERTIES_REQ);
    assert_eq!(decode_get_system_properties_request(&req10), Some(()));
    assert_same_message(encode_get_system_properties_request(), req10);
    let resp10 = message_of_type(MC_GET_SYSTEM_PROPERTIES_RESP);
    let props10 = vec![(A_STRING.to_string(), A_STRING.to_string())];
    assert_eq!(
        decode_get_system_properties_response(&resp10),
        Some(props10.clone())
    );
    assert_same_message(encode_get_system_properties_response(&props10), resp10);

    // 11. MCGetTimedMemberState
    let req11 = message_of_type(MC_GET_TIMED_MEMBER_STATE_REQ);
    assert_eq!(decode_get_timed_member_state_request(&req11), Some(()));
    assert_same_message(encode_get_timed_member_state_request(), req11);
    let resp11 = message_of_type(MC_GET_TIMED_MEMBER_STATE_RESP);
    assert_eq!(
        decode_get_timed_member_state_response(&resp11).as_deref(),
        Some(A_STRING)
    );
    assert_same_message(encode_get_timed_member_state_response(A_STRING), resp11);

    // 12. MCMatchMCConfig
    let req12 = message_of_type(MC_MATCH_MC_CONFIG_REQ);
    assert_eq!(
        decode_match_mc_config_request(&req12).as_deref(),
        Some(A_STRING)
    );
    assert_same_message(encode_match_mc_config_request(A_STRING), req12);
    let resp12 = message_of_type(MC_MATCH_MC_CONFIG_RESP);
    assert_eq!(decode_match_mc_config_response(&resp12), Some(true));
    assert_same_message(encode_match_mc_config_response(true), resp12);

    // 13. MCApplyMCConfig
    let req13 = message_of_type(MC_APPLY_MC_CONFIG_REQ);
    let expected_apply = McApplyMcConfigRequest {
        e_tag: A_STRING.into(),
        client_bw_list_mode: AN_INT,
        client_bw_list_entries: vec![McClientBwListEntry {
            entry_type: 1,
            value: A_STRING.into(),
        }],
    };
    assert_eq!(
        decode_apply_mc_config_request(&req13),
        Some(expected_apply.clone())
    );
    assert_same_message(encode_apply_mc_config_request(&expected_apply), req13);
    assert_same_message(
        encode_apply_mc_config_response(),
        message_of_type(MC_APPLY_MC_CONFIG_RESP),
    );

    // 14. MCGetClusterMetadata
    let req14 = message_of_type(MC_GET_CLUSTER_METADATA_REQ);
    assert_eq!(decode_get_cluster_metadata_request(&req14), Some(()));
    assert_same_message(encode_get_cluster_metadata_request(), req14);
    let resp14 = message_of_type(MC_GET_CLUSTER_METADATA_RESP);
    let expected_meta = McClusterMetadataResponse {
        current_state: A_BYTE,
        member_version: A_STRING.into(),
        jet_version: Some(A_STRING.into()),
        cluster_time: A_LONG,
        cluster_id: Some(A_UUID),
    };
    assert_eq!(
        decode_get_cluster_metadata_response(&resp14),
        Some(expected_meta.clone())
    );
    assert_same_message(encode_get_cluster_metadata_response(&expected_meta), resp14);

    // 15. MCShutdownCluster
    let req15 = message_of_type(MC_SHUTDOWN_CLUSTER_REQ);
    assert_eq!(decode_shutdown_cluster_request(&req15), Some(()));
    assert_same_message(encode_shutdown_cluster_request(), req15);
    assert_same_message(
        encode_shutdown_cluster_response(),
        message_of_type(MC_SHUTDOWN_CLUSTER_RESP),
    );

    // 16. MCChangeClusterVersion
    let req16 = message_of_type(MC_CHANGE_CLUSTER_VERSION_REQ);
    assert_eq!(
        decode_change_cluster_version_request(&req16),
        Some((A_BYTE, A_BYTE))
    );
    assert_same_message(encode_change_cluster_version_request(A_BYTE, A_BYTE), req16);
    assert_same_message(
        encode_change_cluster_version_response(),
        message_of_type(MC_CHANGE_CLUSTER_VERSION_RESP),
    );

    // 17. MCRunScript
    let req17 = message_of_type(MC_RUN_SCRIPT_REQ);
    assert_eq!(
        decode_run_script_request(&req17),
        Some((A_STRING.into(), A_STRING.into()))
    );
    assert_same_message(encode_run_script_request(A_STRING, A_STRING), req17);
    let resp17 = message_of_type(MC_RUN_SCRIPT_RESP);
    assert_eq!(
        decode_run_script_response(&resp17),
        Some(Some(A_STRING.into()))
    );
    assert_same_message(encode_run_script_response(Some(A_STRING)), resp17);

    // 18. MCRunConsoleCommand
    let req18 = message_of_type(MC_RUN_CONSOLE_COMMAND_REQ);
    assert_eq!(
        decode_run_console_command_request(&req18),
        Some((Some(A_STRING.into()), A_STRING.into()))
    );
    assert_same_message(
        encode_run_console_command_request(Some(A_STRING), A_STRING),
        req18,
    );
    let resp18 = message_of_type(MC_RUN_CONSOLE_COMMAND_RESP);
    assert_eq!(
        decode_run_console_command_response(&resp18),
        Some(Some(A_STRING.into()))
    );
    assert_same_message(encode_run_console_command_response(Some(A_STRING)), resp18);

    // 19. MCChangeWanReplicationState
    let req19 = message_of_type(MC_CHANGE_WAN_REPLICATION_STATE_REQ);
    assert_eq!(
        decode_change_wan_replication_state_request(&req19),
        Some((A_STRING.into(), A_STRING.into(), A_BYTE))
    );
    assert_same_message(
        encode_change_wan_replication_state_request(A_STRING, A_STRING, A_BYTE),
        req19,
    );
    assert_same_message(
        encode_change_wan_replication_state_response(),
        message_of_type(MC_CHANGE_WAN_REPLICATION_STATE_RESP),
    );

    // 20. MCClearWanQueues
    let req20 = message_of_type(MC_CLEAR_WAN_QUEUES_REQ);
    assert_eq!(
        decode_clear_wan_queues_request(&req20),
        Some((A_STRING.into(), A_STRING.into()))
    );
    assert_same_message(encode_clear_wan_queues_request(A_STRING, A_STRING), req20);
    assert_same_message(
        encode_clear_wan_queues_response(),
        message_of_type(MC_CLEAR_WAN_QUEUES_RESP),
    );

    // 21. MCAddWanBatchPublisherConfig
    let req21 = message_of_type(MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_REQ);
    let expected_wan_pub = McAddWanBatchPublisherConfigRequest {
        name: A_STRING.into(),
        target_cluster: A_STRING.into(),
        publisher_id: Some(A_STRING.into()),
        endpoints: A_STRING.into(),
        queue_capacity: AN_INT,
        batch_size: AN_INT,
        batch_max_delay_millis: AN_INT,
        response_timeout_millis: AN_INT,
        ack_type: AN_INT,
        queue_full_behavior: AN_INT,
        consistency_check_strategy: Some(A_BYTE),
    };
    assert_eq!(
        decode_add_wan_batch_publisher_config_request(&req21),
        Some(expected_wan_pub.clone())
    );
    assert_same_message(
        encode_add_wan_batch_publisher_config_request(&expected_wan_pub),
        req21,
    );
    let resp21 = message_of_type(MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_RESP);
    let s_list = vec![A_STRING.to_string()];
    assert_eq!(
        decode_add_wan_batch_publisher_config_response(&resp21),
        Some((s_list.clone(), s_list.clone()))
    );
    assert_same_message(
        encode_add_wan_batch_publisher_config_response(&s_list, &s_list),
        resp21,
    );

    // 22. MCWanSyncMap
    let req22 = message_of_type(MC_WAN_SYNC_MAP_REQ);
    assert_eq!(
        decode_wan_sync_map_request(&req22),
        Some((
            A_STRING.into(),
            A_STRING.into(),
            AN_INT,
            Some(A_STRING.into())
        ))
    );
    assert_same_message(
        encode_wan_sync_map_request(A_STRING, A_STRING, AN_INT, Some(A_STRING)),
        req22,
    );
    let resp22 = message_of_type(MC_WAN_SYNC_MAP_RESP);
    assert_eq!(decode_wan_sync_map_response(&resp22), Some(Some(A_UUID)));
    assert_same_message(encode_wan_sync_map_response(Some(A_UUID)), resp22);

    // 23. MCCheckWanConsistency
    let req23 = message_of_type(MC_CHECK_WAN_CONSISTENCY_REQ);
    assert_eq!(
        decode_check_wan_consistency_request(&req23),
        Some((A_STRING.into(), A_STRING.into(), A_STRING.into()))
    );
    assert_same_message(
        encode_check_wan_consistency_request(A_STRING, A_STRING, A_STRING),
        req23,
    );
    let resp23 = message_of_type(MC_CHECK_WAN_CONSISTENCY_RESP);
    assert_eq!(
        decode_check_wan_consistency_response(&resp23),
        Some(Some(A_UUID))
    );
    assert_same_message(encode_check_wan_consistency_response(Some(A_UUID)), resp23);

    // 24. MCPollMCEvents
    let req24 = message_of_type(MC_POLL_MC_EVENTS_REQ);
    assert_eq!(decode_poll_mc_events_request(&req24), Some(()));
    assert_same_message(encode_poll_mc_events_request(), req24);
    let resp24 = message_of_type(MC_POLL_MC_EVENTS_RESP);
    let events24 = vec![McEvent {
        timestamp: A_LONG,
        event_type: AN_INT,
        data_json: A_STRING.into(),
    }];
    assert_eq!(
        decode_poll_mc_events_response(&resp24),
        Some(events24.clone())
    );
    assert_same_message(encode_poll_mc_events_response(&events24), resp24);

    // 25. MCGetCPMembers
    let req25 = message_of_type(MC_GET_CP_MEMBERS_REQ);
    assert_eq!(decode_get_cp_members_request(&req25), Some(()));
    assert_same_message(encode_get_cp_members_request(), req25);
    let resp25 = message_of_type(MC_GET_CP_MEMBERS_RESP);
    let pairs25 = vec![(Some(A_UUID), Some(A_UUID))];
    assert_eq!(
        decode_get_cp_members_response(&resp25),
        Some(pairs25.clone())
    );
    assert_same_message(encode_get_cp_members_response(&pairs25), resp25);

    // 26. MCPromoteToCPMember
    let req26 = message_of_type(MC_PROMOTE_TO_CP_MEMBER_REQ);
    assert_eq!(decode_promote_to_cp_member_request(&req26), Some(()));
    assert_same_message(encode_promote_to_cp_member_request(), req26);
    assert_same_message(
        encode_promote_to_cp_member_response(),
        message_of_type(MC_PROMOTE_TO_CP_MEMBER_RESP),
    );

    // 27. MCRemoveCPMember
    let req27 = message_of_type(MC_REMOVE_CP_MEMBER_REQ);
    assert_eq!(decode_remove_cp_member_request(&req27), Some(Some(A_UUID)));
    assert_same_message(encode_remove_cp_member_request(Some(A_UUID)), req27);
    assert_same_message(
        encode_remove_cp_member_response(),
        message_of_type(MC_REMOVE_CP_MEMBER_RESP),
    );

    // 28. MCResetCPSubsystem
    let req28 = message_of_type(MC_RESET_CP_SUBSYSTEM_REQ);
    assert_eq!(decode_reset_cp_subsystem_request(&req28), Some(()));
    assert_same_message(encode_reset_cp_subsystem_request(), req28);
    assert_same_message(
        encode_reset_cp_subsystem_response(),
        message_of_type(MC_RESET_CP_SUBSYSTEM_RESP),
    );

    // 29. MCTriggerPartialStart
    let req29 = message_of_type(MC_TRIGGER_PARTIAL_START_REQ);
    assert_eq!(decode_trigger_partial_start_request(&req29), Some(()));
    assert_same_message(encode_trigger_partial_start_request(), req29);
    let resp29 = message_of_type(MC_TRIGGER_PARTIAL_START_RESP);
    assert_eq!(decode_trigger_partial_start_response(&resp29), Some(true));
    assert_same_message(encode_trigger_partial_start_response(true), resp29);

    // 30. MCTriggerForceStart
    let req30 = message_of_type(MC_TRIGGER_FORCE_START_REQ);
    assert_eq!(decode_trigger_force_start_request(&req30), Some(()));
    assert_same_message(encode_trigger_force_start_request(), req30);
    let resp30 = message_of_type(MC_TRIGGER_FORCE_START_RESP);
    assert_eq!(decode_trigger_force_start_response(&resp30), Some(true));
    assert_same_message(encode_trigger_force_start_response(true), resp30);

    // 31. MCTriggerHotRestartBackup
    let req31 = message_of_type(MC_TRIGGER_HOT_RESTART_BACKUP_REQ);
    assert_eq!(decode_trigger_hot_restart_backup_request(&req31), Some(()));
    assert_same_message(encode_trigger_hot_restart_backup_request(), req31);
    assert_same_message(
        encode_trigger_hot_restart_backup_response(),
        message_of_type(MC_TRIGGER_HOT_RESTART_BACKUP_RESP),
    );

    // 32. MCInterruptHotRestartBackup
    let req32 = message_of_type(MC_INTERRUPT_HOT_RESTART_BACKUP_REQ);
    assert_eq!(
        decode_interrupt_hot_restart_backup_request(&req32),
        Some(())
    );
    assert_same_message(encode_interrupt_hot_restart_backup_request(), req32);
    assert_same_message(
        encode_interrupt_hot_restart_backup_response(),
        message_of_type(MC_INTERRUPT_HOT_RESTART_BACKUP_RESP),
    );

    // 33. MCResetQueueAgeStatistics
    let req33 = message_of_type(MC_RESET_QUEUE_AGE_STATISTICS_REQ);
    assert_eq!(
        decode_reset_queue_age_statistics_request(&req33).as_deref(),
        Some(A_STRING)
    );
    assert_same_message(encode_reset_queue_age_statistics_request(A_STRING), req33);
    assert_same_message(
        encode_reset_queue_age_statistics_response(),
        message_of_type(MC_RESET_QUEUE_AGE_STATISTICS_RESP),
    );

    // 34. MCReloadConfig
    let req34 = message_of_type(MC_RELOAD_CONFIG_REQ);
    assert_eq!(decode_reload_config_request(&req34), Some(()));
    assert_same_message(encode_reload_config_request(), req34);
    let resp34 = message_of_type(MC_RELOAD_CONFIG_RESP);
    assert_eq!(decode_reload_config_response(&resp34), Some(Some(A_UUID)));
    assert_same_message(encode_reload_config_response(Some(A_UUID)), resp34);

    // 35. MCUpdateConfig
    let req35 = message_of_type(MC_UPDATE_CONFIG_REQ);
    assert_eq!(
        decode_update_config_request(&req35).as_deref(),
        Some(A_STRING)
    );
    assert_same_message(encode_update_config_request(A_STRING), req35);
    let resp35 = message_of_type(MC_UPDATE_CONFIG_RESP);
    assert_eq!(decode_update_config_response(&resp35), Some(Some(A_UUID)));
    assert_same_message(encode_update_config_response(Some(A_UUID)), resp35);

    // 36. MCForceCloseCPSession
    let req36 = message_of_type(MC_FORCE_CLOSE_CP_SESSION_REQ);
    assert_eq!(
        decode_force_close_cp_session_request(&req36),
        Some((A_STRING.into(), A_LONG))
    );
    assert_same_message(
        encode_force_close_cp_session_request(A_STRING, A_LONG),
        req36,
    );
    let resp36 = message_of_type(MC_FORCE_CLOSE_CP_SESSION_RESP);
    assert_eq!(decode_force_close_cp_session_response(&resp36), Some(true));
    assert_same_message(encode_force_close_cp_session_response(true), resp36);

    // 37. MCDemoteDataMember
    let req37 = message_of_type(MC_DEMOTE_DATA_MEMBER_REQ);
    assert_eq!(decode_demote_data_member_request(&req37), Some(()));
    assert_same_message(encode_demote_data_member_request(), req37);
    assert_same_message(
        encode_demote_data_member_response(),
        message_of_type(MC_DEMOTE_DATA_MEMBER_RESP),
    );

    // 38. MCOp38GetClusterName
    let req38 = message_of_type(MC_OP38_GET_CLUSTER_NAME_REQ);
    assert_eq!(decode_op38_get_cluster_name_request(&req38), Some(()));
    assert_same_message(encode_op38_get_cluster_name_request(), req38);
    let resp38 = message_of_type(MC_OP38_GET_CLUSTER_NAME_RESP);
    assert_eq!(
        decode_op38_get_cluster_name_response(&resp38).as_deref(),
        Some(A_STRING)
    );
    assert_same_message(encode_op38_get_cluster_name_response(A_STRING), resp38);

    // 39. MCUpdateDiagnosticsConfig
    let diag_cfg = McDiagnosticsConfig {
        enabled: true,
        include_epoch_time: true,
        max_rolled_file_size_mb: A_FLOAT,
        max_rolled_file_count: AN_INT,
        auto_off_duration_minutes: AN_INT,
        file_name_prefix: Some(A_STRING.into()),
        output_type: A_STRING.into(),
        log_directory: Some(A_STRING.into()),
        properties: vec![(A_STRING.into(), A_STRING.into())],
    };
    let req39 = message_of_type(MC_UPDATE_DIAGNOSTICS_CONFIG_REQ);
    assert_eq!(
        decode_update_diagnostics_config_request(&req39),
        Some(diag_cfg.clone())
    );
    assert_same_message(encode_update_diagnostics_config_request(&diag_cfg), req39);
    assert_same_message(
        encode_update_diagnostics_config_response(),
        message_of_type(MC_UPDATE_DIAGNOSTICS_CONFIG_RESP),
    );

    // 40. MCGetDiagnosticsConfig
    let req40 = message_of_type(MC_GET_DIAGNOSTICS_CONFIG_REQ);
    assert_eq!(decode_get_diagnostics_config_request(&req40), Some(()));
    assert_same_message(encode_get_diagnostics_config_request(), req40);
    let resp40 = message_of_type(MC_GET_DIAGNOSTICS_CONFIG_RESP);
    let expected_diag_resp = McDiagnosticsConfigResponse {
        config: diag_cfg,
        is_configured: true,
    };
    assert_eq!(
        decode_get_diagnostics_config_response(&resp40),
        Some(expected_diag_resp.clone())
    );
    assert_same_message(
        encode_get_diagnostics_config_response(&expected_diag_resp),
        resp40,
    );
}

#[test]
fn replicated_map_all_ops_golden_roundtrip() {
    use codecs::replicated_map::*;
    const A_UUID: (i64, i64) = (123_456_789, 987_654_321);
    const AN_INT: i32 = 25;

    // Put (with TTL)
    let put_req = message_of_type(REPLICATED_MAP_PUT_REQ);
    let dec_put = decode_put(&put_req).unwrap();
    assert_eq!(dec_put.name, A_STRING);
    assert_eq!(dec_put.key, A_DATA);
    assert_eq!(dec_put.value, A_DATA);
    assert_eq!(dec_put.ttl, A_LONG);
    assert_same_message(
        encode_put_request(A_STRING, A_DATA, A_DATA, A_LONG),
        put_req,
    );
    assert_same_message(
        codecs::map::data_response(REPLICATED_MAP_PUT_RESP, Some(A_DATA)),
        message_of_type(REPLICATED_MAP_PUT_RESP),
    );

    // PutAll
    let pa_req = message_of_type(REPLICATED_MAP_PUT_ALL_REQ);
    let (pa_name, pa_entries) = decode_put_all(&pa_req).unwrap();
    assert_eq!(pa_name, A_STRING);
    assert_eq!(pa_entries, vec![(A_DATA.to_vec(), A_DATA.to_vec())]);
    assert_same_message(encode_put_all_request(A_STRING, &pa_entries), pa_req);
    assert_same_message(
        encode_empty_response(REPLICATED_MAP_PUT_ALL_RESP),
        message_of_type(REPLICATED_MAP_PUT_ALL_RESP),
    );

    // AddEntryListenerToKeyWithPredicate
    let req_kp = message_of_type(REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_REQ);
    assert_eq!(
        decode_add_entry_listener_to_key_with_predicate(&req_kp),
        Some((A_STRING.into(), A_DATA.to_vec(), A_DATA.to_vec(), true))
    );
    assert_same_message(
        encode_add_entry_listener_to_key_with_predicate_request(A_STRING, A_DATA, A_DATA, true),
        req_kp,
    );
    assert_same_message(
        encode_uuid_response(
            REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_RESP,
            Some(A_UUID),
        ),
        message_of_type(REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_RESP),
    );

    // AddEntryListenerWithPredicate
    let req_p = message_of_type(REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_REQ);
    assert_eq!(
        decode_add_entry_listener_with_predicate(&req_p),
        Some((A_STRING.into(), A_DATA.to_vec(), true))
    );
    assert_same_message(
        encode_add_entry_listener_with_predicate_request(A_STRING, A_DATA, true),
        req_p,
    );
    assert_same_message(
        encode_uuid_response(
            REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_RESP,
            Some(A_UUID),
        ),
        message_of_type(REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_RESP),
    );

    // AddEntryListenerToKey
    let req_k = message_of_type(REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_REQ);
    assert_eq!(
        decode_add_entry_listener_to_key(&req_k),
        Some((A_STRING.into(), A_DATA.to_vec(), true))
    );
    assert_same_message(
        encode_add_entry_listener_to_key_request(A_STRING, A_DATA, true),
        req_k,
    );
    assert_same_message(
        encode_uuid_response(REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_RESP, Some(A_UUID)),
        message_of_type(REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_RESP),
    );

    // AddEntryListener
    let req_l = message_of_type(REPLICATED_MAP_ADD_ENTRY_LISTENER_REQ);
    assert_eq!(
        decode_add_entry_listener(&req_l),
        Some((A_STRING.into(), true))
    );
    assert_same_message(encode_add_entry_listener_request(A_STRING, true), req_l);
    assert_same_message(
        encode_uuid_response(REPLICATED_MAP_ADD_ENTRY_LISTENER_RESP, Some(A_UUID)),
        message_of_type(REPLICATED_MAP_ADD_ENTRY_LISTENER_RESP),
    );

    // RemoveEntryListener
    let req_rm = message_of_type(REPLICATED_MAP_REMOVE_ENTRY_LISTENER_REQ);
    assert_eq!(
        decode_remove_entry_listener(&req_rm),
        Some((A_STRING.into(), Some(A_UUID)))
    );
    assert_same_message(
        encode_remove_entry_listener_request(A_STRING, Some(A_UUID)),
        req_rm,
    );
    assert_same_message(
        encode_bool_response(REPLICATED_MAP_REMOVE_ENTRY_LISTENER_RESP, true),
        message_of_type(REPLICATED_MAP_REMOVE_ENTRY_LISTENER_RESP),
    );

    // AddNearCacheEntryListener
    let req_nc = message_of_type(REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_REQ);
    assert_eq!(
        decode_add_near_cache_entry_listener(&req_nc),
        Some((A_STRING.into(), true, true))
    );
    assert_same_message(
        encode_add_near_cache_entry_listener_request(A_STRING, true, true),
        req_nc,
    );
    assert_same_message(
        encode_uuid_response(
            REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_RESP,
            Some(A_UUID),
        ),
        message_of_type(REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_RESP),
    );

    // Entry events across all 5 listener variants
    for ev_type in [
        REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_EVENT,
        REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_EVENT,
        REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_EVENT,
        REPLICATED_MAP_ADD_ENTRY_LISTENER_EVENT,
        REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_EVENT,
    ] {
        let ev_msg = message_of_type(ev_type);
        let dec = decode_entry_event(&ev_msg).unwrap();
        assert_eq!(dec.event_type, AN_INT);
        assert_eq!(dec.uuid, Some(A_UUID));
        assert_eq!(dec.number_of_affected_entries, AN_INT);
        assert_eq!(dec.key.as_deref(), Some(A_DATA));
        assert_eq!(dec.value.as_deref(), Some(A_DATA));
        assert_eq!(dec.old_value.as_deref(), Some(A_DATA));
        assert_eq!(dec.merging_value.as_deref(), Some(A_DATA));
        assert_same_message(
            encode_entry_event_frames(&EntryEvent {
                event_msg_type: ev_type,
                corr: 0,
                event_type: AN_INT,
                uuid: Some(A_UUID),
                number_of_affected_entries: AN_INT,
                key: Some(A_DATA),
                value: Some(A_DATA),
                old_value: Some(A_DATA),
                merging_value: Some(A_DATA),
            }),
            ev_msg,
        );
    }
}

#[test]
fn cache_all_ops_golden_roundtrip() {
    use codecs::cache::*;
    const A_UUID: (i64, i64) = (123_456_789, 987_654_321);
    const AN_INT: i32 = 25;

    // AddEntryListener + CacheEventData event
    let req_ael = message_of_type(CACHE_ADD_ENTRY_LISTENER_REQ);
    assert_eq!(
        decode_add_entry_listener(&req_ael),
        Some((A_STRING.into(), true))
    );
    assert_same_message(encode_add_entry_listener_request(A_STRING, true), req_ael);
    assert_same_message(
        encode_uuid_response(CACHE_ADD_ENTRY_LISTENER_RESP, Some(A_UUID)),
        message_of_type(CACHE_ADD_ENTRY_LISTENER_RESP),
    );
    let ev_ael = message_of_type(CACHE_ADD_ENTRY_LISTENER_EVENT);
    let (outer_t, comp_id, evs) = decode_cache_entry_event(&ev_ael).unwrap();
    assert_eq!(outer_t, AN_INT);
    assert_eq!(comp_id, AN_INT);
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0].name, A_STRING);
    assert_eq!(evs[0].key, A_DATA);
    assert_same_message(
        encode_cache_entry_event_frames(0, outer_t, comp_id, &evs),
        ev_ael,
    );

    // Clear, Destroy, Size
    let req_clr = message_of_type(CACHE_CLEAR_REQ);
    assert_eq!(decode_name_only(&req_clr).as_deref(), Some(A_STRING));
    assert_same_message(encode_name_only_request(CACHE_CLEAR_REQ, A_STRING), req_clr);
    assert_same_message(
        encode_empty_response(CACHE_CLEAR_RESP),
        message_of_type(CACHE_CLEAR_RESP),
    );

    let req_dst = message_of_type(CACHE_DESTROY_REQ);
    assert_eq!(decode_name_only(&req_dst).as_deref(), Some(A_STRING));
    assert_same_message(
        encode_name_only_request(CACHE_DESTROY_REQ, A_STRING),
        req_dst,
    );
    assert_same_message(
        encode_empty_response(CACHE_DESTROY_RESP),
        message_of_type(CACHE_DESTROY_RESP),
    );

    let req_sz = message_of_type(CACHE_SIZE_REQ);
    assert_eq!(decode_name_only(&req_sz).as_deref(), Some(A_STRING));
    assert_same_message(encode_name_only_request(CACHE_SIZE_REQ, A_STRING), req_sz);
    assert_same_message(
        encode_int_response(CACHE_SIZE_RESP, AN_INT),
        message_of_type(CACHE_SIZE_RESP),
    );

    // RemoveAllKeys, RemoveAll, ContainsKey
    let req_rak = message_of_type(CACHE_REMOVE_ALL_KEYS_REQ);
    let (rak_n, rak_ks, rak_cid) = decode_remove_all_keys(&req_rak).unwrap();
    assert_eq!(rak_n, A_STRING);
    assert_eq!(rak_ks, vec![A_DATA.to_vec()]);
    assert_eq!(rak_cid, AN_INT);
    assert_same_message(
        encode_remove_all_keys_request(A_STRING, &rak_ks, AN_INT),
        req_rak,
    );
    assert_same_message(
        encode_empty_response(CACHE_REMOVE_ALL_RESP),
        message_of_type(CACHE_REMOVE_ALL_RESP),
    );

    let req_ra = message_of_type(CACHE_REMOVE_ALL_REQ);
    assert_eq!(decode_remove_all(&req_ra), Some((A_STRING.into(), AN_INT)));
    assert_same_message(encode_remove_all_request(A_STRING, AN_INT), req_ra);
    assert_same_message(
        encode_empty_response(CACHE_REMOVE_ALL_KEYS_RESP),
        message_of_type(CACHE_REMOVE_ALL_KEYS_RESP),
    );

    let req_ck = message_of_type(CACHE_CONTAINS_KEY_REQ);
    assert_eq!(
        decode_contains_key(&req_ck),
        Some((A_STRING.into(), A_DATA.to_vec()))
    );
    assert_same_message(encode_contains_key_request(A_STRING, A_DATA), req_ck);
    assert_same_message(
        encode_bool_response(CACHE_CONTAINS_KEY_RESP, true),
        message_of_type(CACHE_CONTAINS_KEY_RESP),
    );

    // CreateConfig & GetConfig (full 55-frame CacheConfigHolder)
    let req_cc = message_of_type(CACHE_CREATE_CONFIG_REQ);
    let (create_others, holder) = decode_create_config(&req_cc).unwrap();
    assert!(create_others);
    assert_eq!(holder.name, A_STRING);
    assert_same_message(encode_create_config_request(true, &holder), req_cc);
    assert_same_message(
        encode_cache_config_response(CACHE_CREATE_CONFIG_RESP, Some(&holder)),
        message_of_type(CACHE_CREATE_CONFIG_RESP),
    );

    let req_gc = message_of_type(CACHE_GET_CONFIG_REQ);
    assert_eq!(
        decode_get_config(&req_gc),
        Some((A_STRING.into(), A_STRING.into()))
    );
    assert_same_message(encode_get_config_request(A_STRING, A_STRING), req_gc);
    assert_same_message(
        encode_cache_config_response(CACHE_GET_CONFIG_RESP, Some(&holder)),
        message_of_type(CACHE_GET_CONFIG_RESP),
    );

    // Get, Put, Remove (verifying fixed 13/13/14-byte initial frames!)
    let req_get = message_of_type(CACHE_GET_REQ);
    assert_eq!(
        decode_cache_get_with_expiry(&req_get),
        Some(CacheGetRequest {
            name: A_STRING.into(),
            key: A_DATA.to_vec(),
            expiry_policy: Some(A_DATA.to_vec()),
        })
    );
    assert_same_message(
        encode_cache_get_request(A_STRING, A_DATA, Some(A_DATA)),
        req_get,
    );
    assert_same_message(
        encode_cache_get_response(Some(A_DATA)),
        message_of_type(CACHE_GET_RESP),
    );

    let req_put = message_of_type(CACHE_PUT_REQ);
    assert_eq!(
        decode_cache_put_with_expiry(&req_put),
        Some(CachePutRequest {
            name: A_STRING.into(),
            key: A_DATA.to_vec(),
            value: A_DATA.to_vec(),
            get: true,
            completion_id: AN_INT,
            expiry_policy: Some(A_DATA.to_vec()),
        })
    );
    assert_same_message(
        encode_cache_put_request(A_STRING, A_DATA, A_DATA, Some(A_DATA), true, AN_INT),
        req_put,
    );
    assert_same_message(
        encode_cache_put_response(Some(A_DATA)),
        message_of_type(CACHE_PUT_RESP),
    );

    let req_rem = message_of_type(CACHE_REMOVE_REQ);
    assert_eq!(
        decode_cache_remove_full(&req_rem),
        Some(CacheRemoveRequest {
            name: A_STRING.into(),
            key: A_DATA.to_vec(),
            current_value: Some(A_DATA.to_vec()),
            completion_id: AN_INT,
        })
    );
    assert_same_message(
        encode_cache_remove_request(A_STRING, A_DATA, Some(A_DATA), AN_INT),
        req_rem,
    );
    assert_same_message(
        encode_cache_remove_response(true),
        message_of_type(CACHE_REMOVE_RESP),
    );

    // GetAll, GetAndRemove, GetAndReplace, PutIfAbsent, Replace, PutAll
    let req_ga = message_of_type(CACHE_GET_ALL_REQ);
    assert_eq!(
        decode_get_all(&req_ga),
        Some(CacheGetAllRequest {
            name: A_STRING.into(),
            keys: vec![A_DATA.to_vec()],
            expiry_policy: Some(A_DATA.to_vec()),
        })
    );
    assert_same_message(
        encode_get_all_request(A_STRING, &[A_DATA.to_vec()], Some(A_DATA)),
        req_ga,
    );
    assert_same_message(
        codecs::map::encode_entry_list_response(
            CACHE_GET_ALL_RESP,
            &[(A_DATA.to_vec(), A_DATA.to_vec())],
        ),
        message_of_type(CACHE_GET_ALL_RESP),
    );

    let req_gar = message_of_type(CACHE_GET_AND_REMOVE_REQ);
    assert_eq!(
        decode_get_and_remove(&req_gar),
        Some((A_STRING.into(), A_DATA.to_vec(), AN_INT))
    );
    assert_same_message(
        encode_get_and_remove_request(A_STRING, A_DATA, AN_INT),
        req_gar,
    );
    assert_same_message(
        encode_nullable_data_response(CACHE_GET_AND_REMOVE_RESP, Some(A_DATA)),
        message_of_type(CACHE_GET_AND_REMOVE_RESP),
    );

    let req_garp = message_of_type(CACHE_GET_AND_REPLACE_REQ);
    assert_eq!(
        decode_get_and_replace(&req_garp),
        Some(CacheGetAndReplaceRequest {
            name: A_STRING.into(),
            key: A_DATA.to_vec(),
            value: A_DATA.to_vec(),
            expiry_policy: Some(A_DATA.to_vec()),
            completion_id: AN_INT,
        })
    );
    assert_same_message(
        encode_get_and_replace_request(A_STRING, A_DATA, A_DATA, Some(A_DATA), AN_INT),
        req_garp,
    );
    assert_same_message(
        encode_nullable_data_response(CACHE_GET_AND_REPLACE_RESP, Some(A_DATA)),
        message_of_type(CACHE_GET_AND_REPLACE_RESP),
    );

    let req_pia = message_of_type(CACHE_PUT_IF_ABSENT_REQ);
    assert_eq!(
        decode_put_if_absent(&req_pia),
        Some(CachePutIfAbsentRequest {
            name: A_STRING.into(),
            key: A_DATA.to_vec(),
            value: A_DATA.to_vec(),
            expiry_policy: Some(A_DATA.to_vec()),
            completion_id: AN_INT,
        })
    );
    assert_same_message(
        encode_put_if_absent_request(A_STRING, A_DATA, A_DATA, Some(A_DATA), AN_INT),
        req_pia,
    );
    assert_same_message(
        encode_bool_response(CACHE_PUT_IF_ABSENT_RESP, true),
        message_of_type(CACHE_PUT_IF_ABSENT_RESP),
    );

    let req_rep = message_of_type(CACHE_REPLACE_REQ);
    assert_eq!(
        decode_replace(&req_rep),
        Some(CacheReplaceRequest {
            name: A_STRING.into(),
            key: A_DATA.to_vec(),
            old_value: Some(A_DATA.to_vec()),
            new_value: A_DATA.to_vec(),
            expiry_policy: Some(A_DATA.to_vec()),
            completion_id: AN_INT,
        })
    );
    assert_same_message(
        encode_replace_request(A_STRING, A_DATA, Some(A_DATA), A_DATA, Some(A_DATA), AN_INT),
        req_rep,
    );
    assert_same_message(
        encode_nullable_data_response(CACHE_REPLACE_RESP, Some(A_DATA)),
        message_of_type(CACHE_REPLACE_RESP),
    );

    let req_pa = message_of_type(CACHE_PUT_ALL_REQ);
    assert_eq!(
        decode_put_all(&req_pa),
        Some(CachePutAllRequest {
            name: A_STRING.into(),
            entries: vec![(A_DATA.to_vec(), A_DATA.to_vec())],
            expiry_policy: Some(A_DATA.to_vec()),
            completion_id: AN_INT,
        })
    );
    assert_same_message(
        encode_put_all_request(
            A_STRING,
            &[(A_DATA.to_vec(), A_DATA.to_vec())],
            Some(A_DATA),
            AN_INT,
        ),
        req_pa,
    );
    assert_same_message(
        encode_empty_response(CACHE_PUT_ALL_RESP),
        message_of_type(CACHE_PUT_ALL_RESP),
    );

    // Iterate, IterateEntries, ListenerRegistration, RemoveEntryListener, RemoveInvalidationListener
    let req_it = message_of_type(CACHE_ITERATE_REQ);
    assert_eq!(
        decode_iterate_request(&req_it),
        Some(CacheIterateRequest {
            name: A_STRING.into(),
            pointers: vec![(AN_INT, AN_INT)],
            batch: AN_INT,
        })
    );
    assert_same_message(
        encode_iterate_request(CACHE_ITERATE_REQ, A_STRING, &[(AN_INT, AN_INT)], AN_INT),
        req_it,
    );
    assert_same_message(
        encode_iterate_keys_response(&[(AN_INT, AN_INT)], &[A_DATA.to_vec()]),
        message_of_type(CACHE_ITERATE_RESP),
    );

    let req_ite = message_of_type(CACHE_ITERATE_ENTRIES_REQ);
    assert_eq!(
        decode_iterate_request(&req_ite),
        Some(CacheIterateRequest {
            name: A_STRING.into(),
            pointers: vec![(AN_INT, AN_INT)],
            batch: AN_INT,
        })
    );
    assert_same_message(
        encode_iterate_request(
            CACHE_ITERATE_ENTRIES_REQ,
            A_STRING,
            &[(AN_INT, AN_INT)],
            AN_INT,
        ),
        req_ite,
    );
    assert_same_message(
        encode_iterate_entries_response(&[(AN_INT, AN_INT)], &[(A_DATA.to_vec(), A_DATA.to_vec())]),
        message_of_type(CACHE_ITERATE_ENTRIES_RESP),
    );

    let req_lr = message_of_type(CACHE_LISTENER_REGISTRATION_REQ);
    assert_eq!(
        decode_listener_registration(&req_lr),
        Some(CacheListenerRegRequest {
            name: A_STRING.into(),
            should_register: true,
            uuid: Some(A_UUID),
            listener_config: Some(A_DATA.to_vec()),
        })
    );
    assert_same_message(
        encode_listener_registration_request(A_STRING, true, Some(A_UUID), Some(A_DATA)),
        req_lr,
    );
    assert_same_message(
        encode_empty_response(CACHE_LISTENER_REGISTRATION_RESP),
        message_of_type(CACHE_LISTENER_REGISTRATION_RESP),
    );

    let req_rel = message_of_type(CACHE_REMOVE_ENTRY_LISTENER_REQ);
    assert_eq!(
        decode_remove_listener(&req_rel),
        Some((A_STRING.into(), Some(A_UUID)))
    );
    assert_same_message(
        encode_remove_listener_request(CACHE_REMOVE_ENTRY_LISTENER_REQ, A_STRING, Some(A_UUID)),
        req_rel,
    );
    assert_same_message(
        encode_bool_response(CACHE_REMOVE_ENTRY_LISTENER_RESP, true),
        message_of_type(CACHE_REMOVE_ENTRY_LISTENER_RESP),
    );

    let req_ril = message_of_type(CACHE_REMOVE_INVALIDATION_LISTENER_REQ);
    assert_eq!(
        decode_remove_listener(&req_ril),
        Some((A_STRING.into(), Some(A_UUID)))
    );
    assert_same_message(
        encode_remove_listener_request(
            CACHE_REMOVE_INVALIDATION_LISTENER_REQ,
            A_STRING,
            Some(A_UUID),
        ),
        req_ril,
    );
    assert_same_message(
        encode_bool_response(CACHE_REMOVE_INVALIDATION_LISTENER_RESP, true),
        message_of_type(CACHE_REMOVE_INVALIDATION_LISTENER_RESP),
    );

    // NearCacheInvalidationListener, event 1252610, FetchNearCacheInvalidationMetadata, SetExpiryPolicy
    let req_nc = message_of_type(CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_REQ);
    assert_eq!(
        decode_add_near_cache_invalidation_listener(&req_nc),
        Some((A_STRING.into(), true))
    );
    assert_same_message(
        encode_add_near_cache_invalidation_listener_request(A_STRING, true),
        req_nc,
    );
    assert_same_message(
        encode_uuid_response(
            CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_RESP,
            Some(A_UUID),
        ),
        message_of_type(CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_RESP),
    );
    assert_same_message(
        encode_near_cache_invalidation_event_frames(
            0,
            Some(A_UUID),
            Some(A_UUID),
            A_LONG,
            A_STRING,
            Some(A_DATA),
        ),
        message_of_type(CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER_EVENT),
    );

    let req_fm = message_of_type(CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA_REQ);
    assert_eq!(
        decode_fetch_near_cache_metadata(&req_fm),
        Some(NearCacheMetadataRequest {
            uuid: Some(A_UUID),
            names: vec![A_STRING.into()],
        })
    );
    assert_same_message(
        encode_fetch_near_cache_metadata_request(Some(A_UUID), &[A_STRING.into()]),
        req_fm,
    );
    assert_same_message(
        encode_fetch_near_cache_metadata_response(
            &[(A_STRING.into(), vec![(AN_INT, A_LONG)])],
            &[(AN_INT, Some(A_UUID))],
        ),
        message_of_type(CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA_RESP),
    );

    let req_sep = message_of_type(CACHE_SET_EXPIRY_POLICY_REQ);
    assert_eq!(
        decode_set_expiry_policy(&req_sep),
        Some((A_STRING.into(), vec![A_DATA.to_vec()], A_DATA.to_vec()))
    );
    assert_same_message(
        encode_set_expiry_policy_request(A_STRING, &[A_DATA.to_vec()], A_DATA),
        req_sep,
    );
    assert_same_message(
        encode_bool_response(CACHE_SET_EXPIRY_POLICY_RESP, true),
        message_of_type(CACHE_SET_EXPIRY_POLICY_RESP),
    );
}

#[test]
fn topic_and_ringbuffer_all_ops_golden_roundtrip() {
    use codecs::topic_rb::*;
    const A_UUID: (i64, i64) = (123_456_789, 987_654_321);
    const AN_INT: i32 = 25;

    // Topic RemoveMessageListener & PublishAll
    let req_trm = message_of_type(TOPIC_REMOVE_MESSAGE_LISTENER_REQ);
    assert_eq!(
        decode_topic_remove_message_listener(&req_trm),
        Some((A_STRING.into(), Some(A_UUID)))
    );
    assert_same_message(
        encode_topic_remove_message_listener_request(A_STRING, Some(A_UUID)),
        req_trm,
    );
    assert_same_message(
        codecs::map::bool_response(TOPIC_REMOVE_MESSAGE_LISTENER_RESP, true),
        message_of_type(TOPIC_REMOVE_MESSAGE_LISTENER_RESP),
    );

    let req_tpa = message_of_type(TOPIC_PUBLISH_ALL_REQ);
    assert_eq!(
        decode_topic_publish_all(&req_tpa),
        Some((A_STRING.into(), vec![A_DATA.to_vec()]))
    );
    assert_same_message(
        encode_topic_publish_all_request(A_STRING, &[A_DATA.to_vec()]),
        req_tpa,
    );
    assert_same_message(
        codecs::cache::encode_empty_response(TOPIC_PUBLISH_ALL_RESP),
        message_of_type(TOPIC_PUBLISH_ALL_RESP),
    );

    // Ringbuffer RemainingCapacity, Add, ReadOne, AddAll, ReadMany
    let req_rc = message_of_type(RINGBUFFER_REMAINING_CAPACITY_REQ);
    assert_eq!(codecs::map::decode_name(&req_rc).as_deref(), Some(A_STRING));
    assert_same_message(
        codecs::map::long_response(RINGBUFFER_REMAINING_CAPACITY_RESP, A_LONG),
        message_of_type(RINGBUFFER_REMAINING_CAPACITY_RESP),
    );

    let req_rba = message_of_type(RINGBUFFER_ADD_REQ);
    assert_eq!(
        decode_rb_add(&req_rba),
        Some((A_STRING.into(), A_DATA.to_vec(), AN_INT))
    );
    assert_same_message(encode_rb_add_request(A_STRING, A_DATA, AN_INT), req_rba);
    assert_same_message(
        codecs::map::long_response(RINGBUFFER_ADD_RESP, A_LONG),
        message_of_type(RINGBUFFER_ADD_RESP),
    );

    let req_rbo = message_of_type(RINGBUFFER_READ_ONE_REQ);
    assert_eq!(
        decode_rb_read_one(&req_rbo),
        Some((A_STRING.into(), A_LONG))
    );
    assert_same_message(encode_rb_read_one_request(A_STRING, A_LONG), req_rbo);
    assert_same_message(
        codecs::map::data_response(RINGBUFFER_READ_ONE_RESP, Some(A_DATA)),
        message_of_type(RINGBUFFER_READ_ONE_RESP),
    );

    let req_rbaa = message_of_type(RINGBUFFER_ADD_ALL_REQ);
    assert_eq!(
        decode_rb_add_all(&req_rbaa),
        Some((A_STRING.into(), vec![A_DATA.to_vec()], AN_INT))
    );
    assert_same_message(
        encode_rb_add_all_request(A_STRING, &[A_DATA.to_vec()], AN_INT),
        req_rbaa,
    );
    assert_same_message(
        codecs::map::long_response(RINGBUFFER_ADD_ALL_RESP, A_LONG),
        message_of_type(RINGBUFFER_ADD_ALL_RESP),
    );

    let req_rbm = message_of_type(RINGBUFFER_READ_MANY_REQ);
    let dec_rbm = decode_rb_read_many(&req_rbm).unwrap();
    assert_eq!(dec_rbm.name, A_STRING);
    assert_eq!(dec_rbm.start_sequence, A_LONG);
    assert_eq!(dec_rbm.min_count, AN_INT);
    assert_eq!(dec_rbm.max_count, AN_INT);
    assert_eq!(dec_rbm.filter.as_deref(), Some(A_DATA));
    assert_same_message(
        encode_rb_read_many_request(A_STRING, A_LONG, AN_INT, AN_INT, Some(A_DATA)),
        req_rbm,
    );

    let resp_rbm = message_of_type(RINGBUFFER_READ_MANY_RESP);
    let dec_resp_rbm = decode_rb_read_many_response(&resp_rbm).unwrap();
    assert_eq!(dec_resp_rbm.read_count, AN_INT);
    assert_eq!(dec_resp_rbm.next_seq, A_LONG);
    assert_eq!(dec_resp_rbm.items, vec![A_DATA.to_vec()]);
    assert_eq!(dec_resp_rbm.item_seqs, vec![A_LONG]);
    assert_same_message(
        encode_rb_read_many_response(
            dec_resp_rbm.read_count,
            dec_resp_rbm.next_seq,
            &dec_resp_rbm.items,
            &dec_resp_rbm.item_seqs,
        ),
        resp_rbm,
    );
}
