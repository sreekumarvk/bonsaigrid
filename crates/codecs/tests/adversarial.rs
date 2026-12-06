use protocol::fixed::write_i32_le;
use protocol::frame::{Frame, BEGIN_DS, END_DS, UNFRAGMENTED};

fn bad_utf8_frame() -> Frame {
    Frame {
        flags: 0,
        content: vec![0xff, 0xfe, 0x80],
    }
}

fn short_init_frame(len: usize) -> Frame {
    Frame {
        flags: UNFRAGMENTED,
        content: vec![0u8; len],
    }
}

#[test]
fn all_decoders_reject_empty_and_truncated_frames_without_panicking() {
    let empty: [Frame; 0] = [];
    let one_short = [short_init_frame(4)];
    let two_short = [short_init_frame(16), bad_utf8_frame()];

    assert!(codecs::auth::decode_request(&empty).is_none());
    assert!(codecs::auth::decode_request(&one_short).is_none());
    assert!(codecs::auth::decode_request(&two_short).is_none());

    assert!(codecs::map::decode_put(&empty).is_none());
    assert!(codecs::map::decode_put(&one_short).is_none());
    assert!(codecs::map::decode_get(&empty).is_none());
    assert!(codecs::map::decode_replace(&empty).is_none());
    assert!(codecs::map::decode_name(&empty).is_none());
    assert!(codecs::map::decode_name(&two_short).is_none());
    assert!(codecs::map::decode_name_value(&empty).is_none());
    assert!(codecs::map::decode_name_key(&empty).is_none());
    assert!(codecs::map::decode_add_entry_listener(&empty).is_none());
    assert!(codecs::map::decode_add_entry_listener_with_predicate(&empty).is_none());
    assert!(codecs::map::decode_add_partition_lost_listener(&empty).is_none());
    assert!(codecs::map::decode_add_index(&empty).is_none());
    assert!(codecs::map::decode_project(&empty).is_none());
    assert!(codecs::map::decode_project_with_predicate(&empty).is_none());
    assert!(codecs::map::decode_aggregate(&empty).is_none());
    assert!(codecs::map::decode_aggregate_with_predicate(&empty).is_none());
    assert!(codecs::map::decode_execute_on_key(&empty).is_none());
    assert!(codecs::map::decode_data_list(&empty, 0).is_none());
    assert!(codecs::map::decode_data_list(&one_short, usize::MAX).is_none());
    assert!(codecs::map::decode_entry_list(&empty, 0).is_none());

    assert!(codecs::cache::decode_cache_put(&empty).is_none());
    assert!(codecs::cache::decode_cache_put(&one_short).is_none());
    assert!(codecs::cache::decode_cache_get(&empty).is_none());
    assert!(codecs::cache::decode_cache_remove(&empty).is_none());

    assert!(codecs::executor::decode_submit_to_partition(&empty).is_none());
    assert!(codecs::executor::decode_submit_to_member(&empty).is_none());

    assert!(codecs::txn::decode_transaction_create(&empty).is_none());
    assert!(codecs::txn::decode_transaction_commit(&empty).is_none());
    assert!(codecs::txn::decode_transaction_commit(&[short_init_frame(32)]).is_none());
    let mut null_uuid_frame = short_init_frame(33);
    null_uuid_frame.content[16] = 1; // is_null = true
    assert!(codecs::txn::decode_transaction_commit(&[null_uuid_frame.clone()]).is_none());
    assert!(codecs::txn::decode_transaction_rollback(&empty).is_none());
    assert!(codecs::txn::decode_transaction_rollback(&[short_init_frame(32)]).is_none());
    assert!(codecs::txn::decode_transaction_rollback(&[null_uuid_frame]).is_none());
    assert!(codecs::txn::decode_transactional_map_put(&empty).is_none());
    assert!(codecs::txn::decode_transactional_map_put(&[short_init_frame(32)]).is_none());

    assert!(codecs::schema::decode_schema(&empty, 0).is_none());
    assert!(codecs::schema::decode_schema(&one_short, usize::MAX).is_none());

    assert!(codecs::sql::decode_execute_sql(&empty).is_none());
    assert!(codecs::sql::decode_execute_sql(&two_short).is_none());
    assert!(codecs::sql::decode_query_id(&empty).is_none());
    assert!(codecs::sql::decode_page(&empty, 0).is_none());
    assert!(codecs::sql::decode_page(&one_short, usize::MAX).is_none());
}

#[test]
fn cp_decoders_reject_truncated_and_invalid_utf8_frames() {
    let single = [short_init_frame(64)];
    let bad_name = [short_init_frame(64), bad_utf8_frame()];

    assert!(codecs::atomiclong::decode_request(codecs::atomiclong::SET_REQ, &single).is_none());
    assert!(codecs::atomiclong::decode_request(codecs::atomiclong::SET_REQ, &bad_name).is_none());
    assert!(codecs::atomiclong::decode_request(
        codecs::atomiclong::COMPARE_AND_SET_REQ,
        &[
            short_init_frame(24),
            Frame {
                flags: 0,
                content: b"x".to_vec()
            }
        ]
    )
    .is_none());

    assert!(codecs::atomicref::decode_request(codecs::atomicref::GET_REQ, &single).is_none());
    assert!(codecs::cpcount::decode_request(codecs::cpcount::SEM_ACQUIRE_REQ, &single).is_none());
    assert!(codecs::cpcount::decode_request(codecs::cpcount::SEM_ACQUIRE_REQ, &bad_name).is_none());
    assert!(codecs::cpmap::decode_request(codecs::cpmap::GET_REQ, &single).is_none());
    assert!(codecs::cpsession::decode_request(codecs::cpsession::CLOSE_REQ, &[]).is_none());
    assert!(codecs::cpsession::decode_request(
        codecs::cpsession::CLOSE_REQ,
        &[short_init_frame(16)]
    )
    .is_none());
    assert!(codecs::fencedlock::decode_request(codecs::fencedlock::LOCK_REQ, &single).is_none());
    assert!(codecs::fencedlock::decode_request(codecs::fencedlock::LOCK_REQ, &bad_name).is_none());
    assert!(codecs::fencedlock::decode_ownership_response(&[]).is_none());
}

#[test]
fn sql_page_rejects_oom_column_count_and_bad_utf8() {
    // Huge types frame claiming 1_000_000 columns with no column frames -> must return None immediately.
    let frames = vec![
        Frame {
            flags: BEGIN_DS,
            content: Vec::new(),
        },
        Frame {
            flags: 0,
            content: vec![1], // is_last = true
        },
        Frame {
            flags: 0,
            content: vec![0u8; 4_000_000], // 1_000_000 * 4 bytes
        },
        Frame {
            flags: END_DS,
            content: Vec::new(),
        },
    ];
    assert!(codecs::sql::decode_page(&frames, 0).is_none());

    // Negative / huge cursorBufferSize is clamped safely without wraparound.
    let mut neg = vec![0u8; 20];
    write_i32_le(&mut neg, 16, i32::MIN);
    assert_eq!(
        codecs::sql::decode_fetch_buffer_size(&[Frame {
            flags: UNFRAGMENTED,
            content: neg
        }]),
        1
    );

    let mut huge = vec![0u8; 20];
    write_i32_le(&mut huge, 16, i32::MAX);
    assert_eq!(
        codecs::sql::decode_fetch_buffer_size(&[Frame {
            flags: UNFRAGMENTED,
            content: huge
        }]),
        codecs::sql::MAX_FETCH_BUFFER_SIZE as usize
    );
}

#[test]
fn list_and_schema_decoders_reject_unterminated_and_malformed_frames() {
    let unterminated = vec![
        Frame {
            flags: BEGIN_DS,
            content: Vec::new(),
        },
        Frame {
            flags: 0,
            content: vec![1, 2, 3],
        },
    ];
    assert!(codecs::map::decode_data_list(&unterminated, 0).is_none());
    assert!(codecs::map::decode_entry_list(&unterminated, 0).is_none());
    assert!(codecs::schema::decode_schema(&unterminated, 0).is_none());
}

#[test]
fn map_txn_sql_schema_reject_invalid_utf8_in_string_frames() {
    let hdr = short_init_frame(64);
    let bad = bad_utf8_frame();
    let ok_data = Frame {
        flags: 0,
        content: b"k".to_vec(),
    };

    assert!(
        codecs::map::decode_put(&[hdr.clone(), bad.clone(), ok_data.clone(), ok_data.clone()])
            .is_none()
    );
    assert!(codecs::map::decode_get(&[hdr.clone(), bad.clone(), ok_data.clone()]).is_none());
    assert!(codecs::map::decode_replace(&[
        hdr.clone(),
        bad.clone(),
        ok_data.clone(),
        ok_data.clone()
    ])
    .is_none());
    assert!(codecs::map::decode_execute_on_key(&[
        hdr.clone(),
        bad.clone(),
        ok_data.clone(),
        ok_data
    ])
    .is_none());
    assert!(codecs::map::decode_add_index(&[
        hdr.clone(),
        Frame {
            flags: 0,
            content: b"m".to_vec()
        },
        Frame {
            flags: 0,
            content: Vec::new()
        },
        Frame {
            flags: 0,
            content: vec![0, 0, 0, 0]
        },
        Frame {
            flags: 0,
            content: Vec::new()
        },
        Frame {
            flags: 0,
            content: Vec::new()
        },
        bad.clone(),
        Frame {
            flags: END_DS,
            content: Vec::new()
        },
    ])
    .is_none());

    let mut txn_hdr = short_init_frame(33);
    txn_hdr.content[17] = 1; // non-null uuid
    assert!(codecs::txn::decode_transactional_map_put(&[
        txn_hdr,
        bad.clone(),
        Frame {
            flags: 0,
            content: b"k".to_vec()
        },
        Frame {
            flags: 0,
            content: b"v".to_vec()
        },
    ])
    .is_none());

    // SqlPage with invalid UTF-8 cell must fail cleanly.
    let bad_page = vec![
        Frame {
            flags: BEGIN_DS,
            content: Vec::new(),
        },
        Frame {
            flags: 0,
            content: vec![1],
        },
        Frame {
            flags: 0,
            content: vec![0; 4], // 1 column
        },
        Frame {
            flags: BEGIN_DS,
            content: Vec::new(),
        },
        bad.clone(),
        Frame {
            flags: END_DS,
            content: Vec::new(),
        },
        Frame {
            flags: END_DS,
            content: Vec::new(),
        },
    ];
    assert!(codecs::sql::decode_page(&bad_page, 0).is_none());

    // Schema with invalid UTF-8 field name must fail cleanly.
    let bad_schema = vec![
        Frame {
            flags: BEGIN_DS,
            content: Vec::new(),
        },
        Frame {
            flags: 0,
            content: b"person".to_vec(),
        },
        Frame {
            flags: BEGIN_DS,
            content: Vec::new(),
        },
        Frame {
            flags: BEGIN_DS,
            content: Vec::new(),
        },
        Frame {
            flags: 0,
            content: vec![0; 4],
        },
        bad,
        Frame {
            flags: END_DS,
            content: Vec::new(),
        },
        Frame {
            flags: END_DS,
            content: Vec::new(),
        },
        Frame {
            flags: END_DS,
            content: Vec::new(),
        },
    ];
    assert!(codecs::schema::decode_schema(&bad_schema, 0).is_none());
}
