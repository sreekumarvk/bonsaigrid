use super::*;

fn request(msg_type: i32, corr: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, msg_type);
    let mut f = vec![Frame {
        flags: UNFRAGMENTED,
        content: c,
    }];
    set_correlation_id(&mut f, corr);
    f
}

fn auth_request(corr: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 36];
    write_i32_le(&mut c, 0, 256);
    let mut f = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        protocol::primitives::string_frame("dev"), // clusterName matches default
        protocol::primitives::null_frame(),        // username
        protocol::primitives::null_frame(),        // password
        protocol::primitives::string_frame("rust-test"),
    ];
    set_correlation_id(&mut f, corr);
    f
}

fn cluster_cfg(n: usize, self_index: usize) -> Cfg {
    Cfg {
        members: (0..n)
            .map(|i| Member {
                uuid: (1, (i + 1) as i64),
                host: "127.0.0.1".into(),
                port: 5701 + i as i32,
            })
            .collect(),
        self_index,
        ..Cfg::single()
    }
}

/// A Cluster mirroring `cluster_cfg`'s members (1 backup).
fn cluster_of(n: usize) -> Cluster {
    use crate::membership::MemberInfo;
    Cluster::new(
        (0..n)
            .map(|i| {
                MemberInfo::new(
                    (1, (i + 1) as i64),
                    "127.0.0.1".into(),
                    5701 + i as i32,
                    7701 + i as i32,
                    i as u64,
                )
            })
            .collect(),
        1,
        1,
    )
}

/// Single-member cluster matching `Cfg::single()`.
fn single_cluster() -> Cluster {
    use crate::membership::MemberInfo;
    Cluster::new(
        vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
        0,
        1,
    )
}

#[test]
fn partition_table_covers_all_partitions_by_p_mod_n() {
    let table = cluster_of(3).partition_table();
    assert_eq!(table.len(), 3);
    let total: usize = table.iter().map(|(_, p)| p.len()).sum();
    assert_eq!(
        total, PARTITION_COUNT as usize,
        "every partition assigned exactly once"
    );
    for (i, (_, parts)) in table.iter().enumerate() {
        for &p in parts {
            assert_eq!((p as usize) % 3, i, "member {i} owns p%3==i");
        }
    }
}

#[test]
fn auth_reports_self_member_identity() {
    // member index 2 should report its own uuid (1,3) in the response header.
    let cfg = cluster_cfg(3, 2);
    let out = disp_with(
        auth_request(1),
        &Store::new(),
        &cfg,
        &EventBroker::new((1, 1)),
        &SchemaService::new(),
        &cluster_of(3),
    );
    assert_eq!(msg_type(&out[0]), 257);
    // member_uuid lives at offset 14 (after backupAcks@12 + status@13).
    assert_eq!(
        protocol::fixed::read_uuid(&out[0][0].content, 14),
        Some((1, 3))
    );
}

#[test]
fn http_health_endpoints() {
    assert_eq!(http_health("/hazelcast/health/node-state", 1).2, "ACTIVE");
    assert_eq!(
        http_health("/hazelcast/health/cluster-state", 3).2,
        "ACTIVE"
    );
    assert_eq!(http_health("/hazelcast/health/cluster-safe", 1).2, "TRUE");
    assert_eq!(http_health("/hazelcast/health/cluster-size", 3).2, "3");
    assert_eq!(
        http_health("/hazelcast/health/migration-queue-size", 1).2,
        "0"
    );
    let (status, ctype, body) = http_health("/hazelcast/health", 5);
    assert_eq!(status, 200);
    assert_eq!(ctype, "application/json");
    assert!(body.contains("\"clusterSize\":5"));
    assert_eq!(http_health("/nope", 1).0, 404);
    assert_eq!(http_health("/hazelcast/health/node-state", 0).2, "PASSIVE");
    assert_eq!(http_health("/hazelcast/health/cluster-safe", 0).2, "FALSE");
    assert_eq!(http_health("/hazelcast/health/ready", 0).0, 503);
}

#[test]
fn auth_replies_257_with_echoed_correlation() {
    let store = Store::new();
    let out = disp(auth_request(99), &store);
    assert_eq!(out.len(), 1);
    assert_eq!(msg_type(&out[0]), 257);
    assert_eq!(correlation_id(&out[0]), 99);
}

#[test]
fn cluster_view_replies_response_plus_two_events() {
    let store = Store::new();
    let out = disp(request(768, 5), &store);
    assert_eq!(out.len(), 3);
    assert_eq!(msg_type(&out[0]), 769);
    assert_eq!(msg_type(&out[1]), 770);
    assert_eq!(msg_type(&out[2]), 771);
    for m in &out {
        assert_eq!(correlation_id(m), 5);
    }
}

#[test]
fn put_below_quorum_returns_error() {
    use crate::membership::MemberInfo;
    // 3 members, quorum 2; kill two so only one is live.
    let mut cluster = Cluster::new(
        (0..3)
            .map(|i| {
                MemberInfo::new(
                    (1, i + 1),
                    "127.0.0.1".into(),
                    5701 + i as i32,
                    7701 + i as i32,
                    i as u64,
                )
            })
            .collect(),
        1,
        2,
    );
    cluster.remove_member_by_uuid((1, 2));
    cluster.remove_member_by_uuid((1, 3));
    assert!(!cluster.has_quorum());
    let store = Store::new();
    let out = disp_with(
        put_request("m", &[1], &[9], 7),
        &store,
        &Cfg::single(),
        &EventBroker::new((1, 1)),
        &SchemaService::new(),
        &cluster,
    );
    assert_eq!(out.len(), 1);
    assert_eq!(msg_type(&out[0]), 0, "below quorum -> exception (type 0)");
    assert_eq!(correlation_id(&out[0]), 7);
    // The write must NOT have been applied.
    assert_eq!(store.get("m", &[1]), None);
}

#[test]
fn map_set_below_quorum_is_rejected() {
    use crate::membership::MemberInfo;
    let mut cluster = Cluster::new(
        (0..3)
            .map(|i| {
                MemberInfo::new(
                    (1, i + 1),
                    "127.0.0.1".into(),
                    5701 + i as i32,
                    7701 + i as i32,
                    i as u64,
                )
            })
            .collect(),
        1,
        2,
    );
    cluster.remove_member_by_uuid((1, 2));
    cluster.remove_member_by_uuid((1, 3));
    assert!(!cluster.has_quorum());
    let store = Store::new();
    let out = disp_with(
        set_request("m", &[1], &[9], 7),
        &store,
        &Cfg::single(),
        &EventBroker::new((1, 1)),
        &SchemaService::new(),
        &cluster,
    );
    assert_eq!(
        msg_type(&out[0]),
        0,
        "MapSet below quorum -> exception (type 0)"
    );
    assert_eq!(
        store.get("m", &[1]),
        None,
        "MapSet write must not apply below quorum"
    );
}

fn put_request(name: &str, key: &[u8], value: &[u8], corr: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 32]; // threadId@16, ttl@24
    write_i32_le(&mut c, 0, 65792);
    let mut f = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        protocol::primitives::string_frame(name),
        protocol::primitives::data_frame(key),
        protocol::primitives::data_frame(value),
    ];
    set_correlation_id(&mut f, corr);
    f
}

fn get_request(name: &str, key: &[u8], corr: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 24]; // threadId@16
    write_i32_le(&mut c, 0, 66048);
    let mut f = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        protocol::primitives::string_frame(name),
        protocol::primitives::data_frame(key),
    ];
    set_correlation_id(&mut f, corr);
    f
}

// MapSet (69376): same request layout as MapPut, the op IMap.set/SetWithTTL sends.
fn set_request(name: &str, key: &[u8], value: &[u8], corr: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 32]; // threadId@16, ttl@24
    write_i32_le(&mut c, 0, 69376);
    let mut f = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        protocol::primitives::string_frame(name),
        protocol::primitives::data_frame(key),
        protocol::primitives::data_frame(value),
    ];
    set_correlation_id(&mut f, corr);
    f
}

// Dispatch a request against a single-node cluster with default services.
fn disp_with(
    req: Vec<Frame>,
    store: &Store,
    cfg: &Cfg,
    broker: &EventBroker,
    schemas: &SchemaService,
    cluster: &Cluster,
) -> Vec<Vec<Frame>> {
    let executor = crate::executor::ExecutorService::new();
    let txn_service = crate::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let ctx = DispatchCtx {
        store,
        cfg,
        broker,
        schemas,
        cluster,
        replicator: None,
        executor: &executor,
        txn_service: &txn_service,
        jet_service: &jet_service,
    };
    dispatch(req, 0, &ctx)
}

fn disp(req: Vec<Frame>, store: &Store) -> Vec<Vec<Frame>> {
    disp_with(
        req,
        store,
        &Cfg::single(),
        &EventBroker::new((1, 1)),
        &SchemaService::new(),
        &single_cluster(),
    )
}

fn remove_request(name: &str, key: &[u8], corr: i64) -> Vec<Frame> {
    let mut c = vec![0u8; 24]; // threadId@16
    write_i32_le(&mut c, 0, 66304); // MapRemove
    let mut f = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        protocol::primitives::string_frame(name),
        protocol::primitives::data_frame(key),
    ];
    set_correlation_id(&mut f, corr);
    f
}

#[test]
fn map_lifecycle_put_set_get_remove_roundtrip() {
    let store = Store::new();
    // put v1 (no prior value)
    let out = disp(put_request("m", &[1], b"v1", 1), &store);
    assert_eq!(msg_type(&out[0]), 65793);
    assert!(out[0][1].is_null());
    assert_eq!(store.get("m", &[1]).as_deref(), Some(&b"v1"[..]));
    // set overwrites with v2 (void response, type 69377)
    let out = disp(set_request("m", &[1], b"v2", 2), &store);
    assert_eq!(msg_type(&out[0]), 69377);
    assert_eq!(store.get("m", &[1]).as_deref(), Some(&b"v2"[..]));
    // get returns v2
    let out = disp(get_request("m", &[1], 3), &store);
    assert_eq!(msg_type(&out[0]), 66049);
    assert_eq!(out[0][1].content, b"v2");
    // remove deletes it; a subsequent get misses
    disp(remove_request("m", &[1], 4), &store);
    assert_eq!(store.get("m", &[1]), None);
    let out = disp(get_request("m", &[1], 5), &store);
    assert!(out[0][1].is_null(), "value gone after remove");
}

#[test]
fn map_set_stores_value_and_is_retrievable() {
    let store = Store::new();
    let out = disp(set_request("m", &[7, 7], &[42], 5), &store);
    assert_eq!(msg_type(&out[0]), 69377, "MapSet response type is 69377");
    assert_eq!(correlation_id(&out[0]), 5);
    assert_eq!(
        store.get("m", &[7, 7]),
        Some(vec![42]),
        "MapSet must persist the value (regression: op 69376 was a silent no-op)"
    );
    let out = disp(get_request("m", &[7, 7], 6), &store);
    assert_eq!(msg_type(&out[0]), 66049);
    assert!(
        !out[0][1].is_null(),
        "value must come back on GET after MapSet"
    );
    assert_eq!(out[0][1].content, vec![42]);
}

#[test]
fn local_backup_listener_replies_3841_with_uuid() {
    use protocol::fixed::read_uuid;
    let store = Store::new();
    let out = disp(request(3840, 7), &store);
    assert_eq!(msg_type(&out[0]), 3841);
    // initial frame must be 30 bytes with the registration UUID at offset 13
    assert_eq!(out[0][0].content.len(), 30);
    assert_eq!(read_uuid(&out[0][0].content, 13), Some(REGISTRATION_UUID));
    assert_eq!(correlation_id(&out[0]), 7);
}

#[test]
fn create_proxy_replies_empty_1025() {
    let store = Store::new();
    let out = disp(request(1024, 8), &store);
    assert_eq!(msg_type(&out[0]), 1025);
    assert_eq!(correlation_id(&out[0]), 8);
}

#[test]
fn put_then_get_roundtrips_through_store() {
    let store = Store::new();
    let out = disp(put_request("m", &[1, 2], &[9], 1), &store);
    assert_eq!(msg_type(&out[0]), 65793);
    assert!(out[0][1].is_null()); // no prior value

    let out = disp(get_request("m", &[1, 2], 2), &store);
    assert_eq!(msg_type(&out[0]), 66049);
    assert_eq!(out[0][1].content, vec![9]);
}

#[test]
fn test_project_and_aggregate_handlers() {
    use protocol::primitives::{data_frame, string_frame};
    use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};

    let store = Store::new();
    let schemas = SchemaService::new();
    let schema = Schema::new(
        "employee".into(),
        vec![
            FieldDescriptor::new("dept".into(), STRING),
            FieldDescriptor::new("salary".into(), INT32),
        ],
    );
    schemas.put(schema.clone());

    let helper = |dept: &str, salary: i32| {
        let mut payload = Vec::new();
        payload.extend_from_slice(&schema.id.to_be_bytes());
        payload.extend_from_slice(&4u32.to_be_bytes());
        payload.extend_from_slice(&salary.to_be_bytes());
        payload.push(5);
        payload.extend_from_slice(&(dept.len() as u32).to_be_bytes());
        payload.extend_from_slice(dept.as_bytes());

        let mut v = vec![0u8; serialization::DATA_OFFSET];
        v.extend_from_slice(&payload);
        v
    };

    let broker = EventBroker::new((1, 1));
    let cl = single_cluster();
    let cfg = Cfg::single();
    disp_with(
        put_request("emp", &[1], &helper("sales", 100), 1),
        &store,
        &cfg,
        &broker,
        &schemas,
        &cl,
    );
    disp_with(
        put_request("emp", &[2], &helper("sales", 200), 2),
        &store,
        &cfg,
        &broker,
        &schemas,
        &cl,
    );

    let mut proj_payload = Vec::new();
    proj_payload.extend_from_slice(&(-32i32).to_be_bytes());
    proj_payload.extend_from_slice(&0i32.to_be_bytes());
    proj_payload.push(1);
    proj_payload.extend_from_slice(&6i32.to_be_bytes());
    proj_payload.extend_from_slice(b"salary");

    let mut proj_data = vec![0u8; 4];
    proj_data.extend_from_slice(&(-2i32).to_be_bytes());
    proj_data.push(1);
    proj_data.extend_from_slice(&proj_payload);

    let mut project_req = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: vec![0u8; 24],
        },
        string_frame("emp"),
        data_frame(&proj_data),
    ];
    write_i32_le(&mut project_req[0].content, 0, 80640);
    set_correlation_id(&mut project_req, 3);

    let out = disp_with(project_req, &store, &cfg, &broker, &schemas, &cl);
    assert_eq!(msg_type(&out[0]), 80641);
    assert_eq!(out[0].len(), 5);

    let mut agg_payload = Vec::new();
    agg_payload.extend_from_slice(&(-26i32).to_be_bytes());
    agg_payload.extend_from_slice(&4i32.to_be_bytes());
    agg_payload.push(0);

    let mut agg_data = vec![0u8; 4];
    agg_data.extend_from_slice(&(-2i32).to_be_bytes());
    agg_data.push(1);
    agg_data.extend_from_slice(&agg_payload);

    let mut agg_req = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: vec![0u8; 24],
        },
        string_frame("emp"),
        data_frame(&agg_data),
    ];
    write_i32_le(&mut agg_req[0].content, 0, 87552);
    set_correlation_id(&mut agg_req, 4);

    let out = disp_with(agg_req, &store, &cfg, &broker, &schemas, &cl);
    assert_eq!(msg_type(&out[0]), 87553);
    let result_data = &out[0][1].content;
    let type_id = i32::from_be_bytes(result_data[4..8].try_into().unwrap());
    assert_eq!(type_id, -8);
    let count_val = i64::from_be_bytes(result_data[8..16].try_into().unwrap());
    assert_eq!(count_val, 2);
}

#[test]
fn all_dispatched_opcodes_are_explicitly_classified_in_optable() {
    let handled_ops = [
        // Client
        OP_CLIENT_AUTHENTICATION,
        OP_CLIENT_AUTHENTICATION_CUSTOM,
        OP_CLIENT_ADD_CLUSTER_VIEW_LISTENER,
        OP_CLIENT_CREATE_PROXY,
        OP_CLIENT_STATISTICS,
        OP_CLIENT_LOCAL_BACKUP_LISTENER,
        OP_CLIENT_SEND_SCHEMA,
        OP_CLIENT_FETCH_SCHEMA,
        OP_CLIENT_SEND_ALL_SCHEMAS,
        OP_CLIENT_TPC_AUTHENTICATION,
        // Map
        OP_MAP_PUT,
        OP_MAP_GET,
        OP_MAP_REMOVE,
        OP_MAP_REPLACE,
        OP_MAP_CONTAINS_KEY,
        OP_MAP_CONTAINS_VALUE,
        OP_MAP_DELETE,
        OP_MAP_PUT_IF_ABSENT,
        OP_MAP_SET,
        OP_MAP_LOCK,
        OP_MAP_TRY_LOCK,
        OP_MAP_IS_LOCKED,
        OP_MAP_UNLOCK,
        OP_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE,
        OP_MAP_ADD_ENTRY_LISTENER,
        OP_MAP_ADD_PARTITION_LOST_LISTENER,
        OP_MAP_KEY_SET,
        OP_MAP_GET_ALL,
        OP_MAP_VALUES,
        OP_MAP_ENTRY_SET,
        OP_MAP_KEY_SET_WITH_PREDICATE,
        OP_MAP_VALUES_WITH_PREDICATE,
        OP_MAP_ENTRIES_WITH_PREDICATE,
        OP_MAP_ADD_INDEX,
        OP_MAP_SIZE,
        OP_MAP_IS_EMPTY,
        OP_MAP_PUT_ALL,
        OP_MAP_CLEAR,
        OP_MAP_EXECUTE_ON_KEY,
        OP_MAP_FORCE_UNLOCK,
        OP_MAP_PROJECT,
        OP_MAP_PROJECT_WITH_PREDICATE,
        OP_MAP_FETCH_NEAR_CACHE_METADATA,
        OP_MAP_ADD_NEAR_CACHE_LISTENER,
        OP_MAP_AGGREGATE,
        OP_MAP_AGGREGATE_WITH_PREDICATE,
        // MultiMap
        OP_MULTIMAP_PUT,
        OP_MULTIMAP_GET,
        OP_MULTIMAP_REMOVE,
        OP_MULTIMAP_SIZE,
        OP_MULTIMAP_VALUE_COUNT,
        // Queue
        OP_QUEUE_OFFER,
        OP_QUEUE_SIZE,
        OP_QUEUE_REMOVE,
        OP_QUEUE_POLL,
        OP_QUEUE_PEEK,
        OP_QUEUE_CONTAINS,
        OP_QUEUE_CLEAR,
        OP_QUEUE_IS_EMPTY,
        // Topic
        OP_TOPIC_PUBLISH,
        OP_TOPIC_ADD_MESSAGE_LISTENER,
        OP_TOPIC_REMOVE_MESSAGE_LISTENER,
        OP_TOPIC_PUBLISH_ALL,
        // List
        OP_LIST_SIZE,
        OP_LIST_CONTAINS,
        OP_LIST_ADD,
        OP_LIST_REMOVE,
        OP_LIST_CLEAR,
        OP_LIST_GET_ALL,
        OP_LIST_IS_EMPTY,
        OP_LIST_GET,
        // Set
        OP_SET_SIZE,
        OP_SET_CONTAINS,
        OP_SET_ADD,
        OP_SET_REMOVE,
        OP_SET_CLEAR,
        OP_SET_GET_ALL,
        // FencedLock
        OP_FENCED_LOCK_LOCK,
        OP_FENCED_LOCK_TRY_LOCK,
        OP_FENCED_LOCK_UNLOCK,
        OP_FENCED_LOCK_GET_OWNERSHIP,
        // Executor
        OP_EXECUTOR_SUBMIT_TO_PARTITION,
        OP_EXECUTOR_SUBMIT_TO_MEMBER,
        // AtomicLong
        OP_ATOMIC_LONG_ADD_AND_GET,
        OP_ATOMIC_LONG_COMPARE_AND_SET,
        OP_ATOMIC_LONG_GET,
        OP_ATOMIC_LONG_GET_AND_ADD,
        OP_ATOMIC_LONG_GET_AND_SET,
        OP_ATOMIC_LONG_SET,
        // AtomicRef
        OP_ATOMIC_REF_COMPARE_AND_SET,
        OP_ATOMIC_REF_CONTAINS,
        OP_ATOMIC_REF_GET,
        OP_ATOMIC_REF_SET,
        // CDL
        OP_CDL_TRY_SET_COUNT,
        OP_CDL_COUNT_DOWN,
        OP_CDL_GET_COUNT,
        // Semaphore
        OP_SEM_INIT,
        OP_SEM_ACQUIRE,
        OP_SEM_RELEASE,
        OP_SEM_DRAIN,
        OP_SEM_AVAILABLE_PERMITS,
        // ReplicatedMap
        OP_REPLICATED_MAP_PUT,
        OP_REPLICATED_MAP_SIZE,
        OP_REPLICATED_MAP_IS_EMPTY,
        OP_REPLICATED_MAP_CONTAINS_KEY,
        OP_REPLICATED_MAP_CONTAINS_VALUE,
        OP_REPLICATED_MAP_GET,
        OP_REPLICATED_MAP_REMOVE,
        OP_REPLICATED_MAP_PUT_ALL,
        OP_REPLICATED_MAP_CLEAR,
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE,
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE,
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY,
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER,
        OP_REPLICATED_MAP_REMOVE_ENTRY_LISTENER,
        OP_REPLICATED_MAP_KEY_SET,
        OP_REPLICATED_MAP_VALUES,
        OP_REPLICATED_MAP_ENTRY_SET,
        OP_REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER,
        // TxnMap & Txn
        OP_TXN_MAP_PUT,
        OP_XA_TXN_CREATE,
        OP_TXN_COMMIT,
        OP_TXN_CREATE,
        OP_TXN_ROLLBACK,
        // Cache
        OP_CACHE_ADD_ENTRY_LISTENER,
        OP_CACHE_CLEAR,
        OP_CACHE_REMOVE_ALL_KEYS,
        OP_CACHE_REMOVE_ALL,
        OP_CACHE_CONTAINS_KEY,
        OP_CACHE_CREATE_CONFIG,
        OP_CACHE_DESTROY,
        OP_CACHE_GET_ALL,
        OP_CACHE_GET_AND_REMOVE,
        OP_CACHE_GET_AND_REPLACE,
        OP_CACHE_GET_CONFIG,
        OP_CACHE_GET,
        OP_CACHE_ITERATE,
        OP_CACHE_LISTENER_REGISTRATION,
        OP_CACHE_PUT_IF_ABSENT,
        OP_CACHE_PUT,
        OP_CACHE_REMOVE_ENTRY_LISTENER,
        OP_CACHE_REMOVE_INVALIDATION_LISTENER,
        OP_CACHE_REMOVE,
        OP_CACHE_REPLACE,
        OP_CACHE_SIZE,
        OP_CACHE_PUT_ALL,
        OP_CACHE_ITERATE_ENTRIES,
        OP_CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER,
        OP_CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA,
        OP_CACHE_SET_EXPIRY_POLICY,
        // Ringbuffer
        OP_RINGBUFFER_SIZE,
        OP_RINGBUFFER_TAIL_SEQUENCE,
        OP_RINGBUFFER_HEAD_SEQUENCE,
        OP_RINGBUFFER_CAPACITY,
        OP_RINGBUFFER_REMAINING_CAPACITY,
        OP_RINGBUFFER_ADD,
        OP_RINGBUFFER_READ_ONE,
        OP_RINGBUFFER_ADD_ALL,
        OP_RINGBUFFER_READ_MANY,
        // HLL
        OP_HLL_ADD,
        OP_HLL_ESTIMATE,
        // FlakeId
        OP_FLAKE_ID_NEW_ID_BATCH,
        // PNCounter
        OP_PN_COUNTER_GET,
        OP_PN_COUNTER_ADD,
        OP_PN_COUNTER_GET_REPLICA_COUNT,
        // CPSession
        OP_CP_SESSION_CREATE,
        OP_CP_SESSION_CLOSE,
        OP_CP_SESSION_HEARTBEAT,
        OP_CP_SESSION_GENERATE_THREAD_ID,
        // MC
        OP_MC_GET_TIMED_MEMBER_STATE,
        // SQL
        OP_SQL_CLOSE,
        OP_SQL_EXECUTE,
        OP_SQL_FETCH,
        // CPMap
        OP_CPMAP_GET,
        OP_CPMAP_PUT,
        OP_CPMAP_SET,
        OP_CPMAP_REMOVE,
        OP_CPMAP_DELETE,
        OP_CPMAP_CAS,
        OP_CPMAP_PUT_IF_ABSENT,
        // Jet
        OP_JET_SUBMIT_JOB,
        OP_JET_GET_JOB_STATUS,
        OP_JET_JOIN_SUBMITTED_JOB,
    ];
    for op in handled_ops {
        assert_ne!(
            security::classify(op),
            security::Decision::Unknown,
            "opcode {op} must be classified in security::optable"
        );
    }
}

#[test]
fn frame_at_rejects_negative_lengths_and_overflow() {
    let mut neg = vec![0u8; 16];
    write_i32_le(&mut neg, 0, -1);
    assert!(frame_at(&neg, 0).is_none());
    write_i32_le(&mut neg, 0, 5);
    assert!(frame_at(&neg, 0).is_none());
    assert!(frame_at(&neg, usize::MAX - 2).is_none());
}

#[test]
fn malformed_requests_return_illegal_argument_without_panic() {
    let store = Store::new();
    for op in [
        OP_MAP_PUT,
        OP_MAP_GET,
        OP_MAP_REMOVE,
        OP_MAP_REPLACE,
        OP_MAP_PUT_IF_ABSENT,
        OP_MAP_CLEAR,
        OP_MAP_PUT_ALL,
        OP_MAP_LOCK,
        OP_CACHE_PUT,
        OP_CACHE_REMOVE,
        OP_REPLICATED_MAP_PUT,
        OP_TXN_COMMIT,
        OP_SQL_EXECUTE,
        OP_CLIENT_SEND_SCHEMA,
        OP_CLIENT_FETCH_SCHEMA,
    ] {
        // Truncated 13-byte frame with missing operands
        let mut c = vec![0u8; 13];
        write_i32_le(&mut c, 0, op);
        let mut req = vec![Frame {
            flags: UNFRAGMENTED,
            content: c,
        }];
        set_correlation_id(&mut req, 77);
        let out = disp(req, &store);
        assert_eq!(out.len(), 1);
        assert_eq!(msg_type(&out[0]), 0, "op {op} must return error frame");
        assert_eq!(correlation_id(&out[0]), 77);
    }
}

#[test]
fn quorum_gates_extended_mutations_and_sql_insert() {
    use crate::membership::MemberInfo;
    let mut cluster = Cluster::new(
        (0..3)
            .map(|i| {
                MemberInfo::new(
                    (1, i + 1),
                    "127.0.0.1".into(),
                    5701 + i as i32,
                    7701 + i as i32,
                    i as u64,
                )
            })
            .collect(),
        1,
        2,
    );
    cluster.remove_member_by_uuid((1, 2));
    cluster.remove_member_by_uuid((1, 3));
    assert!(!cluster.has_quorum());

    let store = Store::new();
    let cfg = Cfg::single();
    let broker = EventBroker::new((1, 1));
    let schemas = SchemaService::new();

    // MapPutIfAbsent, MapClear, CachePut, ReplicatedMapPut, TxnCommit, SQL INSERT all rejected below quorum
    for op in [
        OP_MAP_PUT_IF_ABSENT,
        OP_MAP_REPLACE,
        OP_MAP_CLEAR,
        OP_MAP_LOCK,
        OP_CACHE_PUT,
        OP_CACHE_PUT_ALL,
        OP_CACHE_PUT_IF_ABSENT,
        OP_CACHE_REPLACE,
        OP_CACHE_GET_AND_REPLACE,
        OP_CACHE_REMOVE,
        OP_CACHE_GET_AND_REMOVE,
        OP_CACHE_REMOVE_ALL_KEYS,
        OP_CACHE_REMOVE_ALL,
        OP_CACHE_CLEAR,
        OP_CACHE_CREATE_CONFIG,
        OP_CACHE_DESTROY,
        OP_CACHE_SET_EXPIRY_POLICY,
        OP_REPLICATED_MAP_PUT,
        OP_REPLICATED_MAP_PUT_ALL,
        OP_REPLICATED_MAP_REMOVE,
        OP_REPLICATED_MAP_CLEAR,
        OP_TOPIC_PUBLISH,
        OP_TOPIC_PUBLISH_ALL,
        OP_RINGBUFFER_ADD,
        OP_RINGBUFFER_ADD_ALL,
        OP_TXN_COMMIT,
    ] {
        let out = disp_with(request(op, 11), &store, &cfg, &broker, &schemas, &cluster);
        assert_eq!(msg_type(&out[0]), 0, "op {op} must fail below quorum");
    }

    let sql_ins =
        codecs::sql::encode_execute_request("INSERT INTO t VALUES ('a', 1)", [1u8; 32], 9);
    let out = disp_with(sql_ins, &store, &cfg, &broker, &schemas, &cluster);
    assert_eq!(msg_type(&out[0]), 0, "SQL INSERT must fail below quorum");
}

#[test]
fn sql_join_preserves_duplicate_right_rows_and_malformed_sql_errors() {
    let store = Store::new();
    disp(
        codecs::sql::encode_execute_request(
            "CREATE MAPPING users (id VARCHAR, name VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
            [1u8; 32],
            1,
        ),
        &store,
    );
    disp(
        codecs::sql::encode_execute_request(
            "CREATE MAPPING orders (oid VARCHAR, uid VARCHAR, item VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
            [2u8; 32],
            2,
        ),
        &store,
    );
    disp(
        codecs::sql::encode_execute_request(
            "INSERT INTO users VALUES ('u1', 'alice')",
            [3u8; 32],
            3,
        ),
        &store,
    );
    disp(
        codecs::sql::encode_execute_request(
            "INSERT INTO orders VALUES ('o1', 'u1', 'book'), ('o2', 'u1', 'pen')",
            [4u8; 32],
            4,
        ),
        &store,
    );

    let join_out = disp(
        codecs::sql::encode_execute_request(
            "SELECT name, item FROM users JOIN orders ON id = uid",
            [5u8; 32],
            5,
        ),
        &store,
    );
    assert_eq!(msg_type(&join_out[0]), OP_SQL_EXECUTE + 1);
    let mut depth = 0i32;
    let mut page_idx = 1;
    while page_idx < join_out[0].len() {
        if join_out[0][page_idx].is_begin() {
            depth += 1;
        } else if join_out[0][page_idx].is_end() {
            depth -= 1;
            if depth == 0 {
                page_idx += 1;
                break;
            }
        }
        page_idx += 1;
    }
    let (_, rows) = codecs::sql::decode_page(&join_out[0], page_idx).unwrap();
    assert_eq!(
        rows.len(),
        2,
        "both duplicate right-side join rows must be returned"
    );

    // Malformed SQL must return error frame (type 0), not void success
    let bad = disp(
        codecs::sql::encode_execute_request("SELEC FROM ???", [6u8; 32], 6),
        &store,
    );
    assert_eq!(msg_type(&bad[0]), 0);
}

#[test]
fn flake_id_is_node_scoped_and_mc_state_is_live() {
    let store = Store::new();
    store.put("orders", b"k1".to_vec(), b"v1".to_vec());

    let cfg0 = cluster_cfg(3, 0);
    let cfg1 = cluster_cfg(3, 1);

    let mut req0 = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: vec![0u8; 20],
        },
        protocol::primitives::string_frame("fid"),
    ];
    write_i32_le(&mut req0[0].content, 0, OP_FLAKE_ID_NEW_ID_BATCH);
    write_i32_le(&mut req0[0].content, 16, 10);

    let cl3 = cluster_of(3);
    let schemas = SchemaService::new();
    let r0 = disp_with(
        req0.clone(),
        &store,
        &cfg0,
        &EventBroker::new((1, 1)),
        &schemas,
        &cl3,
    );
    let r1 = disp_with(
        req0,
        &store,
        &cfg1,
        &EventBroker::new((1, 2)),
        &schemas,
        &cl3,
    );
    let base0 = protocol::fixed::read_i64_le(&r0[0][0].content, 13);
    let base1 = protocol::fixed::read_i64_le(&r1[0][0].content, 13);
    assert_ne!(
        base0, base1,
        "distinct nodes must produce disjoint flake IDs"
    );

    // MCGetTimedMemberState must reflect live port (5702 for member 1) and live mapStats
    let mc_out = disp_with(
        request(OP_MC_GET_TIMED_MEMBER_STATE, 10),
        &store,
        &cfg1,
        &EventBroker::new((1, 2)),
        &schemas,
        &cl3,
    );
    let json = String::from_utf8(mc_out[0][1].content.clone()).unwrap();
    assert!(json.contains("127.0.0.1:5702"), "json={json}");
    assert!(json.contains("\"master\":false"), "json={json}");
    assert!(
        json.contains("\"orders\":{\"ownedEntryCount\":1}"),
        "json={json}"
    );
}

#[test]
fn sql_select_where_works_on_json_flat_and_unmapped_json_maps() {
    let store = Store::new();

    let extract_rows = |resp: &[Frame]| -> Vec<Vec<Option<String>>> {
        let mut depth = 0i32;
        let mut page_idx = 1;
        while page_idx < resp.len() {
            if resp[page_idx].is_begin() {
                depth += 1;
            } else if resp[page_idx].is_end() {
                depth -= 1;
                if depth == 0 {
                    page_idx += 1;
                    break;
                }
            }
            page_idx += 1;
        }
        codecs::sql::decode_page(resp, page_idx).unwrap().1
    };

    // 1) Mapped json-flat table with SELECT ... WHERE ... (batch + continuous).
    disp(
        codecs::sql::encode_execute_request(
            "CREATE MAPPING json_users (id VARCHAR, name VARCHAR, age INT) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
            [1u8; 32],
            1,
        ),
        &store,
    );
    disp(
        codecs::sql::encode_execute_request(
            "INSERT INTO json_users VALUES ('u1', 'alice', 30), ('u2', 'bob', 15)",
            [2u8; 32],
            2,
        ),
        &store,
    );

    let batch = disp(
        codecs::sql::encode_execute_request(
            "SELECT name, age FROM json_users WHERE age >= 20",
            [3u8; 32],
            3,
        ),
        &store,
    );
    assert_eq!(msg_type(&batch[0]), OP_SQL_EXECUTE + 1);
    assert_eq!(
        extract_rows(&batch[0]),
        vec![vec![Some("alice".into()), Some("30".into())]]
    );

    let stream_qid = [0x55u8; 32];
    let stream_open = disp(
        codecs::sql::encode_execute_request(
            "SELECT STREAM name FROM json_users WHERE age >= 20",
            stream_qid,
            4,
        ),
        &store,
    );
    assert_eq!(msg_type(&stream_open[0]), OP_SQL_EXECUTE + 1);
    assert_eq!(
        extract_rows(&stream_open[0]),
        vec![vec![Some("alice".into())]]
    );
    disp(codecs::sql::encode_close_request(stream_qid, 5), &store);

    // 2) Unmapped HazelcastJsonValue (type_id = -130) map with SELECT ... WHERE ...
    store.put(
        "raw_json",
        query::json::string_data("k1"),
        query::json::json_value_data(r#"{"dept":"eng","level":4}"#),
    );
    store.put(
        "raw_json",
        query::json::string_data("k2"),
        query::json::json_value_data(r#"{"dept":"sales","level":2}"#),
    );

    let unmapped = disp(
        codecs::sql::encode_execute_request(
            "SELECT dept, level FROM raw_json WHERE level > 3",
            [6u8; 32],
            6,
        ),
        &store,
    );
    assert_eq!(msg_type(&unmapped[0]), OP_SQL_EXECUTE + 1);
    assert_eq!(
        extract_rows(&unmapped[0]),
        vec![vec![Some("eng".into()), Some("4".into())]]
    );
}

#[test]
fn sync_full_ring_returns_io_exception_instead_of_success() {
    let (persister, _rx) = Persister::sync_channel(2);
    let persister = std::sync::Arc::new(persister);
    let store = Store::new();
    store.set_wal_sink(persister.clone());
    let mut cfg = Cfg::single();
    cfg.sync_persister = Some(persister);
    let broker = EventBroker::new((1, 1));
    let schemas = SchemaService::new();
    let cluster = single_cluster();
    let executor = crate::executor::ExecutorService::new();
    let txn_service = crate::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let ctx = DispatchCtx {
        store: &store,
        cfg: &cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cluster,
        replicator: None,
        executor: &executor,
        txn_service: &txn_service,
        jet_service: &jet_service,
    };
    let mut principal = std::sync::Arc::new(security::Principal::anonymous_full());

    let mk_put = |corr: i64, k: &[u8]| -> Vec<u8> {
        let mut h = vec![0u8; 32];
        write_i32_le(&mut h, 0, OP_MAP_PUT);
        protocol::fixed::write_i64_le(&mut h, 4, corr);
        protocol::fixed::write_i32_le(&mut h, 12, 0);
        let frames = vec![
            Frame {
                flags: UNFRAGMENTED,
                content: h,
            },
            protocol::primitives::string_frame("m"),
            Frame {
                flags: 0,
                content: k.to_vec(),
            },
            Frame {
                flags: 0,
                content: vec![1, 2, 3, 4],
            },
        ];
        write_message(&frames)
    };

    // First put pushes 1 record + 1 SyncAck (ring cap=2 is now full).
    let mut out1 = Vec::new();
    dispatch_bytes(
        &mk_put(101, b"k1"),
        7,
        &ctx,
        &mut principal,
        None,
        &mut out1,
    );
    assert!(out1.is_empty(), "first put should defer until fsync");

    // Second put overflows the full ring: must synchronously return IOException, never ACK.
    let mut out2 = Vec::new();
    dispatch_bytes(
        &mk_put(102, b"k2"),
        7,
        &ctx,
        &mut principal,
        None,
        &mut out2,
    );
    let (reply, _) = read_message(&out2).expect("expected framed error reply");
    assert_eq!(msg_type(&reply), 0, "expected exception frame (0)");
    assert_eq!(correlation_id(&reply), 102);
    assert_eq!(read_i32_le(&reply[3].content, 0), 27);
    assert_eq!(
        String::from_utf8_lossy(&reply[4].content),
        "java.io.IOException"
    );

    // Also verify dispatch() fails with IOException when WAL drops a record.
    let mut h = vec![0u8; 32];
    write_i32_le(&mut h, 0, OP_MAP_PUT);
    protocol::fixed::write_i64_le(&mut h, 4, 103);
    let frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: h,
        },
        protocol::primitives::string_frame("m"),
        Frame {
            flags: 0,
            content: b"k3".to_vec(),
        },
        Frame {
            flags: 0,
            content: vec![5, 6, 7, 8],
        },
    ];
    let rep3 = dispatch(frames, 7, &ctx);
    assert_eq!(msg_type(&rep3[0]), 0);
    assert_eq!(correlation_id(&rep3[0]), 103);
    assert_eq!(read_i32_le(&rep3[0][3].content, 0), 27);
    assert_eq!(
        String::from_utf8_lossy(&rep3[0][4].content),
        "java.io.IOException"
    );
}

#[test]
fn oom_reject_enforced_across_binary_write_paths_without_wal_or_wan_mutation() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use store::{GlobalEvictionPolicy, WalSink};

    struct CountingSink(AtomicUsize);
    impl WalSink for CountingSink {
        fn map_put(&self, _stamp: u64, _ttl_ms: u64, _map: &str, _key: &[u8], _value: &[u8]) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn map_remove(&self, _stamp: u64, _map: &str, _key: &[u8]) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn aux_state(&self, _stamp: u64, _kind: u8, _name: &str, _state: &[u8]) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn map_clear(&self, _stamp: u64, _map: &str) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let store = Store::with_shards_seed_and_limit(2, 0, Some(200), GlobalEvictionPolicy::Reject);
    // Seed one existing entry so MapReplace can attempt an expanding overwrite.
    store.put("m", b"existing".to_vec(), b"v".to_vec());
    // Tighten limit to current bytes_used so any growing write triggers OOM.
    let used = store.memory_stats().bytes_used;
    store.set_memory_limit(Some(used), GlobalEvictionPolicy::Reject);

    let wal = Arc::new(CountingSink(AtomicUsize::new(0)));
    let wan = Arc::new(CountingSink(AtomicUsize::new(0)));
    store.set_wal_sink(wal.clone());
    store.set_wan_sink(wan.clone());

    let cfg = Cfg::single();
    let broker = EventBroker::new((1, 1));
    let schemas = SchemaService::new();
    let cluster = single_cluster();
    let executor = crate::executor::ExecutorService::new();
    let txn_service = crate::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let ctx = DispatchCtx {
        store: &store,
        cfg: &cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cluster,
        replicator: None,
        executor: &executor,
        txn_service: &txn_service,
        jet_service: &jet_service,
    };

    let assert_oom = |frames: Vec<Frame>, expected_corr: i64| {
        let rep = dispatch(frames, 1, &ctx);
        assert_eq!(rep.len(), 1);
        assert_eq!(msg_type(&rep[0]), 0, "expected exception message");
        assert_eq!(correlation_id(&rep[0]), expected_corr);
        assert_eq!(read_i32_le(&rep[0][3].content, 0), 72);
        assert_eq!(
            String::from_utf8_lossy(&rep[0][4].content),
            "java.lang.OutOfMemoryError"
        );
        assert_eq!(
            String::from_utf8_lossy(&rep[0][5].content),
            "Node memory limit exceeded"
        );
    };

    // 1. MapPut, MapSet, MapPutIfAbsent, MapReplace
    assert_oom(put_request("m", b"k1", b"val-0123456789", 101), 101);
    assert_oom(set_request("m", b"k2", b"val-0123456789", 102), 102);

    let mut pia = put_request("m", b"k3", b"val-0123456789", 103);
    write_i32_le(&mut pia[0].content, 0, OP_MAP_PUT_IF_ABSENT);
    assert_oom(pia, 103);

    let mut rep_hdr = vec![0u8; 24];
    write_i32_le(&mut rep_hdr, 0, OP_MAP_REPLACE);
    let mut rep_req = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: rep_hdr,
        },
        protocol::primitives::string_frame("m"),
        protocol::primitives::data_frame(b"existing"),
        protocol::primitives::data_frame(&vec![b'x'; 256]),
    ];
    set_correlation_id(&mut rep_req, 104);
    assert_oom(rep_req, 104);

    // 2. CachePut & ReplicatedMapPut
    let mut cp_hdr = vec![0u8; 24];
    write_i32_le(&mut cp_hdr, 0, OP_CACHE_PUT);
    let mut cp_req = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: cp_hdr,
        },
        protocol::primitives::string_frame("c"),
        protocol::primitives::data_frame(b"ck"),
        protocol::primitives::data_frame(b"cv-0123456789"),
    ];
    set_correlation_id(&mut cp_req, 105);
    assert_oom(cp_req, 105);

    let mut rp_hdr = vec![0u8; 24];
    write_i32_le(&mut rp_hdr, 0, OP_REPLICATED_MAP_PUT);
    let mut rp_req = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: rp_hdr,
        },
        protocol::primitives::string_frame("r"),
        protocol::primitives::data_frame(b"rk"),
        protocol::primitives::data_frame(b"rv-0123456789"),
    ];
    set_correlation_id(&mut rp_req, 106);
    assert_oom(rp_req, 106);

    // 3. Aux structures: SetAdd, ListAdd, QueueOffer, MultiMapPut, RingbufferAdd, PNCounterAdd, HllAdd
    for (i, op) in [OP_SET_ADD, OP_LIST_ADD, OP_QUEUE_OFFER, OP_RINGBUFFER_ADD]
        .into_iter()
        .enumerate()
    {
        let mut h = vec![0u8; 24];
        write_i32_le(&mut h, 0, op);
        let mut req = vec![
            Frame {
                flags: UNFRAGMENTED,
                content: h,
            },
            protocol::primitives::string_frame("aux_obj"),
            protocol::primitives::data_frame(b"item-payload-123456"),
        ];
        let corr = 200 + i as i64;
        set_correlation_id(&mut req, corr);
        assert_oom(req, corr);
    }

    let mut mm_h = vec![0u8; 24];
    write_i32_le(&mut mm_h, 0, OP_MULTIMAP_PUT);
    let mut mm_req = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: mm_h,
        },
        protocol::primitives::string_frame("mm"),
        protocol::primitives::data_frame(b"mk"),
        protocol::primitives::data_frame(b"mv-123456"),
    ];
    set_correlation_id(&mut mm_req, 205);
    assert_oom(mm_req, 205);

    let mut pn_h = vec![0u8; 25];
    write_i32_le(&mut pn_h, 0, OP_PN_COUNTER_ADD);
    protocol::fixed::write_i64_le(&mut pn_h, 16, 1);
    pn_h[24] = 0;
    let mut pn_req = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: pn_h,
        },
        protocol::primitives::string_frame("pn_counter_oom"),
    ];
    set_correlation_id(&mut pn_req, 206);
    assert_oom(pn_req, 206);

    let mut hll_h = vec![0u8; 24];
    write_i32_le(&mut hll_h, 0, OP_HLL_ADD);
    protocol::fixed::write_i64_le(&mut hll_h, 16, 42);
    let mut hll_req = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: hll_h,
        },
        protocol::primitives::string_frame("hll_oom"),
    ];
    set_correlation_id(&mut hll_req, 207);
    assert_oom(hll_req, 207);

    // 4. SQL INSERT
    let create_sql = codecs::sql::encode_execute_request(
        "CREATE MAPPING oom_tbl (id INT, name VARCHAR) TYPE IMap",
        [9u8; 32],
        208,
    );
    let create_rep = dispatch(create_sql, 1, &ctx);
    assert_ne!(msg_type(&create_rep[0]), 0);
    let ins_sql = codecs::sql::encode_execute_request(
        "INSERT INTO oom_tbl VALUES (1, 'alice')",
        [10u8; 32],
        209,
    );
    assert_oom(ins_sql, 209);

    // 5. Transaction commit
    let txn_id = txn_service.try_begin().unwrap();
    txn_service.buffer_put(txn_id, "m".into(), b"tk".to_vec(), b"tv".to_vec());
    let mut tx_h = vec![0u8; 33];
    write_i32_le(&mut tx_h, 0, OP_TXN_COMMIT);
    protocol::fixed::write_uuid(&mut tx_h, 16, Some(txn_id));
    let mut tx_req = vec![Frame {
        flags: UNFRAGMENTED,
        content: tx_h,
    }];
    set_correlation_id(&mut tx_req, 210);
    assert_oom(tx_req, 210);

    // None of the rejected writes emitted WAL or WAN records.
    assert_eq!(wal.0.load(Ordering::Relaxed), 0);
    assert_eq!(wan.0.load(Ordering::Relaxed), 0);
}
