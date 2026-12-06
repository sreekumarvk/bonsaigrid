//! Black-box multi-node integration tests for distributed SQL JOINs via network
//! shuffle across 3 real `MemberHandler`s + `member::Transport` over loopback,
//! `Store`, `Replicator`, `EventBroker`, and `dispatch_bytes`.

use protocol::fixed::{write_i32_le, write_i64_le};
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{correlation_id, msg_type};
use protocol::primitives::{data_frame, decode_string, string_frame};
use query::json::{json_value_data, string_data};
use security::optable::{OP_CLIENT_SEND_SCHEMA, OP_MAP_PUT, OP_SQL_EXECUTE};
use security::Principal;
use serialization::compact::FieldValue;
use serialization::schema::{
    fixed_byte_size, FieldDescriptor, Schema, SchemaService, INT32, STRING,
};
use serialization::DATA_OFFSET;
use server::events::EventBroker;
use server::executor::ExecutorService;
use server::handlers::{dispatch_bytes, Cfg, DispatchCtx, Member, PARTITION_COUNT};
use server::member_thread::{spawn, ClusterEvent, MemberJob, MemberSpawnConfig, Replicator};
use server::membership::{Cluster, MemberInfo};
use server::txn::TransactionService;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use store::Store;

struct NodeCtx {
    store: Arc<Store>,
    broker: Arc<EventBroker>,
    schemas: SchemaService,
    replicator: Option<Replicator>,
    cfg: Cfg,
    executor: Arc<ExecutorService>,
    txn_service: Arc<TransactionService>,
    jet_service: Arc<jet::executor::JetService>,
}

struct LiveCluster {
    nodes: Vec<NodeCtx>,
    cluster: Cluster,
    next_conn: AtomicU64,
    next_corr: AtomicI64,
}

impl LiveCluster {
    fn start(ports: [i32; 3], backups: usize) -> Self {
        let members: Vec<MemberInfo> = (0..3)
            .map(|i| {
                MemberInfo::new(
                    (1, i as i64 + 1),
                    "127.0.0.1".into(),
                    5901 + i as i32,
                    ports[i],
                    i as u64,
                )
            })
            .collect();
        let cluster = Cluster::new(members, backups, 1);
        let cfg_members: Vec<Member> = (0..3i32)
            .map(|i| Member {
                uuid: (1, i as i64 + 1),
                host: "127.0.0.1".into(),
                port: 5901 + i,
            })
            .collect();

        let mut nodes = Vec::with_capacity(3);
        for i in 0..3 {
            let store = Arc::new(Store::with_shards_seed(1, i as u64));
            let broker = Arc::new(EventBroker::new((1, i as i64 + 1)));
            let schemas = SchemaService::new();
            store.set_schemas(schemas.clone());
            let (job_tx, job_rx) = spsc::channel::<MemberJob>(256);
            let (ev_tx, _ev_rx) = spsc::channel::<ClusterEvent>(64);
            spawn(
                MemberSpawnConfig {
                    self_index: i,
                    member_ports: ports.to_vec(),
                    cluster: cluster.clone(),
                    self_uuid: (1, i as i64 + 1),
                    hb_interval_ticks: 500,
                    hb_timeout_ticks: 1_000_000,
                    merge_latest: true,
                    join_as: None,
                    member_tls: None,
                    cp_enabled: false,
                },
                store.clone(),
                broker.clone(),
                job_rx,
                ev_tx,
            );
            let mut cfg = Cfg::single();
            cfg.members = cfg_members.clone();
            cfg.self_index = i;
            nodes.push(NodeCtx {
                store,
                broker,
                schemas,
                replicator: Some(Replicator::new(job_tx, backups)),
                cfg,
                executor: ExecutorService::new(),
                txn_service: TransactionService::new(),
                jet_service: jet::executor::JetService::new(),
            });
        }
        // Let all three member listeners bind before routing traffic.
        std::thread::sleep(Duration::from_millis(300));
        Self {
            nodes,
            cluster,
            next_conn: AtomicU64::new(100),
            next_corr: AtomicI64::new(1),
        }
    }

    fn key_owned_by(&self, prefix: &str, target_owner: usize) -> Vec<u8> {
        (0..4000)
            .map(|i| string_data(&format!("{prefix}-{i}")))
            .find(|k| {
                self.cluster
                    .owner_of(serialization::partition_id(k, PARTITION_COUNT))
                    == target_owner
            })
            .expect("must find key owned by target member")
    }

    fn dispatch_on(&self, node_idx: usize, req_bytes: &[u8], conn_id: u64) -> Vec<u8> {
        let n = &self.nodes[node_idx];
        let ctx = DispatchCtx {
            store: &n.store,
            cfg: &n.cfg,
            broker: &n.broker,
            schemas: &n.schemas,
            cluster: &self.cluster,
            replicator: n.replicator.as_ref(),
            executor: &n.executor,
            txn_service: &n.txn_service,
            jet_service: &n.jet_service,
        };
        let mut principal = Arc::new(Principal::anonymous_full());
        let mut out = Vec::new();
        dispatch_bytes(req_bytes, conn_id, &ctx, &mut principal, None, &mut out);
        if !out.is_empty() {
            return out;
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let drained = n.broker.drain(conn_id);
            if !drained.is_empty() {
                return drained.into_iter().next().unwrap();
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("timed out waiting for deferred response on member {node_idx} conn {conn_id}");
    }

    fn put_via_owner(&self, map: &str, key: &[u8], val: &[u8]) -> usize {
        let part = serialization::partition_id(key, PARTITION_COUNT);
        let owner = self.cluster.owner_of(part);
        let conn_id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let corr = self.next_corr.fetch_add(1, Ordering::Relaxed);
        let mut hdr = vec![0u8; 32];
        write_i32_le(&mut hdr, 0, OP_MAP_PUT);
        write_i64_le(&mut hdr, 4, corr);
        let req = write_message(&[
            Frame {
                flags: UNFRAGMENTED,
                content: hdr,
            },
            string_frame(map),
            data_frame(key),
            data_frame(val),
        ]);
        let reply = self.dispatch_on(owner, &req, conn_id);
        let (frames, _) = read_message(&reply).unwrap();
        assert_eq!(msg_type(&frames), OP_MAP_PUT + 1);
        assert_eq!(correlation_id(&frames), corr);
        owner
    }

    fn register_schema_all(&self, schema: &Schema) {
        let mut hdr = vec![0u8; 16];
        write_i32_le(&mut hdr, 0, OP_CLIENT_SEND_SCHEMA);
        let mut frames = vec![Frame {
            flags: UNFRAGMENTED,
            content: hdr,
        }];
        codecs::schema::encode_schema(&mut frames, schema);
        let req = write_message(&frames);
        for i in 0..self.nodes.len() {
            let conn_id = self.next_conn.fetch_add(1, Ordering::Relaxed);
            let reply = self.dispatch_on(i, &req, conn_id);
            let (resp, _) = read_message(&reply).unwrap();
            assert_eq!(msg_type(&resp), OP_CLIENT_SEND_SCHEMA + 1);
        }
    }

    fn exec_sql(&self, coord_idx: usize, sql: &str) -> Vec<Frame> {
        let conn_id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let corr = self.next_corr.fetch_add(1, Ordering::Relaxed);
        let mut qid = [0u8; 32];
        qid[..8].copy_from_slice(&conn_id.to_le_bytes());
        let req = write_message(&codecs::sql::encode_execute_request(sql, qid, corr));
        let reply = self.dispatch_on(coord_idx, &req, conn_id);
        let (frames, _) = read_message(&reply).unwrap();
        assert_eq!(correlation_id(&frames), corr);
        frames
    }
}

fn decode_sql_rows(frames: &[Frame]) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    assert_eq!(
        msg_type(frames),
        OP_SQL_EXECUTE + 1,
        "expected SQL execute response, got error/type {}",
        msg_type(frames)
    );
    assert!(
        frames[1].is_begin(),
        "expected List<SqlColumnMetadata> BEGIN"
    );
    let mut cols = Vec::new();
    let mut p = 2;
    while p < frames.len() && !frames[p].is_end() {
        assert!(frames[p].is_begin(), "expected column metadata BEGIN");
        let name = decode_string(&frames[p + 2]).unwrap();
        cols.push(name);
        assert!(frames[p + 3].is_end(), "expected column metadata END");
        p += 4;
    }
    assert!(frames[p].is_end(), "expected List<SqlColumnMetadata> END");
    let page_idx = p + 1;
    let (is_last, rows) = codecs::sql::decode_page(frames, page_idx).unwrap();
    assert!(is_last);
    (cols, rows)
}

fn assert_sql_exception(frames: &[Frame], needle: &str) {
    assert_eq!(msg_type(frames), 0, "expected exception message type 0");
    let wire = write_message(frames);
    assert!(
        wire.windows(b"HazelcastSqlException".len())
            .any(|w| w == b"HazelcastSqlException"),
        "expected HazelcastSqlException class in error response"
    );
    if !needle.is_empty() {
        assert!(
            wire.windows(needle.len()).any(|w| w == needle.as_bytes()),
            "expected error message containing {needle:?}"
        );
    }
}

fn encode_compact_record(schema: &Schema, values: &[(&str, FieldValue)]) -> Vec<u8> {
    let mut data = vec![0u8; schema.fixed_size_length];
    let mut offsets = vec![-1i32; schema.var_field_count];

    for fd in &schema.fields {
        let val = values.iter().find(|(n, _)| *n == fd.name).map(|(_, v)| v);
        if fixed_byte_size(fd.kind).is_some() {
            let off = fd.offset as usize;
            match (fd.kind, val) {
                (INT32, Some(FieldValue::I32(v))) => {
                    data[off..off + 4].copy_from_slice(&v.to_be_bytes());
                }
                (serialization::schema::INT64, Some(FieldValue::I64(v))) => {
                    data[off..off + 8].copy_from_slice(&v.to_be_bytes());
                }
                _ => {}
            }
        } else if fd.kind == STRING {
            if let Some(FieldValue::Str(s)) = val {
                offsets[fd.index as usize] = data.len() as i32;
                data.extend_from_slice(&(s.len() as i32).to_be_bytes());
                data.extend_from_slice(s.as_bytes());
            }
        }
    }

    let mut payload = Vec::new();
    payload.extend_from_slice(&schema.id.to_be_bytes());
    if schema.var_field_count > 0 {
        assert!(data.len() < 255, "test helper expects < 255B compact data");
        payload.extend_from_slice(&(data.len() as i32).to_be_bytes());
        payload.extend_from_slice(&data);
        for off in offsets {
            payload.push(if off < 0 { 0xff } else { off as u8 });
        }
    } else {
        payload.extend_from_slice(&data);
    }

    let mut out = Vec::with_capacity(DATA_OFFSET + payload.len());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&(-55i32).to_be_bytes());
    out.extend_from_slice(&payload);
    out
}

#[test]
fn cross_member_shuffle_backups1_primary_only_and_qualified_aliases() {
    let cl = LiveCluster::start([18901, 18902, 18903], 1);

    // Execute CREATE MAPPING only on coordinator (member 1).
    let cm_u = cl.exec_sql(
        1,
        "CREATE MAPPING u_m1 (id VARCHAR, name VARCHAR, dept_id VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    );
    assert_eq!(msg_type(&cm_u), OP_SQL_EXECUTE + 1);
    let cm_d = cl.exec_sql(
        1,
        "CREATE MAPPING d_m1 (id VARCHAR, name VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    );
    assert_eq!(msg_type(&cm_d), OP_SQL_EXECUTE + 1);

    // Place every matching pair on DIFFERENT primary members, with real MapPut
    // replication (backups = 1) so peer stores also hold backup replicas!
    let uk0 = cl.key_owned_by("u1-a", 0);
    let uk1 = cl.key_owned_by("u1-b", 1);
    let uk2 = cl.key_owned_by("u1-c", 2);
    let uk_excl = cl.key_owned_by("u1-excl", 0);
    let uk_null = cl.key_owned_by("u1-null", 1);

    assert_eq!(
        cl.put_via_owner(
            "u_m1",
            &uk0,
            &json_value_data(r#"{"name":"alice","dept_id":"d1"}"#)
        ),
        0
    );
    assert_eq!(
        cl.put_via_owner(
            "u_m1",
            &uk1,
            &json_value_data(r#"{"name":"charlie","dept_id":"d1"}"#)
        ),
        1
    );
    assert_eq!(
        cl.put_via_owner(
            "u_m1",
            &uk2,
            &json_value_data(r#"{"name":"diana","dept_id":"d2"}"#)
        ),
        2
    );
    // Excluded by WHERE u.name != 'bob'
    assert_eq!(
        cl.put_via_owner(
            "u_m1",
            &uk_excl,
            &json_value_data(r#"{"name":"bob","dept_id":"d1"}"#)
        ),
        0
    );
    // NULL/missing join key (dept_id omitted) -> excluded by INNER JOIN
    assert_eq!(
        cl.put_via_owner("u_m1", &uk_null, &json_value_data(r#"{"name":"eve"}"#)),
        1
    );

    // Departments on different primary members than matching users:
    let d_eng1 = string_data("eng-1");
    let d_eng2 = string_data("eng-2");
    let d_sales = string_data("sales-1");
    let eng1_owner = cl.put_via_owner("d_m1", &d_eng1, &json_value_data(r#"{"name":"eng"}"#));
    let eng2_owner = cl.put_via_owner("d_m1", &d_eng2, &json_value_data(r#"{"name":"eng"}"#));
    let _ = cl.put_via_owner("d_m1", &d_sales, &json_value_data(r#"{"name":"sales"}"#));

    // Add cross-owner users matching eng-1 and eng-2 explicitly on owners != eng*_owner.
    let cross_u1 = cl.key_owned_by("cu-1", (eng1_owner + 1) % 3);
    let cross_u2 = cl.key_owned_by("cu-2", (eng1_owner + 2) % 3);
    let cross_u3 = cl.key_owned_by("cu-3", (eng2_owner + 1) % 3);
    let cross_bob = cl.key_owned_by("cu-bob", (eng1_owner + 1) % 3);
    let cross_sales = cl.key_owned_by("cu-sales", (eng2_owner + 2) % 3);
    let cross_null = cl.key_owned_by("cu-null", 0);

    cl.put_via_owner(
        "u_m1",
        &cross_u1,
        &json_value_data(r#"{"name":"zara","dept_id":"eng-1"}"#),
    );
    cl.put_via_owner(
        "u_m1",
        &cross_u2,
        &json_value_data(r#"{"name":"maya","dept_id":"eng-1"}"#),
    );
    cl.put_via_owner(
        "u_m1",
        &cross_u3,
        &json_value_data(r#"{"name":"liam","dept_id":"eng-2"}"#),
    );
    cl.put_via_owner(
        "u_m1",
        &cross_bob,
        &json_value_data(r#"{"name":"bob","dept_id":"eng-1"}"#),
    );
    cl.put_via_owner(
        "u_m1",
        &cross_sales,
        &json_value_data(r#"{"name":"nina","dept_id":"sales-1"}"#),
    );
    cl.put_via_owner(
        "u_m1",
        &cross_null,
        &json_value_data(r#"{"name":"null-dept","dept_id":null}"#),
    );

    // Verify backup replica actually exists on backup peer for d_eng1 (primary-only must not double-count!).
    let p_eng1 = serialization::partition_id(&d_eng1, PARTITION_COUNT);
    let b_eng1 = cl.cluster.backups_of(p_eng1)[0];
    assert!(
        cl.nodes[b_eng1].store.get("d_m1", &d_eng1).is_some(),
        "backup peer must hold replica of d_m1 entry"
    );

    // Coordinate the JOIN from member 1 (non-zero coordinator) using AS alias,
    // INNER JOIN, colliding `id`/`name`, qualified SELECT/ON/WHERE/ORDER BY, and LIMIT.
    let resp = cl.exec_sql(
        1,
        "SELECT u.id, u.name, d.id, d.name \
         FROM u_m1 AS u INNER JOIN d_m1 d ON u.dept_id = d.id \
         WHERE u.name != 'bob' AND d.name = 'eng' \
         ORDER BY u.name DESC LIMIT 2",
    );
    let (cols, rows) = decode_sql_rows(&resp);
    assert_eq!(cols, vec!["u.id", "u.name", "d.id", "d.name"]);
    // Matching rows: zara (eng-1), maya (eng-1), liam (eng-2).
    // Ordered by u.name DESC LIMIT 2 -> zara, maya (with zero backup duplicates!).
    let u1_id = String::from_utf8_lossy(match query::json::decode_key_data(&cross_u1) {
        FieldValue::Str(ref s) => s.as_bytes(),
        _ => unreachable!(),
    })
    .into_owned();
    let u2_id = match query::json::decode_key_data(&cross_u2) {
        FieldValue::Str(s) => s,
        _ => unreachable!(),
    };
    assert_eq!(
        rows,
        vec![
            vec![
                Some(u1_id),
                Some("zara".into()),
                Some("eng-1".into()),
                Some("eng".into()),
            ],
            vec![
                Some(u2_id),
                Some("maya".into()),
                Some("eng-1".into()),
                Some("eng".into()),
            ],
        ]
    );
}

#[test]
fn multi_node_backups_zero_many_to_many_distinct_and_select_star_optional_fields() {
    // BONSAI_BACKUPS=0 across 3 nodes: Replicator::new(tx, 0) must still scatter/shuffle joins.
    let cl = LiveCluster::start([18911, 18912, 18913], 0);
    assert!(!cl.nodes[0].replicator.as_ref().unwrap().has_backups());

    cl.exec_sql(
        0,
        "CREATE MAPPING u_b0 (id VARCHAR, name VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    );
    cl.exec_sql(
        0,
        "CREATE MAPPING o_b0 (id VARCHAR, name VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    );

    // Duplicate join keys (many-to-many): 2 users with join_k="shared" on members 0 and 2;
    // 2 orders with join_k="shared" on members 1 and 2 -> 4 joined pairs.
    // Also optional json-flat fields: `nick` only on one user, `tier` only on one order.
    let uk_a = cl.key_owned_by("b0-u-a", 0);
    let uk_b = cl.key_owned_by("b0-u-b", 2);
    let ok_1 = cl.key_owned_by("b0-o-1", 1);
    let ok_2 = cl.key_owned_by("b0-o-2", 2);
    let uk_null = cl.key_owned_by("b0-u-null", 1);

    cl.put_via_owner(
        "u_b0",
        &uk_a,
        &json_value_data(r#"{"name":"ada","join_k":"shared","nick":"a1"}"#),
    );
    cl.put_via_owner(
        "u_b0",
        &uk_b,
        &json_value_data(r#"{"name":"ada","join_k":"shared"}"#),
    );
    cl.put_via_owner("u_b0", &uk_null, &json_value_data(r#"{"name":"ghost"}"#));

    cl.put_via_owner(
        "o_b0",
        &ok_1,
        &json_value_data(r#"{"name":"book","join_k":"shared","tier":"gold"}"#),
    );
    cl.put_via_owner(
        "o_b0",
        &ok_2,
        &json_value_data(r#"{"name":"pen","join_k":"shared"}"#),
    );

    // 1) SELECT * with colliding `id` and `name` + optional fields across members.
    let star_resp = cl.exec_sql(
        2,
        "SELECT * FROM u_b0 u JOIN o_b0 o ON u.join_k = o.join_k ORDER BY o.name ASC",
    );
    let (star_cols, star_rows) = decode_sql_rows(&star_resp);
    // Colliding columns must be qualified (`u.id`, `o.id`, `u.name`, `o.name`, `u.join_k`, `o.join_k`).
    for req_col in ["u.id", "o.id", "u.name", "o.name", "nick", "tier"] {
        assert!(
            star_cols.iter().any(|c| c == req_col),
            "SELECT * columns {star_cols:?} missing {req_col}"
        );
    }
    assert_eq!(
        star_rows.len(),
        4,
        "2x2 many-to-many join must yield 4 rows"
    );
    for r in &star_rows {
        assert_eq!(
            r.len(),
            star_cols.len(),
            "no jagged rows allowed: row {r:?} vs cols {star_cols:?}"
        );
    }
    let nick_idx = star_cols.iter().position(|c| c == "nick").unwrap();
    let tier_idx = star_cols.iter().position(|c| c == "tier").unwrap();
    let nick_some = star_rows
        .iter()
        .filter(|r| r[nick_idx].as_deref() == Some("a1"))
        .count();
    let nick_none = star_rows.iter().filter(|r| r[nick_idx].is_none()).count();
    let tier_some = star_rows
        .iter()
        .filter(|r| r[tier_idx].as_deref() == Some("gold"))
        .count();
    let tier_none = star_rows.iter().filter(|r| r[tier_idx].is_none()).count();
    assert_eq!((nick_some, nick_none), (2, 2));
    assert_eq!((tier_some, tier_none), (2, 2));

    // 2) DISTINCT across duplicate joined rows (`u.name` = "ada" for both users).
    let dist_resp = cl.exec_sql(
        0,
        "SELECT DISTINCT u.name, o.name FROM u_b0 u INNER JOIN o_b0 o ON u.join_k = o.join_k ORDER BY o.name ASC",
    );
    let (dist_cols, dist_rows) = decode_sql_rows(&dist_resp);
    assert_eq!(dist_cols, vec!["u.name", "o.name"]);
    assert_eq!(
        dist_rows,
        vec![
            vec![Some("ada".into()), Some("book".into())],
            vec![Some("ada".into()), Some("pen".into())],
        ]
    );
}

#[test]
fn compact_records_cross_member_join_with_schema_service() {
    let cl = LiveCluster::start([18921, 18922, 18923], 1);

    let emp_schema = Schema::new(
        "emp_compact".into(),
        vec![
            FieldDescriptor::new("id".into(), STRING),
            FieldDescriptor::new("name".into(), STRING),
            FieldDescriptor::new("dept_id".into(), INT32),
            FieldDescriptor::new("salary".into(), INT32),
        ],
    );
    let dept_schema = Schema::new(
        "dept_compact".into(),
        vec![
            FieldDescriptor::new("did".into(), INT32),
            FieldDescriptor::new("dept_name".into(), STRING),
        ],
    );
    cl.register_schema_all(&emp_schema);
    cl.register_schema_all(&dept_schema);

    // CREATE MAPPING only on coordinator for emp_c (with key_col `id` matching Compact field `id`
    // to verify non-duplication), and NO mapping for dept_c (exercises default `__key` + AutoExtractor).
    cl.exec_sql(
        0,
        "CREATE MAPPING emp_c (id VARCHAR, name VARCHAR, dept_id INT, salary INT) TYPE IMap OPTIONS ('valueFormat'='compact')",
    );

    let dk10 = cl.key_owned_by("dept-10", 0);
    let dk20 = cl.key_owned_by("dept-20", 1);
    cl.put_via_owner(
        "dept_c",
        &dk10,
        &encode_compact_record(
            &dept_schema,
            &[
                ("did", FieldValue::I32(10)),
                ("dept_name", FieldValue::Str("platform".into())),
            ],
        ),
    );
    cl.put_via_owner(
        "dept_c",
        &dk20,
        &encode_compact_record(
            &dept_schema,
            &[
                ("did", FieldValue::I32(20)),
                ("dept_name", FieldValue::Str("security".into())),
            ],
        ),
    );

    // Employees placed on DIFFERENT primary members from their matching departments:
    let ek1 = cl.key_owned_by("e-1", 1); // matches dept 10 (owner 0)
    let ek2 = cl.key_owned_by("e-2", 2); // matches dept 10 (owner 0)
    let ek3 = cl.key_owned_by("e-3", 0); // matches dept 20 (owner 1)
    let ek_low = cl.key_owned_by("e-low", 2); // filtered out by salary > 100

    cl.put_via_owner(
        "emp_c",
        &ek1,
        &encode_compact_record(
            &emp_schema,
            &[
                ("id", FieldValue::Str("e1".into())),
                ("name", FieldValue::Str("alice".into())),
                ("dept_id", FieldValue::I32(10)),
                ("salary", FieldValue::I32(150)),
            ],
        ),
    );
    cl.put_via_owner(
        "emp_c",
        &ek2,
        &encode_compact_record(
            &emp_schema,
            &[
                ("id", FieldValue::Str("e2".into())),
                ("name", FieldValue::Str("bob".into())),
                ("dept_id", FieldValue::I32(10)),
                ("salary", FieldValue::I32(220)),
            ],
        ),
    );
    cl.put_via_owner(
        "emp_c",
        &ek3,
        &encode_compact_record(
            &emp_schema,
            &[
                ("id", FieldValue::Str("e3".into())),
                ("name", FieldValue::Str("carol".into())),
                ("dept_id", FieldValue::I32(20)),
                ("salary", FieldValue::I32(190)),
            ],
        ),
    );
    cl.put_via_owner(
        "emp_c",
        &ek_low,
        &encode_compact_record(
            &emp_schema,
            &[
                ("id", FieldValue::Str("e4".into())),
                ("name", FieldValue::Str("dan".into())),
                ("dept_id", FieldValue::I32(20)),
                ("salary", FieldValue::I32(80)),
            ],
        ),
    );

    let resp = cl.exec_sql(
        0,
        "SELECT e.id, e.name, d.dept_name, e.salary \
         FROM emp_c e INNER JOIN dept_c d ON e.dept_id = d.did \
         WHERE e.salary > 100 \
         ORDER BY e.salary DESC",
    );
    let (cols, rows) = decode_sql_rows(&resp);
    assert_eq!(cols, vec!["e.id", "e.name", "d.dept_name", "e.salary"]);
    assert_eq!(
        rows,
        vec![
            vec![
                Some("e2".into()),
                Some("bob".into()),
                Some("platform".into()),
                Some("220".into()),
            ],
            vec![
                Some("e3".into()),
                Some("carol".into()),
                Some("security".into()),
                Some("190".into()),
            ],
            vec![
                Some("e1".into()),
                Some("alice".into()),
                Some("platform".into()),
                Some("150".into()),
            ],
        ]
    );
}

#[test]
fn invalid_and_unsupported_joins_return_hazelcast_sql_exception() {
    let cl = LiveCluster::start([18931, 18932, 18933], 1);

    // 1. Streaming JOIN rejected explicitly.
    let stream_err = cl.exec_sql(
        0,
        "SELECT STREAM * FROM u_err u JOIN o_err o ON u.id = o.uid",
    );
    assert_sql_exception(&stream_err, "JOIN cannot be combined");

    // 2. Aggregate + JOIN rejected explicitly.
    let agg_err = cl.exec_sql(
        0,
        "SELECT COUNT(*) FROM u_err u JOIN o_err o ON u.id = o.uid",
    );
    assert_sql_exception(&agg_err, "JOIN cannot be combined");

    // 3. LEFT JOIN rejected explicitly.
    let left_err = cl.exec_sql(
        0,
        "SELECT u.id FROM u_err u LEFT JOIN o_err o ON u.id = o.uid",
    );
    assert_sql_exception(&left_err, "only INNER JOIN is supported");

    // 4. Multi-node cluster with replicator == None rejected explicitly.
    let n = &cl.nodes[0];
    let ctx_no_rep = DispatchCtx {
        store: &n.store,
        cfg: &n.cfg,
        broker: &n.broker,
        schemas: &n.schemas,
        cluster: &cl.cluster,
        replicator: None,
        executor: &n.executor,
        txn_service: &n.txn_service,
        jet_service: &n.jet_service,
    };
    let req = write_message(&codecs::sql::encode_execute_request(
        "SELECT u.id FROM u_err u JOIN o_err o ON u.id = o.uid",
        [9u8; 32],
        77,
    ));
    let mut principal = Arc::new(Principal::anonymous_full());
    let mut out = Vec::new();
    dispatch_bytes(&req, 999, &ctx_no_rep, &mut principal, None, &mut out);
    let (frames, _) = read_message(&out).unwrap();
    assert_eq!(correlation_id(&frames), 77);
    assert_sql_exception(&frames, "replicator");
}

#[test]
fn unprojected_colliding_order_by_and_distinct_order_by_regression() {
    let cl = LiveCluster::start([18941, 18942, 18943], 1);

    cl.exec_sql(
        0,
        "CREATE MAPPING u_ord (id VARCHAR, name VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    );
    cl.exec_sql(
        0,
        "CREATE MAPPING o_ord (id VARCHAR, uid VARCHAR, name VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    );

    // Choose user names in OPPOSITE alphabetical order from order names so sorting by
    // unprojected colliding `o.name` produces a strictly different order from `u.name`.
    // Spread keys across all 3 primary owners.
    let u1 = string_data("u1");
    let u2 = string_data("u2");
    let u3 = string_data("u3");
    cl.put_via_owner("u_ord", &u1, &json_value_data(r#"{"name":"zoe"}"#));
    cl.put_via_owner("u_ord", &u2, &json_value_data(r#"{"name":"mia"}"#));
    cl.put_via_owner("u_ord", &u3, &json_value_data(r#"{"name":"amy"}"#));

    // Also add duplicate user name "zoe" on another id for DISTINCT + ORDER BY o.id DESC LIMIT 2.
    let u4 = string_data("u4");
    cl.put_via_owner("u_ord", &u4, &json_value_data(r#"{"name":"zoe"}"#));

    let o1 = string_data("o10");
    let o2 = string_data("o20");
    let o3 = string_data("o30");
    let o4 = string_data("o40");
    cl.put_via_owner(
        "o_ord",
        &o1,
        &json_value_data(r#"{"uid":"u1","name":"alpha"}"#),
    );
    cl.put_via_owner(
        "o_ord",
        &o2,
        &json_value_data(r#"{"uid":"u2","name":"beta"}"#),
    );
    cl.put_via_owner(
        "o_ord",
        &o3,
        &json_value_data(r#"{"uid":"u3","name":"gamma"}"#),
    );
    cl.put_via_owner(
        "o_ord",
        &o4,
        &json_value_data(r#"{"uid":"u4","name":"delta"}"#),
    );

    // 1) SELECT u.name FROM ... ORDER BY o.name ASC (unprojected colliding ORDER BY).
    let resp = cl.exec_sql(
        1,
        "SELECT u.name FROM u_ord u INNER JOIN o_ord o ON u.id = o.uid ORDER BY o.name ASC",
    );
    let (cols, rows) = decode_sql_rows(&resp);
    assert_eq!(cols, vec!["u.name"]);
    // Ordered by o.name ASC: alpha(zoe), beta(mia), delta(zoe), gamma(amy).
    assert_eq!(
        rows,
        vec![
            vec![Some("zoe".into())],
            vec![Some("mia".into())],
            vec![Some("zoe".into())],
            vec![Some("amy".into())],
        ]
    );

    // 2) SELECT DISTINCT u.name FROM ... ORDER BY o.id DESC LIMIT 2
    //    Ordered by o.id DESC: o40(zoe), o30(amy), o20(mia), o10(zoe) -> DISTINCT keeps
    //    (zoe), (amy), (mia), then LIMIT 2 -> [(zoe), (amy)].
    let dist_resp = cl.exec_sql(
        2,
        "SELECT DISTINCT u.name FROM u_ord u INNER JOIN o_ord o ON u.id = o.uid ORDER BY o.id DESC LIMIT 2",
    );
    let (dist_cols, dist_rows) = decode_sql_rows(&dist_resp);
    assert_eq!(dist_cols, vec!["u.name"]);
    assert_eq!(
        dist_rows,
        vec![vec![Some("zoe".into())], vec![Some("amy".into())]]
    );
}

#[test]
fn select_star_cross_bucket_partial_collision_and_non_colliding_order_by() {
    let cl = LiveCluster::start([18951, 18952, 18953], 0);

    cl.exec_sql(
        0,
        "CREATE MAPPING u_pcol (id VARCHAR, name VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    );
    cl.exec_sql(
        0,
        "CREATE MAPPING o_pcol (id VARCHAR, uid VARCHAR) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    );

    // Find two join keys that deterministically land in DIFFERENT shuffle buckets (mod 3).
    let jk_a = "key-bucket-a".to_string();
    let b_a = (query::distributed::shuffle_hash(&jk_a) as usize) % 3;
    let jk_b = (0..100)
        .map(|i| format!("key-bucket-{i}"))
        .find(|k| ((query::distributed::shuffle_hash(k) as usize) % 3) != b_a)
        .expect("must find second key in a different shuffle bucket");

    // In bucket A: optional `note` is ONLY on left (`u_pcol`).
    // In bucket B: optional `note` is ONLY on right (`o_pcol`).
    // Across buckets, `note` collides! Both `u.note` and `o.note` must survive
    // without shadowing or jagged alignment, and `ORDER BY o.rank ASC` (non-colliding)
    // must sort cleanly.
    cl.put_via_owner(
        "u_pcol",
        &string_data(&jk_a),
        &json_value_data(r#"{"name":"alice","note":"left-only"}"#),
    );
    cl.put_via_owner(
        "u_pcol",
        &string_data(&jk_b),
        &json_value_data(r#"{"name":"bob"}"#),
    );

    let ok_a = cl.key_owned_by("pcol-oa", 1);
    let ok_b = cl.key_owned_by("pcol-ob", 2);
    cl.put_via_owner(
        "o_pcol",
        &ok_a,
        &format!(r#"{{"uid":"{jk_a}","rank":2}}"#).pipe_json_data(),
    );
    cl.put_via_owner(
        "o_pcol",
        &ok_b,
        &format!(r#"{{"uid":"{jk_b}","rank":1,"note":"right-only"}}"#).pipe_json_data(),
    );

    let resp = cl.exec_sql(
        0,
        "SELECT * FROM u_pcol u JOIN o_pcol o ON u.id = o.uid ORDER BY o.rank ASC",
    );
    let (cols, rows) = decode_sql_rows(&resp);
    for req in ["u.id", "o.id", "name", "uid", "rank", "u.note", "o.note"] {
        assert!(
            cols.iter().any(|c| c == req),
            "SELECT * columns {cols:?} missing {req}"
        );
    }
    assert_eq!(rows.len(), 2);
    for r in &rows {
        assert_eq!(r.len(), cols.len(), "no jagged rows allowed");
    }

    let rank_idx = cols.iter().position(|c| c == "rank").unwrap();
    let unote_idx = cols.iter().position(|c| c == "u.note").unwrap();
    let onote_idx = cols.iter().position(|c| c == "o.note").unwrap();

    // Sorted by o.rank ASC -> rank=1 (jk_b) first, rank=2 (jk_a) second.
    assert_eq!(rows[0][rank_idx].as_deref(), Some("1"));
    assert_eq!(rows[0][unote_idx], None);
    assert_eq!(rows[0][onote_idx].as_deref(), Some("right-only"));

    assert_eq!(rows[1][rank_idx].as_deref(), Some("2"));
    assert_eq!(rows[1][unote_idx].as_deref(), Some("left-only"));
    assert_eq!(rows[1][onote_idx], None);
}

trait PipeJsonData {
    fn pipe_json_data(&self) -> Vec<u8>;
}
impl PipeJsonData for String {
    fn pipe_json_data(&self) -> Vec<u8> {
        json_value_data(self)
    }
}
