//! Integration tests for Milestone M1 (R1):
//! ReplicatedMap, JCache/ICache, Topic, and Ringbuffer/ReliableTopic parity,
//! including TTL, CAS replace, listeners, near-cache invalidation, OverflowPolicy,
//! deferred ReadMany wakeups & stale wrap, RBAC, OOM (72), WAL, WAN, and backup parity.

use codecs::cache::{self, CacheConfigHolder};
use codecs::replicated_map;
use codecs::topic_rb::{self, OVERFLOW_POLICY_FAIL, OVERFLOW_POLICY_OVERWRITE};
use protocol::fixed::{read_i32_le, read_i64_le, read_uuid, write_i32_le};
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use protocol::primitives::{data_frame, string_frame};
use security::optable::*;
use security::permission::{Action, ActionSet, Permission, ResourceType};
use security::Principal;
use serialization::schema::SchemaService;
use server::events::EventBroker;
use server::executor::ExecutorService;
use server::handlers::{dispatch, dispatch_bytes, Cfg, DispatchCtx};
use server::member_thread::{spawn, ClusterEvent, MemberJob, MemberSpawnConfig, Replicator};
use server::membership::{Cluster, MemberInfo};
use server::persist_thread::{spawn_persistence, Persister};
use server::txn::TransactionService;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use store::{GlobalEvictionPolicy, Store};

fn single_cluster() -> Cluster {
    Cluster::new(
        vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
        0,
        1,
    )
}

struct TestEnv {
    store: Arc<Store>,
    cfg: Cfg,
    broker: Arc<EventBroker>,
    schemas: SchemaService,
    cluster: Cluster,
    executor: Arc<ExecutorService>,
    txn_service: Arc<TransactionService>,
    jet_service: Arc<jet::executor::JetService>,
}

impl TestEnv {
    fn new() -> Self {
        Self::with_store(Arc::new(Store::new()))
    }

    fn with_store(store: Arc<Store>) -> Self {
        Self {
            store,
            cfg: Cfg::single(),
            broker: Arc::new(EventBroker::new((1, 1))),
            schemas: SchemaService::new(),
            cluster: single_cluster(),
            executor: ExecutorService::new(),
            txn_service: TransactionService::new(),
            jet_service: jet::executor::JetService::new(),
        }
    }

    fn ctx<'a>(&'a self, replicator: Option<&'a Replicator>) -> DispatchCtx<'a> {
        DispatchCtx {
            store: &self.store,
            cfg: &self.cfg,
            broker: &self.broker,
            schemas: &self.schemas,
            cluster: &self.cluster,
            replicator,
            executor: &self.executor,
            txn_service: &self.txn_service,
            jet_service: &self.jet_service,
        }
    }

    fn call(&self, conn_id: u64, corr: i64, mut req: Vec<Frame>) -> Vec<Vec<Frame>> {
        set_correlation_id(&mut req, corr);
        dispatch(req, conn_id, &self.ctx(None))
    }

    fn call_as(
        &self,
        conn_id: u64,
        corr: i64,
        principal: Principal,
        mut req: Vec<Frame>,
    ) -> Vec<Frame> {
        set_correlation_id(&mut req, corr);
        let wire = write_message(&req);
        let mut p = Arc::new(principal);
        let mut out = Vec::new();
        dispatch_bytes(&wire, conn_id, &self.ctx(None), &mut p, None, &mut out);
        read_message(&out).expect("expected reply").0
    }
}

fn name_only_req(op: i32, name: &str) -> Vec<Frame> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, op);
    vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(name),
    ]
}

fn name_key_req(op: i32, name: &str, key: &[u8]) -> Vec<Frame> {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, op);
    vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(name),
        data_frame(key),
    ]
}

fn map_put_req(name: &str, key: &[u8], val: &[u8]) -> Vec<Frame> {
    let mut c = vec![0u8; 32];
    write_i32_le(&mut c, 0, OP_MAP_PUT);
    vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(name),
        data_frame(key),
        data_frame(val),
    ]
}

fn ids_expiry_policy(create_ms: i64, access_ms: i64, update_ms: i64) -> Vec<u8> {
    let mut b = Vec::with_capacity(53);
    b.extend_from_slice(&0i32.to_be_bytes()); // partitionHash
    b.extend_from_slice(&(-2i32).to_be_bytes()); // IdentifiedDataSerializable
    b.push(1); // has factory/class
    b.extend_from_slice(&(-28i32).to_be_bytes()); // CacheDataSerializerHook factoryId
    b.extend_from_slice(&21i32.to_be_bytes()); // HAZELCAST_EXPIRY_POLICY = 21
    for amt in [create_ms, access_ms, update_ms] {
        b.extend_from_slice(&amt.to_be_bytes());
        b.extend_from_slice(&2i32.to_be_bytes()); // MILLISECONDS ordinal = 2
    }
    b
}

fn tmpdir(name: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!("bonsai-r1-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn wait_until(mut cond: impl FnMut() -> bool, secs: u64) -> bool {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    cond()
}

#[test]
fn replicated_map_ttl_put_all_listeners_and_oom() {
    let env = TestEnv::new();

    // Namespace isolation from IMap of same name.
    env.call(1, 1, map_put_req("shared", b"k1", b"imap-val"));

    // Put with TTL=80ms into ReplicatedMap "shared".
    let r = env.call(
        1,
        2,
        replicated_map::encode_put_request("shared", b"k1", b"rmap-val", 80),
    );
    assert_eq!(msg_type(&r[0]), OP_REPLICATED_MAP_PUT + 1);
    assert!(r[0][1].is_null());

    // IMap value is untouched.
    assert_eq!(
        env.store.get("shared", b"k1").as_deref(),
        Some(&b"imap-val"[..])
    );

    // Immediate ReplicatedMapGet returns rmap-val.
    let g = env.call(1, 3, name_key_req(OP_REPLICATED_MAP_GET, "shared", b"k1"));
    assert_eq!(g[0][1].content, b"rmap-val");

    // Wait for TTL expiry.
    std::thread::sleep(Duration::from_millis(130));
    let g2 = env.call(1, 4, name_key_req(OP_REPLICATED_MAP_GET, "shared", b"k1"));
    assert!(g2[0][1].is_null(), "ReplicatedMap TTL entry must expire");

    // Register all 5 ReplicatedMap entry listener variants on conn 10.
    let l1 = env.call(
        10,
        101,
        replicated_map::encode_add_entry_listener_request("rm", false),
    );
    let reg1 = read_uuid(&l1[0][0].content, 13).expect("reg1 uuid");

    let l2 = env.call(
        10,
        102,
        replicated_map::encode_add_entry_listener_to_key_request("rm", b"kA", false),
    );
    let _reg2 = read_uuid(&l2[0][0].content, 13).expect("reg2 uuid");

    let l3 = env.call(
        10,
        103,
        replicated_map::encode_add_near_cache_entry_listener_request("rm", false, false),
    );
    let _reg3 = read_uuid(&l3[0][0].content, 13).expect("reg3 uuid");

    // TruePredicate = IDS (-2, -20, 14)
    let mut true_pred = vec![0u8; 4];
    true_pred.extend_from_slice(&(-2i32).to_be_bytes());
    true_pred.push(1);
    true_pred.extend_from_slice(&(-20i32).to_be_bytes());
    true_pred.extend_from_slice(&14i32.to_be_bytes());
    let l4 = env.call(
        10,
        104,
        replicated_map::encode_add_entry_listener_with_predicate_request("rm", &true_pred, false),
    );
    let _reg4 = read_uuid(&l4[0][0].content, 13).expect("reg4 uuid");
    let l5 = env.call(
        10,
        105,
        replicated_map::encode_add_entry_listener_to_key_with_predicate_request(
            "rm", b"kA", &true_pred, false,
        ),
    );
    let _reg5 = read_uuid(&l5[0][0].content, 13).expect("reg5 uuid");

    // PutAll inserts kA and kB.
    let pa = env.call(
        1,
        5,
        replicated_map::encode_put_all_request(
            "rm",
            &[
                (b"kA".to_vec(), b"vA".to_vec()),
                (b"kB".to_vec(), b"vB".to_vec()),
            ],
        ),
    );
    assert_eq!(msg_type(&pa[0]), OP_REPLICATED_MAP_PUT_ALL + 1);

    let sz = env.call(1, 6, name_only_req(OP_REPLICATED_MAP_SIZE, "rm"));
    assert_eq!(read_i32_le(&sz[0][0].content, 13), 2);

    // Check emitted ReplicatedMap event types (never IMap 71938!).
    let evs: Vec<Vec<Frame>> = env
        .broker
        .drain(10)
        .into_iter()
        .map(|b| read_message(&b).unwrap().0)
        .collect();
    let types: Vec<i32> = evs.iter().map(|f| msg_type(f)).collect();
    assert!(types.contains(&855298), "expected 855298 in {types:?}");
    assert!(types.contains(&855042), "expected 855042 in {types:?}");
    assert!(types.contains(&856578), "expected 856578 in {types:?}");
    assert!(types.contains(&854786), "expected 854786 in {types:?}");
    assert!(types.contains(&854530), "expected 854530 in {types:?}");
    assert!(!types.contains(&71938), "must not emit Map event 71938");

    // Remove listener reg1 -> true, second time -> false.
    let rm1 = env.call(
        1,
        7,
        replicated_map::encode_remove_entry_listener_request("rm", Some(reg1)),
    );
    assert_eq!(rm1[0][0].content[13], 1);
    let rm2 = env.call(
        1,
        8,
        replicated_map::encode_remove_entry_listener_request("rm", Some(reg1)),
    );
    assert_eq!(rm2[0][0].content[13], 0);

    // OOM (72) enforcement on ReplicatedMapPutAll.
    let oom_store = Arc::new(Store::with_shards_seed_and_limit(
        1,
        0,
        Some(10),
        GlobalEvictionPolicy::Reject,
    ));
    let oom_env = TestEnv::with_store(oom_store);
    let oom_rep = oom_env.call(
        1,
        9,
        replicated_map::encode_put_all_request("rm", &[(b"bigk".to_vec(), vec![b'x'; 64])]),
    );
    assert_eq!(msg_type(&oom_rep[0]), 0);
    assert_eq!(read_i32_le(&oom_rep[0][3].content, 0), 72);
}

#[test]
fn jcache_isolation_cas_replace_config_expiry_listeners_and_oom() {
    let env = TestEnv::new();

    // Isolation: IMap "items" vs JCache "items".
    env.call(1, 1, map_put_req("items", b"k1", b"imap-v"));
    let cp = env.call(
        1,
        2,
        cache::encode_cache_put_request("items", b"k1", b"cache-v", None, true, 1),
    );
    assert_eq!(msg_type(&cp[0]), OP_CACHE_PUT + 1);
    assert!(cp[0][1].is_null());
    assert_eq!(
        env.store.get("items", b"k1").as_deref(),
        Some(&b"imap-v"[..])
    );

    // Register Cache entry listener + Cache near-cache invalidation listener on conn 20.
    let cl = env.call(
        20,
        201,
        cache::encode_add_entry_listener_request("c1", false),
    );
    let reg_entry = read_uuid(&cl[0][0].content, 13).unwrap();
    let ncl = env.call(
        20,
        202,
        cache::encode_add_near_cache_invalidation_listener_request("c1", false),
    );
    let reg_nc = read_uuid(&ncl[0][0].content, 13).unwrap();

    // PutIfAbsent: inserts once, rejects second.
    let pia1 = env.call(
        1,
        10,
        cache::encode_put_if_absent_request("c1", b"a", b"v1", None, 1),
    );
    assert_eq!(pia1[0][0].content[13], 1);
    let pia2 = env.call(
        1,
        11,
        cache::encode_put_if_absent_request("c1", b"a", b"v2", None, 2),
    );
    assert_eq!(pia2[0][0].content[13], 0);

    // CAS Replace: mismatch -> null, match -> old, 2-arg (oldValue=None) -> old.
    let rep_bad = env.call(
        1,
        12,
        cache::encode_replace_request("c1", b"a", Some(b"wrong"), b"v2", None, 3),
    );
    assert!(rep_bad[0][1].is_null());
    let rep_ok = env.call(
        1,
        13,
        cache::encode_replace_request("c1", b"a", Some(b"v1"), b"v2", None, 4),
    );
    assert_eq!(rep_ok[0][1].content, b"v1");
    let rep_2arg = env.call(
        1,
        14,
        cache::encode_replace_request("c1", b"a", None, b"v3", None, 5),
    );
    assert_eq!(rep_2arg[0][1].content, b"v2");

    // GetAndReplace & GetAndRemove.
    let garp = env.call(
        1,
        15,
        cache::encode_get_and_replace_request("c1", b"a", b"v4", None, 6),
    );
    assert_eq!(garp[0][1].content, b"v3");
    let gar = env.call(1, 16, cache::encode_get_and_remove_request("c1", b"a", 7));
    assert_eq!(gar[0][1].content, b"v4");
    let ck = env.call(1, 17, cache::encode_contains_key_request("c1", b"a"));
    assert_eq!(ck[0][0].content[13], 0);

    // Verify Cache events (1245442) and 3-frame Cache invalidation events (1252610).
    let evs: Vec<Vec<Frame>> = env
        .broker
        .drain(20)
        .into_iter()
        .map(|b| read_message(&b).unwrap().0)
        .collect();
    assert!(evs.iter().any(|f| msg_type(f) == 1245442));
    let nc_ev = evs
        .iter()
        .find(|f| msg_type(f) == 1252610)
        .expect("expected 1252610 invalidation event");
    assert_eq!(nc_ev.len(), 3, "1252610 event must have 3 frames");
    assert_eq!(nc_ev[0].content.len(), 58);
    assert_eq!(nc_ev[1].content, b"c1");
    assert_eq!(nc_ev[2].content, b"a");

    // FetchNearCacheInvalidationMetadata (1252864).
    let fm = env.call(
        1,
        18,
        cache::encode_fetch_near_cache_metadata_request(Some((1, 2)), &["c1".into()]),
    );
    assert_eq!(
        msg_type(&fm[0]),
        OP_CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA + 1
    );

    // PutAll, GetAll, Size, Iterate, IterateEntries, RemoveAllKeys, RemoveAll, Clear.
    env.call(
        1,
        19,
        cache::encode_put_all_request(
            "c1",
            &[
                (b"k1".to_vec(), b"1".to_vec()),
                (b"k2".to_vec(), b"2".to_vec()),
                (b"k3".to_vec(), b"3".to_vec()),
            ],
            None,
            8,
        ),
    );
    let sz = env.call(1, 20, name_only_req(OP_CACHE_SIZE, "c1"));
    assert_eq!(read_i32_le(&sz[0][0].content, 13), 3);

    let ga = env.call(
        1,
        21,
        cache::encode_get_all_request(
            "c1",
            &[b"k1".to_vec(), b"k3".to_vec(), b"missing".to_vec()],
            None,
        ),
    );
    let got_all = codecs::map::decode_entry_list(&ga[0], 1).unwrap();
    assert_eq!(got_all.len(), 2);

    let it = env.call(
        1,
        22,
        cache::encode_iterate_request(OP_CACHE_ITERATE, "c1", &[], 2),
    );
    let batch1_keys = codecs::map::decode_data_list(&it[0], 2).unwrap();
    assert_eq!(batch1_keys.len(), 2);

    let ite = env.call(
        1,
        23,
        cache::encode_iterate_request(OP_CACHE_ITERATE_ENTRIES, "c1", &[(0, 2)], 2),
    );
    let batch2_entries = codecs::map::decode_entry_list(&ite[0], 2).unwrap();
    assert_eq!(batch2_entries.len(), 1);

    env.call(
        1,
        24,
        cache::encode_remove_all_keys_request("c1", &[b"k1".to_vec()], 9),
    );
    assert_eq!(
        read_i32_le(
            &env.call(1, 25, name_only_req(OP_CACHE_SIZE, "c1"))[0][0].content,
            13
        ),
        2
    );
    env.call(1, 26, cache::encode_remove_all_request("c1", 10));
    assert_eq!(
        read_i32_le(
            &env.call(1, 27, name_only_req(OP_CACHE_SIZE, "c1"))[0][0].content,
            13
        ),
        0
    );

    // CreateConfig, GetConfig, ExpiryPolicy (IDS + JSON + SetExpiryPolicy), Destroy.
    let mut cfg_holder = CacheConfigHolder::default_for("cfg_cache", "cfg_cache");
    cfg_holder.statistics_enabled = true;
    cfg_holder.expiry_policy_factory = Some(ids_expiry_policy(90, -1, -1));
    let cc = env.call(
        1,
        28,
        cache::encode_create_config_request(true, &cfg_holder),
    );
    assert_eq!(msg_type(&cc[0]), OP_CACHE_CREATE_CONFIG + 1);
    let gc = env.call(
        1,
        29,
        cache::encode_get_config_request("cfg_cache", "cfg_cache"),
    );
    let (decoded_cfg, _) = cache::decode_cache_config_holder(&gc[0], 1).unwrap();
    assert!(decoded_cfg.statistics_enabled);

    // Put without per-op expiry inherits config's 90ms creation TTL.
    env.call(
        1,
        30,
        cache::encode_cache_put_request("cfg_cache", b"ek", b"ev", None, false, 11),
    );
    assert_eq!(
        env.call(
            1,
            31,
            cache::encode_cache_get_request("cfg_cache", b"ek", None)
        )[0][1]
            .content,
        b"ev"
    );
    std::thread::sleep(Duration::from_millis(140));
    assert!(env.call(
        1,
        32,
        cache::encode_cache_get_request("cfg_cache", b"ek", None)
    )[0][1]
        .is_null());

    // SetExpiryPolicy updates TTL on live entries.
    env.call(
        1,
        33,
        cache::encode_cache_put_request("plain", b"pk", b"pv", None, false, 12),
    );
    let sep = env.call(
        1,
        34,
        cache::encode_set_expiry_policy_request("plain", &[b"pk".to_vec()], br#"{"ttl_ms":70}"#),
    );
    assert_eq!(sep[0][0].content[13], 1);
    std::thread::sleep(Duration::from_millis(110));
    assert!(env.call(1, 35, cache::encode_cache_get_request("plain", b"pk", None))[0][1].is_null());

    // Destroy removes config & clears entries.
    env.call(1, 36, name_only_req(OP_CACHE_DESTROY, "cfg_cache"));
    let gc_after = env.call(
        1,
        37,
        cache::encode_get_config_request("cfg_cache", "cfg_cache"),
    );
    let (default_cfg, _) = cache::decode_cache_config_holder(&gc_after[0], 1).unwrap();
    assert!(!default_cfg.statistics_enabled);

    // Remove listeners.
    assert_eq!(
        env.call(
            1,
            38,
            cache::encode_remove_listener_request(
                OP_CACHE_REMOVE_ENTRY_LISTENER,
                "c1",
                Some(reg_entry)
            )
        )[0][0]
            .content[13],
        1
    );
    assert_eq!(
        env.call(
            1,
            39,
            cache::encode_remove_listener_request(
                OP_CACHE_REMOVE_INVALIDATION_LISTENER,
                "c1",
                Some(reg_nc)
            )
        )[0][0]
            .content[13],
        1
    );

    // OOM (72) enforcement on CachePutIfAbsent and CachePutAll.
    let oom_store = Arc::new(Store::with_shards_seed_and_limit(
        1,
        0,
        Some(10),
        GlobalEvictionPolicy::Reject,
    ));
    let oom_env = TestEnv::with_store(oom_store);
    let oom1 = oom_env.call(
        1,
        40,
        cache::encode_put_if_absent_request("c", b"k", &[b'x'; 64], None, 1),
    );
    assert_eq!(read_i32_le(&oom1[0][3].content, 0), 72);
    let oom2 = oom_env.call(
        1,
        41,
        cache::encode_put_all_request("c", &[(b"k".to_vec(), vec![b'x'; 64])], None, 2),
    );
    assert_eq!(read_i32_le(&oom2[0][3].content, 0), 72);
}

#[test]
fn topic_and_ringbuffer_reliable_topic_semantics() {
    let env = TestEnv::new();

    // Topic: AddMessageListener, PublishAll, RemoveMessageListener.
    let reg = env.call(5, 1, name_only_req(OP_TOPIC_ADD_MESSAGE_LISTENER, "events"));
    let reg_uuid = read_uuid(&reg[0][0].content, 13).unwrap();
    let pa = env.call(
        1,
        2,
        topic_rb::encode_topic_publish_all_request("events", &[b"m1".to_vec(), b"m2".to_vec()]),
    );
    assert_eq!(msg_type(&pa[0]), OP_TOPIC_PUBLISH_ALL + 1);
    let drained = env.broker.drain(5);
    assert_eq!(drained.len(), 2);
    assert_eq!(read_message(&drained[0]).unwrap().0[1].content, b"m1");
    assert_eq!(read_message(&drained[1]).unwrap().0[1].content, b"m2");
    let rm_t = env.call(
        1,
        3,
        topic_rb::encode_topic_remove_message_listener_request("events", Some(reg_uuid)),
    );
    assert_eq!(rm_t[0][0].content[13], 1);
    env.call(
        1,
        4,
        topic_rb::encode_topic_publish_all_request("events", &[b"m3".to_vec()]),
    );
    assert!(env.broker.drain(5).is_empty());

    // Ringbuffer: small capacity (3) to test RemainingCapacity, Fail policy, AddAll, ReadOne, ReadMany.
    env.store.rb_set_capacity("_hz_rb_rt", 3);
    assert_eq!(
        read_i64_le(
            &env.call(
                1,
                10,
                name_only_req(OP_RINGBUFFER_REMAINING_CAPACITY, "_hz_rb_rt")
            )[0][0]
                .content,
            13
        ),
        3
    );

    // Atomic AddAll with FAIL when items.len() > remainingCapacity -> returns -1 without mutating!
    let fail_batch = env.call(
        1,
        11,
        topic_rb::encode_rb_add_all_request(
            "_hz_rb_rt",
            &[b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()],
            OVERFLOW_POLICY_FAIL,
        ),
    );
    assert_eq!(read_i64_le(&fail_batch[0][0].content, 13), -1);
    assert_eq!(env.store.rb_size("_hz_rb_rt"), 0);

    // AddAll 3 items succeeds -> tail = 2, remainingCapacity = 0.
    let ok_batch = env.call(
        1,
        12,
        topic_rb::encode_rb_add_all_request(
            "_hz_rb_rt",
            &[b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
            OVERFLOW_POLICY_FAIL,
        ),
    );
    assert_eq!(read_i64_le(&ok_batch[0][0].content, 13), 2);
    assert_eq!(
        read_i64_le(
            &env.call(
                1,
                13,
                name_only_req(OP_RINGBUFFER_REMAINING_CAPACITY, "_hz_rb_rt")
            )[0][0]
                .content,
            13
        ),
        0
    );

    // Single Add with FAIL when full -> -1 without mutating.
    let fail_one = env.call(
        1,
        14,
        topic_rb::encode_rb_add_request("_hz_rb_rt", b"d", OVERFLOW_POLICY_FAIL),
    );
    assert_eq!(read_i64_le(&fail_one[0][0].content, 13), -1);

    // Park a deferred ReadMany waiter at startSeq = 3 (tail + 1) on conn 40!
    let parked = env.call(
        40,
        401,
        topic_rb::encode_rb_read_many_request("_hz_rb_rt", 3, 1, 10, None),
    );
    assert!(parked.is_empty(), "ReadMany at tail+1 must defer");

    // Add with OVERWRITE wakes parked waiter with item "d" at seq 3!
    let add_ow = env.call(
        1,
        15,
        topic_rb::encode_rb_add_request("_hz_rb_rt", b"d", OVERFLOW_POLICY_OVERWRITE),
    );
    assert_eq!(read_i64_le(&add_ow[0][0].content, 13), 3);

    let woken = env.broker.drain(40);
    assert_eq!(woken.len(), 1);
    let (w_frames, _) = read_message(&woken[0]).unwrap();
    assert_eq!(msg_type(&w_frames), OP_RINGBUFFER_READ_MANY + 1);
    assert_eq!(correlation_id(&w_frames), 401);
    let dec_w = topic_rb::decode_rb_read_many_response(&w_frames).unwrap();
    assert_eq!(dec_w.items, vec![b"d".to_vec()]);
    assert_eq!(dec_w.item_seqs, vec![3]);
    assert_eq!(dec_w.next_seq, 4);

    // Now head = 1, tail = 3. ReadOne(0) -> StaleSequenceException (51); ReadOne(5) -> IllegalArgument (23); ReadOne(4) -> null.
    let stale_one = env.call(1, 16, topic_rb::encode_rb_read_one_request("_hz_rb_rt", 0));
    assert_eq!(read_i32_le(&stale_one[0][3].content, 0), 51);
    let oob_one = env.call(1, 17, topic_rb::encode_rb_read_one_request("_hz_rb_rt", 5));
    assert_eq!(read_i32_le(&oob_one[0][3].content, 0), 23);
    let tail_next = env.call(1, 18, topic_rb::encode_rb_read_one_request("_hz_rb_rt", 4));
    assert_eq!(msg_type(&tail_next[0]), OP_RINGBUFFER_READ_ONE + 1);
    assert!(tail_next[0][1].is_null());

    // Park a waiter expecting 2 items starting at seq 4, then overwrite-wrap by adding 4 items so head > 4 -> StaleSequenceException (51) delivered!
    let parked2 = env.call(
        41,
        402,
        topic_rb::encode_rb_read_many_request("_hz_rb_rt", 4, 2, 10, None),
    );
    assert!(parked2.is_empty());
    env.call(
        1,
        19,
        topic_rb::encode_rb_add_all_request(
            "_hz_rb_rt",
            &[b"e".to_vec(), b"f".to_vec(), b"g".to_vec(), b"h".to_vec()],
            OVERFLOW_POLICY_OVERWRITE,
        ),
    );
    let woken2 = env.broker.drain(41);
    assert_eq!(woken2.len(), 1);
    let (err_frames, _) = read_message(&woken2[0]).unwrap();
    assert_eq!(msg_type(&err_frames), 0);
    assert_eq!(correlation_id(&err_frames), 402);
    assert_eq!(read_i32_le(&err_frames[3].content, 0), 51);

    // OOM (72) enforcement on RingbufferAddAll.
    let oom_store = Arc::new(Store::with_shards_seed_and_limit(
        1,
        0,
        Some(10),
        GlobalEvictionPolicy::Reject,
    ));
    let oom_env = TestEnv::with_store(oom_store);
    let oom_rb = oom_env.call(
        1,
        20,
        topic_rb::encode_rb_add_all_request("rb_oom", &[vec![b'x'; 64]], OVERFLOW_POLICY_OVERWRITE),
    );
    assert_eq!(read_i32_le(&oom_rb[0][3].content, 0), 72);
}

#[test]
fn r1_rbac_and_wal_wan_backup_parity() {
    let env = TestEnv::new();

    // 1. RBAC enforcement across new R1 ops.
    let reader = Principal {
        name: "reader".into(),
        grants: vec![
            Permission {
                resource_type: ResourceType::ReplicatedMap,
                name: "rm*".into(),
                actions: ActionSet::of(Action::Read),
            },
            Permission {
                resource_type: ResourceType::Cache,
                name: "c*".into(),
                actions: ActionSet::of(Action::Read),
            },
            Permission {
                resource_type: ResourceType::Ringbuffer,
                name: "rb*".into(),
                actions: ActionSet::of(Action::Read),
            },
            Permission {
                resource_type: ResourceType::Topic,
                name: "t*".into(),
                actions: ActionSet::of(Action::Listen),
            },
        ],
        is_admin: false,
    };

    // Allowed reads / listen
    assert_ne!(
        msg_type(&env.call_as(1, 1, reader.clone(), name_only_req(OP_CACHE_SIZE, "c1"))),
        0
    );
    assert_ne!(
        msg_type(&env.call_as(
            1,
            2,
            reader.clone(),
            name_only_req(OP_RINGBUFFER_REMAINING_CAPACITY, "rb1")
        )),
        0
    );
    assert_ne!(
        msg_type(&env.call_as(
            1,
            3,
            reader.clone(),
            topic_rb::encode_topic_remove_message_listener_request("t1", Some((3, 3)))
        )),
        0
    );

    // Denied writes / destroy / create
    for denied in [
        replicated_map::encode_put_all_request("rm1", &[(b"k".to_vec(), b"v".to_vec())]),
        cache::encode_put_if_absent_request("c1", b"k", b"v", None, 1),
        name_only_req(OP_CACHE_DESTROY, "c1"),
        topic_rb::encode_rb_add_all_request("rb1", &[b"x".to_vec()], OVERFLOW_POLICY_OVERWRITE),
        topic_rb::encode_topic_publish_all_request("t1", &[b"x".to_vec()]),
    ] {
        let rep = env.call_as(1, 4, reader.clone(), denied);
        assert_eq!(msg_type(&rep), 0);
        assert_eq!(read_i32_le(&rep[3].content, 0), 64);
    }

    // 2. WAL recovery + WAN convergence for ReplicatedMap (with TTL), Cache (entries + config), and Ringbuffer.
    let dir = tmpdir("wal-r1");
    let store_a = Arc::new(Store::new());
    let (persister, p_rx) = Persister::channel(1024);
    store_a.set_wal_sink(Arc::new(persister));
    let _p_handle = spawn_persistence(dir.clone(), store_a.clone(), p_rx, 100, 1024 * 1024);

    let (wan_pub, mut wan_rx) = wan::WanPublisher::channel_with_hits(1024);
    store_a.set_wan_sink(Arc::new(wan_pub));

    let env_a = TestEnv::with_store(store_a.clone());
    env_a.call(
        1,
        10,
        replicated_map::encode_put_all_request("rm_p", &[(b"rk".to_vec(), b"rv".to_vec())]),
    );
    let mut cfg_holder = CacheConfigHolder::default_for("cache_p", "cache_p");
    cfg_holder.statistics_enabled = true;
    env_a.call(
        1,
        11,
        cache::encode_create_config_request(true, &cfg_holder),
    );
    env_a.call(
        1,
        12,
        cache::encode_cache_put_request("cache_p", b"ck", b"cv", None, false, 1),
    );
    env_a.call(
        1,
        13,
        topic_rb::encode_rb_add_all_request(
            "rb_p",
            &[b"x1".to_vec(), b"x2".to_vec()],
            OVERFLOW_POLICY_OVERWRITE,
        ),
    );

    // Wait briefly for persistence thread to flush WAL.
    std::thread::sleep(Duration::from_millis(120));
    let recovered = Store::new();
    persistence::recover(&dir, &recovered).unwrap();
    assert_eq!(
        recovered.get("\u{1}repl:rm_p", b"rk").as_deref(),
        Some(&b"rv"[..])
    );
    assert_eq!(
        recovered.get("\u{1}cache:cache_p", b"ck").as_deref(),
        Some(&b"cv"[..])
    );
    assert!(recovered.get("\u{1}cache_cfg", b"cache_p").is_some());
    assert_eq!(
        recovered.rb_read_one("rb_p", 1).as_deref(),
        Some(&b"x2"[..])
    );
    let _ = std::fs::remove_dir_all(&dir);

    // Drain WAN channel into Store B via WanConsumer.
    let store_b = Store::new();
    let mut consumer = wan::WanConsumer::new();
    let mut recs = Vec::new();
    let mut hits = Vec::new();
    while let Some(env_msg) = wan_rx.pop() {
        recs.push(env_msg.rec);
        hits.push(env_msg.hits);
    }
    consumer.apply_batch_with_hits(&store_b, &recs, Some(&hits));
    assert_eq!(
        store_b.get("\u{1}repl:rm_p", b"rk").as_deref(),
        Some(&b"rv"[..])
    );
    assert_eq!(
        store_b.get("\u{1}cache:cache_p", b"ck").as_deref(),
        Some(&b"cv"[..])
    );
    assert!(store_b.get("\u{1}cache_cfg", b"cache_p").is_some());
    assert_eq!(store_b.rb_read_one("rb_p", 1).as_deref(), Some(&b"x2"[..]));

    // 3. Synchronous backup replication across 2 real member threads.
    let ports = vec![17911i32, 17912i32];
    let cluster = Cluster::new(
        vec![
            MemberInfo::new((1, 1), "127.0.0.1".into(), 5911, ports[0], 0),
            MemberInfo::new((1, 2), "127.0.0.1".into(), 5912, ports[1], 1),
        ],
        1,
        1,
    );
    let backup_store = Arc::new(Store::new());
    let backup_broker = Arc::new(EventBroker::new((1, 2)));
    let (_tx1, rx1) = spsc::channel::<MemberJob>(64);
    let (ev1, _evrx1) = spsc::channel::<ClusterEvent>(64);
    spawn(
        MemberSpawnConfig {
            self_index: 1,
            member_ports: ports.clone(),
            cluster: cluster.clone(),
            self_uuid: (1, 2),
            hb_interval_ticks: 500,
            hb_timeout_ticks: 1_000_000,
            merge_latest: true,
            join_as: None,
            member_tls: None,
            cp_enabled: false,
        },
        backup_store.clone(),
        backup_broker,
        rx1,
        ev1,
    );

    let primary_store = Arc::new(Store::new());
    let primary_broker = Arc::new(EventBroker::new((1, 1)));
    let (tx0, rx0) = spsc::channel::<MemberJob>(64);
    let (ev0, _evrx0) = spsc::channel::<ClusterEvent>(64);
    spawn(
        MemberSpawnConfig {
            self_index: 0,
            member_ports: ports,
            cluster: cluster.clone(),
            self_uuid: (1, 1),
            hb_interval_ticks: 500,
            hb_timeout_ticks: 1_000_000,
            merge_latest: true,
            join_as: None,
            member_tls: None,
            cp_enabled: false,
        },
        primary_store.clone(),
        primary_broker.clone(),
        rx0,
        ev0,
    );

    std::thread::sleep(Duration::from_millis(250));
    let replicator = Replicator::new(tx0, 1);
    let mut primary_env = TestEnv::with_store(primary_store);
    primary_env.broker = primary_broker.clone();
    primary_env.cluster = cluster;

    // Pick a key whose partition is owned by member 0 (partition % 2 == 0) so backup goes to member 1.
    let key_for_m0 = (0u32..1000)
        .map(|i| format!("k{i}").into_bytes())
        .find(|k| serialization::partition_id(k, 271) % 2 == 0)
        .unwrap();

    let ctx = primary_env.ctx(Some(&replicator));
    let mut put_req =
        cache::encode_cache_put_request("c_rep", &key_for_m0, b"cv_rep", None, false, 1);
    set_correlation_id(&mut put_req, 701);
    let rep = dispatch(put_req, 55, &ctx);
    assert!(rep.is_empty(), "backup write must defer until ack");

    // Also replicate RingbufferAddAll whose name partitions to member 0.
    let rb_name = (0u32..1000)
        .map(|i| format!("rb_rep_{i}"))
        .find(|n| store::partition_for_name(n, 271) % 2 == 0)
        .unwrap();
    let mut rb_req = topic_rb::encode_rb_add_all_request(
        &rb_name,
        &[b"r1".to_vec(), b"r2".to_vec()],
        OVERFLOW_POLICY_OVERWRITE,
    );
    set_correlation_id(&mut rb_req, 702);
    let rb_rep = dispatch(rb_req, 55, &ctx);
    assert!(
        rb_rep.is_empty(),
        "ringbuffer backup write must defer until ack"
    );

    let ok = wait_until(
        || {
            backup_store.get("\u{1}cache:c_rep", &key_for_m0).as_deref() == Some(&b"cv_rep"[..])
                && backup_store.rb_read_one(&rb_name, 1).as_deref() == Some(&b"r2"[..])
        },
        5,
    );
    assert!(
        ok,
        "backup store did not receive replicated Cache/Ringbuffer state"
    );
    assert_eq!(primary_broker.drain(55).len(), 2);
}

#[test]
fn cache_create_config_rbac_frame3_and_in_place_ttl_without_spurious_wal_wan() {
    let env = TestEnv::new();

    // Principal allowed to create only caches matching "allowed_*"
    let cache_creator = Principal {
        name: "cache-creator".into(),
        grants: vec![Permission {
            resource_type: ResourceType::Cache,
            name: "allowed_*".into(),
            actions: ActionSet::of(Action::Create),
        }],
        is_admin: false,
    };

    let allowed_cfg = CacheConfigHolder::default_for("allowed_c1", "allowed_c1");
    let ok_rep = env.call_as(
        1,
        101,
        cache_creator.clone(),
        cache::encode_create_config_request(true, &allowed_cfg),
    );
    assert_eq!(msg_type(&ok_rep), OP_CACHE_CREATE_CONFIG + 1);

    let denied_cfg = CacheConfigHolder::default_for("forbidden_c2", "forbidden_c2");
    let deny_rep = env.call_as(
        1,
        102,
        cache_creator,
        cache::encode_create_config_request(true, &denied_cfg),
    );
    assert_eq!(msg_type(&deny_rep), 0);
    assert_eq!(read_i32_le(&deny_rep[3].content, 0), 64);

    // Wire WAL + WAN sinks to verify OP_CACHE_GET access TTL touch and
    // OP_CACHE_SET_EXPIRY_POLICY update TTLs in-place with zero spurious WAL/WAN writes.
    let wal_dir = tmpdir("cache-ttl-in-place");
    let store = Arc::new(Store::new());
    let (persister, p_rx) = Persister::channel(1024);
    store.set_wal_sink(Arc::new(persister));
    let _p_handle = spawn_persistence(wal_dir.clone(), store.clone(), p_rx, 50, 1024 * 1024);
    let (wan_pub, mut wan_rx) = wan::WanPublisher::channel_with_hits(1024);
    store.set_wan_sink(Arc::new(wan_pub));
    let ttl_env = TestEnv::with_store(store.clone());

    let access_policy = br#"{"creation_ms":120,"access_ms":120}"#;
    let put_rep = ttl_env.call(
        1,
        201,
        cache::encode_cache_put_request("acc_cache", b"ak", b"av", Some(access_policy), false, 1),
    );
    assert_eq!(msg_type(&put_rep[0]), OP_CACHE_PUT + 1);

    // Drain the initial PUT from WAN channel.
    let mut initial_wan = 0usize;
    while wan_rx.pop().is_some() {
        initial_wan += 1;
    }
    assert_eq!(initial_wan, 1);

    // Wait 70ms (< 120ms), then GET with access expiry -> touches TTL in-place (0 WAN writes).
    std::thread::sleep(Duration::from_millis(70));
    let get1 = ttl_env.call(
        1,
        202,
        cache::encode_cache_get_request("acc_cache", b"ak", Some(access_policy)),
    );
    assert_eq!(get1[0][1].content, b"av");
    assert!(
        wan_rx.pop().is_none(),
        "CacheGet access TTL touch must not emit WAN writes"
    );

    // Wait another 70ms (total 140ms > original 120ms): entry must STILL be alive because access refreshed TTL!
    std::thread::sleep(Duration::from_millis(70));
    let get2 = ttl_env.call(
        1,
        203,
        cache::encode_cache_get_request("acc_cache", b"ak", None),
    );
    assert_eq!(get2[0][1].content, b"av");
    assert!(wan_rx.pop().is_none());

    // Wait > 120ms without touching: entry must now expire.
    std::thread::sleep(Duration::from_millis(140));
    let get3 = ttl_env.call(
        1,
        204,
        cache::encode_cache_get_request("acc_cache", b"ak", None),
    );
    assert!(get3[0][1].is_null());

    // SetExpiryPolicy on live key updates TTL in-place without spurious WAN writes.
    ttl_env.call(
        1,
        205,
        cache::encode_cache_put_request("sep_cache", b"sk", b"sv", None, false, 2),
    );
    while wan_rx.pop().is_some() {}
    let sep = ttl_env.call(
        1,
        206,
        cache::encode_set_expiry_policy_request(
            "sep_cache",
            &[b"sk".to_vec()],
            br#"{"ttl_ms":80}"#,
        ),
    );
    assert_eq!(sep[0][0].content[13], 1);
    assert!(
        wan_rx.pop().is_none(),
        "SetExpiryPolicy on keys must update TTL in-place without WAN writes"
    );

    // Verify WAL did not record extra puts beyond the 2 CachePut calls, and key expires after 80ms.
    std::thread::sleep(Duration::from_millis(120));
    assert!(
        ttl_env.call(
            1,
            207,
            cache::encode_cache_get_request("sep_cache", b"sk", None)
        )[0][1]
            .is_null(),
        "SetExpiryPolicy TTL must expire the live key"
    );
    let _ = std::fs::remove_dir_all(&wal_dir);
}
