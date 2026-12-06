use codecs::cache::{self, CacheConfigHolder};
use codecs::topic_rb::OVERFLOW_POLICY_FAIL;
use protocol::fixed::write_i32_le;
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{msg_type, set_correlation_id};
use protocol::primitives::string_frame;
use security::optable::*;
use security::permission::{Action, ActionSet, Permission, ResourceType};
use security::Principal;
use serialization::schema::SchemaService;
use server::events::EventBroker;
use server::executor::ExecutorService;
use server::handlers::{dispatch, dispatch_bytes, Cfg, DispatchCtx};
use server::membership::{Cluster, MemberInfo};
use server::txn::TransactionService;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use store::Store;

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
        Self {
            store: Arc::new(Store::new()),
            cfg: Cfg::single(),
            broker: Arc::new(EventBroker::new((1, 1))),
            schemas: SchemaService::new(),
            cluster: Cluster::new(
                vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
                0,
                1,
            ),
            executor: ExecutorService::new(),
            txn_service: TransactionService::new(),
            jet_service: jet::executor::JetService::new(),
        }
    }

    fn ctx(&self) -> DispatchCtx<'_> {
        DispatchCtx {
            store: &self.store,
            cfg: &self.cfg,
            broker: &self.broker,
            schemas: &self.schemas,
            cluster: &self.cluster,
            replicator: None,
            executor: &self.executor,
            txn_service: &self.txn_service,
            jet_service: &self.jet_service,
        }
    }

    fn call(&self, conn_id: u64, corr: i64, mut req: Vec<Frame>) -> Vec<Vec<Frame>> {
        set_correlation_id(&mut req, corr);
        dispatch(req, conn_id, &self.ctx())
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
        dispatch_bytes(&wire, conn_id, &self.ctx(), &mut p, None, &mut out);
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

fn ids_expiry_policy(create_ms: i64, access_ms: i64, update_ms: i64) -> Vec<u8> {
    let mut b = Vec::with_capacity(53);
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&(-2i32).to_be_bytes());
    b.push(1);
    b.extend_from_slice(&(-28i32).to_be_bytes());
    b.extend_from_slice(&21i32.to_be_bytes());
    for amt in [create_ms, access_ms, update_ms] {
        b.extend_from_slice(&amt.to_be_bytes());
        b.extend_from_slice(&2i32.to_be_bytes());
    }
    b
}

#[test]
fn jcache_destroy_resets_map_config() {
    let env = TestEnv::new();
    let mut cfg_holder = CacheConfigHolder::default_for("ephem", "ephem");
    cfg_holder.expiry_policy_factory = Some(ids_expiry_policy(-1, 50, -1));
    env.call(1, 1, cache::encode_create_config_request(true, &cfg_holder));
    env.call(1, 2, name_only_req(OP_CACHE_DESTROY, "ephem"));

    env.call(
        1,
        3,
        cache::encode_cache_put_request("ephem", b"k", b"v", None, false, 1),
    );
    std::thread::sleep(Duration::from_millis(90));
    let got = env.call(1, 4, cache::encode_cache_get_request("ephem", b"k", None));
    assert_eq!(
        got[0][1].content, b"v",
        "CacheDestroy must reset MapConfig max_idle_ms/max_size so recreated cache does not inherit destroyed cache's idle TTL"
    );
}

#[test]
fn jcache_replace_distinguishes_empty_old_value_from_null() {
    let env = TestEnv::new();
    env.call(
        1,
        1,
        cache::encode_cache_put_request("crepl", b"k", b"actual", None, false, 1),
    );
    let rep = env.call(
        1,
        2,
        cache::encode_replace_request("crepl", b"k", Some(b""), b"hijacked", None, 2),
    );
    assert!(
        rep[0][1].is_null(),
        "CacheReplace with non-null empty oldValue b\"\" must mismatch b\"actual\", not behave like oldValue == null"
    );
    assert_eq!(
        env.call(1, 3, cache::encode_cache_get_request("crepl", b"k", None))[0][1].content,
        b"actual"
    );
}

#[test]
fn jcache_fetch_near_cache_metadata_checks_list_cache_names_for_rbac() {
    let env = TestEnv::new();
    let reader = Principal {
        name: "c_reader".into(),
        grants: vec![Permission {
            resource_type: ResourceType::Cache,
            name: "allowed_*".into(),
            actions: ActionSet::of(Action::Read),
        }],
        is_admin: false,
    };
    let rep = env.call_as(
        1,
        1,
        reader,
        cache::encode_fetch_near_cache_metadata_request(Some((1, 2)), &["allowed_c1".into()]),
    );
    assert_eq!(
        msg_type(&rep),
        OP_CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA + 1,
        "scoped Cache Read grant for 'allowed_*' should permit FetchNearCacheInvalidationMetadata for ['allowed_c1']"
    );
}

#[test]
fn ringbuffer_fail_policy_is_atomic_under_concurrent_adds() {
    let store = Arc::new(Store::new());
    let rb_name = "rb_conc";
    store.rb_set_capacity(rb_name, 5);
    for i in 0..4 {
        assert_eq!(
            store
                .try_rb_add_with_policy(rb_name, vec![i], OVERFLOW_POLICY_FAIL)
                .unwrap(),
            Some(i as i64)
        );
    }
    let threads = 8;
    let barrier = Arc::new(Barrier::new(threads));
    let successes = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for t in 0..threads {
        let s = store.clone();
        let b = barrier.clone();
        let ok = successes.clone();
        handles.push(std::thread::spawn(move || {
            b.wait();
            if s.try_rb_add_with_policy(rb_name, vec![100 + t as u8], OVERFLOW_POLICY_FAIL)
                .unwrap()
                .is_some()
            {
                ok.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(
        successes.load(Ordering::Relaxed),
        1,
        "only 1 concurrent OverflowPolicy::Fail add may succeed at cap - 1"
    );
    assert_eq!(
        store.rb_head(rb_name),
        0,
        "OverflowPolicy::Fail must never overwrite head"
    );
    assert_eq!(store.rb_size(rb_name), 5);
}
