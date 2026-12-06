//! Live two-cluster WAN completeness tests:
//! - Initial full-state bootstrap sync (maps, TTLs, aux structures) with loop prevention
//! - Dynamic runtime topology management (add, remove, pause, resume, clear_queues, status)
//! - Framed LZ77+RLE compression + delta encoding and `wan_bytes_raw` / `wan_bytes_compressed`
//! - All 5 merge policies (`latest_update`, `higher_hits`, `pass_through`, `put_if_absent`, `discard`)

use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use server::metrics::Metrics;
use server::wan_thread::{
    spawn_wan_with_options, Backpressure, WanConfig, WanControlHandle, WanOptions,
    WanShutdownHandle,
};
use store::{Store, WanMergePolicy};
use wan::WanPublisher;

static PORT_SEQ: AtomicU16 = AtomicU16::new(0);

fn next_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let p = l.local_addr().unwrap().port();
    drop(l);
    let _ = PORT_SEQ.fetch_add(1, Ordering::Relaxed);
    p
}

fn tmp_dir(name: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!(
        "bonsai-wan-comp-{}-{}-{}",
        std::process::id(),
        name,
        PORT_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn wait_for(f: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    f()
}

struct LiveCluster {
    store: Arc<Store>,
    metrics: Arc<Metrics>,
    ctrl: WanControlHandle,
    shutdown: WanShutdownHandle,
    outbound: Option<std::thread::JoinHandle<()>>,
    dir: PathBuf,
    listen: u16,
}

impl LiveCluster {
    fn start(
        name: &str,
        targets: Vec<String>,
        options: WanOptions,
        pre_seed: impl FnOnce(&Store),
    ) -> Self {
        let dir = tmp_dir(name);
        let listen = next_port();
        let store = Arc::new(Store::new());
        pre_seed(&store);
        let (pub_, rx) = WanPublisher::channel_with_hits(4096);
        store.set_wan_sink(Arc::new(pub_));
        let metrics = Arc::new(Metrics::new());
        let cfg = WanConfig {
            targets,
            listen,
            batch: 32,
            queue_bytes: 64 * 1024 * 1024,
            backpressure: Backpressure::Throw,
            poll_ms: 20,
            tls: None,
            token: None,
        };
        let (outbound, shutdown, ctrl) = spawn_wan_with_options(
            dir.clone(),
            store.clone(),
            rx,
            cfg,
            options,
            2000,
            Some(metrics.clone()),
        );
        Self {
            store,
            metrics,
            ctrl,
            shutdown,
            outbound: Some(outbound),
            dir,
            listen,
        }
    }

    fn stop(mut self) {
        self.shutdown.request_shutdown();
        if let Some(jh) = self.outbound.take() {
            let _ = jh.join();
        }
        self.shutdown.join_inbound();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn initial_bootstrap_sync_converges_maps_and_aux_without_looping() {
    let b = LiveCluster::start("boot-b", Vec::new(), WanOptions::default(), |_| {});
    std::thread::sleep(Duration::from_millis(80));

    // Pre-seed Cluster A BEFORE starting WAN (simulates existing cluster state)
    let a = LiveCluster::start(
        "boot-a",
        vec![format!("127.0.0.1:{}", b.listen)],
        WanOptions {
            initial_sync: true,
            compression: true,
            delta_encoding: true,
            merge_policy: WanMergePolicy::LatestUpdate,
            enabled: true,
        },
        |s| {
            for i in 0..80u32 {
                s.put(
                    "orders",
                    format!("k-{i:03}").into_bytes(),
                    format!("val-{i:03}").into_bytes(),
                );
            }
            s.put_ttl("ephemeral", b"temp".to_vec(), b"v".to_vec(), 30_000);
            s.hll_add("visitors", 0x1111_2222_3333_4444);
            s.queue_offer("jobs", b"job-1".to_vec());
            s.pn_add("counter", 42, false);
        },
    );

    assert!(
        wait_for(|| b.store.size("orders") == 80 && b.store.pn_get("counter") == 42),
        "bootstrap sync must replicate all pre-existing map entries and aux structures"
    );
    assert_eq!(b.store.get("orders", b"k-079"), Some(b"val-079".to_vec()));
    assert_eq!(b.store.get("ephemeral", b"temp"), Some(b"v".to_vec()));
    assert!(b.store.hll_estimate("visitors") >= 1);
    assert_eq!(b.store.queue_size("jobs"), 1);

    // Loop prevention: B's outbound queue did not capture A's SyncBatch writes
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(b.ctrl.status().queued_records, 0);
    assert_eq!(b.ctrl.status().shipped_batches, 0);

    // Selective map trigger_sync also works on demand
    a.store
        .recover_put("extra", b"k-extra", b"v-extra", 0, a.store.next_stamp());
    assert_eq!(b.store.get("extra", b"k-extra"), None);
    let synced = a.ctrl.trigger_sync(None, Some("extra")).unwrap();
    assert_eq!(synced, 1);
    assert_eq!(b.store.get("extra", b"k-extra"), Some(b"v-extra".to_vec()));

    a.stop();
    b.stop();
}

#[test]
fn dynamic_topology_add_remove_pause_resume_and_clear() {
    let b = LiveCluster::start("dyn-b", Vec::new(), WanOptions::default(), |_| {});
    let c = LiveCluster::start("dyn-c", Vec::new(), WanOptions::default(), |_| {});
    std::thread::sleep(Duration::from_millis(80));

    // Start A with NO initial targets (`enabled: true`)
    let a = LiveCluster::start(
        "dyn-a",
        Vec::new(),
        WanOptions {
            enabled: true,
            ..WanOptions::default()
        },
        |s| {
            s.put("m", b"pre".to_vec(), b"v0".to_vec());
        },
    );
    assert!(a.ctrl.status().targets.is_empty());

    // Dynamically add target B with initial_sync = true
    let target_b = format!("127.0.0.1:{}", b.listen);
    a.ctrl.add_target(target_b.clone(), true).unwrap();
    assert!(
        wait_for(|| b.store.get("m", b"pre") == Some(b"v0".to_vec())),
        "dynamically added target with initial_sync receives pre-existing data"
    );

    // Live replication while unpaused
    a.store.put("m", b"k1".to_vec(), b"v1".to_vec());
    assert!(wait_for(|| b.store.get("m", b"k1") == Some(b"v1".to_vec())));

    // Pause B: writes accumulate in queue, B does not receive them yet
    a.ctrl.pause_target(Some(&target_b)).unwrap();
    let st_paused = a.ctrl.status();
    assert_eq!(st_paused.targets.len(), 1);
    assert!(st_paused.targets[0].paused);

    a.store.put("m", b"k2".to_vec(), b"v2".to_vec());
    a.store.put("m", b"k3".to_vec(), b"v3".to_vec());
    std::thread::sleep(Duration::from_millis(120));
    assert_eq!(b.store.get("m", b"k2"), None);
    assert!(a.ctrl.status().targets[0].lag >= 2);

    // Resume B: buffered writes flush and B converges
    a.ctrl.resume_target(Some(&target_b)).unwrap();
    assert!(
        wait_for(|| {
            b.store.get("m", b"k2") == Some(b"v2".to_vec())
                && b.store.get("m", b"k3") == Some(b"v3".to_vec())
        }),
        "resumed target catches up on buffered writes"
    );
    assert!(wait_for(|| a.ctrl.status().targets[0].lag == 0));

    // Add target C without initial_sync, then remove C dynamically
    let target_c = format!("127.0.0.1:{}", c.listen);
    a.ctrl.add_target(target_c.clone(), false).unwrap();
    assert_eq!(a.ctrl.status().targets.len(), 2);
    assert!(a.ctrl.remove_target(&target_c).unwrap());
    assert!(!a.ctrl.remove_target(&target_c).unwrap());
    assert_eq!(a.ctrl.status().targets.len(), 1);

    // Pause all, enqueue k4, clear_queues, resume -> k4 is never shipped
    a.ctrl.pause_target(None).unwrap();
    a.store.put("m", b"k4".to_vec(), b"v4".to_vec());
    std::thread::sleep(Duration::from_millis(60));
    a.ctrl.clear_queues().unwrap();
    a.ctrl.resume_target(None).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(b.store.get("m", b"k4"), None);

    a.stop();
    b.stop();
    c.stop();
}

#[test]
fn compression_and_delta_metrics_reported_on_live_wan() {
    let b = LiveCluster::start("comp-b", Vec::new(), WanOptions::default(), |_| {});
    std::thread::sleep(Duration::from_millis(80));

    let a = LiveCluster::start(
        "comp-a",
        vec![format!("127.0.0.1:{}", b.listen)],
        WanOptions {
            compression: true,
            delta_encoding: true,
            ..WanOptions::default()
        },
        |_| {},
    );

    let repeated_val = format!("{{\"payload\":\"{}\"}}", "BONSAI_DATA_".repeat(16)).into_bytes();
    for i in 0..100u32 {
        let map = if i % 2 == 0 { "orders" } else { "users" };
        a.store.put(
            map,
            format!("key-{i:04}").into_bytes(),
            repeated_val.clone(),
        );
    }

    assert!(
        wait_for(|| b.store.size("orders") == 50 && b.store.size("users") == 50),
        "all 100 compressed/delta records replicate"
    );
    assert!(
        wait_for(|| {
            let st = a.ctrl.status();
            st.bytes_raw > 0 && st.targets.first().is_some_and(|t| t.lag == 0)
        }),
        "WAN ack updates bytes_raw/bytes_compressed and drains target lag"
    );

    let ws = a.metrics.wan_snapshot();
    assert!(ws.bytes_raw > 0);
    assert!(ws.bytes_compressed > 0);
    assert!(
        ws.bytes_compressed < ws.bytes_raw,
        "expected compressed ({}) < raw ({})",
        ws.bytes_compressed,
        ws.bytes_raw
    );
    let st = a.ctrl.status();
    assert_eq!(st.bytes_raw, ws.bytes_raw);
    assert_eq!(st.bytes_compressed, ws.bytes_compressed);

    let prom = a.metrics.prometheus(1);
    assert!(prom.contains(&format!("bonsaigrid_wan_bytes_raw {}", ws.bytes_raw)));
    assert!(prom.contains(&format!(
        "bonsaigrid_wan_bytes_compressed {}",
        ws.bytes_compressed
    )));

    a.stop();
    b.stop();
}

#[test]
fn all_five_merge_policies_converge_live_over_tcp() {
    // 1. latest_update
    {
        let b = LiveCluster::start(
            "pol-lww-b",
            Vec::new(),
            WanOptions {
                merge_policy: WanMergePolicy::LatestUpdate,
                ..WanOptions::default()
            },
            |_| {},
        );
        std::thread::sleep(Duration::from_millis(60));
        let a = LiveCluster::start(
            "pol-lww-a",
            vec![format!("127.0.0.1:{}", b.listen)],
            WanOptions {
                merge_policy: WanMergePolicy::LatestUpdate,
                ..WanOptions::default()
            },
            |_| {},
        );
        b.ctrl
            .add_target(format!("127.0.0.1:{}", a.listen), false)
            .unwrap();

        a.store.put("m", b"k".to_vec(), b"older".to_vec());
        for _ in 0..8 {
            b.store.next_stamp();
        }
        b.store.put("m", b"k".to_vec(), b"newer".to_vec());
        assert!(wait_for(|| {
            a.store.get("m", b"k") == Some(b"newer".to_vec())
                && b.store.get("m", b"k") == Some(b"newer".to_vec())
        }));
        a.stop();
        b.stop();
    }

    // 2. higher_hits (with live hits transport beating a newer-stamped low-hit write)
    {
        let b = LiveCluster::start(
            "pol-hits-b",
            Vec::new(),
            WanOptions {
                merge_policy: WanMergePolicy::HigherHits,
                ..WanOptions::default()
            },
            |_| {},
        );
        std::thread::sleep(Duration::from_millis(60));
        let a = LiveCluster::start(
            "pol-hits-a",
            Vec::new(),
            WanOptions {
                merge_policy: WanMergePolicy::HigherHits,
                ..WanOptions::default()
            },
            |_| {},
        );

        // Build up 10 hits on A before B writes a newer-stamped entry with 1 hit
        a.store.put("m", b"hot".to_vec(), b"a-hot".to_vec());
        for _ in 0..9 {
            let _ = a.store.get("m", b"hot");
        }
        // Refresh put so the outbound record carries hits = 11
        a.store.put("m", b"hot".to_vec(), b"a-hot".to_vec());

        // B writes with a strictly higher HLC stamp, but only 1 hit
        for _ in 0..20 {
            b.store.next_stamp();
        }
        b.store.put("m", b"hot".to_vec(), b"b-cold".to_vec());

        a.ctrl
            .add_target(format!("127.0.0.1:{}", b.listen), false)
            .unwrap();
        b.ctrl
            .add_target(format!("127.0.0.1:{}", a.listen), false)
            .unwrap();

        assert!(
            wait_for(|| {
                a.store.get("m", b"hot") == Some(b"a-hot".to_vec())
                    && b.store.get("m", b"hot") == Some(b"a-hot".to_vec())
            }),
            "HigherHits must converge both clusters to the higher-hits entry"
        );
        a.stop();
        b.stop();
    }

    // 3. pass_through
    {
        let b = LiveCluster::start(
            "pol-pt-b",
            Vec::new(),
            WanOptions {
                merge_policy: WanMergePolicy::PassThrough,
                ..WanOptions::default()
            },
            |s| {
                for _ in 0..50 {
                    s.next_stamp();
                }
                s.put("m", b"k".to_vec(), b"newer-local".to_vec());
            },
        );
        std::thread::sleep(Duration::from_millis(60));
        let a = LiveCluster::start(
            "pol-pt-a",
            vec![format!("127.0.0.1:{}", b.listen)],
            WanOptions::default(),
            |_| {},
        );
        a.store.put("m", b"k".to_vec(), b"older-remote".to_vec());
        assert!(wait_for(
            || b.store.get("m", b"k") == Some(b"older-remote".to_vec())
        ));
        a.stop();
        b.stop();
    }

    // 4. put_if_absent
    {
        let b = LiveCluster::start(
            "pol-pia-b",
            Vec::new(),
            WanOptions {
                merge_policy: WanMergePolicy::PutIfAbsent,
                ..WanOptions::default()
            },
            |s| {
                s.put("m", b"existing".to_vec(), b"keep-local".to_vec());
            },
        );
        std::thread::sleep(Duration::from_millis(60));
        let a = LiveCluster::start(
            "pol-pia-a",
            vec![format!("127.0.0.1:{}", b.listen)],
            WanOptions::default(),
            |_| {},
        );
        for _ in 0..20 {
            a.store.next_stamp();
        }
        a.store
            .put("m", b"existing".to_vec(), b"overwrite-attempt".to_vec());
        a.store.put("m", b"absent".to_vec(), b"inserted".to_vec());
        assert!(wait_for(
            || b.store.get("m", b"absent") == Some(b"inserted".to_vec())
        ));
        assert_eq!(b.store.get("m", b"existing"), Some(b"keep-local".to_vec()));
        a.stop();
        b.stop();
    }

    // 5. discard
    {
        let b = LiveCluster::start(
            "pol-disc-b",
            Vec::new(),
            WanOptions {
                merge_policy: WanMergePolicy::Discard,
                ..WanOptions::default()
            },
            |s| {
                s.put("m", b"k".to_vec(), b"local-only".to_vec());
            },
        );
        std::thread::sleep(Duration::from_millis(60));
        let a = LiveCluster::start(
            "pol-disc-a",
            vec![format!("127.0.0.1:{}", b.listen)],
            WanOptions::default(),
            |_| {},
        );
        a.store.put("m", b"k".to_vec(), b"remote".to_vec());
        a.store.put("m", b"k2".to_vec(), b"remote2".to_vec());
        assert!(wait_for(|| a.ctrl.status().shipped_batches >= 1));
        std::thread::sleep(Duration::from_millis(80));
        assert_eq!(b.store.get("m", b"k"), Some(b"local-only".to_vec()));
        assert_eq!(b.store.get("m", b"k2"), None);
        a.stop();
        b.stop();
    }
}

#[test]
fn http_wan_admin_endpoints_and_mc_wan_ops_manage_live_wan_control() {
    use codecs::mc;
    use protocol::message::msg_type;
    use security::credential::{bytes_to_hex, hash_password, MIN_PBKDF2_ITERATIONS};
    use security::optable::*;
    use security::SecurityContext;
    use serialization::schema::SchemaService;
    use server::bootstrap::{handle_http_request_with_state, HttpReq};
    use server::events::EventBroker;
    use server::executor::ExecutorService;
    use server::handlers::{dispatch, Cfg, DispatchCtx};
    use server::membership::{Cluster, MemberInfo};
    use server::txn::TransactionService;

    let b = LiveCluster::start("ctrl-b", Vec::new(), WanOptions::default(), |_| {});
    std::thread::sleep(Duration::from_millis(60));
    let a = LiveCluster::start(
        "ctrl-a",
        Vec::new(),
        WanOptions {
            enabled: true,
            ..WanOptions::default()
        },
        |s| {
            s.put("orders", b"pre1".to_vec(), b"v1".to_vec());
        },
    );

    // Configure RBAC + Bearer admin token
    let salt = [7u8; 16];
    let hash = hash_password(b"pw", &salt, MIN_PBKDF2_ITERATIONS);
    let sec_json = format!(
        r#"{{"principals":[
            {{"name":"viewer","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"permissions":[{{"resource_type":"map","name":"*","actions":["read"]}}]}},
            {{"name":"admin","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"admin":true,"permissions":[]}}
        ]}}"#,
        bytes_to_hex(&salt),
        bytes_to_hex(&hash),
        MIN_PBKDF2_ITERATIONS,
        bytes_to_hex(&salt),
        bytes_to_hex(&hash),
        MIN_PBKDF2_ITERATIONS,
    );
    let mut cfg = Cfg {
        security: Arc::new(SecurityContext::from_json(&sec_json).unwrap()),
        admin_token: Some("wan-admin-tok".to_string()),
        wan_control: Some(Arc::new(a.ctrl.clone())),
        ..Cfg::single()
    };

    // Auth gates: missing -> 401, wrong Bearer -> 401, non-admin Basic -> 403, wrong method -> 405
    let call_http = |method: &str, path: &str, auth: Option<&str>, body: &[u8]| {
        handle_http_request_with_state(HttpReq {
            method,
            path,
            auth_header: auth,
            body,
            cfg: &cfg,
            cluster_size: 1,
            metrics: &a.metrics,
            replicator: None,
            wan_control: cfg.wan_control.as_deref(),
            draining: false,
        })
    };

    assert_eq!(call_http("GET", "/wan/status", None, b"").0, 401);
    assert_eq!(
        call_http("GET", "/wan/status", Some("Bearer wrong"), b"").0,
        401
    );
    // Basic viewer:pw -> 403
    assert_eq!(
        call_http("GET", "/wan/status", Some("Basic dmlld2VyOnB3"), b"").0,
        403
    );
    assert_eq!(
        call_http("POST", "/wan/status", Some("Bearer wan-admin-tok"), b"").0,
        405
    );

    let (st, _, status_body) = call_http("GET", "/wan/status", Some("Bearer wan-admin-tok"), b"");
    assert_eq!(st, 200);
    assert!(status_body.contains("\"enabled\":true"));

    // POST /wan/targets with initialSync=true converges pre-seeded data
    let target_b = format!("127.0.0.1:{}", b.listen);
    let add_json = format!(r#"{{"target":"{target_b}","initialSync":true}}"#);
    let (st_add, _, _) = call_http(
        "POST",
        "/wan/targets",
        Some("Bearer wan-admin-tok"),
        add_json.as_bytes(),
    );
    assert_eq!(st_add, 200);
    assert!(wait_for(
        || b.store.get("orders", b"pre1") == Some(b"v1".to_vec())
    ));

    // POST /wan/targets/pause & resume
    assert_eq!(
        call_http(
            "POST",
            &format!("/wan/targets/pause?target={target_b}"),
            Some("Bearer wan-admin-tok"),
            b""
        )
        .0,
        200
    );
    assert!(a.ctrl.status().targets[0].paused);
    a.store.put("orders", b"p1".to_vec(), b"paused_v".to_vec());
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(b.store.get("orders", b"p1"), None);

    assert_eq!(
        call_http(
            "POST",
            &format!("/wan/targets/resume?target={target_b}"),
            Some("Bearer wan-admin-tok"),
            b""
        )
        .0,
        200
    );
    assert!(wait_for(
        || b.store.get("orders", b"p1") == Some(b"paused_v".to_vec())
    ));

    // POST /wan/sync
    a.store
        .recover_put("orders", b"sync_k", b"sync_v", 0, a.store.next_stamp());
    let (st_sync, _, sync_body) = call_http(
        "POST",
        &format!("/wan/sync?target={target_b}&map=orders"),
        Some("Bearer wan-admin-tok"),
        b"",
    );
    assert_eq!(st_sync, 200);
    assert!(sync_body.contains("\"syncedRecords\":"));
    assert_eq!(b.store.get("orders", b"sync_k"), Some(b"sync_v".to_vec()));

    // DELETE /wan/targets and 404 on second remove
    assert_eq!(
        call_http(
            "DELETE",
            &format!("/wan/targets?target={target_b}"),
            Some("Bearer wan-admin-tok"),
            b""
        )
        .0,
        200
    );
    assert_eq!(
        call_http(
            "POST",
            "/wan/targets/remove",
            Some("Bearer wan-admin-tok"),
            format!(r#"{{"target":"{target_b}"}}"#).as_bytes()
        )
        .0,
        404
    );

    // Management Center MC* WAN ops wired to cfg.wan_control
    cfg.admin_token = None;
    let broker = EventBroker::new((1, 1));
    let schemas = SchemaService::new();
    let cluster = Cluster::new(
        vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
        0,
        1,
    );
    let executor = ExecutorService::new();
    let txn_service = TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let dctx = DispatchCtx {
        store: &a.store,
        cfg: &cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cluster,
        replicator: None,
        executor: &executor,
        txn_service: &txn_service,
        jet_service: &jet_service,
    };

    // 1. MCAddWanBatchPublisherConfig adds target_b
    let add_mc = dispatch(
        mc::encode_add_wan_batch_publisher_config_request(
            &mc::McAddWanBatchPublisherConfigRequest {
                name: "default".into(),
                target_cluster: "cluster-b".into(),
                publisher_id: Some(target_b.clone()),
                endpoints: target_b.clone(),
                queue_capacity: 1000,
                batch_size: 32,
                batch_max_delay_millis: 50,
                response_timeout_millis: 2000,
                ack_type: 0,
                queue_full_behavior: 0,
                consistency_check_strategy: None,
            },
        ),
        1,
        &dctx,
    );
    let (added, ignored) = mc::decode_add_wan_batch_publisher_config_response(&add_mc[0]).unwrap();
    assert_eq!(added, vec![target_b.clone()]);
    assert!(ignored.is_empty());

    // 2. MCChangeWanReplicationState pause (1) -> enqueue -> MCClearWanQueues -> resume (0)
    let pause_mc = dispatch(
        mc::encode_change_wan_replication_state_request("default", &target_b, 1),
        1,
        &dctx,
    );
    assert_eq!(
        msg_type(&pause_mc[0]),
        OP_MC_CHANGE_WAN_REPLICATION_STATE + 1
    );
    assert!(a.ctrl.status().targets[0].paused);

    a.store
        .put("orders", b"dropped_by_mc".to_vec(), b"x".to_vec());
    std::thread::sleep(Duration::from_millis(60));
    let clr_mc = dispatch(
        mc::encode_clear_wan_queues_request("default", &target_b),
        1,
        &dctx,
    );
    assert_eq!(msg_type(&clr_mc[0]), OP_MC_CLEAR_WAN_QUEUES + 1);

    let res_mc = dispatch(
        mc::encode_change_wan_replication_state_request("default", &target_b, 0),
        1,
        &dctx,
    );
    assert_eq!(msg_type(&res_mc[0]), OP_MC_CHANGE_WAN_REPLICATION_STATE + 1);
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(b.store.get("orders", b"dropped_by_mc"), None);

    // 3. MCWanSyncMap + MCCheckWanConsistency
    a.store
        .recover_put("orders", b"mc_sync", b"mc_val", 0, a.store.next_stamp());
    let sync_mc = dispatch(
        mc::encode_wan_sync_map_request("default", &target_b, 0, Some("orders")),
        1,
        &dctx,
    );
    assert!(mc::decode_wan_sync_map_response(&sync_mc[0])
        .unwrap()
        .is_some());
    assert!(
        wait_for(|| b.store.get("orders", b"mc_sync") == Some(b"mc_val".to_vec())),
        "scheduled OP_MC_WAN_SYNC_MAP should replicate mc_sync to cluster b"
    );
    assert!(
        wait_for(|| {
            let polled = dispatch(mc::encode_poll_mc_events_request(), 1, &dctx);
            let evs = mc::decode_poll_mc_events_response(&polled[0]).unwrap();
            evs.iter().any(|ev| {
                ev.event_type == 22
                    && ev.data_json.contains("orders")
                    && ev.data_json.contains("\"syncedRecords\":")
            })
        }),
        "OP_MC_WAN_SYNC_MAP on_done callback should push McEvent(22) to mc_state"
    );

    let chk_mc = dispatch(
        mc::encode_check_wan_consistency_request("default", &target_b, "orders"),
        1,
        &dctx,
    );
    assert!(mc::decode_check_wan_consistency_response(&chk_mc[0])
        .unwrap()
        .is_some());

    a.stop();
    b.stop();
}

#[test]
fn stalled_wan_peer_does_not_block_reactor_during_http_sync_pause_or_mc_sync() {
    use codecs::mc;
    use protocol::fixed::write_i32_le;
    use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
    use protocol::message::{correlation_id, msg_type, set_correlation_id};
    use protocol::primitives::{data_frame, null_frame, string_frame};
    use security::optable::{OP_CLIENT_AUTHENTICATION, OP_MAP_GET, OP_MAP_PUT, OP_MC_WAN_SYNC_MAP};
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::process::{Child, Command, Stdio};
    use std::sync::atomic::AtomicBool;

    struct ChildGuard(Option<Child>);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(ref mut c) = self.0 {
                unsafe { libc::kill(c.id() as libc::pid_t, libc::SIGKILL) };
                let _ = c.wait();
            }
        }
    }

    fn http_call(
        port: u16,
        method: &str,
        path: &str,
        auth: Option<&str>,
        body: &[u8],
        timeout: Duration,
    ) -> (u16, String) {
        let mut s = TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
        s.set_read_timeout(Some(timeout)).unwrap();
        s.set_write_timeout(Some(timeout)).unwrap();
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
            body.len()
        );
        if let Some(a) = auth {
            req.push_str(&format!("Authorization: {a}\r\n"));
        }
        req.push_str("\r\n");
        s.write_all(req.as_bytes()).unwrap();
        s.write_all(body).unwrap();
        s.flush().unwrap();
        let mut raw = String::new();
        s.read_to_string(&mut raw).unwrap();
        let status = raw
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .unwrap_or(0);
        let resp_body = raw
            .split_once("\r\n\r\n")
            .map_or("", |(_, b)| b)
            .to_string();
        (status, resp_body)
    }

    fn read_wire_msg(s: &mut TcpStream) -> Vec<Frame> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            if let Some((frames, _)) = read_message(&buf) {
                return frames;
            }
            let n = s.read(&mut chunk).unwrap();
            assert!(n > 0, "unexpected EOF waiting for wire message");
            buf.extend_from_slice(&chunk[..n]);
        }
    }

    // 1. Silent/stalled WAN peer: accepts TCP connections and never sends ACKs.
    let blackhole_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    blackhole_listener.set_nonblocking(true).unwrap();
    let blackhole_port = blackhole_listener.local_addr().unwrap().port();
    let stop_bh = Arc::new(AtomicBool::new(false));
    let stop_bh_t = stop_bh.clone();
    let bh_thread = std::thread::spawn(move || {
        let mut held = Vec::new();
        while !stop_bh_t.load(Ordering::Acquire) {
            match blackhole_listener.accept() {
                Ok((sock, _)) => held.push(sock),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    // 2. Start single-core bonsaigrid server pointing WAN at the stalled peer.
    let cport = next_port();
    let mport = next_port();
    let tpc = next_port();
    let wport = next_port();
    let dir = tmp_dir("stalled_reactor");
    std::fs::create_dir_all(&dir).unwrap();
    let wan_target = format!("127.0.0.1:{blackhole_port}");
    let mut child = ChildGuard(Some(
        Command::new(env!("CARGO_BIN_EXE_bonsaigrid"))
            .args([
                "--cores",
                "1",
                "--client-port",
                &cport.to_string(),
                "--member-port",
                &mport.to_string(),
                "--tpc-base-port",
                &tpc.to_string(),
                "--wan-enabled",
                "true",
                "--wan-port",
                &wport.to_string(),
                "--wan-targets",
                &wan_target,
                "--wan-dir",
                &dir.join("wan").display().to_string(),
                "--admin-token",
                "wan-test-tok",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    ));

    assert!(
        wait_for(|| TcpStream::connect(format!("127.0.0.1:{cport}")).is_ok()),
        "server never opened client port"
    );
    assert!(
        wait_for(|| {
            std::panic::catch_unwind(|| {
                http_call(
                    cport,
                    "GET",
                    "/hazelcast/health/ready",
                    None,
                    b"",
                    Duration::from_secs(1),
                )
            })
            .is_ok_and(|(st, _)| st == 200)
        }),
        "/hazelcast/health/ready never became 200"
    );

    // 3. Connect binary client, auth, and seed key -> val.
    let mut bin = TcpStream::connect(format!("127.0.0.1:{cport}")).unwrap();
    bin.set_read_timeout(Some(Duration::from_millis(800)))
        .unwrap();
    bin.write_all(b"CP2").unwrap();
    let mut auth_hdr = vec![0u8; 36];
    write_i32_le(&mut auth_hdr, 0, OP_CLIENT_AUTHENTICATION);
    auth_hdr[33] = 1;
    let mut auth_frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: auth_hdr,
        },
        string_frame("dev"),
        null_frame(),
        null_frame(),
        string_frame("rust-test"),
    ];
    set_correlation_id(&mut auth_frames, 1);
    bin.write_all(&write_message(&auth_frames)).unwrap();
    bin.flush().unwrap();
    let auth_resp = read_wire_msg(&mut bin);
    assert_eq!(msg_type(&auth_resp), OP_CLIENT_AUTHENTICATION + 1);

    let mut put_hdr = vec![0u8; 32];
    write_i32_le(&mut put_hdr, 0, OP_MAP_PUT);
    let mut put_frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: put_hdr,
        },
        string_frame("orders"),
        data_frame(b"k1"),
        data_frame(b"v1"),
    ];
    set_correlation_id(&mut put_frames, 2);
    bin.write_all(&write_message(&put_frames)).unwrap();
    bin.flush().unwrap();
    let put_resp = read_wire_msg(&mut bin);
    assert_eq!(msg_type(&put_resp), OP_MAP_PUT + 1);

    // 4. Fire blocking POST /wan/sync on a background thread against the blackholed WAN peer.
    let sync_handle = std::thread::spawn(move || {
        http_call(
            cport,
            "POST",
            "/wan/sync",
            Some("Bearer wan-test-tok"),
            b"",
            Duration::from_secs(10),
        )
    });
    std::thread::sleep(Duration::from_millis(30));

    // 5. While POST /wan/sync is stalled waiting on the silent peer, the 1-core reactor
    //    must remain responsive to OP_MC_WAN_SYNC_MAP, POST /wan/targets/pause, /hazelcast/health/ready, and MapGet!
    let t0 = Instant::now();
    let mut mc_req = mc::encode_wan_sync_map_request("default", &wan_target, 0, Some("orders"));
    set_correlation_id(&mut mc_req, 3);
    bin.write_all(&write_message(&mc_req)).unwrap();
    bin.flush().unwrap();
    let mc_resp = read_wire_msg(&mut bin);
    assert_eq!(msg_type(&mc_resp), OP_MC_WAN_SYNC_MAP + 1);
    assert_eq!(correlation_id(&mc_resp), 3);

    let (pause_st, _) = http_call(
        cport,
        "POST",
        "/wan/targets/pause",
        Some("Bearer wan-test-tok"),
        b"",
        Duration::from_millis(800),
    );
    assert_eq!(pause_st, 200);

    let (health_st, _) = http_call(
        cport,
        "GET",
        "/hazelcast/health/ready",
        None,
        b"",
        Duration::from_millis(800),
    );
    assert_eq!(health_st, 200);

    let mut get_hdr = vec![0u8; 24];
    write_i32_le(&mut get_hdr, 0, OP_MAP_GET);
    let mut get_frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: get_hdr,
        },
        string_frame("orders"),
        data_frame(b"k1"),
    ];
    set_correlation_id(&mut get_frames, 4);
    bin.write_all(&write_message(&get_frames)).unwrap();
    bin.flush().unwrap();
    let get_resp = read_wire_msg(&mut bin);
    assert_eq!(msg_type(&get_resp), OP_MAP_GET + 1);
    assert_eq!(get_resp[1].content, b"v1");
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "reactor stalled while WAN peer was silent: {:?}",
        t0.elapsed()
    );

    // 6. Clean up server and blackhole listener.
    if let Some(ref mut c) = child.0 {
        unsafe { libc::kill(c.id() as libc::pid_t, libc::SIGTERM) };
        let _ = c.wait();
    }
    child.0 = None;
    let _ = sync_handle.join();
    stop_bh.store(true, Ordering::Release);
    let _ = bh_thread.join();
    let _ = std::fs::remove_dir_all(&dir);
}
