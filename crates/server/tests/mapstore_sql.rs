use protocol::frame::{read_message, write_message, Frame};
use protocol::message::msg_type;
use query::sql::MappingKind;
use security::permission::{ActionSet, Permission};
use security::{Action, Principal, ResourceType};
use serialization::schema::SchemaService;
use server::catalog;
use server::events::EventBroker;
use server::executor::ExecutorService;
use server::handlers::{dispatch_bytes, Cfg, DispatchCtx};
use server::jobs::{self, JobStatus};
use server::map_store::{
    open_configured, FilesystemMapStore, MapStoreConfig, PostgresSqlSchema, WriteBehindMapStore,
    WriteMode,
};
use server::membership::{Cluster, MemberInfo};
use server::txn::TransactionService;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use store::mapstore::{MapLoader, MapStore};
use store::{EvictionPolicy, MapConfig, Store};

fn unique_tag(prefix: &str) -> String {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}_{}_{}_{n}", std::process::id(), nanos)
}

fn temp_file_path(tag: &str, ext: &str) -> PathBuf {
    std::env::temp_dir().join(format!("bonsai_test_{tag}.{ext}"))
}

fn shared_test_store() -> Arc<Store> {
    static STORE: OnceLock<Arc<Store>> = OnceLock::new();
    STORE
        .get_or_init(|| {
            let s = Arc::new(Store::new());
            jobs::set_store(s.clone());
            s
        })
        .clone()
}

fn dispatch_sql(store: &Store, sql: &str) -> Vec<Frame> {
    dispatch_sql_as(store, sql, Arc::new(Principal::anonymous_full()))
}

fn dispatch_sql_as(store: &Store, sql: &str, mut principal: Arc<Principal>) -> Vec<Frame> {
    let cfg = Cfg::single();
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
    let ctx = DispatchCtx {
        store,
        cfg: &cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cluster,
        replicator: None,
        executor: &executor,
        txn_service: &txn_service,
        jet_service: &jet_service,
    };
    let req = codecs::sql::encode_execute_request(sql, [9u8; 32], 42);
    let mut out = Vec::new();
    dispatch_bytes(
        &write_message(&req),
        1,
        &ctx,
        &mut principal,
        None,
        &mut out,
    );
    let (frames, _) = read_message(&out).expect("SQL reply must decode");
    frames
}

fn decode_sql_rows(frames: &[Frame]) -> Vec<Vec<Option<String>>> {
    assert_ne!(
        msg_type(frames),
        0,
        "expected SQL success, got error: {:?}",
        String::from_utf8_lossy(&write_message(frames))
    );
    // SqlExecute response layout: [0] init, [1..meta_end] List<ColMeta>, [page_begin..page_end] SqlPage, [last] error
    let page_begin = frames
        .iter()
        .enumerate()
        .skip(2)
        .filter(|(_, f)| f.flags & protocol::frame::BEGIN_DS != 0)
        .map(|(idx, _)| idx)
        .find(|&idx| codecs::sql::decode_page(frames, idx).is_some())
        .expect("expected SqlPage in SqlExecute response");
    let (_, rows) = codecs::sql::decode_page(frames, page_begin).unwrap();
    rows
}

fn wait_for_job_status(name: &str, timeout: Duration) -> Option<JobStatus> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(st) = jobs::job_status(name) {
            if st != JobStatus::Running {
                return Some(st);
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    jobs::job_status(name)
}

#[test]
fn filesystem_mapstore_write_through_and_directory_mode() {
    let tag = unique_tag("wt");
    let dir = std::env::temp_dir().join(format!("bonsai_dir_{tag}"));
    std::fs::create_dir_all(&dir).unwrap();

    let mut cfg = MapStoreConfig::filesystem("orders", &dir);
    cfg.write_mode = WriteMode::WriteThrough;
    cfg.write_delay_ms = 0;

    {
        let wb = open_configured(&cfg).unwrap();
        let store = Store::new();
        store.configure_map_store("orders", wb.clone());

        store.put("orders", b"k1".to_vec(), b"v1".to_vec());
        store.put("orders", b"k2".to_vec(), b"v2".to_vec());
        assert_eq!(store.remove("orders", b"k1"), Some(b"v1".to_vec()));

        let expected_file = dir.join("orders.jsonl");
        assert!(
            expected_file.exists(),
            "expected {}",
            expected_file.display()
        );
        wb.shutdown();
    }

    // Reopen in a fresh Store: load-on-miss reads persisted value; deleted k1 stays absent.
    let wb2 = open_configured(&cfg).unwrap();
    let store2 = Store::new();
    store2.configure_map_store("orders", wb2.clone());
    assert_eq!(store2.get("orders", b"k1"), None);
    assert_eq!(store2.get("orders", b"k2"), Some(b"v2".to_vec()));
    // Second get is cached in memory.
    assert_eq!(store2.get("orders", b"k2"), Some(b"v2".to_vec()));

    // Verify load_on_miss = false skips load() while load_all_for_startup still loads all keys.
    let mut lazy_cfg = cfg.clone();
    lazy_cfg.load_on_miss = false;
    let wb3 = open_configured(&lazy_cfg).unwrap();
    let store3 = Store::new();
    store3.configure_map_store("orders", wb3.clone());
    assert_eq!(store3.get("orders", b"k2"), None);
    let keys = wb3.load_all_keys().unwrap();
    let key_refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
    let loaded = wb3.load_all_for_startup(&key_refs).unwrap();
    assert_eq!(loaded.get(b"k2".as_slice()), Some(&b"v2".to_vec()));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn write_behind_coalescing_eviction_and_inflight_delete_consistency() {
    struct GatedStore {
        backing: Mutex<HashMap<Vec<u8>, Vec<u8>>>,
        store_batches: AtomicUsize,
        block_flush: Arc<AtomicBool>,
        in_flush: Arc<AtomicBool>,
    }
    impl MapLoader for GatedStore {
        fn load(&self, key: &[u8]) -> store::mapstore::Result<Option<Vec<u8>>> {
            Ok(self.backing.lock().unwrap().get(key).cloned())
        }
        fn load_all_keys(&self) -> store::mapstore::Result<Vec<Vec<u8>>> {
            Ok(self.backing.lock().unwrap().keys().cloned().collect())
        }
    }
    impl MapStore for GatedStore {
        fn store(&self, key: &[u8], value: &[u8]) -> store::mapstore::Result<()> {
            self.backing
                .lock()
                .unwrap()
                .insert(key.to_vec(), value.to_vec());
            Ok(())
        }
        fn store_all(&self, entries: HashMap<&[u8], &[u8]>) -> store::mapstore::Result<()> {
            self.in_flush.store(true, Ordering::Release);
            while self.block_flush.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            self.store_batches.fetch_add(1, Ordering::Relaxed);
            let mut g = self.backing.lock().unwrap();
            for (k, v) in entries {
                g.insert(k.to_vec(), v.to_vec());
            }
            self.in_flush.store(false, Ordering::Release);
            Ok(())
        }
        fn delete(&self, key: &[u8]) -> store::mapstore::Result<()> {
            self.backing.lock().unwrap().remove(key);
            Ok(())
        }
        fn delete_all(&self, keys: &[&[u8]]) -> store::mapstore::Result<()> {
            let mut g = self.backing.lock().unwrap();
            for k in keys {
                g.remove(*k);
            }
            Ok(())
        }
    }

    let block_flush = Arc::new(AtomicBool::new(true));
    let in_flush = Arc::new(AtomicBool::new(false));
    let inner = Arc::new(GatedStore {
        backing: Mutex::new(HashMap::from([
            (b"evict_k".to_vec(), b"stale_disk".to_vec()),
            (b"del_k".to_vec(), b"old_disk".to_vec()),
        ])),
        store_batches: AtomicUsize::new(0),
        block_flush: block_flush.clone(),
        in_flush: in_flush.clone(),
    });

    // Long write_delay_ms so batching is deterministic via batch_size or flush().
    let wb = Arc::new(WriteBehindMapStore::new(
        inner.clone(),
        5_000,
        4,
        true,
        true,
    ));
    let store = Store::new();
    store.set_config(
        "wb_map",
        MapConfig {
            max_size: 1,
            eviction_policy: EvictionPolicy::Lru,
            max_idle_ms: 0,
        },
    );
    store.configure_map_store("wb_map", wb.clone());

    // Put evict_k twice (coalesced) and delete del_k, then force eviction of evict_k by putting k_other.
    store.put("wb_map", b"evict_k".to_vec(), b"v1".to_vec());
    store.put("wb_map", b"evict_k".to_vec(), b"v2".to_vec());
    store.remove("wb_map", b"del_k");
    store.put("wb_map", b"k_other".to_vec(), b"vo".to_vec());

    // evict_k was evicted from shard (max_size=1), so Store::get hits WriteBehindMapStore::load:
    // staged overlay must return "v2" (not "stale_disk"!), and del_k must return None (no resurrection!).
    assert_eq!(store.get("wb_map", b"evict_k"), Some(b"v2".to_vec()));
    assert_eq!(store.get("wb_map", b"del_k"), None);

    // Trigger batch flush by pushing another key to reach batch_size=4 while inner.store_all blocks.
    store.put("wb_map", b"k_trigger".to_vec(), b"vt".to_vec());
    let wait_start = Instant::now();
    while !in_flush.load(Ordering::Acquire) && wait_start.elapsed() < Duration::from_secs(2) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        in_flush.load(Ordering::Acquire),
        "worker should enter inflight flush"
    );

    // While batch is IN-FLIGHT, mutate evict_k again in staged and verify staged > inflight > inner.
    assert_eq!(wb.load(b"k_other").unwrap(), Some(b"vo".to_vec()));
    assert_eq!(wb.load(b"del_k").unwrap(), None);
    wb.store(b"evict_k", b"v3_staged").unwrap();
    assert_eq!(wb.load(b"evict_k").unwrap(), Some(b"v3_staged".to_vec()));

    // Unblock inner and flush all remaining staged writes.
    block_flush.store(false, Ordering::Release);
    wb.flush();
    assert_eq!(inner.load(b"evict_k").unwrap(), Some(b"v3_staged".to_vec()));
    assert_eq!(inner.load(b"del_k").unwrap(), None);
    assert_eq!(inner.load(b"k_other").unwrap(), Some(b"vo".to_vec()));

    // Verify real FilesystemMapStore batched coalescing write-behind too.
    let fs_path = temp_file_path(&unique_tag("wb_fs"), "jsonl");
    let mut fs_cfg = MapStoreConfig::filesystem("wb_fs_map", &fs_path);
    fs_cfg.write_mode = WriteMode::WriteBehind;
    fs_cfg.write_delay_ms = 20;
    fs_cfg.write_batch_size = 8;
    let wb_fs = open_configured(&fs_cfg).unwrap();
    for i in 0..10u32 {
        wb_fs
            .store(b"coalesced_key", format!("val_{i}").as_bytes())
            .unwrap();
    }
    wb_fs.flush();
    wb_fs.shutdown();

    let fs_reopen = FilesystemMapStore::open(&fs_path).unwrap();
    assert_eq!(
        fs_reopen.load(b"coalesced_key").unwrap(),
        Some(b"val_9".to_vec())
    );
    let _ = std::fs::remove_file(&fs_path);
}

#[test]
fn postgres_mapstore_config_and_sql_validation() {
    let mut bad_fs = MapStoreConfig::filesystem("m", "");
    assert!(bad_fs.validate().is_err());
    bad_fs.path = Some(PathBuf::from("/tmp/ok.jsonl"));
    bad_fs.write_batch_size = 0;
    assert!(bad_fs.validate().is_err());
    bad_fs.write_batch_size = 16;
    bad_fs.write_delay_ms = 50; // invalid with WriteThrough
    assert!(bad_fs.validate().is_err());
    bad_fs.write_mode = WriteMode::WriteBehind;
    assert!(bad_fs.validate().is_ok());

    let mut pg = MapStoreConfig::postgres("orders-prod", "host=127.0.0.1 dbname=bonsai");
    assert_eq!(pg.effective_table(), "orders_prod");
    assert!(pg.validate().is_ok());

    pg.table = Some("bad; DROP TABLE users".into());
    assert!(pg.validate().is_err());
    pg.table = Some("orders_tbl".into());
    pg.key_column = "same".into();
    pg.value_column = "same".into();
    assert!(pg.validate().is_err());

    let schema = PostgresSqlSchema::new("orders_tbl", "k", "v").unwrap();
    assert_eq!(
        schema.ddl_create_table(),
        "CREATE TABLE IF NOT EXISTS orders_tbl (k BYTEA PRIMARY KEY, v BYTEA NOT NULL)"
    );
    assert_eq!(schema.sql_load(), "SELECT v FROM orders_tbl WHERE k = $1");
    assert_eq!(
        schema.sql_load_all(),
        "SELECT k, v FROM orders_tbl WHERE k = ANY($1)"
    );
    assert_eq!(schema.sql_load_all_keys(), "SELECT k FROM orders_tbl");
    assert_eq!(
        schema.sql_store(),
        "INSERT INTO orders_tbl (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"
    );
    assert_eq!(schema.sql_delete(), "DELETE FROM orders_tbl WHERE k = $1");
    assert_eq!(
        schema.sql_delete_all(),
        "DELETE FROM orders_tbl WHERE k = ANY($1)"
    );
}

#[test]
fn sql_file_source_to_imap_and_drop_job_lifecycle() {
    let store = shared_test_store();
    let tag = unique_tag("file_imap");
    let src_path = temp_file_path(&tag, "jsonl");
    std::fs::write(
        &src_path,
        "{\"id\":\"u1\",\"name\":\"alice\",\"score\":90}\n\
         {\"id\":\"u2\",\"name\":\"bob\",\"score\":30}\n\
         {\"id\":\"u3\",\"name\":\"carol\",\"score\":75}\n",
    )
    .unwrap();

    let src_map = format!("src_file_{tag}");
    let sink_map = format!("out_imap_{tag}");
    let job_name = format!("job_file_{tag}");

    let r1 = dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {src_map} (id VARCHAR, name VARCHAR, score INT) \
             TYPE File OPTIONS ('path'='{}')",
            src_path.display()
        ),
    );
    assert_ne!(msg_type(&r1), 0);

    let r2 = dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {sink_map} (id VARCHAR, name VARCHAR, score INT) \
             TYPE IMap OPTIONS ('keyFormat'='varchar', 'valueFormat'='json-flat')"
        ),
    );
    assert_ne!(msg_type(&r2), 0);

    let create_job_sql = format!(
        "CREATE JOB {job_name} AS SINK INTO {sink_map} \
         SELECT id, name, score FROM {src_map} WHERE score > 50"
    );
    let r3 = dispatch_sql(&store, &create_job_sql);
    assert_ne!(msg_type(&r3), 0);

    assert_eq!(
        wait_for_job_status(&job_name, Duration::from_secs(3)),
        Some(JobStatus::Completed)
    );

    let sel = dispatch_sql(
        &store,
        &format!("SELECT id, name, score FROM {sink_map} ORDER BY id"),
    );
    let rows = decode_sql_rows(&sel);
    assert_eq!(
        rows,
        vec![
            vec![Some("u1".into()), Some("alice".into()), Some("90".into())],
            vec![Some("u3".into()), Some("carol".into()), Some("75".into())],
        ]
    );

    // Duplicate CREATE JOB must fail with HazelcastSqlException until dropped.
    let dup = dispatch_sql(&store, &create_job_sql);
    assert_eq!(msg_type(&dup), 0);

    // DROP JOB succeeds and clears registry entry.
    let drop_ok = dispatch_sql(&store, &format!("DROP JOB {job_name}"));
    assert_ne!(msg_type(&drop_ok), 0);
    assert_eq!(jobs::job_status(&job_name), None);

    // Dropping missing job fails unless IF EXISTS is specified.
    let drop_missing = dispatch_sql(&store, &format!("DROP JOB {job_name}"));
    assert_eq!(msg_type(&drop_missing), 0);
    let drop_if_exists = dispatch_sql(&store, &format!("DROP JOB IF EXISTS {job_name}"));
    assert_ne!(msg_type(&drop_if_exists), 0);

    // Re-creating the dropped job succeeds deterministically.
    let recreate = dispatch_sql(&store, &create_job_sql);
    assert_ne!(msg_type(&recreate), 0);
    assert_eq!(
        wait_for_job_status(&job_name, Duration::from_secs(3)),
        Some(JobStatus::Completed)
    );
    let _ = jobs::drop_job(&job_name, true);
    let _ = std::fs::remove_file(&src_path);
}

#[test]
fn sql_file_join_imap_to_file_sink() {
    let store = shared_test_store();
    let tag = unique_tag("file_join");
    let src_path = temp_file_path(&format!("{tag}_in"), "jsonl");
    let out_path = temp_file_path(&format!("{tag}_out"), "jsonl");
    std::fs::write(
        &src_path,
        "{\"order_id\":\"o1\",\"user_id\":\"u1\",\"item\":\"margherita\"}\n\
         {\"order_id\":\"o2\",\"user_id\":\"u2\",\"item\":\"pepperoni\"}\n",
    )
    .unwrap();

    let src_map = format!("orders_file_{tag}");
    let right_map = format!("recs_{tag}");
    let sink_map = format!("enriched_file_{tag}");
    let job_name = format!("job_join_{tag}");

    dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {right_map} (user_id VARCHAR, starter VARCHAR) \
             TYPE IMap OPTIONS ('keyFormat'='varchar', 'valueFormat'='json-flat')"
        ),
    );
    dispatch_sql(
        &store,
        &format!("INSERT INTO {right_map} VALUES ('u1','Soup'), ('u2','Salad')"),
    );
    dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {src_map} (order_id VARCHAR, user_id VARCHAR, item VARCHAR) \
             TYPE File OPTIONS ('path'='{}')",
            src_path.display()
        ),
    );
    dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {sink_map} (order_id VARCHAR, item VARCHAR, starter VARCHAR) \
             TYPE File OPTIONS ('path'='{}')",
            out_path.display()
        ),
    );

    let job_resp = dispatch_sql(
        &store,
        &format!(
            "CREATE JOB {job_name} AS SINK INTO {sink_map} \
             SELECT o.order_id, o.item, r.starter FROM {src_map} o \
             INNER JOIN {right_map} r ON o.user_id = r.user_id \
             WHERE r.starter = 'Soup'"
        ),
    );
    assert_ne!(msg_type(&job_resp), 0);
    assert_eq!(
        wait_for_job_status(&job_name, Duration::from_secs(3)),
        Some(JobStatus::Completed)
    );

    let out_text = std::fs::read_to_string(&out_path).unwrap();
    let lines: Vec<&str> = out_text.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "expected 1 enriched Soup row, got {out_text}"
    );
    assert!(lines[0].contains("\"o1\""));
    assert!(lines[0].contains("\"margherita\""));
    assert!(lines[0].contains("\"Soup\""));

    let _ = jobs::drop_job(&job_name, true);
    let _ = std::fs::remove_file(&src_path);
    let _ = std::fs::remove_file(&out_path);
}

#[test]
fn sql_loopback_socket_pipeline_and_prompt_drop_job() {
    let store = shared_test_store();
    let tag = unique_tag("sock");

    let src_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let src_addr = src_listener.local_addr().unwrap();
    let sink_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sink_addr = sink_listener.local_addr().unwrap();

    let keep_open = Arc::new(AtomicBool::new(true));
    let keep_open_src = keep_open.clone();
    let src_thread = std::thread::spawn(move || {
        let (mut conn, _) = src_listener.accept().unwrap();
        conn.write_all(b"{\"id\":\"s1\",\"tier\":\"gold\"}\n{\"id\":\"s2\",\"tier\":\"silver\"}\n")
            .unwrap();
        conn.flush().unwrap();
        // Keep socket open without sending EOF to prove DROP JOB terminates promptly.
        while keep_open_src.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(10));
        }
    });

    let (got_tx, got_rx) = std::sync::mpsc::channel::<String>();
    let sink_thread = std::thread::spawn(move || {
        let (conn, _) = sink_listener.accept().unwrap();
        let mut reader = BufReader::new(conn);
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) > 0 {
            let _ = got_tx.send(line.trim().to_string());
        }
    });

    let src_map = format!("sock_src_{tag}");
    let sink_map = format!("sock_sink_{tag}");
    let job_name = format!("job_sock_{tag}");

    let r1 = dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {src_map} (id VARCHAR, tier VARCHAR) \
             TYPE Socket OPTIONS ('address'='{src_addr}')"
        ),
    );
    assert_ne!(msg_type(&r1), 0);

    let r2 = dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {sink_map} (id VARCHAR, tier VARCHAR) \
             TYPE Socket OPTIONS ('host'='{}', 'port'='{}')",
            sink_addr.ip(),
            sink_addr.port()
        ),
    );
    assert_ne!(msg_type(&r2), 0);

    let r3 = dispatch_sql(
        &store,
        &format!(
            "CREATE JOB {job_name} AS SINK INTO {sink_map} \
             SELECT id, tier FROM {src_map} WHERE tier = 'gold'"
        ),
    );
    assert_ne!(msg_type(&r3), 0);

    let received = got_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("socket sink must receive filtered gold record");
    assert!(received.contains("\"s1\"") && received.contains("\"gold\""));

    // DROP JOB must stop the running SocketSource thread promptly (<=50ms poll backoff).
    let t0 = Instant::now();
    let drop_resp = dispatch_sql(&store, &format!("DROP JOB {job_name}"));
    let elapsed = t0.elapsed();
    assert_ne!(msg_type(&drop_resp), 0);
    assert!(
        elapsed < Duration::from_millis(500),
        "DROP JOB took {elapsed:?}, expected prompt shutdown"
    );

    keep_open.store(false, Ordering::Release);
    src_thread.join().unwrap();
    sink_thread.join().unwrap();
}

#[test]
fn jdbc_and_cdc_mapping_parsing_wiring_validation_and_rbac() {
    let store = shared_test_store();
    let tag = unique_tag("jdbc_cdc");

    let jdbc_map = format!("pg_src_{tag}");
    let cdc_map = format!("pg_cdc_{tag}");
    let imap_sink = format!("pg_out_{tag}");

    let r_jdbc = dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {jdbc_map} (id INT, name VARCHAR) \
             TYPE Jdbc OPTIONS ('conn_str'='host=127.0.0.1 port=5432 user=postgres dbname=test', \
             'query'='SELECT id, name FROM users', 'poll_ms'='100')"
        ),
    );
    assert_ne!(msg_type(&r_jdbc), 0);
    let jm = catalog::get_mapping(&jdbc_map).unwrap();
    assert_eq!(jm.kind, MappingKind::Jdbc);
    assert_eq!(jm.option("query"), Some("SELECT id, name FROM users"));
    assert_eq!(jm.option("poll_ms"), Some("100"));

    let r_cdc = dispatch_sql(
        &store,
        &format!(
            "CREATE MAPPING {cdc_map} (id INT, name VARCHAR) \
             TYPE Cdc OPTIONS ('conn_str'='host=127.0.0.1 port=5432 user=postgres dbname=test', \
             'slot'='bonsai_slot')"
        ),
    );
    assert_ne!(msg_type(&r_cdc), 0);
    let cm = catalog::get_mapping(&cdc_map).unwrap();
    assert_eq!(cm.kind, MappingKind::Cdc);
    assert_eq!(cm.option("slot"), Some("bonsai_slot"));

    dispatch_sql(
        &store,
        &format!("CREATE MAPPING {imap_sink} (id INT, name VARCHAR) TYPE IMap"),
    );

    // Missing source mapping in CREATE JOB returns HazelcastSqlException instead of silent drop.
    let missing_src = dispatch_sql(
        &store,
        &format!(
            "CREATE JOB bad_job_{tag} AS SINK INTO {imap_sink} SELECT * FROM no_such_src_{tag}"
        ),
    );
    assert_eq!(msg_type(&missing_src), 0);

    // Missing required options on File mapping returns HazelcastSqlException.
    let bad_file = format!("bad_file_{tag}");
    dispatch_sql(&store, &format!("CREATE MAPPING {bad_file} TYPE File"));
    let missing_opt = dispatch_sql(
        &store,
        &format!("CREATE JOB bad_opt_job_{tag} AS SINK INTO {imap_sink} SELECT * FROM {bad_file}"),
    );
    assert_eq!(msg_type(&missing_opt), 0);

    // DROP JOB RBAC check: Principal without Sql Destroy permission is denied (AccessControlException).
    let read_only = Arc::new(Principal {
        name: "reader".into(),
        grants: vec![Permission {
            resource_type: ResourceType::Sql,
            name: "*".into(),
            actions: ActionSet::of(Action::Read),
        }],
        is_admin: false,
    });
    let denied = dispatch_sql_as(&store, &format!("DROP JOB IF EXISTS j_{tag}"), read_only);
    assert_eq!(msg_type(&denied), 0);
    let denied_wire = write_message(&denied);
    assert!(denied_wire
        .windows(b"AccessControlException".len())
        .any(|w| w == b"AccessControlException"));

    let sql_destroyer = Arc::new(Principal {
        name: "destroyer".into(),
        grants: vec![Permission {
            resource_type: ResourceType::Sql,
            name: "*".into(),
            actions: ActionSet::of(Action::Destroy),
        }],
        is_admin: false,
    });
    let allowed = dispatch_sql_as(
        &store,
        &format!("DROP JOB IF EXISTS j_{tag}"),
        sql_destroyer,
    );
    assert_ne!(msg_type(&allowed), 0);
}

#[test]
fn live_config_startup_load_all_respects_wal_tombstones_and_shutdown_flushes_write_behind() {
    let tag = unique_tag("live_ms");
    let dir = std::env::temp_dir().join(format!("bonsai_live_ms_{tag}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let wal_dir = dir.join("wal");
    let ms_file = dir.join("orders.jsonl");

    // 1. Seed MapStore on disk with k1, k2, k3.
    {
        let fs = FilesystemMapStore::open(&ms_file).unwrap();
        fs.store(b"k1", b"disk_v1").unwrap();
        fs.store(b"k2", b"disk_v2").unwrap();
        fs.store(b"k3", b"disk_v3").unwrap();
    }

    // 2. Record newer WAL update for k2 and WAL tombstone (remove) for k3.
    {
        let wal_store = Arc::new(Store::new());
        let (persister, rx) = server::persist_thread::Persister::channel(1024);
        wal_store.set_wal_sink(Arc::new(persister));
        let ph = server::persist_thread::spawn_persistence(
            wal_dir.clone(),
            wal_store.clone(),
            rx,
            20,
            1024 * 1024,
        );
        wal_store.put("orders", b"k2".to_vec(), b"wal_v2".to_vec());
        wal_store.put("orders", b"k3".to_vec(), b"temp_v3".to_vec());
        wal_store.remove("orders", b"k3");
        std::thread::sleep(Duration::from_millis(80));
        drop(ph);
    }

    // 3. Parse TOML config, recover WAL, then run bootstrap::setup_map_stores (eager loadAll).
    let toml_cfg = server::config::ServerConfig::from_toml_str(&format!(
        r#"
[map_stores.orders]
kind = "filesystem"
path = "{}"
write_mode = "write-behind"
write_delay_ms = 5000
write_batch_size = 64
initial_load_mode = "eager"
"#,
        ms_file.display()
    ))
    .unwrap();

    let store = Arc::new(Store::new());
    persistence::recover(&wal_dir, &store).unwrap();
    let handles = server::bootstrap::setup_map_stores(&toml_cfg.map_stores, &store).unwrap();
    assert_eq!(handles.len(), 1);

    // Eager loadAll populates k1, does NOT clobber WAL update k2, and does NOT resurrect WAL tombstone k3!
    assert!(store.contains_key("orders", b"k1"));
    assert!(store.contains_key("orders", b"k2"));
    assert!(!store.contains_key("orders", b"k3"));
    assert_eq!(store.size("orders"), 2);
    assert_eq!(store.get("orders", b"k1"), Some(b"disk_v1".to_vec()));
    assert_eq!(store.get("orders", b"k2"), Some(b"wal_v2".to_vec()));

    // 4. Write k4 under long write-behind delay (5000ms), then shut down worker -> must flush to disk.
    store.put("orders", b"k4".to_vec(), b"wb_v4".to_vec());
    for wb in handles {
        wb.shutdown();
    }
    let reopened = FilesystemMapStore::open(&ms_file).unwrap();
    assert_eq!(reopened.load(b"k4").unwrap(), Some(b"wb_v4".to_vec()));

    // 5. Live server binary subprocess with --map-store write-behind flushes on SIGTERM.
    let cport = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mport = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let tpc = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let live_ms_path = dir.join("live_orders.jsonl");
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_bonsaigrid"))
        .args([
            "--client-port",
            &cport.to_string(),
            "--member-port",
            &mport.to_string(),
            "--tpc-base-port",
            &tpc.to_string(),
            "--cores",
            "1",
            "--map-store",
            &format!(
                "live_orders:filesystem:{},write_mode=write-behind,write_delay_ms=5000",
                live_ms_path.display()
            ),
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    // Wait for HTTP readiness.
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(mut sock) = std::net::TcpStream::connect(format!("127.0.0.1:{cport}")) {
            let _ = sock.write_all(
                b"GET /hazelcast/health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            );
            let mut resp = String::new();
            let _ = std::io::Read::read_to_string(&mut sock, &mut resp);
            if resp.contains("200 OK") {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    // Write via RESP SET command over TCP.
    {
        let mut sock = std::net::TcpStream::connect(format!("127.0.0.1:{cport}")).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        // Memcache or RESP: RESP SET live_orders? Actually RESP SET sets into "default" map.
        // Use Hazelcast binary OP_MAP_PUT into "live_orders".
        sock.write_all(b"CP2").unwrap();
        let mut init = vec![0u8; 32];
        protocol::fixed::write_i32_le(&mut init, 0, security::optable::OP_MAP_PUT);
        let mut req = vec![
            Frame {
                flags: protocol::frame::UNFRAGMENTED,
                content: init,
            },
            protocol::primitives::string_frame("live_orders"),
            protocol::primitives::data_frame(b"lk1"),
            protocol::primitives::data_frame(b"lv1"),
        ];
        protocol::message::set_correlation_id(&mut req, 1);
        sock.write_all(&write_message(&req)).unwrap();
        sock.flush().unwrap();
        let mut buf = [0u8; 256];
        let _ = std::io::Read::read(&mut sock, &mut buf);
    }

    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0));

    let live_fs = FilesystemMapStore::open(&live_ms_path).unwrap();
    assert_eq!(live_fs.load(b"lk1").unwrap(), Some(b"lv1".to_vec()));

    let _ = std::fs::remove_dir_all(&dir);
}
