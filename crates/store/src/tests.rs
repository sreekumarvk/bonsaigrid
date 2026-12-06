use crate::*;

#[test]
fn cardinality_estimator_persists_and_snapshots() {
    // A good 64-bit mix (splitmix64) — real callers hash values with a strong hash.
    let mix = |i: u64| {
        let mut z = i.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    let s = Store::new();
    for i in 0..10_000u64 {
        s.hll_add("visitors", mix(i));
    }
    let est = s.hll_estimate("visitors");
    assert!(
        (est as f64 - 10_000.0).abs() / 10_000.0 < 0.03,
        "estimate {est} off for 10k distinct"
    );
    assert_eq!(s.hll_estimate("absent"), 0);

    // single-structure aux roundtrip (the WAL/WAN capture path)
    let blob = s.serialize_aux(AUX_HLL, "visitors");
    let s2 = Store::new();
    s2.install_aux(AUX_HLL, "visitors", &blob);
    assert_eq!(s2.hll_estimate("visitors"), est);

    // partition-snapshot roundtrip (Hot Restart path)
    let snap = s.aux_state_for_partition(0, 1);
    let s3 = Store::new();
    s3.install_aux_state(&snap);
    assert_eq!(s3.hll_estimate("visitors"), est);
}

#[test]
fn apply_wan_persists_but_does_not_republish() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct Counter(Arc<AtomicUsize>);
    impl WalSink for Counter {
        fn map_put(&self, _: u64, _: u64, _: &str, _: &[u8], _: &[u8]) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn map_remove(&self, _: u64, _: &str, _: &[u8]) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn aux_state(&self, _: u64, _: u8, _: &str, _: &[u8]) {}
        fn map_clear(&self, _: u64, _: &str) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let s = Store::new();
    let wal = Arc::new(AtomicUsize::new(0));
    let wan = Arc::new(AtomicUsize::new(0));
    s.set_wal_sink(Arc::new(Counter(wal.clone())));
    s.set_wan_sink(Arc::new(Counter(wan.clone())));

    // A local write emits to BOTH sinks.
    s.put("m", b"k".to_vec(), b"v".to_vec());
    assert_eq!(wal.load(Ordering::SeqCst), 1);
    assert_eq!(wan.load(Ordering::SeqCst), 1);

    // A WAN-applied write emits to the persistence sink only (no re-publish).
    s.apply_wan(true, "m", b"k2", b"v2", 0, s.next_stamp());
    assert_eq!(wal.load(Ordering::SeqCst), 2, "persisted");
    assert_eq!(wan.load(Ordering::SeqCst), 1, "NOT re-published");
    assert_eq!(s.get("m", b"k2"), Some(b"v2".to_vec()));
}

#[test]
fn put_get_remove_roundtrip() {
    let s = Store::new();
    assert_eq!(s.put("m", vec![1, 2], vec![9]), None);
    assert_eq!(s.get("m", &[1, 2]), Some(vec![9]));
    assert_eq!(s.remove("m", &[1, 2]), Some(vec![9]));
    assert_eq!(s.get("m", &[1, 2]), None);
    assert_eq!(s.remove("m", &[1, 2]), None);
}

#[test]
fn contains_size_clear() {
    let s = Store::with_shards(4);
    for i in 0..100u32 {
        s.put("m", i.to_le_bytes().to_vec(), vec![i as u8]);
    }
    assert_eq!(s.size("m"), 100);
    assert!(s.contains_key("m", &7u32.to_le_bytes()));
    assert!(!s.contains_key("m", &999u32.to_le_bytes()));
    assert!(s.contains_value("m", &[7]));
    assert!(!s.contains_value("m", &[200]));
    assert!(!s.is_empty("m"));
    s.clear("m");
    assert_eq!(s.size("m"), 0);
    assert!(s.is_empty("m"));
    assert_eq!(s.get("m", &7u32.to_le_bytes()), None);
}

#[test]
fn tombstone_reuse_keeps_probe_chains_correct() {
    let s = Store::new();
    // insert, remove, re-insert many times to churn tombstones
    for round in 0..50 {
        for i in 0..200u32 {
            s.put("m", i.to_le_bytes().to_vec(), vec![round as u8]);
        }
        for i in 0..200u32 {
            assert_eq!(s.get("m", &i.to_le_bytes()), Some(vec![round as u8]));
        }
        if round < 49 {
            for i in 0..200u32 {
                s.remove("m", &i.to_le_bytes());
            }
        }
    }
    assert_eq!(s.size("m"), 200);
}

#[test]
fn ttl_entries_expire() {
    let s = Store::new();
    s.put_ttl("m", vec![1], vec![9], 1); // 1 ms
    std::thread::sleep(std::time::Duration::from_millis(15));
    assert_eq!(s.get("m", &[1]), None, "expired entry is gone");
    assert!(!s.contains_key("m", &[1]));
    assert_eq!(s.size("m"), 0);
    // non-expiring put still works
    s.put("m", vec![2], vec![8]);
    std::thread::sleep(std::time::Duration::from_millis(15));
    assert_eq!(s.get("m", &[2]), Some(vec![8]));
}

#[test]
fn maps_are_isolated_by_name() {
    let s = Store::new();
    s.put("a", vec![1], vec![10]);
    assert_eq!(s.get("b", &[1]), None);
    assert_eq!(s.size("b"), 0);
}

#[test]
fn large_overflow_values_roundtrip() {
    let s = Store::new();
    let big = vec![3u8; 20_000];
    s.put("m", vec![1], big.clone());
    assert_eq!(s.get("m", &[1]), Some(big));
}

#[test]
fn hlc_stamp_orders_by_time_then_breaks_ties_by_member() {
    let s = Store::with_shards_seed(1, 3);
    // Physical time advancing => strictly increasing.
    let a = s.next_stamp_at(1000);
    let b = s.next_stamp_at(1001);
    assert!(b > a);
    // Same millisecond => still strictly increasing (per-ms counter).
    let c = s.next_stamp_at(1001);
    assert!(c > b);
    // Wall clock steps BACKWARD => stamp still strictly increases (HLC bump),
    // so a later write can never receive a smaller stamp on this member.
    let d = s.next_stamp_at(500);
    assert!(d > c);

    // Within the same millisecond, the higher member id wins — but only as a
    // tiebreak *below* the time bits.
    let m1 = Store::with_shards_seed(1, 1).next_stamp_at(2000);
    let m5 = Store::with_shards_seed(1, 5).next_stamp_at(2000);
    assert!(m5 > m1, "same ms: member id breaks the tie");
    // A later time on the LOWER-indexed member still outranks the
    // higher-indexed member's earlier write — time dominates member id.
    let low_later = Store::with_shards_seed(1, 1).next_stamp_at(2001);
    assert!(low_later > m5, "real time must dominate member index");
}

#[test]
fn hlc_absorbs_peer_stamp_so_causal_write_wins_under_skew() {
    // Member A (higher index) writes at ms=100.
    let a = Store::with_shards_seed(1, 5);
    let sa = a.next_stamp_at(100);

    // Member B (lower index) has a LAGGING wall clock (ms=50), but it merges
    // A's entry first — observing A's stamp — and only then writes.
    let b = Store::with_shards_seed(1, 0);
    b.put_merge("m", b"k", b"from-a", 0, sa, true); // absorbs A's clock
    let sb = b.next_stamp_at(50); // B's wall clock is behind A's

    assert!(
        sb > sa,
        "a write that observed a peer stamp must outrank it despite clock skew"
    );

    // So B's causally-later write wins the merge (no lost update).
    b.put_merge("m", b"k", b"from-b-after", 0, sb, true);
    assert_eq!(b.get("m", b"k"), Some(b"from-b-after".to_vec()));
}

#[test]
fn put_merge_latest_update_keeps_higher_stamp() {
    let s = Store::new();
    s.put_stamped("m", vec![1], b"v5".to_vec(), 0, 5);
    // lower stamp loses
    s.put_merge("m", &[1], b"v3", 0, 3, true);
    assert_eq!(s.get("m", &[1]), Some(b"v5".to_vec()));
    // higher stamp wins
    s.put_merge("m", &[1], b"v9", 0, 9, true);
    assert_eq!(s.get("m", &[1]), Some(b"v9".to_vec()));
    // absent key inserts
    s.put_merge("m", &[2], b"new", 0, 1, true);
    assert_eq!(s.get("m", &[2]), Some(b"new".to_vec()));
}

#[test]
fn put_merge_put_if_absent_keeps_existing() {
    let s = Store::new();
    s.put_stamped("m", vec![1], b"old".to_vec(), 0, 1);
    s.put_merge("m", &[1], b"new", 0, 99, false); // PutIfAbsent: keep existing
    assert_eq!(s.get("m", &[1]), Some(b"old".to_vec()));
    s.put_merge("m", &[2], b"fresh", 0, 1, false); // absent -> insert
    assert_eq!(s.get("m", &[2]), Some(b"fresh".to_vec()));
}

#[test]
fn partition_for_name_matches_client() {
    // Captured from a stock client: "q"->229, "mylist"->62, "myset"->170 (271 partitions).
    assert_eq!(partition_for_name("q", 271), 229);
    assert_eq!(partition_for_name("mylist", 271), 62);
    assert_eq!(partition_for_name("myset", 271), 170);
}

#[test]
fn aux_state_roundtrips_all_structures() {
    let s = Store::new();
    // Place a few structures; compute the partition each lands on.
    s.list_add("L", b"a".to_vec());
    s.list_add("L", b"b".to_vec());
    s.set_add("S", b"x".to_vec());
    s.queue_offer("Q", b"q1".to_vec());
    s.queue_offer("Q", b"q2".to_vec());
    s.rb_add("R", b"r1".to_vec());
    s.pn_add("P", 7, false);

    // Snapshot every partition, install into a fresh store, compare.
    let dst = Store::new();
    for p in 0..271 {
        let blob = s.aux_state_for_partition(p, 271);
        dst.install_aux_state(&blob);
    }
    assert_eq!(dst.list_get_all("L"), vec![b"a".to_vec(), b"b".to_vec()]);
    assert!(dst.set_contains("S", b"x"));
    assert_eq!(dst.queue_poll("Q"), Some(b"q1".to_vec()));
    assert_eq!(dst.queue_poll("Q"), Some(b"q2".to_vec()));
    assert_eq!(dst.rb_read_one("R", 0), Some(b"r1".to_vec()));
    assert_eq!(dst.pn_get("P"), 7);
}

#[test]
fn merge_converges_regardless_of_order() {
    // Two members' versions of the same key heal: whichever order they merge,
    // LatestUpdate converges on the higher-stamp value (split-brain heal).
    let a = Store::new();
    a.put_merge("m", &[1], b"from-A", 0, 10, true);
    a.put_merge("m", &[1], b"from-B", 0, 20, true); // B's write is newer
    let b = Store::new();
    b.put_merge("m", &[1], b"from-B", 0, 20, true);
    b.put_merge("m", &[1], b"from-A", 0, 10, true); // reverse order
    assert_eq!(a.get("m", &[1]), Some(b"from-B".to_vec()));
    assert_eq!(b.get("m", &[1]), b.get("m", &[1]));
    assert_eq!(a.get("m", &[1]), b.get("m", &[1]), "convergent");
}

#[test]
fn all_entries_stamped_spans_maps() {
    let s = Store::new();
    s.put("a", vec![1], b"x".to_vec());
    s.put("b", vec![2], b"y".to_vec());
    let mut all = s.all_entries_stamped();
    all.sort_by(|p, q| p.0.cmp(&q.0));
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].0, "a");
    assert!(all[0].3 >= 1 && all[1].3 >= 1); // monotonic stamps assigned
}

#[test]
fn indexing_and_query_planning() {
    use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};
    let s = Store::new();
    let schemas = serialization::schema::SchemaService::new();
    let schema = Schema::new(
        "person".into(),
        vec![
            FieldDescriptor::new("name".into(), STRING),
            FieldDescriptor::new("age".into(), INT32),
        ],
    );
    let schema_id = schema.id;
    schemas.put(schema);
    s.set_schemas(schemas.clone());

    // 1. Add sorted index on age
    s.add_index(
        "people",
        query::index::IndexConfig {
            name: None,
            ty: query::index::IndexType::Sorted,
            attributes: vec!["age".to_string()],
        },
    );

    // 2. Put entries
    let helper = |name: &str, age: i32| {
        let mut payload = Vec::new();
        payload.extend_from_slice(&schema_id.to_be_bytes());
        let dl = (4 + 4 + name.len()) as u32;
        payload.extend_from_slice(&dl.to_be_bytes());
        payload.extend_from_slice(&age.to_be_bytes());
        payload.extend_from_slice(&(name.len() as u32).to_be_bytes());
        payload.extend_from_slice(name.as_bytes());
        payload.push(4);
        let mut v = vec![0u8; 8];
        v.extend_from_slice(&payload);
        v
    };

    s.put("people", b"k1".to_vec(), helper("Alice", 25));
    s.put("people", b"k2".to_vec(), helper("Bob", 30));
    s.put("people", b"k3".to_vec(), helper("Charlie", 35));

    // 3. Query age > 28
    let pred = query::Predicate::Compare {
        field: "age".to_string(),
        op: query::Op::Gt,
        value: serialization::compact::FieldValue::I32(28),
    };
    let matches = s.query("people", &pred, &schemas);
    assert_eq!(matches.len(), 2);
    let mut keys: Vec<Vec<u8>> = matches.iter().map(|(k, _)| k.clone()).collect();
    keys.sort();
    assert_eq!(keys, vec![b"k2".to_vec(), b"k3".to_vec()]);

    // 4. Query age between 20 and 32
    let pred_between = query::Predicate::Between {
        field: "age".to_string(),
        from: serialization::compact::FieldValue::I32(20),
        to: serialization::compact::FieldValue::I32(32),
    };
    let matches_between = s.query("people", &pred_between, &schemas);
    assert_eq!(matches_between.len(), 2);
    let mut keys_between: Vec<Vec<u8>> = matches_between.iter().map(|(k, _)| k.clone()).collect();
    keys_between.sort();
    assert_eq!(keys_between, vec![b"k1".to_vec(), b"k2".to_vec()]);
}

#[test]
fn test_store_eviction_and_max_idle() {
    let s = Store::new();

    // 1. Max Size Eviction (Random Policy)
    s.set_config(
        "random_map",
        MapConfig {
            max_size: 3,
            eviction_policy: EvictionPolicy::Random,
            max_idle_ms: 0,
        },
    );

    s.put("random_map", vec![1], vec![10]);
    s.put("random_map", vec![2], vec![20]);
    s.put("random_map", vec![3], vec![30]);
    assert_eq!(s.size("random_map"), 3);

    s.put("random_map", vec![4], vec![40]);
    assert_eq!(s.size("random_map"), 3);

    // 2. Max Size Eviction (LRU Policy)
    s.set_config(
        "lru_map",
        MapConfig {
            max_size: 3,
            eviction_policy: EvictionPolicy::Lru,
            max_idle_ms: 0,
        },
    );

    s.put("lru_map", vec![1], vec![10]);
    s.put("lru_map", vec![2], vec![20]);
    s.put("lru_map", vec![3], vec![30]);

    std::thread::sleep(std::time::Duration::from_millis(15));
    s.get("lru_map", &[2]);
    s.get("lru_map", &[3]);

    s.put("lru_map", vec![4], vec![40]);
    assert_eq!(s.size("lru_map"), 3);
    assert_eq!(s.get("lru_map", &[1]), None, "LRU key 1 evicted");
    assert!(s.get("lru_map", &[2]).is_some());
    assert!(s.get("lru_map", &[3]).is_some());

    // 3. Max Idle TTL Expiry
    s.set_config(
        "idle_map",
        MapConfig {
            max_size: 0,
            eviction_policy: EvictionPolicy::None,
            max_idle_ms: 50,
        },
    );

    s.put("idle_map", vec![1], vec![99]);
    assert_eq!(s.get("idle_map", &[1]), Some(vec![99]));

    std::thread::sleep(std::time::Duration::from_millis(80));
    assert_eq!(s.get("idle_map", &[1]), None, "idle expired");
}

type PutRecord = (u64, u64, String, Vec<u8>, Vec<u8>);
type AuxRecord = (u64, u8, String, Vec<u8>);

#[derive(Default)]
struct RecordingSink {
    puts: std::sync::Mutex<Vec<PutRecord>>,
    removes: std::sync::Mutex<Vec<(u64, String, Vec<u8>)>>,
    clears: std::sync::Mutex<Vec<(u64, String)>>,
    aux: std::sync::Mutex<Vec<AuxRecord>>,
}

impl WalSink for RecordingSink {
    fn map_put(&self, stamp: u64, ttl_ms: u64, map: &str, key: &[u8], value: &[u8]) {
        self.puts.lock().unwrap().push((
            stamp,
            ttl_ms,
            map.to_string(),
            key.to_vec(),
            value.to_vec(),
        ));
    }
    fn map_remove(&self, stamp: u64, map: &str, key: &[u8]) {
        self.removes
            .lock()
            .unwrap()
            .push((stamp, map.to_string(), key.to_vec()));
    }
    fn aux_state(&self, stamp: u64, kind: u8, name: &str, state: &[u8]) {
        self.aux
            .lock()
            .unwrap()
            .push((stamp, kind, name.to_string(), state.to_vec()));
    }
    fn map_clear(&self, stamp: u64, map: &str) {
        self.clears.lock().unwrap().push((stamp, map.to_string()));
    }
}

struct RecordingMapStore {
    writes: std::sync::Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
    deletes: std::sync::Mutex<Vec<Vec<u8>>>,
}

impl RecordingMapStore {
    fn new() -> Self {
        Self {
            writes: std::sync::Mutex::new(Vec::new()),
            deletes: std::sync::Mutex::new(Vec::new()),
        }
    }
}

impl crate::mapstore::MapLoader for RecordingMapStore {
    fn load(&self, _key: &[u8]) -> crate::mapstore::Result<Option<Vec<u8>>> {
        Ok(None)
    }
}

impl crate::mapstore::MapStore for RecordingMapStore {
    fn store(&self, key: &[u8], value: &[u8]) -> crate::mapstore::Result<()> {
        self.writes
            .lock()
            .unwrap()
            .push((key.to_vec(), value.to_vec()));
        Ok(())
    }
    fn delete(&self, key: &[u8]) -> crate::mapstore::Result<()> {
        self.deletes.lock().unwrap().push(key.to_vec());
        Ok(())
    }
}

fn compact_person(schema_id: i64, name: &str, age: i32) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&schema_id.to_be_bytes());
    let dl = (4 + 4 + name.len()) as u32;
    payload.extend_from_slice(&dl.to_be_bytes());
    payload.extend_from_slice(&age.to_be_bytes());
    payload.extend_from_slice(&(name.len() as u32).to_be_bytes());
    payload.extend_from_slice(name.as_bytes());
    payload.push(4);
    let mut v = vec![0u8; 8];
    v.extend_from_slice(&payload);
    v
}

#[test]
fn set_config_distributes_max_size_across_shards() {
    let s = Store::with_shards(4);
    s.set_config(
        "bounded",
        MapConfig {
            max_size: 10,
            eviction_policy: EvictionPolicy::Random,
            max_idle_ms: 0,
        },
    );
    for i in 0..200u32 {
        s.put("bounded", i.to_le_bytes().to_vec(), vec![i as u8]);
    }
    // Budget 10 across 4 shards = 3 + 3 + 2 + 2 = 10 max (never 10 * 4 = 40).
    assert!(
        s.size("bounded") <= 10,
        "expected <= 10 entries across 4 shards, got {}",
        s.size("bounded")
    );

    // Small budget < shard count (e.g. 2 across 4 shards) must NOT make 2 shards unlimited.
    s.set_config(
        "tiny",
        MapConfig {
            max_size: 2,
            eviction_policy: EvictionPolicy::Random,
            max_idle_ms: 0,
        },
    );
    for i in 0..100u32 {
        s.put("tiny", i.to_le_bytes().to_vec(), vec![1]);
    }
    assert!(
        s.size("tiny") <= 2,
        "expected <= 2 entries across 4 shards, got {}",
        s.size("tiny")
    );
}

#[test]
fn lazy_expiry_and_clear_clean_secondary_indexes() {
    use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};
    use std::sync::Arc;

    let s = Store::new();
    let wal = Arc::new(RecordingSink::default());
    let wan = Arc::new(RecordingSink::default());
    s.set_wal_sink(wal.clone());
    s.set_wan_sink(wan.clone());

    let schemas = serialization::schema::SchemaService::new();
    let schema = Schema::new(
        "person".into(),
        vec![
            FieldDescriptor::new("name".into(), STRING),
            FieldDescriptor::new("age".into(), INT32),
        ],
    );
    let schema_id = schema.id;
    schemas.put(schema);
    s.set_schemas(schemas.clone());

    s.add_index(
        "people",
        query::index::IndexConfig {
            name: None,
            ty: query::index::IndexType::Sorted,
            attributes: vec!["age".to_string()],
        },
    );

    s.put_ttl(
        "people",
        b"k1".to_vec(),
        compact_person(schema_id, "Alice", 25),
        10,
    );
    s.put(
        "people",
        b"k2".to_vec(),
        compact_person(schema_id, "Bob", 30),
    );

    std::thread::sleep(std::time::Duration::from_millis(25));
    // Trigger lazy expiry on k1 via get()
    assert_eq!(s.get("people", b"k1"), None);

    // Secondary index query for age == 25 must return empty after lazy expiry cleanup
    let pred_25 = query::Predicate::Compare {
        field: "age".to_string(),
        op: query::Op::Eq,
        value: serialization::compact::FieldValue::I32(25),
    };
    assert!(s.query("people", &pred_25, &schemas).is_empty());

    // Remaining entry k2 still indexed
    let pred_30 = query::Predicate::Compare {
        field: "age".to_string(),
        op: query::Op::Eq,
        value: serialization::compact::FieldValue::I32(30),
    };
    assert_eq!(s.query("people", &pred_30, &schemas).len(), 1);

    // clear() must remove secondary index entries and emit WalSink::map_clear
    s.clear("people");
    assert!(s.query("people", &pred_30, &schemas).is_empty());
    assert_eq!(wal.clears.lock().unwrap().len(), 1);
    assert_eq!(wan.clears.lock().unwrap().len(), 1);
    assert_eq!(wal.clears.lock().unwrap()[0].1, "people");
}

#[test]
fn maybe_grow_rehashes_in_place_without_doubling_on_tombstone_churn() {
    let s = Store::new();
    let initial_cap = s.shards[0].lock().unwrap().table_capacity();
    assert_eq!(initial_cap, 1024);

    // Churn far more than initial_cap inserts + removes while keeping live len small (< 512)
    for round in 0..20 {
        for i in 0..400u32 {
            let k = (round * 400 + i).to_le_bytes().to_vec();
            s.put("churn", k.clone(), vec![1]);
            s.remove("churn", &k);
        }
    }
    let cap_after = s.shards[0].lock().unwrap().table_capacity();
    assert_eq!(
        cap_after, initial_cap,
        "tombstone churn with low live len must rehash in place without doubling"
    );
}

#[test]
fn hlc_drift_clamped_and_41bit_overflow_guarded() {
    let s = Store::with_shards_seed(1, 2);
    // External stamp 1 hour ahead of local_phys_ms = 1_000_000 ms
    let local_ms = 1_000_000u64;
    let far_future_ms = local_ms + 3_600_000;
    let far_stamp = far_future_ms << 23;
    s.observe_stamp_at(far_stamp, local_ms);

    let next = s.next_stamp_at(local_ms);
    let next_ms = next >> 23;
    assert!(
        next_ms <= local_ms + MAX_HLC_DRIFT_MS,
        "HLC drift {next_ms} exceeded MAX_HLC_DRIFT_MS above {local_ms}"
    );
    assert_eq!(next_ms, local_ms + MAX_HLC_DRIFT_MS);

    // 41-bit overflow guard: max 41-bit physical ms must not wrap around to 0
    let max_41bit_ms = (1u64 << 41) - 1;
    let s2 = Store::with_shards_seed(1, 1);
    let at_max = s2.next_stamp_at(max_41bit_ms);
    assert_eq!(at_max >> 23, max_41bit_ms);
    let after_max = s2.next_stamp_at(max_41bit_ms + 500);
    assert_eq!(after_max >> 23, max_41bit_ms);
    assert!(after_max >= at_max);

    // Observe u64::MAX near 41-bit boundary must clamp cleanly without wrapping
    s2.observe_stamp_at(u64::MAX, max_41bit_ms);
    let after_obs = s2.next_stamp_at(max_41bit_ms);
    assert_eq!(after_obs >> 23, max_41bit_ms);
}

#[test]
fn bounded_tombstones_and_remove_merge_prevent_stale_resurrection() {
    let s = Store::new();
    s.put_stamped("m", b"k".to_vec(), b"v1".to_vec(), 0, 100);

    // Stale remove must NOT delete newer entry
    assert!(!s.recover_remove("m", b"k", 50));
    assert_eq!(s.get("m", b"k"), Some(b"v1".to_vec()));

    // Newer remove deletes entry and records tombstone
    assert!(s.recover_remove("m", b"k", 200));
    assert_eq!(s.get("m", b"k"), None);

    // Stale put_merge / WAN put / recover_put must NOT resurrect deleted key
    s.put_merge("m", b"k", b"stale", 0, 150, true);
    s.apply_wan(true, "m", b"k", b"stale-wan", 0, 200);
    s.recover_put("m", b"k", b"stale-rec", 0, 199);
    assert_eq!(s.get("m", b"k"), None);

    // Newer put_merge above tombstone stamp succeeds
    s.put_merge("m", b"k", b"fresh", 0, 250, true);
    assert_eq!(s.get("m", b"k"), Some(b"fresh".to_vec()));

    // Clear stamp prevents stale put resurrection
    s.recover_clear("m", 300);
    s.put_merge("m", b"k2", b"pre-clear", 0, 290, true);
    assert_eq!(s.get("m", b"k2"), None);

    // Bounded tombstones: inserting > MAX_SHARD_TOMBSTONES deletes stays bounded
    for i in 0..(shard::MAX_SHARD_TOMBSTONES + 500) {
        let key = format!("tk-{i}").into_bytes();
        s.recover_remove("tmap", &key, (i as u64) + 1);
    }
    let tomb_len = s.shards[0].lock().unwrap().delete_tombstone_len();
    assert!(
        tomb_len <= shard::MAX_SHARD_TOMBSTONES,
        "tombstones grew beyond bound: {tomb_len}"
    );
}

#[test]
fn all_aux_includes_hll_and_flake_and_flake_emits_wal_wan() {
    use std::sync::Arc;

    let s = Store::new();
    let wal = Arc::new(RecordingSink::default());
    let wan = Arc::new(RecordingSink::default());
    s.set_wal_sink(wal.clone());
    s.set_wan_sink(wan.clone());

    s.hll_add("visitors", 12345);
    let (base, inc, count) = s.flake_batch("ids", 5);
    assert_eq!((base, inc, count), (1, 1, 5));
    let (base2, _, _) = s.flake_batch("ids", 3);
    assert_eq!(base2, 6);

    // WAL and WAN both received AUX_HLL and AUX_FLAKE aux_state records with non-zero stamps
    {
        let w_aux = wal.aux.lock().unwrap();
        assert!(w_aux
            .iter()
            .any(|(st, k, n, _)| *st > 0 && *k == AUX_HLL && n == "visitors"));
        assert!(w_aux
            .iter()
            .any(|(st, k, n, _)| *st > 0 && *k == AUX_FLAKE && n == "ids"));
        let n_aux = wan.aux.lock().unwrap();
        assert!(n_aux
            .iter()
            .any(|(st, k, n, _)| *st > 0 && *k == AUX_HLL && n == "visitors"));
        assert!(n_aux
            .iter()
            .any(|(st, k, n, _)| *st > 0 && *k == AUX_FLAKE && n == "ids"));
    }

    // all_aux includes AUX_HLL and AUX_FLAKE
    let all = s.all_aux();
    assert!(all.iter().any(|(k, n, _)| *k == AUX_HLL && n == "visitors"));
    assert!(all.iter().any(|(k, n, _)| *k == AUX_FLAKE && n == "ids"));

    // Snapshot / recovery roundtrip preserves both HLL and FlakeId counter
    let dst = Store::new();
    for (k, n, st) in all {
        dst.install_aux(k, &n, &st);
    }
    assert_eq!(dst.hll_estimate("visitors"), s.hll_estimate("visitors"));
    assert_eq!(dst.flake_batch("ids", 2), (9, 1, 2));

    // Unified partition aux_state_for_partition / install_aux_state also preserves HLL & Flake
    let dst2 = Store::new();
    for p in 0..271 {
        let blob = s.aux_state_for_partition(p, 271);
        dst2.install_aux_state(&blob);
    }
    assert_eq!(dst2.hll_estimate("visitors"), s.hll_estimate("visitors"));
    assert_eq!(dst2.flake_batch("ids", 2), (9, 1, 2));
}

#[test]
fn unlock_conn_releases_locks_and_wakes_waiters() {
    let s = Store::new();
    // conn 1 acquires lock on k1 and k2 (reentrant on k1)
    assert!(s.lock_or_wait("m", b"k1", 10, 1, 100));
    assert!(s.lock_or_wait("m", b"k1", 10, 1, 101));
    assert!(s.try_lock_conn("m", b"k2", 10, 1));

    // conn 2 waits on k1; conn 1 also queues a second waiter on k3 owned by conn 3
    assert!(!s.lock_or_wait("m", b"k1", 20, 2, 200));
    assert!(s.lock_or_wait("m", b"k3", 30, 3, 300));
    assert!(!s.lock_or_wait("m", b"k3", 10, 1, 102));
    assert!(!s.lock_or_wait("m", b"k3", 20, 2, 201));

    // conn 1 disconnects: k1 wakes conn 2 (corr 200), k2 is unlocked with no waiters,
    // conn 1's waiter on k3 is purged while conn 3 keeps k3.
    let woken = s.unlock_conn(1);
    assert_eq!(woken, vec![(2, 200)]);
    assert!(s.is_locked("m", b"k1"), "k1 transferred to conn 2");
    assert!(!s.is_locked("m", b"k2"), "k2 released completely");
    assert!(s.is_locked("m", b"k3"));

    // Now conn 3 unlocks k3 -> conn 2 (not dead conn 1) must be woken
    assert_eq!(s.unlock("m", b"k3", 30), Some((2, 201)));
}

#[test]
fn unified_write_paths_and_execute_on_key() {
    use std::sync::Arc;

    let s = Store::new();
    let wal = Arc::new(RecordingSink::default());
    let wan = Arc::new(RecordingSink::default());
    let ms = Arc::new(RecordingMapStore::new());
    s.set_wal_sink(wal.clone());
    s.set_wan_sink(wan.clone());
    s.configure_map_store("m", ms.clone());

    // put_if_absent emits WAL/WAN/MapStore on insert, not on hit
    assert_eq!(s.put_if_absent("m", b"a".to_vec(), b"1".to_vec(), 0), None);
    assert_eq!(
        s.put_if_absent("m", b"a".to_vec(), b"2".to_vec(), 0),
        Some(b"1".to_vec())
    );
    assert_eq!(wal.puts.lock().unwrap().len(), 1);
    assert_eq!(wan.puts.lock().unwrap().len(), 1);
    assert_eq!(ms.writes.lock().unwrap().len(), 1);

    // replace emits WAL/WAN/MapStore on hit, not on miss
    assert_eq!(s.replace("m", b"missing".to_vec(), b"x".to_vec()), None);
    assert_eq!(
        s.replace("m", b"a".to_vec(), b"2".to_vec()),
        Some(b"1".to_vec())
    );
    assert_eq!(wal.puts.lock().unwrap().len(), 2);
    assert_eq!(wan.puts.lock().unwrap().len(), 2);
    assert_eq!(ms.writes.lock().unwrap().len(), 2);

    // execute_on_key atomic RMW
    let res = s.execute_on_key("m", b"a", |cur| {
        assert_eq!(cur, Some(&b"2"[..]));
        (McAction::Store(b"3".to_vec(), 500), "updated")
    });
    assert_eq!(res, "updated");
    assert_eq!(s.get("m", b"a"), Some(b"3".to_vec()));
    assert_eq!(wal.puts.lock().unwrap().len(), 3);
    assert_eq!(wan.puts.lock().unwrap().len(), 3);
    assert_eq!(ms.writes.lock().unwrap().len(), 3);

    // apply_backup and apply_migrated do NOT emit to wan_sink or map_stores
    let st = s.next_stamp();
    s.apply_backup(true, "m", b"b", b"bk", 100, st);
    s.apply_migrated("m", b"c", b"mig", 200, st + 1, true);
    assert_eq!(wal.puts.lock().unwrap().len(), 5);
    assert_eq!(wan.puts.lock().unwrap().len(), 3, "no WAN re-emit");
    assert_eq!(ms.writes.lock().unwrap().len(), 3, "no MapStore re-emit");

    // all_entries_with_ttl preserves TTLs and stamps
    let with_ttl = s.all_entries_with_ttl();
    let b_entry = with_ttl.iter().find(|e| e.1 == b"b").unwrap();
    assert!(b_entry.3 > 0 && b_entry.3 <= 100);
    assert_eq!(b_entry.4, st);

    // Negative paging bounds do not panic
    let schemas = s.schemas();
    let paged = s.query(
        "m",
        &query::Predicate::Paging {
            inner: None,
            page: -1,
            page_size: 10,
            iteration_type: "ENTRY".to_string(),
        },
        schemas,
    );
    assert!(paged.is_empty());
}

#[test]
fn bytes_used_tracks_puts_overwrites_overflow_indexes_expiry_removes_and_clear() {
    use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};

    let s = Store::with_shards(4);
    assert_eq!(s.memory_stats().bytes_used, 0);
    assert_eq!(s.recompute_total_bytes(), 0);

    // Small put -> overwrite larger class -> overwrite overflow -> overwrite small
    s.put("m", b"k1".to_vec(), b"v1".to_vec());
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
    assert!(s.memory_stats().bytes_used > 0);

    s.put("m", b"k1".to_vec(), vec![7u8; 500]);
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    s.put("m", b"k1".to_vec(), vec![9u8; 20_000]); // OVERFLOW slab slot
    let overflow_bytes = s.memory_stats().bytes_used;
    assert!(overflow_bytes >= 20_000);
    assert_eq!(overflow_bytes, s.recompute_total_bytes());

    s.put("m", b"k1".to_vec(), b"tiny".to_vec());
    assert!(s.memory_stats().bytes_used < overflow_bytes);
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    // Remove creates tombstone, clear drops entries & tombstones back to 0
    assert_eq!(s.remove("m", b"k1"), Some(b"tiny".to_vec()));
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
    s.clear("m");
    assert_eq!(s.memory_stats().bytes_used, 0);
    assert_eq!(s.recompute_total_bytes(), 0);

    // Secondary index + lazy TTL expiry
    let schemas = serialization::schema::SchemaService::new();
    let schema = Schema::new(
        "person".into(),
        vec![
            FieldDescriptor::new("name".into(), STRING),
            FieldDescriptor::new("age".into(), INT32),
        ],
    );
    let schema_id = schema.id;
    schemas.put(schema);
    s.set_schemas(schemas.clone());

    s.put_ttl(
        "people",
        b"p1".to_vec(),
        compact_person(schema_id, "Alice", 25),
        10,
    );
    s.put(
        "people",
        b"p2".to_vec(),
        compact_person(schema_id, "Bob", 30),
    );
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    // Wait for p1 to expire before adding index, so add_index reaps p1 cleanly
    std::thread::sleep(std::time::Duration::from_millis(20));
    s.add_index(
        "people",
        query::index::IndexConfig {
            name: None,
            ty: query::index::IndexType::Sorted,
            attributes: vec!["age".to_string()],
        },
    );
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    s.put_ttl(
        "people",
        b"p3".to_vec(),
        compact_person(schema_id, "Carol", 35),
        10,
    );
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert!(s.get_with("people", b"p3", |v| v.is_none()));
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    s.clear("people");
    assert_eq!(s.memory_stats().bytes_used, 0);
    assert_eq!(s.recompute_total_bytes(), 0);
}

#[test]
fn bytes_used_tracks_all_aux_and_lock_structures() {
    let s = Store::with_shards(2);
    assert_eq!(s.memory_stats().bytes_used, 0);

    // Queue
    s.queue_offer("q1", b"a".to_vec());
    s.queue_offer("q1", b"bb".to_vec());
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
    assert_eq!(s.queue_poll("q1"), Some(b"a".to_vec()));
    assert!(s.queue_remove("q1", b"bb"));
    s.queue_offer("q1", b"ccc".to_vec());
    s.queue_clear("q1");
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    // List
    s.list_add("l1", b"x".to_vec());
    s.list_add("l1", b"yy".to_vec());
    assert!(s.list_remove("l1", b"x"));
    s.list_clear("l1");
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    // Set (including duplicate)
    assert!(s.set_add("s1", b"k".to_vec()));
    assert!(!s.set_add("s1", b"k".to_vec()));
    assert!(s.set_remove("s1", b"k"));
    s.set_add("s1", b"k2".to_vec());
    s.set_clear("s1");
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    // MultiMap
    assert!(s.mm_put("mm1", b"k1".to_vec(), b"v1".to_vec()));
    assert!(!s.mm_put("mm1", b"k1".to_vec(), b"v1".to_vec()));
    assert!(s.mm_put("mm1", b"k1".to_vec(), b"v2".to_vec()));
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
    s.mm_remove("mm1", b"k1");
    s.mm_install("mm1", b"k2".to_vec(), vec![b"va".to_vec(), b"vb".to_vec()]);
    s.mm_install("mm1", b"k2".to_vec(), vec![]);
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    // Ringbuffer, PNCounter, HLL, Flake
    s.rb_add("rb1", b"r1".to_vec());
    s.pn_add("pn1", 10, false);
    s.pn_add("pn1", 5, true);
    s.hll_add("hll1", 123);
    s.hll_add("hll1", 456);
    s.flake_batch("flk1", 4);
    s.flake_batch("flk1", 4);
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    // Snapshot/install_aux roundtrip into another store
    let dst = Store::new();
    for (kind, name, data) in s.all_aux() {
        dst.install_aux(kind, &name, &data);
    }
    assert_eq!(dst.memory_stats().bytes_used, dst.recompute_total_bytes());
    // Re-install overwrites cleanly
    for (kind, name, data) in s.all_aux() {
        dst.install_aux(kind, &name, &data);
    }
    assert_eq!(dst.memory_stats().bytes_used, dst.recompute_total_bytes());

    // Locks + waiters
    assert!(s.lock_or_wait("lm", b"lk1", 1, 10, 100));
    assert!(!s.lock_or_wait("lm", b"lk1", 2, 20, 200));
    assert!(!s.lock_or_wait("lm", b"lk1", 3, 30, 300));
    assert!(s.try_lock_conn("lm", b"lk2", 1, 10));
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
    let _ = s.unlock_conn(10);
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
    let _ = s.force_unlock("lm", b"lk1");
    let _ = s.force_unlock("lm", b"lk1");
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
}

#[test]
fn reject_policy_enforces_cap_on_imap_and_aux_without_partial_writes() {
    let s = Store::with_shards_seed_and_limit(4, 0, Some(256), GlobalEvictionPolicy::Reject);
    // Insert first small entry
    assert_eq!(
        s.try_put_ttl("m", b"k1".to_vec(), b"v1".to_vec(), 0),
        Ok(None)
    );
    let used_after_one = s.memory_stats().bytes_used;
    assert!(used_after_one <= 256);

    // Fill until a put rejects
    let mut i = 2u32;
    loop {
        let key = format!("k{i}").into_bytes();
        match s.try_put_ttl("m", key, vec![1u8; 32], 0) {
            Ok(_) => i += 1,
            Err(MemoryLimitExceeded) => break,
        }
        assert!(i < 100, "should hit 256-byte limit quickly");
    }
    let stats_at_cap = s.memory_stats();
    assert_eq!(stats_at_cap.oom_rejections_total, 1);
    assert!(stats_at_cap.bytes_used <= 256);
    let rejected_key = format!("k{i}").into_bytes();
    assert_eq!(s.get("m", &rejected_key), None, "no partial write on OOM");

    // Non-growing / no-op ops still succeed at the cap
    assert_eq!(
        s.try_put_if_absent("m", b"k1".to_vec(), b"other".to_vec(), 0),
        Ok(Some(b"v1".to_vec()))
    );
    assert_eq!(
        s.try_replace("m", b"absent".to_vec(), b"x".to_vec()),
        Ok(None)
    );
    assert_eq!(
        s.try_replace("m", b"k1".to_vec(), b"v2".to_vec()),
        Ok(Some(b"v1".to_vec()))
    );
    assert_eq!(
        s.try_execute_on_key("m", b"k1", |cur| {
            assert_eq!(cur, Some(&b"v2"[..]));
            (McAction::Keep, 42)
        }),
        Ok(42)
    );

    // Growing write ops reject cleanly
    assert_eq!(
        s.try_put_if_absent("m", b"new_absent".to_vec(), vec![1u8; 200], 0),
        Err(MemoryLimitExceeded)
    );
    assert_eq!(s.get("m", b"new_absent"), None);
    assert_eq!(
        s.try_replace("m", b"k1".to_vec(), vec![1u8; 200]),
        Err(MemoryLimitExceeded)
    );
    assert_eq!(s.get("m", b"k1"), Some(b"v2".to_vec()));
    assert_eq!(
        s.try_execute_on_key("m", b"k1", |_| (McAction::Store(vec![2u8; 200], 0), ())),
        Err(MemoryLimitExceeded)
    );
    assert_eq!(
        s.try_mc_update("m", b"new_mc", |_| (McAction::Store(vec![3u8; 200], 0), ())),
        Err(MemoryLimitExceeded)
    );
    assert_eq!(
        s.try_queue_offer("q", vec![4u8; 200]),
        Err(MemoryLimitExceeded)
    );
    assert_eq!(
        s.try_list_add("l", vec![4u8; 200]),
        Err(MemoryLimitExceeded)
    );
    assert_eq!(s.try_set_add("s", vec![4u8; 200]), Err(MemoryLimitExceeded));
    assert_eq!(
        s.try_mm_put("mm", b"mk".to_vec(), vec![4u8; 200]),
        Err(MemoryLimitExceeded)
    );
    assert_eq!(s.try_rb_add("rb", vec![4u8; 200]), Err(MemoryLimitExceeded));
    assert_eq!(s.try_hll_add("hll", 999), Err(MemoryLimitExceeded));
    // Reject PN counter when limit is tight
    let s_pn = Store::with_shards_seed_and_limit(1, 0, Some(4), GlobalEvictionPolicy::Reject);
    assert_eq!(
        s_pn.try_pn_add("counter", 1, false),
        Err(MemoryLimitExceeded)
    );
    // Existing PN counter with 0 byte delta succeeds even if limit later lowered
    let s_pn2 = Store::new();
    s_pn2.pn_add("counter", 5, false);
    s_pn2.set_memory_limit(Some(1), GlobalEvictionPolicy::Reject);
    assert_eq!(s_pn2.try_pn_add("counter", 3, false), Ok(8));

    // Deletes remain allowed
    assert_eq!(s.remove("m", b"k1"), Some(b"v2".to_vec()));
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
}

#[test]
fn lru_and_lfu_eviction_across_shards_and_index_cleanup() {
    use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};

    let s = Store::with_shards_seed_and_limit(4, 0, Some(600), GlobalEvictionPolicy::Lru);
    let schemas = serialization::schema::SchemaService::new();
    let schema = Schema::new(
        "person".into(),
        vec![
            FieldDescriptor::new("name".into(), STRING),
            FieldDescriptor::new("age".into(), INT32),
        ],
    );
    let schema_id = schema.id;
    schemas.put(schema);
    s.set_schemas(schemas.clone());
    s.add_index(
        "people",
        query::index::IndexConfig {
            name: None,
            ty: query::index::IndexType::Sorted,
            attributes: vec!["age".to_string()],
        },
    );

    // Internal lock backup map must NOT be evicted
    s.put("\u{1}lock:people", b"lk".to_vec(), vec![1u8; 64]);

    for i in 0..20u32 {
        let k = format!("p{i}").into_bytes();
        let v = compact_person(schema_id, &format!("User{i}"), i as i32);
        s.try_put_ttl("people", k, v, 0).unwrap();
    }
    let stats = s.memory_stats();
    assert!(
        stats.bytes_used <= 600,
        "bytes_used={} > 600",
        stats.bytes_used
    );
    assert!(stats.evictions_total > 0);
    assert_eq!(stats.bytes_used, s.recompute_total_bytes());
    assert_eq!(
        s.size("\u{1}lock:people"),
        1,
        "internal lock backup must not be evicted"
    );

    // Every entry returned by secondary index query must actually exist in store
    let pred = query::Predicate::Compare {
        field: "age".to_string(),
        op: query::Op::Ge,
        value: serialization::compact::FieldValue::I32(0),
    };
    let indexed_rows = s.query("people", &pred, &schemas);
    assert_eq!(indexed_rows.len(), s.size("people"));

    // Non-IMap write evicts IMap entries to make room, without evicting existing aux items
    assert_eq!(s.try_queue_offer("q", vec![5u8; 100]), Ok(true));
    assert!(s.memory_stats().bytes_used <= 600);
    assert_eq!(s.queue_size("q"), 1);

    // Single item larger than limit fails closed even under LRU
    assert_eq!(
        s.try_put_ttl("people", b"huge".to_vec(), vec![8u8; 1000], 0),
        Err(MemoryLimitExceeded)
    );
    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());

    // LFU policy test
    let s_lfu = Store::with_shards_seed_and_limit(4, 0, Some(400), GlobalEvictionPolicy::Lfu);
    s_lfu
        .try_put_ttl("m", b"hot".to_vec(), vec![1u8; 40], 0)
        .unwrap();
    for _ in 0..25 {
        assert!(s_lfu.get_with("m", b"hot", |v| v.is_some()));
    }
    for i in 0..20u32 {
        s_lfu
            .try_put_ttl("m", format!("cold{i}").into_bytes(), vec![2u8; 40], 0)
            .unwrap();
    }
    assert!(s_lfu.memory_stats().bytes_used <= 400);
    assert!(s_lfu.memory_stats().evictions_total > 0);
    assert_eq!(
        s_lfu.memory_stats().bytes_used,
        s_lfu.recompute_total_bytes()
    );
}

#[test]
fn cross_shard_eviction_with_contended_peer_shard_is_deadlock_free() {
    use std::sync::{Arc, Barrier};

    let s = Arc::new(Store::with_shards_seed_and_limit(
        4,
        0,
        Some(512),
        GlobalEvictionPolicy::Lru,
    ));

    // Populate entries across shards
    for i in 0..10u32 {
        let _ = s.try_put_ttl("m", format!("seed-{i}").into_bytes(), vec![1u8; 40], 0);
    }

    // Find a key on shard 0 and a key on shard 1
    let mut k_shard0 = None;
    let mut k_shard1 = None;
    for i in 0..1000u32 {
        let k = format!("probe-{i}").into_bytes();
        let idx = entry::shard_of("m", &k, 4);
        if idx == 0 && k_shard0.is_none() {
            k_shard0 = Some(k);
        } else if idx == 1 && k_shard1.is_none() {
            k_shard1 = Some(k);
        }
        if k_shard0.is_some() && k_shard1.is_some() {
            break;
        }
    }
    let k0 = k_shard0.unwrap();
    let k1 = k_shard1.unwrap();

    // Thread 1 holds shard 0 lock via execute_on_key while Thread 2 runs try_execute_on_key
    // on shard 1 (which sweeps peers with non-blocking try_lock()).
    let b1 = Arc::new(Barrier::new(2));
    let b2 = Arc::new(Barrier::new(2));
    let s1 = s.clone();
    let b1_t = b1.clone();
    let b2_t = b2.clone();
    let h = std::thread::spawn(move || {
        s1.execute_on_key("m", &k0, |_| {
            b1_t.wait();
            b2_t.wait();
            (McAction::Keep, ())
        });
    });

    b1.wait();
    // While shard 0 is locked, shard 1's try_execute_on_key / try_mc_update must NOT deadlock!
    let _ = s.try_mc_update("m", &k1, |_| (McAction::Store(vec![9u8; 200], 0), ()));
    b2.wait();
    h.join().unwrap();

    assert_eq!(s.memory_stats().bytes_used, s.recompute_total_bytes());
}

#[test]
fn global_none_policy_and_replication_bypass_keep_bytes_accurate() {
    let s = Store::with_shards_seed_and_limit(2, 0, Some(100), GlobalEvictionPolicy::None);
    for i in 0..10u32 {
        assert_eq!(
            s.try_put_ttl("m", format!("k{i}").into_bytes(), vec![1u8; 64], 0),
            Ok(None)
        );
    }
    let st = s.memory_stats();
    assert!(st.bytes_used > 100);
    assert_eq!(st.evictions_total, 0);
    assert_eq!(st.oom_rejections_total, 0);
    assert_eq!(st.bytes_used, s.recompute_total_bytes());

    // Under Reject, internal replication/recovery/WAN paths bypass OOM rejection
    // while keeping bytes_used accurate.
    let sr = Store::with_shards_seed_and_limit(2, 0, Some(64), GlobalEvictionPolicy::Reject);
    let st1 = sr.next_stamp();
    sr.apply_backup(true, "m", b"bk", &[1u8; 100], 0, st1);
    sr.apply_migrated("m", b"mig", &[2u8; 100], 0, st1 + 1, true);
    sr.apply_wan(true, "m", b"wan", &[3u8; 100], 0, st1 + 2);
    sr.recover_put("m", b"rec", &[4u8; 100], 0, st1 + 3);
    let stats = sr.memory_stats();
    assert!(stats.bytes_used > 64);
    assert_eq!(stats.oom_rejections_total, 0);
    assert_eq!(stats.bytes_used, sr.recompute_total_bytes());
}

#[test]
fn get_config_sums_across_shards_and_map_entry_counts_and_hit_miss_stats() {
    let s = Store::with_shards(4);
    assert_eq!(s.get_config("missing").max_size, 0);

    s.set_config(
        "bounded",
        MapConfig {
            max_size: 10,
            eviction_policy: EvictionPolicy::Lru,
            max_idle_ms: 500,
        },
    );
    let cfg = s.get_config("bounded");
    assert_eq!(cfg.max_size, 10);
    assert_eq!(cfg.eviction_policy, EvictionPolicy::Lru);
    assert_eq!(cfg.max_idle_ms, 500);

    s.set_config(
        "tiny",
        MapConfig {
            max_size: 2,
            eviction_policy: EvictionPolicy::Lfu,
            max_idle_ms: 0,
        },
    );
    assert_eq!(s.get_config("tiny").max_size, 2);

    // map_entry_counts & maps_total exclude \u{1}* and empty/cleared maps
    s.put("alpha", b"a1".to_vec(), b"1".to_vec());
    s.put("alpha", b"a2".to_vec(), b"2".to_vec());
    s.put("beta", b"b1".to_vec(), b"3".to_vec());
    s.put("\u{1}lock:alpha", b"a1".to_vec(), b"lock".to_vec());
    s.put("\u{1}repl:cache", b"r1".to_vec(), b"repl".to_vec());
    s.put("cleared", b"c1".to_vec(), b"x".to_vec());
    s.clear("cleared");

    assert_eq!(
        s.map_entry_counts(),
        vec![("alpha".to_string(), 2), ("beta".to_string(), 1)]
    );

    // Hits and misses tracking
    assert_eq!(s.get("alpha", b"a1"), Some(b"1".to_vec()));
    assert!(s.get_with("beta", b"b1", |v| v == Some(b"3".as_slice())));
    assert_eq!(s.get("alpha", b"nope"), None);
    assert!(s.get_with("beta", b"nope", |v| v.is_none()));

    let stats = s.memory_stats();
    assert_eq!(stats.maps_total, 2);
    assert_eq!(stats.entries_total, 5); // alpha(2) + beta(1) + lock(1) + repl(1)
    assert_eq!(stats.hits_total, 2);
    assert_eq!(stats.misses_total, 2);
}

#[test]
fn wan_merge_policies_and_hits_transport() {
    use std::sync::{Arc, Mutex};

    struct HitsRecorder(Mutex<Vec<(u64, u32, Vec<u8>)>>);
    impl WalSink for HitsRecorder {
        fn map_put(&self, _stamp: u64, _ttl_ms: u64, _map: &str, _key: &[u8], _value: &[u8]) {}
        fn map_put_with_hits(
            &self,
            stamp: u64,
            _ttl_ms: u64,
            hits: u32,
            _map: &str,
            key: &[u8],
            _value: &[u8],
        ) {
            self.0.lock().unwrap().push((stamp, hits, key.to_vec()));
        }
        fn map_remove(&self, _stamp: u64, _map: &str, _key: &[u8]) {}
        fn aux_state(&self, _stamp: u64, _kind: u8, _name: &str, _state: &[u8]) {}
    }

    assert_eq!(
        WanMergePolicy::parse("latest_update"),
        Some(WanMergePolicy::LatestUpdate)
    );
    assert_eq!(
        WanMergePolicy::parse("HigherHits"),
        Some(WanMergePolicy::HigherHits)
    );
    assert_eq!(
        WanMergePolicy::parse("pass-through"),
        Some(WanMergePolicy::PassThrough)
    );
    assert_eq!(
        WanMergePolicy::parse("PutIfAbsent"),
        Some(WanMergePolicy::PutIfAbsent)
    );
    assert_eq!(
        WanMergePolicy::parse("DISCARD"),
        Some(WanMergePolicy::Discard)
    );
    assert_eq!(WanMergePolicy::parse("unknown"), None);

    // map_put_with_hits captures incremented hits on overwrites and reads
    let s = Store::new();
    let rec = Arc::new(HitsRecorder(Mutex::new(Vec::new())));
    s.set_wan_sink(rec.clone());
    s.put("m", b"k1".to_vec(), b"v1".to_vec());
    let _ = s.get("m", b"k1"); // hits -> 2
    let _ = s.get("m", b"k1"); // hits -> 3
    s.put("m", b"k1".to_vec(), b"v2".to_vec()); // overwrite hits -> 4
    let recorded = rec.0.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].1, 1);
    assert_eq!(recorded[1].1, 4);

    // HigherHits: preserves remote hits and breaks ties by HLC stamp
    let sh = Store::new();
    sh.apply_wan_with_policy(
        "m",
        b"k",
        100,
        WanOpRef::Put {
            value: b"five",
            ttl_ms: 0,
            hits: 5,
        },
        WanMergePolicy::HigherHits,
    );
    // Lower hits with higher stamp loses
    sh.apply_wan_with_policy(
        "m",
        b"k",
        999,
        WanOpRef::Put {
            value: b"three",
            ttl_ms: 0,
            hits: 3,
        },
        WanMergePolicy::HigherHits,
    );
    assert_eq!(sh.get("m", b"k"), Some(b"five".to_vec()));
    // Equal hits: note get() above bumped hits to 6! So hits=6 with higher stamp wins.
    sh.apply_wan_with_policy(
        "m",
        b"k",
        2000,
        WanOpRef::Put {
            value: b"six-newer",
            ttl_ms: 0,
            hits: 6,
        },
        WanMergePolicy::HigherHits,
    );
    assert_eq!(sh.get("m", b"k"), Some(b"six-newer".to_vec()));
    // Higher hits with lower stamp wins and preserves remote_hits (10)
    sh.apply_wan_with_policy(
        "m",
        b"k",
        50,
        WanOpRef::Put {
            value: b"ten",
            ttl_ms: 0,
            hits: 10,
        },
        WanMergePolicy::HigherHits,
    );
    assert_eq!(sh.get("m", b"k"), Some(b"ten".to_vec()));
    let entries = sh.all_entries_with_ttl_and_hits();
    assert_eq!(entries[0].5, 11); // 10 preserved + 1 from get()
                                  // Remove under HigherHits uses HLC tombstone check
    sh.apply_wan_with_policy("m", b"k", 10, WanOpRef::Remove, WanMergePolicy::HigherHits);
    assert_eq!(sh.get("m", b"k"), Some(b"ten".to_vec()));
    sh.apply_wan_with_policy(
        "m",
        b"k",
        5000,
        WanOpRef::Remove,
        WanMergePolicy::HigherHits,
    );
    assert_eq!(sh.get("m", b"k"), None);

    // PassThrough: unconditionally overwrites/removes regardless of stamp
    let sp = Store::new();
    sp.apply_wan_with_policy(
        "m",
        b"k",
        1000,
        WanOpRef::Put {
            value: b"new",
            ttl_ms: 0,
            hits: 1,
        },
        WanMergePolicy::PassThrough,
    );
    sp.apply_wan_with_policy(
        "m",
        b"k",
        1,
        WanOpRef::Put {
            value: b"old-stamp-wins",
            ttl_ms: 0,
            hits: 1,
        },
        WanMergePolicy::PassThrough,
    );
    assert_eq!(sp.get("m", b"k"), Some(b"old-stamp-wins".to_vec()));
    sp.apply_wan_with_policy("m", b"k", 1, WanOpRef::Remove, WanMergePolicy::PassThrough);
    assert_eq!(sp.get("m", b"k"), None);

    // PutIfAbsent: preserves existing entry; ignores Remove on live entry
    let sa = Store::new();
    sa.apply_wan_with_policy(
        "m",
        b"k",
        10,
        WanOpRef::Put {
            value: b"first",
            ttl_ms: 0,
            hits: 1,
        },
        WanMergePolicy::PutIfAbsent,
    );
    sa.apply_wan_with_policy(
        "m",
        b"k",
        999,
        WanOpRef::Put {
            value: b"second",
            ttl_ms: 0,
            hits: 99,
        },
        WanMergePolicy::PutIfAbsent,
    );
    sa.apply_wan_with_policy(
        "m",
        b"k",
        9999,
        WanOpRef::Remove,
        WanMergePolicy::PutIfAbsent,
    );
    assert_eq!(sa.get("m", b"k"), Some(b"first".to_vec()));

    // Discard: leaves store untouched
    let sd = Store::new();
    sd.put("m", b"k".to_vec(), b"local".to_vec());
    sd.apply_wan_with_policy(
        "m",
        b"k",
        9999,
        WanOpRef::Put {
            value: b"remote",
            ttl_ms: 0,
            hits: 99,
        },
        WanMergePolicy::Discard,
    );
    sd.apply_wan_with_policy(
        "m",
        b"k2",
        9999,
        WanOpRef::Put {
            value: b"remote2",
            ttl_ms: 0,
            hits: 1,
        },
        WanMergePolicy::Discard,
    );
    assert_eq!(sd.get("m", b"k"), Some(b"local".to_vec()));
    assert_eq!(sd.get("m", b"k2"), None);
}

#[test]
fn ttl_helpers_insert_if_absent_and_load_on_miss_limit_enforce() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Default)]
    struct WalCount(AtomicUsize);
    impl WalSink for WalCount {
        fn map_put(&self, _: u64, _: u64, _: &str, _: &[u8], _: &[u8]) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn map_remove(&self, _: u64, _: &str, _: &[u8]) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn aux_state(&self, _: u64, _: u8, _: &str, _: &[u8]) {}
    }

    // touch_ttl / update_ttl_if_present do not emit WAL/WAN
    let s = Store::new();
    let wal_log = Arc::new(WalCount::default());
    s.set_wal_sink(wal_log.clone());
    s.put("m", b"k1".to_vec(), b"v1".to_vec());
    let wal_before = wal_log.0.load(Ordering::Relaxed);
    assert!(s.update_ttl_if_present("m", b"k1", 40));
    assert!(!s.update_ttl_if_present("m", b"missing", 40));
    s.touch_ttl("m", b"k1", 60);
    assert_eq!(wal_log.0.load(Ordering::Relaxed), wal_before);
    std::thread::sleep(std::time::Duration::from_millis(90));
    assert_eq!(s.get("m", b"k1"), None);

    // insert_if_absent_not_tombstoned skips existing live entries and WAL-recovered tombstones
    let s2 = Store::new();
    s2.recover_put("m", b"live", b"wal-val", 0, 10);
    s2.recover_remove("m", b"deleted", 20);
    assert!(!s2.insert_if_absent_not_tombstoned(
        "m",
        b"live".to_vec(),
        b"stale-ms".to_vec(),
        0,
        30
    ));
    assert!(!s2.insert_if_absent_not_tombstoned(
        "m",
        b"deleted".to_vec(),
        b"zombie".to_vec(),
        0,
        30
    ));
    assert!(s2.insert_if_absent_not_tombstoned("m", b"fresh".to_vec(), b"from-ms".to_vec(), 0, 30));
    assert_eq!(s2.get("m", b"live"), Some(b"wal-val".to_vec()));
    assert_eq!(s2.get("m", b"deleted"), None);
    assert_eq!(s2.get("m", b"fresh"), Some(b"from-ms".to_vec()));

    // load_on_miss enforces LimitMode::Enforce under Reject without exceeding bytes_limit
    struct DummyMs(HashMap<Vec<u8>, Vec<u8>>);
    impl crate::mapstore::MapLoader for DummyMs {
        fn load(&self, key: &[u8]) -> crate::mapstore::Result<Option<Vec<u8>>> {
            Ok(self.0.get(key).cloned())
        }
    }
    impl crate::mapstore::MapStore for DummyMs {
        fn store(&self, _k: &[u8], _v: &[u8]) -> crate::mapstore::Result<()> {
            Ok(())
        }
        fn delete(&self, _k: &[u8]) -> crate::mapstore::Result<()> {
            Ok(())
        }
    }

    let mut backing = HashMap::new();
    backing.insert(b"big".to_vec(), vec![7u8; 256]);
    let sr = Store::with_shards_seed_and_limit(1, 0, Some(64), GlobalEvictionPolicy::Reject);
    sr.configure_map_store("m", Arc::new(DummyMs(backing)));
    assert_eq!(sr.get("m", b"big"), Some(vec![7u8; 256]));
    assert!(sr.memory_stats().bytes_used <= 64);
    assert_eq!(sr.memory_stats().oom_rejections_total, 1);
    assert!(sr.get_with("m", b"big", |v| v == Some(&vec![7u8; 256][..])));
    assert!(sr.memory_stats().bytes_used <= 64);
    assert_eq!(sr.memory_stats().oom_rejections_total, 2);
}
