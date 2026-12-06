package bonsai;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.collection.IList;
import com.hazelcast.collection.IQueue;
import com.hazelcast.collection.ISet;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastJsonValue;
import com.hazelcast.map.IMap;
import com.hazelcast.multimap.MultiMap;
import com.hazelcast.nio.serialization.genericrecord.GenericRecord;
import com.hazelcast.nio.serialization.genericrecord.GenericRecordBuilder;
import com.hazelcast.sql.SqlResult;
import com.hazelcast.sql.SqlRow;
import com.hazelcast.transaction.TransactionContext;
import com.hazelcast.transaction.TransactionalMap;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Behavioural conformance: the real Hazelcast Java client, pointed at a running
 * BonsaiGrid (default 127.0.0.1:5701), exercising IMap, SQL, collections,
 * transactions, TPC routing, and negative/auth paths.
 *
 * Prereq: JDK 17+ and a running `cargo run -p server`.
 * Optional overrides via system properties or environment variables:
 *   -Dbonsai.addr / BONSAI_ADDR           (default 127.0.0.1:5701)
 *   -Dbonsai.cluster / BONSAI_CLUSTER     (default dev)
 *   -Dbonsai.user / BONSAI_USER           (optional auth username)
 *   -Dbonsai.pass / BONSAI_PASS           (optional auth password)
 *   -Dbonsai.auth.enabled / BONSAI_AUTH_ENABLED (true to run credential rejection checks)
 */
class ImapConformanceTest {

    private static String propOrEnv(String prop, String env, String def) {
        String v = System.getProperty(prop);
        if (v != null && !v.isEmpty()) {
            return v;
        }
        v = System.getenv(env);
        if (v != null && !v.isEmpty()) {
            return v;
        }
        return def;
    }

    private static boolean isAuthEnabled() {
        return Boolean.parseBoolean(propOrEnv("bonsai.auth.enabled", "BONSAI_AUTH_ENABLED", "false"))
                || !propOrEnv("bonsai.user", "BONSAI_USER", "").isEmpty();
    }

    private static ClientConfig buildConfig(
            String clusterName,
            String user,
            String pass,
            boolean tpcEnabled,
            long connectTimeoutMs
    ) {
        ClientConfig cfg = new ClientConfig();
        cfg.setClusterName(clusterName);
        cfg.getNetworkConfig().addAddress(propOrEnv("bonsai.addr", "BONSAI_ADDR", "127.0.0.1:5701"));
        if (user != null && !user.isEmpty()) {
            cfg.getSecurityConfig().setUsernamePasswordIdentityConfig(user, pass != null ? pass : "");
        }
        if (tpcEnabled) {
            cfg.getTpcConfig().setEnabled(true);
        }
        if (connectTimeoutMs > 0) {
            cfg.getConnectionStrategyConfig()
                    .getConnectionRetryConfig()
                    .setClusterConnectTimeoutMillis(connectTimeoutMs);
        }
        return cfg;
    }

    private HazelcastInstance client() {
        return HazelcastClient.newHazelcastClient(buildConfig(
                propOrEnv("bonsai.cluster", "BONSAI_CLUSTER", "dev"),
                propOrEnv("bonsai.user", "BONSAI_USER", ""),
                propOrEnv("bonsai.pass", "BONSAI_PASS", ""),
                false,
                10_000
        ));
    }

    @Test
    void put_then_get_returns_value() {
        HazelcastInstance client = client();
        try {
            IMap<String, String> map = client.getMap("java_m");
            map.clear();
            assertNull(map.put("k", "v"));
            assertEquals("v", map.get("k"));
        } finally {
            client.shutdown();
        }
    }

    @Test
    void put_returns_previous_value() {
        HazelcastInstance client = client();
        try {
            IMap<String, String> map = client.getMap("java_m2");
            map.clear();
            assertNull(map.put("k", "v1"));
            assertEquals("v1", map.put("k", "v2"));
            assertEquals("v2", map.get("k"));
        } finally {
            client.shutdown();
        }
    }

    @Test
    void get_absent_key_is_null() {
        HazelcastInstance client = client();
        try {
            assertNull(client.getMap("java_m3").get("missing"));
        } finally {
            client.shutdown();
        }
    }

    /** TPC-enabled client: connects to the per-core TPC ports and routes each
     *  partition to its owning core. Validates the increment-3 TPC path. */
    @Test
    void tpc_put_then_get_returns_value() {
        HazelcastInstance client = HazelcastClient.newHazelcastClient(buildConfig(
                propOrEnv("bonsai.cluster", "BONSAI_CLUSTER", "dev"),
                propOrEnv("bonsai.user", "BONSAI_USER", ""),
                propOrEnv("bonsai.pass", "BONSAI_PASS", ""),
                true,
                10_000
        ));
        try {
            IMap<String, String> map = client.getMap("java_tpcmap");
            map.clear();
            for (int i = 0; i < 50; i++) {
                map.put("tk" + i, "tv" + i);
            }
            for (int i = 0; i < 50; i++) {
                assertEquals("tv" + i, map.get("tk" + i));
            }
        } finally {
            client.shutdown();
        }
    }

    @Test
    void map_set_writes_without_returning_previous() {
        HazelcastInstance client = client();
        try {
            IMap<String, String> map = client.getMap("java_set_map");
            map.clear();
            map.set("s1", "val1");
            assertEquals("val1", map.get("s1"));
            map.set("s1", "val2");
            assertEquals("val2", map.get("s1"));
        } finally {
            client.shutdown();
        }
    }

    @Test
    void put_if_absent_and_replace() {
        HazelcastInstance client = client();
        try {
            IMap<String, String> map = client.getMap("java_cas_map");
            map.clear();
            assertNull(map.putIfAbsent("k1", "first"));
            assertEquals("first", map.putIfAbsent("k1", "second"));
            assertEquals("first", map.get("k1"));

            assertNull(map.replace("missing", "x"));
            assertFalse(map.containsKey("missing"));

            assertEquals("first", map.replace("k1", "updated"));
            assertEquals("updated", map.get("k1"));
        } finally {
            client.shutdown();
        }
    }

    @Test
    void clear_put_all_get_all_size_contains_remove() {
        HazelcastInstance client = client();
        try {
            IMap<String, String> map = client.getMap("java_bulk_map");
            map.clear();
            assertTrue(map.isEmpty());
            assertEquals(0, map.size());

            Map<String, String> batch = new HashMap<>();
            batch.put("a", "1");
            batch.put("b", "2");
            batch.put("c", "3");
            map.putAll(batch);

            assertEquals(3, map.size());
            assertFalse(map.isEmpty());
            assertTrue(map.containsKey("a"));
            assertFalse(map.containsKey("z"));
            assertTrue(map.containsValue("2"));
            assertFalse(map.containsValue("999"));

            Map<String, String> got = map.getAll(Set.of("a", "c", "missing"));
            assertEquals(Map.of("a", "1", "c", "3"), got);

            assertEquals("2", map.remove("b"));
            assertFalse(map.containsKey("b"));
            assertEquals(2, map.size());

            map.delete("a");
            assertFalse(map.containsKey("a"));
            assertEquals(1, map.size());

            map.clear();
            assertTrue(map.isEmpty());
            assertEquals(0, map.size());
        } finally {
            client.shutdown();
        }
    }

    @Test
    void ttl_expiration_removes_entry() throws InterruptedException {
        HazelcastInstance client = client();
        try {
            IMap<String, String> map = client.getMap("java_ttl_map");
            map.clear();
            map.put("ephemeral", "short-lived", 120, TimeUnit.MILLISECONDS);
            assertEquals("short-lived", map.get("ephemeral"));

            map.set("ephemeral_set", "also-short", 120, TimeUnit.MILLISECONDS);
            assertEquals("also-short", map.get("ephemeral_set"));

            Thread.sleep(320);
            assertNull(map.get("ephemeral"));
            assertFalse(map.containsKey("ephemeral"));
            assertNull(map.get("ephemeral_set"));
        } finally {
            client.shutdown();
        }
    }

    @Test
    void per_key_locking_roundtrip() {
        HazelcastInstance client = client();
        try {
            IMap<String, String> map = client.getMap("java_lock_map");
            map.clear();
            map.put("lk", "v");
            assertFalse(map.isLocked("lk"));
            map.lock("lk");
            assertTrue(map.isLocked("lk"));
            assertTrue(map.tryLock("lk"));
            map.unlock("lk");
            map.unlock("lk");
            assertFalse(map.isLocked("lk"));
        } finally {
            client.shutdown();
        }
    }

    @Test
    void sql_create_mapping_insert_select_or_distinct_and_aggregates() {
        HazelcastInstance client = client();
        try {
            IMap<String, Object> people = client.getMap("java_sql_people");
            people.clear();
            IMap<String, Object> empty = client.getMap("java_sql_empty");
            empty.clear();

            client.getSql().execute(
                    "CREATE MAPPING java_sql_people (id VARCHAR, name VARCHAR, age INT) "
                            + "TYPE IMap OPTIONS ('keyFormat'='varchar', 'valueFormat'='json-flat')"
            ).close();
            client.getSql().execute(
                    "INSERT INTO java_sql_people VALUES "
                            + "('1', 'alice', 30), ('2', 'bob', 40), ('3', 'alice', 50)"
            ).close();

            List<String> matchedNames = new ArrayList<>();
            try (SqlResult res = client.getSql().execute(
                    "SELECT name, age FROM java_sql_people WHERE age >= 40 OR name = 'alice' ORDER BY age"
            )) {
                for (SqlRow row : res) {
                    matchedNames.add(row.getObject("name") + ":" + row.getObject("age"));
                }
            }
            assertEquals(List.of("alice:30", "bob:40", "alice:50"), matchedNames);

            Set<String> distinctNames = new HashSet<>();
            try (SqlResult res = client.getSql().execute(
                    "SELECT DISTINCT name FROM java_sql_people"
            )) {
                for (SqlRow row : res) {
                    distinctNames.add(row.getObject("name"));
                }
            }
            assertEquals(Set.of("alice", "bob"), distinctNames);

            try (SqlResult res = client.getSql().execute(
                    "SELECT COUNT(*), COUNT(age), SUM(age), MIN(age), MAX(age) FROM java_sql_people"
            )) {
                List<SqlRow> rows = new ArrayList<>();
                res.forEach(rows::add);
                assertEquals(1, rows.size());
                SqlRow agg = rows.get(0);
                assertEquals("3", agg.getObject(0));
                assertEquals("3", agg.getObject(1));
                assertEquals("120", agg.getObject(2));
                assertEquals("30", agg.getObject(3));
                assertEquals("50", agg.getObject(4));
            }

            try (SqlResult res = client.getSql().execute("SELECT COUNT(*) FROM java_sql_empty")) {
                List<SqlRow> rows = new ArrayList<>();
                res.forEach(rows::add);
                assertEquals(1, rows.size());
                assertEquals("0", rows.get(0).getObject(0));
            }
        } finally {
            client.shutdown();
        }
    }

    @Test
    void sql_over_hazelcast_json_value_and_invalid_sql_rejected() {
        HazelcastInstance client = client();
        try {
            IMap<String, HazelcastJsonValue> map = client.getMap("java_json_map");
            map.clear();
            map.put("e1", new HazelcastJsonValue("{\"dept\":\"eng\",\"level\":3}"));
            map.put("e2", new HazelcastJsonValue("{\"dept\":\"sales\",\"level\":2}"));

            List<String> eng = new ArrayList<>();
            try (SqlResult res = client.getSql().execute(
                    "SELECT dept, level FROM java_json_map WHERE dept = 'eng'"
            )) {
                for (SqlRow row : res) {
                    eng.add(row.getObject("dept") + ":" + row.getObject("level"));
                }
            }
            assertEquals(List.of("eng:3"), eng);

            assertThrows(Exception.class, () -> {
                try (SqlResult ignored = client.getSql().execute("SELECT FROM")) {
                    ignored.iterator().hasNext();
                }
            });
        } finally {
            client.shutdown();
        }
    }

    @Test
    void sql_compact_where_or_order_and_aggregates() {
        HazelcastInstance client = client();
        try {
            IMap<String, GenericRecord> people = client.getMap("java_compact_people");
            people.clear();
            people.put("1", GenericRecordBuilder.compact("java_person")
                    .setString("name", "alice").setInt32("age", 30).build());
            people.put("2", GenericRecordBuilder.compact("java_person")
                    .setString("name", "bob").setInt32("age", 40).build());
            people.put("3", GenericRecordBuilder.compact("java_person")
                    .setString("name", "alice").setInt32("age", 50).build());

            List<String> matched = new ArrayList<>();
            try (SqlResult res = client.getSql().execute(
                    "SELECT name, age FROM java_compact_people WHERE age >= 40 OR name = 'alice' ORDER BY age"
            )) {
                for (SqlRow row : res) {
                    matched.add(row.getObject("name") + ":" + row.getObject("age"));
                }
            }
            assertEquals(List.of("alice:30", "bob:40", "alice:50"), matched);

            Set<String> distinctNames = new HashSet<>();
            try (SqlResult res = client.getSql().execute(
                    "SELECT DISTINCT name FROM java_compact_people"
            )) {
                for (SqlRow row : res) {
                    distinctNames.add(row.getObject("name"));
                }
            }
            assertEquals(Set.of("alice", "bob"), distinctNames);

            try (SqlResult res = client.getSql().execute(
                    "SELECT COUNT(*), COUNT(age), SUM(age), MIN(age), MAX(age) FROM java_compact_people"
            )) {
                List<SqlRow> rows = new ArrayList<>();
                res.forEach(rows::add);
                assertEquals(1, rows.size());
                SqlRow agg = rows.get(0);
                assertEquals("3", agg.getObject(0));
                assertEquals("3", agg.getObject(1));
                assertEquals("120", agg.getObject(2));
                assertEquals("30", agg.getObject(3));
                assertEquals("50", agg.getObject(4));
            }
        } finally {
            client.shutdown();
        }
    }

    @Test
    void collections_queue_set_list_multimap() {
        HazelcastInstance client = client();
        try {
            // IQueue
            IQueue<String> queue = client.getQueue("java_q");
            queue.clear();
            assertTrue(queue.isEmpty());
            assertTrue(queue.offer("q1"));
            assertTrue(queue.offer("q2"));
            assertTrue(queue.offer("q3"));
            assertEquals(3, queue.size());
            assertEquals("q1", queue.peek());
            assertTrue(queue.contains("q2"));
            assertEquals("q1", queue.poll());
            assertEquals("q2", queue.poll());
            assertTrue(queue.remove("q3"));
            assertTrue(queue.isEmpty());
            assertNull(queue.poll());

            // ISet
            ISet<String> set = client.getSet("java_s");
            set.clear();
            assertTrue(set.add("s1"));
            assertFalse(set.add("s1"));
            assertTrue(set.add("s2"));
            assertEquals(2, set.size());
            assertTrue(set.contains("s1"));
            assertTrue(set.remove("s1"));
            assertEquals(1, set.size());
            set.clear();
            assertEquals(0, set.size());

            // IList
            IList<String> list = client.getList("java_l");
            list.clear();
            assertTrue(list.isEmpty());
            assertTrue(list.add("l0"));
            assertTrue(list.add("l1"));
            assertEquals(2, list.size());
            assertEquals("l0", list.get(0));
            assertEquals("l1", list.get(1));
            assertTrue(list.contains("l1"));
            assertTrue(list.remove("l0"));
            assertEquals(1, list.size());
            list.clear();
            assertTrue(list.isEmpty());

            // MultiMap
            MultiMap<String, String> mm = client.getMultiMap("java_mm");
            mm.remove("k");
            assertTrue(mm.put("k", "v1"));
            assertTrue(mm.put("k", "v2"));
            assertFalse(mm.put("k", "v1"));
            Collection<String> vals = mm.get("k");
            assertEquals(Set.of("v1", "v2"), new HashSet<>(vals));
            assertEquals(2, mm.valueCount("k"));
            assertTrue(mm.size() >= 2);
            mm.remove("k");
            assertEquals(0, mm.valueCount("k"));
        } finally {
            client.shutdown();
        }
    }

    @Test
    void transactions_commit_persists_and_rollback_discards() {
        HazelcastInstance client = client();
        try {
            IMap<String, String> map = client.getMap("java_txn_map");
            map.clear();

            TransactionContext txCommit = client.newTransactionContext();
            txCommit.beginTransaction();
            TransactionalMap<String, String> tm1 = txCommit.getMap("java_txn_map");
            tm1.put("committed_k", "committed_v");
            txCommit.commitTransaction();
            assertEquals("committed_v", map.get("committed_k"));

            TransactionContext txRollback = client.newTransactionContext();
            txRollback.beginTransaction();
            TransactionalMap<String, String> tm2 = txRollback.getMap("java_txn_map");
            tm2.put("rolled_back_k", "rolled_back_v");
            txRollback.rollbackTransaction();
            assertNull(map.get("rolled_back_k"));
        } finally {
            client.shutdown();
        }
    }

    @Test
    void wrong_cluster_name_is_rejected() {
        assertThrows(Exception.class, () -> {
            HazelcastInstance c = HazelcastClient.newHazelcastClient(buildConfig(
                    "wrong-cluster-name",
                    propOrEnv("bonsai.user", "BONSAI_USER", ""),
                    propOrEnv("bonsai.pass", "BONSAI_PASS", ""),
                    false,
                    1500
            ));
            c.shutdown();
        });
    }

    @Test
    void auth_rejects_bad_credentials_and_accepts_valid_when_enabled() {
        Assumptions.assumeTrue(
                isAuthEnabled(),
                "Set -Dbonsai.auth.enabled=true (and bonsai.user/bonsai.pass) when testing against an auth-enabled server"
        );
        String cluster = propOrEnv("bonsai.cluster", "BONSAI_CLUSTER", "dev");
        String user = propOrEnv("bonsai.user", "BONSAI_USER", "");
        String pass = propOrEnv("bonsai.pass", "BONSAI_PASS", "");

        assertThrows(Exception.class, () -> {
            HazelcastInstance bad = HazelcastClient.newHazelcastClient(
                    buildConfig(cluster, user, pass + "-invalid", false, 1500)
            );
            bad.shutdown();
        });

        HazelcastInstance ok = HazelcastClient.newHazelcastClient(
                buildConfig(cluster, user, pass, false, 5000)
        );
        try {
            IMap<String, String> map = ok.getMap("java_auth_map");
            map.put("ak", "av");
            assertEquals("av", map.get("ak"));
        } finally {
            ok.shutdown();
        }
    }
}
