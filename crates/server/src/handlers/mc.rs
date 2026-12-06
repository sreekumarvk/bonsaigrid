use crate::handlers::Cfg;
use crate::membership::Cluster;
use codecs::mc;
use protocol::frame::Frame;
use security::optable::OP_MC_GET_TIMED_MEMBER_STATE;
use std::collections::BTreeMap;
use store::Store;

/// Hazelcast REST health endpoints (served on the main port via protocol
/// detection). Returns `(status, content-type, body)`.
pub fn http_health(path: &str, cluster_size: usize) -> (u16, &'static str, String) {
    let text = "text/plain";
    let node_state = if cluster_size > 0 {
        "ACTIVE"
    } else {
        "PASSIVE"
    };
    let cluster_state = if cluster_size > 0 { "ACTIVE" } else { "FROZEN" };
    let cluster_safe = cluster_size > 0;
    let safe_str = if cluster_safe { "TRUE" } else { "FALSE" };
    match path {
        "/hazelcast/health/node-state" => (200, text, node_state.into()),
        "/hazelcast/health/cluster-state" => (200, text, cluster_state.into()),
        "/hazelcast/health/cluster-safe" => (200, text, safe_str.into()),
        "/hazelcast/health/migration-queue-size" => (200, text, "0".into()),
        "/hazelcast/health/cluster-size" => (200, text, cluster_size.to_string()),
        "/hazelcast/health/ready" => {
            if cluster_size > 0 {
                (200, text, String::new())
            } else {
                (503, text, "NOT READY".into())
            }
        }
        "/hazelcast/health" | "/hazelcast/health/" => (
            200,
            "application/json",
            format!(
                "{{\"nodeState\":\"{node_state}\",\"clusterState\":\"{cluster_state}\",\"clusterSafe\":{cluster_safe},\"migrationQueueSize\":0,\"clusterSize\":{cluster_size}}}"
            ),
        ),
        _ => (404, text, "Not Found".into()),
    }
}

fn json_escape(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    o.push('"');
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push('"');
    o
}

pub(super) fn handle_mc(
    msg_type: i32,
    cfg: &Cfg,
    cluster: &Cluster,
    store: &Store,
) -> Option<Vec<Vec<Frame>>> {
    match msg_type {
        OP_MC_GET_TIMED_MEMBER_STATE => {
            let cfg_self = cfg
                .members
                .get(cfg.self_index)
                .or_else(|| cfg.members.first());
            let my_uuid = cfg_self.map(|m| m.uuid).unwrap_or((1, 1));
            let me = cluster
                .members
                .iter()
                .find(|m| m.uuid == my_uuid)
                .or_else(|| cluster.members.first());
            let (host, port) = match me {
                Some(m) => (m.host.as_str(), m.client_port),
                None => match cfg_self {
                    Some(m) => (m.host.as_str(), m.port),
                    None => ("127.0.0.1", 5701),
                },
            };
            let is_master = cluster.members.first().is_some_and(|m| m.uuid == my_uuid);
            let cluster_state = if cluster.has_quorum() {
                "ACTIVE"
            } else {
                "NO_QUORUM"
            };
            let mut map_counts: BTreeMap<String, usize> = BTreeMap::new();
            for (map_name, _, _, _, _) in store.all_entries_with_ttl() {
                if !map_name.starts_with('\u{1}') {
                    *map_counts.entry(map_name).or_insert(0) += 1;
                }
            }
            let mut map_stats = String::from("{");
            for (idx, (name, count)) in map_counts.iter().enumerate() {
                if idx > 0 {
                    map_stats.push(',');
                }
                map_stats.push_str(&json_escape(name));
                map_stats.push_str(&format!(":{{\"ownedEntryCount\":{count}}}"));
            }
            map_stats.push('}');
            let addr_json = json_escape(&format!("{host}:{port}"));
            let json = format!(
                "{{\"memberState\":{{\"address\":{addr_json},\"uuid\":\"{:016x}{:016x}\",\"mapStats\":{map_stats},\"clients\":[]}},\"clusterState\":\"{cluster_state}\",\"clusterSize\":{},\"master\":{is_master}}}",
                my_uuid.0,
                my_uuid.1,
                cluster.live_count(),
            );
            Some(vec![mc::encode_get_timed_member_state_response(&json)])
        }
        _ => None,
    }
}
