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
    http_health_with_state(path, cluster_size, false)
}

/// Hazelcast REST health endpoints with explicit draining state (`draining = true`
/// during graceful shutdown). Returns `(status, content-type, body)`.
pub fn http_health_with_state(
    path: &str,
    cluster_size: usize,
    draining: bool,
) -> (u16, &'static str, String) {
    let text = "text/plain";
    let node_state = if draining {
        "SHUTTING_DOWN"
    } else if cluster_size > 0 {
        "ACTIVE"
    } else {
        "PASSIVE"
    };
    let cluster_state = if cluster_size > 0 { "ACTIVE" } else { "FROZEN" };
    let cluster_safe = !draining && cluster_size > 0;
    let safe_str = if cluster_safe { "TRUE" } else { "FALSE" };
    match path {
        "/hazelcast/health/node-state" => (200, text, node_state.into()),
        "/hazelcast/health/cluster-state" => (200, text, cluster_state.into()),
        "/hazelcast/health/cluster-safe" => (200, text, safe_str.into()),
        "/hazelcast/health/migration-queue-size" => (200, text, "0".into()),
        "/hazelcast/health/cluster-size" => (200, text, cluster_size.to_string()),
        "/hazelcast/health/ready" => {
            if !draining && cluster_size > 0 {
                (200, text, String::new())
            } else {
                (503, text, "NOT READY".into())
            }
        }
        "/hazelcast/health" | "/hazelcast/health/" => {
            let status = if draining { 503 } else { 200 };
            (
                status,
                "application/json",
                format!(
                    "{{\"nodeState\":\"{node_state}\",\"clusterState\":\"{cluster_state}\",\"clusterSafe\":{cluster_safe},\"migrationQueueSize\":0,\"clusterSize\":{cluster_size}}}"
                ),
            )
        }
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
            let my_uuid = cfg.resolved_self_uuid();
            let cfg_self = cfg
                .members
                .iter()
                .find(|m| m.uuid == my_uuid)
                .or_else(|| cfg.members.get(cfg.self_index))
                .or_else(|| cfg.members.first());
            let me = cluster.members.iter().find(|m| m.uuid == my_uuid);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_health_with_state_reports_draining_and_preserves_active() {
        assert_eq!(
            http_health_with_state("/hazelcast/health/ready", 3, false),
            (200, "text/plain", String::new())
        );
        assert_eq!(
            http_health_with_state("/hazelcast/health/ready", 3, true),
            (503, "text/plain", "NOT READY".to_string())
        );
        assert_eq!(
            http_health_with_state("/hazelcast/health/node-state", 3, true),
            (200, "text/plain", "SHUTTING_DOWN".to_string())
        );
        assert_eq!(
            http_health_with_state("/hazelcast/health/cluster-safe", 3, true),
            (200, "text/plain", "FALSE".to_string())
        );
        let (status, ctype, body) = http_health_with_state("/hazelcast/health", 3, true);
        assert_eq!(status, 503);
        assert_eq!(ctype, "application/json");
        assert!(body.contains("\"nodeState\":\"SHUTTING_DOWN\""));
        assert!(body.contains("\"clusterSafe\":false"));
        assert!(body.contains("\"clusterSize\":3"));

        let (ok_status, ok_ctype, ok_body) = http_health("/hazelcast/health", 2);
        assert_eq!(ok_status, 200);
        assert_eq!(ok_ctype, "application/json");
        assert!(ok_body.contains("\"nodeState\":\"ACTIVE\""));
        assert!(ok_body.contains("\"clusterSafe\":true"));
    }
}
