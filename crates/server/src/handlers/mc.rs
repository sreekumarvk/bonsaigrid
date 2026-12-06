use crate::config::{McDiagnosticsConfig as CfgDiag, McEventRecord};
use crate::handlers::{
    error_response, invalid_arg_response, ReplicationCtx, CLUSTER_ID, SERVER_VERSION, VERSION,
};
use codecs::mc;
use protocol::frame::Frame;
use security::optable::*;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use store::{EvictionPolicy, MapConfig};

static MC_PROC_SEQ: AtomicI64 = AtomicI64::new(1);

fn next_op_uuid() -> (i64, i64) {
    let seq = MC_PROC_SEQ.fetch_add(1, Ordering::Relaxed);
    (0x4d43_0000_0000_0001, seq)
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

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

fn is_sensitive_prop_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    [
        "SECRET", "TOKEN", "PASS", "KEY", "CRED", "AUTH", "PWD", "PRIVATE", "CERT",
    ]
    .iter()
    .any(|needle| upper.contains(needle))
}

fn collect_safe_system_properties(
    cfg: &crate::handlers::Cfg,
    store: &store::Store,
) -> Vec<(String, String)> {
    let my_uuid = cfg.resolved_self_uuid();
    let mem = store.memory_stats();
    let mut props = vec![
        ("os.name".to_string(), std::env::consts::OS.to_string()),
        ("os.arch".to_string(), std::env::consts::ARCH.to_string()),
        ("bonsaigrid.version".to_string(), SERVER_VERSION.to_string()),
        (
            "bonsaigrid.cluster.name".to_string(),
            cfg.cluster_name.clone(),
        ),
        (
            "bonsaigrid.member.uuid".to_string(),
            format!("{:016x}{:016x}", my_uuid.0, my_uuid.1),
        ),
        (
            "bonsaigrid.eviction_policy".to_string(),
            cfg.eviction_policy.as_str().to_string(),
        ),
        (
            "bonsaigrid.max_memory".to_string(),
            cfg.max_memory
                .map_or_else(|| "unlimited".to_string(), |v| v.to_string()),
        ),
        (
            "bonsaigrid.store.bytes_used".to_string(),
            mem.bytes_used.to_string(),
        ),
    ];

    let mut env_keys: Vec<(String, String)> = std::env::vars()
        .filter(|(k, _)| k.starts_with("BONSAI_"))
        .map(|(k, v)| {
            if is_sensitive_prop_key(&k) {
                (k, "[REDACTED]".to_string())
            } else {
                (k, v)
            }
        })
        .collect();
    env_keys.sort_by(|a, b| a.0.cmp(&b.0));
    props.extend(env_keys);
    props
}

pub(super) fn handle_mc(
    msg_type: i32,
    req: &[Frame],
    rctx: ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let cfg = rctx.cfg();
    let cluster = rctx.cluster();
    let store = rctx.store();
    let broker = rctx.broker();

    match msg_type {
        OP_MC_READ_METRICS => {
            let Some((_uuid, from_sequence)) = mc::decode_read_metrics_request(req) else {
                return Some(invalid_arg_response("Invalid MCReadMetrics request"));
            };
            let mem = store.memory_stats();
            let conns = cfg
                .metrics
                .as_ref()
                .map(|m| m.connections_snapshot())
                .unwrap_or_default();
            let reqs = cfg.metrics.as_ref().map(|m| m.requests()).unwrap_or(0);
            let blob = format!(
                "{{\"requests\":{reqs},\"bytesUsed\":{},\"bytesLimit\":{},\"entries\":{},\"maps\":{},\"evictions\":{},\"oomRejections\":{},\"hits\":{},\"misses\":{},\"connectionsActive\":{}}}",
                mem.bytes_used,
                mem.bytes_limit,
                mem.entries_total,
                mem.maps_total,
                mem.evictions_total,
                mem.oom_rejections_total,
                mem.hits_total,
                mem.misses_total,
                conns.active
            );
            let next_seq = from_sequence.max(0).saturating_add(1);
            Some(vec![mc::encode_read_metrics_response(
                &[(now_unix_ms(), blob.into_bytes())],
                next_seq,
            )])
        }
        OP_MC_CHANGE_CLUSTER_STATE => {
            let Some(new_state) = mc::decode_change_cluster_state_request(req) else {
                return Some(invalid_arg_response("Invalid MCChangeClusterState request"));
            };
            let Ok(state_u8) = u8::try_from(new_state) else {
                return Some(invalid_arg_response("Cluster state out of range"));
            };
            if cfg.mc_state.set_cluster_state(state_u8).is_err() {
                return Some(invalid_arg_response(
                    "Invalid cluster state (expected 0..=3)",
                ));
            }
            cfg.mc_state.push_event(McEventRecord {
                timestamp: now_unix_ms(),
                event_type: 1,
                data_json: format!(
                    "{{\"clusterState\":\"{}\"}}",
                    cfg.mc_state.cluster_state_name()
                ),
            });
            Some(vec![mc::encode_change_cluster_state_response()])
        }
        OP_MC_GET_MAP_CONFIG => {
            let Some(map_name) = mc::decode_get_map_config_request(req) else {
                return Some(invalid_arg_response("Invalid MCGetMapConfig request"));
            };
            let mcfg = store.get_config(&map_name);
            let eviction_policy = match mcfg.eviction_policy {
                EvictionPolicy::None => 0,
                EvictionPolicy::Lru => 1,
                EvictionPolicy::Lfu => 2,
                EvictionPolicy::Random => 3,
            };
            let resp = mc::McMapConfigResponse {
                in_memory_format: 0,
                backup_count: cluster.backups.min(i32::MAX as usize) as i32,
                async_backup_count: 0,
                time_to_live_seconds: 0,
                max_idle_seconds: (mcfg.max_idle_ms / 1000).min(i32::MAX as u64) as i32,
                max_size: mcfg.max_size.min(i32::MAX as usize) as i32,
                max_size_policy: 0,
                read_backup_data: false,
                eviction_policy,
                merge_policy: "com.hazelcast.spi.merge.PutIfAbsentMergePolicy".to_string(),
                global_indexes: None,
                wan_replication_ref: None,
            };
            Some(vec![mc::encode_get_map_config_response(&resp)])
        }
        OP_MC_UPDATE_MAP_CONFIG => {
            let Some(r) = mc::decode_update_map_config_request(req) else {
                return Some(invalid_arg_response("Invalid MCUpdateMapConfig request"));
            };
            let eviction_policy = match r.eviction_policy {
                1 => EvictionPolicy::Lru,
                2 => EvictionPolicy::Lfu,
                3 => EvictionPolicy::Random,
                _ => EvictionPolicy::None,
            };
            store.set_config(
                &r.map_name,
                MapConfig {
                    max_size: r.max_size.max(0) as usize,
                    eviction_policy,
                    max_idle_ms: (r.max_idle_seconds.max(0) as u64).saturating_mul(1000),
                },
            );
            cfg.mc_state.push_event(McEventRecord {
                timestamp: now_unix_ms(),
                event_type: 2,
                data_json: format!("{{\"mapConfigUpdated\":{}}}", json_escape(&r.map_name)),
            });
            Some(vec![mc::encode_update_map_config_response()])
        }
        OP_MC_GET_MEMBER_CONFIG => {
            if mc::decode_get_member_config_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCGetMemberConfig request"));
            }
            let my_uuid = cfg.resolved_self_uuid();
            let summary = format!(
                "{{\"clusterName\":{},\"memberUuid\":\"{:016x}{:016x}\",\"selfIndex\":{},\"backups\":{},\"quorum\":{},\"maxMemory\":{},\"evictionPolicy\":{},\"version\":{}}}",
                json_escape(&cfg.cluster_name),
                my_uuid.0,
                my_uuid.1,
                cfg.self_index,
                cluster.backups,
                cluster.quorum,
                cfg.max_memory
                    .map_or_else(|| "null".to_string(), |v| v.to_string()),
                json_escape(cfg.eviction_policy.as_str()),
                json_escape(SERVER_VERSION),
            );
            Some(vec![mc::encode_get_member_config_response(&summary)])
        }
        OP_MC_RUN_GC => {
            if mc::decode_run_gc_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCRunGc request"));
            }
            Some(vec![mc::encode_run_gc_response()])
        }
        OP_MC_GET_THREAD_DUMP => {
            let Some(dump_deadlocks) = mc::decode_get_thread_dump_request(req) else {
                return Some(invalid_arg_response("Invalid MCGetThreadDump request"));
            };
            let my_uuid = cfg.resolved_self_uuid();
            let mem = store.memory_stats();
            let conns = cfg
                .metrics
                .as_ref()
                .map(|m| m.connections_snapshot())
                .unwrap_or_default();
            let dump = format!(
                "BonsaiGrid Thread/Reactor Dump (pid={}, dumpDeadlocks={dump_deadlocks})\n\
                 member={:016x}{:016x} cluster={} state={} live={}/{} quorum={}\n\
                 store: bytes_used={} bytes_limit={} entries={} maps={}\n\
                 connections: active={} accepted={} closed={}\n",
                std::process::id(),
                my_uuid.0,
                my_uuid.1,
                cfg.cluster_name,
                cfg.mc_state.cluster_state_name(),
                cluster.live_count(),
                cluster.len(),
                cluster.has_quorum(),
                mem.bytes_used,
                mem.bytes_limit,
                mem.entries_total,
                mem.maps_total,
                conns.active,
                conns.accepted_total,
                conns.closed_total,
            );
            Some(vec![mc::encode_get_thread_dump_response(&dump)])
        }
        OP_MC_SHUTDOWN_MEMBER => {
            if mc::decode_shutdown_member_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCShutdownMember request"));
            }
            if let Some(h) = &cfg.shutdown_handle {
                h.trigger();
            }
            if let Some(f) = &cfg.shutdown_flag {
                f.set_draining();
            }
            broker.wake_reactors();
            Some(vec![mc::encode_shutdown_member_response()])
        }
        OP_MC_PROMOTE_LITE_MEMBER => {
            if mc::decode_promote_lite_member_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCPromoteLiteMember request"));
            }
            Some(vec![mc::encode_promote_lite_member_response()])
        }
        OP_MC_GET_SYSTEM_PROPERTIES => {
            if mc::decode_get_system_properties_request(req).is_none() {
                return Some(invalid_arg_response(
                    "Invalid MCGetSystemProperties request",
                ));
            }
            let props = collect_safe_system_properties(cfg, store);
            Some(vec![mc::encode_get_system_properties_response(&props)])
        }
        OP_MC_GET_TIMED_MEMBER_STATE => {
            if mc::decode_get_timed_member_state_request(req).is_none() {
                return Some(invalid_arg_response(
                    "Invalid MCGetTimedMemberState request",
                ));
            }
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
            let cluster_state = if !cluster.has_quorum() {
                "NO_QUORUM"
            } else {
                cfg.mc_state.cluster_state_name()
            };
            let map_counts = store.map_entry_counts();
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
        OP_MC_MATCH_MC_CONFIG => {
            let Some(etag) = mc::decode_match_mc_config_request(req) else {
                return Some(invalid_arg_response("Invalid MCMatchMCConfig request"));
            };
            Some(vec![mc::encode_match_mc_config_response(
                cfg.mc_state.matches_mc_config(&etag),
            )])
        }
        OP_MC_APPLY_MC_CONFIG => {
            let Some(r) = mc::decode_apply_mc_config_request(req) else {
                return Some(invalid_arg_response("Invalid MCApplyMCConfig request"));
            };
            let entries: Vec<String> = r
                .client_bw_list_entries
                .into_iter()
                .map(|e| format!("{}:{}", e.entry_type, e.value))
                .collect();
            cfg.mc_state
                .apply_mc_config(r.e_tag, r.client_bw_list_mode, entries);
            Some(vec![mc::encode_apply_mc_config_response()])
        }
        OP_MC_GET_CLUSTER_METADATA => {
            if mc::decode_get_cluster_metadata_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCGetClusterMetadata request"));
            }
            let resp = mc::McClusterMetadataResponse {
                current_state: cfg.mc_state.cluster_state(),
                member_version: SERVER_VERSION.to_string(),
                jet_version: Some(SERVER_VERSION.to_string()),
                cluster_time: now_unix_ms(),
                cluster_id: Some(CLUSTER_ID),
            };
            Some(vec![mc::encode_get_cluster_metadata_response(&resp)])
        }
        OP_MC_SHUTDOWN_CLUSTER => {
            if mc::decode_shutdown_cluster_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCShutdownCluster request"));
            }
            if let Some(h) = &cfg.shutdown_handle {
                h.trigger();
            }
            if let Some(f) = &cfg.shutdown_flag {
                f.set_draining();
            }
            broker.wake_reactors();
            Some(vec![mc::encode_shutdown_cluster_response()])
        }
        OP_MC_CHANGE_CLUSTER_VERSION => {
            let Some((major, _minor)) = mc::decode_change_cluster_version_request(req) else {
                return Some(invalid_arg_response(
                    "Invalid MCChangeClusterVersion request",
                ));
            };
            if major != VERSION.0 {
                return Some(invalid_arg_response("Unsupported cluster major version"));
            }
            Some(vec![mc::encode_change_cluster_version_response()])
        }
        OP_MC_RUN_SCRIPT => {
            if mc::decode_run_script_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCRunScript request"));
            }
            Some(vec![error_response(
                61,
                "java.lang.UnsupportedOperationException",
                "Script execution is not supported on non-JVM BonsaiGrid",
            )])
        }
        OP_MC_RUN_CONSOLE_COMMAND => {
            if mc::decode_run_console_command_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCRunConsoleCommand request"));
            }
            Some(vec![error_response(
                61,
                "java.lang.UnsupportedOperationException",
                "Console command execution is not supported on non-JVM BonsaiGrid",
            )])
        }
        OP_MC_CHANGE_WAN_REPLICATION_STATE => {
            let Some((wan_name, publisher_id, new_state)) =
                mc::decode_change_wan_replication_state_request(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid MCChangeWanReplicationState request",
                ));
            };
            if new_state > 2 {
                return Some(invalid_arg_response(
                    "Invalid WAN replication state (expected 0=REPLICATING, 1=PAUSED, 2=STOPPED)",
                ));
            }
            if let Some(ctrl) = &cfg.wan_control {
                let target_opt = (!publisher_id.trim().is_empty() && publisher_id != "*")
                    .then_some(publisher_id.as_str());
                let res = if new_state == 0 {
                    ctrl.resume_target(target_opt)
                } else {
                    ctrl.pause_target(target_opt)
                };
                if let Err(e) = res {
                    return Some(invalid_arg_response(&e));
                }
                cfg.mc_state.push_event(McEventRecord {
                    timestamp: now_unix_ms(),
                    event_type: 19,
                    data_json: format!(
                        "{{\"wanName\":{},\"publisherId\":{},\"newState\":{new_state}}}",
                        json_escape(&wan_name),
                        json_escape(&publisher_id)
                    ),
                });
            }
            Some(vec![mc::encode_change_wan_replication_state_response()])
        }
        OP_MC_CLEAR_WAN_QUEUES => {
            let Some((wan_name, publisher_id)) = mc::decode_clear_wan_queues_request(req) else {
                return Some(invalid_arg_response("Invalid MCClearWanQueues request"));
            };
            if let Some(ctrl) = &cfg.wan_control {
                if let Err(e) = ctrl.clear_queues() {
                    return Some(invalid_arg_response(&e));
                }
                cfg.mc_state.push_event(McEventRecord {
                    timestamp: now_unix_ms(),
                    event_type: 20,
                    data_json: format!(
                        "{{\"wanName\":{},\"publisherId\":{},\"cleared\":true}}",
                        json_escape(&wan_name),
                        json_escape(&publisher_id)
                    ),
                });
            }
            Some(vec![mc::encode_clear_wan_queues_response()])
        }
        OP_MC_ADD_WAN_BATCH_PUBLISHER_CONFIG => {
            let Some(r) = mc::decode_add_wan_batch_publisher_config_request(req) else {
                return Some(invalid_arg_response(
                    "Invalid MCAddWanBatchPublisherConfig request",
                ));
            };
            if let Some(ctrl) = &cfg.wan_control {
                let mut added = Vec::new();
                let mut ignored = Vec::new();
                for ep in r
                    .endpoints
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if ctrl.add_target(ep.to_string(), false).is_ok() {
                        added.push(ep.to_string());
                    } else {
                        ignored.push(ep.to_string());
                    }
                }
                if added.is_empty() && ignored.is_empty() {
                    ignored.push(r.target_cluster);
                }
                return Some(vec![mc::encode_add_wan_batch_publisher_config_response(
                    &added, &ignored,
                )]);
            }
            Some(vec![mc::encode_add_wan_batch_publisher_config_response(
                &[],
                &[r.target_cluster],
            )])
        }
        OP_MC_WAN_SYNC_MAP => {
            let Some((wan_name, publisher_id, _sync_type, map_name)) =
                mc::decode_wan_sync_map_request(req)
            else {
                return Some(invalid_arg_response("Invalid MCWanSyncMap request"));
            };
            if let Some(ctrl) = &cfg.wan_control {
                let target_opt = (!publisher_id.trim().is_empty() && publisher_id != "*")
                    .then_some(publisher_id.as_str());
                let map_opt = map_name.as_deref().filter(|m| !m.trim().is_empty());
                let mc_state = std::sync::Arc::clone(&cfg.mc_state);
                let wan_name_cb = wan_name.clone();
                let publisher_id_cb = publisher_id.clone();
                let map_name_cb = map_opt.map(str::to_string);
                if let Err(e) = ctrl.schedule_sync(target_opt, map_opt, move |res| {
                    let data_json = match res {
                        Ok(synced) => format!(
                            "{{\"wanName\":{},\"publisherId\":{},\"map\":{},\"syncedRecords\":{synced}}}",
                            json_escape(&wan_name_cb),
                            json_escape(&publisher_id_cb),
                            map_name_cb
                                .as_deref()
                                .map_or_else(|| "null".to_string(), json_escape),
                        ),
                        Err(err) => format!(
                            "{{\"wanName\":{},\"publisherId\":{},\"map\":{},\"error\":{}}}",
                            json_escape(&wan_name_cb),
                            json_escape(&publisher_id_cb),
                            map_name_cb
                                .as_deref()
                                .map_or_else(|| "null".to_string(), json_escape),
                            json_escape(&err),
                        ),
                    };
                    mc_state.push_event(McEventRecord {
                        timestamp: now_unix_ms(),
                        event_type: 22,
                        data_json,
                    });
                }) {
                    return Some(invalid_arg_response(&e));
                }
            }
            Some(vec![mc::encode_wan_sync_map_response(Some(next_op_uuid()))])
        }
        OP_MC_CHECK_WAN_CONSISTENCY => {
            let Some((wan_name, publisher_id, map_name)) =
                mc::decode_check_wan_consistency_request(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid MCCheckWanConsistency request",
                ));
            };
            let uuid = next_op_uuid();
            let queued = cfg
                .wan_control
                .as_ref()
                .map(|c| c.status().queued_records)
                .unwrap_or(0);
            cfg.mc_state.push_event(McEventRecord {
                timestamp: now_unix_ms(),
                event_type: 23,
                data_json: format!(
                    "{{\"wanName\":{},\"publisherId\":{},\"map\":{},\"queuedRecords\":{},\"consistent\":{}}}",
                    json_escape(&wan_name),
                    json_escape(&publisher_id),
                    json_escape(&map_name),
                    queued,
                    queued == 0
                ),
            });
            Some(vec![mc::encode_check_wan_consistency_response(Some(uuid))])
        }
        OP_MC_POLL_MC_EVENTS => {
            if mc::decode_poll_mc_events_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCPollMCEvents request"));
            }
            let events: Vec<mc::McEvent> = cfg
                .mc_state
                .poll_events()
                .into_iter()
                .map(|ev| mc::McEvent {
                    timestamp: ev.timestamp,
                    event_type: ev.event_type,
                    data_json: ev.data_json,
                })
                .collect();
            Some(vec![mc::encode_poll_mc_events_response(&events)])
        }
        OP_MC_GET_CP_MEMBERS => {
            if mc::decode_get_cp_members_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCGetCPMembers request"));
            }
            let pairs: Vec<mc::CpMemberUuidPair> = cluster
                .members
                .iter()
                .enumerate()
                .filter(|(i, _)| cluster.alive.get(*i).copied().unwrap_or(false))
                .map(|(_, m)| (Some(m.uuid), Some(m.uuid)))
                .collect();
            Some(vec![mc::encode_get_cp_members_response(&pairs)])
        }
        OP_MC_PROMOTE_TO_CP_MEMBER => {
            if mc::decode_promote_to_cp_member_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCPromoteToCPMember request"));
            }
            Some(vec![mc::encode_promote_to_cp_member_response()])
        }
        OP_MC_REMOVE_CP_MEMBER => {
            if mc::decode_remove_cp_member_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCRemoveCPMember request"));
            }
            Some(vec![mc::encode_remove_cp_member_response()])
        }
        OP_MC_RESET_CP_SUBSYSTEM => {
            if mc::decode_reset_cp_subsystem_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCResetCPSubsystem request"));
            }
            Some(vec![mc::encode_reset_cp_subsystem_response()])
        }
        OP_MC_TRIGGER_PARTIAL_START => {
            if mc::decode_trigger_partial_start_request(req).is_none() {
                return Some(invalid_arg_response(
                    "Invalid MCTriggerPartialStart request",
                ));
            }
            Some(vec![mc::encode_trigger_partial_start_response(false)])
        }
        OP_MC_TRIGGER_FORCE_START => {
            if mc::decode_trigger_force_start_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCTriggerForceStart request"));
            }
            Some(vec![mc::encode_trigger_force_start_response(false)])
        }
        OP_MC_TRIGGER_HOT_RESTART_BACKUP => {
            if mc::decode_trigger_hot_restart_backup_request(req).is_none() {
                return Some(invalid_arg_response(
                    "Invalid MCTriggerHotRestartBackup request",
                ));
            }
            Some(vec![mc::encode_trigger_hot_restart_backup_response()])
        }
        OP_MC_INTERRUPT_HOT_RESTART_BACKUP => {
            if mc::decode_interrupt_hot_restart_backup_request(req).is_none() {
                return Some(invalid_arg_response(
                    "Invalid MCInterruptHotRestartBackup request",
                ));
            }
            Some(vec![mc::encode_interrupt_hot_restart_backup_response()])
        }
        OP_MC_RESET_QUEUE_AGE_STATISTICS => {
            if mc::decode_reset_queue_age_statistics_request(req).is_none() {
                return Some(invalid_arg_response(
                    "Invalid MCResetQueueAgeStatistics request",
                ));
            }
            Some(vec![mc::encode_reset_queue_age_statistics_response()])
        }
        OP_MC_RELOAD_CONFIG => {
            if mc::decode_reload_config_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCReloadConfig request"));
            }
            Some(vec![mc::encode_reload_config_response(
                Some(next_op_uuid()),
            )])
        }
        OP_MC_UPDATE_CONFIG => {
            if mc::decode_update_config_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCUpdateConfig request"));
            }
            Some(vec![mc::encode_update_config_response(
                Some(next_op_uuid()),
            )])
        }
        OP_MC_FORCE_CLOSE_CP_SESSION => {
            if mc::decode_force_close_cp_session_request(req).is_none() {
                return Some(invalid_arg_response(
                    "Invalid MCForceCloseCPSession request",
                ));
            }
            Some(vec![mc::encode_force_close_cp_session_response(false)])
        }
        OP_MC_DEMOTE_DATA_MEMBER => {
            if mc::decode_demote_data_member_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCDemoteDataMember request"));
            }
            Some(vec![mc::encode_demote_data_member_response()])
        }
        OP_MC_OP38_GET_STRING => {
            if mc::decode_op38_get_cluster_name_request(req).is_none() {
                return Some(invalid_arg_response("Invalid MCOp38GetClusterName request"));
            }
            Some(vec![mc::encode_op38_get_cluster_name_response(
                &cfg.cluster_name,
            )])
        }
        OP_MC_UPDATE_DIAGNOSTICS_CONFIG => {
            let Some(d) = mc::decode_update_diagnostics_config_request(req) else {
                return Some(invalid_arg_response(
                    "Invalid MCUpdateDiagnosticsConfig request",
                ));
            };
            cfg.mc_state.update_diagnostics_config(CfgDiag {
                enabled: d.enabled,
                include_epoch_time: d.include_epoch_time,
                max_rolled_file_size_in_mb: d.max_rolled_file_size_mb,
                max_rolled_file_count: d.max_rolled_file_count,
                auto_off_duration_in_minutes: d.auto_off_duration_minutes,
                output_type: d.output_type,
                file_name_prefix: d.file_name_prefix.unwrap_or_default(),
                directory: d.log_directory.unwrap_or_default(),
                properties: d.properties,
            });
            Some(vec![mc::encode_update_diagnostics_config_response()])
        }
        OP_MC_GET_DIAGNOSTICS_CONFIG => {
            if mc::decode_get_diagnostics_config_request(req).is_none() {
                return Some(invalid_arg_response(
                    "Invalid MCGetDiagnosticsConfig request",
                ));
            }
            let d = cfg.mc_state.diagnostics_config();
            let resp = mc::McDiagnosticsConfigResponse {
                config: mc::McDiagnosticsConfig {
                    enabled: d.enabled,
                    include_epoch_time: d.include_epoch_time,
                    max_rolled_file_size_mb: d.max_rolled_file_size_in_mb,
                    max_rolled_file_count: d.max_rolled_file_count,
                    auto_off_duration_minutes: d.auto_off_duration_in_minutes,
                    file_name_prefix: (!d.file_name_prefix.is_empty())
                        .then_some(d.file_name_prefix),
                    output_type: d.output_type,
                    log_directory: (!d.directory.is_empty()).then_some(d.directory),
                    properties: d.properties,
                },
                is_configured: true,
            };
            Some(vec![mc::encode_get_diagnostics_config_response(&resp)])
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::EventBroker;
    use crate::executor::ExecutorService;
    use crate::handlers::{Cfg, DispatchCtx};
    use crate::membership::{Cluster, MemberInfo};
    use crate::metrics::Metrics;
    use crate::shutdown::{ShutdownFlag, ShutdownHandle};
    use crate::txn::TransactionService;
    use protocol::message::msg_type;
    use serialization::schema::SchemaService;
    use std::sync::Arc;
    use store::Store;

    fn test_cluster() -> Cluster {
        Cluster::new(
            vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
            1,
            1,
        )
    }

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

    #[test]
    fn mc_handlers_cover_all_40_ops_and_security_boundaries() {
        let shutdown_flag = ShutdownFlag::new();
        let shutdown_handle = ShutdownHandle::new().unwrap();
        let metrics = Arc::new(Metrics::new());
        let cfg = Cfg {
            cluster_name: "prod-cluster".into(),
            password: Some("super-secret-pw".into()),
            admin_token: Some("secret-admin-tok".into()),
            metrics: Some(metrics),
            shutdown_flag: Some(shutdown_flag.clone()),
            shutdown_handle: Some(shutdown_handle.clone()),
            ..Cfg::single()
        };
        let store = Store::new();
        store.put("orders", b"k1".to_vec(), b"v1".to_vec());
        let broker = EventBroker::new((1, 1));
        let schemas = SchemaService::new();
        let cluster = test_cluster();
        let executor = ExecutorService::new();
        let txn_service = TransactionService::new();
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
        let rctx = ReplicationCtx {
            ctx: &ctx,
            conn_id: 1,
            corr: 42,
            wal_before: None,
        };

        // 1. MCReadMetrics
        let r = handle_mc(
            OP_MC_READ_METRICS,
            &mc::encode_read_metrics_request(None, 0),
            rctx,
        )
        .unwrap();
        let (elems, next_seq) = mc::decode_read_metrics_response(&r[0]).unwrap();
        assert_eq!(elems.len(), 1);
        assert_eq!(next_seq, 1);

        // 2 + 11 + 14. MCChangeClusterState -> MCGetTimedMemberState + MCGetClusterMetadata
        handle_mc(
            OP_MC_CHANGE_CLUSTER_STATE,
            &mc::encode_change_cluster_state_request(2),
            rctx,
        )
        .unwrap();
        let tms = handle_mc(
            OP_MC_GET_TIMED_MEMBER_STATE,
            &mc::encode_get_timed_member_state_request(),
            rctx,
        )
        .unwrap();
        let tms_json = mc::decode_get_timed_member_state_response(&tms[0]).unwrap();
        assert!(tms_json.contains("\"clusterState\":\"FROZEN\""));
        assert!(tms_json.contains("\"orders\":{\"ownedEntryCount\":1}"));

        let meta = handle_mc(
            OP_MC_GET_CLUSTER_METADATA,
            &mc::encode_get_cluster_metadata_request(),
            rctx,
        )
        .unwrap();
        let meta_dec = mc::decode_get_cluster_metadata_response(&meta[0]).unwrap();
        assert_eq!(meta_dec.current_state, 2);
        assert_eq!(meta_dec.cluster_id, Some(CLUSTER_ID));

        // 3 + 4. MCUpdateMapConfig -> MCGetMapConfig
        handle_mc(
            OP_MC_UPDATE_MAP_CONFIG,
            &mc::encode_update_map_config_request(&mc::McUpdateMapConfigRequest {
                map_name: "orders".into(),
                time_to_live_seconds: 0,
                max_idle_seconds: 120,
                eviction_policy: 1,
                read_backup_data: false,
                max_size: 500,
                max_size_policy: 0,
                wan_replication_ref: None,
            }),
            rctx,
        )
        .unwrap();
        let gmc = handle_mc(
            OP_MC_GET_MAP_CONFIG,
            &mc::encode_get_map_config_request("orders"),
            rctx,
        )
        .unwrap();
        let gmc_dec = mc::decode_get_map_config_response(&gmc[0]).unwrap();
        assert_eq!(gmc_dec.max_size, 500);
        assert_eq!(gmc_dec.eviction_policy, 1);
        assert_eq!(gmc_dec.max_idle_seconds, 120);

        // 5, 6, 7, 9, 10
        let mc_cfg = handle_mc(
            OP_MC_GET_MEMBER_CONFIG,
            &mc::encode_get_member_config_request(),
            rctx,
        )
        .unwrap();
        assert!(mc::decode_get_member_config_response(&mc_cfg[0])
            .unwrap()
            .contains("prod-cluster"));
        assert_eq!(
            msg_type(&handle_mc(OP_MC_RUN_GC, &mc::encode_run_gc_request(), rctx).unwrap()[0]),
            mc::MC_RUN_GC_RESP
        );
        let td = handle_mc(
            OP_MC_GET_THREAD_DUMP,
            &mc::encode_get_thread_dump_request(true),
            rctx,
        )
        .unwrap();
        assert!(mc::decode_get_thread_dump_response(&td[0])
            .unwrap()
            .contains("prod-cluster"));
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_PROMOTE_LITE_MEMBER,
                    &mc::encode_promote_lite_member_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_PROMOTE_LITE_MEMBER_RESP
        );
        let props = handle_mc(
            OP_MC_GET_SYSTEM_PROPERTIES,
            &mc::encode_get_system_properties_request(),
            rctx,
        )
        .unwrap();
        let props_kv = mc::decode_get_system_properties_response(&props[0]).unwrap();
        assert!(!props_kv.iter().any(|(_, v)| v.contains("super-secret-pw")));
        assert!(!props_kv.iter().any(|(_, v)| v.contains("secret-admin-tok")));
        assert!(is_sensitive_prop_key("BONSAI_ADMIN_TOKEN"));
        assert!(!is_sensitive_prop_key("BONSAI_CLUSTER_NAME"));

        // 12 + 13. MCApplyMCConfig -> MCMatchMCConfig
        handle_mc(
            OP_MC_APPLY_MC_CONFIG,
            &mc::encode_apply_mc_config_request(&mc::McApplyMcConfigRequest {
                e_tag: "etag-v1".into(),
                client_bw_list_mode: 1,
                client_bw_list_entries: vec![],
            }),
            rctx,
        )
        .unwrap();
        let matched = handle_mc(
            OP_MC_MATCH_MC_CONFIG,
            &mc::encode_match_mc_config_request("etag-v1"),
            rctx,
        )
        .unwrap();
        assert_eq!(mc::decode_match_mc_config_response(&matched[0]), Some(true));
        let not_matched = handle_mc(
            OP_MC_MATCH_MC_CONFIG,
            &mc::encode_match_mc_config_request("etag-other"),
            rctx,
        )
        .unwrap();
        assert_eq!(
            mc::decode_match_mc_config_response(&not_matched[0]),
            Some(false)
        );

        // 17 + 18. MCRunScript & MCRunConsoleCommand -> UNSUPPORTED_OPERATION (61)
        let rs = handle_mc(
            OP_MC_RUN_SCRIPT,
            &mc::encode_run_script_request("js", "1+1"),
            rctx,
        )
        .unwrap();
        assert_eq!(msg_type(&rs[0]), 0);
        assert_eq!(
            protocol::fixed::try_read_i32_le(&rs[0][3].content, 0),
            Some(61)
        );
        let rc = handle_mc(
            OP_MC_RUN_CONSOLE_COMMAND,
            &mc::encode_run_console_command_request(None, "help"),
            rctx,
        )
        .unwrap();
        assert_eq!(msg_type(&rc[0]), 0);
        assert_eq!(
            protocol::fixed::try_read_i32_le(&rc[0][3].content, 0),
            Some(61)
        );

        // 24. MCPollMCEvents
        let evs = handle_mc(
            OP_MC_POLL_MC_EVENTS,
            &mc::encode_poll_mc_events_request(),
            rctx,
        )
        .unwrap();
        assert!(mc::decode_poll_mc_events_response(&evs[0]).unwrap().len() >= 2);

        // 38. MCOp38GetClusterName
        let cname = handle_mc(
            OP_MC_OP38_GET_STRING,
            &mc::encode_op38_get_cluster_name_request(),
            rctx,
        )
        .unwrap();
        assert_eq!(
            mc::decode_op38_get_cluster_name_response(&cname[0]).as_deref(),
            Some("prod-cluster")
        );

        // 39 + 40. MCUpdateDiagnosticsConfig -> MCGetDiagnosticsConfig
        let dcfg = mc::McDiagnosticsConfig {
            enabled: true,
            include_epoch_time: false,
            max_rolled_file_size_mb: 12.5,
            max_rolled_file_count: 4,
            auto_off_duration_minutes: 30,
            file_name_prefix: Some("diag".into()),
            output_type: "FILE".into(),
            log_directory: Some("/tmp".into()),
            properties: vec![("k".into(), "v".into())],
        };
        handle_mc(
            OP_MC_UPDATE_DIAGNOSTICS_CONFIG,
            &mc::encode_update_diagnostics_config_request(&dcfg),
            rctx,
        )
        .unwrap();
        let gd = handle_mc(
            OP_MC_GET_DIAGNOSTICS_CONFIG,
            &mc::encode_get_diagnostics_config_request(),
            rctx,
        )
        .unwrap();
        let gd_dec = mc::decode_get_diagnostics_config_response(&gd[0]).unwrap();
        assert!(gd_dec.is_configured);
        assert_eq!(gd_dec.config, dcfg);

        // Remaining ops 16, 19..23, 25..37
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_CHANGE_CLUSTER_VERSION,
                    &mc::encode_change_cluster_version_request(VERSION.0, VERSION.1),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_CHANGE_CLUSTER_VERSION_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_CHANGE_WAN_REPLICATION_STATE,
                    &mc::encode_change_wan_replication_state_request("w", "p", 1),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_CHANGE_WAN_REPLICATION_STATE_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_CLEAR_WAN_QUEUES,
                    &mc::encode_clear_wan_queues_request("w", "p"),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_CLEAR_WAN_QUEUES_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_ADD_WAN_BATCH_PUBLISHER_CONFIG,
                    &mc::encode_add_wan_batch_publisher_config_request(
                        &mc::McAddWanBatchPublisherConfigRequest {
                            name: "w".into(),
                            target_cluster: "c2".into(),
                            publisher_id: None,
                            endpoints: "127.0.0.1:7801".into(),
                            queue_capacity: 100,
                            batch_size: 10,
                            batch_max_delay_millis: 50,
                            response_timeout_millis: 1000,
                            ack_type: 0,
                            queue_full_behavior: 0,
                            consistency_check_strategy: None,
                        }
                    ),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_ADD_WAN_BATCH_PUBLISHER_CONFIG_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_WAN_SYNC_MAP,
                    &mc::encode_wan_sync_map_request("w", "p", 0, None),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_WAN_SYNC_MAP_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_CHECK_WAN_CONSISTENCY,
                    &mc::encode_check_wan_consistency_request("w", "p", "m"),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_CHECK_WAN_CONSISTENCY_RESP
        );
        let cp_m = handle_mc(
            OP_MC_GET_CP_MEMBERS,
            &mc::encode_get_cp_members_request(),
            rctx,
        )
        .unwrap();
        assert_eq!(
            mc::decode_get_cp_members_response(&cp_m[0]).unwrap().len(),
            1
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_PROMOTE_TO_CP_MEMBER,
                    &mc::encode_promote_to_cp_member_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_PROMOTE_TO_CP_MEMBER_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_REMOVE_CP_MEMBER,
                    &mc::encode_remove_cp_member_request(Some((1, 1))),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_REMOVE_CP_MEMBER_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_RESET_CP_SUBSYSTEM,
                    &mc::encode_reset_cp_subsystem_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_RESET_CP_SUBSYSTEM_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_TRIGGER_PARTIAL_START,
                    &mc::encode_trigger_partial_start_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_TRIGGER_PARTIAL_START_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_TRIGGER_FORCE_START,
                    &mc::encode_trigger_force_start_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_TRIGGER_FORCE_START_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_TRIGGER_HOT_RESTART_BACKUP,
                    &mc::encode_trigger_hot_restart_backup_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_TRIGGER_HOT_RESTART_BACKUP_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_INTERRUPT_HOT_RESTART_BACKUP,
                    &mc::encode_interrupt_hot_restart_backup_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_INTERRUPT_HOT_RESTART_BACKUP_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_RESET_QUEUE_AGE_STATISTICS,
                    &mc::encode_reset_queue_age_statistics_request("q"),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_RESET_QUEUE_AGE_STATISTICS_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_RELOAD_CONFIG,
                    &mc::encode_reload_config_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_RELOAD_CONFIG_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_UPDATE_CONFIG,
                    &mc::encode_update_config_request("{}"),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_UPDATE_CONFIG_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_FORCE_CLOSE_CP_SESSION,
                    &mc::encode_force_close_cp_session_request("default", 1),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_FORCE_CLOSE_CP_SESSION_RESP
        );
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_DEMOTE_DATA_MEMBER,
                    &mc::encode_demote_data_member_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_DEMOTE_DATA_MEMBER_RESP
        );

        // 8 + 15. ShutdownMember & ShutdownCluster trigger ShutdownHandle & ShutdownFlag
        assert!(!shutdown_handle.is_triggered());
        assert!(!shutdown_flag.is_draining());
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_SHUTDOWN_MEMBER,
                    &mc::encode_shutdown_member_request(),
                    rctx
                )
                .unwrap()[0]
            ),
            mc::MC_SHUTDOWN_MEMBER_RESP
        );
        assert!(shutdown_handle.is_triggered());
        assert!(shutdown_flag.is_draining());

        let sf2 = ShutdownFlag::new();
        let sh2 = ShutdownHandle::new().unwrap();
        let cfg2 = Cfg {
            shutdown_flag: Some(sf2.clone()),
            shutdown_handle: Some(sh2.clone()),
            ..cfg.clone()
        };
        let ctx2 = DispatchCtx { cfg: &cfg2, ..ctx };
        let rctx2 = ReplicationCtx { ctx: &ctx2, ..rctx };
        assert_eq!(
            msg_type(
                &handle_mc(
                    OP_MC_SHUTDOWN_CLUSTER,
                    &mc::encode_shutdown_cluster_request(),
                    rctx2
                )
                .unwrap()[0]
            ),
            mc::MC_SHUTDOWN_CLUSTER_RESP
        );
        assert!(sh2.is_triggered());
        assert!(sf2.is_draining());
    }
}
