//! Built-in zero-external-dependency web status dashboard (`/ui`),
//! JSON status API (`/ui/api/status`), and RBAC-gated read-only SQL endpoint (`/ui/api/sql`).

use crate::handlers::{Cfg, PARTITION_COUNT, SERVER_VERSION};
use crate::logging::write_json_str;
use crate::membership::Cluster;
use crate::metrics::Metrics;
use persistence::Durability;
use query::sql::Statement;
use security::optable::{check_sql_access, SqlOpKind};
use security::{Action, Principal, ResourceType};
use serialization::schema::SchemaService;
use std::fmt::Write as _;
use std::sync::Arc;
use store::Store;

/// Borrowed server state needed by `/ui` handlers.
pub struct UiContext<'a> {
    pub cfg: &'a Cfg,
    pub cluster: &'a Cluster,
    pub store: &'a Store,
    pub schemas: &'a SchemaService,
    pub metrics: &'a Metrics,
    pub draining: bool,
    pub cp_enabled: bool,
    pub wan_enabled: bool,
    pub uptime_seconds: u64,
    pub member_port: u16,
}

/// Returns `true` if `path` (ignoring query string) belongs to the `/ui` router.
pub fn is_ui_path(path: &str) -> bool {
    let clean = strip_query(path);
    clean == "/ui" || clean == "/ui/" || clean.starts_with("/ui/")
}

fn strip_query(path: &str) -> &str {
    path.split('?').next().unwrap_or(path)
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let bytes = input.trim().as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    fn val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.chunks_exact(4).enumerate() {
        let is_last = (idx + 1) * 4 == bytes.len();
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return None;
            }
            out.push((a << 2) | (b >> 4));
        } else if chunk[3] == b'=' {
            if !is_last {
                return None;
            }
            let c = val(chunk[2])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        } else {
            let c = val(chunk[2])?;
            let d = val(chunk[3])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
            out.push((c << 6) | d);
        }
    }
    Some(out)
}

/// Authenticate an HTTP request against `Cfg`'s `SecurityContext`, legacy
/// `username`/`password`, or `admin_token`. Never bypasses auth when enabled.
fn authenticate_ui(
    cfg: &Cfg,
    auth_header: Option<&str>,
) -> Result<Arc<Principal>, (u16, &'static str)> {
    let admin_token = cfg
        .admin_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if !cfg.requires_auth() && admin_token.is_none() {
        return Ok(cfg.security.anonymous());
    }
    let Some(hdr) = auth_header else {
        return Err((401, "Unauthorized"));
    };

    if let Some(b64) = hdr
        .strip_prefix("Basic ")
        .or_else(|| hdr.strip_prefix("basic "))
    {
        let raw = decode_base64(b64).ok_or((401, "Unauthorized"))?;
        let text = std::str::from_utf8(&raw).map_err(|_| (401, "Unauthorized"))?;
        let (user, pass) = text.split_once(':').ok_or((401, "Unauthorized"))?;
        if cfg.security.requires_auth() {
            return cfg
                .security
                .authenticate(Some(user), Some(pass))
                .ok_or((401, "Unauthorized"));
        }
        if let Some(expected_user) = &cfg.username {
            let expected_pass = cfg.password.as_deref().unwrap_or("");
            let user_ok = !expected_user.is_empty()
                && !user.is_empty()
                && ct_eq(user.as_bytes(), expected_user.as_bytes());
            let pass_ok = !expected_pass.is_empty()
                && !pass.is_empty()
                && ct_eq(pass.as_bytes(), expected_pass.as_bytes());
            if user_ok && pass_ok {
                return Ok(Arc::new(Principal {
                    name: expected_user.clone(),
                    grants: Vec::new(),
                    is_admin: true,
                }));
            }
        }
        return Err((401, "Unauthorized"));
    }

    if let Some(tok) = hdr
        .strip_prefix("Bearer ")
        .or_else(|| hdr.strip_prefix("bearer "))
    {
        let tok = tok.trim();
        if let Some(expected) = admin_token {
            if !tok.is_empty() && ct_eq(tok.as_bytes(), expected.as_bytes()) {
                return Ok(Arc::new(Principal::anonymous_full()));
            }
        }
        return Err((401, "Unauthorized"));
    }

    Err((401, "Unauthorized"))
}

fn json_error(msg: &str) -> String {
    let mut out = String::with_capacity(msg.len() + 16);
    out.push_str("{\"error\":");
    write_json_str(&mut out, msg);
    out.push('}');
    out
}

fn fmt_uuid(uuid: (i64, i64)) -> String {
    format!("{:016x}{:016x}", uuid.0, uuid.1)
}

/// Dispatch all `/ui*` HTTP requests with strict `SecurityContext` auth & RBAC.
pub fn handle_ui(
    method: &str,
    path: &str,
    auth_header: Option<&str>,
    body: &[u8],
    ctx: &UiContext<'_>,
) -> (u16, &'static str, String) {
    let clean = strip_query(path);
    match clean {
        "/ui" | "/ui/" => {
            if method != "GET" {
                return (405, "text/plain", "Method Not Allowed".into());
            }
            let principal = match authenticate_ui(ctx.cfg, auth_header) {
                Ok(p) => p,
                Err((status, msg)) => return (status, "text/plain", msg.into()),
            };
            if !(principal.is_admin || principal.authorize(ResourceType::Cluster, "", Action::Read))
            {
                return (403, "text/plain", "Forbidden".into());
            }
            (200, "text/html; charset=utf-8", UI_HTML.to_string())
        }
        "/ui/api/status" => {
            if method != "GET" {
                return (405, "application/json", json_error("Method Not Allowed"));
            }
            let principal = match authenticate_ui(ctx.cfg, auth_header) {
                Ok(p) => p,
                Err((status, msg)) => return (status, "application/json", json_error(msg)),
            };
            if !(principal.is_admin || principal.authorize(ResourceType::Cluster, "", Action::Read))
            {
                return (403, "application/json", json_error("Forbidden"));
            }
            (200, "application/json", build_status_json(ctx))
        }
        "/ui/api/sql" => {
            if method != "POST" {
                return (405, "application/json", json_error("Method Not Allowed"));
            }
            let principal = match authenticate_ui(ctx.cfg, auth_header) {
                Ok(p) => p,
                Err((status, msg)) => return (status, "application/json", json_error(msg)),
            };
            handle_ui_sql(&principal, body, ctx)
        }
        _ => (404, "text/plain", "Not Found".into()),
    }
}

fn build_status_json(ctx: &UiContext<'_>) -> String {
    let my_uuid = ctx.cfg.resolved_self_uuid();
    let cfg_self = ctx
        .cfg
        .members
        .iter()
        .find(|m| m.uuid == my_uuid)
        .or_else(|| ctx.cfg.members.get(ctx.cfg.self_index))
        .or_else(|| ctx.cfg.members.first());
    let me = ctx.cluster.members.iter().find(|m| m.uuid == my_uuid);
    let (host, client_port, member_port) = match me {
        Some(m) => (m.host.as_str(), m.client_port, m.member_port),
        None => match cfg_self {
            Some(m) => (m.host.as_str(), m.port, i32::from(ctx.member_port)),
            None => ("127.0.0.1", 5701, i32::from(ctx.member_port)),
        },
    };

    let master_idx = ctx.cluster.master();
    let self_idx_in_cluster = ctx.cluster.index_of_uuid(my_uuid);
    let is_self_master = self_idx_in_cluster.is_some() && self_idx_in_cluster == master_idx;
    let live_count = if ctx.draining {
        0
    } else {
        ctx.cluster.live_count()
    };
    let node_state = if ctx.draining {
        "SHUTTING_DOWN"
    } else if live_count > 0 {
        "ACTIVE"
    } else {
        "PASSIVE"
    };
    let cluster_state = ctx.cfg.mc_state.cluster_state_name();

    let mut owned = vec![0usize; ctx.cluster.len()];
    if !owned.is_empty() {
        for p in 0..PARTITION_COUNT {
            let owner = ctx.cluster.owner(p);
            if owner < owned.len() {
                owned[owner] += 1;
            }
        }
    }

    let mem = ctx.store.memory_stats();
    let map_counts = ctx.store.map_entry_counts();
    let conns = ctx.metrics.connections_snapshot();
    let persist = ctx.metrics.persistence_snapshot();
    let cp = ctx.metrics.cp_snapshot();
    let wan = ctx.metrics.wan_snapshot();

    let persist_mode = match persist.mode {
        Durability::None => "none",
        Durability::Async => "async",
        Durability::Sync => "sync",
    };

    let mut out = String::with_capacity(2048);
    out.push_str("{\"node\":{\"uuid\":");
    write_json_str(&mut out, &fmt_uuid(my_uuid));
    let _ = write!(out, ",\"memberIndex\":{},\"host\":", ctx.cfg.self_index);
    write_json_str(&mut out, host);
    let _ = write!(
        out,
        ",\"clientPort\":{client_port},\"memberPort\":{member_port},\"state\":",
    );
    write_json_str(&mut out, node_state);
    let _ = write!(
        out,
        ",\"draining\":{},\"master\":{},\"version\":",
        ctx.draining, is_self_master
    );
    write_json_str(&mut out, SERVER_VERSION);
    let _ = write!(out, ",\"uptimeSeconds\":{}}}", ctx.uptime_seconds);

    out.push_str(",\"cluster\":{\"name\":");
    write_json_str(&mut out, &ctx.cfg.cluster_name);
    out.push_str(",\"state\":");
    write_json_str(&mut out, cluster_state);
    let _ = write!(
        out,
        ",\"liveCount\":{},\"totalCount\":{},\"quorum\":{},\"hasQuorum\":{},\"backups\":{},\"members\":[",
        ctx.cluster.live_count(),
        ctx.cluster.len(),
        ctx.cluster.quorum,
        ctx.cluster.has_quorum(),
        ctx.cluster.backups,
    );
    for (idx, m) in ctx.cluster.members.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let alive = ctx.cluster.alive.get(idx).copied().unwrap_or(false);
        let is_master = master_idx == Some(idx);
        let parts = owned.get(idx).copied().unwrap_or(0);
        out.push_str("{\"uuid\":");
        write_json_str(&mut out, &fmt_uuid(m.uuid));
        out.push_str(",\"host\":");
        write_json_str(&mut out, &m.host);
        let _ = write!(
            out,
            ",\"clientPort\":{},\"memberPort\":{},\"joinId\":{},\"alive\":{},\"master\":{},\"ownedPartitions\":{}}}",
            m.client_port, m.member_port, m.join_id, alive, is_master, parts
        );
    }
    out.push_str("]}");

    let _ = write!(
        out,
        ",\"memory\":{{\"bytesUsed\":{},\"bytesLimit\":{},\"evictionPolicy\":",
        mem.bytes_used, mem.bytes_limit
    );
    write_json_str(&mut out, ctx.cfg.eviction_policy.as_str());
    let _ = write!(
        out,
        ",\"entriesTotal\":{},\"mapsTotal\":{},\"evictionsTotal\":{},\"oomRejectionsTotal\":{},\"hitsTotal\":{},\"missesTotal\":{}}}",
        mem.entries_total,
        mem.maps_total,
        mem.evictions_total,
        mem.oom_rejections_total,
        mem.hits_total,
        mem.misses_total
    );

    out.push_str(",\"maps\":[");
    for (idx, (name, count)) in map_counts.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str("{\"name\":");
        write_json_str(&mut out, name);
        let _ = write!(out, ",\"entryCount\":{count}}}");
    }
    out.push(']');

    let _ = write!(out, ",\"cp\":{{\"enabled\":{},\"groups\":[", ctx.cp_enabled);
    for (idx, g) in cp.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str("{\"group\":");
        write_json_str(&mut out, &g.group);
        let _ = write!(out, ",\"term\":{},\"role\":", g.term);
        write_json_str(&mut out, g.role);
        let _ = write!(
            out,
            ",\"isLeader\":{},\"commitIndex\":{},\"lastApplied\":{}}}",
            g.is_leader, g.commit_index, g.last_applied
        );
    }
    out.push_str("]}");

    out.push_str(",\"persistence\":{\"mode\":");
    write_json_str(&mut out, persist_mode);
    let _ = write!(
        out,
        ",\"walRecordsWritten\":{},\"walRecordsDropped\":{},\"fsyncTotal\":{},\"snapshotsTotal\":{},\"snapshotErrorsTotal\":{}}}",
        persist.wal_records_written,
        persist.wal_records_dropped,
        persist.fsync_total,
        persist.snapshots_total,
        persist.snapshot_errors_total
    );

    let _ = write!(
        out,
        ",\"wan\":{{\"enabled\":{},\"queuedRecords\":{},\"queuedBytes\":{},\"shippedBatchesTotal\":{},\"errorsTotal\":{},\"bytesRaw\":{},\"bytesCompressed\":{},\"wan_bytes_raw\":{},\"wan_bytes_compressed\":{},\"targetAckLag\":[",
        ctx.wan_enabled,
        wan.queued_records,
        wan.queued_bytes,
        wan.shipped_batches_total,
        wan.errors_total,
        wan.bytes_raw,
        wan.bytes_compressed,
        wan.bytes_raw,
        wan.bytes_compressed
    );
    for (idx, (target, lag)) in wan.target_ack_lag.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str("{\"target\":");
        write_json_str(&mut out, target);
        let _ = write!(out, ",\"lag\":{lag}}}");
    }
    out.push_str("]}");

    let _ = write!(
        out,
        ",\"connections\":{{\"active\":{},\"acceptedTotal\":{},\"closedTotal\":{}}}}}",
        conns.active, conns.accepted_total, conns.closed_total
    );

    out
}

fn handle_ui_sql(
    principal: &Principal,
    body: &[u8],
    ctx: &UiContext<'_>,
) -> (u16, &'static str, String) {
    let sql = match extract_sql_payload(body) {
        Ok(s) => s,
        Err(msg) => {
            if !principal.is_admin {
                return (403, "application/json", json_error("Forbidden"));
            }
            return (400, "application/json", json_error(&msg));
        }
    };

    let parsed = query::sql::parse_result(&sql);
    if !principal.is_admin {
        let Ok(stmt) = &parsed else {
            return (403, "application/json", json_error("Forbidden"));
        };
        let (op, tables) = statement_rbac_target(stmt);
        if !check_sql_access(principal, op, &tables) {
            return (403, "application/json", json_error("Forbidden"));
        }
    }

    let stmt = match parsed {
        Ok(s) => s,
        Err(err) => return (400, "application/json", json_error(&err)),
    };

    let sel = match stmt {
        Statement::Select(s) => s,
        _ => {
            return (
                400,
                "application/json",
                json_error("UI SQL endpoint only supports read-only SELECT queries"),
            );
        }
    };
    if sel.continuous {
        return (
            400,
            "application/json",
            json_error("Continuous STREAM queries are not supported on /ui/api/sql"),
        );
    }

    let (cols, rows) = if let Some(join) = sel.join.as_ref() {
        if let Err(err_msg) = query::distributed::validate_join_select(&sel) {
            return (400, "application/json", json_error(&err_msg));
        }
        let mapping_meta = |map_name: &str| -> (String, bool) {
            match crate::catalog::get_mapping(map_name) {
                Some(m) => {
                    let kc = m
                        .columns
                        .first()
                        .map(|(n, _)| n.clone())
                        .unwrap_or_else(|| "__key".into());
                    let is_json = m.value_format() == "json-flat";
                    (kc, is_json)
                }
                None => ("__key".into(), false),
            }
        };
        let (left_key_col, left_is_json) = mapping_meta(&sel.map);
        let (right_key_col, right_is_json) = mapping_meta(&join.right);
        let left_rows: Vec<query::distributed::FieldRow> = ctx
            .store
            .entries(&sel.map)
            .into_iter()
            .map(|(k, v)| {
                query::distributed::entry_fields(
                    &k,
                    &v,
                    ctx.schemas,
                    Some(left_key_col.as_str()),
                    left_is_json,
                )
            })
            .collect();
        let right_rows: Vec<query::distributed::FieldRow> = ctx
            .store
            .entries(&join.right)
            .into_iter()
            .map(|(k, v)| {
                query::distributed::entry_fields(
                    &k,
                    &v,
                    ctx.schemas,
                    Some(right_key_col.as_str()),
                    right_is_json,
                )
            })
            .collect();
        let batch = query::distributed::execute_join_bucket(&sel, &left_rows, &right_rows);
        query::distributed::finalize_join_batches(&sel, vec![batch])
    } else {
        let mapping = crate::catalog::get_mapping(&sel.map);
        let star_cols: Vec<String> = mapping
            .as_ref()
            .map(|m| m.columns.iter().map(|(n, _)| n.clone()).collect())
            .unwrap_or_default();
        let key_col = mapping
            .as_ref()
            .and_then(|m| m.columns.first().map(|(n, _)| n.clone()));
        let is_json = mapping
            .as_ref()
            .map(|m| m.value_format() == "json-flat")
            .unwrap_or(false);
        let entries = select_entries(&sel, is_json, ctx.store, ctx.schemas);
        if is_json {
            query::sql::execute_with(
                &sel,
                &entries,
                ctx.schemas,
                &query::json::JsonExtractor,
                &star_cols,
                key_col.as_deref(),
            )
        } else {
            query::sql::execute_with(
                &sel,
                &entries,
                ctx.schemas,
                &query::json::AutoOrJsonExtractor,
                &star_cols,
                key_col.as_deref(),
            )
        }
    };

    (
        200,
        "application/json",
        format_sql_result_json(&cols, &rows),
    )
}

fn select_entries(
    sel: &query::sql::Select,
    is_json_mapping: bool,
    store: &Store,
    schemas: &SchemaService,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    if is_json_mapping {
        return store.entries(&sel.map);
    }
    let Some(filter) = &sel.filter else {
        return store.entries(&sel.map);
    };
    let all = store.entries(&sel.map);
    if all
        .iter()
        .any(|(_, v)| v.len() >= serialization::DATA_OFFSET && serialization::type_id(v) == -130)
    {
        all
    } else {
        store.query(&sel.map, filter, schemas)
    }
}

fn statement_rbac_target(stmt: &Statement) -> (SqlOpKind, Vec<String>) {
    match stmt {
        Statement::Select(sel) => {
            let mut tables = vec![sel.map.clone()];
            if let Some(j) = &sel.join {
                tables.push(j.right.clone());
            }
            (SqlOpKind::Select, tables)
        }
        Statement::Insert(ins) => (SqlOpKind::Insert, vec![ins.mapping.clone()]),
        Statement::CreateMapping(m) => (SqlOpKind::CreateMapping, vec![m.name.clone()]),
        Statement::CreateJob(job) => {
            let mut tables = vec![job.select.map.clone(), job.sink.clone()];
            if let Some(j) = &job.select.join {
                tables.push(j.right.clone());
            }
            (SqlOpKind::CreateJob, tables)
        }
        Statement::DropJob { .. } => (SqlOpKind::DropJob, Vec::new()),
    }
}

fn format_sql_result_json(columns: &[String], rows: &[Vec<Option<String>>]) -> String {
    let mut out = String::with_capacity(128 + rows.len() * 64);
    out.push_str("{\"columns\":[");
    for (i, c) in columns.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_json_str(&mut out, c);
    }
    out.push_str("],\"rows\":[");
    for (ri, row) in rows.iter().enumerate() {
        if ri > 0 {
            out.push(',');
        }
        out.push('[');
        for (ci, cell) in row.iter().enumerate() {
            if ci > 0 {
                out.push(',');
            }
            match cell {
                Some(v) => write_json_str(&mut out, v),
                None => out.push_str("null"),
            }
        }
        out.push(']');
    }
    out.push_str("]}");
    out
}

/// Extract SQL from either RFC 8259 JSON `{"sql": "..."}` or raw SQL text.
fn extract_sql_payload(body: &[u8]) -> Result<String, String> {
    let text = std::str::from_utf8(body).map_err(|_| "Request body must be valid UTF-8")?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("Empty SQL request body".into());
    }
    if trimmed.starts_with('{') {
        let sql = parse_json_sql_object(trimmed)?;
        if sql.trim().is_empty() {
            return Err("SQL string must not be empty".into());
        }
        Ok(sql)
    } else {
        Ok(trimmed.to_string())
    }
}

/// Minimal strict RFC 8259 JSON object parser extracting the `"sql"` string field.
fn parse_json_sql_object(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut pos = skip_json_ws(bytes, 0);
    if bytes.get(pos) != Some(&b'{') {
        return Err("Expected JSON object".into());
    }
    pos = skip_json_ws(bytes, pos + 1);
    if bytes.get(pos) == Some(&b'}') {
        return Err("Missing 'sql' field in JSON request".into());
    }

    let mut found_sql: Option<String> = None;
    loop {
        pos = skip_json_ws(bytes, pos);
        if bytes.get(pos) != Some(&b'"') {
            return Err("Expected JSON string key".into());
        }
        let (key, next_pos) = parse_json_string(bytes, pos)?;
        pos = skip_json_ws(bytes, next_pos);
        if bytes.get(pos) != Some(&b':') {
            return Err("Expected ':' after JSON key".into());
        }
        pos = skip_json_ws(bytes, pos + 1);
        if key == "sql" {
            if bytes.get(pos) != Some(&b'"') {
                return Err("'sql' field must be a JSON string".into());
            }
            let (val, next_pos) = parse_json_string(bytes, pos)?;
            found_sql = Some(val);
            pos = next_pos;
        } else {
            pos = skip_json_value(bytes, pos)?;
        }
        pos = skip_json_ws(bytes, pos);
        match bytes.get(pos) {
            Some(&b',') => pos += 1,
            Some(&b'}') => {
                pos = skip_json_ws(bytes, pos + 1);
                if pos != bytes.len() {
                    return Err("Trailing characters after JSON object".into());
                }
                break;
            }
            _ => return Err("Expected ',' or '}' in JSON object".into()),
        }
    }
    found_sql.ok_or_else(|| "Missing 'sql' field in JSON request".into())
}

fn skip_json_ws(bytes: &[u8], mut pos: usize) -> usize {
    while let Some(&b) = bytes.get(pos) {
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            pos += 1;
        } else {
            break;
        }
    }
    pos
}

fn parse_hex4(bytes: &[u8], pos: usize) -> Result<u16, String> {
    let slice = bytes
        .get(pos..pos + 4)
        .ok_or_else(|| "Truncated \\uXXXX escape in JSON string".to_string())?;
    let s = std::str::from_utf8(slice).map_err(|_| "Invalid \\uXXXX escape".to_string())?;
    u16::from_str_radix(s, 16).map_err(|_| "Invalid hex digit in \\uXXXX escape".to_string())
}

fn parse_json_string(bytes: &[u8], start: usize) -> Result<(String, usize), String> {
    if bytes.get(start) != Some(&b'"') {
        return Err("Expected JSON string".into());
    }
    let mut pos = start + 1;
    let mut out = String::new();
    while pos < bytes.len() {
        let b = bytes[pos];
        if b == b'"' {
            return Ok((out, pos + 1));
        }
        if b == b'\\' {
            pos += 1;
            let esc = *bytes
                .get(pos)
                .ok_or_else(|| "Unterminated JSON escape".to_string())?;
            pos += 1;
            match esc {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'/' => out.push('/'),
                b'b' => out.push('\x08'),
                b'f' => out.push('\x0c'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                b'u' => {
                    let u1 = parse_hex4(bytes, pos)?;
                    pos += 4;
                    if (0xD800..=0xDBFF).contains(&u1) {
                        if bytes.get(pos..pos + 2) != Some(b"\\u") {
                            return Err("Unpaired high surrogate in JSON string".into());
                        }
                        pos += 2;
                        let u2 = parse_hex4(bytes, pos)?;
                        pos += 4;
                        if !(0xDC00..=0xDFFF).contains(&u2) {
                            return Err("Invalid low surrogate in JSON string".into());
                        }
                        let cp =
                            0x10000 + (((u32::from(u1) - 0xD800) << 10) | (u32::from(u2) - 0xDC00));
                        let ch = char::from_u32(cp)
                            .ok_or_else(|| "Invalid Unicode surrogate pair".to_string())?;
                        out.push(ch);
                    } else if (0xDC00..=0xDFFF).contains(&u1) {
                        return Err("Unpaired low surrogate in JSON string".into());
                    } else {
                        let ch = char::from_u32(u32::from(u1))
                            .ok_or_else(|| "Invalid Unicode scalar".to_string())?;
                        out.push(ch);
                    }
                }
                _ => return Err("Invalid escape sequence in JSON string".into()),
            }
        } else if b < 0x20 {
            return Err("Unescaped control character in JSON string".into());
        } else if b < 0x80 {
            out.push(b as char);
            pos += 1;
        } else {
            let tail = std::str::from_utf8(&bytes[pos..])
                .map_err(|_| "Invalid UTF-8 in JSON string".to_string())?;
            let ch = tail
                .chars()
                .next()
                .ok_or_else(|| "Unexpected end of JSON string".to_string())?;
            out.push(ch);
            pos += ch.len_utf8();
        }
    }
    Err("Unterminated JSON string".into())
}

fn skip_json_value(bytes: &[u8], start: usize) -> Result<usize, String> {
    let pos = skip_json_ws(bytes, start);
    let b = *bytes
        .get(pos)
        .ok_or_else(|| "Unexpected end of JSON value".to_string())?;
    match b {
        b'"' => {
            let (_, next) = parse_json_string(bytes, pos)?;
            Ok(next)
        }
        b'{' => {
            let mut p = skip_json_ws(bytes, pos + 1);
            if bytes.get(p) == Some(&b'}') {
                return Ok(p + 1);
            }
            loop {
                p = skip_json_ws(bytes, p);
                let (_, next_k) = parse_json_string(bytes, p)?;
                p = skip_json_ws(bytes, next_k);
                if bytes.get(p) != Some(&b':') {
                    return Err("Expected ':' in JSON object".into());
                }
                p = skip_json_value(bytes, p + 1)?;
                p = skip_json_ws(bytes, p);
                match bytes.get(p) {
                    Some(&b',') => p += 1,
                    Some(&b'}') => return Ok(p + 1),
                    _ => return Err("Expected ',' or '}' in JSON object".into()),
                }
            }
        }
        b'[' => {
            let mut p = skip_json_ws(bytes, pos + 1);
            if bytes.get(p) == Some(&b']') {
                return Ok(p + 1);
            }
            loop {
                p = skip_json_value(bytes, p)?;
                p = skip_json_ws(bytes, p);
                match bytes.get(p) {
                    Some(&b',') => p += 1,
                    Some(&b']') => return Ok(p + 1),
                    _ => return Err("Expected ',' or ']' in JSON array".into()),
                }
            }
        }
        b't' if bytes.get(pos..pos + 4) == Some(b"true") => Ok(pos + 4),
        b'f' if bytes.get(pos..pos + 5) == Some(b"false") => Ok(pos + 5),
        b'n' if bytes.get(pos..pos + 4) == Some(b"null") => Ok(pos + 4),
        b'-' | b'0'..=b'9' => {
            let mut p = pos;
            while p < bytes.len()
                && matches!(bytes[p], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
            {
                p += 1;
            }
            Ok(p)
        }
        _ => Err("Invalid JSON value".into()),
    }
}

const UI_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>BonsaiGrid Cluster Dashboard</title>
<style>
:root{--bg:#0f172a;--panel:#1e293b;--border:#334155;--text:#e2e8f0;--muted:#94a3b8;--accent:#38bdf8;--ok:#22c55e;--warn:#f59e0b;--bad:#ef4444;--mono:ui-monospace,SFMono-Regular,Menlo,Monaco,Consolas,monospace}
*{box-sizing:border-box}
body{margin:0;padding:20px;background:var(--bg);color:var(--text);font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;line-height:1.45}
header{display:flex;flex-wrap:wrap;gap:12px;align-items:center;justify-content:space-between;margin-bottom:18px;padding-bottom:14px;border-bottom:1px solid var(--border)}
h1{margin:0;font-size:20px;font-weight:700;letter-spacing:.2px}
.sub{color:var(--muted);font-size:13px}
.controls{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
input,button,textarea{background:#0b1220;color:var(--text);border:1px solid var(--border);border-radius:6px;padding:6px 10px;font-size:13px}
button{background:#0284c7;border-color:#0369a1;cursor:pointer;font-weight:600}
button:hover{background:#0369a1}
button.sec{background:var(--panel);border-color:var(--border)}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:14px;margin-bottom:16px}
.card{background:var(--panel);border:1px solid var(--border);border-radius:10px;padding:14px}
.card h2{margin:0 0 10px 0;font-size:13px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted)}
.kv{display:flex;justify-content:space-between;gap:8px;padding:3px 0;font-size:13px;border-bottom:1px solid rgba(51,65,85,.4)}
.kv:last-child{border-bottom:none}
.val{font-family:var(--mono);font-weight:600}
.badge{display:inline-block;padding:2px 7px;border-radius:999px;font-size:11px;font-weight:700}
.ok{background:rgba(34,197,94,.16);color:var(--ok)}
.warn{background:rgba(245,158,11,.16);color:var(--warn)}
.bad{background:rgba(239,68,68,.16);color:var(--bad)}
.master{background:rgba(56,189,248,.18);color:var(--accent)}
.bar{height:10px;background:#0b1220;border:1px solid var(--border);border-radius:999px;overflow:hidden;margin:8px 0}
.bar>div{height:100%;background:linear-gradient(90deg,#22c55e,#38bdf8);width:0%;transition:width .2s}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--border)}
th{color:var(--muted);font-weight:600;font-size:12px}
td{font-family:var(--mono);font-size:12px}
.sql-box{display:flex;flex-direction:column;gap:8px}
textarea{width:100%;min-height:70px;font-family:var(--mono);resize:vertical}
.err{color:var(--bad);font-family:var(--mono);font-size:12px;white-space:pre-wrap}
.two{display:grid;grid-template-columns:repeat(auto-fit,minmax(360px,1fr));gap:14px;margin-bottom:16px}
</style>
</head>
<body>
<header>
  <div>
    <h1>BonsaiGrid Dashboard <span id="hdr-badge" class="badge ok">LOADING</span></h1>
    <div class="sub" id="hdr-sub">Connecting to /ui/api/status...</div>
  </div>
  <div class="controls">
    <input id="auth-hdr" type="password" placeholder="Authorization (Bearer ... or Basic ...)" size="28">
    <button class="sec" onclick="refresh()">Refresh</button>
  </div>
</header>

<div class="grid">
  <div class="card">
    <h2>Node &amp; Cluster</h2>
    <div id="node-kv"></div>
  </div>
  <div class="card">
    <h2>Memory &amp; Hit Ratio</h2>
    <div class="bar"><div id="mem-bar"></div></div>
    <div id="mem-kv"></div>
  </div>
  <div class="card">
    <h2>Subsystems (CP / Persistence / WAN)</h2>
    <div id="sub-kv"></div>
  </div>
  <div class="card">
    <h2>Connections</h2>
    <div id="conn-kv"></div>
  </div>
</div>

<div class="two">
  <div class="card">
    <h2>Cluster Members &amp; Partitions</h2>
    <table><thead><tr><th>Member</th><th>Host:Port</th><th>Join</th><th>State</th><th>Owned</th></tr></thead><tbody id="members-tb"></tbody></table>
  </div>
  <div class="card">
    <h2>User Maps</h2>
    <table><thead><tr><th>Map Name</th><th>Entries</th></tr></thead><tbody id="maps-tb"></tbody></table>
  </div>
</div>

<div class="card">
  <h2>Read-Only SQL Query</h2>
  <div class="sql-box">
    <textarea id="sql-in">SELECT * FROM users</textarea>
    <div class="controls">
      <button onclick="runSql()">Run SELECT</button>
      <span class="sub" id="sql-meta"></span>
    </div>
    <div id="sql-err" class="err"></div>
    <div style="overflow:auto">
      <table><thead id="sql-th"></thead><tbody id="sql-tb"></tbody></table>
    </div>
  </div>
</div>

<script>
function authHeaders() {
  const v = document.getElementById('auth-hdr').value.trim();
  return v ? {'Authorization': v} : {};
}
function fmtBytes(n) {
  if (!n) return '0 B';
  const u = ['B','KiB','MiB','GiB','TiB'];
  let i = 0, x = Number(n);
  while (x >= 1024 && i < u.length - 1) { x /= 1024; i++; }
  return (i === 0 ? x : x.toFixed(2)) + ' ' + u[i];
}
function kv(rows) {
  return rows.map(([k, v]) => `<div class="kv"><span>${esc(k)}</span><span class="val">${esc(String(v))}</span></div>`).join('');
}
function esc(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
async function refresh() {
  try {
    const r = await fetch('/ui/api/status', {headers: authHeaders()});
    if (!r.ok) {
      document.getElementById('hdr-badge').className = 'badge bad';
      document.getElementById('hdr-badge').textContent = 'HTTP ' + r.status;
      document.getElementById('hdr-sub').textContent = 'Authentication or status fetch failed';
      return;
    }
    const d = await r.json();
    const hb = document.getElementById('hdr-badge');
    hb.className = 'badge ' + (d.node.draining ? 'warn' : (d.cluster.hasQuorum ? 'ok' : 'bad'));
    hb.textContent = d.node.state + (d.node.master ? ' · MASTER' : '');
    document.getElementById('hdr-sub').textContent =
      `Cluster "${d.cluster.name}" (${d.cluster.state}) · v${d.node.version} · uptime ${d.node.uptimeSeconds}s`;

    document.getElementById('node-kv').innerHTML = kv([
      ['Node UUID', d.node.uuid.slice(0,12) + '...'],
      ['Address', `${d.node.host}:${d.node.clientPort} (m:${d.node.memberPort})`],
      ['Live / Total', `${d.cluster.liveCount} / ${d.cluster.totalCount}`],
      ['Quorum / Backups', `${d.cluster.quorum} (${d.cluster.hasQuorum?'OK':'NO'}) / K=${d.cluster.backups}`],
    ]);

    const m = d.memory;
    const pct = m.bytesLimit > 0 ? Math.min(100, (m.bytesUsed * 100 / m.bytesLimit)) : 0;
    document.getElementById('mem-bar').style.width = pct.toFixed(1) + '%';
    const totalLookups = m.hitsTotal + m.missesTotal;
    const hitPct = totalLookups > 0 ? ((m.hitsTotal * 100) / totalLookups).toFixed(1) + '%' : 'n/a';
    document.getElementById('mem-kv').innerHTML = kv([
      ['Used / Limit', `${fmtBytes(m.bytesUsed)} / ${m.bytesLimit ? fmtBytes(m.bytesLimit) : 'unlimited'}`],
      ['Eviction Policy', m.evictionPolicy],
      ['Entries / Maps', `${m.entriesTotal} / ${m.mapsTotal}`],
      ['Evictions / OOMs', `${m.evictionsTotal} / ${m.oomRejectionsTotal}`],
      ['Hits / Misses (Ratio)', `${m.hitsTotal} / ${m.missesTotal} (${hitPct})`],
    ]);

    const cpSummary = d.cp.enabled ? `${d.cp.groups.length} group(s)` : 'disabled';
    document.getElementById('sub-kv').innerHTML = kv([
      ['CP / Raft', cpSummary],
      ['Persistence Mode', d.persistence.mode],
      ['WAL Written / Dropped', `${d.persistence.walRecordsWritten} / ${d.persistence.walRecordsDropped}`],
      ['Fsync / Snapshots', `${d.persistence.fsyncTotal} / ${d.persistence.snapshotsTotal} (err:${d.persistence.snapshotErrorsTotal})`],
      ['WAN Replication', d.wan.enabled ? `q=${d.wan.queuedRecords} (${fmtBytes(d.wan.queuedBytes)}), shipped=${d.wan.shippedBatchesTotal}` : 'disabled'],
    ]);

    document.getElementById('conn-kv').innerHTML = kv([
      ['Active', d.connections.active],
      ['Accepted Total', d.connections.acceptedTotal],
      ['Closed Total', d.connections.closedTotal],
    ]);

    document.getElementById('members-tb').innerHTML = d.cluster.members.map(mb =>
      `<tr><td>${esc(mb.uuid.slice(0,12))} ${mb.master?'<span class="badge master">MASTER</span>':''}</td>` +
      `<td>${esc(mb.host)}:${mb.clientPort}</td><td>${mb.joinId}</td>` +
      `<td><span class="badge ${mb.alive?'ok':'bad'}">${mb.alive?'ALIVE':'DEAD'}</span></td>` +
      `<td>${mb.ownedPartitions}</td></tr>`
    ).join('');

    document.getElementById('maps-tb').innerHTML = d.maps.length
      ? d.maps.map(mp => `<tr><td>${esc(mp.name)}</td><td>${mp.entryCount}</td></tr>`).join('')
      : '<tr><td colspan="2" class="sub">No user maps</td></tr>';
  } catch (e) {
    document.getElementById('hdr-sub').textContent = 'Error: ' + e;
  }
}
async function runSql() {
  const sql = document.getElementById('sql-in').value;
  document.getElementById('sql-err').textContent = '';
  document.getElementById('sql-meta').textContent = 'Running...';
  try {
    const r = await fetch('/ui/api/sql', {
      method: 'POST',
      headers: Object.assign({'Content-Type':'application/json'}, authHeaders()),
      body: JSON.stringify({sql})
    });
    const d = await r.json();
    if (!r.ok) {
      document.getElementById('sql-err').textContent = `HTTP ${r.status}: ${d.error || 'Query failed'}`;
      document.getElementById('sql-th').innerHTML = '';
      document.getElementById('sql-tb').innerHTML = '';
      document.getElementById('sql-meta').textContent = '';
      return;
    }
    document.getElementById('sql-th').innerHTML = '<tr>' + d.columns.map(c => `<th>${esc(c)}</th>`).join('') + '</tr>';
    document.getElementById('sql-tb').innerHTML = d.rows.map(row =>
      '<tr>' + row.map(v => `<td>${v===null?'<span class="sub">NULL</span>':esc(v)}</td>`).join('') + '</tr>'
    ).join('');
    document.getElementById('sql-meta').textContent = `${d.rows.length} row(s)`;
  } catch (e) {
    document.getElementById('sql-err').textContent = String(e);
    document.getElementById('sql-meta').textContent = '';
  }
}
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>
"#;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::MemberInfo;
    use security::credential::{bytes_to_hex, hash_password, MIN_PBKDF2_ITERATIONS};
    use security::SecurityContext;

    fn basic_hdr(user: &str, pass: &str) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let raw = format!("{user}:{pass}");
        let b = raw.as_bytes();
        let mut enc = String::new();
        for chunk in b.chunks(3) {
            let b0 = chunk[0];
            let b1 = chunk.get(1).copied().unwrap_or(0);
            let b2 = chunk.get(2).copied().unwrap_or(0);
            enc.push(TABLE[(b0 >> 2) as usize] as char);
            enc.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
            if chunk.len() > 1 {
                enc.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
            } else {
                enc.push('=');
            }
            if chunk.len() > 2 {
                enc.push(TABLE[(b2 & 0x3f) as usize] as char);
            } else {
                enc.push('=');
            }
        }
        format!("Basic {enc}")
    }

    fn rbac_cfg() -> Cfg {
        let salt = [7u8; 16];
        let hash = hash_password(b"pw", &salt, MIN_PBKDF2_ITERATIONS);
        let json = format!(
            r#"{{"principals":[
                {{"name":"reader","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"permissions":[{{"resource_type":"cluster","name":"","actions":["read"]}},{{"resource_type":"sql","name":"","actions":["read"]}},{{"resource_type":"map","name":"public*","actions":["read"]}}]}},
                {{"name":"maponly","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"permissions":[{{"resource_type":"map","name":"*","actions":["read"]}}]}},
                {{"name":"admin","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"admin":true,"permissions":[]}}
            ]}}"#,
            bytes_to_hex(&salt),
            bytes_to_hex(&hash),
            MIN_PBKDF2_ITERATIONS,
            bytes_to_hex(&salt),
            bytes_to_hex(&hash),
            MIN_PBKDF2_ITERATIONS,
            bytes_to_hex(&salt),
            bytes_to_hex(&hash),
            MIN_PBKDF2_ITERATIONS,
        );
        Cfg {
            security: Arc::new(SecurityContext::from_json(&json).unwrap()),
            admin_token: Some("tok-123".into()),
            ..Cfg::single()
        }
    }

    fn test_cluster() -> Cluster {
        Cluster::new(
            vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
            0,
            1,
        )
    }

    #[test]
    fn json_sql_unescaping_handles_rfc8259_escapes_and_unicode() {
        let s = extract_sql_payload(
            br#"{"ignored": [1, {"x": true}], "sql": "SELECT * FROM \"m\" WHERE a = '\\' AND b = \"x\ny\t\r\b\f\/\" AND c = '\u0041\uD83D\uDE00'"}"#,
        )
        .unwrap();
        assert_eq!(
            s,
            "SELECT * FROM \"m\" WHERE a = '\\' AND b = \"x\ny\t\r\x08\x0c/\" AND c = 'A\u{1F600}'"
        );

        let raw = extract_sql_payload(b"  SELECT * FROM users  ").unwrap();
        assert_eq!(raw, "SELECT * FROM users");
    }

    #[test]
    fn ui_routes_enforce_auth_rbac_and_methods() {
        let cfg = rbac_cfg();
        let cluster = test_cluster();
        let store = Store::new();
        store.put(
            "public_users",
            query::json::string_data("u1"),
            query::json::json_value_data("{\"name\":\"Alice\"}"),
        );
        store.put(
            "secret_users",
            query::json::string_data("s1"),
            query::json::json_value_data("{\"name\":\"Bob\"}"),
        );
        let schemas = SchemaService::new();
        let metrics = Metrics::new();
        let ctx = UiContext {
            cfg: &cfg,
            cluster: &cluster,
            store: &store,
            schemas: &schemas,
            metrics: &metrics,
            draining: false,
            cp_enabled: false,
            wan_enabled: false,
            uptime_seconds: 12,
            member_port: 7701,
        };

        // Method checks -> 405
        assert_eq!(handle_ui("POST", "/ui", None, b"", &ctx).0, 405);
        assert_eq!(handle_ui("POST", "/ui/", None, b"", &ctx).0, 405);
        assert_eq!(handle_ui("POST", "/ui/api/status", None, b"", &ctx).0, 405);
        assert_eq!(handle_ui("GET", "/ui/api/sql", None, b"", &ctx).0, 405);

        // Unauthenticated -> 401
        assert_eq!(handle_ui("GET", "/ui", None, b"", &ctx).0, 401);
        assert_eq!(handle_ui("GET", "/ui/api/status", None, b"", &ctx).0, 401);
        assert_eq!(
            handle_ui(
                "POST",
                "/ui/api/sql",
                None,
                br#"{"sql":"SELECT * FROM public_users"}"#,
                &ctx
            )
            .0,
            401
        );

        // Wrong Bearer / Basic -> 401
        assert_eq!(
            handle_ui("GET", "/ui/api/status", Some("Bearer wrong"), b"", &ctx).0,
            401
        );
        assert_eq!(
            handle_ui("GET", "/ui", Some(&basic_hdr("reader", "bad")), b"", &ctx).0,
            401
        );

        // maponly lacks Cluster:Read -> 403 on /ui and /ui/api/status
        let maponly = basic_hdr("maponly", "pw");
        assert_eq!(handle_ui("GET", "/ui", Some(&maponly), b"", &ctx).0, 403);
        assert_eq!(
            handle_ui("GET", "/ui/api/status", Some(&maponly), b"", &ctx).0,
            403
        );

        // reader has Cluster:Read -> 200 on /ui and /ui/api/status
        let reader = basic_hdr("reader", "pw");
        let (st, ctype, html) = handle_ui("GET", "/ui", Some(&reader), b"", &ctx);
        assert_eq!(st, 200);
        assert!(ctype.starts_with("text/html"));
        assert!(html.contains("BonsaiGrid Dashboard"));

        let (st, ctype, status_json) = handle_ui("GET", "/ui/api/status", Some(&reader), b"", &ctx);
        assert_eq!(st, 200);
        assert_eq!(ctype, "application/json");
        assert_eq!(
            skip_json_value(status_json.as_bytes(), 0),
            Ok(status_json.len()),
            "status_json must be valid JSON: {status_json}"
        );
        assert!(status_json.contains("\"public_users\""));
        assert!(status_json.contains("\"uptimeSeconds\":12"));

        // reader allowed on public_users, denied on secret_users, fail-closed 403 on malformed SQL
        let (st, _, sql_ok) = handle_ui(
            "POST",
            "/ui/api/sql",
            Some(&reader),
            br#"{"sql":"SELECT name FROM public_users"}"#,
            &ctx,
        );
        assert_eq!(st, 200);
        assert!(sql_ok.contains("Alice"));

        assert_eq!(
            handle_ui(
                "POST",
                "/ui/api/sql",
                Some(&reader),
                br#"{"sql":"SELECT name FROM secret_users"}"#,
                &ctx,
            )
            .0,
            403
        );
        assert_eq!(
            handle_ui(
                "POST",
                "/ui/api/sql",
                Some(&reader),
                br#"{"sql":"NOT VALID SQL"}"#,
                &ctx,
            )
            .0,
            403
        );
        assert_eq!(
            handle_ui(
                "POST",
                "/ui/api/sql",
                Some(&reader),
                br#"{"sql":"INSERT INTO public_users VALUES ('a')"}"#,
                &ctx,
            )
            .0,
            403
        );

        // Admin Bearer token -> 200 on status and SELECT, 400 on non-SELECT / STREAM / bad SQL
        assert_eq!(
            handle_ui("GET", "/ui/api/status", Some("Bearer tok-123"), b"", &ctx,).0,
            200
        );
        assert_eq!(
            handle_ui(
                "POST",
                "/ui/api/sql",
                Some("Bearer tok-123"),
                br#"{"sql":"INSERT INTO public_users VALUES ('a')"}"#,
                &ctx,
            )
            .0,
            400
        );
        assert_eq!(
            handle_ui(
                "POST",
                "/ui/api/sql",
                Some("Bearer tok-123"),
                br#"{"sql":"SELECT STREAM * FROM public_users"}"#,
                &ctx,
            )
            .0,
            400
        );
        assert_eq!(
            handle_ui(
                "POST",
                "/ui/api/sql",
                Some("Bearer tok-123"),
                br#"{"sql":"BAD SQL"}"#,
                &ctx,
            )
            .0,
            400
        );
    }

    #[test]
    fn ui_open_mode_serves_status_and_sql_without_auth() {
        let cfg = Cfg::single();
        let cluster = test_cluster();
        let store = Store::new();
        store.put(
            "items",
            query::json::string_data("k1"),
            query::json::json_value_data("{\"title\":\"book\"}"),
        );
        let schemas = SchemaService::new();
        let metrics = Metrics::new();
        let ctx = UiContext {
            cfg: &cfg,
            cluster: &cluster,
            store: &store,
            schemas: &schemas,
            metrics: &metrics,
            draining: false,
            cp_enabled: false,
            wan_enabled: false,
            uptime_seconds: 1,
            member_port: 7701,
        };
        assert_eq!(handle_ui("GET", "/ui/", None, b"", &ctx).0, 200);
        let (st, _, body) = handle_ui(
            "POST",
            "/ui/api/sql",
            None,
            br#"{"sql":"SELECT title FROM items"}"#,
            &ctx,
        );
        assert_eq!(st, 200);
        assert!(body.contains("book"));
    }
}
