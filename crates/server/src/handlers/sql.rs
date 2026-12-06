use crate::handlers::{
    error_response, invalid_arg_response, quorum_error_response, BackupItem, ReplicationCtx,
};
use codecs::map;
use protocol::frame::Frame;
use security::optable::*;
use store::Store;

fn is_json_data(v: &[u8]) -> bool {
    v.len() >= serialization::DATA_OFFSET && serialization::type_id(v) == -130
}

fn sql_entries(
    sel: &query::sql::Select,
    is_json_mapping: bool,
    store: &Store,
    schemas: &serialization::schema::SchemaService,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    if is_json_mapping {
        return store.entries(&sel.map);
    }
    let Some(filter) = &sel.filter else {
        return store.entries(&sel.map);
    };
    let all = store.entries(&sel.map);
    if all.iter().any(|(_, v)| is_json_data(v)) {
        all
    } else {
        store.query(&sel.map, filter, schemas)
    }
}

/// Execute a `SELECT ... FROM left JOIN right ON l = r [WHERE ...]` over two
/// json-flat IMaps: index the right side by its join column (preserving duplicate
/// join keys via `Vec<usize>`), probe with each left row, merge fields, filter + project.
fn sql_join(sel: &query::sql::Select, store: &Store) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    use serialization::compact::FieldValue;
    let join = sel.join.as_ref().unwrap();
    let key_col = |name: &str| {
        crate::catalog::get_mapping(name)
            .and_then(|m| m.columns.first().map(|(n, _)| n.clone()))
            .unwrap_or_else(|| "__key".into())
    };
    let lkc = key_col(&sel.map);
    let rkc = key_col(&join.right);
    let field_str = |fields: &[(String, FieldValue)], col: &str| {
        fields
            .iter()
            .find(|(c, _)| *c == col)
            .and_then(|(_, v)| query::sql::fmt_value(v))
    };

    // Index right rows by their join-column value without overwriting duplicates.
    let mut right_rows: Vec<Vec<(String, FieldValue)>> = Vec::new();
    let mut index: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();
    for (k, v) in store.entries(&join.right) {
        let rf = query::json::jsonflat_fields(&k, &v, &rkc);
        if let Some(j) = field_str(&rf, &join.right_col) {
            let idx = right_rows.len();
            right_rows.push(rf);
            index.entry(j).or_default().push(idx);
        }
    }

    let mut cols: Vec<String> = Vec::new();
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();
    for (k, v) in store.entries(&sel.map) {
        let lf = query::json::jsonflat_fields(&k, &v, &lkc);
        let Some(j) = field_str(&lf, &join.left_col) else {
            continue;
        };
        let Some(indices) = index.get(&j) else {
            continue;
        };
        for &ri in indices {
            let rf = &right_rows[ri];
            let mut combined = lf.clone();
            combined.extend(rf.iter().cloned());
            if let Some(row) = query::sql::project_row(sel, &combined) {
                if cols.is_empty() {
                    cols = row.iter().map(|(c, _)| c.clone()).collect();
                }
                rows.push(
                    row.iter()
                        .map(|(_, val)| query::sql::fmt_value(val))
                        .collect(),
                );
            }
        }
    }
    (cols, rows)
}

/// Build an IMap (key, value) `Data` pair from an INSERT row against `mapping`.
/// Convention: the first column is the key; the remaining columns form a json-flat
/// value object. Returns None if the row doesn't match the column count.
fn sql_insert_entry(
    mapping: &query::sql::Mapping,
    row: &[serialization::compact::FieldValue],
) -> Option<(Vec<u8>, Vec<u8>)> {
    use query::sql::ColType;
    use serialization::compact::FieldValue;
    if mapping.columns.is_empty() || row.len() != mapping.columns.len() {
        return None;
    }
    let key = match (mapping.columns[0].1, &row[0]) {
        (ColType::Int | ColType::Bigint, FieldValue::I64(i)) => query::json::int_data(*i as i32),
        (_, FieldValue::Str(s)) => query::json::string_data(s),
        (_, FieldValue::I64(i)) => query::json::string_data(&i.to_string()),
        (_, v) => query::json::string_data(&format!("{v:?}")),
    };
    let fields: Vec<(String, FieldValue)> = mapping.columns[1..]
        .iter()
        .zip(&row[1..])
        .map(|((name, _), v)| (name.clone(), v.clone()))
        .collect();
    let value = query::json::json_value_data(&query::json::json_object(&fields));
    Some((key, value))
}

pub(super) fn handle_sql(
    msg_type: i32,
    req: &[Frame],
    rctx: ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let store = rctx.store();
    let schemas = rctx.schemas();
    let broker = rctx.broker();
    let cluster = rctx.cluster();
    let replicator = rctx.replicator();
    let conn_id = rctx.conn_id;
    let corr = rctx.corr;
    match msg_type {
        OP_SQL_EXECUTE => {
            use query::sql::Statement;
            let Some(sql) = codecs::sql::decode_execute_sql(req) else {
                return Some(invalid_arg_response("Invalid SqlExecute request"));
            };
            match query::sql::parse_result(&sql) {
                Ok(Statement::Select(sel)) if sel.continuous => {
                    let mapping = crate::catalog::get_mapping(&sel.map);
                    let json = mapping
                        .as_ref()
                        .map(|m| m.value_format() == "json-flat")
                        .unwrap_or(false);
                    let entries = sql_entries(&sel, json, store, schemas);
                    let qid = codecs::sql::decode_query_id(req).unwrap_or([0u8; 32]);
                    let (cols, rows) = crate::sql_stream::open_cursor(qid, sel, &entries, schemas);
                    Some(vec![codecs::sql::encode_execute_page_response(
                        &cols, &rows, false,
                    )])
                }
                Ok(Statement::Select(sel)) if sel.join.is_some() => {
                    let (cols, rows) = sql_join(&sel, store);
                    Some(vec![codecs::sql::encode_execute_response(&cols, &rows)])
                }
                Ok(Statement::Select(sel)) => {
                    let distributable = sel.join.is_none();
                    if distributable && cluster.len() > 1 {
                        if let Some(rep) = replicator {
                            rep.scatter_sql(conn_id, corr, sql.clone());
                            return Some(vec![]); // deferred: delivered after the gather
                        }
                    }
                    let mapping = crate::catalog::get_mapping(&sel.map);
                    let star_cols: Vec<String> = mapping
                        .as_ref()
                        .map(|m| m.columns.iter().map(|(n, _)| n.clone()).collect())
                        .unwrap_or_default();
                    let key_col = mapping
                        .as_ref()
                        .and_then(|m| m.columns.first().map(|(n, _)| n.clone()));
                    let json = mapping
                        .as_ref()
                        .map(|m| m.value_format() == "json-flat")
                        .unwrap_or(false);
                    let entries = sql_entries(&sel, json, store, schemas);
                    let (cols, rows) = if json {
                        query::sql::execute_with(
                            &sel,
                            &entries,
                            schemas,
                            &query::json::JsonExtractor,
                            &star_cols,
                            key_col.as_deref(),
                        )
                    } else {
                        query::sql::execute_with(
                            &sel,
                            &entries,
                            schemas,
                            &query::json::AutoOrJsonExtractor,
                            &star_cols,
                            key_col.as_deref(),
                        )
                    };
                    Some(vec![codecs::sql::encode_execute_response(&cols, &rows)])
                }
                Ok(Statement::CreateMapping(m)) => {
                    crate::catalog::put_mapping(m);
                    Some(vec![codecs::sql::encode_void_response()])
                }
                Ok(Statement::Insert(ins)) => {
                    if !cluster.has_quorum() {
                        return Some(vec![quorum_error_response(corr)]);
                    }
                    let mut backup_items = Vec::new();
                    if let Some(m) = crate::catalog::get_mapping(&ins.mapping) {
                        let el = broker.has_listeners(&ins.mapping);
                        let nc = broker.has_near_cache(&ins.mapping);
                        let has_stream = crate::sql_stream::has_active();
                        let has_backups = rctx.replicator().is_some_and(|r| r.has_backups());
                        for row in &ins.rows {
                            if let Some((key, value)) = sql_insert_entry(&m, row) {
                                let old =
                                    store.put_ttl(&ins.mapping, key.clone(), value.clone(), 0);
                                if has_stream {
                                    crate::sql_stream::on_map_put(
                                        &ins.mapping,
                                        &key,
                                        &value,
                                        schemas,
                                    );
                                }
                                if el {
                                    let etype = if old.is_some() {
                                        map::UPDATED
                                    } else {
                                        map::ADDED
                                    };
                                    broker.publish(
                                        &ins.mapping,
                                        etype,
                                        &key,
                                        Some(&value),
                                        old.as_deref(),
                                        store.schemas(),
                                    );
                                }
                                if nc {
                                    broker.invalidate(&ins.mapping, &key);
                                }
                                if has_backups {
                                    backup_items.push(BackupItem::Put {
                                        name: ins.mapping.clone(),
                                        key,
                                        value,
                                        ttl_ms: 0,
                                        stamp: store.next_stamp(),
                                    });
                                }
                            }
                        }
                    }
                    Some(rctx.finish_batch(codecs::sql::encode_void_response(), backup_items))
                }
                Ok(Statement::CreateJob(job)) => {
                    crate::jobs::spawn(job);
                    Some(vec![codecs::sql::encode_void_response()])
                }
                Err(err_msg) => Some(vec![error_response(
                    42,
                    "com.hazelcast.sql.HazelcastSqlException",
                    &err_msg,
                )]),
            }
        }
        OP_SQL_CLOSE => {
            if let Some(qid) = codecs::sql::decode_query_id(req) {
                crate::sql_stream::close(&qid);
            }
            Some(vec![codecs::sql::encode_close_response()])
        }
        OP_SQL_FETCH => {
            let buf_size = codecs::sql::decode_fetch_buffer_size(req);
            if let Some(qid) = codecs::sql::decode_query_id(req) {
                if let Some((ncols, rows, is_last)) = crate::sql_stream::fetch(&qid, buf_size) {
                    return Some(vec![codecs::sql::encode_fetch_page_response(
                        ncols, &rows, is_last,
                    )]);
                }
            }
            Some(vec![codecs::sql::encode_fetch_response()])
        }
        _ => None,
    }
}
