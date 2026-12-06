use crate::handlers::{
    error_response, invalid_arg_response, oom_error_response, quorum_error_response, BackupItem,
    ReplicationCtx,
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
                Ok(Statement::Select(sel)) if sel.join.is_some() => {
                    if let Err(err_msg) = query::distributed::validate_join_select(&sel) {
                        return Some(vec![error_response(
                            42,
                            "com.hazelcast.sql.HazelcastSqlException",
                            &err_msg,
                        )]);
                    }
                    let join = sel.join.as_ref().unwrap();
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

                    if cluster.len() > 1 {
                        let Some(rep) = replicator else {
                            return Some(vec![error_response(
                                42,
                                "com.hazelcast.sql.HazelcastSqlException",
                                "Distributed SQL JOIN requires an active cluster replicator",
                            )]);
                        };
                        if rep.scatter_sql_join(
                            conn_id,
                            corr,
                            sql.clone(),
                            (left_key_col, left_is_json),
                            (right_key_col, right_is_json),
                        ) {
                            return Some(vec![]); // deferred: delivered after distributed join shuffle
                        }
                        return Some(vec![error_response(
                            42,
                            "com.hazelcast.sql.HazelcastSqlException",
                            "Distributed SQL JOIN queue saturated",
                        )]);
                    }

                    let left_rows: Vec<query::distributed::FieldRow> = store
                        .entries(&sel.map)
                        .into_iter()
                        .map(|(k, v)| {
                            query::distributed::entry_fields(
                                &k,
                                &v,
                                schemas,
                                Some(left_key_col.as_str()),
                                left_is_json,
                            )
                        })
                        .collect();
                    let right_rows: Vec<query::distributed::FieldRow> = store
                        .entries(&join.right)
                        .into_iter()
                        .map(|(k, v)| {
                            query::distributed::entry_fields(
                                &k,
                                &v,
                                schemas,
                                Some(right_key_col.as_str()),
                                right_is_json,
                            )
                        })
                        .collect();
                    let batch =
                        query::distributed::execute_join_bucket(&sel, &left_rows, &right_rows);
                    let (cols, rows) = query::distributed::finalize_join_batches(&sel, vec![batch]);
                    Some(vec![codecs::sql::encode_execute_response(&cols, &rows)])
                }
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
                Ok(Statement::Select(sel)) => {
                    let distributable = sel.join.is_none();
                    if distributable && cluster.len() > 1 {
                        if let Some(rep) = replicator {
                            if rep.scatter_sql(conn_id, corr, sql.clone()) {
                                return Some(vec![]); // deferred: delivered after the gather
                            }
                            return Some(vec![error_response(
                                42,
                                "com.hazelcast.sql.HazelcastSqlException",
                                "Distributed SQL queue saturated",
                            )]);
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
                                let Ok(old) =
                                    store.try_put_ttl(&ins.mapping, key.clone(), value.clone(), 0)
                                else {
                                    if backup_items.is_empty() {
                                        return Some(vec![oom_error_response(corr)]);
                                    }
                                    return Some(
                                        rctx.finish_batch(oom_error_response(corr), backup_items),
                                    );
                                };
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
                Ok(Statement::CreateJob(job)) => match crate::jobs::spawn(job) {
                    Ok(()) => Some(vec![codecs::sql::encode_void_response()]),
                    Err(err_msg) => Some(vec![error_response(
                        42,
                        "com.hazelcast.sql.HazelcastSqlException",
                        &err_msg,
                    )]),
                },
                Ok(Statement::DropJob { name, if_exists }) => {
                    match crate::jobs::drop_job(&name, if_exists) {
                        Ok(()) => Some(vec![codecs::sql::encode_void_response()]),
                        Err(err_msg) => Some(vec![error_response(
                            42,
                            "com.hazelcast.sql.HazelcastSqlException",
                            &err_msg,
                        )]),
                    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::EventBroker;
    use crate::executor::ExecutorService;
    use crate::handlers::{Cfg, DispatchCtx};
    use crate::member_thread::{MemberJob, Replicator};
    use crate::membership::{Cluster, MemberInfo};
    use crate::txn::TransactionService;
    use protocol::frame::write_message;
    use protocol::message::msg_type;
    use security::Principal;
    use serialization::schema::SchemaService;
    use std::sync::Arc;

    fn cluster2() -> Cluster {
        Cluster::new(
            vec![
                MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0),
                MemberInfo::new((1, 2), "127.0.0.1".into(), 5702, 7702, 1),
            ],
            0,
            1,
        )
    }

    fn dispatch_sql(
        sql: &str,
        cluster: &Cluster,
        replicator: Option<&Replicator>,
        store: &Store,
    ) -> Vec<Vec<Frame>> {
        let cfg = Cfg::single();
        let broker = EventBroker::new((1, 1));
        let schemas = SchemaService::new();
        let executor = ExecutorService::new();
        let txn_service = TransactionService::new();
        let jet_service = jet::executor::JetService::new();
        let ctx = DispatchCtx {
            store,
            cfg: &cfg,
            broker: &broker,
            schemas: &schemas,
            cluster,
            replicator,
            executor: &executor,
            txn_service: &txn_service,
            jet_service: &jet_service,
        };
        let req = codecs::sql::encode_execute_request(sql, [1u8; 32], 7);
        let mut principal = Arc::new(Principal::anonymous_full());
        let mut out = Vec::new();
        crate::handlers::dispatch_bytes(
            &write_message(&req),
            11,
            &ctx,
            &mut principal,
            None,
            &mut out,
        );
        if out.is_empty() {
            return Vec::new();
        }
        let (frames, _) = protocol::frame::read_message(&out).unwrap();
        vec![frames]
    }

    #[test]
    fn multi_node_join_requires_replicator_and_validates_query() {
        let store = Store::new();
        let cl2 = cluster2();

        // Multi-node cluster with replicator == None must return explicit HazelcastSqlException.
        let no_rep = dispatch_sql(
            "SELECT u.name, o.item FROM users u JOIN orders o ON u.id = o.uid",
            &cl2,
            None,
            &store,
        );
        assert_eq!(msg_type(&no_rep[0]), 0);
        let wire = write_message(&no_rep[0]);
        assert!(wire
            .windows(b"HazelcastSqlException".len())
            .any(|w| w == b"HazelcastSqlException"));

        // Invalid join (aggregate / STREAM / window + JOIN) must return explicit HazelcastSqlException.
        let (tx, mut rx) = spsc::channel::<MemberJob>(4);
        let rep = Replicator::new(tx, 0);
        for bad_sql in [
            "SELECT COUNT(*) FROM users JOIN orders ON id = uid",
            "SELECT STREAM * FROM users u JOIN orders o ON u.id = o.uid",
            "SELECT * FROM TUMBLE(users, ts, 10) JOIN orders ON id = uid",
        ] {
            let invalid = dispatch_sql(bad_sql, &cl2, Some(&rep), &store);
            assert_eq!(
                msg_type(&invalid[0]),
                0,
                "invalid join `{bad_sql}` must return error frame, not cursor/result"
            );
            let err_wire = write_message(&invalid[0]);
            assert!(err_wire
                .windows(b"HazelcastSqlException".len())
                .any(|w| w == b"HazelcastSqlException"));
            assert!(rx.pop().is_none());
        }

        // Valid multi-node join defers via MemberJob::SqlJoin (empty immediate reply).
        let deferred = dispatch_sql(
            "SELECT u.name, o.item FROM users u INNER JOIN orders o ON u.id = o.uid",
            &cl2,
            Some(&rep),
            &store,
        );
        assert!(deferred.is_empty());
        assert!(matches!(rx.pop(), Some(MemberJob::SqlJoin { .. })));

        // Saturated ring returns explicit HazelcastSqlException.
        let (tx_full, _rx_full) = spsc::channel::<MemberJob>(2);
        let rep_full = Replicator::new(tx_full, 0);
        let sat = (0..4)
            .find_map(|_| {
                let res = dispatch_sql(
                    "SELECT u.name, o.item FROM users u JOIN orders o ON u.id = o.uid",
                    &cl2,
                    Some(&rep_full),
                    &store,
                );
                (!res.is_empty()).then_some(res)
            })
            .expect("ring must saturate within 4 pushes");
        assert_eq!(msg_type(&sat[0]), 0);
        let sat_wire = write_message(&sat[0]);
        assert!(sat_wire
            .windows(b"HazelcastSqlException".len())
            .any(|w| w == b"HazelcastSqlException"));
    }
}
