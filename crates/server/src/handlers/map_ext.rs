use crate::events::EventBroker;
use crate::handlers::{
    empty_response, invalid_arg_response, oom_error_response, ReplicationCtx, PARTITION_COUNT,
};
use codecs::map;
use member::wire::Msg;
use protocol::fixed::try_read_i64_le;
use protocol::frame::{write_message, Frame};
use protocol::message::set_correlation_id;
use security::optable::*;
use store::McAction;

fn lock_backup_name(name: &str) -> String {
    format!("\u{1}lock:{name}")
}

/// Deliver a deferred MapLock (69633) grant to a waiting connection.
fn grant_lock_to_waiter(broker: &EventBroker, conn_id: u64, corr: i64) {
    let mut resp = empty_response(OP_MAP_LOCK + 1);
    set_correlation_id(&mut resp, corr);
    broker.enqueue(conn_id, write_message(&resp));
}

pub(super) fn handle_map_ext(
    msg_type: i32,
    req: &[Frame],
    rctx: ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let conn_id = rctx.conn_id;
    let corr = rctx.corr;
    let store = rctx.store();
    let broker = rctx.broker();
    let schemas = rctx.schemas();
    match msg_type {
        OP_MAP_ADD_NEAR_CACHE_LISTENER => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid NearCacheListener request"));
            };
            broker.register_near_cache(&name, conn_id, corr);
            Some(vec![crate::handlers::uuid_response(
                OP_MAP_ADD_NEAR_CACHE_LISTENER + 1,
                crate::handlers::REGISTRATION_UUID,
            )])
        }
        OP_MAP_FETCH_NEAR_CACHE_METADATA => Some(vec![map::encode_metadata_response(
            OP_MAP_FETCH_NEAR_CACHE_METADATA + 1,
        )]),
        OP_MAP_ADD_ENTRY_LISTENER => {
            let Some((name, flags, include_value)) = map::decode_add_entry_listener(req) else {
                return Some(invalid_arg_response("Invalid AddEntryListener request"));
            };
            broker.register(&name, conn_id, corr, flags, include_value);
            Some(vec![crate::handlers::uuid_response(
                OP_MAP_ADD_ENTRY_LISTENER + 1,
                crate::handlers::REGISTRATION_UUID,
            )])
        }
        OP_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE => {
            let Some((name, flags, include_value, predicate_data)) =
                map::decode_add_entry_listener_with_predicate(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid AddEntryListenerWithPredicate request",
                ));
            };
            broker.register_with_predicate(
                &name,
                conn_id,
                corr,
                flags,
                include_value,
                predicate_data,
            );
            Some(vec![crate::handlers::uuid_response(
                OP_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE + 1,
                crate::handlers::REGISTRATION_UUID,
            )])
        }
        OP_MAP_ADD_PARTITION_LOST_LISTENER => {
            let Some((_name, _local_only)) = map::decode_add_partition_lost_listener(req) else {
                return Some(invalid_arg_response(
                    "Invalid AddPartitionLostListener request",
                ));
            };
            Some(vec![crate::handlers::uuid_response(
                OP_MAP_ADD_PARTITION_LOST_LISTENER + 1,
                crate::handlers::REGISTRATION_UUID,
            )])
        }
        OP_MAP_EXECUTE_ON_KEY => {
            let Some((name, processor_data, key, _thread_id)) = map::decode_execute_on_key(req)
            else {
                return Some(invalid_arg_response("Invalid MapExecuteOnKey request"));
            };
            let processor = match crate::entry_processor::parse_processor(processor_data) {
                Ok(p) => p,
                Err(e) => {
                    crate::logging::log_warn!(
                        "server::handlers::map_ext",
                        "EntryProcessor error",
                        err = %e,
                    );
                    return Some(vec![map::encode_execute_on_key_response(None)]);
                }
            };
            let outcome = match store.try_execute_on_key(&name, key, |cur| {
                match processor.process(key, cur) {
                    Ok((Some(v), result)) => (
                        McAction::Store(v.clone(), 0),
                        Ok((Some(v), cur.map(|b| b.to_vec()), result)),
                    ),
                    Ok((None, result)) => (McAction::Keep, Ok((None, None, result))),
                    Err(e) => (McAction::Keep, Err(e)),
                }
            }) {
                Ok(outcome) => outcome,
                Err(_) => return Some(vec![oom_error_response(corr)]),
            };
            match outcome {
                Ok((Some(v), old, result)) => {
                    if crate::sql_stream::has_active() {
                        crate::sql_stream::on_map_put(&name, key, &v, schemas);
                    }
                    if broker.has_listeners(&name) {
                        broker.publish(
                            &name,
                            if old.is_some() {
                                map::UPDATED
                            } else {
                                map::ADDED
                            },
                            key,
                            Some(&v),
                            old.as_deref(),
                            store.schemas(),
                        );
                    }
                    if broker.has_near_cache(&name) {
                        broker.invalidate(&name, key);
                    }
                    let resp = map::encode_execute_on_key_response(result.as_deref());
                    let stamp = store.next_stamp();
                    let partition = serialization::partition_id(key, PARTITION_COUNT);
                    Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                        op_id: op,
                        name,
                        key: key.to_vec(),
                        value: v,
                        ttl_ms: 0,
                        stamp,
                    }))
                }
                Ok((None, _, result)) => {
                    Some(vec![map::encode_execute_on_key_response(result.as_deref())])
                }
                Err(e) => {
                    crate::logging::log_warn!(
                        "server::handlers::map_ext",
                        "EntryProcessor error",
                        err = %e,
                    );
                    Some(vec![map::encode_execute_on_key_response(None)])
                }
            }
        }
        // ---- Per-key locking ----
        OP_MAP_LOCK => {
            let Some((name, key)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid MapLock request"));
            };
            let Some(tid) = req.first().and_then(|f| try_read_i64_le(&f.content, 16)) else {
                return Some(invalid_arg_response("Missing MapLock threadId"));
            };
            if store.lock_or_wait(&name, &key, tid, conn_id, corr) {
                let resp = empty_response(OP_MAP_LOCK + 1);
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&key, PARTITION_COUNT);
                Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                    op_id: op,
                    name: lock_backup_name(&name),
                    key,
                    value: tid.to_le_bytes().to_vec(),
                    ttl_ms: 0,
                    stamp,
                }))
            } else {
                Some(vec![]) // queued: the granting unlock will deliver the response
            }
        }
        OP_MAP_TRY_LOCK => {
            let Some((name, key)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid MapTryLock request"));
            };
            let Some(tid) = req.first().and_then(|f| try_read_i64_le(&f.content, 16)) else {
                return Some(invalid_arg_response("Missing MapTryLock threadId"));
            };
            let acquired = store.try_lock_conn(&name, &key, tid, conn_id);
            let resp = map::bool_response(OP_MAP_TRY_LOCK + 1, acquired);
            if acquired {
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&key, PARTITION_COUNT);
                Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                    op_id: op,
                    name: lock_backup_name(&name),
                    key,
                    value: tid.to_le_bytes().to_vec(),
                    ttl_ms: 0,
                    stamp,
                }))
            } else {
                Some(vec![resp])
            }
        }
        OP_MAP_UNLOCK => {
            let Some((name, key)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid MapUnlock request"));
            };
            let Some(tid) = req.first().and_then(|f| try_read_i64_le(&f.content, 16)) else {
                return Some(invalid_arg_response("Missing MapUnlock threadId"));
            };
            if let Some((wc, wcorr)) = store.unlock(&name, &key, tid) {
                grant_lock_to_waiter(broker, wc, wcorr);
            }
            let resp = empty_response(OP_MAP_UNLOCK + 1);
            if !store.is_locked(&name, &key) {
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&key, PARTITION_COUNT);
                Some(
                    rctx.finish_partition(resp, partition, |op| Msg::BackupRemove {
                        op_id: op,
                        name: lock_backup_name(&name),
                        key,
                        stamp,
                    }),
                )
            } else {
                Some(vec![resp])
            }
        }
        OP_MAP_IS_LOCKED => {
            let Some((name, key)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid MapIsLocked request"));
            };
            Some(vec![map::bool_response(
                OP_MAP_IS_LOCKED + 1,
                store.is_locked(&name, &key),
            )])
        }
        OP_MAP_FORCE_UNLOCK => {
            let Some((name, key)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid MapForceUnlock request"));
            };
            if let Some((wc, wcorr)) = store.force_unlock(&name, &key) {
                grant_lock_to_waiter(broker, wc, wcorr);
            }
            let resp = empty_response(OP_MAP_FORCE_UNLOCK + 1);
            if !store.is_locked(&name, &key) {
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&key, PARTITION_COUNT);
                Some(
                    rctx.finish_partition(resp, partition, |op| Msg::BackupRemove {
                        op_id: op,
                        name: lock_backup_name(&name),
                        key,
                        stamp,
                    }),
                )
            } else {
                Some(vec![resp])
            }
        }
        OP_MAP_ADD_INDEX => {
            let Some((name, ty, attrs)) = map::decode_add_index(req) else {
                return Some(invalid_arg_response("Invalid MapAddIndex request"));
            };
            let config = query::index::IndexConfig {
                name: None,
                ty: query::index::IndexType::from_i32(ty),
                attributes: attrs,
            };
            store.add_index(&name, config);
            Some(vec![map::encode_add_index_response()])
        }
        OP_MAP_KEY_SET_WITH_PREDICATE => {
            let Some((name, pred)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response(
                    "Invalid MapKeySetWithPredicate request",
                ));
            };
            let matches = store.query(&name, &query::decode(&pred), schemas);
            let keys: Vec<Vec<u8>> = matches.into_iter().map(|(k, _)| k).collect();
            Some(vec![map::encode_data_list_response(
                OP_MAP_KEY_SET_WITH_PREDICATE + 1,
                &keys,
            )])
        }
        OP_MAP_VALUES_WITH_PREDICATE => {
            let Some((name, pred)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response(
                    "Invalid MapValuesWithPredicate request",
                ));
            };
            let matches = store.query(&name, &query::decode(&pred), schemas);
            let vals: Vec<Vec<u8>> = matches.into_iter().map(|(_, v)| v).collect();
            Some(vec![map::encode_data_list_response(
                OP_MAP_VALUES_WITH_PREDICATE + 1,
                &vals,
            )])
        }
        OP_MAP_ENTRIES_WITH_PREDICATE => {
            let Some((name, pred)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response(
                    "Invalid MapEntriesWithPredicate request",
                ));
            };
            let matches = store.query(&name, &query::decode(&pred), schemas);
            Some(vec![map::encode_entry_list_response(
                OP_MAP_ENTRIES_WITH_PREDICATE + 1,
                &matches,
            )])
        }
        OP_MAP_PROJECT => {
            let Some((name, projection_data)) = codecs::map::decode_project(req) else {
                return Some(invalid_arg_response("Invalid MapProject request"));
            };
            if let Some(attr_path) = query::agg::extract_attribute_from_projection(&projection_data)
            {
                let entries = store.entries(&name);
                let projected = query::agg::execute_projection(&attr_path, &entries, schemas);
                Some(vec![codecs::map::encode_project_response(&projected)])
            } else {
                Some(vec![codecs::map::encode_project_response(&[])])
            }
        }
        OP_MAP_PROJECT_WITH_PREDICATE => {
            let Some((name, projection_data, predicate_data)) =
                codecs::map::decode_project_with_predicate(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid MapProjectWithPredicate request",
                ));
            };
            if let Some(attr_path) = query::agg::extract_attribute_from_projection(&projection_data)
            {
                let matches = store.query(&name, &query::decode(&predicate_data), schemas);
                let projected = query::agg::execute_projection(&attr_path, &matches, schemas);
                Some(vec![codecs::map::encode_project_response(&projected)])
            } else {
                Some(vec![codecs::map::encode_project_response(&[])])
            }
        }
        OP_MAP_AGGREGATE => {
            let Some((name, aggregator_data)) = codecs::map::decode_aggregate(req) else {
                return Some(invalid_arg_response("Invalid MapAggregate request"));
            };
            if let Some(agg) = query::agg::decode_aggregator(&aggregator_data) {
                let entries = store.entries(&name);
                let val = query::agg::execute_aggregation(&agg, &entries, schemas);
                let data = serialization::compact::encode_scalar(&val);
                Some(vec![codecs::map::encode_aggregate_response(&data)])
            } else {
                let null_data = serialization::compact::encode_scalar(
                    &serialization::compact::FieldValue::Null,
                );
                Some(vec![codecs::map::encode_aggregate_response(&null_data)])
            }
        }
        OP_MAP_AGGREGATE_WITH_PREDICATE => {
            let Some((name, aggregator_data, predicate_data)) =
                codecs::map::decode_aggregate_with_predicate(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid MapAggregateWithPredicate request",
                ));
            };
            if let Some(agg) = query::agg::decode_aggregator(&aggregator_data) {
                let matches = store.query(&name, &query::decode(&predicate_data), schemas);
                let val = query::agg::execute_aggregation(&agg, &matches, schemas);
                let data = serialization::compact::encode_scalar(&val);
                Some(vec![codecs::map::encode_aggregate_response(&data)])
            } else {
                let null_data = serialization::compact::encode_scalar(
                    &serialization::compact::FieldValue::Null,
                );
                Some(vec![codecs::map::encode_aggregate_response(&null_data)])
            }
        }
        _ => None,
    }
}
