use crate::handlers::{
    empty_response, invalid_arg_response, oom_error_response, BackupItem, ReplicationCtx,
    PARTITION_COUNT,
};
use codecs::{cache, map};
use member::wire::Msg;
use protocol::frame::Frame;
use security::optable::*;
use store::McAction;

/// Namespace a ReplicatedMap so it doesn't collide with an IMap of the same name.
fn repl(name: &str) -> String {
    format!("\u{1}repl:{name}")
}

pub(super) fn handle_cache_rmap(
    msg_type: i32,
    req: &[Frame],
    rctx: ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let store = rctx.store();
    let broker = rctx.broker();
    let schemas = rctx.schemas();
    match msg_type {
        OP_CACHE_GET => {
            let Some((name, key)) = cache::decode_cache_get(req) else {
                return Some(invalid_arg_response("Invalid CacheGet request"));
            };
            let val = store.get(&name, &key);
            Some(vec![cache::encode_cache_get_response(val.as_deref())])
        }
        OP_CACHE_PUT => {
            let Some((name, key, value, get)) = cache::decode_cache_put(req) else {
                return Some(invalid_arg_response("Invalid CachePut request"));
            };
            let Ok(old) = store.try_put(&name, key.clone(), value.clone()) else {
                return Some(vec![oom_error_response(rctx.corr)]);
            };
            if crate::sql_stream::has_active() {
                crate::sql_stream::on_map_put(&name, &key, &value, schemas);
            }
            if broker.has_listeners(&name) {
                let etype = if old.is_some() {
                    map::UPDATED
                } else {
                    map::ADDED
                };
                broker.publish(
                    &name,
                    etype,
                    &key,
                    Some(&value),
                    old.as_deref(),
                    store.schemas(),
                );
            }
            if broker.has_near_cache(&name) {
                broker.invalidate(&name, &key);
            }
            let resp = cache::encode_cache_put_response(if get { old.as_deref() } else { None });
            let stamp = store.next_stamp();
            let partition = serialization::partition_id(&key, PARTITION_COUNT);
            Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                op_id: op,
                name,
                key,
                value,
                ttl_ms: 0,
                stamp,
            }))
        }
        OP_CACHE_REMOVE => {
            let Some((name, key, current_val)) = cache::decode_cache_remove(req) else {
                return Some(invalid_arg_response("Invalid CacheRemove request"));
            };
            let (removed, old) = if let Some(expected_val) = current_val {
                match store.try_execute_on_key(&name, &key, |cur| {
                    if cur == Some(expected_val.as_slice()) {
                        (McAction::Remove, (true, cur.map(|b| b.to_vec())))
                    } else {
                        (McAction::Keep, (false, None))
                    }
                }) {
                    Ok(res) => res,
                    Err(_) => return Some(vec![oom_error_response(rctx.corr)]),
                }
            } else {
                let old = store.remove(&name, &key);
                (old.is_some(), old)
            };
            let resp = cache::encode_cache_remove_response(removed);
            if removed {
                if broker.has_listeners(&name) {
                    broker.publish(
                        &name,
                        map::REMOVED,
                        &key,
                        None,
                        old.as_deref(),
                        store.schemas(),
                    );
                }
                if broker.has_near_cache(&name) {
                    broker.invalidate(&name, &key);
                }
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&key, PARTITION_COUNT);
                Some(
                    rctx.finish_partition(resp, partition, |op| Msg::BackupRemove {
                        op_id: op,
                        name,
                        key,
                        stamp,
                    }),
                )
            } else {
                Some(vec![resp])
            }
        }
        // ---- ReplicatedMap (namespaced in Store with WAL/WAN + replication parity) ----
        OP_REPLICATED_MAP_PUT => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapPut name"));
            };
            let (Some(k_f), Some(v_f)) = (req.get(2), req.get(3)) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapPut key/value"));
            };
            let key = k_f.content.clone();
            let val = v_f.content.clone();
            let r = repl(&name);
            let Ok(old) = store.try_put(&r, key.clone(), val.clone()) else {
                return Some(vec![oom_error_response(rctx.corr)]);
            };
            if broker.has_listeners(&r) {
                let etype = if old.is_some() {
                    map::UPDATED
                } else {
                    map::ADDED
                };
                broker.publish(&r, etype, &key, Some(&val), old.as_deref(), store.schemas());
            }
            if broker.has_near_cache(&r) {
                broker.invalidate(&r, &key);
            }
            let resp = map::data_response(OP_REPLICATED_MAP_PUT + 1, old.as_deref());
            let stamp = store.next_stamp();
            let partition = serialization::partition_id(&key, PARTITION_COUNT);
            Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                op_id: op,
                name: r,
                key,
                value: val,
                ttl_ms: 0,
                stamp,
            }))
        }
        OP_REPLICATED_MAP_GET => {
            let Some((n, k)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapGet request"));
            };
            Some(vec![map::data_response(
                OP_REPLICATED_MAP_GET + 1,
                store.get(&repl(&n), &k).as_deref(),
            )])
        }
        OP_REPLICATED_MAP_REMOVE => {
            let Some((n, k)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapRemove request"));
            };
            let r = repl(&n);
            let old = store.remove(&r, &k);
            let resp = map::data_response(OP_REPLICATED_MAP_REMOVE + 1, old.as_deref());
            if old.is_some() {
                if broker.has_listeners(&r) {
                    broker.publish(&r, map::REMOVED, &k, None, old.as_deref(), store.schemas());
                }
                if broker.has_near_cache(&r) {
                    broker.invalidate(&r, &k);
                }
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&k, PARTITION_COUNT);
                Some(
                    rctx.finish_partition(resp, partition, |op| Msg::BackupRemove {
                        op_id: op,
                        name: r,
                        key: k,
                        stamp,
                    }),
                )
            } else {
                Some(vec![resp])
            }
        }
        OP_REPLICATED_MAP_CONTAINS_KEY => {
            let Some((n, k)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapContainsKey request",
                ));
            };
            Some(vec![map::bool_response(
                OP_REPLICATED_MAP_CONTAINS_KEY + 1,
                store.contains_key(&repl(&n), &k),
            )])
        }
        OP_REPLICATED_MAP_CONTAINS_VALUE => {
            let Some((n, v)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapContainsValue request",
                ));
            };
            Some(vec![map::bool_response(
                OP_REPLICATED_MAP_CONTAINS_VALUE + 1,
                store.contains_value(&repl(&n), &v),
            )])
        }
        OP_REPLICATED_MAP_SIZE => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapSize request"));
            };
            Some(vec![map::int_response(
                OP_REPLICATED_MAP_SIZE + 1,
                store.size(&repl(&n)) as i32,
            )])
        }
        OP_REPLICATED_MAP_IS_EMPTY => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapIsEmpty request"));
            };
            Some(vec![map::bool_response(
                OP_REPLICATED_MAP_IS_EMPTY + 1,
                store.is_empty(&repl(&n)),
            )])
        }
        OP_REPLICATED_MAP_CLEAR => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapClear request"));
            };
            let r = repl(&n);
            let el = broker.has_listeners(&r);
            let nc = broker.has_near_cache(&r);
            let has_backups = rctx.replicator().is_some_and(|rep| rep.has_backups());
            let cleared = if el || nc || has_backups {
                store.entries(&r)
            } else {
                Vec::new()
            };
            store.clear(&r);
            let mut backup_items = Vec::new();
            for (k, v) in cleared {
                if el {
                    broker.publish(&r, map::REMOVED, &k, None, Some(&v), store.schemas());
                }
                if nc {
                    broker.invalidate(&r, &k);
                }
                if has_backups {
                    backup_items.push(BackupItem::Remove {
                        name: r.clone(),
                        key: k,
                        stamp: store.next_stamp(),
                    });
                }
            }
            let resp = empty_response(OP_REPLICATED_MAP_CLEAR + 1);
            Some(rctx.finish_batch(resp, backup_items))
        }
        OP_REPLICATED_MAP_KEY_SET => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapKeySet request"));
            };
            let ks: Vec<Vec<u8>> = store
                .entries(&repl(&n))
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            Some(vec![map::encode_data_list_response(
                OP_REPLICATED_MAP_KEY_SET + 1,
                &ks,
            )])
        }
        OP_REPLICATED_MAP_VALUES => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapValues request"));
            };
            let vs: Vec<Vec<u8>> = store
                .entries(&repl(&n))
                .into_iter()
                .map(|(_, v)| v)
                .collect();
            Some(vec![map::encode_data_list_response(
                OP_REPLICATED_MAP_VALUES + 1,
                &vs,
            )])
        }
        OP_REPLICATED_MAP_ENTRY_SET => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapEntrySet request",
                ));
            };
            let es = store.entries(&repl(&n));
            Some(vec![map::encode_entry_list_response(
                OP_REPLICATED_MAP_ENTRY_SET + 1,
                &es,
            )])
        }
        _ => None,
    }
}
