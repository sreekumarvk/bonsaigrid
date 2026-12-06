use crate::handlers::{
    empty_response, frame_at, invalid_arg_response, oom_error_response, BackupItem, ReplicationCtx,
    PARTITION_COUNT,
};
use codecs::map;
use member::wire::Msg;
use protocol::fixed::{read_i32_le, read_i64_le, write_i32_le, write_i64_le, write_u16_le};
use protocol::frame::{Frame, IS_FINAL, IS_NULL, UNFRAGMENTED};
use security::optable::*;
use store::Store;

fn encode_get_into(out: &mut Vec<u8>, corr: i64, v: Option<&[u8]>) {
    // initial frame: 13-byte content [type 66049 @0, corr @4, backupAcks @12]
    let mut hdr = [0u8; 19];
    write_i32_le(&mut hdr, 0, 19); // frame length = 6 + 13
    write_u16_le(&mut hdr, 4, UNFRAGMENTED);
    write_i32_le(&mut hdr, 6, OP_MAP_GET + 1);
    write_i64_le(&mut hdr, 10, corr);
    out.extend_from_slice(&hdr);
    let mut p = [0u8; 6];
    match v {
        Some(val) => {
            write_i32_le(&mut p, 0, (6 + val.len()) as i32);
            write_u16_le(&mut p, 4, IS_FINAL);
            out.extend_from_slice(&p);
            out.extend_from_slice(val);
        }
        None => {
            write_i32_le(&mut p, 0, 6);
            write_u16_le(&mut p, 4, IS_NULL | IS_FINAL);
            out.extend_from_slice(&p);
        }
    }
}

pub(super) fn try_fast_get(
    msg: &[u8],
    store: &Store,
    principal: &security::Principal,
    out: &mut Vec<u8>,
) -> bool {
    let Some((c0, off1)) = frame_at(msg, 0) else {
        return false;
    };
    if c0.len() < 12 || read_i32_le(c0, 0) != OP_MAP_GET {
        return false; // not MapGet
    }
    let corr = read_i64_le(c0, 4);
    let Some((name_b, off2)) = frame_at(msg, off1) else {
        return false;
    };
    let Some((key_b, _)) = frame_at(msg, off2) else {
        return false;
    };
    let Ok(name) = std::str::from_utf8(name_b) else {
        return false;
    };
    // RBAC: if the principal may not read this map, fall through to the normal
    // dispatch path, which emits the AccessControlException reply.
    if !principal.authorize(security::ResourceType::Map, name, security::Action::Read) {
        return false;
    }
    store.get_with(name, key_b, |v| encode_get_into(out, corr, v));
    true
}

pub(super) fn handle_map(
    msg_type: i32,
    req: &[Frame],
    rctx: ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let store = rctx.store();
    let cfg = rctx.cfg();
    let broker = rctx.broker();
    let schemas = rctx.schemas();
    match msg_type {
        // MapPut (65792) returns the previous value; MapSet (69376) is the same
        // store op with a void response — both carry TTL ms (<=0 means no expiry).
        t @ (OP_MAP_PUT | OP_MAP_SET) => {
            let Some(r) = map::decode_put(req) else {
                return Some(invalid_arg_response("Invalid MapPut/MapSet request"));
            };
            if cfg.verify_partition {
                let n = cfg.members.len().max(1) as i32;
                let computed = serialization::partition_id(&r.key, PARTITION_COUNT);
                let owner = computed % n;
                let status = if owner == cfg.self_index as i32 {
                    "OK"
                } else {
                    "MISMATCH"
                };
                crate::logging::log_debug!(
                    "server::handlers::map",
                    "partition verification",
                    status = status,
                    computed = computed,
                    owner = owner,
                    self_index = cfg.self_index,
                );
            }
            let ttl = if r.ttl > 0 { r.ttl as u64 } else { 0 };
            let el = broker.has_listeners(&r.name);
            let nc = broker.has_near_cache(&r.name);
            let Ok(old) = store.try_put_ttl(&r.name, r.key.clone(), r.value.clone(), ttl) else {
                return Some(vec![oom_error_response(rctx.corr)]);
            };
            if crate::sql_stream::has_active() {
                crate::sql_stream::on_map_put(&r.name, &r.key, &r.value, schemas);
            }
            if el {
                let etype = if old.is_some() {
                    map::UPDATED
                } else {
                    map::ADDED
                };
                broker.publish(
                    &r.name,
                    etype,
                    &r.key,
                    Some(&r.value),
                    old.as_deref(),
                    store.schemas(),
                );
            }
            if nc {
                broker.invalidate(&r.name, &r.key);
            }
            let resp = if t == OP_MAP_SET {
                empty_response(OP_MAP_SET + 1)
            } else {
                map::encode_put_response(old.as_deref())
            };
            let stamp = store.next_stamp();
            let partition = serialization::partition_id(&r.key, PARTITION_COUNT);
            Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                op_id: op,
                name: r.name,
                key: r.key,
                value: r.value,
                ttl_ms: ttl,
                stamp,
            }))
        }
        OP_MAP_GET => {
            let Some(r) = map::decode_get(req) else {
                return Some(invalid_arg_response("Invalid MapGet request"));
            };
            let v = store.get(&r.name, &r.key);
            Some(vec![map::encode_get_response(v.as_deref())])
        }
        OP_MAP_REMOVE => {
            let Some(r) = map::decode_get(req) else {
                return Some(invalid_arg_response("Invalid MapRemove request"));
            };
            let old = store.remove(&r.name, &r.key);
            if old.is_some() {
                if broker.has_listeners(&r.name) {
                    broker.publish(
                        &r.name,
                        map::REMOVED,
                        &r.key,
                        None,
                        old.as_deref(),
                        store.schemas(),
                    );
                }
                if broker.has_near_cache(&r.name) {
                    broker.invalidate(&r.name, &r.key);
                }
            }
            let resp = map::data_response(OP_MAP_REMOVE + 1, old.as_deref());
            let stamp = store.next_stamp();
            let partition = serialization::partition_id(&r.key, PARTITION_COUNT);
            Some(
                rctx.finish_partition(resp, partition, |op| Msg::BackupRemove {
                    op_id: op,
                    name: r.name,
                    key: r.key,
                    stamp,
                }),
            )
        }
        OP_MAP_DELETE => {
            let Some(r) = map::decode_get(req) else {
                return Some(invalid_arg_response("Invalid MapDelete request"));
            };
            let old = store.remove(&r.name, &r.key);
            if old.is_some() {
                if broker.has_listeners(&r.name) {
                    broker.publish(
                        &r.name,
                        map::REMOVED,
                        &r.key,
                        None,
                        old.as_deref(),
                        store.schemas(),
                    );
                }
                if broker.has_near_cache(&r.name) {
                    broker.invalidate(&r.name, &r.key);
                }
            }
            let resp = empty_response(OP_MAP_DELETE + 1);
            let stamp = store.next_stamp();
            let partition = serialization::partition_id(&r.key, PARTITION_COUNT);
            Some(
                rctx.finish_partition(resp, partition, |op| Msg::BackupRemove {
                    op_id: op,
                    name: r.name,
                    key: r.key,
                    stamp,
                }),
            )
        }
        OP_MAP_CONTAINS_KEY => {
            let Some(r) = map::decode_get(req) else {
                return Some(invalid_arg_response("Invalid MapContainsKey request"));
            };
            Some(vec![map::bool_response(
                OP_MAP_CONTAINS_KEY + 1,
                store.contains_key(&r.name, &r.key),
            )])
        }
        OP_MAP_CONTAINS_VALUE => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid MapContainsValue request"));
            };
            Some(vec![map::bool_response(
                OP_MAP_CONTAINS_VALUE + 1,
                store.contains_value(&name, &value),
            )])
        }
        OP_MAP_SIZE => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MapSize request"));
            };
            Some(vec![map::int_response(
                OP_MAP_SIZE + 1,
                store.size(&name) as i32,
            )])
        }
        OP_MAP_IS_EMPTY => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MapIsEmpty request"));
            };
            Some(vec![map::bool_response(
                OP_MAP_IS_EMPTY + 1,
                store.is_empty(&name),
            )])
        }
        OP_MAP_PUT_IF_ABSENT => {
            let Some(r) = map::decode_put(req) else {
                return Some(invalid_arg_response("Invalid MapPutIfAbsent request"));
            };
            let ttl = if r.ttl > 0 { r.ttl as u64 } else { 0 };
            let Ok(existing) =
                store.try_put_if_absent(&r.name, r.key.clone(), r.value.clone(), ttl)
            else {
                return Some(vec![oom_error_response(rctx.corr)]);
            };
            let resp = map::data_response(OP_MAP_PUT_IF_ABSENT + 1, existing.as_deref());
            if existing.is_none() {
                if crate::sql_stream::has_active() {
                    crate::sql_stream::on_map_put(&r.name, &r.key, &r.value, schemas);
                }
                if broker.has_listeners(&r.name) {
                    broker.publish(
                        &r.name,
                        map::ADDED,
                        &r.key,
                        Some(&r.value),
                        None,
                        store.schemas(),
                    );
                }
                if broker.has_near_cache(&r.name) {
                    broker.invalidate(&r.name, &r.key);
                }
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&r.key, PARTITION_COUNT);
                Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                    op_id: op,
                    name: r.name,
                    key: r.key,
                    value: r.value,
                    ttl_ms: ttl,
                    stamp,
                }))
            } else {
                Some(vec![resp])
            }
        }
        OP_MAP_REPLACE => {
            let Some(r) = map::decode_replace(req) else {
                return Some(invalid_arg_response("Invalid MapReplace request"));
            };
            let Ok(old) = store.try_replace(&r.name, r.key.clone(), r.value.clone()) else {
                return Some(vec![oom_error_response(rctx.corr)]);
            };
            let resp = map::data_response(OP_MAP_REPLACE + 1, old.as_deref());
            if old.is_some() {
                if crate::sql_stream::has_active() {
                    crate::sql_stream::on_map_put(&r.name, &r.key, &r.value, schemas);
                }
                if broker.has_listeners(&r.name) {
                    broker.publish(
                        &r.name,
                        map::UPDATED,
                        &r.key,
                        Some(&r.value),
                        old.as_deref(),
                        store.schemas(),
                    );
                }
                if broker.has_near_cache(&r.name) {
                    broker.invalidate(&r.name, &r.key);
                }
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&r.key, PARTITION_COUNT);
                Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                    op_id: op,
                    name: r.name,
                    key: r.key,
                    value: r.value,
                    ttl_ms: 0,
                    stamp,
                }))
            } else {
                Some(vec![resp])
            }
        }
        OP_MAP_CLEAR => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MapClear request"));
            };
            let el = broker.has_listeners(&name);
            let nc = broker.has_near_cache(&name);
            let has_backups = rctx.replicator().is_some_and(|r| r.has_backups());
            let cleared = if el || nc || has_backups {
                store.entries(&name)
            } else {
                Vec::new()
            };
            store.clear(&name);
            let mut backup_items = Vec::new();
            for (k, v) in cleared {
                if el {
                    broker.publish(&name, map::REMOVED, &k, None, Some(&v), store.schemas());
                }
                if nc {
                    broker.invalidate(&name, &k);
                }
                if has_backups {
                    backup_items.push(BackupItem::Remove {
                        name: name.clone(),
                        key: k,
                        stamp: store.next_stamp(),
                    });
                }
            }
            let resp = empty_response(OP_MAP_CLEAR + 1);
            Some(rctx.finish_batch(resp, backup_items))
        }
        OP_MAP_GET_ALL => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MapGetAll name"));
            };
            let Some(keys) = map::decode_data_list(req, 2) else {
                return Some(invalid_arg_response("Invalid MapGetAll key list"));
            };
            let entries = store.get_all(&name, &keys);
            Some(vec![map::encode_entry_list_response(
                OP_MAP_GET_ALL + 1,
                &entries,
            )])
        }
        OP_MAP_PUT_ALL => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MapPutAll name"));
            };
            let Some(entries) = map::decode_entry_list(req, 2) else {
                return Some(invalid_arg_response("Invalid MapPutAll entry list"));
            };
            let el = broker.has_listeners(&name);
            let nc = broker.has_near_cache(&name);
            let has_stream = crate::sql_stream::has_active();
            let has_backups = rctx.replicator().is_some_and(|r| r.has_backups());
            let mut backup_items = if has_backups {
                Vec::with_capacity(entries.len())
            } else {
                Vec::new()
            };
            for (k, v) in entries {
                let Ok(old) = store.try_put(&name, k.clone(), v.clone()) else {
                    if backup_items.is_empty() {
                        return Some(vec![oom_error_response(rctx.corr)]);
                    }
                    return Some(rctx.finish_batch(oom_error_response(rctx.corr), backup_items));
                };
                if has_stream {
                    crate::sql_stream::on_map_put(&name, &k, &v, schemas);
                }
                if el {
                    let etype = if old.is_some() {
                        map::UPDATED
                    } else {
                        map::ADDED
                    };
                    broker.publish(&name, etype, &k, Some(&v), old.as_deref(), store.schemas());
                }
                if nc {
                    broker.invalidate(&name, &k);
                }
                if has_backups {
                    backup_items.push(BackupItem::Put {
                        name: name.clone(),
                        key: k,
                        value: v,
                        ttl_ms: 0,
                        stamp: store.next_stamp(),
                    });
                }
            }
            let resp = empty_response(OP_MAP_PUT_ALL + 1);
            Some(rctx.finish_batch(resp, backup_items))
        }
        OP_MAP_KEY_SET => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MapKeySet request"));
            };
            let keys: Vec<Vec<u8>> = store.entries(&name).into_iter().map(|(k, _)| k).collect();
            Some(vec![map::encode_data_list_response(
                OP_MAP_KEY_SET + 1,
                &keys,
            )])
        }
        OP_MAP_VALUES => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MapValues request"));
            };
            let vals: Vec<Vec<u8>> = store.entries(&name).into_iter().map(|(_, v)| v).collect();
            Some(vec![map::encode_data_list_response(
                OP_MAP_VALUES + 1,
                &vals,
            )])
        }
        OP_MAP_ENTRY_SET => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MapEntrySet request"));
            };
            let entries = store.entries(&name);
            Some(vec![map::encode_entry_list_response(
                OP_MAP_ENTRY_SET + 1,
                &entries,
            )])
        }
        _ => None,
    }
}
