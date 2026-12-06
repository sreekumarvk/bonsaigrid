use crate::events::RmapListenerSpec;
use crate::handlers::{
    empty_response, invalid_arg_response, oom_error_response, uuid_response, BackupItem,
    ReplicationCtx, PARTITION_COUNT,
};
use codecs::cache::{
    self, CacheConfigHolder, ExpiryTtl, CACHE_EVENT_CREATED, CACHE_EVENT_REMOVED,
    CACHE_EVENT_UPDATED,
};
use codecs::{map, replicated_map};
use member::wire::Msg;
use protocol::frame::{read_message, write_message, Frame};
use protocol::primitives::initial_frame;
use security::optable::*;
use store::{EvictionPolicy, MapConfig, McAction, Store};

const CACHE_CFG_MAP: &str = "\u{1}cache_cfg";
const CACHE_EXPIRY_MAP: &str = "\u{1}cache_exp";

/// Namespace a ReplicatedMap so it doesn't collide with an IMap of the same name.
fn repl(name: &str) -> String {
    format!("\u{1}repl:{name}")
}

/// Namespace a JCache/ICache so it doesn't collide with an IMap or ReplicatedMap.
fn cache_store_name(name: &str) -> String {
    format!("\u{1}cache:{name}")
}

fn load_cache_config(store: &Store, name: &str) -> Option<CacheConfigHolder> {
    let bytes = store.get(CACHE_CFG_MAP, name.as_bytes())?;
    let (frames, _) = read_message(&bytes)?;
    cache::decode_cache_config_holder(&frames, 1).map(|(h, _)| h)
}

fn resolve_cache_expiry(
    store: &Store,
    cache_name: &str,
    op_expiry: Option<&[u8]>,
) -> Option<ExpiryTtl> {
    if let Some(raw) = op_expiry {
        if let Some(parsed) = cache::parse_expiry_policy(raw) {
            return Some(parsed);
        }
    }
    if let Some(exp_bytes) = store.get(CACHE_EXPIRY_MAP, cache_name.as_bytes()) {
        if let Some(parsed) = cache::parse_expiry_policy(&exp_bytes) {
            return Some(parsed);
        }
    }
    if let Some(cfg) = load_cache_config(store, cache_name) {
        if let Some(ref factory_bytes) = cfg.expiry_policy_factory {
            if let Some(parsed) = cache::parse_expiry_policy(factory_bytes) {
                return Some(parsed);
            }
        }
    }
    None
}

fn emit_cache_put_events(
    rctx: ReplicationCtx<'_>,
    c_name: &str,
    cache_name: &str,
    key: &[u8],
    value: &[u8],
    old: Option<&[u8]>,
) {
    let broker = rctx.broker();
    let schemas = rctx.schemas();
    if crate::sql_stream::has_active() {
        crate::sql_stream::on_map_put(c_name, key, value, schemas);
    }
    if broker.has_cache_listeners(c_name) {
        let etype = if old.is_some() {
            CACHE_EVENT_UPDATED
        } else {
            CACHE_EVENT_CREATED
        };
        broker.publish_cache(c_name, cache_name, etype, key, Some(value), old);
    }
    if broker.has_cache_near_cache(c_name) {
        broker.invalidate_cache(c_name, cache_name, key);
    }
}

fn emit_cache_remove_events(
    rctx: ReplicationCtx<'_>,
    c_name: &str,
    cache_name: &str,
    key: &[u8],
    old: Option<&[u8]>,
) {
    let broker = rctx.broker();
    if broker.has_cache_listeners(c_name) {
        broker.publish_cache(c_name, cache_name, CACHE_EVENT_REMOVED, key, None, old);
    }
    if broker.has_cache_near_cache(c_name) {
        broker.invalidate_cache(c_name, cache_name, key);
    }
}

fn cache_put_with_expiry(
    store: &Store,
    c_name: &str,
    key: Vec<u8>,
    value: Vec<u8>,
    expiry: Option<ExpiryTtl>,
) -> Result<(Option<Vec<u8>>, u64), store::MemoryLimitExceeded> {
    let create_ttl = expiry
        .and_then(|e| e.creation_ms.or(e.update_ms))
        .unwrap_or(0);
    let update_ttl = expiry
        .and_then(|e| e.update_ms.or(e.creation_ms))
        .unwrap_or(0);
    if create_ttl == update_ttl {
        let old = store.try_put_ttl(c_name, key, value, create_ttl)?;
        Ok((old, create_ttl))
    } else {
        store.try_execute_on_key(c_name, &key, |cur| {
            let ttl = if cur.is_some() {
                update_ttl
            } else {
                create_ttl
            };
            let old = cur.map(|b| b.to_vec());
            (McAction::Store(value, ttl), (old, ttl))
        })
    }
}

fn cache_get_with_expiry(
    store: &Store,
    c_name: &str,
    key: &[u8],
    expiry: Option<ExpiryTtl>,
) -> Option<Vec<u8>> {
    let val = store.get(c_name, key)?;
    if let Some(access_ttl) = expiry.and_then(|e| e.access_ms) {
        store.touch_ttl(c_name, key, access_ttl);
    }
    Some(val)
}

pub(super) fn handle_cache_rmap(
    msg_type: i32,
    req: &[Frame],
    rctx: ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let store = rctx.store();
    let broker = rctx.broker();
    let schemas = rctx.schemas();
    let conn_id = rctx.conn_id;
    let corr = rctx.corr;
    match msg_type {
        // ---- JCache / ICache (isolated in Store under `\u{1}cache:{name}`) ----
        OP_CACHE_GET => {
            let Some(req_dec) = cache::decode_cache_get_with_expiry(req) else {
                return Some(invalid_arg_response("Invalid CacheGet request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let expiry =
                resolve_cache_expiry(store, &req_dec.name, req_dec.expiry_policy.as_deref());
            let val = cache_get_with_expiry(store, &c_name, &req_dec.key, expiry);
            Some(vec![cache::encode_cache_get_response(val.as_deref())])
        }
        OP_CACHE_PUT => {
            let Some(req_dec) = cache::decode_cache_put_with_expiry(req) else {
                return Some(invalid_arg_response("Invalid CachePut request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let expiry =
                resolve_cache_expiry(store, &req_dec.name, req_dec.expiry_policy.as_deref());
            let Ok((old, ttl_ms)) = cache_put_with_expiry(
                store,
                &c_name,
                req_dec.key.clone(),
                req_dec.value.clone(),
                expiry,
            ) else {
                return Some(vec![oom_error_response(corr)]);
            };
            emit_cache_put_events(
                rctx,
                &c_name,
                &req_dec.name,
                &req_dec.key,
                &req_dec.value,
                old.as_deref(),
            );
            let resp =
                cache::encode_cache_put_response(if req_dec.get { old.as_deref() } else { None });
            let stamp = store.next_stamp();
            let partition = serialization::partition_id(&req_dec.key, PARTITION_COUNT);
            Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                op_id: op,
                name: c_name,
                key: req_dec.key,
                value: req_dec.value,
                ttl_ms,
                stamp,
            }))
        }
        OP_CACHE_PUT_IF_ABSENT => {
            let Some(req_dec) = cache::decode_put_if_absent(req) else {
                return Some(invalid_arg_response("Invalid CachePutIfAbsent request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let expiry =
                resolve_cache_expiry(store, &req_dec.name, req_dec.expiry_policy.as_deref());
            let ttl_ms = expiry
                .and_then(|e| e.creation_ms.or(e.update_ms))
                .unwrap_or(0);
            let value_for_action = req_dec.value.clone();
            let Ok(inserted) = store.try_execute_on_key(&c_name, &req_dec.key, |cur| {
                if cur.is_some() {
                    (McAction::Keep, false)
                } else {
                    (McAction::Store(value_for_action, ttl_ms), true)
                }
            }) else {
                return Some(vec![oom_error_response(corr)]);
            };
            let resp = cache::encode_bool_response(OP_CACHE_PUT_IF_ABSENT + 1, inserted);
            if inserted {
                emit_cache_put_events(
                    rctx,
                    &c_name,
                    &req_dec.name,
                    &req_dec.key,
                    &req_dec.value,
                    None,
                );
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&req_dec.key, PARTITION_COUNT);
                Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                    op_id: op,
                    name: c_name,
                    key: req_dec.key,
                    value: req_dec.value,
                    ttl_ms,
                    stamp,
                }))
            } else {
                Some(vec![resp])
            }
        }
        OP_CACHE_PUT_ALL => {
            let Some(req_dec) = cache::decode_put_all(req) else {
                return Some(invalid_arg_response("Invalid CachePutAll request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let expiry =
                resolve_cache_expiry(store, &req_dec.name, req_dec.expiry_policy.as_deref());
            let mut backup_items = Vec::with_capacity(req_dec.entries.len());
            for (k, v) in req_dec.entries {
                let Ok((old, ttl_ms)) =
                    cache_put_with_expiry(store, &c_name, k.clone(), v.clone(), expiry)
                else {
                    if backup_items.is_empty() {
                        return Some(vec![oom_error_response(corr)]);
                    }
                    return Some(rctx.finish_batch(oom_error_response(corr), backup_items));
                };
                emit_cache_put_events(rctx, &c_name, &req_dec.name, &k, &v, old.as_deref());
                backup_items.push(BackupItem::Put {
                    name: c_name.clone(),
                    key: k,
                    value: v,
                    ttl_ms,
                    stamp: store.next_stamp(),
                });
            }
            let resp = cache::encode_empty_response(OP_CACHE_PUT_ALL + 1);
            Some(rctx.finish_batch(resp, backup_items))
        }
        OP_CACHE_GET_ALL => {
            let Some(req_dec) = cache::decode_get_all(req) else {
                return Some(invalid_arg_response("Invalid CacheGetAll request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let expiry =
                resolve_cache_expiry(store, &req_dec.name, req_dec.expiry_policy.as_deref());
            let mut out = Vec::new();
            for k in req_dec.keys {
                if let Some(v) = cache_get_with_expiry(store, &c_name, &k, expiry) {
                    out.push((k, v));
                }
            }
            Some(vec![map::encode_entry_list_response(
                OP_CACHE_GET_ALL + 1,
                &out,
            )])
        }
        OP_CACHE_REMOVE => {
            let Some(req_dec) = cache::decode_cache_remove_full(req) else {
                return Some(invalid_arg_response("Invalid CacheRemove request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let (removed, old) = if let Some(expected_val) = req_dec.current_value {
                match store.try_execute_on_key(&c_name, &req_dec.key, |cur| {
                    if cur == Some(expected_val.as_slice()) {
                        (McAction::Remove, (true, cur.map(|b| b.to_vec())))
                    } else {
                        (McAction::Keep, (false, None))
                    }
                }) {
                    Ok(res) => res,
                    Err(_) => return Some(vec![oom_error_response(corr)]),
                }
            } else {
                let old = store.remove(&c_name, &req_dec.key);
                (old.is_some(), old)
            };
            let resp = cache::encode_cache_remove_response(removed);
            if removed {
                emit_cache_remove_events(
                    rctx,
                    &c_name,
                    &req_dec.name,
                    &req_dec.key,
                    old.as_deref(),
                );
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&req_dec.key, PARTITION_COUNT);
                Some(
                    rctx.finish_partition(resp, partition, |op| Msg::BackupRemove {
                        op_id: op,
                        name: c_name,
                        key: req_dec.key,
                        stamp,
                    }),
                )
            } else {
                Some(vec![resp])
            }
        }
        OP_CACHE_GET_AND_REMOVE => {
            let Some((name, key, _cid)) = cache::decode_get_and_remove(req) else {
                return Some(invalid_arg_response("Invalid CacheGetAndRemove request"));
            };
            let c_name = cache_store_name(&name);
            let old = store.remove(&c_name, &key);
            let resp =
                cache::encode_nullable_data_response(OP_CACHE_GET_AND_REMOVE + 1, old.as_deref());
            if old.is_some() {
                emit_cache_remove_events(rctx, &c_name, &name, &key, old.as_deref());
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&key, PARTITION_COUNT);
                Some(
                    rctx.finish_partition(resp, partition, |op| Msg::BackupRemove {
                        op_id: op,
                        name: c_name,
                        key,
                        stamp,
                    }),
                )
            } else {
                Some(vec![resp])
            }
        }
        OP_CACHE_GET_AND_REPLACE => {
            let Some(req_dec) = cache::decode_get_and_replace(req) else {
                return Some(invalid_arg_response("Invalid CacheGetAndReplace request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let expiry =
                resolve_cache_expiry(store, &req_dec.name, req_dec.expiry_policy.as_deref());
            let ttl_ms = expiry
                .and_then(|e| e.update_ms.or(e.creation_ms))
                .unwrap_or(0);
            let val_clone = req_dec.value.clone();
            let Ok(old) = store.try_execute_on_key(&c_name, &req_dec.key, |cur| match cur {
                Some(prev) => (McAction::Store(val_clone, ttl_ms), Some(prev.to_vec())),
                None => (McAction::Keep, None),
            }) else {
                return Some(vec![oom_error_response(corr)]);
            };
            let resp =
                cache::encode_nullable_data_response(OP_CACHE_GET_AND_REPLACE + 1, old.as_deref());
            if old.is_some() {
                emit_cache_put_events(
                    rctx,
                    &c_name,
                    &req_dec.name,
                    &req_dec.key,
                    &req_dec.value,
                    old.as_deref(),
                );
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&req_dec.key, PARTITION_COUNT);
                Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                    op_id: op,
                    name: c_name,
                    key: req_dec.key,
                    value: req_dec.value,
                    ttl_ms,
                    stamp,
                }))
            } else {
                Some(vec![resp])
            }
        }
        OP_CACHE_REPLACE => {
            let Some(req_dec) = cache::decode_replace(req) else {
                return Some(invalid_arg_response("Invalid CacheReplace request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let expiry =
                resolve_cache_expiry(store, &req_dec.name, req_dec.expiry_policy.as_deref());
            let ttl_ms = expiry
                .and_then(|e| e.update_ms.or(e.creation_ms))
                .unwrap_or(0);
            let expected = req_dec.old_value;
            let new_val_clone = req_dec.new_value.clone();
            let Ok(replaced_old) =
                store.try_execute_on_key(&c_name, &req_dec.key, |cur| match cur {
                    Some(prev) => {
                        let matched = match expected.as_deref() {
                            None => true,
                            Some(exp) => prev == exp,
                        };
                        if matched {
                            (McAction::Store(new_val_clone, ttl_ms), Some(prev.to_vec()))
                        } else {
                            (McAction::Keep, None)
                        }
                    }
                    None => (McAction::Keep, None),
                })
            else {
                return Some(vec![oom_error_response(corr)]);
            };
            let resp =
                cache::encode_nullable_data_response(OP_CACHE_REPLACE + 1, replaced_old.as_deref());
            if replaced_old.is_some() {
                emit_cache_put_events(
                    rctx,
                    &c_name,
                    &req_dec.name,
                    &req_dec.key,
                    &req_dec.new_value,
                    replaced_old.as_deref(),
                );
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&req_dec.key, PARTITION_COUNT);
                Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                    op_id: op,
                    name: c_name,
                    key: req_dec.key,
                    value: req_dec.new_value,
                    ttl_ms,
                    stamp,
                }))
            } else {
                Some(vec![resp])
            }
        }
        OP_CACHE_CONTAINS_KEY => {
            let Some((name, key)) = cache::decode_contains_key(req) else {
                return Some(invalid_arg_response("Invalid CacheContainsKey request"));
            };
            let c_name = cache_store_name(&name);
            Some(vec![cache::encode_bool_response(
                OP_CACHE_CONTAINS_KEY + 1,
                store.contains_key(&c_name, &key),
            )])
        }
        OP_CACHE_SIZE => {
            let Some(name) = cache::decode_name_only(req) else {
                return Some(invalid_arg_response("Invalid CacheSize request"));
            };
            let c_name = cache_store_name(&name);
            Some(vec![cache::encode_int_response(
                OP_CACHE_SIZE + 1,
                store.size(&c_name) as i32,
            )])
        }
        OP_CACHE_CLEAR => {
            let Some(name) = cache::decode_name_only(req) else {
                return Some(invalid_arg_response("Invalid CacheClear request"));
            };
            let c_name = cache_store_name(&name);
            let nc = broker.has_cache_near_cache(&c_name);
            let has_backups = rctx.replicator().is_some_and(|rep| rep.has_backups());
            let cleared = if nc || has_backups {
                store.entries(&c_name)
            } else {
                Vec::new()
            };
            store.clear(&c_name);
            let mut backup_items = Vec::new();
            for (k, _) in cleared {
                if nc {
                    broker.invalidate_cache(&c_name, &name, &k);
                }
                if has_backups {
                    backup_items.push(BackupItem::Remove {
                        name: c_name.clone(),
                        key: k,
                        stamp: store.next_stamp(),
                    });
                }
            }
            let resp = cache::encode_empty_response(OP_CACHE_CLEAR + 1);
            Some(rctx.finish_batch(resp, backup_items))
        }
        OP_CACHE_REMOVE_ALL_KEYS => {
            let Some((name, keys, _cid)) = cache::decode_remove_all_keys(req) else {
                return Some(invalid_arg_response("Invalid CacheRemoveAllKeys request"));
            };
            let c_name = cache_store_name(&name);
            let mut backup_items = Vec::new();
            for k in keys {
                if let Some(old) = store.remove(&c_name, &k) {
                    emit_cache_remove_events(rctx, &c_name, &name, &k, Some(&old));
                    backup_items.push(BackupItem::Remove {
                        name: c_name.clone(),
                        key: k,
                        stamp: store.next_stamp(),
                    });
                }
            }
            let resp = cache::encode_empty_response(OP_CACHE_REMOVE_ALL_KEYS + 1);
            Some(rctx.finish_batch(resp, backup_items))
        }
        OP_CACHE_REMOVE_ALL => {
            let Some((name, _cid)) = cache::decode_remove_all(req) else {
                return Some(invalid_arg_response("Invalid CacheRemoveAll request"));
            };
            let c_name = cache_store_name(&name);
            let entries = store.entries(&c_name);
            store.clear(&c_name);
            let mut backup_items = Vec::with_capacity(entries.len());
            for (k, old) in entries {
                emit_cache_remove_events(rctx, &c_name, &name, &k, Some(&old));
                backup_items.push(BackupItem::Remove {
                    name: c_name.clone(),
                    key: k,
                    stamp: store.next_stamp(),
                });
            }
            let resp = cache::encode_empty_response(OP_CACHE_REMOVE_ALL + 1);
            Some(rctx.finish_batch(resp, backup_items))
        }
        OP_CACHE_CREATE_CONFIG => {
            let Some((_create_others, holder)) = cache::decode_create_config(req) else {
                return Some(invalid_arg_response("Invalid CacheCreateConfig request"));
            };
            let mut frames = vec![initial_frame(vec![0u8; 13])];
            cache::encode_cache_config_holder_frames(&holder, &mut frames);
            let cfg_bytes = write_message(&frames);
            let cfg_key = holder.name.as_bytes().to_vec();
            if store
                .try_put(CACHE_CFG_MAP, cfg_key.clone(), cfg_bytes.clone())
                .is_err()
            {
                return Some(vec![oom_error_response(corr)]);
            }
            let mut max_size = 0usize;
            let mut eviction_policy = EvictionPolicy::None;
            if let Some(ref ev) = holder.eviction_config {
                if ev.size > 0 {
                    max_size = ev.size as usize;
                    eviction_policy = if ev.eviction_policy.eq_ignore_ascii_case("LFU") {
                        EvictionPolicy::Lfu
                    } else if ev.eviction_policy.eq_ignore_ascii_case("NONE") {
                        EvictionPolicy::None
                    } else {
                        EvictionPolicy::Lru
                    };
                }
            }
            let max_idle_ms = holder
                .expiry_policy_factory
                .as_deref()
                .and_then(cache::parse_expiry_policy)
                .and_then(|e| e.access_ms)
                .unwrap_or(0);
            if max_size > 0 || max_idle_ms > 0 {
                store.set_config(
                    &cache_store_name(&holder.name),
                    MapConfig {
                        max_size,
                        eviction_policy,
                        max_idle_ms,
                    },
                );
            }
            let resp =
                cache::encode_cache_config_response(OP_CACHE_CREATE_CONFIG + 1, Some(&holder));
            let stamp = store.next_stamp();
            let partition = serialization::partition_id(&cfg_key, PARTITION_COUNT);
            Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                op_id: op,
                name: CACHE_CFG_MAP.to_string(),
                key: cfg_key,
                value: cfg_bytes,
                ttl_ms: 0,
                stamp,
            }))
        }
        OP_CACHE_GET_CONFIG => {
            let Some((name, simple_name)) = cache::decode_get_config(req) else {
                return Some(invalid_arg_response("Invalid CacheGetConfig request"));
            };
            let holder = load_cache_config(store, &name)
                .or_else(|| load_cache_config(store, &simple_name))
                .unwrap_or_else(|| CacheConfigHolder::default_for(&name, &simple_name));
            Some(vec![cache::encode_cache_config_response(
                OP_CACHE_GET_CONFIG + 1,
                Some(&holder),
            )])
        }
        OP_CACHE_DESTROY => {
            let Some(name) = cache::decode_name_only(req) else {
                return Some(invalid_arg_response("Invalid CacheDestroy request"));
            };
            let c_name = cache_store_name(&name);
            let entries = store.entries(&c_name);
            store.clear(&c_name);
            store.set_config(&c_name, MapConfig::default());
            let _ = store.remove(CACHE_CFG_MAP, name.as_bytes());
            let _ = store.remove(CACHE_EXPIRY_MAP, name.as_bytes());
            broker.clear_cache_listeners(&c_name);
            let mut backup_items = Vec::with_capacity(entries.len() + 2);
            for (k, _) in entries {
                backup_items.push(BackupItem::Remove {
                    name: c_name.clone(),
                    key: k,
                    stamp: store.next_stamp(),
                });
            }
            backup_items.push(BackupItem::Remove {
                name: CACHE_CFG_MAP.to_string(),
                key: name.as_bytes().to_vec(),
                stamp: store.next_stamp(),
            });
            backup_items.push(BackupItem::Remove {
                name: CACHE_EXPIRY_MAP.to_string(),
                key: name.as_bytes().to_vec(),
                stamp: store.next_stamp(),
            });
            let resp = cache::encode_empty_response(OP_CACHE_DESTROY + 1);
            Some(rctx.finish_batch(resp, backup_items))
        }
        OP_CACHE_ITERATE => {
            let Some(req_dec) = cache::decode_iterate_request(req) else {
                return Some(invalid_arg_response("Invalid CacheIterate request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let mut entries = store.entries(&c_name);
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            let start = req_dec
                .pointers
                .first()
                .map_or(0usize, |&(_, idx)| idx.max(0) as usize)
                .min(entries.len());
            let batch = req_dec.batch.max(1) as usize;
            let end = start.saturating_add(batch).min(entries.len());
            let keys: Vec<Vec<u8>> = entries[start..end].iter().map(|(k, _)| k.clone()).collect();
            let next_ptrs = if end < entries.len() {
                vec![(0i32, end as i32)]
            } else {
                Vec::new()
            };
            Some(vec![cache::encode_iterate_keys_response(&next_ptrs, &keys)])
        }
        OP_CACHE_ITERATE_ENTRIES => {
            let Some(req_dec) = cache::decode_iterate_request(req) else {
                return Some(invalid_arg_response("Invalid CacheIterateEntries request"));
            };
            let c_name = cache_store_name(&req_dec.name);
            let mut entries = store.entries(&c_name);
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            let start = req_dec
                .pointers
                .first()
                .map_or(0usize, |&(_, idx)| idx.max(0) as usize)
                .min(entries.len());
            let batch = req_dec.batch.max(1) as usize;
            let end = start.saturating_add(batch).min(entries.len());
            let slice = &entries[start..end];
            let next_ptrs = if end < entries.len() {
                vec![(0i32, end as i32)]
            } else {
                Vec::new()
            };
            Some(vec![cache::encode_iterate_entries_response(
                &next_ptrs, slice,
            )])
        }
        OP_CACHE_ADD_ENTRY_LISTENER => {
            let Some((name, _local_only)) = cache::decode_add_entry_listener(req) else {
                return Some(invalid_arg_response(
                    "Invalid CacheAddEntryListener request",
                ));
            };
            let reg_id = broker.register_cache_listener(&cache_store_name(&name), conn_id, corr);
            Some(vec![uuid_response(OP_CACHE_ADD_ENTRY_LISTENER + 1, reg_id)])
        }
        OP_CACHE_REMOVE_ENTRY_LISTENER => {
            let Some((name, reg_id)) = cache::decode_remove_listener(req) else {
                return Some(invalid_arg_response(
                    "Invalid CacheRemoveEntryListener request",
                ));
            };
            let removed =
                reg_id.is_some_and(|id| broker.remove_cache_listener(&cache_store_name(&name), id));
            Some(vec![cache::encode_bool_response(
                OP_CACHE_REMOVE_ENTRY_LISTENER + 1,
                removed,
            )])
        }
        OP_CACHE_LISTENER_REGISTRATION => {
            let Some(req_dec) = cache::decode_listener_registration(req) else {
                return Some(invalid_arg_response(
                    "Invalid CacheListenerRegistration request",
                ));
            };
            let c_name = cache_store_name(&req_dec.name);
            let reg_id = req_dec.uuid.unwrap_or((3, 3));
            if req_dec.should_register {
                broker.register_cache_listener_with_id(&c_name, reg_id, conn_id, corr);
            } else {
                broker.remove_cache_listener(&c_name, reg_id);
            }
            Some(vec![cache::encode_empty_response(
                OP_CACHE_LISTENER_REGISTRATION + 1,
            )])
        }
        OP_CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER => {
            let Some((name, _local_only)) = cache::decode_add_near_cache_invalidation_listener(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid CacheAddNearCacheInvalidationListener request",
                ));
            };
            let reg_id = broker.register_cache_near_cache(&cache_store_name(&name), conn_id, corr);
            Some(vec![uuid_response(
                OP_CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER + 1,
                reg_id,
            )])
        }
        OP_CACHE_REMOVE_INVALIDATION_LISTENER => {
            let Some((name, reg_id)) = cache::decode_remove_listener(req) else {
                return Some(invalid_arg_response(
                    "Invalid CacheRemoveInvalidationListener request",
                ));
            };
            let removed = reg_id
                .is_some_and(|id| broker.remove_cache_near_cache(&cache_store_name(&name), id));
            Some(vec![cache::encode_bool_response(
                OP_CACHE_REMOVE_INVALIDATION_LISTENER + 1,
                removed,
            )])
        }
        OP_CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA => {
            let Some(_req_dec) = cache::decode_fetch_near_cache_metadata(req) else {
                return Some(invalid_arg_response(
                    "Invalid CacheFetchNearCacheInvalidationMetadata request",
                ));
            };
            Some(vec![cache::encode_fetch_near_cache_metadata_response(
                &[],
                &[],
            )])
        }
        OP_CACHE_SET_EXPIRY_POLICY => {
            let Some((name, keys, policy_bytes)) = cache::decode_set_expiry_policy(req) else {
                return Some(invalid_arg_response("Invalid CacheSetExpiryPolicy request"));
            };
            let c_name = cache_store_name(&name);
            let ttl_ms = cache::parse_expiry_ttl_ms(&policy_bytes).unwrap_or(0);
            if keys.is_empty() {
                let exp_key = name.as_bytes().to_vec();
                if store
                    .try_put(CACHE_EXPIRY_MAP, exp_key.clone(), policy_bytes.clone())
                    .is_err()
                {
                    return Some(vec![oom_error_response(corr)]);
                }
                let stamp = store.next_stamp();
                let partition = serialization::partition_id(&exp_key, PARTITION_COUNT);
                let resp = cache::encode_bool_response(OP_CACHE_SET_EXPIRY_POLICY + 1, true);
                return Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                    op_id: op,
                    name: CACHE_EXPIRY_MAP.to_string(),
                    key: exp_key,
                    value: policy_bytes,
                    ttl_ms: 0,
                    stamp,
                }));
            }
            for k in &keys {
                let _ = store.update_ttl_if_present(&c_name, k, ttl_ms);
            }
            let has_backups = rctx.replicator().is_some_and(|rep| rep.has_backups());
            let mut backup_items = Vec::new();
            if has_backups {
                for k in keys {
                    if let Some(v) = store.get(&c_name, &k) {
                        backup_items.push(BackupItem::Put {
                            name: c_name.clone(),
                            key: k,
                            value: v,
                            ttl_ms,
                            stamp: store.next_stamp(),
                        });
                    }
                }
            }
            let resp = cache::encode_bool_response(OP_CACHE_SET_EXPIRY_POLICY + 1, true);
            Some(rctx.finish_batch(resp, backup_items))
        }
        // ---- ReplicatedMap (namespaced in Store with WAL/WAN + replication parity) ----
        OP_REPLICATED_MAP_PUT => {
            let Some(req_dec) = replicated_map::decode_put(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapPut request"));
            };
            let ttl_ms = if req_dec.ttl > 0 {
                req_dec.ttl as u64
            } else {
                0
            };
            let r = repl(&req_dec.name);
            let Ok(old) = store.try_put_ttl(&r, req_dec.key.clone(), req_dec.value.clone(), ttl_ms)
            else {
                return Some(vec![oom_error_response(corr)]);
            };
            if broker.has_rmap_listeners(&r) {
                let etype = if old.is_some() {
                    map::UPDATED
                } else {
                    map::ADDED
                };
                broker.publish_rmap(
                    &r,
                    etype,
                    &req_dec.key,
                    Some(&req_dec.value),
                    old.as_deref(),
                    schemas,
                );
            }
            if broker.has_near_cache(&r) {
                broker.invalidate(&r, &req_dec.key);
            }
            let resp = map::data_response(OP_REPLICATED_MAP_PUT + 1, old.as_deref());
            let stamp = store.next_stamp();
            let partition = serialization::partition_id(&req_dec.key, PARTITION_COUNT);
            Some(rctx.finish_partition(resp, partition, |op| Msg::BackupPut {
                op_id: op,
                name: r,
                key: req_dec.key,
                value: req_dec.value,
                ttl_ms,
                stamp,
            }))
        }
        OP_REPLICATED_MAP_PUT_ALL => {
            let Some((name, entries)) = replicated_map::decode_put_all(req) else {
                return Some(invalid_arg_response("Invalid ReplicatedMapPutAll request"));
            };
            let r = repl(&name);
            let mut backup_items = Vec::with_capacity(entries.len());
            for (k, v) in entries {
                let Ok(old) = store.try_put(&r, k.clone(), v.clone()) else {
                    if backup_items.is_empty() {
                        return Some(vec![oom_error_response(corr)]);
                    }
                    return Some(rctx.finish_batch(oom_error_response(corr), backup_items));
                };
                if broker.has_rmap_listeners(&r) {
                    let etype = if old.is_some() {
                        map::UPDATED
                    } else {
                        map::ADDED
                    };
                    broker.publish_rmap(&r, etype, &k, Some(&v), old.as_deref(), schemas);
                }
                if broker.has_near_cache(&r) {
                    broker.invalidate(&r, &k);
                }
                backup_items.push(BackupItem::Put {
                    name: r.clone(),
                    key: k,
                    value: v,
                    ttl_ms: 0,
                    stamp: store.next_stamp(),
                });
            }
            let resp = empty_response(OP_REPLICATED_MAP_PUT_ALL + 1);
            Some(rctx.finish_batch(resp, backup_items))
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
                if broker.has_rmap_listeners(&r) {
                    broker.publish_rmap(&r, map::REMOVED, &k, None, old.as_deref(), schemas);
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
            let el = broker.has_rmap_listeners(&r);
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
                    broker.publish_rmap(&r, map::REMOVED, &k, None, Some(&v), schemas);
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
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE => {
            let Some((name, key, pred, _local_only)) =
                replicated_map::decode_add_entry_listener_to_key_with_predicate(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapAddEntryListenerToKeyWithPredicate request",
                ));
            };
            let reg_id = broker.register_rmap_listener(
                &repl(&name),
                RmapListenerSpec {
                    conn_id,
                    corr,
                    event_msg_type:
                        replicated_map::REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE_EVENT,
                    include_value: true,
                    key: Some(key),
                    predicate_data: Some(&pred),
                },
            );
            Some(vec![uuid_response(
                OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE + 1,
                reg_id,
            )])
        }
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE => {
            let Some((name, pred, _local_only)) =
                replicated_map::decode_add_entry_listener_with_predicate(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapAddEntryListenerWithPredicate request",
                ));
            };
            let reg_id = broker.register_rmap_listener(
                &repl(&name),
                RmapListenerSpec {
                    conn_id,
                    corr,
                    event_msg_type:
                        replicated_map::REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE_EVENT,
                    include_value: true,
                    key: None,
                    predicate_data: Some(&pred),
                },
            );
            Some(vec![uuid_response(
                OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE + 1,
                reg_id,
            )])
        }
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY => {
            let Some((name, key, _local_only)) =
                replicated_map::decode_add_entry_listener_to_key(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapAddEntryListenerToKey request",
                ));
            };
            let reg_id = broker.register_rmap_listener(
                &repl(&name),
                RmapListenerSpec {
                    conn_id,
                    corr,
                    event_msg_type: replicated_map::REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_EVENT,
                    include_value: true,
                    key: Some(key),
                    predicate_data: None,
                },
            );
            Some(vec![uuid_response(
                OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY + 1,
                reg_id,
            )])
        }
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER => {
            let Some((name, _local_only)) = replicated_map::decode_add_entry_listener(req) else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapAddEntryListener request",
                ));
            };
            let reg_id = broker.register_rmap_listener(
                &repl(&name),
                RmapListenerSpec {
                    conn_id,
                    corr,
                    event_msg_type: replicated_map::REPLICATED_MAP_ADD_ENTRY_LISTENER_EVENT,
                    include_value: true,
                    key: None,
                    predicate_data: None,
                },
            );
            Some(vec![uuid_response(
                OP_REPLICATED_MAP_ADD_ENTRY_LISTENER + 1,
                reg_id,
            )])
        }
        OP_REPLICATED_MAP_REMOVE_ENTRY_LISTENER => {
            let Some((name, reg_id)) = replicated_map::decode_remove_entry_listener(req) else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapRemoveEntryListener request",
                ));
            };
            let removed = reg_id.is_some_and(|id| broker.remove_rmap_listener(&repl(&name), id));
            Some(vec![map::bool_response(
                OP_REPLICATED_MAP_REMOVE_ENTRY_LISTENER + 1,
                removed,
            )])
        }
        OP_REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER => {
            let Some((name, include_value, _local_only)) =
                replicated_map::decode_add_near_cache_entry_listener(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid ReplicatedMapAddNearCacheEntryListener request",
                ));
            };
            let reg_id = broker.register_rmap_listener(
                &repl(&name),
                RmapListenerSpec {
                    conn_id,
                    corr,
                    event_msg_type:
                        replicated_map::REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER_EVENT,
                    include_value,
                    key: None,
                    predicate_data: None,
                },
            );
            Some(vec![uuid_response(
                OP_REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER + 1,
                reg_id,
            )])
        }
        _ => None,
    }
}
