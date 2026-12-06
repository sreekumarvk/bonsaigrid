use crate::events::RbWaiter;
use crate::handlers::{
    empty_response, error_response, invalid_arg_response, oom_error_response, uuid_response,
    ReplicationCtx, PARTITION_COUNT,
};
use codecs::{map, topic_rb};
use member::wire::Msg;
use protocol::fixed::{try_read_i32_le, try_read_i64_le};
use protocol::frame::Frame;
use security::optable::*;
use store::Store;

/// Finalize a MultiMap mutation: synchronously replicate `(name, key)` value-set
/// (plus WAL sync persistence gate if active) to the backups of the key's partition.
fn mm_reply(
    name: String,
    key: Vec<u8>,
    resp: Vec<Frame>,
    store: &Store,
    rctx: ReplicationCtx<'_>,
) -> Vec<Vec<Frame>> {
    let partition = serialization::partition_id(&key, PARTITION_COUNT);
    let values = store.mm_get(&name, &key);
    rctx.finish_partition(resp, partition, move |op| Msg::BackupMm {
        op_id: op,
        name,
        key,
        values,
    })
}

/// Finalize an auxiliary-structure mutation: replicate the structure's partition
/// state to backups (plus WAL sync persistence gate if active).
fn aux_reply(
    name: &str,
    resp: Vec<Frame>,
    store: &Store,
    rctx: ReplicationCtx<'_>,
) -> Vec<Vec<Frame>> {
    let partition = store::partition_for_name(name, PARTITION_COUNT);
    let payload = store.aux_state_for_partition(partition, PARTITION_COUNT);
    rctx.finish_partition(resp, partition, move |op| Msg::BackupState {
        op_id: op,
        partition,
        payload,
    })
}

pub(super) fn handle_aux(
    msg_type: i32,
    req: &[Frame],
    rctx: ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let conn_id = rctx.conn_id;
    let corr = rctx.corr;
    let store = rctx.store();
    let cfg = rctx.cfg();
    let broker = rctx.broker();
    let self_uuid = cfg.resolved_self_uuid();
    match msg_type {
        // ---- Topic (pub/sub) ----
        OP_TOPIC_PUBLISH => {
            let Some((name, message)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid TopicPublish request"));
            };
            broker.publish_topic(&name, &message);
            Some(vec![empty_response(OP_TOPIC_PUBLISH + 1)])
        }
        OP_TOPIC_ADD_MESSAGE_LISTENER => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid TopicListener request"));
            };
            let reg_id = broker.register_topic_with_id(&name, conn_id, corr);
            Some(vec![uuid_response(
                OP_TOPIC_ADD_MESSAGE_LISTENER + 1,
                reg_id,
            )])
        }
        OP_TOPIC_REMOVE_MESSAGE_LISTENER => {
            let Some((name, reg_id)) = topic_rb::decode_topic_remove_message_listener(req) else {
                return Some(invalid_arg_response(
                    "Invalid TopicRemoveMessageListener request",
                ));
            };
            let removed = reg_id.is_some_and(|id| broker.remove_topic_listener(&name, id));
            Some(vec![map::bool_response(
                OP_TOPIC_REMOVE_MESSAGE_LISTENER + 1,
                removed,
            )])
        }
        OP_TOPIC_PUBLISH_ALL => {
            let Some((name, items)) = topic_rb::decode_topic_publish_all(req) else {
                return Some(invalid_arg_response("Invalid TopicPublishAll request"));
            };
            for item in &items {
                broker.publish_topic(&name, item);
            }
            Some(vec![empty_response(OP_TOPIC_PUBLISH_ALL + 1)])
        }
        // ---- Distributed Set ----
        OP_SET_ADD => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid SetAdd request"));
            };
            let Ok(added) = store.try_set_add(&name, value) else {
                return Some(vec![oom_error_response(corr)]);
            };
            let r = map::bool_response(OP_SET_ADD + 1, added);
            Some(aux_reply(&name, r, store, rctx))
        }
        OP_SET_REMOVE => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid SetRemove request"));
            };
            let r = map::bool_response(OP_SET_REMOVE + 1, store.set_remove(&name, &value));
            Some(aux_reply(&name, r, store, rctx))
        }
        OP_SET_CONTAINS => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid SetContains request"));
            };
            Some(vec![map::bool_response(
                OP_SET_CONTAINS + 1,
                store.set_contains(&name, &value),
            )])
        }
        OP_SET_SIZE => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid SetSize request"));
            };
            Some(vec![map::int_response(
                OP_SET_SIZE + 1,
                store.set_size(&name) as i32,
            )])
        }
        OP_SET_GET_ALL => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid SetGetAll request"));
            };
            Some(vec![map::encode_data_list_response(
                OP_SET_GET_ALL + 1,
                &store.set_get_all(&name),
            )])
        }
        OP_SET_CLEAR => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid SetClear request"));
            };
            store.set_clear(&name);
            Some(aux_reply(
                &name,
                empty_response(OP_SET_CLEAR + 1),
                store,
                rctx,
            ))
        }
        // ---- MultiMap (Set semantics) ----
        OP_MULTIMAP_PUT => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MultiMapPut name"));
            };
            let (Some(k_f), Some(v_f)) = (req.get(2), req.get(3)) else {
                return Some(invalid_arg_response("Invalid MultiMapPut key/value"));
            };
            let key = k_f.content.clone();
            let value = v_f.content.clone();
            let Ok(ok) = store.try_mm_put(&name, key.clone(), value) else {
                return Some(vec![oom_error_response(corr)]);
            };
            Some(mm_reply(
                name,
                key,
                map::bool_response(OP_MULTIMAP_PUT + 1, ok),
                store,
                rctx,
            ))
        }
        OP_MULTIMAP_GET => {
            let Some((name, key)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid MultiMapGet request"));
            };
            Some(vec![map::encode_data_list_response(
                OP_MULTIMAP_GET + 1,
                &store.mm_get(&name, &key),
            )])
        }
        OP_MULTIMAP_REMOVE => {
            let Some((name, key)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid MultiMapRemove request"));
            };
            let removed = store.mm_remove(&name, &key);
            let r = map::encode_data_list_response(OP_MULTIMAP_REMOVE + 1, &removed);
            Some(mm_reply(name, key, r, store, rctx))
        }
        OP_MULTIMAP_SIZE => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid MultiMapSize request"));
            };
            Some(vec![map::int_response(
                OP_MULTIMAP_SIZE + 1,
                store.mm_size(&name) as i32,
            )])
        }
        OP_MULTIMAP_VALUE_COUNT => {
            let Some((name, key)) = map::decode_name_key(req) else {
                return Some(invalid_arg_response("Invalid MultiMapValueCount request"));
            };
            Some(vec![map::int_response(
                OP_MULTIMAP_VALUE_COUNT + 1,
                store.mm_value_count(&name, &key) as i32,
            )])
        }
        // ---- Distributed List ----
        OP_LIST_ADD => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid ListAdd request"));
            };
            let Ok(ok) = store.try_list_add(&name, value) else {
                return Some(vec![oom_error_response(corr)]);
            };
            let r = map::bool_response(OP_LIST_ADD + 1, ok);
            Some(aux_reply(&name, r, store, rctx))
        }
        OP_LIST_GET => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ListGet name"));
            };
            let Some(index) = req.first().and_then(|f| try_read_i32_le(&f.content, 16)) else {
                return Some(invalid_arg_response("Invalid ListGet index"));
            };
            Some(vec![map::data_response(
                OP_LIST_GET + 1,
                store.list_get(&name, index).as_deref(),
            )])
        }
        OP_LIST_SIZE => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ListSize request"));
            };
            Some(vec![map::int_response(
                OP_LIST_SIZE + 1,
                store.list_size(&name) as i32,
            )])
        }
        OP_LIST_CONTAINS => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid ListContains request"));
            };
            Some(vec![map::bool_response(
                OP_LIST_CONTAINS + 1,
                store.list_contains(&name, &value),
            )])
        }
        OP_LIST_REMOVE => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid ListRemove request"));
            };
            let r = map::bool_response(OP_LIST_REMOVE + 1, store.list_remove(&name, &value));
            Some(aux_reply(&name, r, store, rctx))
        }
        OP_LIST_GET_ALL => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ListGetAll request"));
            };
            Some(vec![map::encode_data_list_response(
                OP_LIST_GET_ALL + 1,
                &store.list_get_all(&name),
            )])
        }
        OP_LIST_IS_EMPTY => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ListIsEmpty request"));
            };
            Some(vec![map::bool_response(
                OP_LIST_IS_EMPTY + 1,
                store.list_is_empty(&name),
            )])
        }
        OP_LIST_CLEAR => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid ListClear request"));
            };
            store.list_clear(&name);
            Some(aux_reply(
                &name,
                empty_response(OP_LIST_CLEAR + 1),
                store,
                rctx,
            ))
        }
        // ---- Distributed Queue ----
        OP_QUEUE_OFFER => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid QueueOffer request"));
            };
            let Ok(ok) = store.try_queue_offer(&name, value) else {
                return Some(vec![oom_error_response(corr)]);
            };
            let r = map::bool_response(OP_QUEUE_OFFER + 1, ok);
            Some(aux_reply(&name, r, store, rctx))
        }
        OP_QUEUE_POLL => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid QueuePoll request"));
            };
            let r = map::data_response(OP_QUEUE_POLL + 1, store.queue_poll(&name).as_deref());
            Some(aux_reply(&name, r, store, rctx))
        }
        OP_QUEUE_PEEK => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid QueuePeek request"));
            };
            Some(vec![map::data_response(
                OP_QUEUE_PEEK + 1,
                store.queue_peek(&name).as_deref(),
            )])
        }
        OP_QUEUE_SIZE => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid QueueSize request"));
            };
            Some(vec![map::int_response(
                OP_QUEUE_SIZE + 1,
                store.queue_size(&name) as i32,
            )])
        }
        OP_QUEUE_REMOVE => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid QueueRemove request"));
            };
            let r = map::bool_response(OP_QUEUE_REMOVE + 1, store.queue_remove(&name, &value));
            Some(aux_reply(&name, r, store, rctx))
        }
        OP_QUEUE_CONTAINS => {
            let Some((name, value)) = map::decode_name_value(req) else {
                return Some(invalid_arg_response("Invalid QueueContains request"));
            };
            Some(vec![map::bool_response(
                OP_QUEUE_CONTAINS + 1,
                store.queue_contains(&name, &value),
            )])
        }
        OP_QUEUE_IS_EMPTY => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid QueueIsEmpty request"));
            };
            Some(vec![map::bool_response(
                OP_QUEUE_IS_EMPTY + 1,
                store.queue_is_empty(&name),
            )])
        }
        OP_QUEUE_CLEAR => {
            let Some(name) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid QueueClear request"));
            };
            store.queue_clear(&name);
            Some(aux_reply(
                &name,
                empty_response(OP_QUEUE_CLEAR + 1),
                store,
                rctx,
            ))
        }
        // ---- Ringbuffer ----
        OP_RINGBUFFER_ADD => {
            let Some((n, v, overflow_policy)) = topic_rb::decode_rb_add(req) else {
                return Some(invalid_arg_response("Invalid RingbufferAdd request"));
            };
            match store.try_rb_add_with_policy(&n, v, overflow_policy) {
                Ok(Some(seq)) => {
                    broker.notify_rb_waiters(&n, store);
                    let r = map::long_response(OP_RINGBUFFER_ADD + 1, seq);
                    Some(aux_reply(&n, r, store, rctx))
                }
                Ok(None) => Some(vec![map::long_response(OP_RINGBUFFER_ADD + 1, -1)]),
                Err(_) => Some(vec![oom_error_response(corr)]),
            }
        }
        OP_RINGBUFFER_READ_ONE => {
            let Some((n, seq)) = topic_rb::decode_rb_read_one(req) else {
                return Some(invalid_arg_response("Invalid RingbufferReadOne request"));
            };
            match store.rb_read_one_checked(&n, seq) {
                Ok(val) => Some(vec![map::data_response(
                    OP_RINGBUFFER_READ_ONE + 1,
                    val.as_deref(),
                )]),
                Err(51) => Some(vec![error_response(
                    51,
                    "com.hazelcast.ringbuffer.StaleSequenceException",
                    "Sequence is stale",
                )]),
                Err(_) => Some(vec![error_response(
                    23,
                    "java.lang.IllegalArgumentException",
                    "Invalid Ringbuffer sequence",
                )]),
            }
        }
        OP_RINGBUFFER_REMAINING_CAPACITY => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response(
                    "Invalid RingbufferRemainingCapacity request",
                ));
            };
            Some(vec![map::long_response(
                OP_RINGBUFFER_REMAINING_CAPACITY + 1,
                store.rb_remaining_capacity(&n),
            )])
        }
        OP_RINGBUFFER_ADD_ALL => {
            let Some((n, items, overflow_policy)) = topic_rb::decode_rb_add_all(req) else {
                return Some(invalid_arg_response("Invalid RingbufferAddAll request"));
            };
            match store.try_rb_add_all(&n, items, overflow_policy) {
                Ok(Some(seq)) => {
                    broker.notify_rb_waiters(&n, store);
                    let r = map::long_response(OP_RINGBUFFER_ADD_ALL + 1, seq);
                    Some(aux_reply(&n, r, store, rctx))
                }
                Ok(None) => Some(vec![map::long_response(OP_RINGBUFFER_ADD_ALL + 1, -1)]),
                Err(_) => Some(vec![oom_error_response(corr)]),
            }
        }
        OP_RINGBUFFER_READ_MANY => {
            let Some(r) = topic_rb::decode_rb_read_many(req) else {
                return Some(invalid_arg_response("Invalid RingbufferReadMany request"));
            };
            let mut items = Vec::new();
            let mut seqs = Vec::new();
            match store.rb_read_many(
                &r.name,
                r.start_sequence,
                r.min_count,
                r.max_count,
                &mut items,
                &mut seqs,
            ) {
                Ok(next_seq) => Some(vec![topic_rb::encode_rb_read_many_response(
                    items.len() as i32,
                    next_seq,
                    &items,
                    &seqs,
                )]),
                Err(51) => Some(vec![error_response(
                    51,
                    "com.hazelcast.ringbuffer.StaleSequenceException",
                    "Sequence is stale",
                )]),
                Err(23) => Some(vec![error_response(
                    23,
                    "java.lang.IllegalArgumentException",
                    "Invalid RingbufferReadMany arguments",
                )]),
                Err(_) => {
                    broker.register_rb_waiter(
                        &r.name,
                        RbWaiter {
                            conn_id,
                            corr,
                            start_sequence: r.start_sequence,
                            min_count: r.min_count,
                            max_count: r.max_count,
                        },
                        store,
                    );
                    Some(vec![])
                }
            }
        }
        OP_RINGBUFFER_SIZE => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid RingbufferSize request"));
            };
            Some(vec![map::long_response(
                OP_RINGBUFFER_SIZE + 1,
                store.rb_size(&n),
            )])
        }
        OP_RINGBUFFER_CAPACITY => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid RingbufferCapacity request"));
            };
            Some(vec![map::long_response(
                OP_RINGBUFFER_CAPACITY + 1,
                store.rb_capacity(&n),
            )])
        }
        OP_RINGBUFFER_TAIL_SEQUENCE => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid RingbufferTail request"));
            };
            Some(vec![map::long_response(
                OP_RINGBUFFER_TAIL_SEQUENCE + 1,
                store.rb_tail(&n),
            )])
        }
        OP_RINGBUFFER_HEAD_SEQUENCE => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid RingbufferHead request"));
            };
            Some(vec![map::long_response(
                OP_RINGBUFFER_HEAD_SEQUENCE + 1,
                store.rb_head(&n),
            )])
        }
        // ---- PNCounter ----
        OP_PN_COUNTER_GET_REPLICA_COUNT => Some(vec![map::int_response(
            OP_PN_COUNTER_GET_REPLICA_COUNT + 1,
            1,
        )]),
        OP_PN_COUNTER_GET => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid PNCounterGet request"));
            };
            let v = store.pn_get(&n);
            Some(vec![map::pncounter_response(
                OP_PN_COUNTER_GET + 1,
                v,
                1,
                self_uuid,
                store.pn_tick(),
            )])
        }
        OP_PN_COUNTER_ADD => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid PNCounterAdd name"));
            };
            let Some(c0) = req.first().map(|f| &f.content) else {
                return Some(invalid_arg_response("Invalid PNCounterAdd frame"));
            };
            let (Some(delta), Some(&gb)) = (try_read_i64_le(c0, 16), c0.get(24)) else {
                return Some(invalid_arg_response("Invalid PNCounterAdd delta/flag"));
            };
            let Ok(v) = store.try_pn_add(&n, delta, gb == 1) else {
                return Some(vec![oom_error_response(corr)]);
            };
            let r =
                map::pncounter_response(OP_PN_COUNTER_ADD + 1, v, 1, self_uuid, store.pn_tick());
            Some(aux_reply(&n, r, store, rctx))
        }
        // ---- CardinalityEstimator (HyperLogLog) ----
        OP_HLL_ADD => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid HLLAdd name"));
            };
            let Some(hash) = req.first().and_then(|f| try_read_i64_le(&f.content, 16)) else {
                return Some(invalid_arg_response("Invalid HLLAdd hash"));
            };
            if store.try_hll_add(&n, hash as u64).is_err() {
                return Some(vec![oom_error_response(corr)]);
            }
            let r = codecs::atomiclong::encode_void_response(OP_HLL_ADD + 1);
            Some(aux_reply(&n, r, store, rctx))
        }
        OP_HLL_ESTIMATE => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid HLLEstimate request"));
            };
            let v = store.hll_estimate(&n) as i64;
            Some(vec![codecs::atomiclong::encode_long_response(
                OP_HLL_ESTIMATE + 1,
                v,
            )])
        }
        // ---- FlakeIdGenerator (node-scoped via store::flake_batch) ----
        OP_FLAKE_ID_NEW_ID_BATCH => {
            let Some(n) = map::decode_name(req) else {
                return Some(invalid_arg_response("Invalid FlakeId name"));
            };
            let Some(batch) = req.first().and_then(|f| try_read_i32_le(&f.content, 16)) else {
                return Some(invalid_arg_response("Invalid FlakeId batchSize"));
            };
            let (raw_base, inc, size) = store.flake_batch(&n, batch);
            let node_id = (cfg.self_index as i64) & 0x7FFF;
            let base = (node_id << 48) | (raw_base & ((1i64 << 48) - 1));
            Some(vec![map::flakeid_response(
                OP_FLAKE_ID_NEW_ID_BATCH + 1,
                base,
                inc,
                size,
            )])
        }
        _ => None,
    }
}
