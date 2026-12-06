use crate::handlers::{invalid_arg_response, oom_error_response, BackupItem, ReplicationCtx};
use crate::txn::AppliedMutation;
use codecs::map;
use protocol::frame::Frame;
use security::optable::*;

pub(super) fn handle_txn_exec(
    msg_type: i32,
    req: &[Frame],
    rctx: ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let store = rctx.store();
    let broker = rctx.broker();
    let schemas = rctx.schemas();
    let executor = rctx.ctx.executor;
    let txn_service = rctx.ctx.txn_service;
    let jet_service = rctx.ctx.jet_service;
    match msg_type {
        OP_EXECUTOR_SUBMIT_TO_PARTITION => {
            let Some((name, uuid, callable)) = codecs::executor::decode_submit_to_partition(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid ExecutorSubmitToPartition request",
                ));
            };
            let response = executor.submit_to_partition(&name, uuid, callable);
            Some(vec![codecs::executor::encode_submit_response(
                OP_EXECUTOR_SUBMIT_TO_PARTITION + 1,
                response.as_deref(),
            )])
        }
        OP_EXECUTOR_SUBMIT_TO_MEMBER => {
            let Some((name, uuid, callable, _member_uuid)) =
                codecs::executor::decode_submit_to_member(req)
            else {
                return Some(invalid_arg_response(
                    "Invalid ExecutorSubmitToMember request",
                ));
            };
            let response = executor.submit_to_member(&name, uuid, callable);
            Some(vec![codecs::executor::encode_submit_response(
                OP_EXECUTOR_SUBMIT_TO_MEMBER + 1,
                response.as_deref(),
            )])
        }
        OP_TXN_CREATE | OP_XA_TXN_CREATE => {
            let Some(uuid) = txn_service.try_begin() else {
                return Some(invalid_arg_response("Too many active transactions"));
            };
            Some(vec![codecs::txn::encode_transaction_create_response(uuid)])
        }
        OP_TXN_COMMIT => {
            let Some(uuid) = codecs::txn::decode_transaction_commit(req) else {
                return Some(invalid_arg_response("Invalid TransactionCommit request"));
            };
            let mut backup_items = Vec::new();
            let (applied_opt, oom) = match txn_service.try_commit_returning_partial(uuid, store) {
                Ok(applied_opt) => (applied_opt, false),
                Err((_, partial)) => {
                    if partial.is_empty() {
                        return Some(vec![oom_error_response(rctx.corr)]);
                    }
                    (Some(partial), true)
                }
            };
            if let Some(applied) = applied_opt {
                let has_stream = crate::sql_stream::has_active();
                let has_backups = rctx.replicator().is_some_and(|r| r.has_backups());
                for m in applied {
                    match m {
                        AppliedMutation::Put {
                            map,
                            key,
                            value,
                            old,
                        } => {
                            if has_stream {
                                crate::sql_stream::on_map_put(&map, &key, &value, schemas);
                            }
                            if broker.has_listeners(&map) {
                                let etype = if old.is_some() {
                                    map::UPDATED
                                } else {
                                    map::ADDED
                                };
                                broker.publish(
                                    &map,
                                    etype,
                                    &key,
                                    Some(&value),
                                    old.as_deref(),
                                    store.schemas(),
                                );
                            }
                            if broker.has_near_cache(&map) {
                                broker.invalidate(&map, &key);
                            }
                            if has_backups {
                                backup_items.push(BackupItem::Put {
                                    name: map,
                                    key,
                                    value,
                                    ttl_ms: 0,
                                    stamp: store.next_stamp(),
                                });
                            }
                        }
                        AppliedMutation::Remove { map, key, old } => {
                            if old.is_some() {
                                if broker.has_listeners(&map) {
                                    broker.publish(
                                        &map,
                                        map::REMOVED,
                                        &key,
                                        None,
                                        old.as_deref(),
                                        store.schemas(),
                                    );
                                }
                                if broker.has_near_cache(&map) {
                                    broker.invalidate(&map, &key);
                                }
                            }
                            if has_backups {
                                backup_items.push(BackupItem::Remove {
                                    name: map,
                                    key,
                                    stamp: store.next_stamp(),
                                });
                            }
                        }
                    }
                }
            }
            if oom {
                return Some(rctx.finish_batch(oom_error_response(rctx.corr), backup_items));
            }
            Some(rctx.finish_batch(
                codecs::txn::encode_transaction_commit_response(),
                backup_items,
            ))
        }
        OP_TXN_ROLLBACK => {
            let Some(uuid) = codecs::txn::decode_transaction_rollback(req) else {
                return Some(invalid_arg_response("Invalid TransactionRollback request"));
            };
            txn_service.rollback(uuid);
            Some(vec![codecs::txn::encode_transaction_rollback_response()])
        }
        OP_TXN_MAP_PUT => {
            let Some((name, txn_id, key, value)) = codecs::txn::decode_transactional_map_put(req)
            else {
                return Some(invalid_arg_response("Invalid TransactionalMapPut request"));
            };
            let old = store.get(&name, &key);
            txn_service.buffer_put(txn_id, name, key, value);
            Some(vec![codecs::txn::encode_transactional_map_put_response(
                old.as_deref(),
            )])
        }
        OP_JET_SUBMIT_JOB => {
            let (job_id, dag_bytes) = jet::codecs::decode_submit_job(req);
            let _ = job_id;
            let assigned_id = jet_service.submit(dag_bytes);
            Some(vec![jet::codecs::encode_submit_job_response(assigned_id)])
        }
        OP_JET_GET_JOB_STATUS => {
            let job_id = jet::codecs::decode_get_job_status(req);
            let status = jet_service.get_status(job_id);
            Some(vec![jet::codecs::encode_get_job_status_response(status)])
        }
        OP_JET_JOIN_SUBMITTED_JOB => {
            let _job_id = jet::codecs::decode_join_submitted_job(req);
            Some(vec![jet::codecs::encode_join_submitted_job_response()])
        }
        _ => None,
    }
}
