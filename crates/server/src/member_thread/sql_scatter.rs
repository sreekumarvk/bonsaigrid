use crate::member_thread::handler::MemberHandler;
use member::wire::Msg;

/// ~5 s: a distributed-SQL gather whose members do not all reply fails with an
/// explicit timeout error rather than silently returning partial results.
pub(super) const SQL_GATHER_TIMEOUT: u32 = 5000;

const SQL_PARTIAL_OK: u8 = 0;
const SQL_PARTIAL_ERR: u8 = 1;
const HZ_ERR_SQL: i32 = 100;
const HZ_ERR_TIMEOUT: i32 = 59;

/// A distributed-SQL gather in flight on the coordinator: partials accumulate
/// until every live member has replied (or the gather fails / times out).
pub(super) struct Gather {
    pub(super) conn_id: u64,
    pub(super) correlation: i64,
    pub(super) select: query::sql::Select,
    pub(super) payloads: Vec<Vec<u8>>,
    pub(super) expected: usize,
    pub(super) age: u32,
}

/// A distributed-SQL JOIN gather in flight on the coordinator: result batches
/// accumulate until every shuffle target replies (or errors / times out).
pub(super) struct JoinGather {
    pub(super) conn_id: u64,
    pub(super) correlation: i64,
    pub(super) select: query::sql::Select,
    pub(super) expected: usize,
    pub(super) batches: Vec<query::distributed::NamedRowBatch>,
    pub(super) age: u32,
}

/// Order-independent shuffle accumulator on a target member keyed by
/// `(coordinator_idx, req_id)`.
pub(super) struct JoinBucket {
    pub(super) expected_senders: usize,
    pub(super) received: usize,
    pub(super) sql: String,
    pub(super) left_rows: Vec<query::distributed::FieldRow>,
    pub(super) right_rows: Vec<query::distributed::FieldRow>,
    pub(super) age: u32,
}

pub(super) struct JoinMeta {
    pub(super) left_key_col: String,
    pub(super) right_key_col: String,
    pub(super) left_is_json: bool,
    pub(super) right_is_json: bool,
}

pub(super) struct SqlJoinReq {
    pub(super) conn_id: u64,
    pub(super) correlation: i64,
    pub(super) sql: String,
    pub(super) meta: JoinMeta,
}

pub(super) struct SqlJoinShuffleArgs {
    pub(super) req_id: u64,
    pub(super) coordinator: u32,
    pub(super) expected_senders: u32,
    pub(super) sql: String,
    pub(super) payload: Vec<u8>,
}

pub(super) fn encode_partial_ok(mut payload: Vec<u8>) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + payload.len());
    out.push(SQL_PARTIAL_OK);
    out.append(&mut payload);
    out
}

pub(super) fn encode_partial_err(err: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + err.len());
    out.push(SQL_PARTIAL_ERR);
    out.extend_from_slice(err.as_bytes());
    out
}

fn sql_error_bytes(corr: i64, error_code: i32, class_name: &str, message: &str) -> Vec<u8> {
    use codecs::{begin_frame, end_frame};
    use protocol::fixed::write_i32_le;
    use protocol::frame::{write_message, Frame, UNFRAGMENTED};
    use protocol::message::set_correlation_id;
    use protocol::primitives::string_frame;

    let mut hdr = vec![0u8; 13];
    write_i32_le(&mut hdr, 0, 0);
    let mut code = vec![0u8; 4];
    write_i32_le(&mut code, 0, error_code);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: hdr,
        },
        begin_frame(),
        begin_frame(),
        Frame {
            flags: 0,
            content: code,
        },
        string_frame(class_name),
        string_frame(message),
        begin_frame(),
        end_frame(),
        end_frame(),
        end_frame(),
    ];
    set_correlation_id(&mut frames, corr);
    write_message(&frames)
}

impl MemberHandler {
    /// Compute this member's serialized local result for `sql` over its
    /// **primary-owned** partitions only (excluding backup replicas to avoid
    /// double-counting): a partial aggregate for a GROUP BY/aggregate query, or
    /// a batch of projected rows otherwise.
    pub(super) fn sql_local(&self, sql: &str) -> Result<(query::sql::Select, Vec<u8>), String> {
        let sel = match query::sql::parse_result(sql)? {
            query::sql::Statement::Select(s) => s,
            _ => return Err("distributed SQL supports SELECT queries only".into()),
        };
        let self_idx = self.current_self_index();
        let entries: Vec<(Vec<u8>, Vec<u8>)> = self
            .store
            .entries(&sel.map)
            .into_iter()
            .filter(|(k, _)| {
                let p = serialization::partition_id(k, crate::handlers::PARTITION_COUNT);
                self.coord.cluster.owner_of(p) == self_idx
            })
            .collect();
        let schemas = self.store.schemas();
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
        let payload = if query::distributed::is_aggregate(&sel) {
            let p = if is_json {
                query::distributed::local_partial(
                    &sel,
                    &entries,
                    schemas,
                    &query::json::JsonExtractor,
                    key_col.as_deref(),
                )
            } else {
                query::distributed::local_partial(
                    &sel,
                    &entries,
                    schemas,
                    &query::json::AutoOrJsonExtractor,
                    key_col.as_deref(),
                )
            };
            query::distributed::encode_partial(&p)
        } else {
            let mut local = sel.clone();
            local.order_by = None;
            local.limit = None;
            local.is_distinct = false;
            let (cols, rows) = if is_json {
                query::sql::execute_with(
                    &local,
                    &entries,
                    schemas,
                    &query::json::JsonExtractor,
                    &star_cols,
                    key_col.as_deref(),
                )
            } else {
                query::sql::execute_with(
                    &local,
                    &entries,
                    schemas,
                    &query::json::AutoOrJsonExtractor,
                    &star_cols,
                    key_col.as_deref(),
                )
            };
            if sel.star {
                query::distributed::encode_named_rows(&cols, &rows)
            } else {
                query::distributed::encode_rows(&rows)
            }
        };
        Ok((sel, payload))
    }

    /// Alive peer member indices excluding this member.
    pub(super) fn sql_peers(&self) -> Vec<usize> {
        let self_idx = self.current_self_index();
        (0..self.coord.cluster.len())
            .filter(|&i| i != self_idx && self.coord.cluster.alive.get(i).copied().unwrap_or(false))
            .collect()
    }

    /// Merge a completed gather and build the SQL response bytes (correlation set).
    pub(super) fn sql_response_bytes(
        select: &query::sql::Select,
        payloads: Vec<Vec<u8>>,
        corr: i64,
    ) -> Result<Vec<u8>, String> {
        let (cols, rows) = if query::distributed::is_aggregate(select) {
            let mut partials = Vec::with_capacity(payloads.len());
            for p in &payloads {
                let dec = query::distributed::decode_partial(p)
                    .ok_or_else(|| "corrupt distributed SQL partial aggregate".to_string())?;
                partials.push(dec);
            }
            query::distributed::finalize(select, &query::distributed::merge_for(select, partials))
        } else if select.star {
            let mut batches = Vec::with_capacity(payloads.len());
            for p in &payloads {
                let dec = query::distributed::decode_named_rows(p)
                    .ok_or_else(|| "corrupt distributed SQL named row batch".to_string())?;
                batches.push(dec);
            }
            query::distributed::finalize_named_rows(select, batches)
        } else {
            let mut all = Vec::new();
            for p in &payloads {
                let r = query::distributed::decode_rows(p)
                    .ok_or_else(|| "corrupt distributed SQL row batch".to_string())?;
                all.extend(r);
            }
            query::distributed::finalize_rows(select, all)
        };
        let mut frames = codecs::sql::encode_execute_response(&cols, &rows);
        protocol::fixed::write_i64_le(&mut frames[0].content, 4, corr);
        Ok(protocol::frame::write_message(&frames))
    }

    pub(super) fn start_sql_scatter(
        &mut self,
        conn_id: u64,
        correlation: i64,
        sql: String,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        match self.sql_local(&sql) {
            Ok((sel, local)) => {
                let peers = self.sql_peers();
                if peers.is_empty() {
                    let bytes = match Self::sql_response_bytes(&sel, vec![local], correlation) {
                        Ok(b) => b,
                        Err(e) => sql_error_bytes(
                            correlation,
                            HZ_ERR_SQL,
                            "com.hazelcast.sql.HazelcastSqlException",
                            &e,
                        ),
                    };
                    self.broker.enqueue(conn_id, bytes);
                } else {
                    let req_id = self.next_req;
                    self.next_req += 1;
                    for p in &peers {
                        outbox.push((
                            *p,
                            Msg::SqlScatter {
                                req_id,
                                sql: sql.clone(),
                            },
                        ));
                    }
                    self.gathers.insert(
                        req_id,
                        Gather {
                            conn_id,
                            correlation,
                            select: sel,
                            payloads: vec![local],
                            expected: peers.len() + 1,
                            age: 0,
                        },
                    );
                }
            }
            Err(err) => {
                let bytes = sql_error_bytes(
                    correlation,
                    HZ_ERR_SQL,
                    "com.hazelcast.sql.HazelcastSqlException",
                    &err,
                );
                self.broker.enqueue(conn_id, bytes);
            }
        }
    }

    pub(super) fn on_sql_partial(&mut self, req_id: u64, payload: Vec<u8>) {
        match payload.split_first() {
            Some((&SQL_PARTIAL_OK, rest)) => {
                let done = if let Some(g) = self.gathers.get_mut(&req_id) {
                    g.payloads.push(rest.to_vec());
                    g.payloads.len() >= g.expected
                } else {
                    false
                };
                if done {
                    let g = self.gathers.remove(&req_id).unwrap();
                    let bytes = match Self::sql_response_bytes(&g.select, g.payloads, g.correlation)
                    {
                        Ok(b) => b,
                        Err(e) => sql_error_bytes(
                            g.correlation,
                            HZ_ERR_SQL,
                            "com.hazelcast.sql.HazelcastSqlException",
                            &e,
                        ),
                    };
                    self.broker.enqueue(g.conn_id, bytes);
                }
            }
            Some((&SQL_PARTIAL_ERR, rest)) => {
                if let Some(g) = self.gathers.remove(&req_id) {
                    let err = String::from_utf8_lossy(rest);
                    let bytes = sql_error_bytes(
                        g.correlation,
                        HZ_ERR_SQL,
                        "com.hazelcast.sql.HazelcastSqlException",
                        &err,
                    );
                    self.broker.enqueue(g.conn_id, bytes);
                }
            }
            _ => {
                if let Some(g) = self.gathers.remove(&req_id) {
                    let bytes = sql_error_bytes(
                        g.correlation,
                        HZ_ERR_SQL,
                        "com.hazelcast.sql.HazelcastSqlException",
                        "Malformed distributed SQL partial payload",
                    );
                    self.broker.enqueue(g.conn_id, bytes);
                }
            }
        }
    }

    pub(super) fn sweep_sql_timeouts(&mut self) {
        let timed_out: Vec<u64> = self
            .gathers
            .iter_mut()
            .filter_map(|(id, g)| {
                g.age += 1;
                (g.age >= SQL_GATHER_TIMEOUT).then_some(*id)
            })
            .collect();
        for id in timed_out {
            let g = self.gathers.remove(&id).unwrap();
            let bytes = sql_error_bytes(
                g.correlation,
                HZ_ERR_TIMEOUT,
                "java.util.concurrent.TimeoutException",
                "Distributed SQL query timed out waiting for peer results",
            );
            self.broker.enqueue(g.conn_id, bytes);
        }

        let join_timed_out: Vec<u64> = self
            .join_gathers
            .iter_mut()
            .filter_map(|(id, g)| {
                g.age += 1;
                (g.age >= SQL_GATHER_TIMEOUT).then_some(*id)
            })
            .collect();
        for id in join_timed_out {
            let g = self.join_gathers.remove(&id).unwrap();
            let bytes = sql_error_bytes(
                g.correlation,
                HZ_ERR_TIMEOUT,
                "java.util.concurrent.TimeoutException",
                "Distributed SQL JOIN query timed out waiting for peer results",
            );
            self.broker.enqueue(g.conn_id, bytes);
        }

        let stale_buckets: Vec<(usize, u64)> = self
            .join_buckets
            .iter_mut()
            .filter_map(|(key, b)| {
                b.age += 1;
                (b.age >= SQL_GATHER_TIMEOUT).then_some(*key)
            })
            .collect();
        for key in stale_buckets {
            self.join_buckets.remove(&key);
        }
    }

    fn enqueue_sql_err(&self, conn_id: u64, corr: i64, err: &str) {
        let bytes = sql_error_bytes(
            corr,
            HZ_ERR_SQL,
            "com.hazelcast.sql.HazelcastSqlException",
            err,
        );
        self.broker.enqueue(conn_id, bytes);
    }

    pub(super) fn sql_join_response_bytes(
        select: &query::sql::Select,
        batches: Vec<query::distributed::NamedRowBatch>,
        corr: i64,
    ) -> Vec<u8> {
        let (cols, rows) = query::distributed::finalize_join_batches(select, batches);
        let mut frames = codecs::sql::encode_execute_response(&cols, &rows);
        protocol::fixed::write_i64_le(&mut frames[0].content, 4, corr);
        protocol::frame::write_message(&frames)
    }

    fn extract_primary_join_rows(
        &self,
        map_name: &str,
        key_col: &str,
        is_json: bool,
        self_idx: usize,
    ) -> Vec<query::distributed::FieldRow> {
        let schemas = self.store.schemas();
        self.store
            .entries(map_name)
            .into_iter()
            .filter(|(k, _)| {
                let p = serialization::partition_id(k, crate::handlers::PARTITION_COUNT);
                self.coord.cluster.owner_of(p) == self_idx
            })
            .map(|(k, v)| query::distributed::entry_fields(&k, &v, schemas, Some(key_col), is_json))
            .collect()
    }

    fn deliver_join_result(
        &mut self,
        coordinator: u32,
        req_id: u64,
        payload: Vec<u8>,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        let self_idx = self.current_self_index();
        if coordinator as usize == self_idx {
            self.on_sql_join_result(req_id, payload);
        } else {
            outbox.push((coordinator as usize, Msg::SqlJoinResult { req_id, payload }));
        }
    }

    pub(super) fn start_sql_join(&mut self, req: SqlJoinReq, outbox: &mut Vec<(usize, Msg)>) {
        let sel = match query::sql::parse_result(&req.sql) {
            Ok(query::sql::Statement::Select(s)) if s.join.is_some() => {
                if let Err(e) = query::distributed::validate_join_select(&s) {
                    self.enqueue_sql_err(req.conn_id, req.correlation, &e);
                    return;
                }
                s
            }
            Ok(_) => {
                self.enqueue_sql_err(
                    req.conn_id,
                    req.correlation,
                    "distributed SQL JOIN requires SELECT ... JOIN",
                );
                return;
            }
            Err(e) => {
                self.enqueue_sql_err(req.conn_id, req.correlation, &e);
                return;
            }
        };

        let self_idx = self.current_self_index();
        let mut targets: Vec<u32> = (0..self.coord.cluster.len())
            .filter(|&i| i == self_idx || self.coord.cluster.alive.get(i).copied().unwrap_or(false))
            .map(|i| i as u32)
            .collect();
        if !targets.contains(&(self_idx as u32)) {
            targets.push(self_idx as u32);
            targets.sort_unstable();
        }

        if targets.len() <= 1 {
            let join = sel.join.as_ref().unwrap();
            let left_rows = self.extract_primary_join_rows(
                &sel.map,
                &req.meta.left_key_col,
                req.meta.left_is_json,
                self_idx,
            );
            let right_rows = self.extract_primary_join_rows(
                &join.right,
                &req.meta.right_key_col,
                req.meta.right_is_json,
                self_idx,
            );
            let batch = query::distributed::execute_join_bucket(&sel, &left_rows, &right_rows);
            let bytes = Self::sql_join_response_bytes(&sel, vec![batch], req.correlation);
            self.broker.enqueue(req.conn_id, bytes);
            return;
        }

        let req_id = self.next_req;
        self.next_req += 1;
        self.join_gathers.insert(
            req_id,
            JoinGather {
                conn_id: req.conn_id,
                correlation: req.correlation,
                select: sel,
                expected: targets.len(),
                batches: Vec::with_capacity(targets.len()),
                age: 0,
            },
        );
        for &t in &targets {
            if t as usize != self_idx {
                outbox.push((
                    t as usize,
                    Msg::SqlJoinScatter {
                        req_id,
                        coordinator: self_idx as u32,
                        sql: req.sql.clone(),
                        targets: targets.clone(),
                        left_key_col: req.meta.left_key_col.clone(),
                        right_key_col: req.meta.right_key_col.clone(),
                        left_is_json: req.meta.left_is_json,
                        right_is_json: req.meta.right_is_json,
                    },
                ));
            }
        }
        self.run_join_shuffle(
            req_id,
            self_idx as u32,
            req.sql,
            &targets,
            &req.meta,
            outbox,
        );
    }

    pub(super) fn on_sql_join_scatter(
        &mut self,
        req_id: u64,
        coordinator: u32,
        sql: String,
        targets: Vec<u32>,
        meta: JoinMeta,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        self.run_join_shuffle(req_id, coordinator, sql, &targets, &meta, outbox);
    }

    fn run_join_shuffle(
        &mut self,
        req_id: u64,
        coordinator: u32,
        sql: String,
        targets: &[u32],
        meta: &JoinMeta,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        if targets.is_empty() {
            self.deliver_join_result(
                coordinator,
                req_id,
                encode_partial_err("distributed SQL JOIN scatter had empty targets"),
                outbox,
            );
            return;
        }
        let sel = match query::sql::parse_result(&sql) {
            Ok(query::sql::Statement::Select(s)) if s.join.is_some() => {
                if let Err(e) = query::distributed::validate_join_select(&s) {
                    self.deliver_join_result(coordinator, req_id, encode_partial_err(&e), outbox);
                    return;
                }
                s
            }
            Ok(_) => {
                self.deliver_join_result(
                    coordinator,
                    req_id,
                    encode_partial_err("distributed SQL JOIN requires SELECT ... JOIN"),
                    outbox,
                );
                return;
            }
            Err(e) => {
                self.deliver_join_result(coordinator, req_id, encode_partial_err(&e), outbox);
                return;
            }
        };
        let join = sel.join.as_ref().unwrap();
        let self_idx = self.current_self_index();
        let n_buckets = targets.len();
        let mut left_buckets: Vec<Vec<query::distributed::FieldRow>> = vec![Vec::new(); n_buckets];
        let mut right_buckets: Vec<Vec<query::distributed::FieldRow>> = vec![Vec::new(); n_buckets];

        for row in self.extract_primary_join_rows(
            &sel.map,
            &meta.left_key_col,
            meta.left_is_json,
            self_idx,
        ) {
            let Some(jk) = query::distributed::join_key_str(&row, &join.left_col) else {
                continue;
            };
            let b = (query::distributed::shuffle_hash(&jk) as usize) % n_buckets;
            left_buckets[b].push(row);
        }
        for row in self.extract_primary_join_rows(
            &join.right,
            &meta.right_key_col,
            meta.right_is_json,
            self_idx,
        ) {
            let Some(jk) = query::distributed::join_key_str(&row, &join.right_col) else {
                continue;
            };
            let b = (query::distributed::shuffle_hash(&jk) as usize) % n_buckets;
            right_buckets[b].push(row);
        }

        let expected_senders = n_buckets as u32;
        for (b, (left_b, right_b)) in left_buckets.into_iter().zip(right_buckets).enumerate() {
            let target = targets[b] as usize;
            let payload = query::distributed::encode_join_bucket(&left_b, &right_b);
            if target == self_idx {
                self.on_sql_join_shuffle(
                    SqlJoinShuffleArgs {
                        req_id,
                        coordinator,
                        expected_senders,
                        sql: sql.clone(),
                        payload,
                    },
                    outbox,
                );
            } else {
                outbox.push((
                    target,
                    Msg::SqlJoinShuffle {
                        req_id,
                        coordinator,
                        expected_senders,
                        sql: sql.clone(),
                        left_key_col: meta.left_key_col.clone(),
                        right_key_col: meta.right_key_col.clone(),
                        left_is_json: meta.left_is_json,
                        right_is_json: meta.right_is_json,
                        payload,
                    },
                ));
            }
        }
    }

    pub(super) fn on_sql_join_shuffle(
        &mut self,
        args: SqlJoinShuffleArgs,
        outbox: &mut Vec<(usize, Msg)>,
    ) {
        let SqlJoinShuffleArgs {
            req_id,
            coordinator,
            expected_senders,
            sql,
            payload,
        } = args;
        let key = (coordinator as usize, req_id);
        if expected_senders == 0 {
            self.join_buckets.remove(&key);
            self.deliver_join_result(
                coordinator,
                req_id,
                encode_partial_err("invalid expected_senders in SqlJoinShuffle"),
                outbox,
            );
            return;
        }
        let Some((left_rows, right_rows)) = query::distributed::decode_join_bucket(&payload) else {
            self.join_buckets.remove(&key);
            self.deliver_join_result(
                coordinator,
                req_id,
                encode_partial_err("corrupt distributed SQL join shuffle bucket"),
                outbox,
            );
            return;
        };

        let ready = {
            let bucket = self.join_buckets.entry(key).or_insert_with(|| JoinBucket {
                expected_senders: expected_senders as usize,
                received: 0,
                sql,
                left_rows: Vec::new(),
                right_rows: Vec::new(),
                age: 0,
            });
            bucket.received += 1;
            bucket.left_rows.extend(left_rows);
            bucket.right_rows.extend(right_rows);
            bucket.received >= bucket.expected_senders
        };

        if ready {
            let bucket = self.join_buckets.remove(&key).unwrap();
            let result_payload = match query::sql::parse_result(&bucket.sql) {
                Ok(query::sql::Statement::Select(sel)) if sel.join.is_some() => {
                    match query::distributed::validate_join_select(&sel) {
                        Ok(()) => {
                            let (cols, rows) = query::distributed::execute_join_bucket(
                                &sel,
                                &bucket.left_rows,
                                &bucket.right_rows,
                            );
                            encode_partial_ok(query::distributed::encode_named_rows(&cols, &rows))
                        }
                        Err(e) => encode_partial_err(&e),
                    }
                }
                Ok(_) => encode_partial_err("distributed SQL JOIN requires SELECT ... JOIN"),
                Err(e) => encode_partial_err(&e),
            };
            self.deliver_join_result(coordinator, req_id, result_payload, outbox);
        }
    }

    pub(super) fn on_sql_join_result(&mut self, req_id: u64, payload: Vec<u8>) {
        match payload.split_first() {
            Some((&SQL_PARTIAL_OK, rest)) => {
                let Some(batch) = query::distributed::decode_named_rows(rest) else {
                    if let Some(g) = self.join_gathers.remove(&req_id) {
                        self.enqueue_sql_err(
                            g.conn_id,
                            g.correlation,
                            "corrupt distributed SQL join result batch",
                        );
                    }
                    return;
                };
                let done = if let Some(g) = self.join_gathers.get_mut(&req_id) {
                    g.batches.push(batch);
                    g.batches.len() >= g.expected
                } else {
                    false
                };
                if done {
                    let g = self.join_gathers.remove(&req_id).unwrap();
                    let bytes = Self::sql_join_response_bytes(&g.select, g.batches, g.correlation);
                    self.broker.enqueue(g.conn_id, bytes);
                }
            }
            Some((&SQL_PARTIAL_ERR, rest)) => {
                if let Some(g) = self.join_gathers.remove(&req_id) {
                    let err = String::from_utf8_lossy(rest);
                    self.enqueue_sql_err(g.conn_id, g.correlation, &err);
                }
            }
            _ => {
                if let Some(g) = self.join_gathers.remove(&req_id) {
                    self.enqueue_sql_err(
                        g.conn_id,
                        g.correlation,
                        "Malformed distributed SQL join result payload",
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster_coordinator::Coordinator;
    use crate::events::EventBroker;
    use crate::handlers::PARTITION_COUNT;
    use crate::member_thread::handler::MemberHandlerArgs;
    use crate::membership::{Cluster, MemberInfo};
    use member::transport::Handler;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::Arc;
    use store::Store;

    fn make_handler(self_idx: usize, cluster: Cluster, store: Arc<Store>) -> MemberHandler {
        let (_tx, rx) = spsc::channel(16);
        let (ev_tx, _ev_rx) = spsc::channel(16);
        MemberHandler::new(MemberHandlerArgs {
            store,
            broker: Arc::new(EventBroker::new((1, self_idx as i64 + 1))),
            rx,
            coord: Coordinator::new(cluster, (1, self_idx as i64 + 1), 100, 1000),
            events: ev_tx,
            merge_latest: true,
            peers: Rc::new(RefCell::new(HashMap::new())),
            self_index: self_idx,
        })
    }

    fn cluster3() -> Cluster {
        let members = (0..3)
            .map(|i| {
                MemberInfo::new(
                    (1, i as i64 + 1),
                    "127.0.0.1".into(),
                    5701 + i,
                    7701 + i,
                    i as u64,
                )
            })
            .collect();
        Cluster::new(members, 1, 2)
    }

    #[test]
    fn join_shuffle_is_order_independent_and_short_circuits_self() {
        let cluster = cluster3();
        let store1 = Arc::new(Store::with_shards_seed(1, 1));
        // Find a key owned by node 1.
        let right_key = (0..1000)
            .map(|i| query::json::string_data(&format!("ord-{i}")))
            .find(|k| cluster.owner_of(serialization::partition_id(k, PARTITION_COUNT)) == 1)
            .unwrap();
        store1.put(
            "orders",
            right_key,
            query::json::json_value_data(r#"{"uid":"u1","item":"laptop"}"#),
        );

        let mut h1 = make_handler(1, cluster, store1);
        let sql = "SELECT u.name, o.item FROM users u INNER JOIN orders o ON u.id = o.uid";
        let target_bucket = (query::distributed::shuffle_hash("u1") as usize) % 3;
        let targets = vec![0u32, 1, 2];
        let target_idx = targets[target_bucket] as usize;

        // Simulate node 0's SqlJoinShuffle arriving BEFORE node 0's SqlJoinScatter.
        let left_row = vec![
            (
                "id".into(),
                serialization::compact::FieldValue::Str("u1".into()),
            ),
            (
                "name".into(),
                serialization::compact::FieldValue::Str("alice".into()),
            ),
        ];
        let mut out = Vec::new();
        h1.on_msg(
            0,
            Msg::SqlJoinShuffle {
                req_id: 99,
                coordinator: 0,
                expected_senders: 3,
                sql: sql.into(),
                left_key_col: "id".into(),
                right_key_col: "oid".into(),
                left_is_json: true,
                right_is_json: true,
                payload: if target_idx == 1 {
                    query::distributed::encode_join_bucket(&[left_row], &[])
                } else {
                    query::distributed::encode_join_bucket(&[], &[])
                },
            },
            &mut out,
        );
        assert!(out.is_empty());
        assert_eq!(h1.join_buckets.len(), 1);

        // Node 2's empty sentinel shuffle also arrives before SqlJoinScatter.
        h1.on_msg(
            2,
            Msg::SqlJoinShuffle {
                req_id: 99,
                coordinator: 0,
                expected_senders: 3,
                sql: sql.into(),
                left_key_col: "id".into(),
                right_key_col: "oid".into(),
                left_is_json: true,
                right_is_json: true,
                payload: query::distributed::encode_join_bucket(&[], &[]),
            },
            &mut out,
        );
        assert!(out.is_empty());
        assert_eq!(h1.join_buckets[&(0, 99)].received, 2);

        // Now SqlJoinScatter arrives on node 1: node 1 shuffles its local right row,
        // delivers target 1 locally via short-circuit (NEVER in outbox), and emits
        // target 0 & 2 shuffles + (if target_idx == 1) SqlJoinResult to coordinator 0.
        h1.on_msg(
            0,
            Msg::SqlJoinScatter {
                req_id: 99,
                coordinator: 0,
                sql: sql.into(),
                targets,
                left_key_col: "id".into(),
                right_key_col: "oid".into(),
                left_is_json: true,
                right_is_json: true,
            },
            &mut out,
        );
        assert!(
            out.iter().all(|(to, _)| *to != 1),
            "local short-circuit invariant: self_idx=1 must never appear in outbox"
        );
        assert!(
            h1.join_buckets.is_empty(),
            "all 3 senders arrived -> bucket executed and removed"
        );
        if target_idx == 1 {
            let res = out
                .iter()
                .find(|(to, m)| *to == 0 && matches!(m, Msg::SqlJoinResult { req_id: 99, .. }))
                .expect("SqlJoinResult sent to coordinator 0");
            if let Msg::SqlJoinResult { payload, .. } = &res.1 {
                assert_eq!(payload[0], SQL_PARTIAL_OK);
                let (cols, rows) = query::distributed::decode_named_rows(&payload[1..]).unwrap();
                assert_eq!(cols, vec!["u.name", "o.item"]);
                assert_eq!(
                    rows,
                    vec![vec![Some("alice".into()), Some("laptop".into())]]
                );
            }
        }
    }

    #[test]
    fn sweep_sql_timeouts_cleans_join_gathers_and_orphaned_buckets() {
        let cluster = cluster3();
        let store0 = Arc::new(Store::with_shards_seed(1, 0));
        let mut h0 = make_handler(0, cluster, store0);
        let mut out = Vec::new();

        // Start a distributed join from coordinator 0.
        h0.start_sql_join(
            SqlJoinReq {
                conn_id: 55,
                correlation: 1234,
                sql: "SELECT u.name, o.item FROM users u JOIN orders o ON u.id = o.uid".into(),
                meta: JoinMeta {
                    left_key_col: "id".into(),
                    right_key_col: "oid".into(),
                    left_is_json: true,
                    right_is_json: true,
                },
            },
            &mut out,
        );
        assert_eq!(h0.join_gathers.len(), 1);
        // Orphaned peer bucket from another coordinator (e.g., node 2 crashed mid-shuffle).
        h0.on_msg(
            2,
            Msg::SqlJoinShuffle {
                req_id: 777,
                coordinator: 2,
                expected_senders: 3,
                sql: "SELECT u.name, o.item FROM users u JOIN orders o ON u.id = o.uid".into(),
                left_key_col: "id".into(),
                right_key_col: "oid".into(),
                left_is_json: true,
                right_is_json: true,
                payload: query::distributed::encode_join_bucket(&[], &[]),
            },
            &mut out,
        );
        assert_eq!(h0.join_buckets.len(), 2); // req 1 (expected 3, got 1 from self) + req 777

        for _ in 0..SQL_GATHER_TIMEOUT {
            h0.sweep_sql_timeouts();
        }
        assert!(h0.join_gathers.is_empty(), "timed-out join gather removed");
        assert!(
            h0.join_buckets.is_empty(),
            "stale orphaned join buckets evicted"
        );
        let delivered = h0.broker.drain(55);
        assert_eq!(delivered.len(), 1);
        let (frames, _) = protocol::frame::read_message(&delivered[0]).unwrap();
        assert_eq!(protocol::message::msg_type(&frames), 0); // TimeoutException error frame
        assert_eq!(protocol::message::correlation_id(&frames), 1234);
    }
}
