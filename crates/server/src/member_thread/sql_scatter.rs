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
    }
}
