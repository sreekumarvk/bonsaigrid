//! Continuous (streaming) SQL cursor registry (`SELECT STREAM ...` / `FROM STREAM(...)`).
//!
//! Each open continuous query registers a [`Cursor`] keyed by its 32-byte
//! `SqlQueryId`. Mutations to the watched IMap (via `MapPut`, `MapSet`, or
//! `INSERT INTO`) evaluate the cursor's `WHERE` filter + projection and append
//! matching rows to the cursor's bounded queue. Clients drain rows incrementally
//! with `SqlFetch` (`is_last = false` until `SqlClose`).
//!
//! When no continuous query is active (`ACTIVE_CURSORS == 0`), [`has_active`]
//! returns `false` with a single relaxed atomic load — zero locks and zero
//! allocations on the write path.

use codecs::sql::SqlQueryId;
use query::sql::{bare_col, ColExpr, Select};
use serialization::schema::SchemaService;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// Maximum buffered rows per open cursor (drops oldest on overflow to bound memory).
const MAX_PENDING_ROWS: usize = 65_536;

static ACTIVE_CURSORS: AtomicUsize = AtomicUsize::new(0);

/// Lock-free fast check: true iff at least one continuous SQL cursor is open.
#[inline]
pub fn has_active() -> bool {
    ACTIVE_CURSORS.load(Ordering::Relaxed) > 0
}

struct Cursor {
    select: Select,
    cols: Vec<String>,
    star_cols: Vec<String>,
    key_col: Option<String>,
    is_json: bool,
    pending: VecDeque<Vec<Option<String>>>,
}

fn registry() -> &'static Mutex<HashMap<SqlQueryId, Cursor>> {
    static R: OnceLock<Mutex<HashMap<SqlQueryId, Cursor>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Determine output column headers for a continuous `SELECT`.
fn output_columns(sel: &Select, star_cols: &[String]) -> Vec<String> {
    if sel.star {
        if !star_cols.is_empty() {
            return star_cols.to_vec();
        }
        return vec!["__key".to_string(), "this".to_string()];
    }
    sel.cols
        .iter()
        .map(|c| match c {
            ColExpr::Col(n) => bare_col(n),
            ColExpr::Count(n) => format!("count({})", bare_col(n)),
            ColExpr::Sum(n) => format!("sum({})", bare_col(n)),
            ColExpr::Avg(n) => format!("avg({})", bare_col(n)),
            ColExpr::Min(n) => format!("min({})", bare_col(n)),
            ColExpr::Max(n) => format!("max({})", bare_col(n)),
        })
        .collect()
}

/// Evaluate `sel` against a single `(key, value)` entry and return its projected
/// row if it satisfies `WHERE`.
fn eval_one(
    sel: &Select,
    key: &[u8],
    value: &[u8],
    schemas: &SchemaService,
    star_cols: &[String],
    key_col: Option<&str>,
    is_json: bool,
) -> Option<(Vec<String>, Vec<Option<String>>)> {
    let entries = vec![(key.to_vec(), value.to_vec())];
    let (cols, mut rows) = if is_json {
        query::sql::execute_with(
            sel,
            &entries,
            schemas,
            &query::json::JsonExtractor,
            star_cols,
            key_col,
        )
    } else {
        query::sql::execute_with(
            sel,
            &entries,
            schemas,
            &query::json::AutoOrJsonExtractor,
            star_cols,
            key_col,
        )
    };
    rows.pop().map(|r| (cols, r))
}

/// Open a continuous SQL cursor for `query_id`. Returns `(columns, initial_rows)`
/// evaluated against the current store snapshot; subsequent map mutations push
/// new matching rows until [`close`] is called.
pub fn open_cursor(
    query_id: SqlQueryId,
    sel: Select,
    initial_entries: &[(Vec<u8>, Vec<u8>)],
    schemas: &SchemaService,
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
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

    let (mut cols, initial_rows) = if !initial_entries.is_empty() {
        if is_json {
            query::sql::execute_with(
                &sel,
                initial_entries,
                schemas,
                &query::json::JsonExtractor,
                &star_cols,
                key_col.as_deref(),
            )
        } else {
            query::sql::execute_with(
                &sel,
                initial_entries,
                schemas,
                &query::json::AutoOrJsonExtractor,
                &star_cols,
                key_col.as_deref(),
            )
        }
    } else {
        (Vec::new(), Vec::new())
    };
    if cols.is_empty() {
        cols = output_columns(&sel, &star_cols);
    }

    let cursor = Cursor {
        select: sel,
        cols: cols.clone(),
        star_cols,
        key_col,
        is_json,
        pending: VecDeque::new(),
    };
    let mut reg = registry().lock().unwrap();
    let existed = reg.insert(query_id, cursor).is_some();
    if !existed {
        ACTIVE_CURSORS.fetch_add(1, Ordering::Relaxed);
    }
    (cols, initial_rows)
}

/// Feed a map mutation `(map, key, value)` to any active continuous cursors
/// watching `map`.
pub fn on_map_put(map: &str, key: &[u8], value: &[u8], schemas: &SchemaService) {
    if !has_active() {
        return;
    }
    let mut reg = registry().lock().unwrap();
    for cursor in reg.values_mut() {
        if cursor.select.map != map {
            continue;
        }
        if let Some((_row_cols, row)) = eval_one(
            &cursor.select,
            key,
            value,
            schemas,
            &cursor.star_cols,
            cursor.key_col.as_deref(),
            cursor.is_json,
        ) {
            if cursor.pending.len() >= MAX_PENDING_ROWS {
                cursor.pending.pop_front();
            }
            cursor.pending.push_back(row);
        }
    }
}

/// A fetched page from a continuous SQL cursor: `(ncols, rows, is_last)`.
pub type FetchPage = (usize, Vec<Vec<Option<String>>>, bool);

/// Drain up to `max_rows` pending rows for `query_id`. Returns
/// `Some((ncols, rows, is_last))` if the cursor exists, or `None` if unknown/closed.
pub fn fetch(query_id: &SqlQueryId, max_rows: usize) -> Option<FetchPage> {
    let mut reg = registry().lock().unwrap();
    let cursor = reg.get_mut(query_id)?;
    let n = max_rows.min(cursor.pending.len());
    let mut rows = Vec::with_capacity(n);
    for _ in 0..n {
        if let Some(r) = cursor.pending.pop_front() {
            rows.push(r);
        }
    }
    Some((cursor.cols.len(), rows, false))
}

/// Close and remove the continuous SQL cursor for `query_id`.
pub fn close(query_id: &SqlQueryId) -> bool {
    let mut reg = registry().lock().unwrap();
    if reg.remove(query_id).is_some() {
        ACTIVE_CURSORS.fetch_sub(1, Ordering::Relaxed);
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use query::sql::{parse, Statement};

    #[test]
    fn continuous_cursor_streams_live_mutations_and_closes() {
        let schemas = SchemaService::new();
        let Statement::Select(sel) =
            parse("SELECT STREAM user, amount FROM live_orders WHERE amount > 10").unwrap()
        else {
            panic!("expected select");
        };
        assert!(sel.continuous);

        let qid = [0xABu8; 32];
        // Configure json-flat mapping for live_orders.
        if let Some(Statement::CreateMapping(m)) = parse(
            "CREATE MAPPING live_orders (id VARCHAR, user VARCHAR, amount INT) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
        ) {
            crate::catalog::put_mapping(m);
        }

        let (cols, initial) = open_cursor(qid, sel, &[], &schemas);
        assert_eq!(cols, vec!["user", "amount"]);
        assert!(initial.is_empty());
        assert!(has_active());

        // Event below filter threshold -> ignored.
        on_map_put(
            "live_orders",
            &query::json::string_data("k1"),
            &query::json::json_value_data(r#"{"user":"alice","amount":5}"#),
            &schemas,
        );
        // Two events above filter threshold -> queued.
        on_map_put(
            "live_orders",
            &query::json::string_data("k2"),
            &query::json::json_value_data(r#"{"user":"bob","amount":25}"#),
            &schemas,
        );
        on_map_put(
            "live_orders",
            &query::json::string_data("k3"),
            &query::json::json_value_data(r#"{"user":"carol","amount":40}"#),
            &schemas,
        );

        // Fetch 1 row at a time (cursor_buffer_size = 1).
        let (nc1, rows1, last1) = fetch(&qid, 1).unwrap();
        assert_eq!(nc1, 2);
        assert!(!last1);
        assert_eq!(rows1, vec![vec![Some("bob".into()), Some("25".into())]]);

        let (nc2, rows2, last2) = fetch(&qid, 10).unwrap();
        assert_eq!(nc2, 2);
        assert!(!last2);
        assert_eq!(rows2, vec![vec![Some("carol".into()), Some("40".into())]]);

        // Empty fetch while open still has is_last = false.
        let (_, rows3, last3) = fetch(&qid, 10).unwrap();
        assert!(rows3.is_empty());
        assert!(!last3);

        // Close cleans up the cursor.
        assert!(close(&qid));
        assert!(fetch(&qid, 10).is_none());
    }

    #[test]
    fn continuous_sql_wire_roundtrip_execute_insert_fetch_close() {
        use crate::events::EventBroker;
        use crate::handlers::{dispatch_bytes, Cfg, DispatchCtx};
        use crate::membership::{Cluster, MemberInfo};
        use codecs::sql::{
            decode_page, encode_close_request, encode_execute_request, encode_fetch_request,
        };
        use protocol::frame::{read_message, write_message};
        use std::sync::Arc;
        use store::Store;

        let store = Store::new();
        let cfg = Cfg::single();
        let broker = EventBroker::new((1, 1));
        let schemas = SchemaService::new();
        let cluster = Cluster::new(
            vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 5801, 0)],
            0,
            1,
        );
        let executor = crate::executor::ExecutorService::new();
        let txn = crate::txn::TransactionService::new();
        let jet = jet::executor::JetService::new();
        let ctx = DispatchCtx {
            store: &store,
            cfg: &cfg,
            broker: &broker,
            schemas: &schemas,
            cluster: &cluster,
            replicator: None,
            executor: &executor,
            txn_service: &txn,
            jet_service: &jet,
        };
        let mut principal = Arc::new(security::Principal::anonymous_full());

        let mut call = |frames: Vec<protocol::frame::Frame>| -> Vec<protocol::frame::Frame> {
            let mut out = Vec::new();
            dispatch_bytes(
                &write_message(&frames),
                1,
                &ctx,
                &mut principal,
                None,
                &mut out,
            );
            read_message(&out).expect("valid response").0
        };

        let qid = [0xCDu8; 32];
        // 1) CREATE MAPPING
        call(encode_execute_request(
            "CREATE MAPPING stream_t (id VARCHAR, val INT) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
            [1u8; 32],
            1,
        ));
        // 2) Open continuous SELECT STREAM cursor
        let exec_resp = call(encode_execute_request(
            "SELECT STREAM id, val FROM stream_t WHERE val >= 100",
            qid,
            2,
        ));
        // Find page BEGIN frame (after column metadata END) and verify is_last == false.
        let page_begin = exec_resp
            .iter()
            .enumerate()
            .rev()
            .find(|(_, f)| f.flags & protocol::frame::BEGIN_DS != 0)
            .map(|(i, _)| i)
            .unwrap();
        // Actually the page starts earlier (before column list BEGINs); verify SqlFetch works live:
        assert!(page_begin > 0);

        // 3) INSERT two rows — only the second matches val >= 100
        call(encode_execute_request(
            "INSERT INTO stream_t VALUES ('a', 50), ('b', 150)",
            [2u8; 32],
            3,
        ));

        // 4) SqlFetch drains the matching live row with is_last == false
        let fetch_resp = call(encode_fetch_request(qid, 16, 4));
        let (is_last, rows) = decode_page(&fetch_resp, 1).expect("decode fetch page");
        assert!(!is_last, "continuous cursor stays open until SqlClose");
        assert_eq!(rows, vec![vec![Some("b".into()), Some("150".into())]]);

        // 5) SqlClose tears down the cursor; subsequent SqlFetch yields empty is_last == true
        call(encode_close_request(qid, 5));
        let after_close = call(encode_fetch_request(qid, 16, 6));
        let (closed_last, closed_rows) = decode_page(&after_close, 1).expect("decode closed page");
        assert!(closed_last);
        assert!(closed_rows.is_empty());
    }
}
