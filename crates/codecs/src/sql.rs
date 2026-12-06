//! SqlExecute / SqlClose / SqlFetch codecs (batch single-page + continuous
//! multi-page streaming cursors keyed by `SqlQueryId`).
//!
//! Request layout: an initial frame with fixed fields (timeout/cursor/result-type/
//! skip), then the SQL string, parameters, schema, and `SqlQueryId` (32-byte
//! struct). `SqlFetch` and `SqlClose` carry the same `SqlQueryId` struct.
//!
//! Response (SqlExecute, type 2163713): initial frame [update_count i64 @13], then
//! `List<SqlColumnMetadata>` (nullable), a nullable `SqlPage`, and a nullable
//! `SqlError`. Every column is VARCHAR (type id 0).

use crate::{begin_frame, end_frame};
use protocol::fixed::{try_read_i32_le, write_i32_le, write_i64_le};
use protocol::frame::{Frame, BEGIN_DS, END_DS};
use protocol::primitives::{decode_string, initial_frame, null_frame, string_frame};

const SQL_VARCHAR: i32 = 0;
pub const MAX_SQL_COLS: usize = 4096;
pub const MAX_FETCH_BUFFER_SIZE: i32 = 1_048_576;

/// 32-byte Hazelcast `SqlQueryId` (`memberHigh/Low`, `localHigh/Low`).
pub type SqlQueryId = [u8; 32];

/// The SQL string from a SqlExecute request (first var-frame after the header).
pub fn decode_execute_sql(frames: &[Frame]) -> Option<String> {
    decode_string(frames.get(1)?).ok()
}

/// Extract the 32-byte `SqlQueryId` struct from a `SqlExecute`, `SqlFetch`, or
/// `SqlClose` request (located as the final `BEGIN ... END` struct in `frames`).
pub fn decode_query_id(frames: &[Frame]) -> Option<SqlQueryId> {
    // Walk backwards to find the last BEGIN..END struct containing a >=32-byte body.
    for i in (1..frames.len()).rev() {
        if frames[i].flags & END_DS != 0 && i >= 2 {
            let body = &frames[i - 1];
            let begin = &frames[i - 2];
            if begin.flags & BEGIN_DS != 0 && body.content.len() >= 32 {
                let mut id = [0u8; 32];
                id.copy_from_slice(&body.content[..32]);
                return Some(id);
            }
        }
    }
    None
}

/// Decode `cursorBufferSize` from a `SqlFetch` request (int @16, default 4096).
pub fn decode_fetch_buffer_size(frames: &[Frame]) -> usize {
    frames
        .first()
        .and_then(|f| try_read_i32_le(&f.content, 16))
        .map(|v| v.clamp(1, MAX_FETCH_BUFFER_SIZE) as usize)
        .unwrap_or(4096)
}

fn push_page(out: &mut Vec<Frame>, ncols: usize, rows: &[Vec<Option<String>>], is_last: bool) {
    out.push(begin_frame());
    out.push(Frame {
        flags: 0,
        content: vec![is_last as u8],
    });
    out.push(Frame {
        flags: 0,
        content: vec![0u8; ncols * 4], // all VARCHAR (0)
    });
    for col in 0..ncols {
        out.push(begin_frame()); // List<String> contains-nullable
        for row in rows {
            match row.get(col).and_then(|c| c.as_ref()) {
                Some(s) => out.push(string_frame(s)),
                None => out.push(null_frame()),
            }
        }
        out.push(end_frame());
    }
    out.push(end_frame());
}

/// A successful single-page (final) SqlExecute response.
pub fn encode_execute_response(columns: &[String], rows: &[Vec<Option<String>>]) -> Vec<Frame> {
    encode_execute_page_response(columns, rows, true)
}

/// A successful SqlExecute response with configurable `is_last` (false for
/// continuous/streaming queries with subsequent `SqlFetch` pages).
pub fn encode_execute_page_response(
    columns: &[String],
    rows: &[Vec<Option<String>>],
    is_last: bool,
) -> Vec<Frame> {
    let mut hdr = vec![0u8; 21]; // type@0, corr@4, backupAcks@12, update_count i64 @13
    write_i32_le(&mut hdr, 0, 2163713);
    write_i64_le(&mut hdr, 13, -1); // -1 == this is a row result, not an update
    let mut out = vec![initial_frame(hdr)];

    // row_metadata: List<SqlColumnMetadata> (non-null).
    out.push(begin_frame());
    for name in columns {
        out.push(begin_frame()); // column struct BEGIN
        let mut meta = vec![0u8; 5]; // type i32 @0 (VARCHAR), nullable u8 @4
        write_i32_le(&mut meta, 0, SQL_VARCHAR);
        meta[4] = 1; // nullable
        out.push(Frame {
            flags: 0,
            content: meta,
        });
        out.push(string_frame(name));
        out.push(end_frame());
    }
    out.push(end_frame());

    push_page(&mut out, columns.len(), rows, is_last);
    out.push(null_frame()); // error: null
    out
}

/// A SqlExecute response for a non-row statement (DDL/DML/JOB): update_count=0,
/// null metadata/page/error.
pub fn encode_void_response() -> Vec<Frame> {
    let mut hdr = vec![0u8; 21]; // type@0, corr@4, backupAcks@12, update_count i64 @13
    write_i32_le(&mut hdr, 0, 2163713);
    write_i64_le(&mut hdr, 13, 0);
    vec![initial_frame(hdr), null_frame(), null_frame(), null_frame()]
}

/// SqlClose response (empty ack), type 2163457.
pub fn encode_close_response() -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, 2163457);
    vec![initial_frame(c)]
}

/// SqlFetch response (type 2163969): an empty final page + null error.
pub fn encode_fetch_response() -> Vec<Frame> {
    encode_fetch_page_response(0, &[], true)
}

/// SqlFetch response (type 2163969) carrying a page of rows and `is_last`.
pub fn encode_fetch_page_response(
    ncols: usize,
    rows: &[Vec<Option<String>>],
    is_last: bool,
) -> Vec<Frame> {
    let mut c = vec![0u8; 13];
    write_i32_le(&mut c, 0, 2163969);
    let mut out = vec![initial_frame(c)];
    push_page(&mut out, ncols, rows, is_last);
    out.push(null_frame()); // error null
    out
}

/// Build a `SqlExecute` request carrying `sql` and `query_id` (for tests/drivers).
pub fn encode_execute_request(sql: &str, query_id: SqlQueryId, corr: i64) -> Vec<Frame> {
    let mut hdr = vec![0u8; 30];
    write_i32_le(&mut hdr, 0, 2163712);
    write_i64_le(&mut hdr, 4, corr);
    write_i32_le(&mut hdr, 24, 4096);
    vec![
        initial_frame(hdr),
        string_frame(sql),
        begin_frame(),
        end_frame(), // empty params
        null_frame(),
        begin_frame(),
        initial_frame(query_id.to_vec()),
        end_frame(),
    ]
}

/// Build a `SqlFetch` request for `query_id` with `cursor_buffer_size`.
pub fn encode_fetch_request(
    query_id: SqlQueryId,
    cursor_buffer_size: i32,
    corr: i64,
) -> Vec<Frame> {
    let mut hdr = vec![0u8; 20];
    write_i32_le(&mut hdr, 0, 2163968);
    write_i64_le(&mut hdr, 4, corr);
    write_i32_le(&mut hdr, 16, cursor_buffer_size);
    vec![
        initial_frame(hdr),
        begin_frame(),
        initial_frame(query_id.to_vec()),
        end_frame(),
    ]
}

/// Build a `SqlClose` request for `query_id`.
pub fn encode_close_request(query_id: SqlQueryId, corr: i64) -> Vec<Frame> {
    let mut hdr = vec![0u8; 16];
    write_i32_le(&mut hdr, 0, 2163456);
    write_i64_le(&mut hdr, 4, corr);
    vec![
        initial_frame(hdr),
        begin_frame(),
        initial_frame(query_id.to_vec()),
        end_frame(),
    ]
}

/// Decode a `SqlPage` starting at `page_begin_idx` into `(is_last, rows)`.
pub fn decode_page(
    frames: &[Frame],
    page_begin_idx: usize,
) -> Option<(bool, Vec<Vec<Option<String>>>)> {
    if frames.get(page_begin_idx)?.flags & BEGIN_DS == 0 {
        return None;
    }
    let last_idx = page_begin_idx.checked_add(1)?;
    let types_idx = page_begin_idx.checked_add(2)?;
    let mut p = page_begin_idx.checked_add(3)?;

    let is_last = *frames.get(last_idx)?.content.first()? != 0;
    let types_len = frames.get(types_idx)?.content.len();
    if types_len % 4 != 0 {
        return None;
    }
    let ncols = types_len / 4;
    let remaining_frames = frames.len().saturating_sub(p);
    if ncols > MAX_SQL_COLS || ncols.saturating_mul(2) > remaining_frames {
        return None;
    }
    let mut col_vals: Vec<Vec<Option<String>>> = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        // Expect BEGIN
        if frames.get(p)?.flags & BEGIN_DS == 0 {
            return None;
        }
        p += 1;
        let mut vals = Vec::new();
        while p < frames.len() && frames[p].flags & END_DS == 0 {
            if frames[p].flags & protocol::frame::IS_NULL != 0 {
                vals.push(None);
            } else {
                vals.push(Some(decode_string(&frames[p]).ok()?));
            }
            p += 1;
        }
        if frames.get(p)?.flags & END_DS == 0 {
            return None;
        }
        p += 1; // skip END
        col_vals.push(vals);
    }
    if frames.get(p)?.flags & END_DS == 0 {
        return None;
    }
    let nrows = col_vals.first().map(|c| c.len()).unwrap_or(0);
    let mut rows = Vec::with_capacity(nrows);
    for r in 0..nrows {
        rows.push(
            col_vals
                .iter()
                .map(|c| c.get(r).cloned().flatten())
                .collect(),
        );
    }
    Some((is_last, rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_id_and_streaming_page_roundtrip() {
        let qid = [7u8; 32];
        let exec = encode_execute_request("SELECT STREAM * FROM events", qid, 1);
        assert_eq!(
            decode_execute_sql(&exec).as_deref(),
            Some("SELECT STREAM * FROM events")
        );
        assert_eq!(decode_query_id(&exec), Some(qid));

        let fetch = encode_fetch_request(qid, 128, 2);
        assert_eq!(decode_query_id(&fetch), Some(qid));
        assert_eq!(decode_fetch_buffer_size(&fetch), 128);

        let close = encode_close_request(qid, 3);
        assert_eq!(decode_query_id(&close), Some(qid));

        let resp = encode_fetch_page_response(
            2,
            &[
                vec![Some("a".into()), Some("1".into())],
                vec![Some("b".into()), None],
            ],
            false,
        );
        let (is_last, rows) = decode_page(&resp, 1).unwrap();
        assert!(!is_last);
        assert_eq!(
            rows,
            vec![
                vec![Some("a".into()), Some("1".into())],
                vec![Some("b".into()), None],
            ]
        );
    }
}
