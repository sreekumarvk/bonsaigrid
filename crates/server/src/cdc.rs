//! Change Data Capture (CDC) connector for PostgreSQL — the log-based analog of the
//! JDBC batch loader. It reads committed INSERT/UPDATE/DELETE from the write-ahead
//! log via a logical-replication slot (the built-in `test_decoding` output plugin),
//! polled through `pg_logical_slot_get_changes` — so no reads hit the source tables
//! and every mutation is captured in commit order. Blocking, on its own connector
//! thread (off the reactor hot path). Requires the server to run with
//! `wal_level = logical`.

use postgres::{Client, NoTls};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeOp {
    Insert,
    Update,
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub op: ChangeOp,
    pub table: String,                  // "schema.table"
    pub columns: Vec<(String, String)>, // (column, value-as-text)
}

impl Change {
    /// The value of a captured column, if present.
    pub fn get(&self, col: &str) -> Option<&str> {
        self.columns
            .iter()
            .find(|(c, _)| c == col)
            .map(|(_, v)| v.as_str())
    }
}

pub struct CdcSource {
    client: Client,
    slot: String,
}

impl CdcSource {
    /// Connect and attach to the logical slot `slot` with the `test_decoding` plugin.
    /// Reuses an existing slot non-destructively so unconsumed WAL changes are preserved
    /// across reconnects; creates the slot if it does not yet exist.
    pub fn connect(conn_str: &str, slot: &str) -> Result<CdcSource, String> {
        let mut client = Client::connect(conn_str, NoTls).map_err(|e| e.to_string())?;
        let existing = client
            .query_opt(
                "SELECT plugin FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .map_err(|e| e.to_string())?;
        match existing {
            Some(row) => {
                let plugin: Option<String> = row.get(0);
                if plugin.as_deref() != Some("test_decoding") {
                    return Err(format!(
                        "replication slot '{slot}' exists with incompatible plugin {:?}",
                        plugin
                    ));
                }
            }
            None => {
                client
                    .query(
                        "SELECT pg_create_logical_replication_slot($1, 'test_decoding')",
                        &[&slot],
                    )
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(CdcSource {
            client,
            slot: slot.to_string(),
        })
    }

    /// Consume all changes committed since the last poll (advances the slot).
    pub fn poll(&mut self) -> Result<Vec<Change>, String> {
        let rows = self
            .client
            .query(
                "SELECT data FROM pg_logical_slot_get_changes($1, NULL, NULL)",
                &[&self.slot],
            )
            .map_err(|e| e.to_string())?;
        let mut changes = Vec::new();
        for row in &rows {
            let line: String = row.get(0);
            if let Some(c) = parse_change(&line) {
                changes.push(c);
            }
        }
        Ok(changes)
    }

    /// Release the slot (so the WAL it pins can be reclaimed).
    pub fn drop_slot(&mut self) -> Result<(), String> {
        self.client
            .execute("SELECT pg_drop_replication_slot($1)", &[&self.slot])
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}

/// Parse one `test_decoding` line, e.g.
/// `table public.users: INSERT: id[integer]:1 name[text]:'alice'`.
/// `BEGIN`/`COMMIT` lines (and anything unrecognized) yield `None`.
fn parse_change(line: &str) -> Option<Change> {
    let rest = line.strip_prefix("table ")?;
    let (table, rest) = rest.split_once(": ")?; // "public.users", "INSERT: id[..]:1 ..."
    let (op_str, cols) = rest.split_once(": ").unwrap_or((rest, ""));
    let op = match op_str {
        "INSERT" => ChangeOp::Insert,
        "UPDATE" => ChangeOp::Update,
        "DELETE" => ChangeOp::Delete,
        _ => return None,
    };
    Some(Change {
        op,
        table: table.to_string(),
        columns: parse_columns(cols),
    })
}

/// Parse `name[type]:value name[type]:'quoted value' …` into (name, value) pairs.
/// Quoted (text) values may contain spaces; a doubled `''` is a literal quote.
/// UTF-8 safe and bounds-checked against missing brackets/colons or unclosed quotes.
fn parse_columns(s: &str) -> Vec<(String, String)> {
    let mut cols = Vec::new();
    let mut rest = s;
    while !rest.is_empty() {
        rest = rest.trim_start_matches(' ');
        if rest.is_empty() {
            break;
        }
        let Some(open_br) = rest.find('[') else {
            // Token without `[type]:` (e.g. `(no-tuple-data)` or malformed tail); skip token.
            match rest.find(' ') {
                Some(sp) => {
                    rest = &rest[sp + 1..];
                    continue;
                }
                None => break,
            }
        };
        let space_before = rest[..open_br].find(' ');
        if let Some(sp) = space_before {
            // Standalone token before this column (e.g. `(no-tuple-data) col[int]:1`)
            rest = &rest[sp + 1..];
            continue;
        }
        let name = &rest[..open_br];
        let after_open = &rest[open_br + 1..];
        let Some(close_br) = after_open.find(']') else {
            break; // unclosed `[type`
        };
        let after_close = &after_open[close_br + 1..];
        let Some(after_colon) = after_close.strip_prefix(':') else {
            // Missing `:` after `[type]`; skip to next space if any.
            match after_close.find(' ') {
                Some(sp) => {
                    rest = &after_close[sp + 1..];
                    continue;
                }
                None => break,
            }
        };
        if let Some(mut quoted) = after_colon.strip_prefix('\'') {
            let mut value = String::new();
            loop {
                match quoted.find('\'') {
                    Some(q) => {
                        value.push_str(&quoted[..q]);
                        let tail = &quoted[q + 1..];
                        if let Some(after_escaped) = tail.strip_prefix('\'') {
                            value.push('\'');
                            quoted = after_escaped;
                        } else {
                            rest = tail;
                            break;
                        }
                    }
                    None => {
                        // Unclosed quote: consume remainder cleanly without panicking.
                        value.push_str(quoted);
                        rest = "";
                        break;
                    }
                }
            }
            cols.push((name.to_string(), value));
        } else {
            match after_colon.find(' ') {
                Some(sp) => {
                    cols.push((name.to_string(), after_colon[..sp].to_string()));
                    rest = &after_colon[sp + 1..];
                }
                None => {
                    cols.push((name.to_string(), after_colon.to_string()));
                    break;
                }
            }
        }
    }
    cols
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_test_decoding_lines() {
        assert_eq!(parse_change("BEGIN 745"), None);
        assert_eq!(parse_change("COMMIT 745"), None);

        let ins = parse_change(
            "table public.users: INSERT: id[integer]:1 name[text]:'alice' active[boolean]:true",
        )
        .unwrap();
        assert_eq!(ins.op, ChangeOp::Insert);
        assert_eq!(ins.table, "public.users");
        assert_eq!(ins.get("id"), Some("1"));
        assert_eq!(ins.get("name"), Some("alice"));
        assert_eq!(ins.get("active"), Some("true"));

        // quoted value with spaces + a doubled quote
        let upd =
            parse_change("table public.users: UPDATE: id[integer]:1 name[text]:'a b''c'").unwrap();
        assert_eq!(upd.op, ChangeOp::Update);
        assert_eq!(upd.get("name"), Some("a b'c"));

        let del = parse_change("table public.users: DELETE: id[integer]:7").unwrap();
        assert_eq!(del.op, ChangeOp::Delete);
        assert_eq!(del.get("id"), Some("7"));

        // UTF-8 multi-byte characters in column names and quoted values
        let utf8 = parse_change(
            "table public.items: INSERT: naïve[text]:'héllo 🦀''world' count[integer]:3",
        )
        .unwrap();
        assert_eq!(utf8.get("naïve"), Some("héllo 🦀'world"));
        assert_eq!(utf8.get("count"), Some("3"));

        // Malformed / missing brackets / (no-tuple-data) / unclosed quote must not panic
        let notuple = parse_change("table public.items: DELETE: (no-tuple-data)").unwrap();
        assert!(notuple.columns.is_empty());
        assert_eq!(parse_columns("broken_no_bracket"), vec![]);
        assert_eq!(parse_columns("a[int"), vec![]);
        assert_eq!(
            parse_columns("a[int] x[int]:1"),
            vec![("x".into(), "1".into())]
        );
        let unclosed = parse_columns("msg[text]:'abc 🦀");
        assert_eq!(unclosed, vec![("msg".into(), "abc 🦀".into())]);
    }
}
