//! A minimal SQL surface: `SELECT <cols|*> FROM <map> [WHERE <cond> [AND ...]]`
//! over Compact IMap values. Reuses the predicate evaluator and Compact extractor.
//! Columns are returned as text (VARCHAR) — enough to make the SQL API work; full
//! typing/optimization/joins are out of scope.

use crate::{CompiledPredicate, Op, Predicate};
use serialization::compact::{AutoExtractor, FieldExtractor, FieldValue};
use serialization::schema::SchemaService;
use std::collections::HashMap;

const MAX_HOP_WINDOWS: usize = 1024;
const MAX_EXPR_DEPTH: usize = 64;

type GroupEntriesMap<'a> = HashMap<Vec<Option<String>>, Vec<&'a (Vec<u8>, Vec<u8>)>>;
type SessionBucketMap<'a> = HashMap<Vec<Option<String>>, Vec<(i64, &'a (Vec<u8>, Vec<u8>))>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColType {
    Varchar,
    Int,
    Bigint,
    Double,
    Boolean,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MappingKind {
    Imap,
    Kafka,
    File,
    Socket,
    Jdbc,
    Cdc,
}

/// A `CREATE MAPPING` definition (catalog entry).
#[derive(Clone, Debug, PartialEq)]
pub struct Mapping {
    pub name: String,
    pub kind: MappingKind,
    pub columns: Vec<(String, ColType)>,
    pub options: HashMap<String, String>,
}

impl Mapping {
    pub fn option(&self, k: &str) -> Option<&str> {
        self.options.get(k).map(|s| s.as_str())
    }
    pub fn value_format(&self) -> &str {
        self.option("valueFormat").unwrap_or("compact")
    }
}

/// An `INSERT INTO <mapping> VALUES (..),(..)`.
#[derive(Clone, Debug, PartialEq)]
pub struct Insert {
    pub mapping: String,
    pub rows: Vec<Vec<FieldValue>>,
}

/// A `CREATE JOB <name> AS SINK INTO <sink> <select>`.
#[derive(Clone, Debug, PartialEq)]
pub struct Job {
    pub name: String,
    pub sink: String,
    pub select: Select,
}

#[derive(Debug, PartialEq)]
pub enum Statement {
    Select(Select),
    CreateMapping(Mapping),
    Insert(Insert),
    CreateJob(Job),
    DropJob { name: String, if_exists: bool },
}

#[derive(Clone, Debug, PartialEq)]
pub enum ColExpr {
    Col(String),
    Count(String),
    Sum(String),
    Avg(String),
    Min(String),
    Max(String),
}

/// A join clause: `[INNER] JOIN <right> [[AS] <right_alias>] ON <left_col> = <right_col>`.
#[derive(Clone, Debug, PartialEq)]
pub struct Join {
    pub right: String,
    pub left_col: String,
    pub right_col: String,
    pub left_alias: Option<String>,
    pub right_alias: Option<String>,
}

/// A windowing table function in the FROM clause. Simplified form of Hazelcast's
/// `TABLE(TUMBLE(TABLE m, DESCRIPTOR(ts), INTERVAL ...))`:
///   `TUMBLE(<map>, <ts_col>, <size>)` / `HOP(<map>, <ts_col>, <size>, <slide>)`
///   / `SESSION(<map>, <ts_col>, <gap>)`.
/// `window_start` / `window_end` become selectable/group-by columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowFunc {
    Tumble { size: i64 },
    Hop { size: i64, slide: i64 },
    Session { gap: i64 },
}

#[derive(Clone, Debug, PartialEq)]
pub struct WindowSpec {
    pub func: WindowFunc,
    pub ts_col: String,
}

impl WindowSpec {
    /// The `(start, end)` windows an event at `ts` belongs to.
    /// For `Session`, returns the single-event proto-session `(ts, ts + gap)`;
    /// adjacent/overlapping sessions are merged per group key during execution.
    pub fn windows(&self, ts: i64) -> Vec<(i64, i64)> {
        match self.func {
            WindowFunc::Tumble { size } => {
                if size <= 0 {
                    return Vec::new();
                }
                let s128 = (ts as i128).div_euclid(size as i128) * (size as i128);
                match (i64::try_from(s128), i64::try_from(s128 + size as i128)) {
                    (Ok(start), Ok(end)) => vec![(start, end)],
                    _ => Vec::new(),
                }
            }
            WindowFunc::Hop { size, slide } => {
                if size <= 0 || slide <= 0 {
                    return Vec::new();
                }
                let ts128 = ts as i128;
                let size128 = size as i128;
                let slide128 = slide as i128;
                let mut out = Vec::new();
                let mut s = ts128.div_euclid(slide128) * slide128;
                let limit = ts128 - size128;
                while s > limit && out.len() < MAX_HOP_WINDOWS {
                    if let (Ok(start), Ok(end)) = (i64::try_from(s), i64::try_from(s + size128)) {
                        out.push((start, end));
                    }
                    s -= slide128;
                }
                out.reverse();
                out
            }
            WindowFunc::Session { gap } => {
                if gap <= 0 {
                    return Vec::new();
                }
                match ts.checked_add(gap) {
                    Some(end) => vec![(ts, end)],
                    None => vec![(ts, i64::MAX)],
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Select {
    pub continuous: bool,
    pub is_distinct: bool,
    pub cols: Vec<ColExpr>,
    pub star: bool,
    pub map: String,
    pub window: Option<WindowSpec>,
    pub join: Option<Join>,
    pub filter: Option<Predicate>,
    pub group_by: Option<Vec<String>>,
    pub order_by: Option<(String, bool)>, // (col, is_desc)
    pub limit: Option<usize>,
}

/// Parse any supported statement, returning a descriptive error on invalid SQL.
pub fn parse_result(sql: &str) -> Result<Statement, String> {
    let mut t = Tokenizer::new(sql);
    let stmt = if t.keyword("select").is_some() {
        Statement::Select(parse_select_body(&mut t)?)
    } else if t.keyword("insert").is_some() {
        Statement::Insert(parse_insert(&mut t)?)
    } else if t.keyword("create").is_some() {
        if t.keyword("mapping").is_some() {
            Statement::CreateMapping(parse_create_mapping(&mut t)?)
        } else if t.keyword("job").is_some() {
            Statement::CreateJob(parse_create_job(&mut t)?)
        } else {
            return Err("expected MAPPING or JOB after CREATE".into());
        }
    } else if t.keyword("drop").is_some() {
        t.expect_keyword("job")?;
        let if_exists = if t.keyword("if").is_some() {
            t.expect_keyword("exists")?;
            true
        } else {
            false
        };
        let name = t.ident()?;
        Statement::DropJob { name, if_exists }
    } else {
        return Err("unsupported SQL statement".into());
    };
    let _ = t.symbol(";");
    t.skip_ws();
    if t.i != t.s.len() {
        return Err(format!(
            "unexpected trailing SQL near `{}`",
            String::from_utf8_lossy(&t.s[t.i..])
        ));
    }
    Ok(stmt)
}

/// Parse any supported statement.
pub fn parse(sql: &str) -> Option<Statement> {
    parse_result(sql).ok()
}

/// Convenience for callers/tests that only want a SELECT.
pub fn parse_select(sql: &str) -> Option<Select> {
    match parse(sql)? {
        Statement::Select(s) => Some(s),
        _ => None,
    }
}

fn parse_col_expr(t: &mut Tokenizer) -> Result<ColExpr, String> {
    t.skip_ws();
    if t.keyword("count").is_some() {
        t.expect_symbol("(")?;
        let arg = if t.symbol("*") {
            "*".to_string()
        } else {
            t.col_ref()?
        };
        t.expect_symbol(")")?;
        Ok(ColExpr::Count(arg))
    } else if t.keyword("sum").is_some() {
        t.expect_symbol("(")?;
        let arg = t.col_ref()?;
        t.expect_symbol(")")?;
        Ok(ColExpr::Sum(arg))
    } else if t.keyword("avg").is_some() {
        t.expect_symbol("(")?;
        let arg = t.col_ref()?;
        t.expect_symbol(")")?;
        Ok(ColExpr::Avg(arg))
    } else if t.keyword("min").is_some() {
        t.expect_symbol("(")?;
        let arg = t.col_ref()?;
        t.expect_symbol(")")?;
        Ok(ColExpr::Min(arg))
    } else if t.keyword("max").is_some() {
        t.expect_symbol("(")?;
        let arg = t.col_ref()?;
        t.expect_symbol(")")?;
        Ok(ColExpr::Max(arg))
    } else {
        let name = t.col_ref()?;
        Ok(ColExpr::Col(name))
    }
}

fn parse_select_body(t: &mut Tokenizer) -> Result<Select, String> {
    let mut continuous = t.keyword("stream").is_some();
    let is_distinct = t.keyword("distinct").is_some();
    let mut cols = Vec::new();
    let mut star = false;
    if t.symbol("*") {
        star = true;
    } else {
        cols.push(parse_col_expr(t)?);
        while t.symbol(",") {
            cols.push(parse_col_expr(t)?);
        }
    }
    t.expect_keyword("from")?;
    let (map, window, from_stream) = parse_from_source(t)?;
    continuous |= from_stream;
    let left_alias = parse_optional_alias(t)?;
    if t.keyword("left").is_some()
        || t.keyword("right").is_some()
        || t.keyword("full").is_some()
        || t.keyword("cross").is_some()
    {
        return Err("only INNER JOIN is supported".into());
    }
    let has_inner = t.keyword("inner").is_some();
    let join = if has_inner || t.keyword("join").is_some() {
        if has_inner {
            t.expect_keyword("join")?;
        }
        let right = t.ident()?;
        let right_alias = parse_optional_alias(t)?;
        t.expect_keyword("on")?;
        let a = t.col_ref()?;
        if t.op() != Some(Op::Eq) {
            return Err("expected '=' in JOIN ON clause".into());
        }
        let b = t.col_ref()?;
        // Normalize: left col belongs to `map`, right col to `right`.
        let (left_col, right_col) = split_join_cols(
            &map,
            left_alias.as_deref(),
            &right,
            right_alias.as_deref(),
            &a,
            &b,
        );
        Some(Join {
            right,
            left_col,
            right_col,
            left_alias,
            right_alias,
        })
    } else {
        None
    };
    let filter = if t.keyword("where").is_some() {
        Some(parse_or(t, 0)?)
    } else {
        None
    };

    let mut group_by = None;
    if t.keyword("group").is_some() {
        t.expect_keyword("by")?;
        let mut gcols = vec![t.ident()?];
        while t.symbol(",") {
            gcols.push(t.ident()?);
        }
        group_by = Some(gcols);
    }

    let mut order_by = None;
    if t.keyword("order").is_some() {
        t.expect_keyword("by")?;
        let col = t.col_ref()?;
        let is_desc = if t.keyword("desc").is_some() {
            true
        } else {
            let _ = t.keyword("asc");
            false
        };
        order_by = Some((col, is_desc));
    }

    let mut limit = None;
    if t.keyword("limit").is_some() {
        t.skip_ws();
        let start = t.i;
        while t.i < t.s.len() && t.s[t.i].is_ascii_digit() {
            t.i += 1;
        }
        if t.i == start {
            return Err("expected integer after LIMIT".into());
        }
        let num_str = std::str::from_utf8(&t.s[start..t.i])
            .map_err(|_| "invalid UTF-8 in LIMIT".to_string())?;
        limit = Some(
            num_str
                .parse::<usize>()
                .map_err(|_| "invalid LIMIT value".to_string())?,
        );
    }

    Ok(Select {
        continuous,
        is_distinct,
        cols,
        star,
        map,
        window,
        join,
        filter,
        group_by,
        order_by,
        limit,
    })
}

/// Parse the FROM source: either a plain map ident, `STREAM(map)`, or a
/// windowing table function `TUMBLE(map, ts_col, size)` /
/// `HOP(map, ts_col, size, slide)` / `SESSION(map, ts_col, gap)`.
fn parse_from_source(t: &mut Tokenizer) -> Result<(String, Option<WindowSpec>, bool), String> {
    if t.keyword("stream").is_some() {
        t.expect_symbol("(")?;
        let map = t.ident()?;
        t.expect_symbol(")")?;
        return Ok((map, None, true));
    }
    for kw in ["tumble", "hop", "session"] {
        if t.keyword(kw).is_some() {
            t.expect_symbol("(")?;
            let map = t.ident()?;
            t.expect_symbol(",")?;
            let ts_col = t.ident()?;
            t.expect_symbol(",")?;
            let arg1 = t.number()?;
            let func = match kw {
                "hop" => {
                    t.expect_symbol(",")?;
                    let slide = t.number()?;
                    if arg1 <= 0 || slide <= 0 {
                        return Err("HOP size and slide must be positive".into());
                    }
                    if (arg1 / slide) > MAX_HOP_WINDOWS as i64 {
                        return Err("HOP window count exceeds maximum".into());
                    }
                    WindowFunc::Hop { size: arg1, slide }
                }
                "session" => {
                    if arg1 <= 0 {
                        return Err("SESSION gap must be positive".into());
                    }
                    WindowFunc::Session { gap: arg1 }
                }
                _ => {
                    if arg1 <= 0 {
                        return Err("TUMBLE size must be positive".into());
                    }
                    WindowFunc::Tumble { size: arg1 }
                }
            };
            t.expect_symbol(")")?;
            return Ok((map, Some(WindowSpec { func, ts_col }), false));
        }
    }
    Ok((t.ident()?, None, false))
}

fn is_clause_keyword(id: &str) -> bool {
    matches!(
        id.to_ascii_lowercase().as_str(),
        "inner"
            | "join"
            | "left"
            | "right"
            | "full"
            | "cross"
            | "where"
            | "group"
            | "order"
            | "limit"
            | "on"
            | "having"
    )
}

fn parse_optional_alias(t: &mut Tokenizer) -> Result<Option<String>, String> {
    if t.keyword("as").is_some() {
        return Ok(Some(t.ident()?));
    }
    let saved = t.i;
    if let Ok(id) = t.ident() {
        if !is_clause_keyword(&id) {
            return Ok(Some(id));
        }
    }
    t.i = saved;
    Ok(None)
}

/// Given `a` and `b` from `ON a = b`, return (col-on-left, col-on-right) using the
/// `table.` or `alias.` qualifier when present.
fn split_join_cols(
    left: &str,
    left_alias: Option<&str>,
    right: &str,
    right_alias: Option<&str>,
    a: &str,
    b: &str,
) -> (String, String) {
    let bare = |c: &str| c.rsplit('.').next().unwrap_or(c).to_string();
    let matches_side = |c: &str, tbl: &str, alias: Option<&str>| {
        c.split_once('.')
            .is_some_and(|(prefix, _)| prefix == tbl || alias.is_some_and(|al| prefix == al))
    };
    if (matches_side(a, right, right_alias) && !matches_side(a, left, left_alias))
        || (matches_side(b, left, left_alias) && !matches_side(b, right, right_alias))
    {
        (bare(b), bare(a))
    } else {
        (bare(a), bare(b))
    }
}

fn parse_create_mapping(t: &mut Tokenizer) -> Result<Mapping, String> {
    let name = t.ident()?;
    let mut columns = Vec::new();
    if t.symbol("(") {
        loop {
            let col = t.ident()?;
            let ty = parse_coltype(t)?;
            columns.push((col, ty));
            if t.symbol(")") {
                break;
            }
            t.expect_symbol(",")?;
        }
    }
    t.expect_keyword("type")?;
    let kind = match t.ident()?.to_ascii_lowercase().as_str() {
        "kafka" => MappingKind::Kafka,
        "imap" => MappingKind::Imap,
        "file" => MappingKind::File,
        "socket" => MappingKind::Socket,
        "jdbc" => MappingKind::Jdbc,
        "cdc" => MappingKind::Cdc,
        other => return Err(format!("unsupported mapping type `{other}`")),
    };
    let mut options = HashMap::new();
    if t.keyword("options").is_some() {
        t.expect_symbol("(")?;
        loop {
            let k = t.string_lit()?;
            if t.op() != Some(Op::Eq) {
                return Err("expected '=' in OPTIONS".into());
            }
            let v = t.string_lit()?;
            options.insert(k, v);
            if t.symbol(")") {
                break;
            }
            t.expect_symbol(",")?;
        }
    }
    Ok(Mapping {
        name,
        kind,
        columns,
        options,
    })
}

fn parse_coltype(t: &mut Tokenizer) -> Result<ColType, String> {
    let id = t.ident()?.to_ascii_lowercase();
    Ok(match id.as_str() {
        "int" | "integer" => ColType::Int,
        "bigint" => ColType::Bigint,
        "double" => ColType::Double,
        "boolean" => ColType::Boolean,
        _ => ColType::Varchar,
    })
}

fn parse_insert(t: &mut Tokenizer) -> Result<Insert, String> {
    t.expect_keyword("into")?;
    let mapping = t.ident()?;
    // optional column list — ignored (positional)
    if t.symbol("(") {
        loop {
            t.ident()?;
            if t.symbol(")") {
                break;
            }
            t.expect_symbol(",")?;
        }
    }
    t.expect_keyword("values")?;
    let mut rows = Vec::new();
    loop {
        t.expect_symbol("(")?;
        let mut row = vec![t.literal()?];
        while t.symbol(",") {
            row.push(t.literal()?);
        }
        t.expect_symbol(")")?;
        rows.push(row);
        if !t.symbol(",") {
            break;
        }
    }
    Ok(Insert { mapping, rows })
}

fn parse_create_job(t: &mut Tokenizer) -> Result<Job, String> {
    let name = t.ident()?;
    t.expect_keyword("as")?;
    t.expect_keyword("sink")?;
    t.expect_keyword("into")?;
    let sink = t.ident()?;
    t.expect_keyword("select")?;
    let select = parse_select_body(t)?;
    Ok(Job { name, sink, select })
}

fn parse_or(t: &mut Tokenizer, depth: usize) -> Result<Predicate, String> {
    if depth >= MAX_EXPR_DEPTH {
        return Err("predicate nesting exceeds maximum depth".into());
    }
    let mut branches = vec![parse_and(t, depth)?];
    while t.keyword("or").is_some() {
        branches.push(parse_and(t, depth)?);
    }
    if branches.len() == 1 {
        Ok(branches.pop().unwrap())
    } else {
        Ok(Predicate::Or(branches))
    }
}

fn parse_and(t: &mut Tokenizer, depth: usize) -> Result<Predicate, String> {
    if depth >= MAX_EXPR_DEPTH {
        return Err("predicate nesting exceeds maximum depth".into());
    }
    let mut conds = vec![parse_not(t, depth)?];
    while t.keyword("and").is_some() {
        conds.push(parse_not(t, depth)?);
    }
    if conds.len() == 1 {
        Ok(conds.pop().unwrap())
    } else {
        Ok(Predicate::And(conds))
    }
}

fn parse_not(t: &mut Tokenizer, depth: usize) -> Result<Predicate, String> {
    if depth >= MAX_EXPR_DEPTH {
        return Err("predicate nesting exceeds maximum depth".into());
    }
    if t.keyword("not").is_some() {
        let inner = parse_not(t, depth + 1)?;
        Ok(Predicate::Not(Box::new(inner)))
    } else {
        parse_atom(t, depth)
    }
}

fn parse_atom(t: &mut Tokenizer, depth: usize) -> Result<Predicate, String> {
    if t.symbol("(") {
        let inner = parse_or(t, depth + 1)?;
        t.expect_symbol(")")?;
        return Ok(inner);
    }
    let field = t.col_ref()?;
    let op = t
        .op()
        .ok_or_else(|| "expected comparison operator".to_string())?;
    let value = t.literal()?;
    Ok(Predicate::Compare { field, op, value })
}

/// Execute `select` over `(key, value)` IMap entries with the given field
/// extractor (Compact or JSON). `star_cols` supplies column names for `SELECT *`
/// (e.g. a mapping's declared columns); empty falls back to the Compact schema.
/// Returns the column names and the rows (each cell is text or NULL).
pub fn execute_with(
    select: &Select,
    entries: &[(Vec<u8>, Vec<u8>)],
    schemas: &SchemaService,
    ex: &dyn FieldExtractor,
    star_cols: &[String],
    key_col: Option<&str>,
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    let matchall = Predicate::And(vec![]); // empty AND matches everything
    let filter = select.filter.as_ref().unwrap_or(&matchall);
    let compiled_filter = CompiledPredicate::compile(filter);

    let matched: Vec<&(Vec<u8>, Vec<u8>)> = entries
        .iter()
        .filter(|(_, v)| compiled_filter.matches(v, schemas, ex))
        .collect();

    let mut columns = Vec::new();
    if select.star {
        if !star_cols.is_empty() {
            columns = star_cols.to_vec();
        } else {
            columns = matched
                .first()
                .and_then(|(_, v)| schema_fields(v, schemas))
                .unwrap_or_default();
        }
    } else {
        for c in &select.cols {
            match c {
                ColExpr::Col(n) => columns.push(bare_col(n)),
                ColExpr::Count(n) => columns.push(format!("count({})", bare_col(n))),
                ColExpr::Sum(n) => columns.push(format!("sum({})", bare_col(n))),
                ColExpr::Avg(n) => columns.push(format!("avg({})", bare_col(n))),
                ColExpr::Min(n) => columns.push(format!("min({})", bare_col(n))),
                ColExpr::Max(n) => columns.push(format!("max({})", bare_col(n))),
            }
        }
    }

    let has_aggregates = !select.star && select.cols.iter().any(|c| !matches!(c, ColExpr::Col(_)));
    let mut rows = Vec::new();

    if has_aggregates || select.group_by.is_some() || select.window.is_some() {
        // A windowing table function adds implicit window_start/window_end group
        // columns (a row can fall in several HOP windows, so entries are expanded).
        let mut group_cols = select.group_by.clone().unwrap_or_default();
        if select.window.is_some() {
            group_cols.retain(|c| c != "window_start" && c != "window_end");
            group_cols.insert(0, "window_end".to_string());
            group_cols.insert(0, "window_start".to_string());
        }
        let mut groups: GroupEntriesMap<'_> = HashMap::new();

        if let Some(WindowSpec {
            func: WindowFunc::Session { gap },
            ts_col,
        }) = &select.window
        {
            // Session windows: bucket by non-window group columns, sort each
            // bucket by event timestamp, and merge consecutive events within `gap`.
            let user_cols = &group_cols[2..];
            let mut per_key: SessionBucketMap<'_> = HashMap::new();
            for entry in &matched {
                let ts = fv_i64(ex.extract(&entry.1, schemas, ts_col));
                let uk: Vec<Option<String>> = user_cols
                    .iter()
                    .map(|col| {
                        if Some(col.as_str()) == key_col {
                            fmt(crate::json::decode_key_data(&entry.0))
                        } else {
                            fmt(ex.extract(&entry.1, schemas, col))
                        }
                    })
                    .collect();
                per_key.entry(uk).or_default().push((ts, entry));
            }
            for (uk, mut items) in per_key {
                items.sort_by_key(|(ts, _)| *ts);
                let mut cur_start: Option<i64> = None;
                let mut cur_end: i64 = 0;
                let mut cur_entries: Vec<&(Vec<u8>, Vec<u8>)> = Vec::new();
                for (ts, entry) in items {
                    match cur_start {
                        Some(_) if ts <= cur_end => {
                            cur_end = cur_end.max(ts.saturating_add(*gap));
                            cur_entries.push(entry);
                        }
                        Some(s) => {
                            let mut gk = vec![Some(s.to_string()), Some(cur_end.to_string())];
                            gk.extend(uk.iter().cloned());
                            groups.insert(gk, std::mem::take(&mut cur_entries));
                            cur_start = Some(ts);
                            cur_end = ts.saturating_add(*gap);
                            cur_entries.push(entry);
                        }
                        None => {
                            cur_start = Some(ts);
                            cur_end = ts.saturating_add(*gap);
                            cur_entries.push(entry);
                        }
                    }
                }
                if let Some(s) = cur_start {
                    let mut gk = vec![Some(s.to_string()), Some(cur_end.to_string())];
                    gk.extend(uk);
                    groups.insert(gk, cur_entries);
                }
            }
        } else {
            for entry in &matched {
                // The (window_start, window_end) buckets this entry lands in (one
                // sentinel bucket when there is no window).
                let buckets: Vec<(Option<String>, Option<String>)> = match &select.window {
                    Some(w) => {
                        let ts = fv_i64(ex.extract(&entry.1, schemas, &w.ts_col));
                        w.windows(ts)
                            .into_iter()
                            .map(|(s, e)| (Some(s.to_string()), Some(e.to_string())))
                            .collect()
                    }
                    None => vec![(None, None)],
                };
                for (ws, we) in buckets {
                    let mut group_key = Vec::new();
                    for col in &group_cols {
                        let val = match col.as_str() {
                            "window_start" if select.window.is_some() => ws.clone(),
                            "window_end" if select.window.is_some() => we.clone(),
                            _ if Some(col.as_str()) == key_col => {
                                fmt(crate::json::decode_key_data(&entry.0))
                            }
                            _ => fmt(ex.extract(&entry.1, schemas, col)),
                        };
                        group_key.push(val);
                    }
                    groups.entry(group_key).or_default().push(entry);
                }
            }
        }

        if has_aggregates
            && select.group_by.is_none()
            && select.window.is_none()
            && groups.is_empty()
        {
            groups.insert(Vec::new(), Vec::new());
        }

        for (group_key, group_entries) in groups {
            let mut row = Vec::new();
            if select.star {
                continue;
            }
            for col_expr in &select.cols {
                match col_expr {
                    ColExpr::Col(n) => {
                        let b = bare_col(n);
                        let opt_idx = group_cols.iter().position(|gc| gc == &b);
                        if let Some(idx) = opt_idx {
                            row.push(group_key[idx].clone());
                        } else if let Some(entry) = group_entries.first() {
                            let val = if Some(b.as_str()) == key_col {
                                fmt(crate::json::decode_key_data(&entry.0))
                            } else {
                                fmt(ex.extract(&entry.1, schemas, &b))
                            };
                            row.push(val);
                        } else {
                            row.push(None);
                        }
                    }
                    ColExpr::Count(n) => {
                        let b = bare_col(n);
                        let count = if b == "*" {
                            group_entries.len()
                        } else {
                            group_entries
                                .iter()
                                .filter(|entry| {
                                    let val = if Some(b.as_str()) == key_col {
                                        crate::json::decode_key_data(&entry.0)
                                    } else {
                                        ex.extract(&entry.1, schemas, &b)
                                    };
                                    val != FieldValue::Null
                                })
                                .count()
                        };
                        row.push(Some(count.to_string()));
                    }
                    ColExpr::Sum(n) => {
                        let b = bare_col(n);
                        let mut sum = 0.0;
                        let mut has_val = false;
                        for entry in &group_entries {
                            let val = if Some(b.as_str()) == key_col {
                                crate::json::decode_key_data(&entry.0)
                            } else {
                                ex.extract(&entry.1, schemas, &b)
                            };
                            match val {
                                FieldValue::I32(v) => {
                                    sum += v as f64;
                                    has_val = true;
                                }
                                FieldValue::I64(v) => {
                                    sum += v as f64;
                                    has_val = true;
                                }
                                FieldValue::F64(v) => {
                                    sum += v;
                                    has_val = true;
                                }
                                _ => {}
                            }
                        }
                        row.push(if has_val { Some(sum.to_string()) } else { None });
                    }
                    ColExpr::Avg(n) => {
                        let b = bare_col(n);
                        let mut sum = 0.0;
                        let mut count = 0;
                        for entry in &group_entries {
                            let val = if Some(b.as_str()) == key_col {
                                crate::json::decode_key_data(&entry.0)
                            } else {
                                ex.extract(&entry.1, schemas, &b)
                            };
                            match val {
                                FieldValue::I32(v) => {
                                    sum += v as f64;
                                    count += 1;
                                }
                                FieldValue::I64(v) => {
                                    sum += v as f64;
                                    count += 1;
                                }
                                FieldValue::F64(v) => {
                                    sum += v;
                                    count += 1;
                                }
                                _ => {}
                            }
                        }
                        row.push(if count > 0 {
                            Some((sum / count as f64).to_string())
                        } else {
                            None
                        });
                    }
                    ColExpr::Min(n) => {
                        let b = bare_col(n);
                        let mut min_fv: Option<FieldValue> = None;
                        for entry in &group_entries {
                            let val = if Some(b.as_str()) == key_col {
                                crate::json::decode_key_data(&entry.0)
                            } else {
                                ex.extract(&entry.1, schemas, &b)
                            };
                            if val != FieldValue::Null {
                                if let Some(ref m) = min_fv {
                                    if val.compare(m) == Some(std::cmp::Ordering::Less) {
                                        min_fv = Some(val);
                                    }
                                } else {
                                    min_fv = Some(val);
                                }
                            }
                        }
                        row.push(min_fv.and_then(|v| fmt_value(&v)));
                    }
                    ColExpr::Max(n) => {
                        let b = bare_col(n);
                        let mut max_fv: Option<FieldValue> = None;
                        for entry in &group_entries {
                            let val = if Some(b.as_str()) == key_col {
                                crate::json::decode_key_data(&entry.0)
                            } else {
                                ex.extract(&entry.1, schemas, &b)
                            };
                            if val != FieldValue::Null {
                                if let Some(ref m) = max_fv {
                                    if val.compare(m) == Some(std::cmp::Ordering::Greater) {
                                        max_fv = Some(val);
                                    }
                                } else {
                                    max_fv = Some(val);
                                }
                            }
                        }
                        row.push(max_fv.and_then(|v| fmt_value(&v)));
                    }
                }
            }
            rows.push(row);
        }
    } else {
        for entry in &matched {
            let mut row = Vec::new();
            if select.star {
                for c in &columns {
                    let val = if Some(c.as_str()) == key_col {
                        fmt(crate::json::decode_key_data(&entry.0))
                    } else {
                        fmt(ex.extract(&entry.1, schemas, c))
                    };
                    row.push(val);
                }
            } else {
                for col_expr in &select.cols {
                    if let ColExpr::Col(n) = col_expr {
                        let b = bare_col(n);
                        let val = if Some(b.as_str()) == key_col {
                            fmt(crate::json::decode_key_data(&entry.0))
                        } else {
                            fmt(ex.extract(&entry.1, schemas, &b))
                        };
                        row.push(val);
                    }
                }
            }
            rows.push(row);
        }
    }

    if select.is_distinct {
        let mut seen = std::collections::HashSet::new();
        rows.retain(|r| seen.insert(r.clone()));
    }

    if let Some((order_col, is_desc)) = &select.order_by {
        let target = bare_col(order_col);
        if let Some(col_idx) = columns.iter().position(|c| c == &target) {
            rows.sort_by(|a, b| {
                let ord = cmp_num_or_str(&a[col_idx], &b[col_idx]);
                if *is_desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
    }

    if let Some(limit) = select.limit {
        rows.truncate(limit);
    }

    (columns, rows)
}

/// Convenience: execute a Compact SELECT (no mapping).
pub fn execute(
    select: &Select,
    entries: &[(Vec<u8>, Vec<u8>)],
    schemas: &SchemaService,
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    execute_with(select, entries, schemas, &AutoExtractor, &[], None)
}

/// Total-order comparison for result cells: NULL sorts first, finite numbers
/// sort numerically, and non-numeric strings (or NaN/Inf) sort lexicographically.
pub fn cmp_num_or_str(a: &Option<String>, b: &Option<String>) -> std::cmp::Ordering {
    fn key(v: &Option<String>) -> (f64, &str) {
        match v {
            Some(s) => {
                let n = match s.parse::<f64>() {
                    Ok(f) if f.is_finite() => f,
                    _ => f64::INFINITY,
                };
                (n, s.as_str())
            }
            None => (f64::NEG_INFINITY, ""),
        }
    }
    let (na, sa) = key(a);
    let (nb, sb) = key(b);
    na.total_cmp(&nb).then_with(|| sa.cmp(sb))
}

/// Strip a `table.` qualifier from a column reference.
pub fn bare_col(c: &str) -> String {
    c.rsplit('.').next().unwrap_or(c).to_string()
}

/// Evaluate a predicate against a flat `(name, value)` field list (used by the
/// JOIN / streaming path, where rows are field maps rather than Compact blobs).
pub fn eval_fields(pred: &Predicate, fields: &[(String, FieldValue)]) -> bool {
    CompiledPredicate::compile(pred).matches_fields(fields)
}

/// Look up `col_ref` (either qualified `tbl_or_alias.col` or unqualified `col`)
/// across a joined `(lf, rf)` pair without cross-table shadowing.
pub fn lookup_join_field<'a>(
    left_tbl: &str,
    left_alias: Option<&str>,
    lf: &'a [(String, FieldValue)],
    right_tbl: &str,
    right_alias: Option<&str>,
    rf: &'a [(String, FieldValue)],
    col_ref: &str,
) -> Option<&'a FieldValue> {
    if let Some((tbl, col)) = col_ref.split_once('.') {
        let is_left = tbl == left_tbl || left_alias.is_some_and(|a| tbl == a);
        let is_right = tbl == right_tbl || right_alias.is_some_and(|a| tbl == a);
        if is_left && !is_right {
            return lf.iter().find(|(k, _)| k == col).map(|(_, v)| v);
        }
        if is_right && !is_left {
            return rf.iter().find(|(k, _)| k == col).map(|(_, v)| v);
        }
        if is_left && is_right {
            return lf
                .iter()
                .find(|(k, _)| k == col)
                .or_else(|| rf.iter().find(|(k, _)| k == col))
                .map(|(_, v)| v);
        }
        return None;
    }
    lf.iter()
        .find(|(k, _)| k == col_ref)
        .or_else(|| rf.iter().find(|(k, _)| k == col_ref))
        .map(|(_, v)| v)
}

/// Evaluate a `Predicate` against a joined `(lf, rf)` pair using qualified
/// table/alias disambiguation.
pub fn eval_join_fields(
    pred: &Predicate,
    left_tbl: &str,
    left_alias: Option<&str>,
    lf: &[(String, FieldValue)],
    right_tbl: &str,
    right_alias: Option<&str>,
    rf: &[(String, FieldValue)],
) -> bool {
    CompiledPredicate::compile(pred).matches_join(
        left_tbl,
        left_alias,
        lf,
        right_tbl,
        right_alias,
        rf,
    )
}

/// Evaluate `select`'s WHERE and project its output columns against a joined
/// `(lf, rf)` row pair without cross-table shadowing.
pub fn project_join_row(
    select: &Select,
    left_tbl: &str,
    left_alias: Option<&str>,
    lf: &[(String, FieldValue)],
    right_tbl: &str,
    right_alias: Option<&str>,
    rf: &[(String, FieldValue)],
) -> Option<Vec<(String, FieldValue)>> {
    if let Some(filter) = &select.filter {
        if !eval_join_fields(filter, left_tbl, left_alias, lf, right_tbl, right_alias, rf) {
            return None;
        }
    }
    if select.star {
        let left_ref = left_alias.unwrap_or(left_tbl);
        let right_ref = right_alias.unwrap_or(right_tbl);
        let mut out = Vec::with_capacity(lf.len() + rf.len());
        for (k, v) in lf {
            let name = if rf.iter().any(|(rk, _)| rk == k) {
                format!("{left_ref}.{k}")
            } else {
                k.clone()
            };
            out.push((name, v.clone()));
        }
        for (k, v) in rf {
            let name = if lf.iter().any(|(lk, _)| lk == k) {
                format!("{right_ref}.{k}")
            } else {
                k.clone()
            };
            out.push((name, v.clone()));
        }
        Some(out)
    } else {
        let mut out = Vec::new();
        for expr in &select.cols {
            if let ColExpr::Col(n) = expr {
                let v = lookup_join_field(left_tbl, left_alias, lf, right_tbl, right_alias, rf, n)
                    .cloned()
                    .unwrap_or(FieldValue::Null);
                out.push((n.clone(), v));
            }
        }
        Some(out)
    }
}

/// Apply `select`'s WHERE to a combined field row and project its output columns.
/// Returns the output `(column, value)` row, or None if filtered out. `SELECT *`
/// emits all fields in order.
pub fn project_row(
    select: &Select,
    fields: &[(String, FieldValue)],
) -> Option<Vec<(String, FieldValue)>> {
    let matchall = Predicate::And(vec![]);
    let filter = select.filter.as_ref().unwrap_or(&matchall);
    if !eval_fields(filter, fields) {
        return None;
    }
    let mut cols = Vec::new();
    if select.star {
        for (k, _) in fields {
            cols.push(k.clone());
        }
    } else {
        for expr in &select.cols {
            if let ColExpr::Col(n) = expr {
                cols.push(bare_col(n));
            }
        }
    }
    Some(
        cols.iter()
            .map(|c| {
                let v = fields
                    .iter()
                    .find(|(k, _)| k == c)
                    .map(|(_, v)| v.clone())
                    .unwrap_or(FieldValue::Null);
                (c.clone(), v)
            })
            .collect(),
    )
}

fn schema_fields(value: &[u8], schemas: &SchemaService) -> Option<Vec<String>> {
    if value.len() >= serialization::DATA_OFFSET && serialization::type_id(value) == -130 {
        if let Some(names) = crate::json::json_field_names(value) {
            return Some(names);
        }
    }
    if value.len() < serialization::DATA_OFFSET + 8 {
        return None;
    }
    let payload = &value[serialization::DATA_OFFSET..];
    let id = i64::from_be_bytes(payload[0..8].try_into().ok()?);
    schemas
        .get(id)
        .map(|s| s.fields.iter().map(|f| f.name.clone()).collect())
}

fn fmt(v: FieldValue) -> Option<String> {
    fmt_value(&v)
}

/// Coerce a field value to i64 for windowing (non-numeric / null → 0).
fn fv_i64(v: FieldValue) -> i64 {
    match v {
        FieldValue::I32(i) => i as i64,
        FieldValue::I64(i) => i,
        FieldValue::F64(f) => f as i64,
        FieldValue::Str(s) => s.parse().unwrap_or(0),
        _ => 0,
    }
}

/// Render a field value as result text (NULL → None).
pub fn fmt_value(v: &FieldValue) -> Option<String> {
    match v {
        FieldValue::Null => None,
        FieldValue::Bool(b) => Some(b.to_string()),
        FieldValue::I32(i) => Some(i.to_string()),
        FieldValue::I64(i) => Some(i.to_string()),
        FieldValue::F64(f) => Some(f.to_string()),
        FieldValue::Str(s) => Some(s.clone()),
    }
}

// ---- tiny tokenizer ----
struct Tokenizer<'a> {
    s: &'a [u8],
    i: usize,
}
impl<'a> Tokenizer<'a> {
    fn new(s: &'a str) -> Tokenizer<'a> {
        Tokenizer {
            s: s.as_bytes(),
            i: 0,
        }
    }
    fn skip_ws(&mut self) {
        while self.i < self.s.len() && self.s[self.i].is_ascii_whitespace() {
            self.i += 1;
        }
    }
    /// Consume `kw` (case-insensitive) if present; returns Some(()) if consumed.
    fn keyword(&mut self, kw: &str) -> Option<()> {
        self.skip_ws();
        let end = self.i + kw.len();
        if end <= self.s.len()
            && self.s[self.i..end].eq_ignore_ascii_case(kw.as_bytes())
            && (end == self.s.len() || !is_ident(self.s[end]))
        {
            self.i = end;
            Some(())
        } else {
            None
        }
    }
    fn expect_keyword(&mut self, kw: &str) -> Result<(), String> {
        self.keyword(kw)
            .ok_or_else(|| format!("expected keyword `{}`", kw.to_ascii_uppercase()))
    }
    fn symbol(&mut self, sym: &str) -> bool {
        self.skip_ws();
        let end = self.i + sym.len();
        if end <= self.s.len() && &self.s[self.i..end] == sym.as_bytes() {
            self.i = end;
            true
        } else {
            false
        }
    }
    fn expect_symbol(&mut self, sym: &str) -> Result<(), String> {
        if self.symbol(sym) {
            Ok(())
        } else {
            Err(format!("expected `{sym}`"))
        }
    }
    fn ident(&mut self) -> Result<String, String> {
        self.skip_ws();
        let start = self.i;
        while self.i < self.s.len() && is_ident(self.s[self.i]) {
            self.i += 1;
        }
        if self.i > start {
            Ok(String::from_utf8_lossy(&self.s[start..self.i]).into_owned())
        } else {
            Err("expected identifier".into())
        }
    }
    /// A non-negative integer literal.
    fn number(&mut self) -> Result<i64, String> {
        self.skip_ws();
        let start = self.i;
        while self.i < self.s.len() && self.s[self.i].is_ascii_digit() {
            self.i += 1;
        }
        if self.i == start {
            return Err("expected integer literal".into());
        }
        std::str::from_utf8(&self.s[start..self.i])
            .map_err(|_| "invalid UTF-8 in integer literal".to_string())?
            .parse()
            .map_err(|_| "invalid integer literal".to_string())
    }
    /// An identifier possibly qualified with `table.col`.
    fn col_ref(&mut self) -> Result<String, String> {
        self.skip_ws();
        let start = self.i;
        while self.i < self.s.len() && (is_ident(self.s[self.i]) || self.s[self.i] == b'.') {
            self.i += 1;
        }
        if self.i > start {
            Ok(String::from_utf8_lossy(&self.s[start..self.i]).into_owned())
        } else {
            Err("expected column reference".into())
        }
    }
    fn string_lit(&mut self) -> Result<String, String> {
        self.skip_ws();
        if self.i < self.s.len() && self.s[self.i] == b'\'' {
            self.i += 1;
            let mut out = Vec::new();
            while self.i < self.s.len() {
                if self.s[self.i] == b'\'' {
                    if self.i + 1 < self.s.len() && self.s[self.i + 1] == b'\'' {
                        out.push(b'\'');
                        self.i += 2;
                        continue;
                    }
                    self.i += 1; // closing quote
                    return Ok(String::from_utf8_lossy(&out).into_owned());
                }
                out.push(self.s[self.i]);
                self.i += 1;
            }
            Err("unterminated string literal".into())
        } else {
            Err("expected string literal".into())
        }
    }
    fn op(&mut self) -> Option<Op> {
        self.skip_ws();
        for (sym, op) in [
            (">=", Op::Ge),
            ("<=", Op::Le),
            ("!=", Op::NotEq),
            ("<>", Op::NotEq),
            ("=", Op::Eq),
            (">", Op::Gt),
            ("<", Op::Lt),
        ] {
            if self.symbol(sym) {
                return Some(op);
            }
        }
        None
    }
    fn literal(&mut self) -> Result<FieldValue, String> {
        self.skip_ws();
        if self.i < self.s.len() && self.s[self.i] == b'\'' {
            return Ok(FieldValue::Str(self.string_lit()?));
        }
        if self.keyword("true").is_some() {
            return Ok(FieldValue::Bool(true));
        }
        if self.keyword("false").is_some() {
            return Ok(FieldValue::Bool(false));
        }
        // number (int or float)
        let start = self.i;
        if self.i < self.s.len() && self.s[self.i] == b'-' {
            self.i += 1;
        }
        let digit_start = self.i;
        while self.i < self.s.len() && self.s[self.i].is_ascii_digit() {
            self.i += 1;
        }
        if self.i == digit_start {
            return Err("expected literal".into());
        }
        if self.i + 1 < self.s.len()
            && self.s[self.i] == b'.'
            && self.s[self.i + 1].is_ascii_digit()
        {
            self.i += 1;
            while self.i < self.s.len() && self.s[self.i].is_ascii_digit() {
                self.i += 1;
            }
            let tok = std::str::from_utf8(&self.s[start..self.i])
                .map_err(|_| "invalid UTF-8 in float literal".to_string())?;
            let f = tok
                .parse::<f64>()
                .map_err(|_| "invalid float literal".to_string())?;
            return Ok(FieldValue::F64(f));
        }
        let tok = std::str::from_utf8(&self.s[start..self.i])
            .map_err(|_| "invalid UTF-8 in integer literal".to_string())?;
        tok.parse::<i64>()
            .map(FieldValue::I64)
            .map_err(|_| "invalid integer literal".to_string())
    }
}

fn is_ident(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_select_with_where() {
        let s =
            parse_select("SELECT name, age FROM people WHERE age > 30 AND name = 'alice'").unwrap();
        assert_eq!(s.map, "people");
        assert_eq!(
            s.cols,
            vec![ColExpr::Col("name".into()), ColExpr::Col("age".into())]
        );
        assert!(!s.star);
        match s.filter.unwrap() {
            Predicate::And(v) => assert_eq!(v.len(), 2),
            _ => panic!("expected AND"),
        }
    }

    #[test]
    fn parse_star_no_where() {
        let s = parse_select("select * from m").unwrap();
        assert!(s.star);
        assert!(s.cols.is_empty());
        assert!(s.filter.is_none());
    }

    #[test]
    fn parse_aggregations_and_modifiers() {
        let s = parse_select("SELECT DISTINCT count(*), sum(age), avg(salary) FROM people GROUP BY dept ORDER BY age DESC LIMIT 10").unwrap();
        assert!(s.is_distinct);
        assert_eq!(
            s.cols,
            vec![
                ColExpr::Count("*".into()),
                ColExpr::Sum("age".into()),
                ColExpr::Avg("salary".into()),
            ]
        );
        assert_eq!(s.group_by, Some(vec!["dept".into()]));
        assert_eq!(s.order_by, Some(("age".into(), true)));
        assert_eq!(s.limit, Some(10));
    }

    #[test]
    fn parse_create_mapping_stmt() {
        let st = parse(
            "CREATE MAPPING recommender (user_id VARCHAR, starter VARCHAR) TYPE IMap \
             OPTIONS ('keyFormat'='varchar', 'valueFormat'='json-flat')",
        )
        .unwrap();
        match st {
            Statement::CreateMapping(m) => {
                assert_eq!(m.name, "recommender");
                assert_eq!(m.kind, MappingKind::Imap);
                assert_eq!(
                    m.columns,
                    vec![
                        ("user_id".into(), ColType::Varchar),
                        ("starter".into(), ColType::Varchar)
                    ]
                );
                assert_eq!(m.value_format(), "json-flat");
            }
            _ => panic!("expected CreateMapping"),
        }
    }

    #[test]
    fn parse_insert_and_job() {
        match parse("INSERT INTO recommender VALUES ('user_1','Soup'), ('user_2','Salad')").unwrap()
        {
            Statement::Insert(i) => {
                assert_eq!(i.mapping, "recommender");
                assert_eq!(i.rows.len(), 2);
                assert_eq!(i.rows[0][0], FieldValue::Str("user_1".into()));
            }
            _ => panic!("expected Insert"),
        }
        match parse(
            "CREATE JOB enrich AS SINK INTO out SELECT * FROM pizzastream JOIN recommender \
             ON pizzastream.user_id = recommender.user_id WHERE starter = 'Soup'",
        )
        .unwrap()
        {
            Statement::CreateJob(j) => {
                assert_eq!(j.name, "enrich");
                assert_eq!(j.sink, "out");
                assert_eq!(j.select.map, "pizzastream");
                let join = j.select.join.unwrap();
                assert_eq!(join.right, "recommender");
                assert_eq!(join.left_col, "user_id");
                assert_eq!(join.right_col, "user_id");
            }
            _ => panic!("expected CreateJob"),
        }
    }

    #[test]
    fn join_core_filters_and_projects() {
        let sel = match parse(
            "CREATE JOB j AS SINK INTO out SELECT order_id, user_id, starter FROM orders \
             JOIN recommender ON orders.user_id = recommender.user_id WHERE starter = 'Soup'",
        )
        .unwrap()
        {
            Statement::CreateJob(j) => j.select,
            _ => panic!(),
        };
        let combined = vec![
            ("order_id".to_string(), FieldValue::I64(7)),
            ("user_id".to_string(), FieldValue::Str("user_1".into())),
            ("starter".to_string(), FieldValue::Str("Soup".into())),
        ];
        let row = project_row(&sel, &combined).unwrap();
        assert_eq!(
            row,
            vec![
                ("order_id".into(), FieldValue::I64(7)),
                ("user_id".into(), FieldValue::Str("user_1".into())),
                ("starter".into(), FieldValue::Str("Soup".into())),
            ]
        );
        let salad = vec![("starter".to_string(), FieldValue::Str("Salad".into()))];
        assert!(project_row(&sel, &salad).is_none());
    }

    #[test]
    fn execute_projects_and_filters() {
        use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};
        let schemas = SchemaService::new();
        schemas.put(Schema::new(
            "person".into(),
            vec![
                FieldDescriptor::new("name".into(), STRING),
                FieldDescriptor::new("age".into(), INT32),
            ],
        ));
        let payload: Vec<u8> = (0.."eac7fcf34f8f1c720000000d0000002300000005616c69636504".len())
            .step_by(2)
            .map(|i| {
                u8::from_str_radix(
                    &"eac7fcf34f8f1c720000000d0000002300000005616c69636504"[i..i + 2],
                    16,
                )
                .unwrap()
            })
            .collect();
        let mut v = vec![0u8; serialization::DATA_OFFSET];
        v.extend_from_slice(&payload);
        let entries = vec![(b"a".to_vec(), v)];

        let sel = parse_select("SELECT name, age FROM people WHERE age > 30").unwrap();
        let (cols, rows) = execute(&sel, &entries, &schemas);
        assert_eq!(cols, vec!["name", "age"]);
        assert_eq!(rows, vec![vec![Some("alice".into()), Some("35".into())]]);

        let sel2 = parse_select("SELECT name FROM people WHERE age > 40").unwrap();
        assert!(execute(&sel2, &entries, &schemas).1.is_empty());
    }

    #[test]
    fn execute_aggregations_group_order_limit() {
        use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};
        let schemas = SchemaService::new();
        let schema = Schema::new(
            "employee".into(),
            vec![
                FieldDescriptor::new("dept".into(), STRING),
                FieldDescriptor::new("salary".into(), INT32),
            ],
        );
        schemas.put(schema);

        let helper = |dept: &str, salary: i32| {
            let mut payload = Vec::new();
            let schema = Schema::new(
                "employee".into(),
                vec![
                    FieldDescriptor::new("dept".into(), STRING),
                    FieldDescriptor::new("salary".into(), INT32),
                ],
            );
            payload.extend_from_slice(&schema.id.to_be_bytes());
            payload.extend_from_slice(&4u32.to_be_bytes());
            payload.extend_from_slice(&salary.to_be_bytes());
            payload.push(5);
            payload.extend_from_slice(&(dept.len() as u32).to_be_bytes());
            payload.extend_from_slice(dept.as_bytes());

            let mut v = vec![0u8; serialization::DATA_OFFSET];
            v.extend_from_slice(&payload);
            (vec![0], v)
        };

        let entries = vec![
            helper("sales", 100),
            helper("sales", 200),
            helper("eng", 300),
            helper("eng", 400),
        ];

        // 1. Group by dept, avg salary
        let sel = parse_select(
            "SELECT dept, avg(salary), count(*) FROM employees GROUP BY dept ORDER BY dept",
        )
        .unwrap();
        let (cols, mut rows) = execute(&sel, &entries, &schemas);
        assert_eq!(cols, vec!["dept", "avg(salary)", "count(*)"]);
        rows.sort();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            vec![Some("eng".into()), Some("350".into()), Some("2".into())]
        );
        assert_eq!(
            rows[1],
            vec![Some("sales".into()), Some("150".into()), Some("2".into())]
        );
    }

    #[test]
    fn window_spec_assigns_events() {
        // Tumbling: one window per event.
        let t = WindowSpec {
            func: WindowFunc::Tumble { size: 10 },
            ts_col: "ts".into(),
        };
        assert_eq!(t.windows(3), vec![(0, 10)]);
        assert_eq!(t.windows(11), vec![(10, 20)]);
        // Hopping: overlapping windows.
        let h = WindowSpec {
            func: WindowFunc::Hop { size: 10, slide: 5 },
            ts_col: "ts".into(),
        };
        assert_eq!(h.windows(7), vec![(0, 10), (5, 15)]);
    }

    #[test]
    fn parses_tumble_and_hop_from_source() {
        let s = parse_select(
            "SELECT window_start, SUM(amount) FROM TUMBLE(sales, ts, 10) GROUP BY window_start",
        )
        .unwrap();
        assert_eq!(s.map, "sales");
        assert_eq!(
            s.window,
            Some(WindowSpec {
                func: WindowFunc::Tumble { size: 10 },
                ts_col: "ts".into()
            })
        );
        let h = parse_select("SELECT window_start FROM HOP(m, t, 10, 5)").unwrap();
        assert_eq!(
            h.window,
            Some(WindowSpec {
                func: WindowFunc::Hop { size: 10, slide: 5 },
                ts_col: "t".into()
            })
        );
    }

    /// Extracts fields from a `k=v,k=v` value blob (test-only).
    struct KvExtractor;
    impl FieldExtractor for KvExtractor {
        fn extract(&self, value: &[u8], _s: &SchemaService, field: &str) -> FieldValue {
            let s = std::str::from_utf8(value).unwrap_or("");
            for pair in s.split(',') {
                if let Some((k, v)) = pair.split_once('=') {
                    if k == field {
                        return v
                            .parse::<i64>()
                            .map(FieldValue::I64)
                            .unwrap_or_else(|_| FieldValue::Str(v.into()));
                    }
                }
            }
            FieldValue::Null
        }
    }

    #[test]
    fn executes_tumbling_windowed_aggregation() {
        let schemas = SchemaService::new();
        let entries = vec![
            (b"1".to_vec(), b"ts=1,amount=5".to_vec()),
            (b"2".to_vec(), b"ts=3,amount=7".to_vec()), // window [0,10) -> 12
            (b"3".to_vec(), b"ts=11,amount=4".to_vec()), // window [10,20) -> 4
        ];
        let sel = parse_select(
            "SELECT window_start, SUM(amount) FROM TUMBLE(sales, ts, 10) \
             GROUP BY window_start ORDER BY window_start",
        )
        .unwrap();
        let (cols, rows) = execute_with(&sel, &entries, &schemas, &KvExtractor, &[], None);
        assert_eq!(cols, vec!["window_start", "sum(amount)"]);
        assert_eq!(
            rows,
            vec![
                vec![Some("0".into()), Some("12".into())],
                vec![Some("10".into()), Some("4".into())],
            ]
        );
    }

    #[test]
    fn rejects_unterminated_strings_trailing_garbage_and_bad_windows() {
        // Unterminated string literal
        let err = parse_result("SELECT * FROM m WHERE name = 'alice").unwrap_err();
        assert!(err.contains("unterminated"));
        assert!(parse("INSERT INTO m VALUES ('unclosed)").is_none());

        // Trailing / unsupported clauses
        assert!(parse("SELECT * FROM m BOGUS CLAUSE").is_none());
        assert!(parse("SELECT * FROM m HAVING x > 1").is_none());
        assert!(parse("SELECT count(a FROM m").is_none());
        assert!(parse("INSERT INTO m VALUES (1").is_none());

        // TUMBLE/HOP/SESSION zero/negative/huge-DoS guards
        assert!(parse("SELECT window_start FROM TUMBLE(m, ts, 0)").is_none());
        assert!(parse("SELECT window_start FROM HOP(m, ts, 10, 0)").is_none());
        assert!(parse("SELECT window_start FROM HOP(m, ts, 1000000000, 1)").is_none());
        assert!(parse("SELECT window_start FROM SESSION(m, ts, 0)").is_none());

        let bad_hop = WindowSpec {
            func: WindowFunc::Hop { size: 10, slide: 0 },
            ts_col: "ts".into(),
        };
        assert!(bad_hop.windows(5).is_empty());
        let huge_hop = WindowSpec {
            func: WindowFunc::Hop {
                size: i64::MAX,
                slide: 1,
            },
            ts_col: "ts".into(),
        };
        assert!(huge_hop.windows(100).len() <= MAX_HOP_WINDOWS);
    }

    #[test]
    fn or_precedence_parentheses_and_execution() {
        // AND binds tighter than OR: a = 1 OR b = 2 AND c = 3 -> Or([a=1, And([b=2, c=3])])
        let s = parse_select("SELECT k FROM m WHERE a = 1 OR b = 2 AND c = 3").unwrap();
        match &s.filter {
            Some(Predicate::Or(branches)) => {
                assert_eq!(branches.len(), 2);
                assert!(matches!(branches[1], Predicate::And(_)));
            }
            other => panic!("expected Or, got {other:?}"),
        }

        // Parentheses override precedence: (a = 1 OR b = 2) AND c = 3
        let s2 = parse_select("SELECT k FROM m WHERE (a = 1 OR b = 2) AND c = 3").unwrap();
        assert!(matches!(s2.filter, Some(Predicate::And(_))));

        let schemas = SchemaService::new();
        let entries = vec![
            (b"1".to_vec(), b"k=r1,a=1,b=0,c=0".to_vec()),
            (b"2".to_vec(), b"k=r2,a=0,b=2,c=0".to_vec()),
            (b"3".to_vec(), b"k=r3,a=0,b=2,c=3".to_vec()),
        ];
        let (_, r1) = execute_with(&s, &entries, &schemas, &KvExtractor, &[], None);
        assert_eq!(r1, vec![vec![Some("r1".into())], vec![Some("r3".into())]]);
        let (_, r2) = execute_with(&s2, &entries, &schemas, &KvExtractor, &[], None);
        assert_eq!(r2, vec![vec![Some("r3".into())]]);

        // Deeply nested parens must fail cleanly rather than overflow stack
        let deep = format!(
            "SELECT k FROM m WHERE {}a = 1{}",
            "(".repeat(100),
            ")".repeat(100)
        );
        assert!(parse(&deep).is_none());
    }

    #[test]
    fn count_col_skips_nulls_and_empty_ungrouped_aggregates() {
        let schemas = SchemaService::new();
        let entries = vec![
            (b"1".to_vec(), b"v=10".to_vec()),
            (b"2".to_vec(), b"other=1".to_vec()), // v is NULL
            (b"3".to_vec(), b"v=20".to_vec()),
        ];
        let sel = parse_select("SELECT COUNT(*), COUNT(v), SUM(v) FROM m").unwrap();
        let (_, rows) = execute_with(&sel, &entries, &schemas, &KvExtractor, &[], None);
        assert_eq!(
            rows,
            vec![vec![Some("3".into()), Some("2".into()), Some("30".into())]]
        );

        // Empty table ungrouped aggregates
        let sel_empty =
            parse_select("SELECT COUNT(*), COUNT(v), SUM(v), MIN(v), MAX(v), AVG(v) FROM m")
                .unwrap();
        let (_, erows) = execute_with(&sel_empty, &[], &schemas, &KvExtractor, &[], None);
        assert_eq!(
            erows,
            vec![vec![
                Some("0".into()),
                Some("0".into()),
                None,
                None,
                None,
                None
            ]]
        );

        // Empty table with GROUP BY still yields 0 rows
        let sel_grp = parse_select("SELECT k, COUNT(*) FROM m GROUP BY k").unwrap();
        assert!(
            execute_with(&sel_grp, &[], &schemas, &KvExtractor, &[], None)
                .1
                .is_empty()
        );
    }

    #[test]
    fn order_by_mixed_nan_total_order() {
        let schemas = SchemaService::new();
        let entries = vec![
            (b"1".to_vec(), b"v=10".to_vec()),
            (b"2".to_vec(), b"v=NaN".to_vec()),
            (b"3".to_vec(), b"v=2".to_vec()),
            (b"4".to_vec(), b"v=1a".to_vec()),
        ];
        let sel = parse_select("SELECT v FROM m ORDER BY v").unwrap();
        let (_, rows) = execute_with(&sel, &entries, &schemas, &KvExtractor, &[], None);
        assert_eq!(rows[0], vec![Some("2".into())]);
        assert_eq!(rows[1], vec![Some("10".into())]);
    }

    #[test]
    fn parses_inner_join_aliases_and_rejects_outer_joins() {
        let s = parse_select(
            "SELECT o.id, u.name FROM orders AS o INNER JOIN users u \
             ON u.id = o.uid WHERE o.amount > 10 AND u.tier = 'gold' ORDER BY o.id DESC LIMIT 5",
        )
        .unwrap();
        assert_eq!(s.map, "orders");
        let j = s.join.as_ref().unwrap();
        assert_eq!(j.right, "users");
        assert_eq!(j.left_alias.as_deref(), Some("o"));
        assert_eq!(j.right_alias.as_deref(), Some("u"));
        assert_eq!(j.left_col, "uid");
        assert_eq!(j.right_col, "id");
        assert_eq!(s.order_by, Some(("o.id".into(), true)));
        assert_eq!(s.limit, Some(5));

        match &s.filter {
            Some(Predicate::And(parts)) => {
                assert!(matches!(
                    &parts[0],
                    Predicate::Compare { field, .. } if field == "o.amount"
                ));
                assert!(matches!(
                    &parts[1],
                    Predicate::Compare { field, .. } if field == "u.tier"
                ));
            }
            other => panic!("expected And filter, got {other:?}"),
        }

        // Non-INNER joins must be rejected cleanly.
        for bad in [
            "SELECT * FROM a LEFT JOIN b ON a.id = b.id",
            "SELECT * FROM a RIGHT JOIN b ON a.id = b.id",
            "SELECT * FROM a FULL JOIN b ON a.id = b.id",
            "SELECT * FROM a CROSS JOIN b ON a.id = b.id",
        ] {
            assert!(parse_result(bad).is_err(), "expected error for: {bad}");
        }

        // Single-table qualified query still works seamlessly.
        let schemas = SchemaService::new();
        let entries = vec![
            (b"1".to_vec(), b"name=alice,age=35".to_vec()),
            (b"2".to_vec(), b"name=bob,age=20".to_vec()),
        ];
        let single = parse_select("SELECT people.name FROM people WHERE people.age > 30").unwrap();
        let (cols, rows) = execute_with(&single, &entries, &schemas, &KvExtractor, &[], None);
        assert_eq!(cols, vec!["name"]);
        assert_eq!(rows, vec![vec![Some("alice".into())]]);
    }

    #[test]
    fn eval_join_fields_and_project_join_row_prevents_shadowing() {
        let sel = parse_select(
            "SELECT o.id, u.id, o.tier FROM orders o INNER JOIN users u \
             ON o.uid = u.id WHERE o.tier = 'gold'",
        )
        .unwrap();
        let j = sel.join.as_ref().unwrap();
        let lf = vec![
            ("id".to_string(), FieldValue::I64(100)),
            ("uid".to_string(), FieldValue::I64(1)),
        ]; // note: `orders` does NOT have `tier`
        let rf = vec![
            ("id".to_string(), FieldValue::I64(1)),
            ("tier".to_string(), FieldValue::Str("gold".into())),
        ];
        // `o.tier = 'gold'` must NOT match `users.tier`!
        assert!(project_join_row(
            &sel,
            &sel.map,
            j.left_alias.as_deref(),
            &lf,
            &j.right,
            j.right_alias.as_deref(),
            &rf,
        )
        .is_none());

        // When `orders` has `tier = 'gold'`, projection must keep o.id and u.id distinct.
        let mut lf2 = lf.clone();
        lf2.push(("tier".to_string(), FieldValue::Str("gold".into())));
        let projected = project_join_row(
            &sel,
            &sel.map,
            j.left_alias.as_deref(),
            &lf2,
            &j.right,
            j.right_alias.as_deref(),
            &rf,
        )
        .unwrap();
        assert_eq!(
            projected,
            vec![
                ("o.id".into(), FieldValue::I64(100)),
                ("u.id".into(), FieldValue::I64(1)),
                ("o.tier".into(), FieldValue::Str("gold".into())),
            ]
        );
    }

    #[test]
    fn unaliased_self_join_preserves_left_and_right_on_columns() {
        let sel = parse_select("SELECT * FROM emp JOIN emp ON emp.mgr = emp.id").unwrap();
        let j = sel.join.as_ref().unwrap();
        assert_eq!(j.right, "emp");
        assert_eq!(j.left_alias, None);
        assert_eq!(j.right_alias, None);
        assert_eq!(j.left_col, "mgr");
        assert_eq!(j.right_col, "id");
    }

    #[test]
    fn parses_connector_mappings_and_drop_job() {
        for (ty, expected) in [
            ("File", MappingKind::File),
            ("file", MappingKind::File),
            ("Socket", MappingKind::Socket),
            ("SOCKET", MappingKind::Socket),
            ("Jdbc", MappingKind::Jdbc),
            ("jdbc", MappingKind::Jdbc),
            ("Cdc", MappingKind::Cdc),
            ("CDC", MappingKind::Cdc),
        ] {
            let sql = format!("CREATE MAPPING m (id VARCHAR) TYPE {ty} OPTIONS ('k'='v')");
            match parse_result(&sql).unwrap() {
                Statement::CreateMapping(m) => {
                    assert_eq!(m.name, "m");
                    assert_eq!(m.kind, expected);
                    assert_eq!(m.option("k"), Some("v"));
                }
                other => panic!("expected CreateMapping, got {other:?}"),
            }
        }

        assert_eq!(
            parse_result("DROP JOB my_job").unwrap(),
            Statement::DropJob {
                name: "my_job".into(),
                if_exists: false,
            }
        );
        assert_eq!(
            parse_result("drop job if exists my_job;").unwrap(),
            Statement::DropJob {
                name: "my_job".into(),
                if_exists: true,
            }
        );
        assert!(parse_result("DROP JOB").is_err());
        assert!(parse_result("DROP JOB IF my_job").is_err());
        assert!(parse_result("DROP TABLE foo").is_err());
    }
}
