//! Two-phase distributed SQL aggregation. Each member computes a *partial*
//! aggregate over its local partitions (mergeable per-group state: sum, count,
//! min, max); the coordinator merges partials across members and formats the
//! final rows. This is the correctness core of distributed SQL — the member
//! transport that scatters the query and gathers partials wires on top.
//!
//! Splitting the input across members and merging the partials MUST match a
//! single-node run over the whole input (verified by the tests).

use crate::sql::{
    bare_col, cmp_num_or_str, fmt_value, lookup_join_field, ColExpr, Select, WindowFunc, WindowSpec,
};
use crate::CompiledPredicate;
use serialization::compact::{AutoExtractor, FieldExtractor, FieldValue};
use serialization::schema::SchemaService;
use std::collections::{HashMap, HashSet};

const MAX_PREALLOC: usize = 1024;
const MIN_ACC_BYTES: usize = 43;

pub type GroupKey = Vec<Option<String>>;
pub type Row = Vec<Option<String>>;
pub type NamedRowBatch = (Vec<String>, Vec<Row>);
type SessionEntryMap<'a> = HashMap<GroupKey, Vec<(i64, &'a (Vec<u8>, Vec<u8>))>>;
type SessionIntervalMap = HashMap<GroupKey, Vec<(i64, i64, Vec<Acc>)>>;

/// Which aggregate a SELECT column computes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggKind {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

/// A mergeable per-group, per-aggregate-column accumulator.
#[derive(Clone, Default, Debug, PartialEq)]
pub struct Acc {
    rows: i64, // COUNT(*) or non-null COUNT(col)
    sum: f64,
    nvals: i64, // non-null numeric count (for AVG)
    min: f64,
    max: f64,
    seen: bool,
    min_fv: Option<FieldValue>,
    max_fv: Option<FieldValue>,
}

impl Acc {
    fn add_field(&mut self, kind: AggKind, fv: FieldValue) {
        match kind {
            AggKind::Count => {
                if fv != FieldValue::Null {
                    self.rows += 1;
                }
            }
            AggKind::Sum | AggKind::Avg => match fv {
                FieldValue::I32(x) => self.add_num(x as f64),
                FieldValue::I64(x) => self.add_num(x as f64),
                FieldValue::F64(x) => self.add_num(x),
                _ => {}
            },
            AggKind::Min | AggKind::Max => {
                if fv != FieldValue::Null {
                    match &self.min_fv {
                        Some(m) if fv.compare(m) == Some(std::cmp::Ordering::Less) => {
                            self.min_fv = Some(fv.clone());
                        }
                        None => self.min_fv = Some(fv.clone()),
                        _ => {}
                    }
                    match &self.max_fv {
                        Some(m) if fv.compare(m) == Some(std::cmp::Ordering::Greater) => {
                            self.max_fv = Some(fv);
                        }
                        None => self.max_fv = Some(fv),
                        _ => {}
                    }
                }
            }
        }
    }

    fn add_num(&mut self, v: f64) {
        if self.seen {
            self.min = self.min.min(v);
            self.max = self.max.max(v);
        } else {
            self.min = v;
            self.max = v;
            self.seen = true;
        }
        self.sum += v;
        self.nvals += 1;
    }

    fn merge(&mut self, o: &Acc) {
        self.rows += o.rows;
        self.sum += o.sum;
        self.nvals += o.nvals;
        if o.seen {
            if self.seen {
                self.min = self.min.min(o.min);
                self.max = self.max.max(o.max);
            } else {
                self.min = o.min;
                self.max = o.max;
                self.seen = true;
            }
        }
        if let Some(om) = &o.min_fv {
            match &self.min_fv {
                Some(m) if om.compare(m) == Some(std::cmp::Ordering::Less) => {
                    self.min_fv = Some(om.clone());
                }
                None => self.min_fv = Some(om.clone()),
                _ => {}
            }
        }
        if let Some(om) = &o.max_fv {
            match &self.max_fv {
                Some(m) if om.compare(m) == Some(std::cmp::Ordering::Greater) => {
                    self.max_fv = Some(om.clone());
                }
                None => self.max_fv = Some(om.clone()),
                _ => {}
            }
        }
    }

    fn finalize(&self, kind: AggKind) -> Option<String> {
        match kind {
            AggKind::Count => Some(self.rows.to_string()),
            AggKind::Sum => self.seen.then(|| trim(self.sum)),
            AggKind::Avg => (self.nvals > 0).then(|| trim(self.sum / self.nvals as f64)),
            AggKind::Min => self
                .min_fv
                .as_ref()
                .and_then(fmt_agg_value)
                .or_else(|| self.seen.then(|| trim(self.min))),
            AggKind::Max => self
                .max_fv
                .as_ref()
                .and_then(fmt_agg_value)
                .or_else(|| self.seen.then(|| trim(self.max))),
        }
    }
}

fn fmt_agg_value(v: &FieldValue) -> Option<String> {
    match v {
        FieldValue::F64(f) => Some(trim(*f)),
        other => fmt_value(other),
    }
}

/// Render an f64 result without a trailing `.0` for whole numbers, avoiding
/// overflow on NaN, infinity, or out-of-range floats.
fn trim(v: f64) -> String {
    if v.is_finite() && v.fract() == 0.0 && v >= (i64::MIN as f64) && v < (i64::MAX as f64) {
        (v as i64).to_string()
    } else {
        v.to_string()
    }
}

/// One member's partial result: per group key, one [`Acc`] per aggregate column.
#[derive(Clone, Default, Debug, PartialEq)]
pub struct Partial {
    pub groups: HashMap<Vec<Option<String>>, Vec<Acc>>,
}

// ---- Partial wire serialization (for the scatter/gather transport) ----

fn put_u32(b: &mut Vec<u8>, v: u32) {
    b.extend_from_slice(&v.to_le_bytes());
}
fn put_i64(b: &mut Vec<u8>, v: i64) {
    b.extend_from_slice(&v.to_le_bytes());
}
fn put_str(b: &mut Vec<u8>, s: &Option<String>) {
    match s {
        Some(s) => {
            b.push(1);
            put_u32(b, s.len() as u32);
            b.extend_from_slice(s.as_bytes());
        }
        None => b.push(0),
    }
}

fn put_fv(b: &mut Vec<u8>, fv: &Option<FieldValue>) {
    match fv {
        None | Some(FieldValue::Null) => b.push(0),
        Some(FieldValue::Bool(v)) => {
            b.push(1);
            b.push(*v as u8);
        }
        Some(FieldValue::I32(v)) => {
            b.push(2);
            b.extend_from_slice(&v.to_le_bytes());
        }
        Some(FieldValue::I64(v)) => {
            b.push(3);
            put_i64(b, *v);
        }
        Some(FieldValue::F64(v)) => {
            b.push(4);
            b.extend_from_slice(&v.to_le_bytes());
        }
        Some(FieldValue::Str(s)) => {
            b.push(5);
            put_u32(b, s.len() as u32);
            b.extend_from_slice(s.as_bytes());
        }
    }
}

/// Serialize a partial for transport between members.
pub fn encode_partial(p: &Partial) -> Vec<u8> {
    let mut b = Vec::new();
    put_u32(&mut b, p.groups.len() as u32);
    for (key, accs) in &p.groups {
        put_u32(&mut b, key.len() as u32);
        for k in key {
            put_str(&mut b, k);
        }
        put_u32(&mut b, accs.len() as u32);
        for a in accs {
            put_i64(&mut b, a.rows);
            b.extend_from_slice(&a.sum.to_le_bytes());
            put_i64(&mut b, a.nvals);
            b.extend_from_slice(&a.min.to_le_bytes());
            b.extend_from_slice(&a.max.to_le_bytes());
            b.push(a.seen as u8);
            put_fv(&mut b, &a.min_fv);
            put_fv(&mut b, &a.max_fv);
        }
    }
    b
}

struct Rd<'a> {
    b: &'a [u8],
    p: usize,
}
impl Rd<'_> {
    fn rem(&self) -> usize {
        self.b.len().saturating_sub(self.p)
    }
    fn u32(&mut self) -> Option<u32> {
        let end = self.p.checked_add(4)?;
        let v = u32::from_le_bytes(self.b.get(self.p..end)?.try_into().ok()?);
        self.p = end;
        Some(v)
    }
    fn i32(&mut self) -> Option<i32> {
        let end = self.p.checked_add(4)?;
        let v = i32::from_le_bytes(self.b.get(self.p..end)?.try_into().ok()?);
        self.p = end;
        Some(v)
    }
    fn i64(&mut self) -> Option<i64> {
        let end = self.p.checked_add(8)?;
        let v = i64::from_le_bytes(self.b.get(self.p..end)?.try_into().ok()?);
        self.p = end;
        Some(v)
    }
    fn f64(&mut self) -> Option<f64> {
        let end = self.p.checked_add(8)?;
        let v = f64::from_le_bytes(self.b.get(self.p..end)?.try_into().ok()?);
        self.p = end;
        Some(v)
    }
    fn u8(&mut self) -> Option<u8> {
        let v = *self.b.get(self.p)?;
        self.p += 1;
        Some(v)
    }
    fn str_bytes(&mut self) -> Option<String> {
        let n = self.u32()? as usize;
        if n > self.rem() {
            return None;
        }
        let end = self.p.checked_add(n)?;
        let s = self.b.get(self.p..end)?;
        self.p = end;
        Some(String::from_utf8_lossy(s).into_owned())
    }
    fn opt_str(&mut self) -> Option<Option<String>> {
        if self.u8()? == 0 {
            return Some(None);
        }
        Some(Some(self.str_bytes()?))
    }
    fn opt_fv(&mut self) -> Option<Option<FieldValue>> {
        match self.u8()? {
            0 => Some(None),
            1 => Some(Some(FieldValue::Bool(self.u8()? != 0))),
            2 => Some(Some(FieldValue::I32(self.i32()?))),
            3 => Some(Some(FieldValue::I64(self.i64()?))),
            4 => Some(Some(FieldValue::F64(self.f64()?))),
            5 => Some(Some(FieldValue::Str(self.str_bytes()?))),
            _ => None,
        }
    }
}

/// Deserialize a partial produced by [`encode_partial`].
pub fn decode_partial(bytes: &[u8]) -> Option<Partial> {
    let mut r = Rd { b: bytes, p: 0 };
    let ng = r.u32()? as usize;
    if ng > r.rem() / 8 {
        return None;
    }
    let mut groups = HashMap::with_capacity(ng.min(MAX_PREALLOC));
    for _ in 0..ng {
        let kl = r.u32()? as usize;
        if kl > r.rem() {
            return None;
        }
        let mut key = Vec::with_capacity(kl.min(MAX_PREALLOC));
        for _ in 0..kl {
            key.push(r.opt_str()?);
        }
        let na = r.u32()? as usize;
        if na > r.rem() / MIN_ACC_BYTES {
            return None;
        }
        let mut accs = Vec::with_capacity(na.min(MAX_PREALLOC));
        for _ in 0..na {
            accs.push(Acc {
                rows: r.i64()?,
                sum: r.f64()?,
                nvals: r.i64()?,
                min: r.f64()?,
                max: r.f64()?,
                seen: r.u8()? != 0,
                min_fv: r.opt_fv()?,
                max_fv: r.opt_fv()?,
            });
        }
        groups.insert(key, accs);
    }
    Some(Partial { groups })
}

/// True if the query aggregates (so members return partials, not rows).
pub fn is_aggregate(select: &Select) -> bool {
    select.window.is_some()
        || select.group_by.is_some()
        || select.cols.iter().any(|c| !matches!(c, ColExpr::Col(_)))
}

/// Serialize a batch of result rows for the row-gather path.
pub fn encode_rows(rows: &[Vec<Option<String>>]) -> Vec<u8> {
    let mut b = Vec::new();
    put_u32(&mut b, rows.len() as u32);
    for row in rows {
        put_u32(&mut b, row.len() as u32);
        for cell in row {
            put_str(&mut b, cell);
        }
    }
    b
}

/// Deserialize rows produced by [`encode_rows`].
pub fn decode_rows(bytes: &[u8]) -> Option<Vec<Row>> {
    let mut r = Rd { b: bytes, p: 0 };
    let nrows = r.u32()? as usize;
    if nrows > r.rem() / 4 {
        return None;
    }
    let mut rows = Vec::with_capacity(nrows.min(MAX_PREALLOC));
    for _ in 0..nrows {
        let nc = r.u32()? as usize;
        if nc > r.rem() {
            return None;
        }
        let mut row = Vec::with_capacity(nc.min(MAX_PREALLOC));
        for _ in 0..nc {
            row.push(r.opt_str()?);
        }
        rows.push(row);
    }
    Some(rows)
}

/// Serialize a batch of named columns + result rows (used by distributed `SELECT *`).
pub fn encode_named_rows(cols: &[String], rows: &[Row]) -> Vec<u8> {
    let mut b = Vec::new();
    put_u32(&mut b, cols.len() as u32);
    for c in cols {
        put_str(&mut b, &Some(c.clone()));
    }
    b.extend_from_slice(&encode_rows(rows));
    b
}

/// Deserialize a named-columns row batch produced by [`encode_named_rows`].
pub fn decode_named_rows(bytes: &[u8]) -> Option<NamedRowBatch> {
    let mut r = Rd { b: bytes, p: 0 };
    let nc = r.u32()? as usize;
    if nc > r.rem() / 5 {
        return None;
    }
    let mut cols = Vec::with_capacity(nc.min(MAX_PREALLOC));
    for _ in 0..nc {
        cols.push(r.opt_str()?.unwrap_or_default());
    }
    let rest = bytes.get(r.p..)?;
    let rows = decode_rows(rest)?;
    Some((cols, rows))
}

fn find_order_col_idx(cols: &[String], order_col: &str) -> Option<usize> {
    if let Some(idx) = cols.iter().position(|c| c == order_col) {
        return Some(idx);
    }
    let b = bare_col(order_col);
    cols.iter().position(|c| c == &b || bare_col(c) == b)
}

fn is_side_prefix(tbl: &str, table_name: &str, alias: Option<&str>) -> bool {
    tbl == table_name || alias.is_some_and(|a| tbl == a)
}

fn find_join_order_col_idx(select: &Select, cols: &[String], order_col: &str) -> Option<usize> {
    if let Some(idx) = cols.iter().position(|c| c == order_col) {
        return Some(idx);
    }
    let Some(join) = &select.join else {
        return find_order_col_idx(cols, order_col);
    };
    if let Some((tbl, col)) = order_col.split_once('.') {
        let is_left = is_side_prefix(tbl, &select.map, join.left_alias.as_deref());
        let is_right = is_side_prefix(tbl, &join.right, join.right_alias.as_deref());
        if is_left && !is_right {
            return cols.iter().position(|c| {
                c.split_once('.').is_some_and(|(ct, cc)| {
                    cc == col && is_side_prefix(ct, &select.map, join.left_alias.as_deref())
                })
            });
        }
        if is_right && !is_left {
            return cols.iter().position(|c| {
                c.split_once('.').is_some_and(|(ct, cc)| {
                    cc == col && is_side_prefix(ct, &join.right, join.right_alias.as_deref())
                })
            });
        }
        if is_left && is_right {
            return cols.iter().position(|c| {
                c.split_once('.').is_some_and(|(ct, cc)| {
                    cc == col
                        && (is_side_prefix(ct, &select.map, join.left_alias.as_deref())
                            || ct == format!("{}#L", select.map)
                            || ct == format!("{}#R", join.right))
                })
            });
        }
        return None;
    }
    cols.iter()
        .position(|c| {
            c.split_once('.').is_some_and(|(ct, cc)| {
                cc == order_col && is_side_prefix(ct, &select.map, join.left_alias.as_deref())
            })
        })
        .or_else(|| cols.iter().position(|c| bare_col(c) == order_col))
}

/// Merge gathered `SELECT *` row batches across members: unify column schemas,
/// align every row to the unified header, and apply DISTINCT / ORDER BY / LIMIT.
pub fn finalize_named_rows(select: &Select, batches: Vec<NamedRowBatch>) -> NamedRowBatch {
    let mut unified_cols: Vec<String> = Vec::new();
    for (cols, _) in &batches {
        for c in cols {
            if !unified_cols.contains(c) {
                unified_cols.push(c.clone());
            }
        }
    }
    let mut rows: Vec<Row> = Vec::new();
    for (cols, batch_rows) in batches {
        if cols == unified_cols {
            rows.extend(batch_rows);
        } else {
            let map_idx: Vec<Option<usize>> = unified_cols
                .iter()
                .map(|uc| cols.iter().position(|c| c == uc))
                .collect();
            for r in batch_rows {
                let aligned = map_idx
                    .iter()
                    .map(|idx| idx.and_then(|i| r.get(i).cloned().flatten()))
                    .collect();
                rows.push(aligned);
            }
        }
    }
    if select.is_distinct {
        let mut seen = HashSet::new();
        rows.retain(|r| seen.insert(r.clone()));
    }
    if let Some((col, desc)) = &select.order_by {
        if let Some(idx) = find_order_col_idx(&unified_cols, col) {
            rows.sort_by(|a, b| {
                let x = a.get(idx).cloned().flatten();
                let y = b.get(idx).cloned().flatten();
                let ord = cmp_num_or_str(&x, &y);
                if *desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
    }
    if let Some(n) = select.limit {
        rows.truncate(n);
    }
    (unified_cols, rows)
}

// ---- Distributed SQL Joins (hash-shuffle engine) ----

/// A flat extracted row of `(field_name, field_value)` pairs.
pub type FieldRow = Vec<(String, FieldValue)>;

/// Deterministic 64-bit FNV-1a hash used to partition join rows across shuffle buckets.
pub fn shuffle_hash(key: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in key.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// Extract a `(key, value)` entry into a [`FieldRow`] without duplicating `key_col`
/// when the Compact schema already contains a field with that name.
pub fn entry_fields(
    key: &[u8],
    value: &[u8],
    schemas: &SchemaService,
    key_col: Option<&str>,
    is_json: bool,
) -> FieldRow {
    let mut fields: FieldRow = Vec::new();
    let value_is_json = is_json
        || (value.len() >= serialization::DATA_OFFSET && serialization::type_id(value) == -130);
    if value_is_json {
        if let Some(obj) = crate::json::parse_json_object(value) {
            for (k, v) in obj.iter() {
                fields.push((k.clone(), crate::json::json_to_fieldvalue(v)));
            }
        }
    } else if value.len() >= serialization::DATA_OFFSET + 8 {
        let id = i64::from_be_bytes(
            value[serialization::DATA_OFFSET..serialization::DATA_OFFSET + 8]
                .try_into()
                .unwrap(),
        );
        if let Some(schema) = schemas.get(id) {
            for f in &schema.fields {
                let fv = AutoExtractor.extract(value, schemas, &f.name);
                fields.push((f.name.clone(), fv));
            }
        }
    }

    let kc = key_col.unwrap_or("__key");
    if !fields.iter().any(|(k, _)| k == kc) {
        let kv = crate::json::decode_key_data(key);
        if is_json || kv != FieldValue::Null {
            fields.insert(0, (kc.to_string(), kv));
        }
    }
    fields
}

/// Extract the join key string from a [`FieldRow`] for `col` (resolving via `bare_col`).
/// Returns `None` when the column is absent or `Null`.
pub fn join_key_str(fields: &[(String, FieldValue)], col: &str) -> Option<String> {
    let b = bare_col(col);
    fields
        .iter()
        .find(|(k, _)| *k == b)
        .and_then(|(_, v)| fmt_value(v))
}

/// Validate that a `JOIN` query does not combine unsupported clauses (`STREAM`, windowing, aggregates).
pub fn validate_join_select(select: &Select) -> Result<(), String> {
    if select.join.is_some()
        && (select.continuous || select.window.is_some() || is_aggregate(select))
    {
        return Err(
            "JOIN cannot be combined with continuous streaming, windowing, or aggregates".into(),
        );
    }
    Ok(())
}

/// Column headers for a non-star `JOIN` projection (preserving qualifiers as written).
pub fn join_columns(select: &Select) -> Vec<String> {
    select
        .cols
        .iter()
        .map(|c| match c {
            ColExpr::Col(n) => n.clone(),
            _ => String::new(),
        })
        .collect()
}

fn encode_field_rows(b: &mut Vec<u8>, rows: &[FieldRow]) {
    put_u32(b, rows.len() as u32);
    for row in rows {
        put_u32(b, row.len() as u32);
        for (name, val) in row {
            put_u32(b, name.len() as u32);
            b.extend_from_slice(name.as_bytes());
            put_fv(b, &Some(val.clone()));
        }
    }
}

fn decode_field_rows(r: &mut Rd<'_>) -> Option<Vec<FieldRow>> {
    let row_count = r.u32()? as usize;
    if row_count > r.rem() / 4 {
        return None;
    }
    let mut rows = Vec::with_capacity(row_count.min(MAX_PREALLOC));
    for _ in 0..row_count {
        let field_count = r.u32()? as usize;
        if field_count > r.rem() / 5 {
            return None;
        }
        let mut row = Vec::with_capacity(field_count.min(MAX_PREALLOC));
        for _ in 0..field_count {
            let name = r.str_bytes()?;
            let val = r.opt_fv()?.unwrap_or(FieldValue::Null);
            row.push((name, val));
        }
        rows.push(row);
    }
    Some(rows)
}

/// Serialize a shuffle bucket of `(left_rows, right_rows)` for transport.
pub fn encode_join_bucket(left: &[FieldRow], right: &[FieldRow]) -> Vec<u8> {
    let mut b = Vec::new();
    encode_field_rows(&mut b, left);
    encode_field_rows(&mut b, right);
    b
}

/// Deserialize a shuffle bucket produced by [`encode_join_bucket`], enforcing
/// strict length bounds and exact buffer consumption.
pub fn decode_join_bucket(bytes: &[u8]) -> Option<(Vec<FieldRow>, Vec<FieldRow>)> {
    let mut r = Rd { b: bytes, p: 0 };
    let left = decode_field_rows(&mut r)?;
    let right = decode_field_rows(&mut r)?;
    if r.p != bytes.len() {
        return None;
    }
    Some((left, right))
}

fn join_star_prefixes(select: &Select) -> (String, String, String, String) {
    let join = select
        .join
        .as_ref()
        .expect("join_star_prefixes requires join");
    let left_ref = join
        .left_alias
        .as_deref()
        .unwrap_or(&select.map)
        .to_string();
    let right_ref = join
        .right_alias
        .as_deref()
        .unwrap_or(&join.right)
        .to_string();
    if left_ref != right_ref {
        (left_ref.clone(), right_ref.clone(), left_ref, right_ref)
    } else {
        (
            format!("{left_ref}#L"),
            format!("{right_ref}#R"),
            left_ref,
            right_ref,
        )
    }
}

fn non_star_join_work_cols(select: &Select) -> (Vec<String>, Vec<String>) {
    let expected_cols = join_columns(select);
    let mut work_cols = expected_cols.clone();
    if let Some((ob_col, _)) = &select.order_by {
        if find_join_order_col_idx(select, &expected_cols, ob_col).is_none() {
            work_cols.push(ob_col.clone());
        }
    }
    (expected_cols, work_cols)
}

/// Execute an inner hash-join over a single shuffle bucket `(left_rows, right_rows)`.
pub fn execute_join_bucket(
    select: &Select,
    left_rows: &[FieldRow],
    right_rows: &[FieldRow],
) -> NamedRowBatch {
    let Some(join) = &select.join else {
        return (Vec::new(), Vec::new());
    };

    let mut right_index: HashMap<String, Vec<usize>> = HashMap::new();
    for (idx, rf) in right_rows.iter().enumerate() {
        if let Some(jk) = join_key_str(rf, &join.right_col) {
            right_index.entry(jk).or_default().push(idx);
        }
    }

    let compiled_filter = select.filter.as_ref().map(CompiledPredicate::compile);
    let mut matched_pairs: Vec<(&FieldRow, &FieldRow)> = Vec::new();
    for lf in left_rows {
        let Some(jk) = join_key_str(lf, &join.left_col) else {
            continue;
        };
        let Some(r_indices) = right_index.get(&jk) else {
            continue;
        };
        for &ri in r_indices {
            let rf = &right_rows[ri];
            if let Some(ref pred) = compiled_filter {
                if !pred.matches_join(
                    &select.map,
                    join.left_alias.as_deref(),
                    lf,
                    &join.right,
                    join.right_alias.as_deref(),
                    rf,
                ) {
                    continue;
                }
            }
            matched_pairs.push((lf, rf));
        }
    }

    if select.star {
        if matched_pairs.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let (l_prefix, r_prefix, _, _) = join_star_prefixes(select);

        let mut cols: Vec<String> = Vec::new();
        let mut col_sources: Vec<(bool, String)> = Vec::new();
        let mut col_pos: HashMap<String, usize> = HashMap::new();
        for (lf, rf) in &matched_pairs {
            for (k, _) in *lf {
                let name = format!("{l_prefix}.{k}");
                if !col_pos.contains_key(&name) {
                    col_pos.insert(name.clone(), cols.len());
                    cols.push(name);
                    col_sources.push((true, k.clone()));
                }
            }
            for (k, _) in *rf {
                let name = format!("{r_prefix}.{k}");
                if !col_pos.contains_key(&name) {
                    col_pos.insert(name.clone(), cols.len());
                    cols.push(name);
                    col_sources.push((false, k.clone()));
                }
            }
        }

        let mut rows = Vec::with_capacity(matched_pairs.len());
        for (lf, rf) in matched_pairs {
            let mut row = Vec::with_capacity(col_sources.len());
            for (is_left, bare_k) in &col_sources {
                let side = if *is_left { lf } else { rf };
                let cell = side
                    .iter()
                    .find(|(k, _)| k == bare_k)
                    .and_then(|(_, v)| fmt_value(v));
                row.push(cell);
            }
            rows.push(row);
        }
        (cols, rows)
    } else {
        let (_, work_cols) = non_star_join_work_cols(select);
        let mut rows = Vec::with_capacity(matched_pairs.len());
        for (lf, rf) in matched_pairs {
            let mut row = Vec::with_capacity(work_cols.len());
            for c in &work_cols {
                let cell = lookup_join_field(
                    &select.map,
                    join.left_alias.as_deref(),
                    lf,
                    &join.right,
                    join.right_alias.as_deref(),
                    rf,
                    c,
                )
                .and_then(fmt_value);
                row.push(cell);
            }
            rows.push(row);
        }
        (work_cols, rows)
    }
}

/// Merge per-bucket join results at the coordinator and apply global
/// `DISTINCT`, `ORDER BY`, and `LIMIT`.
pub fn finalize_join_batches(select: &Select, batches: Vec<NamedRowBatch>) -> NamedRowBatch {
    if select.star {
        if select.join.is_none() {
            return finalize_named_rows(select, batches);
        }
        let mut unified_cols: Vec<String> = Vec::new();
        for (cols, _) in &batches {
            for c in cols {
                if !unified_cols.contains(c) {
                    unified_cols.push(c.clone());
                }
            }
        }
        let mut rows: Vec<Row> = Vec::new();
        for (cols, batch_rows) in batches {
            if cols == unified_cols {
                rows.extend(batch_rows);
            } else {
                let map_idx: Vec<Option<usize>> = unified_cols
                    .iter()
                    .map(|uc| cols.iter().position(|c| c == uc))
                    .collect();
                for r in batch_rows {
                    let aligned = map_idx
                        .iter()
                        .map(|idx| idx.and_then(|i| r.get(i).cloned().flatten()))
                        .collect();
                    rows.push(aligned);
                }
            }
        }
        if select.is_distinct {
            let mut seen = HashSet::new();
            rows.retain(|r| seen.insert(r.clone()));
        }
        if let Some((col, desc)) = &select.order_by {
            if let Some(idx) = find_join_order_col_idx(select, &unified_cols, col) {
                rows.sort_by(|a, b| {
                    let x = a.get(idx).cloned().flatten();
                    let y = b.get(idx).cloned().flatten();
                    let ord = cmp_num_or_str(&x, &y);
                    if *desc {
                        ord.reverse()
                    } else {
                        ord
                    }
                });
            }
        }
        if let Some(n) = select.limit {
            rows.truncate(n);
        }

        let (l_prefix, r_prefix, left_ref, right_ref) = join_star_prefixes(select);
        let l_dot = format!("{l_prefix}.");
        let r_dot = format!("{r_prefix}.");
        let mut left_bares: HashSet<&str> = HashSet::new();
        let mut right_bares: HashSet<&str> = HashSet::new();
        for c in &unified_cols {
            if let Some(k) = c.strip_prefix(&l_dot) {
                left_bares.insert(k);
            } else if let Some(k) = c.strip_prefix(&r_dot) {
                right_bares.insert(k);
            }
        }
        let colliding: HashSet<&str> = left_bares.intersection(&right_bares).copied().collect();
        let final_cols = unified_cols
            .iter()
            .map(|c| {
                if let Some(k) = c.strip_prefix(&l_dot) {
                    if colliding.contains(k) {
                        format!("{left_ref}.{k}")
                    } else {
                        k.to_string()
                    }
                } else if let Some(k) = c.strip_prefix(&r_dot) {
                    if colliding.contains(k) {
                        format!("{right_ref}.{k}")
                    } else {
                        k.to_string()
                    }
                } else {
                    c.clone()
                }
            })
            .collect();
        return (final_cols, rows);
    }

    let (expected_cols, work_cols) = non_star_join_work_cols(select);
    let mut rows: Vec<Row> = Vec::new();
    for (cols, batch_rows) in batches {
        if cols == work_cols && batch_rows.iter().all(|r| r.len() == work_cols.len()) {
            rows.extend(batch_rows);
        } else if !batch_rows.is_empty() {
            let map_idx: Vec<Option<usize>> = work_cols
                .iter()
                .map(|wc| find_join_order_col_idx(select, &cols, wc))
                .collect();
            for r in batch_rows {
                let aligned = map_idx
                    .iter()
                    .map(|idx| idx.and_then(|i| r.get(i).cloned().flatten()))
                    .collect();
                rows.push(aligned);
            }
        }
    }
    if let Some((col, desc)) = &select.order_by {
        if let Some(idx) = find_join_order_col_idx(select, &work_cols, col) {
            rows.sort_by(|a, b| {
                let x = a.get(idx).cloned().flatten();
                let y = b.get(idx).cloned().flatten();
                let ord = cmp_num_or_str(&x, &y);
                if *desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
    }
    if select.is_distinct {
        let mut seen = HashSet::new();
        rows.retain(|r| seen.insert(r[..expected_cols.len()].to_vec()));
    }
    if work_cols.len() > expected_cols.len() {
        for r in &mut rows {
            r.truncate(expected_cols.len());
        }
    }
    if let Some(n) = select.limit {
        rows.truncate(n);
    }
    (expected_cols, rows)
}

/// Column names for a plain (non-aggregate) projected SELECT.
pub fn plain_columns(select: &Select) -> Vec<String> {
    select
        .cols
        .iter()
        .map(|c| match c {
            ColExpr::Col(n) => bare_col(n),
            _ => String::new(),
        })
        .collect()
}

/// Merge gathered plain rows at the coordinator: concat, then DISTINCT / ORDER BY
/// / LIMIT (applied once over the whole cluster, not per member).
pub fn finalize_rows(select: &Select, mut rows: Vec<Row>) -> NamedRowBatch {
    if select.is_distinct {
        let mut seen = HashSet::new();
        rows.retain(|r| seen.insert(r.clone()));
    }
    if let Some((col, desc)) = &select.order_by {
        let cols = plain_columns(select);
        if let Some(idx) = cols.iter().position(|c| c == &bare_col(col)) {
            rows.sort_by(|a, b| {
                let x = a.get(idx).cloned().flatten();
                let y = b.get(idx).cloned().flatten();
                let ord = cmp_num_or_str(&x, &y);
                if *desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
    }
    if let Some(n) = select.limit {
        rows.truncate(n);
    }
    (plain_columns(select), rows)
}

/// The aggregate columns of a SELECT, in order (used to align `Acc`s).
fn agg_cols(select: &Select) -> Vec<(AggKind, String)> {
    select
        .cols
        .iter()
        .filter_map(|c| match c {
            ColExpr::Count(n) => Some((AggKind::Count, bare_col(n))),
            ColExpr::Sum(n) => Some((AggKind::Sum, bare_col(n))),
            ColExpr::Avg(n) => Some((AggKind::Avg, bare_col(n))),
            ColExpr::Min(n) => Some((AggKind::Min, bare_col(n))),
            ColExpr::Max(n) => Some((AggKind::Max, bare_col(n))),
            ColExpr::Col(_) => None,
        })
        .collect()
}

/// The effective grouping columns (window_start/window_end prepended when the
/// query windows). Mirrors the executor.
fn group_cols(select: &Select) -> Vec<String> {
    let mut g = select.group_by.clone().unwrap_or_default();
    if select.window.is_some() {
        g.retain(|c| c != "window_start" && c != "window_end");
        g.insert(0, "window_end".to_string());
        g.insert(0, "window_start".to_string());
    }
    g
}

fn fold_entry(
    accs: &mut [Acc],
    aggs: &[(AggKind, String)],
    entry: &(Vec<u8>, Vec<u8>),
    schemas: &SchemaService,
    ex: &dyn FieldExtractor,
    key_col: Option<&str>,
) {
    for (i, (kind, src)) in aggs.iter().enumerate() {
        if *kind == AggKind::Count && src == "*" {
            accs[i].rows += 1;
        } else {
            let fv = if Some(src.as_str()) == key_col {
                crate::json::decode_key_data(&entry.0)
            } else {
                ex.extract(&entry.1, schemas, src)
            };
            accs[i].add_field(*kind, fv);
        }
    }
}

/// Compute this member's partial aggregate over its local `entries`.
pub fn local_partial(
    select: &Select,
    entries: &[(Vec<u8>, Vec<u8>)],
    schemas: &SchemaService,
    ex: &dyn FieldExtractor,
    key_col: Option<&str>,
) -> Partial {
    let matchall = crate::Predicate::And(vec![]);
    let filter = select.filter.as_ref().unwrap_or(&matchall);
    let compiled_filter = CompiledPredicate::compile(filter);
    let gcols = group_cols(select);
    let aggs = agg_cols(select);
    let mut groups: HashMap<GroupKey, Vec<Acc>> = HashMap::new();

    if let Some(WindowSpec {
        func: WindowFunc::Session { gap },
        ts_col,
    }) = &select.window
    {
        // Local session-window aggregation: merge within-gap events per user group
        // key; overlapping intervals across members are merged again in `merge_for`.
        let user_cols = gcols.get(2..).unwrap_or(&[]);
        let mut per_key: SessionEntryMap<'_> = HashMap::new();
        for entry in entries
            .iter()
            .filter(|(_, v)| compiled_filter.matches(v, schemas, ex))
        {
            let ts = match ex.extract(&entry.1, schemas, ts_col) {
                FieldValue::I32(x) => x as i64,
                FieldValue::I64(x) => x,
                FieldValue::F64(x) => x as i64,
                _ => 0,
            };
            let uk: GroupKey = user_cols
                .iter()
                .map(|col| {
                    if Some(col.as_str()) == key_col {
                        fmt(&crate::json::decode_key_data(&entry.0))
                    } else {
                        fmt(&ex.extract(&entry.1, schemas, col))
                    }
                })
                .collect();
            per_key.entry(uk).or_default().push((ts, entry));
        }
        for (uk, mut items) in per_key {
            items.sort_by_key(|(ts, _)| *ts);
            let mut cur_start: Option<i64> = None;
            let mut cur_end: i64 = 0;
            let mut cur_accs: Vec<Acc> = vec![Acc::default(); aggs.len()];
            for (ts, entry) in items {
                match cur_start {
                    Some(_) if ts <= cur_end => {
                        cur_end = cur_end.max(ts.saturating_add(*gap));
                        fold_entry(&mut cur_accs, &aggs, entry, schemas, ex, key_col);
                    }
                    Some(s) => {
                        let mut gk = vec![Some(s.to_string()), Some(cur_end.to_string())];
                        gk.extend(uk.iter().cloned());
                        groups.insert(
                            gk,
                            std::mem::replace(&mut cur_accs, vec![Acc::default(); aggs.len()]),
                        );
                        cur_start = Some(ts);
                        cur_end = ts.saturating_add(*gap);
                        fold_entry(&mut cur_accs, &aggs, entry, schemas, ex, key_col);
                    }
                    None => {
                        cur_start = Some(ts);
                        cur_end = ts.saturating_add(*gap);
                        fold_entry(&mut cur_accs, &aggs, entry, schemas, ex, key_col);
                    }
                }
            }
            if let Some(s) = cur_start {
                let mut gk = vec![Some(s.to_string()), Some(cur_end.to_string())];
                gk.extend(uk);
                groups.insert(gk, cur_accs);
            }
        }
        return Partial { groups };
    }

    for entry in entries
        .iter()
        .filter(|(_, v)| compiled_filter.matches(v, schemas, ex))
    {
        let (k, v) = entry;
        // Window buckets (one sentinel when not windowed).
        let buckets: Vec<(Option<String>, Option<String>)> = match &select.window {
            Some(w) => {
                let ts = match ex.extract(v, schemas, &w.ts_col) {
                    FieldValue::I32(x) => x as i64,
                    FieldValue::I64(x) => x,
                    FieldValue::F64(x) => x as i64,
                    _ => 0,
                };
                w.windows(ts)
                    .into_iter()
                    .map(|(s, e)| (Some(s.to_string()), Some(e.to_string())))
                    .collect()
            }
            None => vec![(None, None)],
        };
        for (ws, we) in buckets {
            let key: GroupKey = gcols
                .iter()
                .map(|col| match col.as_str() {
                    "window_start" if select.window.is_some() => ws.clone(),
                    "window_end" if select.window.is_some() => we.clone(),
                    _ if Some(col.as_str()) == key_col => fmt(&crate::json::decode_key_data(k)),
                    _ => fmt(&ex.extract(v, schemas, col)),
                })
                .collect();
            let accs = groups
                .entry(key)
                .or_insert_with(|| vec![Acc::default(); aggs.len()]);
            fold_entry(accs, &aggs, entry, schemas, ex, key_col);
        }
    }
    Partial { groups }
}

/// Merge partial results from several members into one, honoring `SESSION`
/// interval merging when the query uses a session window.
pub fn merge_for(select: &Select, partials: Vec<Partial>) -> Partial {
    if !matches!(
        select.window,
        Some(WindowSpec {
            func: WindowFunc::Session { .. },
            ..
        })
    ) {
        return merge(partials);
    }
    // Session windows: group partials by user group columns (key[2..]), sort
    // intervals by start, and merge any overlapping/touching `[start, end]`.
    let mut by_user: SessionIntervalMap = HashMap::new();
    for p in partials {
        for (key, accs) in p.groups {
            if key.len() < 2 {
                continue;
            }
            let s = key[0]
                .as_deref()
                .and_then(|x| x.parse::<i64>().ok())
                .unwrap_or(0);
            let e = key[1]
                .as_deref()
                .and_then(|x| x.parse::<i64>().ok())
                .unwrap_or(s);
            let uk = key[2..].to_vec();
            by_user.entry(uk).or_default().push((s, e, accs));
        }
    }
    let mut out: HashMap<Vec<Option<String>>, Vec<Acc>> = HashMap::new();
    for (uk, mut intervals) in by_user {
        intervals.sort_by_key(|(s, e, _)| (*s, *e));
        let mut cur: Option<(i64, i64, Vec<Acc>)> = None;
        for (s, e, accs) in intervals {
            match &mut cur {
                Some((_, ce, caccs)) if s <= *ce => {
                    *ce = (*ce).max(e);
                    for (i, a) in accs.iter().enumerate() {
                        if i < caccs.len() {
                            caccs[i].merge(a);
                        }
                    }
                }
                Some(_) => {
                    let (cs, ce, caccs) = cur.replace((s, e, accs)).unwrap();
                    let mut gk = vec![Some(cs.to_string()), Some(ce.to_string())];
                    gk.extend(uk.iter().cloned());
                    out.insert(gk, caccs);
                }
                None => cur = Some((s, e, accs)),
            }
        }
        if let Some((cs, ce, caccs)) = cur {
            let mut gk = vec![Some(cs.to_string()), Some(ce.to_string())];
            gk.extend(uk);
            out.insert(gk, caccs);
        }
    }
    Partial { groups: out }
}

/// Merge partial results from several members into one.
pub fn merge(partials: Vec<Partial>) -> Partial {
    let mut out: HashMap<Vec<Option<String>>, Vec<Acc>> = HashMap::new();
    for p in partials {
        for (key, accs) in p.groups {
            let e = out
                .entry(key)
                .or_insert_with(|| vec![Acc::default(); accs.len()]);
            for (i, a) in accs.iter().enumerate() {
                if i < e.len() {
                    e[i].merge(a);
                }
            }
        }
    }
    Partial { groups: out }
}

/// Format the merged partial into result columns + rows, honoring ORDER BY/LIMIT.
pub fn finalize(select: &Select, merged: &Partial) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    let gcols = group_cols(select);
    let columns: Vec<String> = select
        .cols
        .iter()
        .map(|c| match c {
            ColExpr::Col(n) => bare_col(n),
            ColExpr::Count(n) => format!("count({})", bare_col(n)),
            ColExpr::Sum(n) => format!("sum({})", bare_col(n)),
            ColExpr::Avg(n) => format!("avg({})", bare_col(n)),
            ColExpr::Min(n) => format!("min({})", bare_col(n)),
            ColExpr::Max(n) => format!("max({})", bare_col(n)),
        })
        .collect();

    let mut rows: Vec<Row> = Vec::new();
    let format_group = |key: &GroupKey, accs: &[Acc]| -> Row {
        let mut row = Vec::new();
        let mut ai = 0;
        for c in &select.cols {
            match c {
                ColExpr::Col(n) => {
                    let b = bare_col(n);
                    let v = gcols
                        .iter()
                        .position(|g| g == &b)
                        .and_then(|idx| key.get(idx).cloned().flatten());
                    row.push(v);
                }
                ColExpr::Count(_) => {
                    row.push(accs.get(ai).and_then(|a| a.finalize(AggKind::Count)));
                    ai += 1;
                }
                ColExpr::Sum(_) => {
                    row.push(accs.get(ai).and_then(|a| a.finalize(AggKind::Sum)));
                    ai += 1;
                }
                ColExpr::Avg(_) => {
                    row.push(accs.get(ai).and_then(|a| a.finalize(AggKind::Avg)));
                    ai += 1;
                }
                ColExpr::Min(_) => {
                    row.push(accs.get(ai).and_then(|a| a.finalize(AggKind::Min)));
                    ai += 1;
                }
                ColExpr::Max(_) => {
                    row.push(accs.get(ai).and_then(|a| a.finalize(AggKind::Max)));
                    ai += 1;
                }
            }
        }
        row
    };

    if merged.groups.is_empty()
        && select.group_by.is_none()
        && select.window.is_none()
        && is_aggregate(select)
        && !select.star
    {
        let empty_accs = vec![Acc::default(); agg_cols(select).len()];
        rows.push(format_group(&Vec::new(), &empty_accs));
    } else {
        for (key, accs) in &merged.groups {
            rows.push(format_group(key, accs));
        }
    }

    if select.is_distinct {
        let mut seen = HashSet::new();
        rows.retain(|r| seen.insert(r.clone()));
    }

    if let Some((col, desc)) = &select.order_by {
        if let Some(idx) = columns.iter().position(|c| c == &bare_col(col)) {
            rows.sort_by(|a, b| {
                let x = a.get(idx).cloned().flatten();
                let y = b.get(idx).cloned().flatten();
                let ord = cmp_num_or_str(&x, &y);
                if *desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
    } else {
        rows.sort();
    }
    if let Some(n) = select.limit {
        rows.truncate(n);
    }
    (columns, rows)
}

fn fmt(v: &FieldValue) -> Option<String> {
    crate::sql::fmt_value(v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parse_select;

    struct Kv;
    impl FieldExtractor for Kv {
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

    fn e(s: &str) -> (Vec<u8>, Vec<u8>) {
        (b"k".to_vec(), s.as_bytes().to_vec())
    }

    #[test]
    fn split_then_merge_equals_single_node() {
        let schemas = SchemaService::new();
        let sel = parse_select(
            "SELECT region, SUM(amount), COUNT(amount), MIN(amount), MAX(amount), AVG(amount) \
             FROM sales GROUP BY region ORDER BY region",
        )
        .unwrap();

        // Data split across two members.
        let m1 = vec![
            e("region=us,amount=10"),
            e("region=us,amount=30"),
            e("region=eu,amount=5"),
        ];
        let m2 = vec![e("region=us,amount=20"), e("region=eu,amount=15")];

        let p1 = local_partial(&sel, &m1, &schemas, &Kv, None);
        let p2 = local_partial(&sel, &m2, &schemas, &Kv, None);
        let (cols, rows) = finalize(&sel, &merge(vec![p1, p2]));

        assert_eq!(cols[0], "region");
        // eu: {5,15} sum20 cnt2 min5 max15 avg10 ; us: {10,30,20} sum60 cnt3 min10 max30 avg20
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("eu".into()),
                    Some("20".into()),
                    Some("2".into()),
                    Some("5".into()),
                    Some("15".into()),
                    Some("10".into())
                ],
                vec![
                    Some("us".into()),
                    Some("60".into()),
                    Some("3".into()),
                    Some("10".into()),
                    Some("30".into()),
                    Some("20".into())
                ],
            ]
        );
    }

    #[test]
    fn matches_single_node_run() {
        // Merging two partials must equal running over the concatenated input.
        let schemas = SchemaService::new();
        let sel = parse_select("SELECT dept, SUM(sal) FROM emp GROUP BY dept").unwrap();
        let a = vec![e("dept=x,sal=100"), e("dept=y,sal=50")];
        let b = vec![e("dept=x,sal=200")];
        let dist = finalize(
            &sel,
            &merge(vec![
                local_partial(&sel, &a, &schemas, &Kv, None),
                local_partial(&sel, &b, &schemas, &Kv, None),
            ]),
        );
        let mut all = a.clone();
        all.extend(b);
        let single = finalize(&sel, &local_partial(&sel, &all, &schemas, &Kv, None));
        assert_eq!(dist, single);
    }

    #[test]
    fn partial_wire_roundtrip() {
        let schemas = SchemaService::new();
        let sel =
            parse_select("SELECT region, SUM(amount), MIN(amount) FROM s GROUP BY region").unwrap();
        let m = vec![e("region=us,amount=10"), e("region=eu,amount=5")];
        let p = local_partial(&sel, &m, &schemas, &Kv, None);
        let back = decode_partial(&encode_partial(&p)).expect("decodes");
        assert_eq!(back, p);
        // A partial sent over the wire merges identically to the in-memory one.
        assert_eq!(finalize(&sel, &merge(vec![back])), finalize(&sel, &p));
    }

    #[test]
    fn distributed_windowed_aggregation() {
        let schemas = SchemaService::new();
        let sel = parse_select(
            "SELECT window_start, SUM(amount) FROM TUMBLE(s, ts, 10) GROUP BY window_start ORDER BY window_start",
        )
        .unwrap();
        let m1 = vec![e("ts=1,amount=5")]; // window [0,10)
        let m2 = vec![e("ts=3,amount=7"), e("ts=11,amount=4")]; // [0,10) and [10,20)
        let (_, rows) = finalize(
            &sel,
            &merge(vec![
                local_partial(&sel, &m1, &schemas, &Kv, None),
                local_partial(&sel, &m2, &schemas, &Kv, None),
            ]),
        );
        assert_eq!(
            rows,
            vec![
                vec![Some("0".into()), Some("12".into())],
                vec![Some("10".into()), Some("4".into())],
            ]
        );
    }

    #[test]
    fn distributed_session_window_matches_single_node() {
        let schemas = SchemaService::new();
        let sel = parse_select(
            "SELECT user, window_start, window_end, SUM(amount), COUNT(*) FROM SESSION(s, ts, 10) GROUP BY user ORDER BY window_start",
        )
        .unwrap();
        // For user "a": ts = 0, 8, 16 all bridge within gap=10 -> single session [0, 26], sum=60, count=3;
        // then ts = 40 is > 26 -> second session [40, 50], sum=7, count=1.
        // Split across 3 members so member 2 holds the bridging event ts=8!
        let m1 = vec![e("user=a,ts=0,amount=10"), e("user=b,ts=5,amount=3")];
        let m2 = vec![e("user=a,ts=8,amount=20"), e("user=a,ts=40,amount=7")];
        let m3 = vec![e("user=a,ts=16,amount=30"), e("user=b,ts=12,amount=4")];

        let p1 = decode_partial(&encode_partial(&local_partial(
            &sel, &m1, &schemas, &Kv, None,
        )))
        .unwrap();
        let p2 = decode_partial(&encode_partial(&local_partial(
            &sel, &m2, &schemas, &Kv, None,
        )))
        .unwrap();
        let p3 = decode_partial(&encode_partial(&local_partial(
            &sel, &m3, &schemas, &Kv, None,
        )))
        .unwrap();
        let dist = finalize(&sel, &merge_for(&sel, vec![p1, p2, p3]));

        let mut all = m1;
        all.extend(m2);
        all.extend(m3);
        let single_sql = crate::sql::execute_with(&sel, &all, &schemas, &Kv, &[], None);
        assert_eq!(
            dist.1, single_sql.1,
            "distributed SESSION matches single-node SQL"
        );
        assert_eq!(
            dist.1,
            vec![
                vec![
                    Some("a".into()),
                    Some("0".into()),
                    Some("26".into()),
                    Some("60".into()),
                    Some("3".into()),
                ],
                vec![
                    Some("b".into()),
                    Some("5".into()),
                    Some("22".into()),
                    Some("7".into()),
                    Some("2".into()),
                ],
                vec![
                    Some("a".into()),
                    Some("40".into()),
                    Some("50".into()),
                    Some("7".into()),
                    Some("1".into()),
                ],
            ]
        );
    }

    #[test]
    fn distributed_string_min_max_distinct_count_col_and_empty() {
        let schemas = SchemaService::new();
        let sel = parse_select("SELECT region, MIN(name), MAX(name), COUNT(name), COUNT(*) FROM users GROUP BY region ORDER BY region").unwrap();
        let m1 = vec![
            e("region=us,name=charlie"),
            e("region=us"), // NULL name
            e("region=eu,name=zoe"),
        ];
        let m2 = vec![e("region=us,name=alice"), e("region=eu,name=bob")];
        let p1 = decode_partial(&encode_partial(&local_partial(
            &sel, &m1, &schemas, &Kv, None,
        )))
        .unwrap();
        let p2 = decode_partial(&encode_partial(&local_partial(
            &sel, &m2, &schemas, &Kv, None,
        )))
        .unwrap();
        let (_, rows) = finalize(&sel, &merge(vec![p1, p2]));
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("eu".into()),
                    Some("bob".into()),
                    Some("zoe".into()),
                    Some("2".into()),
                    Some("2".into()),
                ],
                vec![
                    Some("us".into()),
                    Some("alice".into()),
                    Some("charlie".into()),
                    Some("2".into()),
                    Some("3".into()),
                ],
            ]
        );

        // DISTINCT on aggregate output
        let sel_dist = parse_select("SELECT DISTINCT COUNT(*) FROM users GROUP BY region").unwrap();
        let dp1 = local_partial(&sel_dist, &m1, &schemas, &Kv, None);
        let dp2 = local_partial(&sel_dist, &m2, &schemas, &Kv, None);
        let (_, drows) = finalize(&sel_dist, &merge(vec![dp1, dp2]));
        assert_eq!(drows.len(), 2); // 2 and 3

        // Empty ungrouped aggregate returns [0] / [NULL]
        let sel_empty = parse_select("SELECT COUNT(*), SUM(x), MIN(x), MAX(x) FROM users").unwrap();
        let ep = local_partial(&sel_empty, &[], &schemas, &Kv, None);
        let (_, erows) = finalize(&sel_empty, &merge(vec![ep]));
        assert_eq!(erows, vec![vec![Some("0".into()), None, None, None]]);
    }
}

#[cfg(test)]
mod row_tests {
    use super::*;
    use crate::sql::parse_select;

    #[test]
    fn rows_wire_roundtrip_and_finalize() {
        let rows = vec![
            vec![Some("us".into()), Some("10".into())],
            vec![Some("eu".into()), None],
        ];
        assert_eq!(decode_rows(&encode_rows(&rows)).unwrap(), rows);

        // Concat two members' rows, DISTINCT + ORDER BY + LIMIT at the coordinator.
        let sel = parse_select("SELECT DISTINCT region FROM m ORDER BY region LIMIT 2").unwrap();
        let a = vec![vec![Some("us".into())], vec![Some("eu".into())]];
        let b = vec![vec![Some("us".into())], vec![Some("ap".into())]]; // us duplicate
        let mut all = a;
        all.extend(b);
        let (cols, out) = finalize_rows(&sel, all);
        assert_eq!(cols, vec!["region"]);
        assert_eq!(
            out,
            vec![vec![Some("ap".into())], vec![Some("eu".into())]] // distinct+sorted, limited to 2
        );
    }

    #[test]
    fn named_rows_wire_roundtrip_and_star_finalize() {
        let sel = parse_select("SELECT * FROM m ORDER BY id LIMIT 2").unwrap();
        // Member 1 has 0 rows, member 2 has [id, name], member 3 has [name, id, extra]
        let b1 = decode_named_rows(&encode_named_rows(&[], &[])).unwrap();
        let b2 = decode_named_rows(&encode_named_rows(
            &["id".into(), "name".into()],
            &[vec![Some("2".into()), Some("bob".into())]],
        ))
        .unwrap();
        let b3 = decode_named_rows(&encode_named_rows(
            &["name".into(), "id".into(), "extra".into()],
            &[
                vec![Some("alice".into()), Some("1".into()), Some("x".into())],
                vec![Some("carol".into()), Some("3".into()), None],
            ],
        ))
        .unwrap();
        let (cols, rows) = finalize_named_rows(&sel, vec![b1, b2, b3]);
        assert_eq!(cols, vec!["id", "name", "extra"]);
        assert_eq!(
            rows,
            vec![
                vec![Some("1".into()), Some("alice".into()), Some("x".into())],
                vec![Some("2".into()), Some("bob".into()), None],
            ]
        );
    }

    #[test]
    fn adversarial_wire_counts_and_nan_and_trim_overflow() {
        // Huge counts in small buffers must return None without OOM/panic.
        let bad_count = u32::MAX.to_le_bytes();
        assert!(decode_partial(&bad_count).is_none());
        assert!(decode_rows(&bad_count).is_none());
        assert!(decode_named_rows(&bad_count).is_none());

        // Malformed partial with fewer Accs than aggregate columns must not panic.
        let sel = parse_select("SELECT COUNT(*), SUM(x), MAX(x) FROM m").unwrap();
        let mut partial = Partial::default();
        partial.groups.insert(Vec::new(), vec![Acc::default()]);
        let (_, rows) = finalize(&sel, &partial);
        assert_eq!(rows, vec![vec![Some("0".into()), None, None]]);

        // trim() float overflow / non-finite values must not saturate to i64::MAX.
        assert_eq!(trim(1e30), (1e30_f64).to_string());
        assert_eq!(trim(f64::INFINITY), "inf");
        assert_eq!(trim(f64::NEG_INFINITY), "-inf");
        assert!(trim(f64::NAN) == "NaN");

        // Sorting with "NaN" and mixed numeric/string values must not panic.
        let sel_sort = parse_select("SELECT v FROM m ORDER BY v").unwrap();
        let mixed = vec![
            vec![Some("10".into())],
            vec![Some("NaN".into())],
            vec![Some("2".into())],
            vec![Some("1a".into())],
            vec![None],
        ];
        let (_, sorted) = finalize_rows(&sel_sort, mixed);
        assert_eq!(sorted[0], vec![None]);
        assert_eq!(sorted[1], vec![Some("2".into())]);
        assert_eq!(sorted[2], vec![Some("10".into())]);
    }
}

#[cfg(test)]
mod join_tests {
    use super::*;
    use crate::sql::{parse_select, Statement};
    use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};
    use serialization::DATA_OFFSET;

    #[test]
    fn shuffle_hash_is_deterministic_fnv1a() {
        assert_eq!(shuffle_hash(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(shuffle_hash("user-1"), shuffle_hash("user-1"));
        assert_ne!(shuffle_hash("user-1"), shuffle_hash("user-2"));
    }

    #[test]
    fn entry_fields_compact_avoids_duplicate_key_col_and_extracts_json() {
        let schemas = SchemaService::new();
        schemas.put(Schema::new(
            "person".into(),
            vec![
                FieldDescriptor::new("name".into(), STRING),
                FieldDescriptor::new("age".into(), INT32),
            ],
        ));
        // Real Person{name:"alice", age:35} Compact payload.
        let compact_payload: Vec<u8> = (0.."eac7fcf34f8f1c720000000d0000002300000005616c69636504"
            .len())
            .step_by(2)
            .map(|i| {
                u8::from_str_radix(
                    &"eac7fcf34f8f1c720000000d0000002300000005616c69636504"[i..i + 2],
                    16,
                )
                .unwrap()
            })
            .collect();
        let mut compact_val = vec![0u8; DATA_OFFSET];
        compact_val.extend_from_slice(&compact_payload);
        let key_data = crate::json::string_data("k-alice");

        // When key_col is "name" (already in Compact schema), it must NOT be duplicated.
        let f_no_dup = entry_fields(&key_data, &compact_val, &schemas, Some("name"), false);
        assert_eq!(f_no_dup.iter().filter(|(k, _)| k == "name").count(), 1);
        assert_eq!(
            f_no_dup,
            vec![
                ("age".into(), FieldValue::I32(35)),
                ("name".into(), FieldValue::Str("alice".into())),
            ]
        );

        // When key_col is None ("__key") and key is Data, "__key" is prepended.
        let f_with_key = entry_fields(&key_data, &compact_val, &schemas, None, false);
        assert_eq!(
            f_with_key,
            vec![
                ("__key".into(), FieldValue::Str("k-alice".into())),
                ("age".into(), FieldValue::I32(35)),
                ("name".into(), FieldValue::Str("alice".into())),
            ]
        );

        // Raw non-Data key with is_json=false does not inject bogus ("__key", Null).
        let f_raw_key = entry_fields(b"raw", &compact_val, &schemas, None, false);
        assert_eq!(
            f_raw_key,
            vec![
                ("age".into(), FieldValue::I32(35)),
                ("name".into(), FieldValue::Str("alice".into())),
            ]
        );

        // json-flat entry with explicit key_col.
        let jval = crate::json::json_value_data(r#"{"tier":"gold","score":99}"#);
        let jf = entry_fields(&key_data, &jval, &schemas, Some("uid"), true);
        assert_eq!(jf[0], ("uid".into(), FieldValue::Str("k-alice".into())));
        assert!(jf.contains(&("tier".into(), FieldValue::Str("gold".into()))));
        assert!(jf.contains(&("score".into(), FieldValue::I64(99))));
    }

    #[test]
    fn validate_join_select_rejects_unsupported_combinations() {
        let valid =
            parse_select("SELECT o.id FROM orders o INNER JOIN users u ON o.uid = u.id").unwrap();
        assert!(validate_join_select(&valid).is_ok());

        let stream_join =
            parse_select("SELECT STREAM * FROM orders o JOIN users u ON o.uid = u.id").unwrap();
        assert!(validate_join_select(&stream_join).is_err());

        let agg_join =
            parse_select("SELECT COUNT(*) FROM orders o JOIN users u ON o.uid = u.id").unwrap();
        assert!(validate_join_select(&agg_join).is_err());

        let win_join = parse_select(
            "SELECT * FROM TUMBLE(orders, ts, 10) JOIN users ON orders.uid = users.id",
        )
        .unwrap();
        assert!(validate_join_select(&win_join).is_err());
    }

    #[test]
    fn join_bucket_roundtrip_and_adversarial_bounds() {
        let left = vec![vec![
            ("id".to_string(), FieldValue::I32(1)),
            ("ok".to_string(), FieldValue::Bool(true)),
            ("note".to_string(), FieldValue::Null),
        ]];
        let right = vec![
            vec![
                ("id".to_string(), FieldValue::I64(1)),
                ("score".to_string(), FieldValue::F64(3.5)),
                ("name".to_string(), FieldValue::Str("alice".into())),
            ],
            vec![],
        ];
        let bytes = encode_join_bucket(&left, &right);
        let (dl, dr) = decode_join_bucket(&bytes).unwrap();
        assert_eq!(dl, left);
        assert_eq!(dr, right);

        // Empty buckets roundtrip cleanly.
        let empty = encode_join_bucket(&[], &[]);
        assert_eq!(decode_join_bucket(&empty).unwrap(), (vec![], vec![]));

        // Adversarial oversized row_count and field_count must return None.
        assert!(decode_join_bucket(&u32::MAX.to_le_bytes()).is_none());
        let mut huge_fields = Vec::new();
        put_u32(&mut huge_fields, 1); // 1 left row
        put_u32(&mut huge_fields, u32::MAX); // huge field_count
        assert!(decode_join_bucket(&huge_fields).is_none());

        // Trailing garbage bytes must fail exact consumption check.
        let mut trailing = bytes.clone();
        trailing.push(0x99);
        assert!(decode_join_bucket(&trailing).is_none());

        // Truncated buffer must return None.
        assert!(decode_join_bucket(&bytes[..bytes.len() - 1]).is_none());

        // Invalid FieldValue tag must return None.
        let mut bad_tag = Vec::new();
        put_u32(&mut bad_tag, 1); // 1 left row
        put_u32(&mut bad_tag, 1); // 1 field
        put_u32(&mut bad_tag, 1);
        bad_tag.push(b'x');
        bad_tag.push(99); // invalid fv tag
        put_u32(&mut bad_tag, 0);
        assert!(decode_join_bucket(&bad_tag).is_none());
    }

    #[test]
    fn execute_join_bucket_aliases_collisions_duplicates_nulls_and_finalize() {
        // Colliding columns (`id`, `name`) + duplicate join keys + NULL join keys + ORDER BY / DISTINCT / LIMIT
        let sel = parse_select(
            "SELECT DISTINCT o.id, u.id, o.name, u.name \
             FROM orders AS o INNER JOIN users u ON u.id = o.uid \
             WHERE o.amount >= 10 AND u.tier = 'gold' \
             ORDER BY o.id DESC LIMIT 2",
        )
        .unwrap();

        let left = vec![
            vec![
                ("id".into(), FieldValue::I64(101)),
                ("uid".into(), FieldValue::Str("u1".into())),
                ("name".into(), FieldValue::Str("laptop".into())),
                ("amount".into(), FieldValue::I64(50)),
            ],
            vec![
                ("id".into(), FieldValue::I64(102)),
                ("uid".into(), FieldValue::Str("u1".into())),
                ("name".into(), FieldValue::Str("mouse".into())),
                ("amount".into(), FieldValue::I64(20)),
            ],
            // Duplicate row with same projected values to test DISTINCT
            vec![
                ("id".into(), FieldValue::I64(102)),
                ("uid".into(), FieldValue::Str("u1".into())),
                ("name".into(), FieldValue::Str("mouse".into())),
                ("amount".into(), FieldValue::I64(20)),
            ],
            // Filtered out by o.amount >= 10
            vec![
                ("id".into(), FieldValue::I64(103)),
                ("uid".into(), FieldValue::Str("u1".into())),
                ("name".into(), FieldValue::Str("cable".into())),
                ("amount".into(), FieldValue::I64(5)),
            ],
            // NULL join key -> must be dropped
            vec![
                ("id".into(), FieldValue::I64(104)),
                ("uid".into(), FieldValue::Null),
                ("name".into(), FieldValue::Str("orphan".into())),
                ("amount".into(), FieldValue::I64(99)),
            ],
        ];
        let right = vec![
            vec![
                ("id".into(), FieldValue::Str("u1".into())),
                ("name".into(), FieldValue::Str("Alice".into())),
                ("tier".into(), FieldValue::Str("gold".into())),
            ],
            // Duplicate right key in gold tier
            vec![
                ("id".into(), FieldValue::Str("u1".into())),
                ("name".into(), FieldValue::Str("Alice-2".into())),
                ("tier".into(), FieldValue::Str("gold".into())),
            ],
            // Filtered out by u.tier = 'gold'
            vec![
                ("id".into(), FieldValue::Str("u1".into())),
                ("name".into(), FieldValue::Str("Bob".into())),
                ("tier".into(), FieldValue::Str("silver".into())),
            ],
            // NULL right join key -> must be dropped
            vec![
                ("id".into(), FieldValue::Null),
                ("name".into(), FieldValue::Str("NullUser".into())),
                ("tier".into(), FieldValue::Str("gold".into())),
            ],
        ];

        // Distribute across 3 simulated hash buckets
        let mut lb = [Vec::new(), Vec::new(), Vec::new()];
        let mut rb = [Vec::new(), Vec::new(), Vec::new()];
        for r in &left {
            if let Some(jk) = join_key_str(r, "uid") {
                lb[(shuffle_hash(&jk) as usize) % 3].push(r.clone());
            }
        }
        for r in &right {
            if let Some(jk) = join_key_str(r, "id") {
                rb[(shuffle_hash(&jk) as usize) % 3].push(r.clone());
            }
        }
        let mut batches = Vec::new();
        for b in 0..3 {
            let wire = encode_join_bucket(&lb[b], &rb[b]);
            let (dl, dr) = decode_join_bucket(&wire).unwrap();
            batches.push(execute_join_bucket(&sel, &dl, &dr));
        }

        // Empty buckets must still preserve non-star column headers!
        assert_eq!(batches[0].0, vec!["o.id", "u.id", "o.name", "u.name"]);

        let (cols, rows) = finalize_join_batches(&sel, batches);
        assert_eq!(cols, vec!["o.id", "u.id", "o.name", "u.name"]);
        assert_eq!(rows.len(), 2); // LIMIT 2 after DISTINCT (102 Alice, 102 Alice-2)
        assert_eq!(rows[0][0], Some("102".into()));
        assert_eq!(rows[1][0], Some("102".into()));
        assert_ne!(rows[0][3], rows[1][3]); // distinct Alice vs Alice-2
    }

    #[test]
    fn select_star_join_normalizes_optional_fields_and_collision_qualifies() {
        let sel =
            parse_select("SELECT * FROM orders o INNER JOIN users u ON o.uid = u.id ORDER BY o.id")
                .unwrap();

        let left = [
            vec![
                ("id".into(), FieldValue::I64(1)),
                ("uid".into(), FieldValue::Str("u1".into())),
                ("amount".into(), FieldValue::I64(10)),
            ],
            vec![
                ("id".into(), FieldValue::I64(2)),
                ("uid".into(), FieldValue::Str("u2".into())),
                ("amount".into(), FieldValue::I64(20)),
                ("coupon".into(), FieldValue::Str("SAVE10".into())), // optional json-flat field
            ],
        ];
        let right = [
            vec![
                ("id".into(), FieldValue::Str("u1".into())),
                ("tier".into(), FieldValue::Str("gold".into())),
            ],
            vec![
                ("id".into(), FieldValue::Str("u2".into())),
                ("tier".into(), FieldValue::Str("silver".into())),
                ("region".into(), FieldValue::Str("eu".into())), // optional json-flat field
            ],
        ];

        // Put row 1 in bucket 0 and row 2 in bucket 1 to test cross-bucket schema union too.
        let b0 = execute_join_bucket(&sel, &left[0..1], &right[0..1]);
        let b1 = execute_join_bucket(&sel, &left[1..2], &right[1..2]);
        let (cols, rows) = finalize_join_batches(&sel, vec![b0, b1]);

        // Colliding `id` must be qualified as `o.id` and `u.id`; non-colliding fields stay bare.
        assert!(cols.contains(&"o.id".to_string()));
        assert!(cols.contains(&"u.id".to_string()));
        assert!(cols.contains(&"coupon".to_string()));
        assert!(cols.contains(&"region".to_string()));
        assert!(!cols.contains(&"id".to_string()));

        // Zero jagged rows: every row has exact length cols.len(), missing optional fields are None.
        assert_eq!(rows.len(), 2);
        for row in &rows {
            assert_eq!(row.len(), cols.len());
        }
        let coupon_idx = cols.iter().position(|c| c == "coupon").unwrap();
        let region_idx = cols.iter().position(|c| c == "region").unwrap();
        assert_eq!(rows[0][coupon_idx], None);
        assert_eq!(rows[0][region_idx], None);
        assert_eq!(rows[1][coupon_idx], Some("SAVE10".into()));
        assert_eq!(rows[1][region_idx], Some("eu".into()));

        // Verify zero matches with non-star SELECT preserves columns.
        if let Statement::Select(non_star) =
            crate::sql::parse("SELECT o.id, u.tier FROM orders o JOIN users u ON o.uid = u.id")
                .unwrap()
        {
            let empty_batch = execute_join_bucket(&non_star, &[], &[]);
            assert_eq!(empty_batch.0, vec!["o.id", "u.tier"]);
            assert!(empty_batch.1.is_empty());
            let (fcols, frows) = finalize_join_batches(&non_star, vec![empty_batch]);
            assert_eq!(fcols, vec!["o.id", "u.tier"]);
            assert!(frows.is_empty());
        }
    }

    #[test]
    fn order_by_colliding_and_unprojected_columns_sort_right_table_and_preserve_distinct_limit() {
        // Bug 1a: SELECT u.name ... ORDER BY o.name ASC must sort by o.name, NOT u.name!
        let sel_colliding = parse_select(
            "SELECT u.name FROM users u JOIN orders o ON u.id = o.uid ORDER BY o.name ASC",
        )
        .unwrap();
        let left_1a = [
            vec![
                ("id".into(), FieldValue::I64(1)),
                ("name".into(), FieldValue::Str("z-user".into())),
            ],
            vec![
                ("id".into(), FieldValue::I64(2)),
                ("name".into(), FieldValue::Str("a-user".into())),
            ],
        ];
        let right_1a = [
            vec![
                ("uid".into(), FieldValue::I64(1)),
                ("name".into(), FieldValue::Str("alpha-order".into())),
            ],
            vec![
                ("uid".into(), FieldValue::I64(2)),
                ("name".into(), FieldValue::Str("zeta-order".into())),
            ],
        ];
        // Split across 2 buckets so order is non-trivial before finalize.
        let b0 = execute_join_bucket(&sel_colliding, &left_1a[1..2], &right_1a[1..2]);
        let b1 = execute_join_bucket(&sel_colliding, &left_1a[0..1], &right_1a[0..1]);
        let (cols_1a, rows_1a) = finalize_join_batches(&sel_colliding, vec![b0, b1]);
        assert_eq!(cols_1a, vec!["u.name"]);
        // alpha-order -> z-user first, zeta-order -> a-user second!
        assert_eq!(
            rows_1a,
            vec![vec![Some("z-user".into())], vec![Some("a-user".into())]]
        );

        // Bug 1b: unprojected ORDER BY o.id DESC + DISTINCT + LIMIT
        let sel_unproj = parse_select(
            "SELECT DISTINCT u.name FROM users u JOIN orders o ON u.id = o.uid ORDER BY o.id DESC LIMIT 2",
        )
        .unwrap();
        let left_1b = [
            vec![
                ("id".into(), FieldValue::I64(1)),
                ("name".into(), FieldValue::Str("alice".into())),
            ],
            // Duplicate u.name ("alice") with a different user id so DISTINCT collapses it
            vec![
                ("id".into(), FieldValue::I64(2)),
                ("name".into(), FieldValue::Str("alice".into())),
            ],
            vec![
                ("id".into(), FieldValue::I64(3)),
                ("name".into(), FieldValue::Str("bob".into())),
            ],
            vec![
                ("id".into(), FieldValue::I64(4)),
                ("name".into(), FieldValue::Str("carol".into())),
            ],
        ];
        let right_1b = [
            vec![
                ("id".into(), FieldValue::I64(10)),
                ("uid".into(), FieldValue::I64(1)),
            ],
            vec![
                ("id".into(), FieldValue::I64(50)),
                ("uid".into(), FieldValue::I64(2)),
            ],
            vec![
                ("id".into(), FieldValue::I64(30)),
                ("uid".into(), FieldValue::I64(3)),
            ],
            vec![
                ("id".into(), FieldValue::I64(40)),
                ("uid".into(), FieldValue::I64(4)),
            ],
        ];
        let jb0 = execute_join_bucket(&sel_unproj, &left_1b[0..2], &right_1b[0..2]);
        let jb1 = execute_join_bucket(&sel_unproj, &left_1b[2..4], &right_1b[2..4]);
        let (cols_1b, rows_1b) = finalize_join_batches(&sel_unproj, vec![jb0, jb1]);
        assert_eq!(cols_1b, vec!["u.name"]);
        // Sorted o.id DESC first: alice (50), carol (40), bob (30), alice (10) -> DISTINCT -> alice, carol, bob -> LIMIT 2 -> alice, carol
        assert_eq!(
            rows_1b,
            vec![vec![Some("alice".into())], vec![Some("carol".into())]]
        );
    }

    #[test]
    fn select_star_cross_bucket_partial_collision_unifies_columns_and_sorts_non_colliding() {
        // Bucket 0: only `users` has `name` (`orders` omits optional `name`).
        // Bucket 1: BOTH `users` and `orders` have `name`, plus `orders` has `tier`.
        // ORDER BY uses non-colliding `o.tier` to verify ORDER BY resolves before stripping prefixes.
        let sel = parse_select(
            "SELECT * FROM users u JOIN orders o ON u.id = o.uid ORDER BY o.tier DESC",
        )
        .unwrap();

        let b0_left = vec![vec![
            ("id".into(), FieldValue::I64(1)),
            ("name".into(), FieldValue::Str("alice".into())),
        ]];
        let b0_right = vec![vec![
            ("uid".into(), FieldValue::I64(1)),
            ("tier".into(), FieldValue::I64(10)),
        ]];

        let b1_left = vec![vec![
            ("id".into(), FieldValue::I64(2)),
            ("name".into(), FieldValue::Str("bob".into())),
        ]];
        let b1_right = vec![vec![
            ("uid".into(), FieldValue::I64(2)),
            ("name".into(), FieldValue::Str("book".into())),
            ("tier".into(), FieldValue::I64(50)),
        ]];

        let batch0 = execute_join_bucket(&sel, &b0_left, &b0_right);
        let batch1 = execute_join_bucket(&sel, &b1_left, &b1_right);
        let (cols, rows) = finalize_join_batches(&sel, vec![batch0, batch1]);

        // `name` collided in bucket 1 -> MUST be `u.name` and `o.name` across ALL rows (never split!).
        // Non-colliding fields (`id`, `uid`, `tier`) MUST be bare after finalization.
        assert_eq!(cols, vec!["id", "u.name", "uid", "tier", "o.name"]);
        assert_eq!(
            rows,
            vec![
                // Ordered by o.tier DESC -> tier=50 (bob/book) first, tier=10 (alice/None) second!
                vec![
                    Some("2".into()),
                    Some("bob".into()),
                    Some("2".into()),
                    Some("50".into()),
                    Some("book".into()),
                ],
                vec![
                    Some("1".into()),
                    Some("alice".into()),
                    Some("1".into()),
                    Some("10".into()),
                    None,
                ],
            ]
        );
    }

    #[test]
    fn unaliased_self_join_preserves_on_column_order() {
        let sel = parse_select("SELECT * FROM emp JOIN emp ON emp.mgr = emp.id").unwrap();
        let j = sel.join.as_ref().unwrap();
        assert_eq!(j.left_col, "mgr");
        assert_eq!(j.right_col, "id");

        let emp = [
            vec![
                ("id".into(), FieldValue::I64(1)),
                ("name".into(), FieldValue::Str("ceo".into())),
                ("mgr".into(), FieldValue::Null),
            ],
            vec![
                ("id".into(), FieldValue::I64(2)),
                ("name".into(), FieldValue::Str("dev".into())),
                ("mgr".into(), FieldValue::I64(1)),
            ],
        ];
        let b0 = execute_join_bucket(&sel, &emp[0..1], &emp[0..1]);
        let b1 = execute_join_bucket(&sel, &emp[1..2], &emp[0..1]);
        let (cols, rows) = finalize_join_batches(&sel, vec![b0, b1]);
        assert_eq!(
            cols,
            vec!["emp.id", "emp.name", "emp.mgr", "emp.id", "emp.name", "emp.mgr"]
        );
        assert_eq!(
            rows,
            vec![vec![
                Some("2".into()),
                Some("dev".into()),
                Some("1".into()),
                Some("1".into()),
                Some("ceo".into()),
                None,
            ]]
        );
    }
}
