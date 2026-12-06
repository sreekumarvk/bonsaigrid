//! Two-phase distributed SQL aggregation. Each member computes a *partial*
//! aggregate over its local partitions (mergeable per-group state: sum, count,
//! min, max); the coordinator merges partials across members and formats the
//! final rows. This is the correctness core of distributed SQL — the member
//! transport that scatters the query and gathers partials wires on top.
//!
//! Splitting the input across members and merging the partials MUST match a
//! single-node run over the whole input (verified by the tests).

use crate::sql::{bare_col, cmp_num_or_str, fmt_value, ColExpr, Select, WindowFunc, WindowSpec};
use crate::CompiledPredicate;
use serialization::compact::{FieldExtractor, FieldValue};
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
        if let Some(idx) = unified_cols.iter().position(|c| c == &bare_col(col)) {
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
