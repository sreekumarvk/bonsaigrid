//! Unified streaming & batch SQL connector job runner (`CREATE JOB` / `DROP JOB`).
//!
//! Supports `File`, `Socket`, `Jdbc`, `Cdc`, `Kafka`, and `Imap` mappings as
//! sources and sinks, with optional `INNER JOIN` enrichment, `WHERE` filtering,
//! column projection, bounded `<= 50ms` stop-poll backoff, `JobStatus` tracking,
//! `drop_job`, and `shutdown_all`.

use crate::cdc::{CdcSource, Change, ChangeOp};
use crate::jdbc::JdbcSource;
use crate::kafka::{KafkaSink, KafkaSource};
use crate::map_store::validate_identifier;
use jet::connectors::{FileSource, SocketSink, SocketSource};
use jet::processor::{Item, Processor};
use query::sql::{bare_col, ColType, Job, Mapping, MappingKind};
use serialization::compact::FieldValue;
use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;
use store::Store;

const MAX_STOP_POLL_SLICE: Duration = Duration::from_millis(50);

/// Lifecycle status of a registered SQL job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JobStatus {
    Running,
    Completed,
    Failed(String),
    Cancelled,
}

struct JobEntry {
    stop: Arc<AtomicBool>,
    status: Arc<Mutex<JobStatus>>,
    handle: Option<JoinHandle<()>>,
}

/// The server's store, published at startup so spawned job threads can read/write IMaps.
fn store_handle() -> &'static Mutex<Option<Arc<Store>>> {
    static S: OnceLock<Mutex<Option<Arc<Store>>>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(None))
}

pub fn set_store(store: Arc<Store>) {
    *store_handle().lock().unwrap() = Some(store);
}

fn store() -> Option<Arc<Store>> {
    store_handle().lock().unwrap().clone()
}

fn registry() -> &'static Mutex<HashMap<String, JobEntry>> {
    static R: OnceLock<Mutex<HashMap<String, JobEntry>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Inspect the current status of a registered job (or `None` if not registered / dropped).
pub fn job_status(name: &str) -> Option<JobStatus> {
    let status_arc = registry().lock().unwrap().get(name)?.status.clone();
    let g = status_arc.lock().unwrap().clone();
    Some(g)
}

/// Validate mappings/options and spawn the SQL job on a dedicated background thread.
pub fn spawn(job: Job) -> Result<(), String> {
    let Some(store) = store() else {
        return Err("SQL job runner store is not initialized".into());
    };

    let src_mapping = crate::catalog::get_mapping(&job.select.map)
        .ok_or_else(|| format!("Source mapping '{}' does not exist", job.select.map))?;
    let sink_mapping = crate::catalog::get_mapping(&job.sink)
        .ok_or_else(|| format!("Sink mapping '{}' does not exist", job.sink))?;
    let right_mapping = if let Some(join) = &job.select.join {
        let rm = crate::catalog::get_mapping(&join.right)
            .ok_or_else(|| format!("Join mapping '{}' does not exist", join.right))?;
        if rm.kind != MappingKind::Imap {
            return Err(format!(
                "Join right mapping '{}' must be TYPE IMap",
                join.right
            ));
        }
        Some(rm)
    } else {
        None
    };

    validate_source_mapping(&src_mapping)?;
    validate_sink_mapping(&sink_mapping)?;

    let stop = Arc::new(AtomicBool::new(false));
    let status = Arc::new(Mutex::new(JobStatus::Running));

    let mut reg = registry().lock().unwrap();
    if let Some(existing) = reg.get(&job.name) {
        let cur = existing.status.lock().unwrap().clone();
        return Err(format!(
            "Job '{}' already exists (status: {cur:?})",
            job.name
        ));
    }

    let j_stop = stop.clone();
    let j_status = status.clone();
    let j_name = job.name.clone();
    let handle = std::thread::Builder::new()
        .name(format!("sql-job-{}", job.name))
        .spawn(move || {
            let outcome = run_pipeline(
                &job,
                &src_mapping,
                &sink_mapping,
                right_mapping.as_ref(),
                &store,
                &j_stop,
            );
            let mut st = j_status.lock().unwrap();
            match outcome {
                Ok(()) => {
                    if j_stop.load(Ordering::Acquire) {
                        *st = JobStatus::Cancelled;
                    } else {
                        *st = JobStatus::Completed;
                    }
                }
                Err(err) => {
                    crate::logging::log_error!(
                        "server::jobs",
                        "job failed",
                        job = job.name,
                        err = %err,
                    );
                    *st = JobStatus::Failed(err);
                }
            }
        })
        .map_err(|e| format!("failed to spawn job thread: {e}"))?;

    reg.insert(
        j_name,
        JobEntry {
            stop,
            status,
            handle: Some(handle),
        },
    );
    Ok(())
}

/// Stop, remove, and join a registered SQL job (`DROP JOB [IF EXISTS] <name>`).
pub fn drop_job(name: &str, if_exists: bool) -> Result<(), String> {
    let entry = {
        let mut reg = registry().lock().unwrap();
        reg.remove(name)
    };
    let Some(mut entry) = entry else {
        if if_exists {
            return Ok(());
        }
        return Err(format!("Job '{name}' does not exist"));
    };
    entry.stop.store(true, Ordering::Release);
    if let Some(h) = entry.handle.take() {
        let _ = h.join();
    }
    let mut st = entry.status.lock().unwrap();
    if *st == JobStatus::Running {
        *st = JobStatus::Cancelled;
    }
    Ok(())
}

/// Stop and join all active SQL jobs (called during graceful server shutdown).
pub fn shutdown_all() {
    let mut entries: Vec<JobEntry> = {
        let mut reg = registry().lock().unwrap();
        reg.drain().map(|(_, v)| v).collect()
    };
    for entry in &entries {
        entry.stop.store(true, Ordering::Release);
    }
    for entry in &mut entries {
        if let Some(h) = entry.handle.take() {
            let _ = h.join();
        }
        let mut st = entry.status.lock().unwrap();
        if *st == JobStatus::Running {
            *st = JobStatus::Cancelled;
        }
    }
}

fn validate_source_mapping(m: &Mapping) -> Result<(), String> {
    match m.kind {
        MappingKind::File => {
            let path = m.option("path").unwrap_or("").trim();
            if path.is_empty() {
                return Err(format!("File mapping '{}' requires 'path' option", m.name));
            }
        }
        MappingKind::Socket => {
            resolve_socket_addr(m)?;
        }
        MappingKind::Jdbc => {
            resolve_conn_str(m)?;
            resolve_jdbc_query(m)?;
        }
        MappingKind::Cdc => {
            resolve_conn_str(m)?;
        }
        MappingKind::Kafka | MappingKind::Imap => {}
    }
    Ok(())
}

fn validate_sink_mapping(m: &Mapping) -> Result<(), String> {
    match m.kind {
        MappingKind::Imap | MappingKind::Kafka => Ok(()),
        MappingKind::File => {
            let path = m.option("path").unwrap_or("").trim();
            if path.is_empty() {
                return Err(format!(
                    "File sink mapping '{}' requires 'path' option",
                    m.name
                ));
            }
            Ok(())
        }
        MappingKind::Socket => {
            resolve_socket_addr(m)?;
            Ok(())
        }
        MappingKind::Jdbc | MappingKind::Cdc => Err(format!(
            "Mapping '{}' of type {:?} is not supported as a job sink",
            m.name, m.kind
        )),
    }
}

fn resolve_socket_addr(m: &Mapping) -> Result<String, String> {
    if let Some(addr) = m.option("address").map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(addr.to_string());
    }
    let host = m.option("host").map(str::trim).filter(|s| !s.is_empty());
    let port = m.option("port").map(str::trim).filter(|s| !s.is_empty());
    match (host, port) {
        (Some(h), Some(p)) => {
            let _: u16 = p
                .parse()
                .map_err(|_| format!("Socket mapping '{}' has invalid port '{p}'", m.name))?;
            Ok(format!("{h}:{p}"))
        }
        _ => Err(format!(
            "Socket mapping '{}' requires 'address' or 'host' + 'port' options",
            m.name
        )),
    }
}

fn resolve_conn_str(m: &Mapping) -> Result<String, String> {
    for key in ["conn_str", "connection", "url", "dsn", "jdbcUrl"] {
        if let Some(v) = m.option(key).map(str::trim).filter(|s| !s.is_empty()) {
            return Ok(v.to_string());
        }
    }
    Err(format!("Mapping '{}' requires 'conn_str' option", m.name))
}

fn resolve_jdbc_query(m: &Mapping) -> Result<String, String> {
    if let Some(q) = m.option("query").map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(q.to_string());
    }
    let table = m
        .option("table")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&m.name);
    validate_identifier(table)
        .map_err(|e| format!("Jdbc mapping '{}' invalid table '{table}': {e}", m.name))?;
    Ok(format!("SELECT * FROM {table}"))
}

fn sleep_interruptible(stop: &AtomicBool, total: Duration) -> bool {
    if total.is_zero() {
        return !stop.load(Ordering::Acquire);
    }
    let mut remaining = total;
    while !remaining.is_zero() {
        if stop.load(Ordering::Acquire) {
            return false;
        }
        let slice = remaining.min(MAX_STOP_POLL_SLICE);
        std::thread::sleep(slice);
        remaining = remaining.saturating_sub(slice);
    }
    !stop.load(Ordering::Acquire)
}

#[derive(Clone, Debug)]
struct SourceRecord {
    fields: Vec<(String, FieldValue)>,
    is_delete: bool,
}

enum PipelineSink<'a> {
    Imap {
        store: &'a Store,
        mapping: &'a Mapping,
    },
    Socket {
        sink: SocketSink,
    },
    File {
        writer: BufWriter<File>,
    },
    Kafka {
        sink: KafkaSink,
    },
}

impl<'a> PipelineSink<'a> {
    fn open(mapping: &'a Mapping, store: &'a Store) -> Result<Self, String> {
        match mapping.kind {
            MappingKind::Imap => Ok(Self::Imap { store, mapping }),
            MappingKind::Socket => {
                let addr = resolve_socket_addr(mapping)?;
                let sink = SocketSink::connect(&addr)
                    .map_err(|e| format!("failed to connect Socket sink '{addr}': {e}"))?;
                Ok(Self::Socket { sink })
            }
            MappingKind::File => {
                let path_str = mapping
                    .option("path")
                    .ok_or_else(|| "File sink missing 'path'".to_string())?;
                let path = Path::new(path_str);
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() {
                        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
                    }
                }
                let file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .map_err(|e| format!("failed to open File sink '{}': {e}", path.display()))?;
                Ok(Self::File {
                    writer: BufWriter::new(file),
                })
            }
            MappingKind::Kafka => {
                let brokers = mapping
                    .option("bootstrap.servers")
                    .unwrap_or("127.0.0.1:9092");
                let topic = mapping.option("topic").unwrap_or(&mapping.name);
                let sink = KafkaSink::new(brokers, topic)?;
                Ok(Self::Kafka { sink })
            }
            MappingKind::Jdbc | MappingKind::Cdc => Err(format!(
                "Mapping '{}' ({:?}) cannot be used as a sink",
                mapping.name, mapping.kind
            )),
        }
    }

    fn emit(&mut self, row: Vec<(String, FieldValue)>, is_delete: bool) -> Result<(), String> {
        match self {
            Self::Imap { store, mapping } => {
                let key_data = encode_imap_key(mapping, &row);
                if is_delete {
                    store.remove(&mapping.name, &key_data);
                    return Ok(());
                }
                let val_fields = select_imap_value_fields(mapping, &row);
                let json = query::json::json_object(&val_fields);
                let val_data = query::json::json_value_data(&json);
                store
                    .try_put(&mapping.name, key_data.clone(), val_data.clone())
                    .map_err(|e| e.to_string())?;
                if crate::sql_stream::has_active() {
                    crate::sql_stream::on_map_put(
                        &mapping.name,
                        &key_data,
                        &val_data,
                        store.schemas(),
                    );
                }
                Ok(())
            }
            Self::Socket { sink } => {
                if is_delete {
                    return Ok(());
                }
                let out = query::json::json_object(&row);
                let mut inbox = VecDeque::new();
                inbox.push_back(Item::Data(out.into_bytes()));
                sink.try_process(&mut inbox, &mut VecDeque::new())
                    .map(|_| ())
                    .map_err(|e| format!("socket sink write error: {e}"))
            }
            Self::File { writer } => {
                if is_delete {
                    return Ok(());
                }
                let out = query::json::json_object(&row);
                writer
                    .write_all(out.as_bytes())
                    .and_then(|_| writer.write_all(b"\n"))
                    .and_then(|_| writer.flush())
                    .map_err(|e| format!("file sink write error: {e}"))
            }
            Self::Kafka { sink } => {
                if is_delete {
                    return Ok(());
                }
                let out = query::json::json_object(&row);
                sink.send(out.into_bytes())
            }
        }
    }
}

fn encode_imap_key(mapping: &Mapping, row: &[(String, FieldValue)]) -> Vec<u8> {
    let key_spec = mapping.columns.first();
    let val = key_spec
        .and_then(|(kname, _)| {
            row.iter()
                .find(|(c, _)| bare_col(c) == *kname)
                .map(|(_, v)| v)
        })
        .or_else(|| row.iter().find(|(c, _)| c == "__key").map(|(_, v)| v))
        .or_else(|| row.iter().find(|(c, _)| c == "id").map(|(_, v)| v))
        .or_else(|| row.first().map(|(_, v)| v));

    match (key_spec.map(|(_, t)| *t), val) {
        (Some(ColType::Int | ColType::Bigint), Some(FieldValue::I64(i))) => {
            query::json::int_data(*i as i32)
        }
        (Some(ColType::Int | ColType::Bigint), Some(FieldValue::I32(i))) => {
            query::json::int_data(*i)
        }
        (Some(ColType::Int | ColType::Bigint), Some(FieldValue::Str(s))) => {
            if let Ok(i) = s.parse::<i32>() {
                query::json::int_data(i)
            } else {
                query::json::string_data(s)
            }
        }
        (None, Some(FieldValue::I32(i))) => query::json::int_data(*i),
        (None, Some(FieldValue::I64(i))) => query::json::int_data(*i as i32),
        (_, Some(FieldValue::Str(s))) => query::json::string_data(s),
        (_, Some(other)) => {
            let s = query::sql::fmt_value(other).unwrap_or_default();
            query::json::string_data(&s)
        }
        (_, None) => query::json::string_data(""),
    }
}

fn select_imap_value_fields(
    mapping: &Mapping,
    row: &[(String, FieldValue)],
) -> Vec<(String, FieldValue)> {
    if mapping.columns.is_empty() {
        return row.to_vec();
    }
    let key_name = &mapping.columns[0].0;
    if mapping.columns.len() > 1 {
        let mut out = Vec::new();
        for (col_name, _) in &mapping.columns[1..] {
            if let Some((_, v)) = row.iter().find(|(c, _)| bare_col(c) == *col_name) {
                out.push((col_name.clone(), v.clone()));
            }
        }
        if !out.is_empty() {
            return out;
        }
    }
    row.iter()
        .filter(|(c, _)| bare_col(c) != *key_name)
        .map(|(c, v)| (bare_col(c), v.clone()))
        .collect()
}

fn run_pipeline(
    job: &Job,
    src_mapping: &Mapping,
    sink_mapping: &Mapping,
    right_mapping: Option<&Mapping>,
    store: &Store,
    stop: &AtomicBool,
) -> Result<(), String> {
    let mut sink = PipelineSink::open(sink_mapping, store)?;
    crate::logging::log_info!(
        "server::jobs",
        "job started",
        job = job.name,
        source = job.select.map,
        sink = job.sink,
    );

    match src_mapping.kind {
        MappingKind::File => {
            let path = src_mapping
                .option("path")
                .ok_or_else(|| "File mapping missing 'path'".to_string())?;
            let mut src = FileSource::try_open(Path::new(path))
                .map_err(|e| format!("failed to open File source '{path}': {e}"))?;
            let mut inbox = VecDeque::new();
            let mut outbox = VecDeque::new();
            src.process(&mut inbox, &mut outbox);
            for item in outbox {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                if let Item::Data(line) = item {
                    if let Some(fields) = parse_line_fields(&line, src_mapping) {
                        process_record(
                            SourceRecord {
                                fields,
                                is_delete: false,
                            },
                            job,
                            right_mapping,
                            store,
                            &mut sink,
                        )?;
                    }
                }
            }
            Ok(())
        }
        MappingKind::Socket => {
            let addr = resolve_socket_addr(src_mapping)?;
            let mut src = SocketSource::connect(&addr)
                .map_err(|e| format!("failed to connect Socket source '{addr}': {e}"))?;
            if let Some(max_buf) = src_mapping
                .option("max_buf_bytes")
                .and_then(|s| s.parse::<usize>().ok())
            {
                src = src.with_max_buf_bytes(max_buf);
            }
            let mut inbox = VecDeque::new();
            let mut outbox = VecDeque::new();
            loop {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
                outbox.clear();
                let progressed = src.process(&mut inbox, &mut outbox);
                if let Some(err) = src.take_error() {
                    return Err(format!("socket source error: {err}"));
                }
                let mut done = false;
                while let Some(item) = outbox.pop_front() {
                    match item {
                        Item::Data(line) => {
                            if let Some(fields) = parse_line_fields(&line, src_mapping) {
                                process_record(
                                    SourceRecord {
                                        fields,
                                        is_delete: false,
                                    },
                                    job,
                                    right_mapping,
                                    store,
                                    &mut sink,
                                )?;
                            }
                        }
                        Item::Done => {
                            done = true;
                        }
                        Item::Watermark(_) => {}
                    }
                }
                if done {
                    return Ok(());
                }
                if !progressed && !sleep_interruptible(stop, Duration::from_millis(10)) {
                    return Ok(());
                }
            }
        }
        MappingKind::Jdbc => {
            let conn_str = resolve_conn_str(src_mapping)?;
            let sql = resolve_jdbc_query(src_mapping)?;
            let poll_ms = src_mapping
                .option("poll_ms")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let mut src = JdbcSource::connect(&conn_str)?;
            loop {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
                let rows = src.query_rows(&sql)?;
                for rec in jdbc_rows_to_records(rows, src_mapping) {
                    if stop.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    process_record(rec, job, right_mapping, store, &mut sink)?;
                }
                if poll_ms == 0 {
                    return Ok(());
                }
                if !sleep_interruptible(stop, Duration::from_millis(poll_ms)) {
                    return Ok(());
                }
            }
        }
        MappingKind::Cdc => {
            let conn_str = resolve_conn_str(src_mapping)?;
            let slot = src_mapping
                .option("slot")
                .or_else(|| src_mapping.option("slot_name"))
                .unwrap_or(&src_mapping.name);
            let poll_ms = src_mapping
                .option("poll_ms")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(50)
                .max(1);
            let table_filter = src_mapping.option("table");
            let mut src = CdcSource::connect(&conn_str, slot)?;
            loop {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
                let changes = src.poll()?;
                for ch in changes {
                    if stop.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    if let Some(tbl) = table_filter {
                        if ch.table != tbl && ch.table.rsplit('.').next() != Some(tbl) {
                            continue;
                        }
                    }
                    let rec = cdc_change_to_record(ch);
                    process_record(rec, job, right_mapping, store, &mut sink)?;
                }
                if !sleep_interruptible(stop, Duration::from_millis(poll_ms)) {
                    return Ok(());
                }
            }
        }
        MappingKind::Kafka => {
            let brokers = src_mapping
                .option("bootstrap.servers")
                .unwrap_or("127.0.0.1:9092");
            let topic = src_mapping.option("topic").unwrap_or(&src_mapping.name);
            let mut source = KafkaSource::new(brokers, topic)?;
            loop {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
                let records = match source.poll(50) {
                    Ok(recs) => recs,
                    Err(e) => {
                        crate::logging::log_warn!(
                            "server::jobs",
                            "kafka poll error",
                            job = job.name,
                            err = %e,
                        );
                        if !sleep_interruptible(stop, Duration::from_millis(50)) {
                            return Ok(());
                        }
                        continue;
                    }
                };
                for rec in records {
                    if stop.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    if let Some(fields) = parse_line_fields(&rec, src_mapping) {
                        process_record(
                            SourceRecord {
                                fields,
                                is_delete: false,
                            },
                            job,
                            right_mapping,
                            store,
                            &mut sink,
                        )?;
                    }
                }
            }
        }
        MappingKind::Imap => {
            let key_col = src_mapping
                .columns
                .first()
                .map(|(n, _)| n.as_str())
                .unwrap_or("__key");
            for (k, v) in store.entries(&src_mapping.name) {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
                let fields = query::json::jsonflat_fields(&k, &v, key_col);
                process_record(
                    SourceRecord {
                        fields,
                        is_delete: false,
                    },
                    job,
                    right_mapping,
                    store,
                    &mut sink,
                )?;
            }
            Ok(())
        }
    }
}

fn process_record(
    rec: SourceRecord,
    job: &Job,
    right_mapping: Option<&Mapping>,
    store: &Store,
    sink: &mut PipelineSink<'_>,
) -> Result<(), String> {
    let select = &job.select;
    if rec.is_delete {
        if let Some(filter) = &select.filter {
            if !query::sql::eval_fields(filter, &rec.fields) {
                return Ok(());
            }
        }
        return sink.emit(rec.fields, true);
    }

    let out_row = if let Some(join) = &select.join {
        let Some(jval) = rec
            .fields
            .iter()
            .find(|(c, _)| bare_col(c) == join.left_col)
            .and_then(|(_, v)| query::sql::fmt_value(v))
        else {
            return Ok(());
        };
        let right_col0 = right_mapping.and_then(|rm| rm.columns.first());
        let right_key_name = right_col0.map(|(n, _)| n.as_str()).unwrap_or("__key");
        let (key_data, rval) =
            lookup_join_value(store, &join.right, right_col0.map(|(_, t)| *t), &jval);
        let Some(rval) = rval else {
            return Ok(());
        };
        let right_fields = query::json::jsonflat_fields(&key_data, &rval, right_key_name);
        query::sql::project_join_row(
            select,
            &select.map,
            join.left_alias.as_deref(),
            &rec.fields,
            &join.right,
            join.right_alias.as_deref(),
            &right_fields,
        )
    } else {
        query::sql::project_row(select, &rec.fields)
    };

    if let Some(row) = out_row {
        sink.emit(row, false)?;
    }
    Ok(())
}

fn lookup_join_value(
    store: &Store,
    right_map: &str,
    right_key_ty: Option<ColType>,
    jval: &str,
) -> (Vec<u8>, Option<Vec<u8>>) {
    match right_key_ty {
        Some(ColType::Int | ColType::Bigint) => {
            if let Ok(i) = jval.parse::<i32>() {
                let kd = query::json::int_data(i);
                if let Some(v) = store.get(right_map, &kd) {
                    return (kd, Some(v));
                }
            }
            let kd = query::json::string_data(jval);
            let v = store.get(right_map, &kd);
            (kd, v)
        }
        _ => {
            let kd = query::json::string_data(jval);
            if let Some(v) = store.get(right_map, &kd) {
                return (kd, Some(v));
            }
            if let Ok(i) = jval.parse::<i32>() {
                let ikd = query::json::int_data(i);
                if let Some(v) = store.get(right_map, &ikd) {
                    return (ikd, Some(v));
                }
            }
            (kd, None)
        }
    }
}

fn parse_line_fields(line: &[u8], mapping: &Mapping) -> Option<Vec<(String, FieldValue)>> {
    let text = String::from_utf8_lossy(line);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('{') {
        let fields = query::json::json_record_fields(trimmed);
        if !fields.is_empty() {
            return Some(fields);
        }
    }
    if mapping
        .option("format")
        .is_some_and(|f| f.eq_ignore_ascii_case("csv"))
        && !mapping.columns.is_empty()
    {
        let parts: Vec<&str> = trimmed.split(',').collect();
        let fields = mapping
            .columns
            .iter()
            .zip(parts.iter())
            .map(|((name, ty), raw)| (name.clone(), parse_typed_scalar(raw.trim(), *ty)))
            .collect();
        return Some(fields);
    }
    if let Some((col_name, col_ty)) = mapping.columns.first() {
        return Some(vec![(
            col_name.clone(),
            parse_typed_scalar(trimmed, *col_ty),
        )]);
    }
    Some(vec![(
        "value".to_string(),
        FieldValue::Str(trimmed.to_string()),
    )])
}

fn parse_typed_scalar(raw: &str, ty: ColType) -> FieldValue {
    match ty {
        ColType::Int | ColType::Bigint => raw
            .parse::<i64>()
            .map(FieldValue::I64)
            .unwrap_or_else(|_| FieldValue::Str(raw.to_string())),
        ColType::Double => raw
            .parse::<f64>()
            .map(FieldValue::F64)
            .unwrap_or_else(|_| FieldValue::Str(raw.to_string())),
        ColType::Boolean => match raw.to_ascii_lowercase().as_str() {
            "true" | "t" | "1" => FieldValue::Bool(true),
            "false" | "f" | "0" => FieldValue::Bool(false),
            _ => FieldValue::Str(raw.to_string()),
        },
        ColType::Varchar => FieldValue::Str(raw.to_string()),
    }
}

fn jdbc_rows_to_records(rows: Vec<(String, Vec<u8>)>, mapping: &Mapping) -> Vec<SourceRecord> {
    let (key_name, key_ty) = mapping
        .columns
        .first()
        .map(|(n, t)| (n.as_str(), *t))
        .unwrap_or(("id", ColType::Varchar));

    rows.into_iter()
        .map(|(key_str, json_bytes)| {
            let mut fields = vec![(key_name.to_string(), parse_typed_scalar(&key_str, key_ty))];
            let json_str = String::from_utf8_lossy(&json_bytes);
            for (k, v) in query::json::json_record_fields(&json_str) {
                if k != key_name {
                    fields.push((k, v));
                }
            }
            SourceRecord {
                fields,
                is_delete: false,
            }
        })
        .collect()
}

fn cdc_change_to_record(ch: Change) -> SourceRecord {
    let op_str = match ch.op {
        ChangeOp::Insert => "insert",
        ChangeOp::Update => "update",
        ChangeOp::Delete => "delete",
    };
    let mut fields = Vec::with_capacity(ch.columns.len() + 2);
    fields.push(("__op".to_string(), FieldValue::Str(op_str.to_string())));
    fields.push(("__table".to_string(), FieldValue::Str(ch.table)));
    for (col, val) in ch.columns {
        let fv = if let Ok(i) = val.parse::<i64>() {
            FieldValue::I64(i)
        } else if let Ok(f) = val.parse::<f64>() {
            FieldValue::F64(f)
        } else if val == "true" {
            FieldValue::Bool(true)
        } else if val == "false" {
            FieldValue::Bool(false)
        } else {
            FieldValue::Str(val)
        };
        fields.push((col, fv));
    }
    SourceRecord {
        fields,
        is_delete: ch.op == ChangeOp::Delete,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_connector_options_and_cdc_records() {
        let mut m = Mapping {
            name: "bad_file".into(),
            kind: MappingKind::File,
            columns: vec![],
            options: HashMap::new(),
        };
        assert!(validate_source_mapping(&m).is_err());
        m.options.insert("path".into(), "/tmp/test.jsonl".into());
        assert!(validate_source_mapping(&m).is_ok());

        let mut sock = Mapping {
            name: "sock".into(),
            kind: MappingKind::Socket,
            columns: vec![],
            options: HashMap::new(),
        };
        assert!(validate_source_mapping(&sock).is_err());
        sock.options.insert("host".into(), "127.0.0.1".into());
        sock.options.insert("port".into(), "9000".into());
        assert_eq!(resolve_socket_addr(&sock).unwrap(), "127.0.0.1:9000");

        let mut jdbc = Mapping {
            name: "pg_users".into(),
            kind: MappingKind::Jdbc,
            columns: vec![
                ("id".into(), ColType::Int),
                ("name".into(), ColType::Varchar),
            ],
            options: HashMap::new(),
        };
        assert!(validate_source_mapping(&jdbc).is_err());
        jdbc.options
            .insert("conn_str".into(), "host=127.0.0.1 dbname=test".into());
        assert_eq!(resolve_jdbc_query(&jdbc).unwrap(), "SELECT * FROM pg_users");

        let cdc_del = Change {
            op: ChangeOp::Delete,
            table: "public.users".into(),
            columns: vec![("id".into(), "7".into())],
        };
        let rec = cdc_change_to_record(cdc_del);
        assert!(rec.is_delete);
        assert!(rec
            .fields
            .iter()
            .any(|(k, v)| k == "__op" && *v == FieldValue::Str("delete".into())));
        assert!(rec
            .fields
            .iter()
            .any(|(k, v)| k == "id" && *v == FieldValue::I64(7)));
    }
}
