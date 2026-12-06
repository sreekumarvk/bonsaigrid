//! Streaming SQL jobs (`CREATE JOB ... AS SINK INTO <kafka> SELECT ... JOIN ...`).
//!
//! Each job runs on its own thread: poll the source Kafka topic, parse each JSON
//! record, look the join key up in the IMap (stream⋈table enrichment), apply the
//! WHERE filter, project the output columns, and produce the merged JSON row to
//! the sink Kafka topic. Single-node (the member that received CREATE JOB runs
//! it, against its local store).

use crate::kafka::{KafkaSink, KafkaSource};
use query::sql::Job;
use std::sync::{Arc, Mutex, OnceLock};
use store::Store;

/// The server's store, published at startup so spawned job threads can look up
/// the IMap they join against.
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

/// Track running job names so a duplicate CREATE JOB is a no-op.
fn running() -> &'static Mutex<std::collections::HashSet<String>> {
    static R: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

/// Spawn the job (no-op if a job of the same name already runs).
pub fn spawn(job: Job) {
    if !running().lock().unwrap().insert(job.name.clone()) {
        return;
    }
    let Some(store) = store() else {
        crate::logging::log_error!(
            "server::jobs",
            "job skipped: no store available",
            job = job.name
        );
        return;
    };
    std::thread::spawn(move || run(job, store));
}

fn run(job: Job, store: Arc<Store>) {
    let select = &job.select;
    let Some(join) = select.join.clone() else {
        crate::logging::log_error!("server::jobs", "job requires a JOIN", job = job.name);
        return;
    };
    let (Some(src), Some(sink_m), Some(right)) = (
        crate::catalog::get_mapping(&select.map),
        crate::catalog::get_mapping(&job.sink),
        crate::catalog::get_mapping(&join.right),
    ) else {
        crate::logging::log_error!(
            "server::jobs",
            "job missing source/sink/right mapping",
            job = job.name,
        );
        return;
    };
    let src_brokers = src
        .option("bootstrap.servers")
        .unwrap_or("127.0.0.1:9092")
        .to_string();
    let sink_brokers = sink_m
        .option("bootstrap.servers")
        .unwrap_or("127.0.0.1:9092")
        .to_string();
    let right_key = right
        .columns
        .first()
        .map(|(n, _)| n.clone())
        .unwrap_or_else(|| "__key".into());

    let mut source = match KafkaSource::new(&src_brokers, &select.map) {
        Ok(s) => s,
        Err(e) => {
            crate::logging::log_error!(
                "server::jobs",
                "failed to open Kafka source",
                job = job.name,
                source = select.map,
                err = %e,
            );
            return;
        }
    };
    let sink = match KafkaSink::new(&sink_brokers, &job.sink) {
        Ok(s) => s,
        Err(e) => {
            crate::logging::log_error!(
                "server::jobs",
                "failed to open Kafka sink",
                job = job.name,
                sink = job.sink,
                err = %e,
            );
            return;
        }
    };
    crate::logging::log_info!(
        "server::jobs",
        "job started",
        job = job.name,
        source = select.map,
        right = join.right,
        sink = job.sink,
    );

    loop {
        let records = match source.poll(500) {
            Ok(recs) => recs,
            Err(e) => {
                crate::logging::log_warn!(
                    "server::jobs",
                    "kafka poll error",
                    job = job.name,
                    err = %e,
                );
                std::thread::sleep(std::time::Duration::from_millis(500));
                continue;
            }
        };
        for rec in records {
            let json = String::from_utf8_lossy(&rec);
            let left = query::json::json_record_fields(&json);
            // Join key value from the streamed record.
            let Some(jkey) = left
                .iter()
                .find(|(c, _)| *c == join.left_col)
                .and_then(|(_, v)| query::sql::fmt_value(v))
            else {
                continue;
            };
            // Look it up in the IMap (the right side is keyed by the join column).
            let Some(rval) = store.get(&join.right, &query::json::string_data(&jkey)) else {
                continue; // no recommendation for this user
            };
            let right_fields =
                query::json::jsonflat_fields(&query::json::string_data(&jkey), &rval, &right_key);
            let mut combined = left.clone();
            combined.extend(right_fields);
            if let Some(row) = query::sql::project_row(select, &combined) {
                let out = query::json::json_object(&row);
                if let Err(e) = sink.send(out.into_bytes()) {
                    crate::logging::log_warn!(
                        "server::jobs",
                        "kafka sink send error",
                        job = job.name,
                        err = %e,
                    );
                }
            }
        }
    }
}
