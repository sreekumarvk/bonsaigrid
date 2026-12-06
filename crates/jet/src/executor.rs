use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use crate::connectors::{FileSource, SocketSink, SocketSource};
use crate::dag::{Dag, DagItem, ProcessorMeta};
use crate::join::JoinProcessor;
use crate::processor::{FilterProcessor, Item, MapProcessor, Processor};
use crate::window::WindowProcessor;

const MAX_COLLECTED_OUTPUTS: usize = 100_000;

pub const JOB_NOT_RUNNING: i32 = 0;
pub const JOB_RUNNING: i32 = 1;
pub const JOB_COMPLETED: i32 = 2;
pub const JOB_FAILED: i32 = 3;

pub struct Tasklet {
    pub processor: Box<dyn Processor + Send + Sync>,
    pub inbox: VecDeque<Item>,
    pub outbox: VecDeque<Item>,
}

pub struct Job {
    pub id: i64,
    pub status: i32, // 0 = NOT_RUNNING, 1 = RUNNING, 2 = COMPLETED, 3 = FAILED
    outputs: Vec<Vec<u8>>,
    error: Option<String>,
}

pub struct JetService {
    jobs: Arc<(Mutex<HashMap<i64, Job>>, Condvar)>,
    next_id: AtomicI64,
}

struct SourceItemsProcessor {
    items: VecDeque<DagItem>,
    done: bool,
}

impl Processor for SourceItemsProcessor {
    fn process(&mut self, _inbox: &mut VecDeque<Item>, outbox: &mut VecDeque<Item>) -> bool {
        if self.done {
            return false;
        }
        while let Some(item) = self.items.pop_front() {
            match item {
                DagItem::Data(b) => outbox.push_back(Item::Data(b)),
                DagItem::Watermark(w) => outbox.push_back(Item::Watermark(w)),
            }
        }
        outbox.push_back(Item::Done);
        self.done = true;
        true
    }
}

struct CollectSinkProcessor;

impl Processor for CollectSinkProcessor {
    fn process(&mut self, inbox: &mut VecDeque<Item>, outbox: &mut VecDeque<Item>) -> bool {
        let mut progressed = false;
        while let Some(item) = inbox.pop_front() {
            progressed = true;
            match item {
                Item::Data(b) => outbox.push_back(Item::Data(b)),
                Item::Done => outbox.push_back(Item::Done),
                Item::Watermark(_) => {}
            }
        }
        progressed
    }
}

struct ParallelStatelessProcessor {
    workers: Vec<Box<dyn Processor + Send + Sync>>,
    next: usize,
}

impl Processor for ParallelStatelessProcessor {
    fn process(&mut self, inbox: &mut VecDeque<Item>, outbox: &mut VecDeque<Item>) -> bool {
        let mut progressed = false;
        let mut worker_inboxes: Vec<VecDeque<Item>> = vec![VecDeque::new(); self.workers.len()];
        while let Some(item) = inbox.pop_front() {
            progressed = true;
            match item {
                Item::Data(_) => {
                    let idx = self.next % self.workers.len();
                    self.next = self.next.wrapping_add(1);
                    worker_inboxes[idx].push_back(item);
                }
                Item::Watermark(w) => {
                    for q in &mut worker_inboxes {
                        q.push_back(Item::Watermark(w));
                    }
                }
                Item::Done => {
                    for q in &mut worker_inboxes {
                        q.push_back(Item::Done);
                    }
                }
            }
        }
        let n = self.workers.len();
        let mut dones = 0usize;
        for (i, w) in self.workers.iter_mut().enumerate() {
            let mut w_out = VecDeque::new();
            if w.process(&mut worker_inboxes[i], &mut w_out) {
                progressed = true;
            }
            while let Some(out) = w_out.pop_front() {
                match out {
                    Item::Done => dones += 1,
                    other => outbox.push_back(other),
                }
            }
        }
        if dones == n {
            outbox.push_back(Item::Done);
        }
        progressed
    }
}

enum ExecNode {
    File(FileSource),
    SockSrc(SocketSource),
    SockSink(SocketSink),
    Other(Box<dyn Processor + Send + Sync>),
}

impl ExecNode {
    fn step(
        &mut self,
        inbox: &mut VecDeque<Item>,
        outbox: &mut VecDeque<Item>,
    ) -> Result<bool, String> {
        match self {
            ExecNode::File(f) => {
                if let Some(err) = f.take_error() {
                    return Err(format!("file source error: {err}"));
                }
                Ok(f.process(inbox, outbox))
            }
            ExecNode::SockSrc(s) => {
                let p = s.process(inbox, outbox);
                if let Some(err) = s.take_error() {
                    return Err(format!("socket source error: {err}"));
                }
                Ok(p)
            }
            ExecNode::SockSink(s) => s
                .try_process(inbox, outbox)
                .map_err(|e| format!("socket sink error: {e}")),
            ExecNode::Other(p) => Ok(p.process(inbox, outbox)),
        }
    }

    fn is_async_source(&self) -> bool {
        matches!(self, ExecNode::SockSrc(_))
    }
}

fn build_node(meta: ProcessorMeta, parallelism: i32) -> Result<ExecNode, String> {
    let par = parallelism.clamp(1, 16) as usize;
    match meta {
        ProcessorMeta::SourceItems(items) => Ok(ExecNode::Other(Box::new(SourceItemsProcessor {
            items: items.into(),
            done: false,
        }))),
        ProcessorMeta::FileSource { path } => {
            let src = FileSource::try_open(Path::new(&path))
                .map_err(|e| format!("failed to open `{path}`: {e}"))?;
            Ok(ExecNode::File(src))
        }
        ProcessorMeta::SocketSource { addr } => {
            let src = SocketSource::connect(&addr)
                .map_err(|e| format!("failed to connect socket source `{addr}`: {e}"))?;
            Ok(ExecNode::SockSrc(src))
        }
        ProcessorMeta::Map => {
            if par == 1 {
                Ok(ExecNode::Other(Box::new(MapProcessor {})))
            } else {
                let workers: Vec<Box<dyn Processor + Send + Sync>> = (0..par)
                    .map(|_| Box::new(MapProcessor {}) as Box<dyn Processor + Send + Sync>)
                    .collect();
                Ok(ExecNode::Other(Box::new(ParallelStatelessProcessor {
                    workers,
                    next: 0,
                })))
            }
        }
        ProcessorMeta::Filter => {
            if par == 1 {
                Ok(ExecNode::Other(Box::new(FilterProcessor {})))
            } else {
                let workers: Vec<Box<dyn Processor + Send + Sync>> = (0..par)
                    .map(|_| Box::new(FilterProcessor {}) as Box<dyn Processor + Send + Sync>)
                    .collect();
                Ok(ExecNode::Other(Box::new(ParallelStatelessProcessor {
                    workers,
                    next: 0,
                })))
            }
        }
        ProcessorMeta::Window { kind, agg } => {
            Ok(ExecNode::Other(Box::new(WindowProcessor::new(kind, agg))))
        }
        ProcessorMeta::Join { retention } => {
            Ok(ExecNode::Other(Box::new(JoinProcessor::new(retention))))
        }
        ProcessorMeta::SocketSink { addr } => {
            let sink = SocketSink::connect(&addr)
                .map_err(|e| format!("failed to connect socket sink `{addr}`: {e}"))?;
            Ok(ExecNode::SockSink(sink))
        }
        ProcessorMeta::CollectSink => Ok(ExecNode::Other(Box::new(CollectSinkProcessor))),
    }
}

struct BuiltDag {
    order: Vec<usize>,
    nodes: Vec<ExecNode>,
    inboxes: Vec<VecDeque<Item>>,
    outboxes: Vec<VecDeque<Item>>,
    edges_from: Vec<Vec<(usize, usize)>>, // (dest_vertex_idx, edge_idx)
    in_degree: Vec<usize>,
}

fn prepare_dag(dag: &Dag) -> Result<BuiltDag, String> {
    let order = dag.topological_order()?;
    let n = dag.vertices.len();
    let mut name_to_idx = HashMap::with_capacity(n);
    let mut nodes = Vec::with_capacity(n);
    for (i, v) in dag.vertices.iter().enumerate() {
        name_to_idx.insert(v.name.as_str(), i);
        let meta = ProcessorMeta::decode(&v.processor_meta)?;
        nodes.push(build_node(meta, v.local_parallelism)?);
    }

    let mut edges_with_idx: Vec<(usize, usize, i32, i32, usize)> = dag
        .edges
        .iter()
        .enumerate()
        .map(|(ei, e)| {
            let src = name_to_idx[e.source_vertex.as_str()];
            let dst = name_to_idx[e.dest_vertex.as_str()];
            (src, dst, e.priority, e.source_ordinal, ei)
        })
        .collect();
    edges_with_idx.sort_by_key(|&(_, _, prio, ord, ei)| (prio, ord, ei));

    let mut edges_from = vec![Vec::new(); n];
    let mut in_degree = vec![0usize; n];
    for (src, dst, _, _, ei) in edges_with_idx {
        edges_from[src].push((dst, ei));
        in_degree[dst] += 1;
    }

    Ok(BuiltDag {
        order,
        nodes,
        inboxes: vec![VecDeque::new(); n],
        outboxes: vec![VecDeque::new(); n],
        edges_from,
        in_degree,
    })
}

fn execute_built_dag(mut built: BuiltDag) -> Result<Vec<Vec<u8>>, String> {
    let n = built.nodes.len();
    let has_async_source = built.nodes.iter().any(ExecNode::is_async_source);
    let mut done_received = vec![0usize; n];
    let mut vertex_finished = vec![false; n];
    let mut edge_watermarks = vec![i64::MIN; built.edges_from.iter().map(Vec::len).sum::<usize>()];
    let mut last_forwarded_wm = vec![i64::MIN; n];
    let mut incoming_edges: Vec<Vec<usize>> = vec![Vec::new(); n];
    for outgoing in &built.edges_from {
        for &(dst, ei) in outgoing {
            incoming_edges[dst].push(ei);
        }
    }
    let mut outputs = Vec::new();

    loop {
        let mut any_progress = false;

        for &u in &built.order {
            if built.nodes[u].step(&mut built.inboxes[u], &mut built.outboxes[u])? {
                any_progress = true;
            }

            if built.edges_from[u].is_empty() {
                while let Some(item) = built.outboxes[u].pop_front() {
                    any_progress = true;
                    match item {
                        Item::Data(b) => {
                            if outputs.len() >= MAX_COLLECTED_OUTPUTS {
                                return Err("DAG output exceeded maximum limit".into());
                            }
                            outputs.push(b);
                        }
                        Item::Done => {
                            vertex_finished[u] = true;
                        }
                        Item::Watermark(_) => {}
                    }
                }
            } else {
                while let Some(item) = built.outboxes[u].pop_front() {
                    any_progress = true;
                    match item {
                        Item::Done => {
                            vertex_finished[u] = true;
                            for &(dst, _) in &built.edges_from[u] {
                                done_received[dst] += 1;
                                if done_received[dst] >= built.in_degree[dst] {
                                    built.inboxes[dst].push_back(Item::Done);
                                }
                            }
                        }
                        Item::Watermark(w) => {
                            for &(dst, ei) in &built.edges_from[u] {
                                if ei < edge_watermarks.len() {
                                    edge_watermarks[ei] = edge_watermarks[ei].max(w);
                                }
                                let min_wm = incoming_edges[dst]
                                    .iter()
                                    .map(|&idx| edge_watermarks[idx])
                                    .min()
                                    .unwrap_or(w);
                                if min_wm > last_forwarded_wm[dst] {
                                    last_forwarded_wm[dst] = min_wm;
                                    built.inboxes[dst].push_back(Item::Watermark(min_wm));
                                }
                            }
                        }
                        Item::Data(_) => {
                            let targets = &built.edges_from[u];
                            for (pos, &(dst, _)) in targets.iter().enumerate() {
                                if pos + 1 == targets.len() {
                                    built.inboxes[dst].push_back(item);
                                    break;
                                } else {
                                    built.inboxes[dst].push_back(item.clone());
                                }
                            }
                        }
                    }
                }
            }
        }

        let all_empty = built.inboxes.iter().all(VecDeque::is_empty)
            && built.outboxes.iter().all(VecDeque::is_empty);
        let all_finished = vertex_finished.iter().all(|&done| done);
        if all_empty && all_finished {
            break;
        }
        if !any_progress {
            if has_async_source {
                thread::sleep(std::time::Duration::from_millis(1));
            } else {
                return Err("DAG stalled before all vertices completed".into());
            }
        }
    }

    Ok(outputs)
}

impl JetService {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            jobs: Arc::new((Mutex::new(HashMap::new()), Condvar::new())),
            next_id: AtomicI64::new(1),
        })
    }

    /// Decode and execute a serialized [`Dag`] pipeline asynchronously.
    /// Malformed or invalid DAG payloads mark the job as [`JOB_FAILED`].
    pub fn submit(&self, dag_bytes: Vec<u8>) -> i64 {
        match Dag::decode(&dag_bytes) {
            Ok(dag) => match self.submit_dag(dag) {
                Ok(id) => id,
                Err(err) => self.record_failed(err),
            },
            Err(err) => self.record_failed(err),
        }
    }

    /// Validate and execute a [`Dag`] pipeline asynchronously.
    pub fn submit_dag(&self, dag: Dag) -> Result<i64, String> {
        let built = prepare_dag(&dag)?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let job = Job {
            id,
            status: JOB_RUNNING,
            outputs: Vec::new(),
            error: None,
        };
        {
            let (lock, _) = &*self.jobs;
            lock.lock().unwrap().insert(id, job);
        }

        let jobs_arc = self.jobs.clone();
        thread::spawn(move || {
            let result = execute_built_dag(built);
            let (lock, cvar) = &*jobs_arc;
            let mut guard = lock.lock().unwrap();
            if let Some(job) = guard.get_mut(&id) {
                match result {
                    Ok(outputs) => {
                        job.outputs = outputs;
                        job.status = JOB_COMPLETED;
                    }
                    Err(err) => {
                        job.error = Some(err);
                        job.status = JOB_FAILED;
                    }
                }
            }
            cvar.notify_all();
        });

        Ok(id)
    }

    fn record_failed(&self, err: String) -> i64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (lock, cvar) = &*self.jobs;
        lock.lock().unwrap().insert(
            id,
            Job {
                id,
                status: JOB_FAILED,
                outputs: Vec::new(),
                error: Some(err),
            },
        );
        cvar.notify_all();
        id
    }

    pub fn get_status(&self, job_id: i64) -> i32 {
        let (lock, _) = &*self.jobs;
        lock.lock()
            .unwrap()
            .get(&job_id)
            .map(|job| job.status)
            .unwrap_or(JOB_NOT_RUNNING)
    }

    /// Wait for `job_id` to reach a terminal state (`COMPLETED` or `FAILED`).
    pub fn join(&self, job_id: i64) -> Option<i32> {
        let (lock, cvar) = &*self.jobs;
        let mut guard = lock.lock().unwrap();
        loop {
            match guard.get(&job_id) {
                None => return None,
                Some(job) if job.status != JOB_RUNNING => return Some(job.status),
                Some(_) => {
                    guard = cvar.wait(guard).unwrap();
                }
            }
        }
    }

    pub fn job_outputs(&self, job_id: i64) -> Option<Vec<Vec<u8>>> {
        let (lock, _) = &*self.jobs;
        lock.lock()
            .unwrap()
            .get(&job_id)
            .map(|job| job.outputs.clone())
    }

    pub fn job_error(&self, job_id: i64) -> Option<String> {
        let (lock, _) = &*self.jobs;
        lock.lock()
            .unwrap()
            .get(&job_id)
            .and_then(|job| job.error.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::{Edge, Vertex};
    use crate::join::{decode_joined, encode_input, LEFT, RIGHT};
    use crate::window::{decode_result, encode_event, Agg, WindowKind};

    fn edge(src: &str, dst: &str) -> Edge {
        Edge {
            source_vertex: src.into(),
            source_ordinal: 0,
            dest_vertex: dst.into(),
            dest_ordinal: 0,
            priority: 0,
            is_buffered: false,
        }
    }

    #[test]
    fn executes_real_dag_map_filter_pipeline() {
        let svc = JetService::new();
        let mut dag = Dag::new();
        dag.vertices = vec![
            Vertex {
                name: "src".into(),
                processor_meta: ProcessorMeta::SourceItems(vec![
                    DagItem::Data(b"hello".to_vec()),
                    DagItem::Data(b"world".to_vec()),
                ])
                .encode(),
                local_parallelism: 1,
            },
            Vertex {
                name: "map".into(),
                processor_meta: ProcessorMeta::Map.encode(),
                local_parallelism: 2,
            },
            Vertex {
                name: "flt".into(),
                processor_meta: ProcessorMeta::Filter.encode(),
                local_parallelism: 1,
            },
            Vertex {
                name: "sink".into(),
                processor_meta: ProcessorMeta::CollectSink.encode(),
                local_parallelism: 1,
            },
        ];
        dag.edges = vec![edge("src", "map"), edge("map", "flt"), edge("flt", "sink")];

        let encoded = dag.encode();
        let id = svc.submit(encoded);
        assert_eq!(svc.join(id), Some(JOB_COMPLETED));
        let outputs = svc.job_outputs(id).unwrap();
        assert_eq!(outputs, vec![b"hello\0".to_vec(), b"world\0".to_vec()]);
    }

    #[test]
    fn executes_fan_in_join_and_window_dag() {
        let svc = JetService::new();

        // Diamond fan-in join DAG
        let mut join_dag = Dag::new();
        join_dag.vertices = vec![
            Vertex {
                name: "left".into(),
                processor_meta: ProcessorMeta::SourceItems(vec![DagItem::Data(encode_input(
                    LEFT, 1, b"k", b"L",
                ))])
                .encode(),
                local_parallelism: 1,
            },
            Vertex {
                name: "right".into(),
                processor_meta: ProcessorMeta::SourceItems(vec![DagItem::Data(encode_input(
                    RIGHT, 2, b"k", b"R",
                ))])
                .encode(),
                local_parallelism: 1,
            },
            Vertex {
                name: "join".into(),
                processor_meta: ProcessorMeta::Join { retention: 100 }.encode(),
                local_parallelism: 1,
            },
            Vertex {
                name: "sink".into(),
                processor_meta: ProcessorMeta::CollectSink.encode(),
                local_parallelism: 1,
            },
        ];
        join_dag.edges = vec![
            edge("left", "join"),
            edge("right", "join"),
            edge("join", "sink"),
        ];
        let jid = svc.submit(join_dag.encode());
        assert_eq!(svc.join(jid), Some(JOB_COMPLETED));
        let jout = svc.job_outputs(jid).unwrap();
        assert_eq!(jout.len(), 1);
        assert_eq!(
            decode_joined(&jout[0]).unwrap(),
            (b"k".to_vec(), b"L".to_vec(), b"R".to_vec())
        );

        // Window DAG
        let mut win_dag = Dag::new();
        win_dag.vertices = vec![
            Vertex {
                name: "src".into(),
                processor_meta: ProcessorMeta::SourceItems(vec![
                    DagItem::Data(encode_event(1, 5, b"k")),
                    DagItem::Data(encode_event(4, 7, b"k")),
                    DagItem::Watermark(10),
                ])
                .encode(),
                local_parallelism: 1,
            },
            Vertex {
                name: "win".into(),
                processor_meta: ProcessorMeta::Window {
                    kind: WindowKind::Tumbling { size: 10 },
                    agg: Agg::Sum,
                }
                .encode(),
                local_parallelism: 1,
            },
            Vertex {
                name: "sink".into(),
                processor_meta: ProcessorMeta::CollectSink.encode(),
                local_parallelism: 1,
            },
        ];
        win_dag.edges = vec![edge("src", "win"), edge("win", "sink")];
        let wid = svc.submit(win_dag.encode());
        assert_eq!(svc.join(wid), Some(JOB_COMPLETED));
        let wout = svc.job_outputs(wid).unwrap();
        assert_eq!(wout.len(), 1);
        assert_eq!(decode_result(&wout[0]).unwrap(), (0, 10, 12, b"k".to_vec()));
    }

    #[test]
    fn rejects_cycles_and_malformed_dags() {
        let svc = JetService::new();

        // Malformed / OOM DAG payload fails cleanly
        let bad_id = svc.submit(b"not-a-dag".to_vec());
        assert_eq!(svc.get_status(bad_id), JOB_FAILED);
        assert!(svc.job_error(bad_id).is_some());

        let mut oom_dag = b"BJDG\x01".to_vec();
        oom_dag.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(Dag::decode(&oom_dag).is_err());

        // Cyclic DAG rejected
        let mut cyclic = Dag::new();
        cyclic.vertices = vec![
            Vertex {
                name: "a".into(),
                processor_meta: ProcessorMeta::Map.encode(),
                local_parallelism: 1,
            },
            Vertex {
                name: "b".into(),
                processor_meta: ProcessorMeta::Filter.encode(),
                local_parallelism: 1,
            },
        ];
        cyclic.edges = vec![edge("a", "b"), edge("b", "a")];
        assert!(cyclic.topological_order().is_err());
        assert!(svc.submit_dag(cyclic).is_err());
    }
}
