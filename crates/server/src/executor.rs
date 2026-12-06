use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

const MAX_TASKS_PER_EXECUTOR: usize = 4096;

/// A rudimentary IExecutorService implementation.
/// Real execution of Hazelcast Callables (like Java classes) requires
/// a runtime (JVM or WASM) or predefined IDS tasks. We simulate execution
/// by just keeping a bounded ring of submitted tasks and returning null responses.
pub struct ExecutorService {
    tasks: Mutex<HashMap<String, VecDeque<Vec<u8>>>>,
}

impl ExecutorService {
    pub fn new() -> Arc<ExecutorService> {
        Arc::new(ExecutorService {
            tasks: Mutex::new(HashMap::new()),
        })
    }

    fn record_task(&self, name: &str, callable: Vec<u8>) {
        let mut g = self.tasks.lock().unwrap();
        let q = g.entry(name.to_string()).or_default();
        if q.len() >= MAX_TASKS_PER_EXECUTOR {
            q.pop_front();
        }
        q.push_back(callable);
    }

    /// Submit a task to a specific partition owner (us).
    pub fn submit_to_partition(
        &self,
        name: &str,
        _uuid: (i64, i64),
        callable: Vec<u8>,
    ) -> Option<Vec<u8>> {
        self.record_task(name, callable);
        // For now, we don't have built-in task evaluation logic implemented, so return None.
        None
    }

    /// Submit a task to a specific member (us).
    pub fn submit_to_member(
        &self,
        name: &str,
        _uuid: (i64, i64),
        callable: Vec<u8>,
    ) -> Option<Vec<u8>> {
        self.record_task(name, callable);
        None
    }
}
