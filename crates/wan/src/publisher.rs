//! Capture sink: a `store::WalSink` that turns each local mutation into a
//! `WanRecord` pushed to the WAN thread over a per-thread SPSC fan-in ring.
//! A full ring drops the record and increments `dropped_records`; the hot path
//! never blocks on WAN.

use crate::record::{WanOp, WanRecord};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use store::WalSink;

#[derive(Clone)]
pub struct WanPublisher {
    tx: spsc::MpscProducer<WanRecord>,
    dropped: Arc<AtomicU64>,
}

impl WanPublisher {
    pub fn channel(per_producer_cap: usize) -> (WanPublisher, spsc::MpscConsumer<WanRecord>) {
        let (tx, rx) = spsc::mpsc_channel(per_producer_cap);
        (Self::new(tx), rx)
    }

    pub fn new(tx: spsc::MpscProducer<WanRecord>) -> WanPublisher {
        WanPublisher {
            tx,
            dropped: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn dropped_records(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    fn push(&self, rec: WanRecord) {
        if self.tx.push(rec).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl WalSink for WanPublisher {
    fn map_put(&self, stamp: u64, ttl_ms: u64, map: &str, key: &[u8], value: &[u8]) {
        self.push(WanRecord {
            op: WanOp::Put,
            stamp,
            ttl_ms,
            map: map.to_string(),
            key: key.to_vec(),
            value: value.to_vec(),
        });
    }

    fn map_remove(&self, stamp: u64, map: &str, key: &[u8]) {
        self.push(WanRecord {
            op: WanOp::Remove,
            stamp,
            ttl_ms: 0,
            map: map.to_string(),
            key: key.to_vec(),
            value: Vec::new(),
        });
    }

    fn aux_state(&self, stamp: u64, kind: u8, name: &str, state: &[u8]) {
        self.push(WanRecord {
            op: WanOp::Aux(kind),
            stamp,
            ttl_ms: 0,
            map: name.to_string(),
            key: Vec::new(),
            value: state.to_vec(),
        });
    }

    fn map_clear(&self, stamp: u64, map: &str) {
        self.push(WanRecord {
            op: WanOp::MapClear,
            stamp,
            ttl_ms: 0,
            map: map.to_string(),
            key: Vec::new(),
            value: Vec::new(),
        });
    }
}
