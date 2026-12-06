//! Kafka/Redpanda connector for the streaming job (off the hot path), built on
//! `rskafka` (pure-Rust, understands modern v2 record batches). Single-partition
//! source/sink with synchronous facades over a per-connector current-thread Tokio
//! runtime.

use rskafka::client::partition::{Compression, OffsetAt, PartitionClient, UnknownTopicHandling};
use rskafka::client::ClientBuilder;
use rskafka::record::Record;
use std::collections::BTreeMap;
use tokio::runtime::Runtime;

fn runtime() -> Result<Runtime, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("tokio runtime: {e}"))
}

fn hosts(brokers: &str) -> Vec<String> {
    brokers
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

async fn partition(
    brokers: &str,
    topic: &str,
    partition_id: i32,
) -> Result<PartitionClient, String> {
    let host_list = hosts(brokers);
    if host_list.is_empty() {
        return Err("kafka brokers list is empty".into());
    }
    let client = ClientBuilder::new(host_list)
        .build()
        .await
        .map_err(|e| e.to_string())?;
    client
        .partition_client(topic.to_string(), partition_id, UnknownTopicHandling::Retry)
        .await
        .map_err(|e| e.to_string())
}

/// Tracks partition & offset state for a Kafka consumer (pure, testable without a broker).
#[derive(Clone, Debug, PartialEq, Eq)]
struct OffsetTracker {
    partition: i32,
    offset: i64,
    committed_offset: i64,
    high_watermark: i64,
}

impl OffsetTracker {
    fn new(partition: i32, start_offset: i64) -> Self {
        let start = start_offset.max(0);
        Self {
            partition,
            offset: start,
            committed_offset: start,
            high_watermark: start,
        }
    }

    fn advance(&mut self, next_offset: i64, high_watermark: i64) {
        if next_offset > self.offset {
            self.offset = next_offset;
        }
        if high_watermark > self.high_watermark {
            self.high_watermark = high_watermark;
        }
    }

    fn commit(&mut self) -> i64 {
        self.committed_offset = self.offset;
        self.committed_offset
    }

    fn commit_offset(&mut self, offset: i64) -> Result<i64, String> {
        if offset < 0 {
            return Err(format!("invalid negative kafka commit offset: {offset}"));
        }
        self.committed_offset = offset;
        Ok(self.committed_offset)
    }

    fn seek(&mut self, offset: i64) -> Result<(), String> {
        if offset < 0 {
            return Err(format!("invalid negative kafka seek offset: {offset}"));
        }
        self.offset = offset;
        Ok(())
    }
}

/// Reads `topic` sequentially on a configured partition, tracking fetch and committed offsets.
pub struct KafkaSource {
    rt: Runtime,
    pc: PartitionClient,
    tracker: OffsetTracker,
}

impl KafkaSource {
    pub fn new(brokers: &str, topic: &str) -> Result<KafkaSource, String> {
        Self::with_partition(brokers, topic, 0)
    }

    pub fn with_partition(
        brokers: &str,
        topic: &str,
        partition_id: i32,
    ) -> Result<KafkaSource, String> {
        if partition_id < 0 {
            return Err(format!("invalid negative partition id: {partition_id}"));
        }
        let rt = runtime()?;
        let pc = rt.block_on(partition(brokers, topic, partition_id))?;
        let earliest = rt
            .block_on(pc.get_offset(OffsetAt::Earliest))
            .map_err(|e| format!("kafka earliest offset partition {partition_id}: {e}"))?;
        Ok(KafkaSource {
            rt,
            pc,
            tracker: OffsetTracker::new(partition_id, earliest),
        })
    }

    pub fn with_offset(
        brokers: &str,
        topic: &str,
        partition_id: i32,
        start_offset: i64,
    ) -> Result<KafkaSource, String> {
        if partition_id < 0 {
            return Err(format!("invalid negative partition id: {partition_id}"));
        }
        if start_offset < 0 {
            return Err(format!("invalid negative start offset: {start_offset}"));
        }
        let rt = runtime()?;
        let pc = rt.block_on(partition(brokers, topic, partition_id))?;
        Ok(KafkaSource {
            rt,
            pc,
            tracker: OffsetTracker::new(partition_id, start_offset),
        })
    }

    pub fn partition(&self) -> i32 {
        self.tracker.partition
    }

    pub fn offset(&self) -> i64 {
        self.tracker.offset
    }

    pub fn committed_offset(&self) -> i64 {
        self.tracker.committed_offset
    }

    pub fn high_watermark(&self) -> i64 {
        self.tracker.high_watermark
    }

    /// Commit the current consumed offset as processed.
    pub fn commit(&mut self) -> i64 {
        self.tracker.commit()
    }

    /// Explicitly commit a specific processed offset.
    pub fn commit_offset(&mut self, offset: i64) -> Result<i64, String> {
        self.tracker.commit_offset(offset)
    }

    /// Seek the next fetch offset.
    pub fn seek(&mut self, offset: i64) -> Result<(), String> {
        self.tracker.seek(offset)
    }

    /// Fetch the next batch of record values (advances the fetch offset on success).
    /// Waits up to `max_wait_ms` for data; returns `Err` on broker/protocol errors.
    pub fn poll(&mut self, max_wait_ms: i32) -> Result<Vec<Vec<u8>>, String> {
        let off = self.tracker.offset;
        let wait = max_wait_ms.max(0);
        let (recs, high_watermark) = self
            .rt
            .block_on(self.pc.fetch_records(off, 1..1_000_000, wait))
            .map_err(|e| {
                format!(
                    "kafka poll partition {} at offset {}: {e}",
                    self.tracker.partition, off
                )
            })?;
        let mut next_off = self.tracker.offset;
        let mut out = Vec::with_capacity(recs.len());
        for r in recs {
            if let Some(nxt) = r.offset.checked_add(1) {
                if nxt > next_off {
                    next_off = nxt;
                }
            }
            out.push(r.record.value.unwrap_or_default());
        }
        self.tracker.advance(next_off, high_watermark);
        Ok(out)
    }
}

/// Produces to `topic` on a configured partition (default 0).
pub struct KafkaSink {
    rt: Runtime,
    pc: PartitionClient,
    partition: i32,
}

impl KafkaSink {
    pub fn new(brokers: &str, topic: &str) -> Result<KafkaSink, String> {
        Self::with_partition(brokers, topic, 0)
    }

    pub fn with_partition(
        brokers: &str,
        topic: &str,
        partition_id: i32,
    ) -> Result<KafkaSink, String> {
        if partition_id < 0 {
            return Err(format!("invalid negative partition id: {partition_id}"));
        }
        let rt = runtime()?;
        let pc = rt.block_on(partition(brokers, topic, partition_id))?;
        Ok(KafkaSink {
            rt,
            pc,
            partition: partition_id,
        })
    }

    pub fn partition(&self) -> i32 {
        self.partition
    }

    pub fn send(&self, value: Vec<u8>) -> Result<(), String> {
        self.send_record(None, value)
    }

    pub fn send_record(&self, key: Option<Vec<u8>>, value: Vec<u8>) -> Result<(), String> {
        let record = Record {
            key,
            value: Some(value),
            headers: BTreeMap::new(),
            timestamp: chrono::Utc::now(),
        };
        self.rt
            .block_on(self.pc.produce(vec![record], Compression::NoCompression))
            .map(|_| ())
            .map_err(|e| format!("kafka produce partition {}: {e}", self.partition))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_list_parsing_and_validation() {
        assert_eq!(
            hosts(" 127.0.0.1:9092 , , 10.0.0.2:9092 "),
            vec!["127.0.0.1:9092".to_string(), "10.0.0.2:9092".to_string()]
        );
        assert!(hosts(" , ").is_empty());
        assert!(KafkaSource::with_partition("127.0.0.1:9092", "t", -1).is_err());
        assert!(KafkaSource::with_offset("127.0.0.1:9092", "t", 0, -5).is_err());
        assert!(KafkaSink::with_partition("127.0.0.1:9092", "t", -1).is_err());
    }

    #[test]
    fn offset_tracker_advances_commits_and_seeks() {
        let mut t = OffsetTracker::new(2, 10);
        assert_eq!(t.partition, 2);
        assert_eq!(t.offset, 10);
        assert_eq!(t.committed_offset, 10);

        t.advance(15, 20);
        assert_eq!(t.offset, 15);
        assert_eq!(t.high_watermark, 20);
        assert_eq!(t.committed_offset, 10);

        assert_eq!(t.commit(), 15);
        assert_eq!(t.committed_offset, 15);

        assert!(t.commit_offset(-1).is_err());
        assert!(t.seek(-1).is_err());
        t.seek(12).unwrap();
        assert_eq!(t.offset, 12);
    }
}
