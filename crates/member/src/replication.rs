//! Synchronous-backup bookkeeping on the member thread.
//!
//! `Pending` tracks, per `op_id`, which specific backup member indices must ack
//! before the primary may deliver the deferred client response. Duplicate acks
//! from a single backup cannot satisfy another backup's slot. When all expected
//! backups ack, the response bytes + client connection id are handed back for
//! delivery; on timeout, a Hazelcast `TimeoutException` error payload matching
//! the request's `correlation_id` is emitted instead of a false success ACK.
//!
//! `apply` is the backup side: it writes an inbound `BackupPut`/`BackupRemove`
//! into the local store using HLC merge (`Store::apply_backup`), without
//! re-emitting to WAN or MapStores.

use crate::wire::Msg;
use std::collections::HashMap;
use store::Store;

const UNFRAGMENTED: u16 = 0xC000;
const IS_FINAL: u16 = 0x2000;
const BEGIN_DS: u16 = 0x1000;
const END_DS: u16 = 0x0800;
const HZ_ERR_TIMEOUT: i32 = 59;

struct PendingOp {
    awaiting: Vec<usize>,
    conn_id: u64,
    response: Vec<u8>,
    /// Poll ticks elapsed since registration; used for the ack-timeout sweep.
    age: u32,
}

#[derive(Default)]
pub struct Pending {
    ops: HashMap<u64, PendingOp>,
}

impl Pending {
    pub fn new() -> Pending {
        Pending::default()
    }

    /// Register a write awaiting acks from each unique backup member in
    /// `backups`. If `backups` is empty, the response is returned immediately
    /// for delivery and nothing is stored.
    pub fn register(
        &mut self,
        op_id: u64,
        backups: &[usize],
        conn_id: u64,
        response: Vec<u8>,
    ) -> Option<(u64, Vec<u8>)> {
        let mut awaiting = Vec::with_capacity(backups.len());
        for &b in backups {
            if !awaiting.contains(&b) {
                awaiting.push(b);
            }
        }
        if awaiting.is_empty() {
            return Some((conn_id, response));
        }
        self.ops.insert(
            op_id,
            PendingOp {
                awaiting,
                conn_id,
                response,
                age: 0,
            },
        );
        None
    }

    /// Record a backup ack for `op_id` from member `from`. Duplicate acks from
    /// the same backup (or acks from non-target members) are ignored. When the
    /// last expected backup acks, the op is removed and its `(conn_id, response)`
    /// returned for delivery.
    pub fn ack(&mut self, op_id: u64, from: usize) -> Option<(u64, Vec<u8>)> {
        let done = match self.ops.get_mut(&op_id) {
            Some(op) => {
                if let Some(pos) = op.awaiting.iter().position(|&b| b == from) {
                    op.awaiting.swap_remove(pos);
                }
                op.awaiting.is_empty()
            }
            None => return None,
        };
        if done {
            let op = self.ops.remove(&op_id).unwrap();
            Some((op.conn_id, op.response))
        } else {
            None
        }
    }

    /// Advance the age of every pending op by one poll tick and expire any that
    /// have reached `max_age` ticks, returning `(op_id, conn_id, timeout_error)`.
    /// Never force-delivers the buffered success response on timeout.
    pub fn sweep_expired_with_ids(&mut self, max_age: u32) -> Vec<(u64, u64, Vec<u8>)> {
        let mut expired = Vec::new();
        for op in self.ops.values_mut() {
            op.age = op.age.saturating_add(1);
        }
        let ids: Vec<u64> = self
            .ops
            .iter()
            .filter(|(_, op)| op.age >= max_age)
            .map(|(&id, _)| id)
            .collect();
        for id in ids {
            let op = self.ops.remove(&id).unwrap();
            let corr = extract_correlation_id(&op.response);
            let err_payload = timeout_error_response(corr);
            expired.push((id, op.conn_id, err_payload));
        }
        expired
    }

    /// Advance the age of every pending op by one poll tick and expire any that
    /// have reached `max_age` ticks, returning `(conn_id, timeout_error)`.
    pub fn sweep_expired(&mut self, max_age: u32) -> Vec<(u64, Vec<u8>)> {
        self.sweep_expired_with_ids(max_age)
            .into_iter()
            .map(|(_, conn_id, payload)| (conn_id, payload))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
}

/// Extract the Hazelcast client-protocol `correlation_id` from an encoded
/// response message (initial frame: `[len:4][flags:2][type:4][corr:8]`).
pub fn extract_correlation_id(response: &[u8]) -> i64 {
    if response.len() >= 18 {
        i64::from_le_bytes(response[10..18].try_into().unwrap())
    } else {
        0
    }
}

fn push_hz_frame(out: &mut Vec<u8>, flags: u16, content: &[u8]) {
    let len = (6 + content.len()) as i32;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&flags.to_le_bytes());
    out.extend_from_slice(content);
}

/// Build a Hazelcast client-protocol `TimeoutException` error message matching
/// `correlation_id`.
pub fn timeout_error_response(correlation_id: i64) -> Vec<u8> {
    let mut hdr = [0u8; 13];
    // type = 0 (exception) at 0..4, correlation_id at 4..12, backupAcks = 0 at 12.
    hdr[4..12].copy_from_slice(&correlation_id.to_le_bytes());
    let code = HZ_ERR_TIMEOUT.to_le_bytes();
    let mut out = Vec::with_capacity(160);
    push_hz_frame(&mut out, UNFRAGMENTED, &hdr);
    push_hz_frame(&mut out, BEGIN_DS, &[]);
    push_hz_frame(&mut out, BEGIN_DS, &[]);
    push_hz_frame(&mut out, 0, &code);
    push_hz_frame(&mut out, 0, b"java.util.concurrent.TimeoutException");
    push_hz_frame(&mut out, 0, b"Backup replication acknowledgement timed out");
    push_hz_frame(&mut out, BEGIN_DS, &[]);
    push_hz_frame(&mut out, END_DS, &[]);
    push_hz_frame(&mut out, END_DS, &[]);
    push_hz_frame(&mut out, END_DS | IS_FINAL, &[]);
    out
}

/// Apply an inbound backup mutation to the local store (backup side) with HLC
/// stamp enforcement and without WAN/MapStore re-emission.
pub fn apply(store: &Store, msg: &Msg) {
    match msg {
        Msg::BackupPut {
            name,
            key,
            value,
            ttl_ms,
            stamp,
            ..
        } => {
            store.apply_backup(true, name, key, value, *ttl_ms, *stamp);
        }
        Msg::BackupRemove {
            name, key, stamp, ..
        } => {
            store.apply_backup(false, name, key, &[], 0, *stamp);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fake_success_response(corr: i64) -> Vec<u8> {
        let mut hdr = [0u8; 13];
        hdr[0..4].copy_from_slice(&65793i32.to_le_bytes());
        hdr[4..12].copy_from_slice(&corr.to_le_bytes());
        let mut out = Vec::new();
        push_hz_frame(&mut out, UNFRAGMENTED | IS_FINAL, &hdr);
        out
    }

    #[test]
    fn acks_require_distinct_backup_identities() {
        let mut p = Pending::new();
        assert!(p.register(1, &[1, 2], 42, vec![9]).is_none()); // needs backups 1 and 2
                                                                // Duplicate acks from backup 1 must NOT satisfy backup 2's slot.
        assert!(p.ack(1, 1).is_none());
        assert!(p.ack(1, 1).is_none());
        assert!(p.ack(1, 99).is_none()); // unexpected backup ignored
        assert_eq!(p.len(), 1);
        // Once backup 2 acks, the op completes.
        assert_eq!(p.ack(1, 2), Some((42, vec![9])));
        assert!(p.ack(1, 2).is_none()); // already delivered
        assert!(p.is_empty());
        // 0 backups -> immediate delivery, nothing stored
        assert_eq!(p.register(2, &[], 7, vec![1]), Some((7, vec![1])));
        assert!(p.is_empty());
    }

    #[test]
    fn sweep_returns_timeout_exception_matching_correlation_id() {
        let mut p = Pending::new();
        let ok_resp = fake_success_response(0x1122_3344_5566_7788);
        p.register(5, &[1], 99, ok_resp.clone());
        assert!(p.sweep_expired(3).is_empty()); // age 1
        assert!(p.sweep_expired(3).is_empty()); // age 2
        let expired = p.sweep_expired(3); // age 3 -> expire with TimeoutException
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].0, 99);
        assert_ne!(expired[0].1, ok_resp, "must not deliver success response");
        // msg_type at 6..10 must be 0 (Hazelcast exception), correlation at 10..18.
        assert_eq!(
            i32::from_le_bytes(expired[0].1[6..10].try_into().unwrap()),
            0
        );
        assert_eq!(extract_correlation_id(&expired[0].1), 0x1122_3344_5566_7788);
        assert!(expired[0]
            .1
            .windows(b"TimeoutException".len())
            .any(|w| w == b"TimeoutException"));
        assert!(p.is_empty());
    }

    #[test]
    fn apply_writes_and_removes_respecting_hlc_stamp() {
        let s = Store::new();
        apply(
            &s,
            &Msg::BackupPut {
                op_id: 1,
                name: "m".into(),
                key: b"k".to_vec(),
                value: b"v2".to_vec(),
                ttl_ms: 0,
                stamp: 200,
            },
        );
        assert_eq!(s.get("m", b"k"), Some(b"v2".to_vec()));
        // Stale BackupPut with older stamp must not overwrite newer value.
        apply(
            &s,
            &Msg::BackupPut {
                op_id: 2,
                name: "m".into(),
                key: b"k".to_vec(),
                value: b"v1".to_vec(),
                ttl_ms: 0,
                stamp: 100,
            },
        );
        assert_eq!(s.get("m", b"k"), Some(b"v2".to_vec()));
        // Stale BackupRemove with older stamp must not remove newer value.
        apply(
            &s,
            &Msg::BackupRemove {
                op_id: 3,
                name: "m".into(),
                key: b"k".to_vec(),
                stamp: 150,
            },
        );
        assert_eq!(s.get("m", b"k"), Some(b"v2".to_vec()));
        // Newer BackupRemove removes it.
        apply(
            &s,
            &Msg::BackupRemove {
                op_id: 4,
                name: "m".into(),
                key: b"k".to_vec(),
                stamp: 300,
            },
        );
        assert_eq!(s.get("m", b"k"), None);
    }
}
