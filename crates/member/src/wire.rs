//! Member wire protocol: length-prefixed frames `[u32 len][u8 kind][body]`, all
//! big-endian. `len` covers `kind + body`. Strings and blobs are `[u32 len][bytes]`.
//! Custom/BonsaiGrid-only — not the Hazelcast client format.

/// One member's identity in a published view. `alive=false` is a tombstone:
/// kept so ring ownership shifts to the backup rather than reshuffling.
#[derive(Clone, Debug, PartialEq)]
pub struct MemberRec {
    pub uuid: (i64, i64),
    pub host: String,
    pub client_port: i32,
    pub member_port: i32,
    pub join_id: u64,
    pub alive: bool,
}

/// Maximum single member-plane frame body length (64 MiB).
pub const MAX_MEMBER_FRAME_LEN: usize = 64 * 1024 * 1024;
const MAX_VEC_PREALLOC: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    Incomplete,
    Malformed(&'static str),
}

/// One migrated map entry: `(map, key, value, ttl_ms, stamp)`.
pub type MigrateEntry = (String, Vec<u8>, Vec<u8>, u64, u64);

#[derive(Clone, Debug, PartialEq)]
pub enum Msg {
    /// First message on each new connection; identifies the sender's member index.
    Hello { index: u32 },
    /// Replicate a put to a backup.
    BackupPut {
        op_id: u64,
        name: String,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: u64,
        stamp: u64,
    },
    /// Replicate a remove to a backup.
    BackupRemove {
        op_id: u64,
        name: String,
        key: Vec<u8>,
        stamp: u64,
    },
    /// Backup → primary acknowledgement for `op_id`.
    Ack { op_id: u64 },
    /// Periodic liveness from `from_join_id`, carrying the sender's generation.
    Heartbeat { from_join_id: u64, generation: u64 },
    /// A new member asks the master to admit it.
    JoinRequest {
        uuid: (i64, i64),
        host: String,
        client_port: i32,
        member_port: i32,
    },
    /// The master's authoritative member list at `generation`.
    MemberView {
        generation: u64,
        members: Vec<MemberRec>,
    },
    /// Begin migrating `partition` (at `generation`) to the receiver.
    MigrateStart { generation: u64, partition: i32 },
    /// A batch of `(map, key, value, ttl_ms, stamp)` entries for `partition`.
    MigrateChunk {
        generation: u64,
        partition: i32,
        entries: Vec<MigrateEntry>,
    },
    /// Receiver → sender acknowledgement for a `MigrateChunk`.
    MigrateChunkAck {
        generation: u64,
        partition: i32,
        ok: bool,
    },
    /// Migration of `partition` is complete.
    MigrateEnd { generation: u64, partition: i32 },
    /// Receiver → sender acknowledgement for `MigrateEnd`.
    MigrateEndAck { generation: u64 },
    /// Synchronous backup of a partition's auxiliary-structure state.
    BackupState {
        op_id: u64,
        partition: i32,
        payload: Vec<u8>,
    },
    /// Auxiliary-structure state for `partition` during migration.
    MigrateAux {
        generation: u64,
        partition: i32,
        payload: Vec<u8>,
    },
    /// Synchronous backup of a MultiMap `(name, key)` value-set (key-partitioned).
    BackupMm {
        op_id: u64,
        name: String,
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
    },
    /// MultiMap entries for `partition` during migration.
    MigrateMm {
        generation: u64,
        partition: i32,
        entries: Vec<(String, Vec<u8>, Vec<Vec<u8>>)>,
    },
    /// An opaque CP-subsystem message (a serialized `raft::cp::CpMsg`: a Raft RPC,
    /// a forward-to-leader, or a committed reply). The member transport carries it
    /// verbatim; the CP layer owns its encoding.
    Cp { payload: Vec<u8> },
    /// Distributed SQL: a coordinator asks a member to run `sql` over its local
    /// partitions and return a partial aggregate tagged with `req_id`.
    SqlScatter { req_id: u64, sql: String },
    /// Distributed SQL: a member's serialized partial aggregate for `req_id`.
    SqlPartial { req_id: u64, payload: Vec<u8> },
    /// Distributed SQL JOIN Phase 1: coordinator scatters join metadata and
    /// participant list to all alive cluster members.
    SqlJoinScatter {
        req_id: u64,
        coordinator: u32,
        sql: String,
        targets: Vec<u32>,
        left_key_col: String,
        right_key_col: String,
        left_is_json: bool,
        right_is_json: bool,
    },
    /// Distributed SQL JOIN Phase 2: participant sends hash-partitioned
    /// `(left_rows, right_rows)` bucket to target member.
    SqlJoinShuffle {
        req_id: u64,
        coordinator: u32,
        expected_senders: u32,
        sql: String,
        left_key_col: String,
        right_key_col: String,
        left_is_json: bool,
        right_is_json: bool,
        payload: Vec<u8>,
    },
    /// Distributed SQL JOIN Phase 3: shuffle target sends joined batch or error
    /// back to coordinator.
    SqlJoinResult { req_id: u64, payload: Vec<u8> },
    /// A member is gracefully leaving the cluster.
    Leave { uuid: (i64, i64), join_id: u64 },
}

const KIND_HELLO: u8 = 0;
const KIND_PUT: u8 = 1;
const KIND_REMOVE: u8 = 2;
const KIND_ACK: u8 = 3;
const KIND_HEARTBEAT: u8 = 4;
const KIND_JOIN: u8 = 5;
const KIND_VIEW: u8 = 6;
const KIND_MIG_START: u8 = 7;
const KIND_MIG_CHUNK: u8 = 8;
const KIND_MIG_END: u8 = 9;
const KIND_BACKUP_STATE: u8 = 10;
const KIND_MIG_AUX: u8 = 11;
const KIND_BACKUP_MM: u8 = 12;
const KIND_MIG_MM: u8 = 13;
const KIND_CP: u8 = 14;
const KIND_SQL_SCATTER: u8 = 15;
const KIND_SQL_PARTIAL: u8 = 16;
const KIND_MIG_CHUNK_ACK: u8 = 17;
const KIND_MIG_END_ACK: u8 = 18;
const KIND_SQL_JOIN_SCATTER: u8 = 19;
const KIND_SQL_JOIN_SHUFFLE: u8 = 20;
const KIND_SQL_JOIN_RESULT: u8 = 21;
const KIND_LEAVE: u8 = 22;

fn put_values(out: &mut Vec<u8>, values: &[Vec<u8>]) {
    put_u32(out, values.len() as u32);
    for v in values {
        put_blob(out, v);
    }
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_be_bytes());
}
fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_be_bytes());
}
fn put_blob(out: &mut Vec<u8>, b: &[u8]) {
    put_u32(out, b.len() as u32);
    out.extend_from_slice(b);
}
fn put_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_be_bytes());
}
fn put_uuid(out: &mut Vec<u8>, u: (i64, i64)) {
    put_i64(out, u.0);
    put_i64(out, u.1);
}
fn put_member(out: &mut Vec<u8>, m: &MemberRec) {
    put_uuid(out, m.uuid);
    put_blob(out, m.host.as_bytes());
    put_u32(out, m.client_port as u32);
    put_u32(out, m.member_port as u32);
    put_u64(out, m.join_id);
    out.push(m.alive as u8);
}

/// Encode a message into a complete `[u32 len][kind][body]` frame.
pub fn encode(msg: &Msg) -> Vec<u8> {
    let mut body = Vec::new();
    match msg {
        Msg::Hello { index } => {
            body.push(KIND_HELLO);
            put_u32(&mut body, *index);
        }
        Msg::BackupPut {
            op_id,
            name,
            key,
            value,
            ttl_ms,
            stamp,
        } => {
            body.push(KIND_PUT);
            put_u64(&mut body, *op_id);
            put_blob(&mut body, name.as_bytes());
            put_blob(&mut body, key);
            put_blob(&mut body, value);
            put_u64(&mut body, *ttl_ms);
            put_u64(&mut body, *stamp);
        }
        Msg::BackupRemove {
            op_id,
            name,
            key,
            stamp,
        } => {
            body.push(KIND_REMOVE);
            put_u64(&mut body, *op_id);
            put_blob(&mut body, name.as_bytes());
            put_blob(&mut body, key);
            put_u64(&mut body, *stamp);
        }
        Msg::Ack { op_id } => {
            body.push(KIND_ACK);
            put_u64(&mut body, *op_id);
        }
        Msg::Heartbeat {
            from_join_id,
            generation,
        } => {
            body.push(KIND_HEARTBEAT);
            put_u64(&mut body, *from_join_id);
            put_u64(&mut body, *generation);
        }
        Msg::JoinRequest {
            uuid,
            host,
            client_port,
            member_port,
        } => {
            body.push(KIND_JOIN);
            put_uuid(&mut body, *uuid);
            put_blob(&mut body, host.as_bytes());
            put_u32(&mut body, *client_port as u32);
            put_u32(&mut body, *member_port as u32);
        }
        Msg::MemberView {
            generation,
            members,
        } => {
            body.push(KIND_VIEW);
            put_u64(&mut body, *generation);
            put_u32(&mut body, members.len() as u32);
            for m in members {
                put_member(&mut body, m);
            }
        }
        Msg::MigrateStart {
            generation,
            partition,
        } => {
            body.push(KIND_MIG_START);
            put_u64(&mut body, *generation);
            put_u32(&mut body, *partition as u32);
        }
        Msg::MigrateChunk {
            generation,
            partition,
            entries,
        } => {
            body.push(KIND_MIG_CHUNK);
            put_u64(&mut body, *generation);
            put_u32(&mut body, *partition as u32);
            put_u32(&mut body, entries.len() as u32);
            for (map, key, val, ttl_ms, stamp) in entries {
                put_blob(&mut body, map.as_bytes());
                put_blob(&mut body, key);
                put_blob(&mut body, val);
                put_u64(&mut body, *ttl_ms);
                put_u64(&mut body, *stamp);
            }
        }
        Msg::MigrateChunkAck {
            generation,
            partition,
            ok,
        } => {
            body.push(KIND_MIG_CHUNK_ACK);
            put_u64(&mut body, *generation);
            put_u32(&mut body, *partition as u32);
            body.push(*ok as u8);
        }
        Msg::MigrateEnd {
            generation,
            partition,
        } => {
            body.push(KIND_MIG_END);
            put_u64(&mut body, *generation);
            put_u32(&mut body, *partition as u32);
        }
        Msg::MigrateEndAck { generation } => {
            body.push(KIND_MIG_END_ACK);
            put_u64(&mut body, *generation);
        }
        Msg::BackupState {
            op_id,
            partition,
            payload,
        } => {
            body.push(KIND_BACKUP_STATE);
            put_u64(&mut body, *op_id);
            put_u32(&mut body, *partition as u32);
            put_blob(&mut body, payload);
        }
        Msg::MigrateAux {
            generation,
            partition,
            payload,
        } => {
            body.push(KIND_MIG_AUX);
            put_u64(&mut body, *generation);
            put_u32(&mut body, *partition as u32);
            put_blob(&mut body, payload);
        }
        Msg::BackupMm {
            op_id,
            name,
            key,
            values,
        } => {
            body.push(KIND_BACKUP_MM);
            put_u64(&mut body, *op_id);
            put_blob(&mut body, name.as_bytes());
            put_blob(&mut body, key);
            put_values(&mut body, values);
        }
        Msg::MigrateMm {
            generation,
            partition,
            entries,
        } => {
            body.push(KIND_MIG_MM);
            put_u64(&mut body, *generation);
            put_u32(&mut body, *partition as u32);
            put_u32(&mut body, entries.len() as u32);
            for (name, key, values) in entries {
                put_blob(&mut body, name.as_bytes());
                put_blob(&mut body, key);
                put_values(&mut body, values);
            }
        }
        Msg::Cp { payload } => {
            body.push(KIND_CP);
            put_blob(&mut body, payload);
        }
        Msg::SqlScatter { req_id, sql } => {
            body.push(KIND_SQL_SCATTER);
            put_u64(&mut body, *req_id);
            put_blob(&mut body, sql.as_bytes());
        }
        Msg::SqlPartial { req_id, payload } => {
            body.push(KIND_SQL_PARTIAL);
            put_u64(&mut body, *req_id);
            put_blob(&mut body, payload);
        }
        Msg::SqlJoinScatter {
            req_id,
            coordinator,
            sql,
            targets,
            left_key_col,
            right_key_col,
            left_is_json,
            right_is_json,
        } => {
            body.push(KIND_SQL_JOIN_SCATTER);
            put_u64(&mut body, *req_id);
            put_u32(&mut body, *coordinator);
            put_blob(&mut body, sql.as_bytes());
            put_u32(&mut body, targets.len() as u32);
            for &t in targets {
                put_u32(&mut body, t);
            }
            put_blob(&mut body, left_key_col.as_bytes());
            put_blob(&mut body, right_key_col.as_bytes());
            body.push(*left_is_json as u8);
            body.push(*right_is_json as u8);
        }
        Msg::SqlJoinShuffle {
            req_id,
            coordinator,
            expected_senders,
            sql,
            left_key_col,
            right_key_col,
            left_is_json,
            right_is_json,
            payload,
        } => {
            body.push(KIND_SQL_JOIN_SHUFFLE);
            put_u64(&mut body, *req_id);
            put_u32(&mut body, *coordinator);
            put_u32(&mut body, *expected_senders);
            put_blob(&mut body, sql.as_bytes());
            put_blob(&mut body, left_key_col.as_bytes());
            put_blob(&mut body, right_key_col.as_bytes());
            body.push(*left_is_json as u8);
            body.push(*right_is_json as u8);
            put_blob(&mut body, payload);
        }
        Msg::SqlJoinResult { req_id, payload } => {
            body.push(KIND_SQL_JOIN_RESULT);
            put_u64(&mut body, *req_id);
            put_blob(&mut body, payload);
        }
        Msg::Leave { uuid, join_id } => {
            body.push(KIND_LEAVE);
            put_uuid(&mut body, *uuid);
            put_u64(&mut body, *join_id);
        }
    }
    let mut frame = Vec::with_capacity(4 + body.len());
    put_u32(&mut frame, body.len() as u32);
    frame.extend_from_slice(&body);
    frame
}

struct Reader<'a> {
    b: &'a [u8],
    pos: usize,
}
impl Reader<'_> {
    fn remaining(&self) -> usize {
        self.b.len().saturating_sub(self.pos)
    }
    fn u8(&mut self) -> Option<u8> {
        let v = *self.b.get(self.pos)?;
        self.pos += 1;
        Some(v)
    }
    fn u32(&mut self) -> Option<u32> {
        let end = self.pos.checked_add(4)?;
        let s = self.b.get(self.pos..end)?;
        self.pos = end;
        Some(u32::from_be_bytes(s.try_into().unwrap()))
    }
    fn u64(&mut self) -> Option<u64> {
        let end = self.pos.checked_add(8)?;
        let s = self.b.get(self.pos..end)?;
        self.pos = end;
        Some(u64::from_be_bytes(s.try_into().unwrap()))
    }
    fn blob(&mut self) -> Option<Vec<u8>> {
        let len = self.u32()? as usize;
        let end = self.pos.checked_add(len)?;
        let s = self.b.get(self.pos..end)?;
        self.pos = end;
        Some(s.to_vec())
    }
    fn string(&mut self) -> Option<String> {
        String::from_utf8(self.blob()?).ok()
    }
    fn i64(&mut self) -> Option<i64> {
        let end = self.pos.checked_add(8)?;
        let s = self.b.get(self.pos..end)?;
        self.pos = end;
        Some(i64::from_be_bytes(s.try_into().unwrap()))
    }
    fn uuid(&mut self) -> Option<(i64, i64)> {
        Some((self.i64()?, self.i64()?))
    }
    fn values(&mut self) -> Option<Vec<Vec<u8>>> {
        let c = self.u32()? as usize;
        if c > self.remaining() / 4 {
            return None;
        }
        let mut out = Vec::with_capacity(c.min(MAX_VEC_PREALLOC));
        for _ in 0..c {
            out.push(self.blob()?);
        }
        Some(out)
    }
    fn member(&mut self) -> Option<MemberRec> {
        Some(MemberRec {
            uuid: self.uuid()?,
            host: self.string()?,
            client_port: self.u32()? as i32,
            member_port: self.u32()? as i32,
            join_id: self.u64()?,
            alive: self.u8()? != 0,
        })
    }
}

/// Decode one frame at the start of `buf`, distinguishing incomplete buffers
/// from malformed frames so callers can drop malformed peers immediately.
pub fn try_decode(buf: &[u8]) -> Result<(Msg, usize), DecodeError> {
    if buf.len() < 4 {
        return Err(DecodeError::Incomplete);
    }
    let len = u32::from_be_bytes(buf[0..4].try_into().unwrap()) as usize;
    if len == 0 || len > MAX_MEMBER_FRAME_LEN {
        return Err(DecodeError::Malformed("frame length out of bounds"));
    }
    let total = 4usize
        .checked_add(len)
        .ok_or(DecodeError::Malformed("frame length overflow"))?;
    if buf.len() < total {
        return Err(DecodeError::Incomplete);
    }
    let body = &buf[4..total];
    let mut r = Reader { b: body, pos: 0 };
    let kind = r.u8().ok_or(DecodeError::Malformed("empty frame"))?;
    let msg = decode_body(kind, &mut r).ok_or(DecodeError::Malformed("invalid frame body"))?;
    if r.pos != body.len() {
        return Err(DecodeError::Malformed("trailing frame bytes"));
    }
    Ok((msg, total))
}

fn decode_body(kind: u8, r: &mut Reader<'_>) -> Option<Msg> {
    let msg = match kind {
        KIND_HELLO => Msg::Hello { index: r.u32()? },
        KIND_PUT => Msg::BackupPut {
            op_id: r.u64()?,
            name: r.string()?,
            key: r.blob()?,
            value: r.blob()?,
            ttl_ms: r.u64()?,
            stamp: r.u64()?,
        },
        KIND_REMOVE => Msg::BackupRemove {
            op_id: r.u64()?,
            name: r.string()?,
            key: r.blob()?,
            stamp: r.u64()?,
        },
        KIND_ACK => Msg::Ack { op_id: r.u64()? },
        KIND_HEARTBEAT => Msg::Heartbeat {
            from_join_id: r.u64()?,
            generation: r.u64()?,
        },
        KIND_JOIN => Msg::JoinRequest {
            uuid: r.uuid()?,
            host: r.string()?,
            client_port: r.u32()? as i32,
            member_port: r.u32()? as i32,
        },
        KIND_VIEW => {
            let generation = r.u64()?;
            let count = r.u32()? as usize;
            if count > r.remaining() / 37 {
                return None;
            }
            let mut members = Vec::with_capacity(count.min(MAX_VEC_PREALLOC));
            for _ in 0..count {
                members.push(r.member()?);
            }
            Msg::MemberView {
                generation,
                members,
            }
        }
        KIND_MIG_START => Msg::MigrateStart {
            generation: r.u64()?,
            partition: r.u32()? as i32,
        },
        KIND_MIG_CHUNK => {
            let generation = r.u64()?;
            let partition = r.u32()? as i32;
            let count = r.u32()? as usize;
            if count > r.remaining() / 28 {
                return None;
            }
            let mut entries = Vec::with_capacity(count.min(MAX_VEC_PREALLOC));
            for _ in 0..count {
                entries.push((r.string()?, r.blob()?, r.blob()?, r.u64()?, r.u64()?));
            }
            Msg::MigrateChunk {
                generation,
                partition,
                entries,
            }
        }
        KIND_MIG_CHUNK_ACK => Msg::MigrateChunkAck {
            generation: r.u64()?,
            partition: r.u32()? as i32,
            ok: r.u8()? != 0,
        },
        KIND_MIG_END => Msg::MigrateEnd {
            generation: r.u64()?,
            partition: r.u32()? as i32,
        },
        KIND_MIG_END_ACK => Msg::MigrateEndAck {
            generation: r.u64()?,
        },
        KIND_BACKUP_STATE => Msg::BackupState {
            op_id: r.u64()?,
            partition: r.u32()? as i32,
            payload: r.blob()?,
        },
        KIND_MIG_AUX => Msg::MigrateAux {
            generation: r.u64()?,
            partition: r.u32()? as i32,
            payload: r.blob()?,
        },
        KIND_BACKUP_MM => Msg::BackupMm {
            op_id: r.u64()?,
            name: r.string()?,
            key: r.blob()?,
            values: r.values()?,
        },
        KIND_MIG_MM => {
            let generation = r.u64()?;
            let partition = r.u32()? as i32;
            let count = r.u32()? as usize;
            if count > r.remaining() / 12 {
                return None;
            }
            let mut entries = Vec::with_capacity(count.min(MAX_VEC_PREALLOC));
            for _ in 0..count {
                entries.push((r.string()?, r.blob()?, r.values()?));
            }
            Msg::MigrateMm {
                generation,
                partition,
                entries,
            }
        }
        KIND_CP => Msg::Cp { payload: r.blob()? },
        KIND_SQL_SCATTER => Msg::SqlScatter {
            req_id: r.u64()?,
            sql: r.string()?,
        },
        KIND_SQL_PARTIAL => Msg::SqlPartial {
            req_id: r.u64()?,
            payload: r.blob()?,
        },
        KIND_SQL_JOIN_SCATTER => {
            let req_id = r.u64()?;
            let coordinator = r.u32()?;
            let sql = r.string()?;
            let count = r.u32()? as usize;
            if count > r.remaining() / 4 {
                return None;
            }
            let mut targets = Vec::with_capacity(count.min(MAX_VEC_PREALLOC));
            for _ in 0..count {
                targets.push(r.u32()?);
            }
            let left_key_col = r.string()?;
            let right_key_col = r.string()?;
            let left_is_json = r.u8()? != 0;
            let right_is_json = r.u8()? != 0;
            Msg::SqlJoinScatter {
                req_id,
                coordinator,
                sql,
                targets,
                left_key_col,
                right_key_col,
                left_is_json,
                right_is_json,
            }
        }
        KIND_SQL_JOIN_SHUFFLE => Msg::SqlJoinShuffle {
            req_id: r.u64()?,
            coordinator: r.u32()?,
            expected_senders: r.u32()?,
            sql: r.string()?,
            left_key_col: r.string()?,
            right_key_col: r.string()?,
            left_is_json: r.u8()? != 0,
            right_is_json: r.u8()? != 0,
            payload: r.blob()?,
        },
        KIND_SQL_JOIN_RESULT => Msg::SqlJoinResult {
            req_id: r.u64()?,
            payload: r.blob()?,
        },
        KIND_LEAVE => Msg::Leave {
            uuid: r.uuid()?,
            join_id: r.u64()?,
        },
        _ => return None,
    };
    Some(msg)
}

/// Decode one frame at the start of `buf`. Returns `(msg, bytes_consumed)`, or
/// `None` if a full frame isn't buffered yet (or the frame is malformed).
pub fn decode(buf: &[u8]) -> Option<(Msg, usize)> {
    try_decode(buf).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let msgs = [
            Msg::Hello { index: 2 },
            Msg::Cp {
                payload: b"\x00\x01\x02opaque-cp-bytes".to_vec(),
            },
            Msg::SqlScatter {
                req_id: 9,
                sql: "SELECT COUNT(*) FROM m".into(),
            },
            Msg::SqlPartial {
                req_id: 9,
                payload: b"partial-bytes".to_vec(),
            },
            Msg::SqlJoinScatter {
                req_id: 11,
                coordinator: 0,
                sql: "SELECT o.id, u.name FROM orders o INNER JOIN users u ON o.uid = u.id".into(),
                targets: vec![0, 1, 2],
                left_key_col: "id".into(),
                right_key_col: "__key".into(),
                left_is_json: true,
                right_is_json: false,
            },
            Msg::SqlJoinShuffle {
                req_id: 11,
                coordinator: 0,
                expected_senders: 3,
                sql: "SELECT o.id, u.name FROM orders o INNER JOIN users u ON o.uid = u.id".into(),
                left_key_col: "id".into(),
                right_key_col: "__key".into(),
                left_is_json: true,
                right_is_json: false,
                payload: vec![1, 2, 3, 4],
            },
            Msg::SqlJoinResult {
                req_id: 11,
                payload: vec![0, 9, 8, 7],
            },
            Msg::Ack { op_id: 7 },
            Msg::BackupPut {
                op_id: 9,
                name: "m".into(),
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                ttl_ms: 500,
                stamp: 12345,
            },
            Msg::BackupRemove {
                op_id: 3,
                name: "people".into(),
                key: b"alice".to_vec(),
                stamp: 67890,
            },
            Msg::Heartbeat {
                from_join_id: 2,
                generation: 7,
            },
            Msg::JoinRequest {
                uuid: (1, 4),
                host: "127.0.0.1".into(),
                client_port: 5704,
                member_port: 7704,
            },
            Msg::MemberView {
                generation: 9,
                members: vec![
                    MemberRec {
                        uuid: (1, 1),
                        host: "127.0.0.1".into(),
                        client_port: 5701,
                        member_port: 7701,
                        join_id: 0,
                        alive: false,
                    },
                    MemberRec {
                        uuid: (1, 2),
                        host: "10.0.0.2".into(),
                        client_port: 5701,
                        member_port: 7701,
                        join_id: 1,
                        alive: true,
                    },
                ],
            },
            Msg::MigrateStart {
                generation: 4,
                partition: 17,
            },
            Msg::MigrateChunk {
                generation: 4,
                partition: 17,
                entries: vec![("people".into(), b"k".to_vec(), b"v".to_vec(), 250, 42)],
            },
            Msg::MigrateChunkAck {
                generation: 4,
                partition: 17,
                ok: true,
            },
            Msg::MigrateEnd {
                generation: 4,
                partition: 17,
            },
            Msg::MigrateEndAck { generation: 4 },
            Msg::BackupState {
                op_id: 8,
                partition: 5,
                payload: vec![1, 2, 3],
            },
            Msg::MigrateAux {
                generation: 4,
                partition: 5,
                payload: vec![9, 9],
            },
            Msg::BackupMm {
                op_id: 2,
                name: "mm".into(),
                key: b"k".to_vec(),
                values: vec![b"a".to_vec(), b"b".to_vec()],
            },
            Msg::MigrateMm {
                generation: 4,
                partition: 5,
                entries: vec![("mm".into(), b"k".to_vec(), vec![b"a".to_vec()])],
            },
            Msg::Leave {
                uuid: (1, 2),
                join_id: 3,
            },
        ];
        for m in msgs {
            let b = encode(&m);
            let (d, n) = decode(&b).unwrap();
            assert_eq!(d, m);
            assert_eq!(n, b.len());
        }
    }

    #[test]
    fn incomplete_frame_is_none() {
        assert_eq!(try_decode(&[0, 0, 0, 9]), Err(DecodeError::Incomplete));
        assert!(decode(&[0, 0, 0, 9]).is_none()); // declares 9 body bytes, has 0
        assert!(decode(&[0, 0]).is_none());
    }

    #[test]
    fn two_frames_consume_independently() {
        let mut buf = encode(&Msg::Ack { op_id: 1 });
        buf.extend(encode(&Msg::Ack { op_id: 2 }));
        let (m1, n1) = decode(&buf).unwrap();
        assert_eq!(m1, Msg::Ack { op_id: 1 });
        let (m2, _) = decode(&buf[n1..]).unwrap();
        assert_eq!(m2, Msg::Ack { op_id: 2 });
    }

    #[test]
    fn rejects_adversarial_counts_and_lengths() {
        // Zero-length frame.
        assert!(matches!(
            try_decode(&[0, 0, 0, 0]),
            Err(DecodeError::Malformed(_))
        ));
        // Oversize frame (> MAX_MEMBER_FRAME_LEN).
        let huge = ((MAX_MEMBER_FRAME_LEN + 1) as u32).to_be_bytes();
        assert!(matches!(try_decode(&huge), Err(DecodeError::Malformed(_))));

        // Huge member count in MemberView (OOM guard).
        let mut body = vec![KIND_VIEW];
        body.extend_from_slice(&1u64.to_be_bytes());
        body.extend_from_slice(&u32::MAX.to_be_bytes());
        let mut frame = (body.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&body);
        assert!(matches!(try_decode(&frame), Err(DecodeError::Malformed(_))));

        // Huge chunk count in MigrateChunk.
        let mut body = vec![KIND_MIG_CHUNK];
        body.extend_from_slice(&1u64.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&u32::MAX.to_be_bytes());
        let mut frame = (body.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&body);
        assert!(matches!(try_decode(&frame), Err(DecodeError::Malformed(_))));

        // Huge values count in BackupMm.
        let mut body = vec![KIND_BACKUP_MM];
        body.extend_from_slice(&1u64.to_be_bytes());
        put_blob(&mut body, b"mm");
        put_blob(&mut body, b"k");
        body.extend_from_slice(&0x7FFF_FFFFu32.to_be_bytes());
        let mut frame = (body.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&body);
        assert!(matches!(try_decode(&frame), Err(DecodeError::Malformed(_))));

        // Invalid UTF-8 in string field.
        let mut body = vec![KIND_SQL_SCATTER];
        body.extend_from_slice(&1u64.to_be_bytes());
        put_blob(&mut body, &[0xFF, 0xFE, 0xFD]);
        let mut frame = (body.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&body);
        assert!(matches!(try_decode(&frame), Err(DecodeError::Malformed(_))));

        // Trailing garbage bytes inside declared frame length.
        let mut valid = encode(&Msg::Ack { op_id: 7 });
        let new_len = (valid.len() - 4 + 2) as u32;
        valid[0..4].copy_from_slice(&new_len.to_be_bytes());
        valid.extend_from_slice(&[0xAA, 0xBB]);
        assert!(matches!(try_decode(&valid), Err(DecodeError::Malformed(_))));

        // Huge target count in SqlJoinScatter (OOM guard).
        let mut body = vec![KIND_SQL_JOIN_SCATTER];
        body.extend_from_slice(&1u64.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        put_blob(&mut body, b"SELECT * FROM a JOIN b ON a.id = b.id");
        body.extend_from_slice(&u32::MAX.to_be_bytes());
        let mut frame = (body.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&body);
        assert!(matches!(try_decode(&frame), Err(DecodeError::Malformed(_))));

        // Invalid UTF-8 in SqlJoinShuffle key_col.
        let mut body = vec![KIND_SQL_JOIN_SHUFFLE];
        body.extend_from_slice(&1u64.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&2u32.to_be_bytes());
        put_blob(&mut body, b"SELECT * FROM a JOIN b ON a.id = b.id");
        put_blob(&mut body, &[0xFF, 0xFE]);
        put_blob(&mut body, b"id");
        body.push(0);
        body.push(0);
        put_blob(&mut body, b"");
        let mut frame = (body.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&body);
        assert!(matches!(try_decode(&frame), Err(DecodeError::Malformed(_))));

        // Truncated SqlJoinResult frame.
        let join_res = encode(&Msg::SqlJoinResult {
            req_id: 5,
            payload: vec![1, 2, 3, 4],
        });
        assert_eq!(
            try_decode(&join_res[..join_res.len() - 1]),
            Err(DecodeError::Incomplete)
        );

        // Truncated Leave frame body (valid outer length, missing join_id).
        let mut bad_leave = vec![0, 0, 0, 17, KIND_LEAVE];
        bad_leave.extend_from_slice(&1i64.to_be_bytes());
        bad_leave.extend_from_slice(&2i64.to_be_bytes());
        assert!(matches!(
            try_decode(&bad_leave),
            Err(DecodeError::Malformed(_))
        ));
    }
}
