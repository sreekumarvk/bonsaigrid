//! Durable per-target outbound buffer. Records are appended (framed) to
//! `records.log`; a committed cursor **per target** (target -> highest acked seq)
//! lives in `cursors` and is fsync'd on advance. A record confirmed by *every*
//! target is reclaimable: `reclaim()` drops it from memory and atomically compacts
//! it out of the log, keeping `base` durable across crashes and reopens.

use crate::record::{
    decode_envelope, encode_envelope_into, encode_into, DecodedEnvelope, WanEnvelope, WanOp,
    WanRecord, MAX_WAN_RECORD_BYTES,
};
use crate::wire::{encode_batch_refs, encode_batch_refs_framed};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

const LOG_FILE: &str = "records.log";
const CURSOR_FILE: &str = "cursors";
const BASE_FILE: &str = "base";
/// The single-target convenience cursor (used by `ack`/`acked`/`unacked`).
const DEFAULT_TARGET: &str = "";

fn fsync_dir(dir: &Path) -> io::Result<()> {
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    File::open(dir)?.sync_all()
}

fn read_exact_or_torn(r: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
    let mut off = 0;
    while off < buf.len() {
        match r.read(&mut buf[off..]) {
            Ok(0) => return Ok(false),
            Ok(n) => off += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

fn file_len_and_crc(path: &Path) -> io::Result<(u64, u32)> {
    let f = File::open(path)?;
    let mut r = BufReader::new(f);
    let mut hasher = crc32fast::Hasher::new();
    let mut len = 0u64;
    let mut buf = [0u8; 8192];
    loop {
        let n = r.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        len += n as u64;
    }
    Ok((len, hasher.finalize()))
}

pub struct WanQueue {
    dir: PathBuf,
    seg: File,
    records: Vec<(u64, WanRecord, u32)>, // (seq, record, hits); seqs are strictly increasing
    base_seq: u64,                       // seq of the record just before the first retained one
    next_seq: u64,
    cursors: HashMap<String, u64>, // target -> highest contiguously-acked seq
    bytes: u64,
}

fn encode_stored_into(out: &mut Vec<u8>, rec: &WanRecord, hits: u32) {
    if rec.op == WanOp::Put && hits != 1 {
        let env = WanEnvelope {
            rec: rec.clone(),
            hits,
        };
        encode_envelope_into(out, &env);
    } else {
        encode_into(out, rec);
    }
}

impl WanQueue {
    pub fn open(dir: &Path) -> io::Result<WanQueue> {
        fs::create_dir_all(dir)?;
        let (base_seq, pending_log) = read_base_meta(&dir.join(BASE_FILE))?;

        let log_path = dir.join(LOG_FILE);
        let tmp_log_path = dir.join("records.tmp");
        let _ = fs::remove_file(dir.join("base.tmp"));
        let _ = fs::remove_file(dir.join("cursors.tmp"));
        if tmp_log_path.exists() {
            let committed = match pending_log {
                Some((exp_len, exp_crc)) => file_len_and_crc(&tmp_log_path)
                    .map(|(l, c)| l == exp_len && c == exp_crc)
                    .unwrap_or(false),
                None => false,
            };
            if committed {
                fs::rename(&tmp_log_path, &log_path)?;
                fsync_dir(dir)?;
            } else {
                let _ = fs::remove_file(&tmp_log_path);
            }
        }
        if pending_log.is_some() {
            // Either we just completed the swap above, or the previous reclaim
            // crashed between swapping `records.tmp -> records.log` and clearing
            // the pending marker in `base`. Clear it now without touching `records.log`.
            write_base_committed(dir, base_seq)?;
        }

        let mut records = Vec::new();
        let mut valid_len = 0u64;
        let mut seq = base_seq;
        if log_path.exists() {
            let rw = OpenOptions::new().read(true).write(true).open(&log_path)?;
            let file_len = rw.metadata()?.len();
            {
                let mut r = BufReader::new(rw.try_clone()?);
                let mut hdr = [0u8; 8];
                let mut frame = Vec::new();
                loop {
                    if !read_exact_or_torn(&mut r, &mut hdr)? {
                        break;
                    }
                    let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
                    if !(4 + 17..=MAX_WAN_RECORD_BYTES).contains(&len) {
                        break;
                    }
                    let Some(total) = 4usize.checked_add(len) else {
                        break;
                    };
                    frame.resize(total, 0);
                    frame[..8].copy_from_slice(&hdr);
                    if !read_exact_or_torn(&mut r, &mut frame[8..])? {
                        break;
                    }
                    match decode_envelope(&frame) {
                        DecodedEnvelope::Envelope { env, consumed } if consumed == total => {
                            seq += 1;
                            records.push((seq, env.rec, env.hits));
                            valid_len += total as u64;
                        }
                        _ => break,
                    }
                }
            }
            if valid_len < file_len {
                rw.set_len(valid_len)?;
                rw.sync_all()?;
                fsync_dir(dir)?;
            }
        }

        let cursors = read_cursors(&dir.join(CURSOR_FILE))?;
        let existed = log_path.exists();
        let seg = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)?;
        if !existed {
            fsync_dir(dir)?;
        }

        Ok(WanQueue {
            dir: dir.to_path_buf(),
            seg,
            records,
            base_seq,
            next_seq: seq + 1,
            cursors,
            bytes: valid_len,
        })
    }

    /// Append a record to the segment buffer without fsyncing (call [`Self::sync`]
    /// to make a batch durable).
    pub fn append_buffered(&mut self, rec: &WanRecord) -> io::Result<u64> {
        self.append_envelope_parts(rec, 1)
    }

    /// Append a [`WanEnvelope`] (carrying `hits`) to the segment buffer without fsyncing.
    pub fn append_envelope_buffered(&mut self, env: &WanEnvelope) -> io::Result<u64> {
        self.append_envelope_parts(&env.rec, env.hits)
    }

    fn append_envelope_parts(&mut self, rec: &WanRecord, hits: u32) -> io::Result<u64> {
        let mut framed = Vec::new();
        encode_stored_into(&mut framed, rec, hits);
        self.seg.write_all(&framed)?;
        self.bytes += framed.len() as u64;
        let seq = self.next_seq;
        self.next_seq += 1;
        self.records.push((seq, rec.clone(), hits));
        Ok(seq)
    }

    /// Durably flush buffered appends to disk.
    pub fn sync(&self) -> io::Result<()> {
        self.seg.sync_data()
    }

    /// Append a single record and fsync immediately.
    pub fn append(&mut self, rec: &WanRecord) -> io::Result<u64> {
        let seq = self.append_buffered(rec)?;
        self.sync()?;
        Ok(seq)
    }

    /// Append a [`WanEnvelope`] and fsync immediately.
    pub fn append_envelope(&mut self, env: &WanEnvelope) -> io::Result<u64> {
        let seq = self.append_envelope_buffered(env)?;
        self.sync()?;
        Ok(seq)
    }

    /// Register the active target set: prunes removed targets so they cannot
    /// permanently pin `min_acked()`, and initializes newly added targets at
    /// `base_seq`.
    pub fn set_targets(&mut self, targets: &[String]) {
        let mut changed = false;
        let prev_len = self.cursors.len();
        self.cursors.retain(|k, _| targets.iter().any(|t| t == k));
        if self.cursors.len() != prev_len {
            changed = true;
        }
        for t in targets {
            if !self.cursors.contains_key(t) {
                self.cursors.insert(t.clone(), self.base_seq);
                changed = true;
            }
        }
        if changed && !self.cursors.is_empty() {
            let _ = self.persist_cursors();
        }
    }

    /// Dynamically add a target at runtime without restarting. Returns `true` if newly added.
    pub fn add_target(&mut self, target: &str) -> bool {
        if self.cursors.contains_key(target) {
            return false;
        }
        self.cursors.insert(target.to_string(), self.base_seq);
        let _ = self.persist_cursors();
        true
    }

    /// Dynamically remove a target at runtime so it no longer blocks `reclaim()`.
    pub fn remove_target(&mut self, target: &str) -> bool {
        if self.cursors.remove(target).is_some() {
            let _ = self.persist_cursors();
            true
        } else {
            false
        }
    }

    /// Currently registered targets (sorted).
    pub fn targets(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .cursors
            .keys()
            .filter(|k| !k.is_empty())
            .cloned()
            .collect();
        out.sort();
        out
    }

    /// Atomically clear all pending outbound records and advance target cursors.
    pub fn clear(&mut self) -> io::Result<()> {
        let floor = self.next_seq.saturating_sub(1);
        if !self.cursors.is_empty() {
            for cur in self.cursors.values_mut() {
                if *cur < floor {
                    *cur = floor;
                }
            }
            self.persist_cursors()?;
        }
        if floor > self.base_seq {
            self.reclaim_up_to(floor)?;
        }
        Ok(())
    }

    // ---- per-target shipping ----

    /// Records still unacked by `target` (its own tail).
    pub fn unacked_for(&self, target: &str) -> Vec<(u64, WanRecord)> {
        let c = self.target_acked(target);
        let start = self.records.partition_point(|(s, _, _)| *s <= c);
        self.records[start..]
            .iter()
            .map(|(s, r, _)| (*s, r.clone()))
            .collect()
    }

    /// Encode the next unacked batch (up to `max_records`) for `target` strictly
    /// after `after_seq` without cloning `WanRecord`s. Returns `Some((up_to_seq, wire_bytes))`.
    pub fn encode_batch_for(
        &self,
        target: &str,
        after_seq: u64,
        max_records: usize,
    ) -> Option<(u64, Vec<u8>)> {
        let floor = self.target_acked(target).max(after_seq);
        let start = self.records.partition_point(|(s, _, _)| *s <= floor);
        if start >= self.records.len() {
            return None;
        }
        let end = (start + max_records.max(1)).min(self.records.len());
        let slice = &self.records[start..end];
        let up_to = slice.last()?.0;
        let refs: Vec<&WanRecord> = slice.iter().map(|(_, r, _)| r).collect();
        Some((up_to, encode_batch_refs(up_to, &refs)))
    }

    /// Encode the next unacked batch for `target` with optional compression, delta
    /// encoding, and `hits` transport. Returns `Some((up_to_seq, wire_bytes, raw_bytes))`.
    pub fn encode_batch_framed_for(
        &self,
        target: &str,
        after_seq: u64,
        max_records: usize,
        compress: bool,
        delta: bool,
        include_hits: bool,
    ) -> Option<(u64, Vec<u8>, usize)> {
        let floor = self.target_acked(target).max(after_seq);
        let start = self.records.partition_point(|(s, _, _)| *s <= floor);
        if start >= self.records.len() {
            return None;
        }
        let end = (start + max_records.max(1)).min(self.records.len());
        let slice = &self.records[start..end];
        let up_to = slice.last()?.0;
        let refs: Vec<&WanRecord> = slice.iter().map(|(_, r, _)| r).collect();
        let hits: Option<Vec<u32>> = if include_hits {
            Some(slice.iter().map(|(_, _, h)| *h).collect())
        } else {
            None
        };
        let (wire, raw) = encode_batch_refs_framed(up_to, &refs, hits.as_deref(), compress, delta);
        Some((up_to, wire, raw))
    }

    /// Advance `target`'s cursor and persist it.
    pub fn ack_target(&mut self, target: &str, up_to_seq: u64) -> io::Result<()> {
        let capped = up_to_seq.min(self.next_seq.saturating_sub(1));
        let cur = self.cursors.entry(target.to_string()).or_insert(0);
        if capped > *cur {
            *cur = capped;
            self.persist_cursors()?;
        }
        Ok(())
    }

    pub fn target_acked(&self, target: &str) -> u64 {
        self.cursors.get(target).copied().unwrap_or(0)
    }

    /// Count of records not yet confirmed by `target` (zero-alloc).
    pub fn target_lag(&self, target: &str) -> usize {
        let c = self.target_acked(target);
        let start = self.records.partition_point(|(s, _, _)| *s <= c);
        self.records.len() - start
    }

    /// Lowest cursor across all known targets — records at or below it are confirmed
    /// everywhere (reclaimable). 0 if no target is registered.
    pub fn min_acked(&self) -> u64 {
        self.cursors.values().copied().min().unwrap_or(0)
    }

    /// Drop records confirmed by every known target from memory and the on-disk log,
    /// advancing the durable base atomically. Returns how many records were reclaimed.
    pub fn reclaim(&mut self) -> io::Result<usize> {
        let floor = self.min_acked();
        if floor <= self.base_seq {
            return Ok(0);
        }
        self.reclaim_up_to(floor)
    }

    /// Drop oldest records under `Backpressure::DropOldest` until the durable
    /// segment size is strictly below `max_bytes` (or at least 1 record if `bytes >= max_bytes`),
    /// advancing real target cursors without polluting `DEFAULT_TARGET`.
    pub fn drop_oldest_for_limit(&mut self, max_bytes: u64) -> io::Result<usize> {
        if !self.would_exceed(max_bytes) || self.records.is_empty() {
            return Ok(0);
        }
        let mut remaining = self.bytes;
        let mut drop_up_to = self.base_seq;
        let mut scratch = Vec::new();
        for (seq, rec, hits) in &self.records {
            scratch.clear();
            encode_stored_into(&mut scratch, rec, *hits);
            remaining = remaining.saturating_sub(scratch.len() as u64);
            drop_up_to = *seq;
            if remaining < max_bytes {
                break;
            }
        }
        if drop_up_to <= self.base_seq {
            return Ok(0);
        }
        if !self.cursors.is_empty() {
            let mut changed = false;
            for cur in self.cursors.values_mut() {
                if *cur < drop_up_to {
                    *cur = drop_up_to;
                    changed = true;
                }
            }
            if changed {
                self.persist_cursors()?;
            }
        }
        self.reclaim_up_to(drop_up_to)
    }

    fn reclaim_up_to(&mut self, floor: u64) -> io::Result<usize> {
        if floor <= self.base_seq {
            return Ok(0);
        }
        let tmp_log = self.dir.join("records.tmp");
        let tmp_base = self.dir.join("base.tmp");
        let log_path = self.dir.join(LOG_FILE);
        let base_path = self.dir.join(BASE_FILE);

        // 1) Write compacted log to `records.tmp` and fsync it.
        let mut compacted_bytes = 0u64;
        let mut hasher = crc32fast::Hasher::new();
        {
            let f = File::create(&tmp_log)?;
            let mut bw = BufWriter::new(f);
            let mut framed = Vec::new();
            for (seq, rec, hits) in &self.records {
                if *seq > floor {
                    framed.clear();
                    encode_stored_into(&mut framed, rec, *hits);
                    bw.write_all(&framed)?;
                    hasher.update(&framed);
                    compacted_bytes += framed.len() as u64;
                }
            }
            bw.flush()?;
            bw.into_inner().map_err(|e| e.into_error())?.sync_all()?;
        }
        let compacted_crc = hasher.finalize();

        // 2) Atomically commit `base` (`base.tmp -> sync_all -> rename -> fsync_dir`)
        //    recording `(floor, compacted_bytes, compacted_crc)` so a crash before
        //    the `records.tmp -> records.log` rename completes cleanly on reopen.
        {
            let mut f = File::create(&tmp_base)?;
            let mut meta = [0u8; 20];
            meta[0..8].copy_from_slice(&floor.to_le_bytes());
            meta[8..16].copy_from_slice(&compacted_bytes.to_le_bytes());
            meta[16..20].copy_from_slice(&compacted_crc.to_le_bytes());
            f.write_all(&meta)?;
            f.sync_all()?;
        }
        fs::rename(&tmp_base, &base_path)?;
        fsync_dir(&self.dir)?;

        // 3) Atomically swap `records.tmp -> records.log` and fsync_dir.
        fs::rename(&tmp_log, &log_path)?;
        fsync_dir(&self.dir)?;

        // 4) Clear the pending marker in `base` so a future crash while creating
        //    an empty `records.tmp` cannot match stale `(0, 0)` metadata.
        write_base_committed(&self.dir, floor)?;

        // 5) Reopen append handle and update in-memory state only after disk is durable.
        let seg = OpenOptions::new().append(true).open(&log_path)?;
        let before = self.records.len();
        self.records.retain(|(s, _, _)| *s > floor);
        self.base_seq = floor;
        self.bytes = compacted_bytes;
        self.seg = seg;
        Ok(before - self.records.len())
    }

    // ---- single-target convenience (the default "" cursor) ----
    pub fn unacked(&self) -> Vec<(u64, WanRecord)> {
        self.unacked_for(DEFAULT_TARGET)
    }
    pub fn ack(&mut self, up_to_seq: u64) -> io::Result<()> {
        self.ack_target(DEFAULT_TARGET, up_to_seq)
    }
    pub fn acked(&self) -> u64 {
        self.target_acked(DEFAULT_TARGET)
    }

    /// Count of records not yet confirmed by every target.
    pub fn len(&self) -> usize {
        let c = self.min_acked();
        let start = self.records.partition_point(|(s, _, _)| *s <= c);
        self.records.len() - start
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// True if the durable segment already exceeds `max_bytes` (backpressure gate).
    pub fn would_exceed(&self, max_bytes: u64) -> bool {
        self.bytes >= max_bytes
    }

    fn persist_cursors(&self) -> io::Result<()> {
        let mut b = Vec::new();
        for (t, s) in &self.cursors {
            let len = u32::try_from(t.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "target name exceeds u32")
            })?;
            b.extend_from_slice(&len.to_le_bytes());
            b.extend_from_slice(t.as_bytes());
            b.extend_from_slice(&s.to_le_bytes());
        }
        let tmp = self.dir.join("cursors.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&b)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, self.dir.join(CURSOR_FILE))?;
        fsync_dir(&self.dir)
    }
}

fn read_cursors(path: &Path) -> io::Result<HashMap<String, u64>> {
    let b = match fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(e) => return Err(e),
    };
    let mut m = HashMap::new();
    let mut p = 0usize;
    while let Some(hdr_end) = p.checked_add(4) {
        if hdr_end > b.len() {
            break;
        }
        let n = u32::from_le_bytes(b[p..hdr_end].try_into().unwrap()) as usize;
        let Some(rec_end) = hdr_end.checked_add(n).and_then(|x| x.checked_add(8)) else {
            break;
        };
        if rec_end > b.len() {
            break;
        }
        let target = String::from_utf8_lossy(&b[hdr_end..hdr_end + n]).into_owned();
        let seq = u64::from_le_bytes(b[hdr_end + n..rec_end].try_into().unwrap());
        m.insert(target, seq);
        p = rec_end;
    }
    Ok(m)
}

fn write_base_committed(dir: &Path, base_seq: u64) -> io::Result<()> {
    let tmp_base = dir.join("base.tmp");
    {
        let mut f = File::create(&tmp_base)?;
        f.write_all(&base_seq.to_le_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp_base, dir.join(BASE_FILE))?;
    fsync_dir(dir)
}

fn read_base_meta(path: &Path) -> io::Result<(u64, Option<(u64, u32)>)> {
    match fs::read(path) {
        Ok(b) if b.len() >= 20 => {
            let base = u64::from_le_bytes(b[0..8].try_into().unwrap());
            let len = u64::from_le_bytes(b[8..16].try_into().unwrap());
            let crc = u32::from_le_bytes(b[16..20].try_into().unwrap());
            Ok((base, Some((len, crc))))
        }
        Ok(b) if b.len() >= 8 => Ok((u64::from_le_bytes(b[0..8].try_into().unwrap()), None)),
        Ok(_) => Ok((0, None)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok((0, None)),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{WanOp, WanRecord};

    #[test]
    fn target_lag_tracks_per_target_unacked_count() {
        let dir = std::env::temp_dir().join(format!("bonsai-wan-lag-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut q = WanQueue::open(&dir).unwrap();
        let targets = vec!["dr-a:7801".to_string(), "dr-b:7801".to_string()];
        q.set_targets(&targets);
        assert_eq!(q.target_lag("dr-a:7801"), 0);
        assert_eq!(q.target_lag("dr-b:7801"), 0);

        let rec = WanRecord {
            op: WanOp::Put,
            stamp: 1,
            ttl_ms: 0,
            map: "m".into(),
            key: b"k1".to_vec(),
            value: b"v1".to_vec(),
        };
        let s1 = q.append(&rec).unwrap();
        let s2 = q.append(&rec).unwrap();
        assert_eq!(q.target_lag("dr-a:7801"), 2);
        assert_eq!(q.target_lag("dr-b:7801"), 2);

        q.ack_target("dr-a:7801", s1).unwrap();
        assert_eq!(q.target_lag("dr-a:7801"), 1);
        assert_eq!(q.target_lag("dr-b:7801"), 2);

        q.ack_target("dr-a:7801", s2).unwrap();
        assert_eq!(q.target_lag("dr-a:7801"), 0);
        assert_eq!(q.target_lag("dr-b:7801"), 2);

        let _ = fs::remove_dir_all(&dir);
    }
}
