//! The Raft log: an ordered sequence of entries (1-based index) plus the
//! persistent `current_term`/`voted_for`.
//!
//! `RaftLog` is in-memory by default (used by the consensus core and the
//! deterministic simulation). [`RaftLog::open_durable`] attaches a crash-safe
//! WAL backing: entries are framed (`[len][crc32][term][index][cmd]`, torn-tail
//! safe) and fsync'd on append; a conflict truncation rewrites the segment; the
//! term/vote live in a small atomically-rewritten meta file (fsync'd before a
//! vote is granted). This keeps the raft crate free of the heavier persistence
//! crate while reusing the same WAL discipline.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

/// One replicated log entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    pub index: u64,
    pub command: Vec<u8>,
}

/// The on-disk backing for a durable log (absent for the in-memory variant).
struct Durable {
    dir: PathBuf,
    seg: std::fs::File, // append handle to entries.log
}

/// Raft log with an optional compacted prefix. Live entries cover indices
/// `snapshot_index + 1 ..= last`; everything at or before `snapshot_index` has
/// been folded into the state machine and dropped. `entries[j]` has index
/// `snapshot_index + 1 + j`.
#[derive(Default)]
pub struct RaftLog {
    entries: Vec<Entry>,
    term: u64,
    vote: Option<usize>,
    durable: Option<Durable>,
    /// Last index included in a snapshot (0 = nothing compacted).
    snapshot_index: u64,
    snapshot_term: u64,
    /// Opaque state-machine snapshot bytes covering `1..=snapshot_index`.
    snapshot_data: Vec<u8>,
    /// Last I/O error observed by an infallible wrapper method.
    last_error: Option<std::io::Error>,
}

const LOG_FILE: &str = "entries.log";
const META_FILE: &str = "meta";
const SNAP_FILE: &str = "snapshot.bin";

impl RaftLog {
    pub fn new() -> RaftLog {
        RaftLog::default()
    }

    /// Open (or recover) a crash-safe log rooted at `dir`. Rebuilds the in-memory
    /// entries from the WAL (truncating any torn tail before opening for append)
    /// and the term/vote from the CRC-verified meta file, then keeps the segment
    /// open for appends.
    pub fn open_durable(dir: &Path) -> std::io::Result<RaftLog> {
        std::fs::create_dir_all(dir)?;
        let (snapshot_index, snapshot_term, snapshot_data) = read_snapshot(&dir.join(SNAP_FILE))?;
        let log_path = dir.join(LOG_FILE);
        let (mut entries, valid_len) = read_log(&log_path)?;
        if snapshot_index > 0 && entries.iter().any(|e| e.index <= snapshot_index) {
            entries.retain(|e| e.index > snapshot_index);
            rewrite_log(dir, &entries)?;
        } else if log_path.exists() {
            let file_len = std::fs::metadata(&log_path)?.len();
            if file_len > valid_len {
                let f = std::fs::OpenOptions::new().write(true).open(&log_path)?;
                f.set_len(valid_len)?;
                f.sync_all()?;
            }
        }
        let (term, vote) = read_meta(&dir.join(META_FILE))?;
        let existed = log_path.exists();
        let seg = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)?;
        if !existed {
            fsync_dir(dir)?;
        }
        Ok(RaftLog {
            entries,
            term,
            vote,
            durable: Some(Durable {
                dir: dir.to_path_buf(),
                seg,
            }),
            snapshot_index,
            snapshot_term,
            snapshot_data,
            last_error: None,
        })
    }

    /// Inspect the last I/O error recorded by an infallible wrapper method, if any.
    pub fn io_error(&self) -> Option<&std::io::Error> {
        self.last_error.as_ref()
    }

    /// Take and clear the last recorded I/O error, if any.
    pub fn take_io_error(&mut self) -> Option<std::io::Error> {
        self.last_error.take()
    }

    pub(crate) fn record_io_error(&mut self, err: std::io::Error) {
        self.last_error = Some(err);
    }

    /// Last index included in a snapshot (0 = nothing compacted).
    pub fn snapshot_index(&self) -> u64 {
        self.snapshot_index
    }

    /// Term of the last index included in a snapshot (0 if none).
    pub fn snapshot_term(&self) -> u64 {
        self.snapshot_term
    }

    /// Opaque state-machine snapshot bytes covering `1..=snapshot_index`.
    pub fn snapshot_data(&self) -> &[u8] {
        &self.snapshot_data
    }

    /// Vec position of `index`, if it is a live (uncompacted) entry.
    fn pos(&self, index: u64) -> Option<usize> {
        if index <= self.snapshot_index {
            return None;
        }
        let off = (index - self.snapshot_index - 1) as usize;
        (off < self.entries.len()).then_some(off)
    }

    /// Index of the last entry (the snapshot index if the live log is empty).
    pub fn last_index(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.index)
            .unwrap_or(self.snapshot_index)
    }

    /// Term of the last entry (the snapshot term if the live log is empty).
    pub fn last_term(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.term)
            .unwrap_or(self.snapshot_term)
    }

    /// Term of the entry at `index`: 0 before the log, the snapshot term at the
    /// snapshot boundary, the entry's term if live, else 0.
    pub fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            return 0;
        }
        if index == self.snapshot_index {
            return self.snapshot_term;
        }
        self.pos(index).map(|p| self.entries[p].term).unwrap_or(0)
    }

    /// The command at `index`, if it is a live entry.
    pub fn command_at(&self, index: u64) -> Option<&[u8]> {
        self.pos(index).map(|p| self.entries[p].command.as_slice())
    }

    /// All live entries with index >= `from`.
    pub fn entries_from(&self, from: u64) -> Vec<Entry> {
        let start = from.saturating_sub(self.snapshot_index + 1) as usize;
        self.entries.iter().skip(start).cloned().collect()
    }

    /// Discard entries at or before `up_to` (folded into the state machine).
    /// Supports both in-memory and durable logs. No-op if `up_to` is not past
    /// the current snapshot or exceeds the live log. Records any I/O error on
    /// `self.io_error()` instead of panicking.
    pub fn compact(&mut self, up_to: u64) {
        if let Err(err) = self.try_compact(up_to) {
            self.record_io_error(err);
        }
    }

    /// Fallible version of [`compact`], propagating any I/O error without
    /// mutating in-memory state on failure.
    pub fn try_compact(&mut self, up_to: u64) -> std::io::Result<()> {
        if up_to <= self.snapshot_index || up_to > self.last_index() {
            return Ok(());
        }
        let up_to_term = self.term_at(up_to);
        let drop = (up_to - self.snapshot_index) as usize;
        let drop = drop.min(self.entries.len());
        if let Some(d) = &mut self.durable {
            persist_snapshot_and_log(d, up_to, up_to_term, &[], &self.entries[drop..])?;
        }
        self.entries.drain(0..drop);
        self.snapshot_index = up_to;
        self.snapshot_term = up_to_term;
        self.snapshot_data.clear();
        Ok(())
    }

    /// Compact entries `<= up_to` and store the corresponding SM snapshot bytes
    /// (persisting `snapshot.bin` atomically before truncating `entries.log` when
    /// durable). Records any I/O error on `self.io_error()` instead of panicking.
    pub fn compact_with_snapshot(&mut self, up_to: u64, data: Vec<u8>) {
        if let Err(err) = self.try_compact_with_snapshot(up_to, data) {
            self.record_io_error(err);
        }
    }

    /// Fallible version of [`compact_with_snapshot`].
    pub fn try_compact_with_snapshot(&mut self, up_to: u64, data: Vec<u8>) -> std::io::Result<()> {
        if up_to <= self.snapshot_index || up_to > self.last_index() {
            return Ok(());
        }
        let up_to_term = self.term_at(up_to);
        let drop = (up_to - self.snapshot_index) as usize;
        let drop = drop.min(self.entries.len());
        if let Some(d) = &mut self.durable {
            persist_snapshot_and_log(d, up_to, up_to_term, &data, &self.entries[drop..])?;
        }
        self.entries.drain(0..drop);
        self.snapshot_index = up_to;
        self.snapshot_term = up_to_term;
        self.snapshot_data = data;
        Ok(())
    }

    /// Install a snapshot received via `InstallSnapshot` RPC. Retains any live
    /// entries strictly after `last_included_index` only if the existing log
    /// matches `(last_included_index, last_included_term)`; otherwise drops the
    /// entire live log.
    pub fn install_snapshot(
        &mut self,
        last_included_index: u64,
        last_included_term: u64,
        data: Vec<u8>,
    ) -> bool {
        match self.try_install_snapshot(last_included_index, last_included_term, data) {
            Ok(applied) => applied,
            Err(err) => {
                self.record_io_error(err);
                false
            }
        }
    }

    /// Fallible version of [`install_snapshot`].
    pub fn try_install_snapshot(
        &mut self,
        last_included_index: u64,
        last_included_term: u64,
        data: Vec<u8>,
    ) -> std::io::Result<bool> {
        if last_included_index <= self.snapshot_index {
            return Ok(false);
        }
        let retain_from = if self.last_index() >= last_included_index
            && self.term_at(last_included_index) == last_included_term
        {
            (last_included_index - self.snapshot_index) as usize
        } else {
            self.entries.len()
        }
        .min(self.entries.len());

        if let Some(d) = &mut self.durable {
            persist_snapshot_and_log(
                d,
                last_included_index,
                last_included_term,
                &data,
                &self.entries[retain_from..],
            )?;
        }
        self.entries.drain(0..retain_from);
        self.snapshot_index = last_included_index;
        self.snapshot_term = last_included_term;
        self.snapshot_data = data;
        Ok(true)
    }

    /// Append an entry (must be the next index). Records any I/O error on
    /// `self.io_error()` instead of panicking.
    pub fn append(&mut self, e: Entry) {
        if let Err(err) = self.try_append(e) {
            self.record_io_error(err);
        }
    }

    /// Fallible version of [`append`], propagating I/O errors without mutating
    /// in-memory state on failure.
    pub fn try_append(&mut self, e: Entry) -> std::io::Result<()> {
        debug_assert_eq!(
            e.index,
            self.last_index() + 1,
            "log append must be contiguous"
        );
        if e.index != self.last_index() + 1 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "log append must be contiguous",
            ));
        }
        if let Some(d) = &mut self.durable {
            let framed = try_frame_entry(&e)?;
            let prev_len = d.seg.metadata().map(|m| m.len()).ok();
            if let Err(err) = d.seg.write_all(&framed).and_then(|_| d.seg.sync_data()) {
                if let Some(len) = prev_len {
                    let _ = d.seg.set_len(len);
                }
                return Err(err);
            }
        }
        self.entries.push(e);
        Ok(())
    }

    /// Drop all live entries with index >= `index` (conflict truncation).
    /// Records any I/O error on `self.io_error()` instead of panicking.
    pub fn truncate_from(&mut self, index: u64) {
        if let Err(err) = self.try_truncate_from(index) {
            self.record_io_error(err);
        }
    }

    /// Fallible version of [`truncate_from`].
    pub fn try_truncate_from(&mut self, index: u64) -> std::io::Result<()> {
        let keep = (index.saturating_sub(self.snapshot_index + 1) as usize).min(self.entries.len());
        if let Some(d) = &mut self.durable {
            rewrite_log(&d.dir, &self.entries[..keep])?;
            d.seg = std::fs::OpenOptions::new()
                .append(true)
                .open(d.dir.join(LOG_FILE))?;
        }
        self.entries.truncate(keep);
        Ok(())
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    // ---- persistent term/vote ----

    pub fn persist_term_vote(&mut self, term: u64, vote: Option<usize>) {
        if let Err(err) = self.try_persist_term_vote(term, vote) {
            self.record_io_error(err);
        }
    }

    /// Fallible version of [`persist_term_vote`].
    pub fn try_persist_term_vote(&mut self, term: u64, vote: Option<usize>) -> std::io::Result<()> {
        if let Some(d) = &self.durable {
            write_meta(&d.dir, term, vote)?;
        }
        self.term = term;
        self.vote = vote;
        Ok(())
    }

    pub fn persisted_term(&self) -> u64 {
        self.term
    }
    pub fn persisted_vote(&self) -> Option<usize> {
        self.vote
    }
}

// ---- durable-log file format ----

fn fsync_dir(dir: &Path) -> std::io::Result<()> {
    let d = std::fs::File::open(dir)?;
    d.sync_all()
}

fn persist_snapshot_and_log(
    d: &mut Durable,
    snapshot_index: u64,
    snapshot_term: u64,
    snapshot_data: &[u8],
    entries: &[Entry],
) -> std::io::Result<()> {
    write_snapshot(&d.dir, snapshot_index, snapshot_term, snapshot_data)?;
    rewrite_log(&d.dir, entries)?;
    d.seg = std::fs::OpenOptions::new()
        .append(true)
        .open(d.dir.join(LOG_FILE))?;
    Ok(())
}

/// Frame one entry: `[len:u32][crc32:u32][term:u64][index:u64][cmd]`, where the
/// CRC covers `term|index|cmd`. `len` is the byte count following the len field.
fn try_frame_entry(e: &Entry) -> std::io::Result<Vec<u8>> {
    let body_len = 16usize
        .checked_add(e.command.len())
        .and_then(|n| n.checked_add(4))
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "entry too large"))?;
    let mut body = Vec::with_capacity(16 + e.command.len());
    body.extend_from_slice(&e.term.to_le_bytes());
    body.extend_from_slice(&e.index.to_le_bytes());
    body.extend_from_slice(&e.command);
    let crc = crc32fast::hash(&body);
    let mut out = Vec::with_capacity(8 + body.len());
    out.extend_from_slice(&body_len.to_le_bytes()); // crc + body
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

/// Read all framed entries from `path`, stopping cleanly at a torn/short/CRC-bad
/// tail (a crash-truncated final record is not an error). Returns `(entries, valid_len)`.
fn read_log(path: &Path) -> std::io::Result<(Vec<Entry>, u64)> {
    let mut buf = Vec::new();
    match std::fs::File::open(path) {
        Ok(mut f) => {
            f.read_to_end(&mut buf)?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(e) => return Err(e),
    }
    let mut out = Vec::new();
    let mut off = 0usize;
    while off.checked_add(8).is_some_and(|h| h <= buf.len()) {
        let len_bytes: [u8; 4] = buf[off..off + 4]
            .try_into()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "short header"))?;
        let crc_bytes: [u8; 4] = buf[off + 4..off + 8]
            .try_into()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "short crc"))?;
        let len = u32::from_le_bytes(len_bytes) as usize;
        let crc = u32::from_le_bytes(crc_bytes);
        let body_start = off + 8;
        let Some(body_end) = off.checked_add(4).and_then(|x| x.checked_add(len)) else {
            break; // torn/corrupt length
        };
        if len < 4 + 16 || body_end > buf.len() {
            break; // torn tail
        }
        let body = &buf[body_start..body_end];
        if crc32fast::hash(body) != crc {
            break; // corrupt tail
        }
        let term = u64::from_le_bytes(body[0..8].try_into().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "corrupt entry term")
        })?);
        let index = u64::from_le_bytes(body[8..16].try_into().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "corrupt entry index")
        })?);
        let command = body[16..].to_vec();
        out.push(Entry {
            term,
            index,
            command,
        });
        off = body_end;
    }
    Ok((out, off as u64))
}

/// Rewrite the whole log segment from `entries` atomically (tmp + fsync + rename + dir fsync).
fn rewrite_log(dir: &Path, entries: &[Entry]) -> std::io::Result<()> {
    let tmp = dir.join("entries.log.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    for e in entries {
        f.write_all(&try_frame_entry(e)?)?;
    }
    f.sync_all()?;
    std::fs::rename(&tmp, dir.join(LOG_FILE))?;
    fsync_dir(dir)
}

/// Persist `term`/`vote` to the meta file atomically. Format:
/// `[term:u64][has_vote:u8][vote:u64][crc32:u32]`.
fn write_meta(dir: &Path, term: u64, vote: Option<usize>) -> std::io::Result<()> {
    let mut body = Vec::with_capacity(21);
    body.extend_from_slice(&term.to_le_bytes());
    body.push(vote.is_some() as u8);
    body.extend_from_slice(&(vote.unwrap_or(0) as u64).to_le_bytes());
    let crc = crc32fast::hash(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    let tmp = dir.join("meta.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(&body)?;
    f.sync_all()?;
    std::fs::rename(&tmp, dir.join(META_FILE))?;
    fsync_dir(dir)
}

/// Read `term`/`vote` from the meta file (defaults `(0, None)` if absent; errors on corrupt CRC/truncation).
fn read_meta(path: &Path) -> std::io::Result<(u64, Option<usize>)> {
    let mut buf = Vec::new();
    match std::fs::File::open(path) {
        Ok(mut f) => {
            f.read_to_end(&mut buf)?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((0, None)),
        Err(e) => return Err(e),
    }
    if buf.len() != 21 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "corrupt raft meta length",
        ));
    }
    let expected_crc = u32::from_le_bytes(buf[17..21].try_into().map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "corrupt raft meta crc")
    })?);
    if crc32fast::hash(&buf[0..17]) != expected_crc {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "raft meta crc mismatch",
        ));
    }
    let term = u64::from_le_bytes(buf[0..8].try_into().map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "corrupt raft meta term")
    })?);
    let vote = if buf[8] != 0 {
        let raw_vote = u64::from_le_bytes(buf[9..17].try_into().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "corrupt raft meta vote")
        })?);
        let v = usize::try_from(raw_vote).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "raft meta vote overflow")
        })?;
        Some(v)
    } else {
        None
    };
    Ok((term, vote))
}

/// Persist snapshot atomically: `[index:u64][term:u64][crc32:u32][data]`.
fn write_snapshot(dir: &Path, index: u64, term: u64, data: &[u8]) -> std::io::Result<()> {
    let mut header = Vec::with_capacity(20);
    header.extend_from_slice(&index.to_le_bytes());
    header.extend_from_slice(&term.to_le_bytes());
    let mut crc_hasher = crc32fast::Hasher::new();
    crc_hasher.update(&header);
    crc_hasher.update(data);
    let crc = crc_hasher.finalize();
    header.extend_from_slice(&crc.to_le_bytes());
    let tmp = dir.join("snapshot.bin.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(&header)?;
    f.write_all(data)?;
    f.sync_all()?;
    std::fs::rename(&tmp, dir.join(SNAP_FILE))?;
    fsync_dir(dir)
}

/// Read persisted snapshot if present and CRC-valid; absent → `(0, 0, [])`; corrupt → Err.
fn read_snapshot(path: &Path) -> std::io::Result<(u64, u64, Vec<u8>)> {
    let mut buf = Vec::new();
    match std::fs::File::open(path) {
        Ok(mut f) => {
            f.read_to_end(&mut buf)?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((0, 0, Vec::new())),
        Err(e) => return Err(e),
    }
    if buf.len() < 20 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "corrupt raft snapshot length",
        ));
    }
    let index = u64::from_le_bytes(buf[0..8].try_into().map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "corrupt raft snapshot index",
        )
    })?);
    let term = u64::from_le_bytes(buf[8..16].try_into().map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "corrupt raft snapshot term",
        )
    })?);
    let crc = u32::from_le_bytes(buf[16..20].try_into().map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "corrupt raft snapshot crc")
    })?);
    let data = &buf[20..];
    let mut h = crc32fast::Hasher::new();
    h.update(&buf[0..16]);
    h.update(data);
    if h.finalize() != crc {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "raft snapshot crc mismatch",
        ));
    }
    Ok((index, term, data.to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(term: u64, index: u64, c: &[u8]) -> Entry {
        Entry {
            term,
            index,
            command: c.to_vec(),
        }
    }

    #[test]
    fn append_index_term_lookup() {
        let mut l = RaftLog::new();
        assert_eq!(l.last_index(), 0);
        assert_eq!(l.term_at(0), 0);
        l.append(e(1, 1, b"a"));
        l.append(e(1, 2, b"b"));
        l.append(e(2, 3, b"c"));
        assert_eq!(l.last_index(), 3);
        assert_eq!(l.last_term(), 2);
        assert_eq!(l.term_at(2), 1);
        assert_eq!(l.term_at(3), 2);
        assert_eq!(l.term_at(4), 0); // beyond the log
        assert_eq!(l.command_at(3), Some(b"c".as_slice()));
    }

    #[test]
    fn truncate_and_entries_from() {
        let mut l = RaftLog::new();
        for i in 1..=5 {
            l.append(e(1, i, b"x"));
        }
        assert_eq!(l.entries_from(3).len(), 3); // indices 3,4,5
        l.truncate_from(3); // drop 3,4,5
        assert_eq!(l.last_index(), 2);
        assert_eq!(l.entries_from(3).len(), 0);
    }

    #[test]
    fn persist_term_vote_roundtrip() {
        let mut l = RaftLog::new();
        l.persist_term_vote(7, Some(2));
        assert_eq!(l.persisted_term(), 7);
        assert_eq!(l.persisted_vote(), Some(2));
    }
}
