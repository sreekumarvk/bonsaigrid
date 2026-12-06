//! Local durability for the in-memory store: a write-ahead log + periodic
//! snapshot + recovery on restart (Hazelcast's Hot Restart Store).
//!
//! Pure I/O + codecs; the persistence *thread* and its MPSC wiring live in the
//! server crate. Recovery applies records via the store's HLC-stamp-guarded
//! `recover_*` methods so stale WAL records cannot overwrite newer snapshot
//! state, and TTLs/aux stamps are preserved.

pub mod record;
pub mod snapshot;
pub mod wal;

use record::{parse_aux_state, parse_map_clear, parse_map_put, parse_map_remove, RecordType};
use std::io;
use std::path::{Path, PathBuf};
use store::Store;

/// WAL segment file name prefix (`wal.<n>`).
pub const WAL_PREFIX: &str = "wal.";
/// Snapshot file name prefix (`snapshot.<n>`).
pub const SNAPSHOT_PREFIX: &str = "snapshot.";

/// Durability posture (`BONSAI_PERSISTENCE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Durability {
    /// Persistence disabled.
    None,
    /// WAL appended and fsync'd off the hot path; ack does not wait.
    Async,
    /// Client ack deferred until the record is fsync'd.
    Sync,
}

impl Durability {
    pub fn parse(s: &str) -> Durability {
        match s.to_ascii_lowercase().as_str() {
            "async" => Durability::Async,
            "sync" => Durability::Sync,
            _ => Durability::None,
        }
    }
    pub fn enabled(self) -> bool {
        self != Durability::None
    }
}

/// The numeric suffix of files named `<prefix><n>` in `dir`, sorted ascending.
fn numbered(dir: &Path, prefix: &str) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    let rd = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e),
    };
    for entry in rd {
        let e = entry?;
        if !e.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        let name = e.file_name();
        let name = name.to_string_lossy();
        if let Some(rest) = name.strip_prefix(prefix) {
            if let Ok(n) = rest.parse::<u64>() {
                out.push((n, e.path()));
            }
        }
    }
    out.sort_by_key(|(n, _)| *n);
    Ok(out)
}

/// The highest generation number in use across WAL segments and snapshots in
/// `dir` (0 if none). The persistence thread starts a new segment at
/// `latest_generation(dir) + 1` so it never appends to an already-replayed file.
pub fn latest_generation(dir: &Path) -> u64 {
    let w = numbered(dir, WAL_PREFIX)
        .ok()
        .and_then(|v| v.last().map(|(n, _)| *n))
        .unwrap_or(0);
    let s = numbered(dir, SNAPSHOT_PREFIX)
        .ok()
        .and_then(|v| v.last().map(|(n, _)| *n))
        .unwrap_or(0);
    w.max(s)
}

/// Delete WAL segments and snapshots with a generation strictly below `keep`,
/// and fsync the directory if any files were removed.
pub fn prune_below(dir: &Path, keep: u64) -> io::Result<()> {
    let mut removed = false;
    for prefix in [WAL_PREFIX, SNAPSHOT_PREFIX] {
        for (n, path) in numbered(dir, prefix)? {
            if n < keep {
                match std::fs::remove_file(&path) {
                    Ok(()) => removed = true,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
        }
    }
    if removed {
        wal::fsync_dir(dir)?;
    }
    Ok(())
}

/// Recover `store` from `dir`: load the newest snapshot, then replay every WAL
/// segment at or after its generation in order using HLC stamp checks.
/// Missing dir -> Ok (fresh start).
pub fn recover(dir: &Path, store: &Store) -> io::Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    let snaps = numbered(dir, SNAPSHOT_PREFIX)?;
    let snapshot_gen = snaps.last().map(|(n, _)| *n).unwrap_or(0);
    let mut aux_stamps = if let Some((_, path)) = snaps.last() {
        snapshot::load_snapshot_with_aux_stamps(path, store)?
    } else {
        std::collections::HashMap::new()
    };

    for (n, path) in numbered(dir, WAL_PREFIX)? {
        if n < snapshot_gen {
            continue; // superseded by the snapshot
        }
        wal::read_segment(&path, |rtype, payload| match rtype {
            RecordType::MapPut => {
                if let Some(mp) = parse_map_put(payload) {
                    store.recover_put(mp.map, mp.key, mp.value, mp.ttl_ms, mp.stamp);
                }
            }
            RecordType::MapRemove => {
                if let Some(mr) = parse_map_remove(payload) {
                    store.recover_remove(mr.map, mr.key, mr.stamp);
                }
            }
            RecordType::MapClear => {
                if let Some(mc) = parse_map_clear(payload) {
                    // Preserve any entries already loaded from a newer snapshot/WAL
                    // whose stamp strictly exceeds this clear's stamp.
                    let newer: Vec<_> = store
                        .all_entries_with_ttl()
                        .into_iter()
                        .filter(|(m, _, _, _, s)| m == mc.map && *s > mc.stamp)
                        .collect();
                    store.recover_clear(mc.map, mc.stamp);
                    for (m, k, v, ttl, s) in newer {
                        store.recover_put(&m, &k, &v, ttl, s);
                    }
                }
            }
            RecordType::AuxState => {
                if let Some(a) = parse_aux_state(payload) {
                    let key = (a.kind, a.name.to_string());
                    let prev = aux_stamps.get(&key).copied().unwrap_or(0);
                    if prev > 0 && a.stamp <= prev {
                        return;
                    }
                    store.observe_stamp(a.stamp);
                    store.install_aux(a.kind, a.name, a.state);
                    aux_stamps.insert(key, a.stamp);
                }
            }
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durability_parse() {
        assert_eq!(Durability::parse("none"), Durability::None);
        assert_eq!(Durability::parse("Async"), Durability::Async);
        assert_eq!(Durability::parse("SYNC"), Durability::Sync);
        assert_eq!(Durability::parse("x"), Durability::None);
        assert!(Durability::Async.enabled());
        assert!(!Durability::None.enabled());
    }
}
