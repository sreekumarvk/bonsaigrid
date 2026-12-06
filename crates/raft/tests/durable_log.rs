//! The durable Raft log survives a restart: entries, conflict truncations, and
//! term/vote all recover, and a torn final record is dropped (not fatal).

use raft::{Entry, RaftLog};
use std::path::PathBuf;

fn tmpdir(name: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!("bonsai-raftlog-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn e(term: u64, index: u64, c: &[u8]) -> Entry {
    Entry {
        term,
        index,
        command: c.to_vec(),
    }
}

#[test]
fn entries_and_term_vote_recover() {
    let dir = tmpdir("recover");
    {
        let mut log = RaftLog::open_durable(&dir).unwrap();
        log.persist_term_vote(3, Some(2));
        log.append(e(1, 1, b"a"));
        log.append(e(1, 2, b"b"));
        log.append(e(2, 3, b"c"));
        log.persist_term_vote(4, Some(1)); // latest vote wins
    }
    // Reopen: everything recovers.
    let log = RaftLog::open_durable(&dir).unwrap();
    assert_eq!(log.last_index(), 3);
    assert_eq!(log.last_term(), 2);
    assert_eq!(log.command_at(3), Some(b"c".as_slice()));
    assert_eq!(log.persisted_term(), 4);
    assert_eq!(log.persisted_vote(), Some(1));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn truncation_persists_across_restart() {
    let dir = tmpdir("truncate");
    {
        let mut log = RaftLog::open_durable(&dir).unwrap();
        for i in 1..=5 {
            log.append(e(1, i, format!("v{i}").as_bytes()));
        }
        log.truncate_from(3); // drop 3,4,5
        log.append(e(2, 3, b"c3")); // conflicting entry at 3
    }
    let log = RaftLog::open_durable(&dir).unwrap();
    assert_eq!(log.last_index(), 3);
    assert_eq!(log.term_at(3), 2);
    assert_eq!(log.command_at(3), Some(b"c3".as_slice()));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn torn_tail_is_dropped() {
    let dir = tmpdir("torn");
    {
        let mut log = RaftLog::open_durable(&dir).unwrap();
        log.append(e(1, 1, b"ok1"));
        log.append(e(1, 2, b"ok2"));
    }
    // Simulate a crash mid-append: append garbage bytes to the segment tail.
    let seg = dir.join("entries.log");
    let mut bytes = std::fs::read(&seg).unwrap();
    bytes.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0x02]); // partial record
    std::fs::write(&seg, &bytes).unwrap();

    let log = RaftLog::open_durable(&dir).unwrap();
    assert_eq!(log.last_index(), 2, "torn tail dropped, intact prefix kept");
    assert_eq!(log.command_at(2), Some(b"ok2".as_slice()));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn torn_tail_truncated_before_subsequent_append() {
    let dir = tmpdir("torn-append");
    {
        let mut log = RaftLog::open_durable(&dir).unwrap();
        log.append(e(1, 1, b"ok1"));
        log.append(e(1, 2, b"ok2"));
    }
    let seg = dir.join("entries.log");
    let mut bytes = std::fs::read(&seg).unwrap();
    bytes.extend_from_slice(&[0xAA, 0xBB, 0xCC, 0xDD, 0x01]); // torn tail
    std::fs::write(&seg, &bytes).unwrap();

    // Reopen (must truncate torn tail before .append(true)), then append entry 3.
    {
        let mut log = RaftLog::open_durable(&dir).unwrap();
        assert_eq!(log.last_index(), 2);
        log.append(e(1, 3, b"ok3"));
    }

    // Reopen again: entry 3 must be recovered cleanly (not masked by torn tail).
    let log = RaftLog::open_durable(&dir).unwrap();
    assert_eq!(log.last_index(), 3);
    assert_eq!(log.command_at(1), Some(b"ok1".as_slice()));
    assert_eq!(log.command_at(2), Some(b"ok2".as_slice()));
    assert_eq!(log.command_at(3), Some(b"ok3".as_slice()));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn meta_and_snapshot_crc_corruption_returns_error() {
    let dir = tmpdir("crc-meta");
    {
        let mut log = RaftLog::open_durable(&dir).unwrap();
        log.persist_term_vote(5, Some(2));
        log.append(e(1, 1, b"a"));
        log.append(e(1, 2, b"b"));
        log.compact_with_snapshot(2, b"snap".to_vec());
    }
    // Corrupt meta CRC.
    let meta = dir.join("meta");
    let mut mbytes = std::fs::read(&meta).unwrap();
    let orig = mbytes.clone();
    mbytes[0] ^= 0x01;
    std::fs::write(&meta, &mbytes).unwrap();
    let err = RaftLog::open_durable(&dir)
        .err()
        .expect("corrupt meta must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    // Restore valid meta, then corrupt snapshot CRC.
    std::fs::write(&meta, &orig).unwrap();
    let snap = dir.join("snapshot.bin");
    let mut sbytes = std::fs::read(&snap).unwrap();
    sbytes[20] ^= 0xFF;
    std::fs::write(&snap, &sbytes).unwrap();
    let err = RaftLog::open_durable(&dir)
        .err()
        .expect("corrupt snapshot must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn durable_compact_persists_across_restart() {
    let dir = tmpdir("durable-compact");
    {
        let mut log = RaftLog::open_durable(&dir).unwrap();
        for i in 1..=5 {
            log.append(e(1, i, format!("v{i}").as_bytes()));
        }
        log.try_compact(3).unwrap();
        assert_eq!(log.snapshot_index(), 3);
        assert_eq!(log.len(), 2);
    }
    let log = RaftLog::open_durable(&dir).unwrap();
    assert_eq!(log.snapshot_index(), 3);
    assert_eq!(log.snapshot_term(), 1);
    assert_eq!(log.len(), 2);
    assert_eq!(log.command_at(4), Some(b"v4".as_slice()));
    assert_eq!(log.command_at(5), Some(b"v5".as_slice()));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn io_errors_propagate_without_panicking() {
    // Removing the backing directory causes atomic rename in persist_term_vote / truncate_from
    // to return Err instead of panicking, leaving in-memory state unchanged.
    let dir = tmpdir("io-err");
    let mut log = RaftLog::open_durable(&dir).unwrap();
    log.persist_term_vote(2, Some(1));
    log.append(e(2, 1, b"x"));
    std::fs::remove_dir_all(&dir).unwrap();

    let res = log.try_persist_term_vote(9, Some(3));
    assert!(res.is_err());
    assert_eq!(log.persisted_term(), 2);
    assert_eq!(log.persisted_vote(), Some(1));

    // Infallible wrapper records error instead of panicking.
    log.persist_term_vote(9, Some(3));
    assert!(log.take_io_error().is_some());
    assert_eq!(log.persisted_term(), 2);
}
