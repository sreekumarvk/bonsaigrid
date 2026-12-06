//! Append-only WAL segment file: append framed records, group-commit fsync,
//! truncate torn tails on reopen, and stream-read records back on recovery.

use crate::record::{RecordType, HEADER, MAX_WAL_RECORD_BYTES};
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};

/// Fsync a directory so newly created, truncated, or renamed entries are durable.
pub(crate) fn fsync_dir(dir: &Path) -> io::Result<()> {
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    File::open(dir)?.sync_all()
}

/// Read up to `buf.len()` bytes; returns `Ok(true)` if `buf` was completely
/// filled, `Ok(false)` if clean EOF occurred at byte 0 or mid-read (`UnexpectedEof`).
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

/// Scan a WAL segment from byte 0, invoking `apply` for every complete CRC-valid
/// record and returning the byte offset of the end of the valid prefix.
fn scan_records(file: File, mut apply: impl FnMut(RecordType, &[u8])) -> io::Result<u64> {
    let mut reader = BufReader::new(file);
    let mut valid_len = 0u64;
    let mut hdr = [0u8; HEADER];
    let mut body = Vec::new();

    loop {
        if !read_exact_or_torn(&mut reader, &mut hdr)? {
            break;
        }
        let body_len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
        if !(2..=MAX_WAL_RECORD_BYTES).contains(&body_len) {
            break;
        }
        body.resize(body_len, 0);
        if !read_exact_or_torn(&mut reader, &mut body)? {
            break;
        }
        if crc32fast::hash(&body) != crc {
            break;
        }
        let Some(rtype) = RecordType::from_u16(u16::from_le_bytes(body[0..2].try_into().unwrap()))
        else {
            break;
        };
        apply(rtype, &body[2..]);
        valid_len = valid_len
            .checked_add((HEADER + body_len) as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "WAL offset overflow"))?;
    }

    Ok(valid_len)
}

/// A single append-only log segment.
pub struct WalSegment {
    file: File,
    path: PathBuf,
    bytes: u64,
}

impl WalSegment {
    /// Open (creating if absent) a segment for appending, truncating any torn or
    /// corrupt tail before opening in append mode.
    pub fn open(path: &Path) -> io::Result<WalSegment> {
        let existed = path.exists();
        let rw = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let file_len = rw.metadata()?.len();
        let valid_len = if file_len > 0 {
            scan_records(rw.try_clone()?, |_, _| {})?
        } else {
            0
        };
        if valid_len < file_len {
            rw.set_len(valid_len)?;
            rw.sync_all()?;
        }
        drop(rw);

        if !existed || valid_len < file_len {
            if let Some(parent) = path.parent() {
                fsync_dir(parent)?;
            }
        }

        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(WalSegment {
            file,
            path: path.to_path_buf(),
            bytes: valid_len,
        })
    }

    /// Append already-framed record bytes (does not fsync).
    pub fn append(&mut self, framed: &[u8]) -> io::Result<()> {
        self.file.write_all(framed)?;
        self.bytes += framed.len() as u64;
        Ok(())
    }

    /// Durably flush everything appended so far.
    pub fn fsync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    /// Bytes written to this segment.
    pub fn len(&self) -> u64 {
        self.bytes
    }
    pub fn is_empty(&self) -> bool {
        self.bytes == 0
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Read every complete record in the segment at `path`, in order, invoking
/// `apply(rtype, payload)`. A torn/partial final record (from a crash mid-write)
/// terminates the read cleanly and is NOT an error.
pub fn read_segment(path: &Path, apply: impl FnMut(RecordType, &[u8])) -> io::Result<()> {
    let f = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let _ = scan_records(f, apply)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{encode_map_put, parse_map_put};

    fn tmp(name: &str) -> PathBuf {
        let mut d = std::env::temp_dir();
        d.push(format!("bonsai-wal-test-{}-{}", std::process::id(), name));
        let _ = std::fs::remove_file(&d);
        d
    }

    #[test]
    fn append_read_roundtrip() {
        let path = tmp("roundtrip");
        let mut seg = WalSegment::open(&path).unwrap();
        let mut a = Vec::new();
        encode_map_put(&mut a, 1, 0, "m", b"a", b"1");
        let mut b = Vec::new();
        encode_map_put(&mut b, 2, 0, "m", b"b", b"2");
        seg.append(&a).unwrap();
        seg.append(&b).unwrap();
        seg.fsync().unwrap();

        let mut keys = Vec::new();
        read_segment(&path, |_t, p| {
            keys.push(parse_map_put(p).unwrap().key.to_vec())
        })
        .unwrap();
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn torn_tail_truncated_on_reopen_so_subsequent_appends_survive() {
        let path = tmp("torn");
        let mut seg = WalSegment::open(&path).unwrap();
        let mut a = Vec::new();
        encode_map_put(&mut a, 1, 0, "m", b"a", b"1");
        let mut b = Vec::new();
        encode_map_put(&mut b, 2, 0, "m", b"b", b"2");
        seg.append(&a).unwrap();
        seg.append(&b).unwrap();
        seg.fsync().unwrap();
        drop(seg);

        // Simulate a crash mid-write of the second record.
        let full = std::fs::metadata(&path).unwrap().len();
        let f = OpenOptions::new().write(true).open(&path).unwrap();
        f.set_len(full - 3).unwrap();
        drop(f);

        // Reopening must truncate the torn tail so new appends stay readable!
        let mut seg2 = WalSegment::open(&path).unwrap();
        assert_eq!(seg2.len(), a.len() as u64);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), a.len() as u64);

        let mut c = Vec::new();
        encode_map_put(&mut c, 3, 0, "m", b"c", b"3");
        seg2.append(&c).unwrap();
        seg2.fsync().unwrap();
        drop(seg2);

        let mut keys = Vec::new();
        read_segment(&path, |_t, p| {
            keys.push(parse_map_put(p).unwrap().key.to_vec())
        })
        .unwrap();
        assert_eq!(
            keys,
            vec![b"a".to_vec(), b"c".to_vec()],
            "intact first record and post-reopen append both survive"
        );
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn open_propagates_io_error_for_missing_parent_dir() {
        let path = PathBuf::from("/nonexistent/bonsai/wal/dir/wal.1");
        assert!(WalSegment::open(&path).is_err());
    }
}
