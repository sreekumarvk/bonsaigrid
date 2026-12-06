//! Sectioned, streaming, CRC32-verified snapshot writer and reader.
//!
//! Format (v2):
//! - Header: `[magic: "BSNP" (4B)][version: u16 (2)]`
//! - Sections (0 or more): `[type: u16][len: u64][body: len bytes]`
//!   - `SECTION_MAP_ENTRIES (1)`: `[count: u64]` followed by `count` entries of
//!     `[map: u32+bytes][key: u32+bytes][val: u32+bytes][expire_at_ms: u64][stamp: u64]`
//!   - `SECTION_AUX (2)`: `[count: u64]` followed by `count` entries of
//!     `[kind: u8][stamp: u64][name: u32+bytes][state: u32+bytes]`
//!   - Unknown section types are skipped cleanly via `len: u64`.
//! - Trailer: `[SECTION_END: u16 (0)][crc32: u32]` where `crc32` covers all bytes
//!   from byte 0 through `SECTION_END`.
//!
//! Installed atomically: streamed to `path.tmp`, `sync_all()`, renamed over
//! `path`, then parent directory fsynced.

use crate::wal::fsync_dir;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use store::Store;

const MAGIC: &[u8; 4] = b"BSNP";
const VERSION: u16 = 2;
const SECTION_END: u16 = 0;
const SECTION_MAP_ENTRIES: u16 = 1;
const SECTION_AUX: u16 = 2;

/// Maximum allowed single blob length inside a snapshot (64 MiB).
const MAX_SNAPSHOT_BLOB_BYTES: usize = 64 * 1024 * 1024;

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

struct CrcWriter<W: Write> {
    inner: W,
    hasher: crc32fast::Hasher,
}

impl<W: Write> CrcWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: crc32fast::Hasher::new(),
        }
    }

    fn write_all_hashed(&mut self, buf: &[u8]) -> io::Result<()> {
        self.hasher.update(buf);
        self.inner.write_all(buf)
    }

    fn write_u8(&mut self, v: u8) -> io::Result<()> {
        self.write_all_hashed(&[v])
    }

    fn write_u16(&mut self, v: u16) -> io::Result<()> {
        self.write_all_hashed(&v.to_le_bytes())
    }

    fn write_u32(&mut self, v: u32) -> io::Result<()> {
        self.write_all_hashed(&v.to_le_bytes())
    }

    fn write_u64(&mut self, v: u64) -> io::Result<()> {
        self.write_all_hashed(&v.to_le_bytes())
    }

    fn write_blob(&mut self, b: &[u8]) -> io::Result<()> {
        let len = u32::try_from(b.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "snapshot blob exceeds u32")
        })?;
        self.write_u32(len)?;
        self.write_all_hashed(b)
    }

    fn finish(mut self) -> io::Result<W> {
        let crc = self.hasher.finalize();
        self.inner.write_all(&crc.to_le_bytes())?;
        self.inner.flush()?;
        Ok(self.inner)
    }
}

struct CrcReader<R: Read> {
    inner: R,
    hasher: crc32fast::Hasher,
}

impl<R: Read> CrcReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: crc32fast::Hasher::new(),
        }
    }

    fn read_exact_hashed(&mut self, buf: &mut [u8]) -> io::Result<()> {
        self.inner.read_exact(buf).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(io::ErrorKind::InvalidData, "truncated snapshot")
            } else {
                e
            }
        })?;
        self.hasher.update(buf);
        Ok(())
    }

    fn read_u8(&mut self) -> io::Result<u8> {
        let mut b = [0u8; 1];
        self.read_exact_hashed(&mut b)?;
        Ok(b[0])
    }

    fn read_u16(&mut self) -> io::Result<u16> {
        let mut b = [0u8; 2];
        self.read_exact_hashed(&mut b)?;
        Ok(u16::from_le_bytes(b))
    }

    fn read_u32(&mut self) -> io::Result<u32> {
        let mut b = [0u8; 4];
        self.read_exact_hashed(&mut b)?;
        Ok(u32::from_le_bytes(b))
    }

    fn read_u64(&mut self) -> io::Result<u64> {
        let mut b = [0u8; 8];
        self.read_exact_hashed(&mut b)?;
        Ok(u64::from_le_bytes(b))
    }

    fn read_blob(&mut self, remaining: &mut u64) -> io::Result<Vec<u8>> {
        if *remaining < 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated snapshot blob header",
            ));
        }
        let len = self.read_u32()? as usize;
        *remaining -= 4;
        if len > MAX_SNAPSHOT_BLOB_BYTES || (len as u64) > *remaining {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot blob length exceeds bounds",
            ));
        }
        let mut buf = vec![0u8; len];
        self.read_exact_hashed(&mut buf)?;
        *remaining -= len as u64;
        Ok(buf)
    }

    fn skip_exact(&mut self, mut len: u64) -> io::Result<()> {
        let mut scratch = [0u8; 8192];
        while len > 0 {
            let chunk = len.min(scratch.len() as u64) as usize;
            self.read_exact_hashed(&mut scratch[..chunk])?;
            len -= chunk as u64;
        }
        Ok(())
    }

    fn verify_trailer(mut self) -> io::Result<()> {
        let actual = self.hasher.finalize();
        let mut crc_buf = [0u8; 4];
        self.inner.read_exact(&mut crc_buf).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(io::ErrorKind::InvalidData, "missing snapshot CRC trailer")
            } else {
                e
            }
        })?;
        let expected = u32::from_le_bytes(crc_buf);
        if actual != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot CRC mismatch: expected {expected:#x}, got {actual:#x}"),
            ));
        }
        let mut extra = [0u8; 1];
        if self.inner.read(&mut extra)? != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "trailing bytes after snapshot trailer",
            ));
        }
        Ok(())
    }
}

/// Write a streaming, CRC32-verified snapshot of `store` to `path` (atomically
/// via `path.tmp` + `sync_all` + rename + `fsync_dir`).
pub fn write_snapshot(path: &Path, store: &Store) -> io::Result<()> {
    // Capture the HLC stamp BEFORE reading aux structures so any concurrent aux
    // mutation not reflected in this snapshot receives a strictly larger stamp
    // and replays cleanly on recovery.
    let aux_stamp = store.next_stamp();
    let now_unix_ms = wall_ms();
    let entries = store.all_entries_with_ttl();
    let aux = store.all_aux();

    let tmp = path.with_extension("tmp");
    let write_res = (|| -> io::Result<()> {
        let file = File::create(&tmp)?;
        let mut w = CrcWriter::new(BufWriter::new(file));

        w.write_all_hashed(MAGIC)?;
        w.write_u16(VERSION)?;

        // Section: MapEntries (count + entries).
        let mut map_sec_len = 8u64;
        for (map, key, val, _, _) in &entries {
            map_sec_len = map_sec_len
                .checked_add(4 + map.len() as u64)
                .and_then(|x| x.checked_add(4 + key.len() as u64))
                .and_then(|x| x.checked_add(4 + val.len() as u64))
                .and_then(|x| x.checked_add(16))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "snapshot section size overflow",
                    )
                })?;
        }
        w.write_u16(SECTION_MAP_ENTRIES)?;
        w.write_u64(map_sec_len)?;
        w.write_u64(entries.len() as u64)?;
        for (map, key, value, ttl_ms, stamp) in &entries {
            let expire_at_ms = if *ttl_ms > 0 {
                now_unix_ms.saturating_add(*ttl_ms).max(1)
            } else {
                0
            };
            w.write_blob(map.as_bytes())?;
            w.write_blob(key)?;
            w.write_blob(value)?;
            w.write_u64(expire_at_ms)?;
            w.write_u64(*stamp)?;
        }

        // Section: Aux (count + aux structures with stamp).
        let mut aux_sec_len = 8u64;
        for (_, name, state) in &aux {
            aux_sec_len = aux_sec_len
                .checked_add(1 + 8 + 4 + name.len() as u64 + 4 + state.len() as u64)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "snapshot aux size overflow")
                })?;
        }
        w.write_u16(SECTION_AUX)?;
        w.write_u64(aux_sec_len)?;
        w.write_u64(aux.len() as u64)?;
        for (kind, name, state) in &aux {
            w.write_u8(*kind)?;
            w.write_u64(aux_stamp)?;
            w.write_blob(name.as_bytes())?;
            w.write_blob(state)?;
        }

        w.write_u16(SECTION_END)?;
        let bw = w.finish()?;
        let file = bw.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }

    fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        fsync_dir(parent)?;
    }
    Ok(())
}

/// Load a snapshot from `path` into `store`. Missing file -> Ok (nothing to do).
pub fn load_snapshot(path: &Path, store: &Store) -> io::Result<()> {
    load_snapshot_with_aux_stamps(path, store).map(|_| ())
}

/// Load a snapshot from `path` into `store`, returning the HLC stamp recorded
/// for each `(aux_kind, aux_name)` entry so WAL recovery can ignore stale aux
/// records.
pub fn load_snapshot_with_aux_stamps(
    path: &Path,
    store: &Store,
) -> io::Result<HashMap<(u8, String), u64>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(e) => return Err(e),
    };
    let mut r = CrcReader::new(BufReader::new(file));

    let mut magic = [0u8; 4];
    r.read_exact_hashed(&mut magic)?;
    if &magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad snapshot magic",
        ));
    }
    let version = r.read_u16()?;
    if version != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported snapshot version {version}"),
        ));
    }

    let load_unix_ms = wall_ms();
    let mut aux_stamps = HashMap::new();

    loop {
        let stype = r.read_u16()?;
        if stype == SECTION_END {
            break;
        }
        let slen = r.read_u64()?;
        match stype {
            SECTION_MAP_ENTRIES => load_map_entries(&mut r, slen, load_unix_ms, store)?,
            SECTION_AUX => load_aux(&mut r, slen, store, &mut aux_stamps)?,
            _ => r.skip_exact(slen)?,
        }
    }

    r.verify_trailer()?;
    Ok(aux_stamps)
}

fn load_map_entries<R: Read>(
    r: &mut CrcReader<R>,
    slen: u64,
    load_unix_ms: u64,
    store: &Store,
) -> io::Result<()> {
    if slen < 8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "truncated map entries section",
        ));
    }
    let count = r.read_u64()?;
    let mut remaining = slen - 8;
    // Minimum per entry: 4+4+4+8+8 = 28 bytes.
    if count.saturating_mul(28) > remaining {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "map entry count exceeds section length",
        ));
    }
    for _ in 0..count {
        let map_bytes = r.read_blob(&mut remaining)?;
        let key = r.read_blob(&mut remaining)?;
        let value = r.read_blob(&mut remaining)?;
        if remaining < 16 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated map entry footer",
            ));
        }
        let expire_at_ms = r.read_u64()?;
        let stamp = r.read_u64()?;
        remaining -= 16;

        let map = std::str::from_utf8(&map_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid UTF-8 map name"))?;
        store.observe_stamp(stamp);
        if expire_at_ms == 0 {
            store.recover_put(map, &key, &value, 0, stamp);
        } else if load_unix_ms < expire_at_ms {
            let ttl_ms = (expire_at_ms - load_unix_ms).max(1);
            store.recover_put(map, &key, &value, ttl_ms, stamp);
        }
    }
    if remaining != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes in map entries section",
        ));
    }
    Ok(())
}

fn load_aux<R: Read>(
    r: &mut CrcReader<R>,
    slen: u64,
    store: &Store,
    aux_stamps: &mut HashMap<(u8, String), u64>,
) -> io::Result<()> {
    if slen < 8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "truncated aux section",
        ));
    }
    let count = r.read_u64()?;
    let mut remaining = slen - 8;
    // Minimum per entry: kind(1) + stamp(8) + name_len(4) + state_len(4) = 17 bytes.
    if count.saturating_mul(17) > remaining {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "aux entry count exceeds section length",
        ));
    }
    for _ in 0..count {
        if remaining < 9 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated aux entry header",
            ));
        }
        let kind = r.read_u8()?;
        let stamp = r.read_u64()?;
        remaining -= 9;
        let name_bytes = r.read_blob(&mut remaining)?;
        let state = r.read_blob(&mut remaining)?;
        let name = std::str::from_utf8(&name_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid UTF-8 aux name"))?;
        store.observe_stamp(stamp);
        store.install_aux(kind, name, &state);
        aux_stamps
            .entry((kind, name.to_string()))
            .and_modify(|s| *s = (*s).max(stamp))
            .or_insert(stamp);
    }
    if remaining != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes in aux section",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> std::path::PathBuf {
        let mut d = std::env::temp_dir();
        d.push(format!("bonsai-snap-{}-{}", std::process::id(), name));
        let _ = std::fs::remove_file(&d);
        d
    }

    #[test]
    fn snapshot_roundtrip_and_atomic() {
        let path = tmp("rt");
        let src = Store::new();
        src.put("a", b"k1".to_vec(), b"v1".to_vec());
        src.put("a", b"k2".to_vec(), b"v2".to_vec());
        src.put("b", b"k3".to_vec(), b"v3".to_vec());
        src.put_ttl("a", b"ttl".to_vec(), b"tv".to_vec(), 60_000);
        src.hll_add("h1", 12345);
        src.flake_batch("f1", 5);
        write_snapshot(&path, &src).unwrap();
        assert!(
            !path.with_extension("tmp").exists(),
            "tmp removed after rename"
        );

        let dst = Store::new();
        let aux_stamps = load_snapshot_with_aux_stamps(&path, &dst).unwrap();
        assert_eq!(dst.get("a", b"k1"), Some(b"v1".to_vec()));
        assert_eq!(dst.get("a", b"k2"), Some(b"v2".to_vec()));
        assert_eq!(dst.get("b", b"k3"), Some(b"v3".to_vec()));
        assert_eq!(dst.get("a", b"ttl"), Some(b"tv".to_vec()));
        assert!(dst.hll_estimate("h1") >= 1);
        assert_eq!(dst.flake_batch("f1", 1).0, 6);
        assert!(aux_stamps.contains_key(&(store::AUX_HLL, "h1".to_string())));
        assert!(aux_stamps.contains_key(&(store::AUX_FLAKE, "f1".to_string())));
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn rejects_corrupt_crc_truncation_and_bad_version() {
        let path = tmp("corrupt");
        let src = Store::new();
        src.put("m", b"k".to_vec(), b"v".to_vec());
        write_snapshot(&path, &src).unwrap();
        let orig = std::fs::read(&path).unwrap();

        // 1) Bad version
        let mut bad_ver = orig.clone();
        bad_ver[4..6].copy_from_slice(&99u16.to_le_bytes());
        std::fs::write(&path, &bad_ver).unwrap();
        assert_eq!(
            load_snapshot(&path, &Store::new()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        // 2) Bit flip inside payload -> CRC mismatch
        let mut bad_crc = orig.clone();
        bad_crc[20] ^= 0x55;
        std::fs::write(&path, &bad_crc).unwrap();
        assert_eq!(
            load_snapshot(&path, &Store::new()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        // 3) Truncated file
        let trunc = &orig[..orig.len() - 5];
        std::fs::write(&path, trunc).unwrap();
        assert_eq!(
            load_snapshot(&path, &Store::new()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        // 4) Trailing garbage
        let mut extra = orig;
        extra.push(0xAA);
        std::fs::write(&path, &extra).unwrap();
        assert_eq!(
            load_snapshot(&path, &Store::new()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        std::fs::remove_file(&path).ok();
    }
}
