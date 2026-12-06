//! Built-in zero-external-infra `MapStore` / `MapLoader` backends and
//! write-through / batched write-behind runtime wrapper.
//!
//! Backends:
//! - [`FilesystemMapStore`]: durable append-only JSONL log with hex-encoded
//!   keys/values, torn-tail tolerance on recovery, and atomic compaction.
//! - [`PostgresMapStore`]: `postgres::Client`-backed table store with strict
//!   SQL identifier validation and transactional `store_all` / `delete_all`.
//! - [`WriteBehindMapStore`]: wraps any `Arc<dyn store::MapStore>` to provide
//!   synchronous `write-through` (`write_delay_ms == 0`) or off-hot-path batched
//!   coalescing `write-behind` (`write_delay_ms >= 1`) with a `staged` +
//!   `inflight` overlay on `load` / `load_all` / `load_all_keys` so evicted or
//!   deleted keys never return stale data or resurrect.

use postgres::{Client, NoTls};
use std::collections::{HashMap, HashSet, VecDeque};
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::Duration;
use store::mapstore::{MapLoader, MapStore};

pub type BoxError = Box<dyn Error + Send + Sync>;

/// Supported built-in `MapStore` backend kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MapStoreKind {
    Filesystem,
    Postgres,
}

impl MapStoreKind {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "filesystem" | "jsonl" | "fs" => Ok(Self::Filesystem),
            "postgres" | "jdbc" => Ok(Self::Postgres),
            other => Err(format!(
                "unsupported map store kind '{other}' (expected 'filesystem' or 'postgres')"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Filesystem => "filesystem",
            Self::Postgres => "postgres",
        }
    }
}

/// Write mode for a configured `MapStore`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum WriteMode {
    #[default]
    WriteThrough,
    WriteBehind,
}

impl WriteMode {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "write-through" | "write_through" | "writethrough" => Ok(Self::WriteThrough),
            "write-behind" | "write_behind" | "writebehind" => Ok(Self::WriteBehind),
            other => Err(format!(
                "invalid write_mode '{other}' (expected 'write-through' or 'write-behind')"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::WriteThrough => "write-through",
            Self::WriteBehind => "write-behind",
        }
    }
}

/// Startup preload behavior for a configured `MapStore`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum InitialLoadMode {
    #[default]
    Eager,
    Lazy,
}

impl InitialLoadMode {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "eager" => Ok(Self::Eager),
            "lazy" => Ok(Self::Lazy),
            other => Err(format!(
                "invalid initial_load_mode '{other}' (expected 'eager' or 'lazy')"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Eager => "eager",
            Self::Lazy => "lazy",
        }
    }
}

/// Configuration for a single `[map_stores.<name>]` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MapStoreConfig {
    pub map_name: String,
    pub enabled: bool,
    pub kind: MapStoreKind,
    pub path: Option<PathBuf>,
    pub conn_str: Option<String>,
    pub table: Option<String>,
    pub key_column: String,
    pub value_column: String,
    pub write_mode: WriteMode,
    pub write_delay_ms: u64,
    pub write_batch_size: usize,
    pub write_coalescing: bool,
    pub load_on_miss: bool,
    pub initial_load_mode: InitialLoadMode,
}

impl MapStoreConfig {
    pub fn filesystem(map_name: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            map_name: map_name.into(),
            enabled: true,
            kind: MapStoreKind::Filesystem,
            path: Some(path.into()),
            conn_str: None,
            table: None,
            key_column: "k".to_string(),
            value_column: "v".to_string(),
            write_mode: WriteMode::WriteThrough,
            write_delay_ms: 0,
            write_batch_size: 64,
            write_coalescing: true,
            load_on_miss: true,
            initial_load_mode: InitialLoadMode::Eager,
        }
    }

    pub fn postgres(map_name: impl Into<String>, conn_str: impl Into<String>) -> Self {
        Self {
            map_name: map_name.into(),
            enabled: true,
            kind: MapStoreKind::Postgres,
            path: None,
            conn_str: Some(conn_str.into()),
            table: None,
            key_column: "k".to_string(),
            value_column: "v".to_string(),
            write_mode: WriteMode::WriteThrough,
            write_delay_ms: 0,
            write_batch_size: 64,
            write_coalescing: true,
            load_on_miss: true,
            initial_load_mode: InitialLoadMode::Eager,
        }
    }

    /// Resolved PostgreSQL table name (explicit `table` or sanitized `map_name`).
    pub fn effective_table(&self) -> String {
        self.table
            .clone()
            .unwrap_or_else(|| sanitize_identifier(&self.map_name))
    }

    /// Validate all fields and invariants, returning a descriptive error on failure.
    pub fn validate(&self) -> Result<(), String> {
        if self.map_name.trim().is_empty() {
            return Err("map_store map_name must not be empty".into());
        }
        if self.write_batch_size == 0 {
            return Err(format!(
                "map_stores.{}: write_batch_size must be >= 1",
                self.map_name
            ));
        }
        match self.write_mode {
            WriteMode::WriteThrough => {
                if self.write_delay_ms != 0 {
                    return Err(format!(
                        "map_stores.{}: write_delay_ms must be 0 when write_mode is write-through",
                        self.map_name
                    ));
                }
            }
            WriteMode::WriteBehind => {
                if self.write_delay_ms == 0 {
                    return Err(format!(
                        "map_stores.{}: write_delay_ms must be >= 1 when write_mode is write-behind",
                        self.map_name
                    ));
                }
            }
        }
        match self.kind {
            MapStoreKind::Filesystem => {
                let Some(p) = &self.path else {
                    return Err(format!(
                        "map_stores.{}: path is required for filesystem map store",
                        self.map_name
                    ));
                };
                if p.as_os_str().is_empty() {
                    return Err(format!(
                        "map_stores.{}: path must not be empty",
                        self.map_name
                    ));
                }
            }
            MapStoreKind::Postgres => {
                let Some(cs) = &self.conn_str else {
                    return Err(format!(
                        "map_stores.{}: conn_str is required for postgres map store",
                        self.map_name
                    ));
                };
                if cs.trim().is_empty() {
                    return Err(format!(
                        "map_stores.{}: conn_str must not be empty",
                        self.map_name
                    ));
                }
                let table = self.effective_table();
                validate_identifier(&table).map_err(|e| {
                    format!("map_stores.{}: invalid table name: {e}", self.map_name)
                })?;
                validate_identifier(&self.key_column).map_err(|e| {
                    format!("map_stores.{}: invalid key_column: {e}", self.map_name)
                })?;
                validate_identifier(&self.value_column).map_err(|e| {
                    format!("map_stores.{}: invalid value_column: {e}", self.map_name)
                })?;
                if self.key_column == self.value_column {
                    return Err(format!(
                        "map_stores.{}: key_column and value_column must be distinct",
                        self.map_name
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Open a configured backend wrapped in [`WriteBehindMapStore`].
pub fn open_configured(cfg: &MapStoreConfig) -> Result<Arc<WriteBehindMapStore>, String> {
    cfg.validate()?;
    let inner: Arc<dyn MapStore> = match cfg.kind {
        MapStoreKind::Filesystem => {
            let path = cfg
                .path
                .as_deref()
                .ok_or_else(|| "missing filesystem path".to_string())?;
            let fs_store = FilesystemMapStore::open_for_map(path, &cfg.map_name)
                .map_err(|e| format!("failed to open filesystem map store: {e}"))?;
            Arc::new(fs_store)
        }
        MapStoreKind::Postgres => {
            let conn_str = cfg
                .conn_str
                .as_deref()
                .ok_or_else(|| "missing postgres conn_str".to_string())?;
            let table = cfg.effective_table();
            let pg_store =
                PostgresMapStore::connect(conn_str, &table, &cfg.key_column, &cfg.value_column)?;
            Arc::new(pg_store)
        }
    };
    Ok(Arc::new(WriteBehindMapStore::new(
        inner,
        cfg.write_delay_ms,
        cfg.write_batch_size,
        cfg.write_coalescing,
        cfg.load_on_miss,
    )))
}

// =============================================================================
// FilesystemMapStore (durable JSONL with hex-encoded keys/values)
// =============================================================================

const COMPACT_MIN_LINES: usize = 256;

struct FsLog {
    file: File,
    total_lines: usize,
}

/// Zero-external-infra durable JSONL `MapStore`.
///
/// Record line formats:
/// - Put: `{"op":"put","k":"<hex>","v":"<hex>"}`
/// - Delete: `{"op":"del","k":"<hex>"}`
pub struct FilesystemMapStore {
    path: PathBuf,
    index: RwLock<HashMap<Vec<u8>, Vec<u8>>>,
    log: Mutex<FsLog>,
}

impl FilesystemMapStore {
    /// Open a JSONL `MapStore` at `path` (if `path` is an existing directory or
    /// ends with a path separator, stores `<dir>/default.jsonl`).
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_for_map(path, "default")
    }

    /// Open a JSONL `MapStore` at `path`; if `path` is a directory (or ends with
    /// `/` or `\`), stores `<dir>/<sanitized_map>.jsonl`.
    pub fn open_for_map(path: impl AsRef<Path>, map_name: &str) -> io::Result<Self> {
        let p = path.as_ref();
        let raw = p.to_string_lossy();
        let file_path = if p.is_dir() || raw.ends_with('/') || raw.ends_with('\\') {
            let fname = format!("{}.jsonl", sanitize_filename(map_name));
            p.join(fname)
        } else {
            p.to_path_buf()
        };

        if let Some(parent) = file_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let mut entries = HashMap::new();
        let mut total_lines = 0usize;
        let mut valid_end_offset = 0u64;
        let mut needs_truncate = false;
        let mut needs_trailing_newline = false;

        if file_path.exists() {
            let file = OpenOptions::new().read(true).open(&file_path)?;
            let file_len = file.metadata()?.len();
            let mut reader = BufReader::new(file);
            let mut buf = Vec::new();
            let mut offset = 0u64;
            loop {
                buf.clear();
                let n = reader.read_until(b'\n', &mut buf)?;
                if n == 0 {
                    break;
                }
                let has_nl = buf.ends_with(b"\n");
                let line_bytes = if has_nl {
                    &buf[..buf.len() - 1]
                } else {
                    &buf[..]
                };
                let line_bytes = line_bytes.strip_suffix(b"\r").unwrap_or(line_bytes);
                let is_at_eof = offset + (n as u64) >= file_len;

                if line_bytes.iter().all(|b| b.is_ascii_whitespace()) {
                    if has_nl {
                        offset += n as u64;
                        valid_end_offset = offset;
                    } else {
                        needs_truncate = true;
                        break;
                    }
                    continue;
                }

                let parsed = std::str::from_utf8(line_bytes)
                    .ok()
                    .and_then(parse_jsonl_record);

                match parsed {
                    Some(JsonlRecord::Put { k, v }) => {
                        entries.insert(k, v);
                        total_lines += 1;
                        offset += n as u64;
                        valid_end_offset = offset;
                        if !has_nl {
                            needs_trailing_newline = true;
                        }
                    }
                    Some(JsonlRecord::Del { k }) => {
                        entries.remove(&k);
                        total_lines += 1;
                        offset += n as u64;
                        valid_end_offset = offset;
                        if !has_nl {
                            needs_trailing_newline = true;
                        }
                    }
                    None if is_at_eof => {
                        // Tolerate an incomplete / torn tail line safely.
                        needs_truncate = true;
                        break;
                    }
                    None => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "corrupt JSONL record at byte offset {offset} in {}",
                                file_path.display()
                            ),
                        ));
                    }
                }
            }
        }

        if needs_truncate {
            let f = OpenOptions::new().write(true).open(&file_path)?;
            f.set_len(valid_end_offset)?;
            f.sync_data()?;
        } else if needs_trailing_newline {
            let mut f = OpenOptions::new().append(true).open(&file_path)?;
            f.write_all(b"\n")?;
            f.sync_data()?;
        }

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&file_path)?;

        Ok(Self {
            path: file_path,
            index: RwLock::new(entries),
            log: Mutex::new(FsLog { file, total_lines }),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of JSONL log lines currently on disk (including overwritten/deleted records).
    pub fn log_line_count(&self) -> usize {
        self.log.lock().unwrap().total_lines
    }

    /// Force log compaction if any dead lines exist (useful for tests/maintenance).
    pub fn compact_now(&self) -> io::Result<()> {
        let mut log = self.log.lock().unwrap();
        self.rewrite_compacted(&mut log)
    }

    fn maybe_compact(&self, log: &mut FsLog) -> io::Result<()> {
        let live_count = self.index.read().unwrap().len();
        if log.total_lines >= COMPACT_MIN_LINES && log.total_lines > live_count.saturating_mul(2) {
            self.rewrite_compacted(log)?;
        }
        Ok(())
    }

    fn rewrite_compacted(&self, log: &mut FsLog) -> io::Result<()> {
        let snapshot: Vec<(Vec<u8>, Vec<u8>)> = {
            let idx = self.index.read().unwrap();
            idx.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
        };
        let tmp_path = tmp_compaction_path(&self.path);
        {
            let tmp_file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)?;
            let mut writer = BufWriter::new(tmp_file);
            let mut line = String::new();
            for (k, v) in &snapshot {
                line.clear();
                format_put_line(&mut line, k, v);
                writer.write_all(line.as_bytes())?;
            }
            writer.flush()?;
            writer.get_ref().sync_all()?;
        }
        fs::rename(&tmp_path, &self.path)?;
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                if let Ok(dir) = File::open(parent) {
                    let _ = dir.sync_all();
                }
            }
        }
        log.file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        log.total_lines = snapshot.len();
        Ok(())
    }
}

impl MapLoader for FilesystemMapStore {
    fn load(&self, key: &[u8]) -> Result<Option<Vec<u8>>, BoxError> {
        let idx = self.index.read().unwrap();
        Ok(idx.get(key).cloned())
    }

    fn load_all(&self, keys: &[&[u8]]) -> Result<HashMap<Vec<u8>, Vec<u8>>, BoxError> {
        let idx = self.index.read().unwrap();
        let mut out = HashMap::with_capacity(keys.len());
        for &k in keys {
            if let Some(v) = idx.get(k) {
                out.insert(k.to_vec(), v.clone());
            }
        }
        Ok(out)
    }

    fn load_all_keys(&self) -> Result<Vec<Vec<u8>>, BoxError> {
        let idx = self.index.read().unwrap();
        Ok(idx.keys().cloned().collect())
    }
}

impl MapStore for FilesystemMapStore {
    fn store(&self, key: &[u8], value: &[u8]) -> Result<(), BoxError> {
        let mut line = String::with_capacity(32 + (key.len() + value.len()) * 2);
        format_put_line(&mut line, key, value);

        let mut log = self.log.lock().unwrap();
        log.file.write_all(line.as_bytes())?;
        log.file.sync_data()?;
        {
            let mut idx = self.index.write().unwrap();
            idx.insert(key.to_vec(), value.to_vec());
        }
        log.total_lines += 1;
        self.maybe_compact(&mut log)?;
        Ok(())
    }

    fn store_all(&self, entries: HashMap<&[u8], &[u8]>) -> Result<(), BoxError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut buf = String::new();
        for (&k, &v) in &entries {
            format_put_line(&mut buf, k, v);
        }

        let mut log = self.log.lock().unwrap();
        log.file.write_all(buf.as_bytes())?;
        log.file.sync_data()?;
        {
            let mut idx = self.index.write().unwrap();
            for (&k, &v) in &entries {
                idx.insert(k.to_vec(), v.to_vec());
            }
        }
        log.total_lines += entries.len();
        self.maybe_compact(&mut log)?;
        Ok(())
    }

    fn delete(&self, key: &[u8]) -> Result<(), BoxError> {
        let mut line = String::with_capacity(24 + key.len() * 2);
        format_del_line(&mut line, key);

        let mut log = self.log.lock().unwrap();
        log.file.write_all(line.as_bytes())?;
        log.file.sync_data()?;
        {
            let mut idx = self.index.write().unwrap();
            idx.remove(key);
        }
        log.total_lines += 1;
        self.maybe_compact(&mut log)?;
        Ok(())
    }

    fn delete_all(&self, keys: &[&[u8]]) -> Result<(), BoxError> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut buf = String::new();
        for &k in keys {
            format_del_line(&mut buf, k);
        }

        let mut log = self.log.lock().unwrap();
        log.file.write_all(buf.as_bytes())?;
        log.file.sync_data()?;
        {
            let mut idx = self.index.write().unwrap();
            for &k in keys {
                idx.remove(k);
            }
        }
        log.total_lines += keys.len();
        self.maybe_compact(&mut log)?;
        Ok(())
    }
}

fn tmp_compaction_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}

fn sanitize_filename(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.') {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() || out == "." || out == ".." {
        "map".to_string()
    } else {
        out
    }
}

fn format_put_line(out: &mut String, key: &[u8], value: &[u8]) {
    out.push_str("{\"op\":\"put\",\"k\":\"");
    push_hex(out, key);
    out.push_str("\",\"v\":\"");
    push_hex(out, value);
    out.push_str("\"}\n");
}

fn format_del_line(out: &mut String, key: &[u8]) {
    out.push_str("{\"op\":\"del\",\"k\":\"");
    push_hex(out, key);
    out.push_str("\"}\n");
}

fn push_hex(out: &mut String, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum JsonlRecord {
    Put { k: Vec<u8>, v: Vec<u8> },
    Del { k: Vec<u8> },
}

fn parse_jsonl_record(line: &str) -> Option<JsonlRecord> {
    let b = line.as_bytes();
    let mut pos = skip_ws(b, 0);
    if b.get(pos) != Some(&b'{') {
        return None;
    }
    pos = skip_ws(b, pos + 1);
    if b.get(pos) == Some(&b'}') {
        return None;
    }

    let mut op: Option<String> = None;
    let mut k: Option<String> = None;
    let mut v: Option<String> = None;

    loop {
        pos = skip_ws(b, pos);
        if b.get(pos) != Some(&b'"') {
            return None;
        }
        let (field, next) = parse_json_str(b, pos)?;
        pos = skip_ws(b, next);
        if b.get(pos) != Some(&b':') {
            return None;
        }
        pos = skip_ws(b, pos + 1);
        if b.get(pos) != Some(&b'"') {
            return None;
        }
        let (val, next) = parse_json_str(b, pos)?;
        pos = skip_ws(b, next);
        match field.as_str() {
            "op" => op = Some(val),
            "k" => k = Some(val),
            "v" => v = Some(val),
            _ => {}
        }
        match b.get(pos) {
            Some(&b',') => pos += 1,
            Some(&b'}') => {
                pos = skip_ws(b, pos + 1);
                if pos != b.len() {
                    return None;
                }
                break;
            }
            _ => return None,
        }
    }

    let k_bytes = decode_hex(k.as_deref()?)?;
    match op.as_deref()? {
        "put" => {
            let v_bytes = decode_hex(v.as_deref()?)?;
            Some(JsonlRecord::Put {
                k: k_bytes,
                v: v_bytes,
            })
        }
        "del" => Some(JsonlRecord::Del { k: k_bytes }),
        _ => None,
    }
}

fn skip_ws(b: &[u8], mut pos: usize) -> usize {
    while let Some(&ch) = b.get(pos) {
        if matches!(ch, b' ' | b'\t' | b'\r' | b'\n') {
            pos += 1;
        } else {
            break;
        }
    }
    pos
}

fn parse_json_str(b: &[u8], start: usize) -> Option<(String, usize)> {
    if b.get(start) != Some(&b'"') {
        return None;
    }
    let mut pos = start + 1;
    let mut out = String::new();
    while pos < b.len() {
        let ch = b[pos];
        if ch == b'"' {
            return Some((out, pos + 1));
        }
        if ch == b'\\' {
            pos += 1;
            let esc = *b.get(pos)?;
            pos += 1;
            match esc {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'/' => out.push('/'),
                b'b' => out.push('\x08'),
                b'f' => out.push('\x0c'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                _ => return None,
            }
        } else if ch < 0x20 {
            return None;
        } else if ch < 0x80 {
            out.push(ch as char);
            pos += 1;
        } else {
            let tail = std::str::from_utf8(&b[pos..]).ok()?;
            let c = tail.chars().next()?;
            out.push(c);
            pos += c.len_utf8();
        }
    }
    None
}

// =============================================================================
// PostgresMapStore (strict identifier validation + transactional SQL)
// =============================================================================

/// Validate a PostgreSQL unquoted identifier (`[A-Za-z_][A-Za-z0-9_]*`, <= 63 bytes).
pub fn validate_identifier(ident: &str) -> Result<(), String> {
    if ident.is_empty() {
        return Err("identifier must not be empty".into());
    }
    if ident.len() > 63 {
        return Err(format!("identifier '{ident}' exceeds 63 bytes"));
    }
    let bytes = ident.as_bytes();
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return Err(format!(
            "identifier '{ident}' must start with an ASCII letter or '_'"
        ));
    }
    if !bytes[1..]
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(format!(
            "identifier '{ident}' contains invalid characters (only [A-Za-z0-9_] allowed)"
        ));
    }
    Ok(())
}

/// Sanitize a map name into a valid PostgreSQL identifier (`[A-Za-z_][A-Za-z0-9_]*`).
pub fn sanitize_identifier(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    for (idx, ch) in name.chars().enumerate() {
        if idx == 0 {
            if ch.is_ascii_alphabetic() || ch == '_' {
                out.push(ch);
            } else if ch.is_ascii_digit() {
                out.push_str("m_");
                out.push(ch);
            } else {
                out.push('_');
            }
        } else if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        "m_default".to_string()
    } else if out.len() > 63 {
        out.truncate(63);
        out
    } else {
        out
    }
}

/// Validated PostgreSQL schema & generated SQL statements for [`PostgresMapStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresSqlSchema {
    pub table: String,
    pub key_column: String,
    pub value_column: String,
}

impl PostgresSqlSchema {
    pub fn new(table: &str, key_column: &str, value_column: &str) -> Result<Self, String> {
        validate_identifier(table)?;
        validate_identifier(key_column)?;
        validate_identifier(value_column)?;
        if key_column == value_column {
            return Err("key_column and value_column must be distinct".into());
        }
        Ok(Self {
            table: table.to_string(),
            key_column: key_column.to_string(),
            value_column: value_column.to_string(),
        })
    }

    pub fn ddl_create_table(&self) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {} ({} BYTEA PRIMARY KEY, {} BYTEA NOT NULL)",
            self.table, self.key_column, self.value_column
        )
    }

    pub fn sql_load(&self) -> String {
        format!(
            "SELECT {} FROM {} WHERE {} = $1",
            self.value_column, self.table, self.key_column
        )
    }

    pub fn sql_load_all(&self) -> String {
        format!(
            "SELECT {}, {} FROM {} WHERE {} = ANY($1)",
            self.key_column, self.value_column, self.table, self.key_column
        )
    }

    pub fn sql_load_all_keys(&self) -> String {
        format!("SELECT {} FROM {}", self.key_column, self.table)
    }

    pub fn sql_store(&self) -> String {
        format!(
            "INSERT INTO {} ({}, {}) VALUES ($1, $2) ON CONFLICT ({}) DO UPDATE SET {} = EXCLUDED.{}",
            self.table,
            self.key_column,
            self.value_column,
            self.key_column,
            self.value_column,
            self.value_column
        )
    }

    pub fn sql_delete(&self) -> String {
        format!("DELETE FROM {} WHERE {} = $1", self.table, self.key_column)
    }

    pub fn sql_delete_all(&self) -> String {
        format!(
            "DELETE FROM {} WHERE {} = ANY($1)",
            self.table, self.key_column
        )
    }
}

/// PostgreSQL-backed `MapStore` using `postgres::Client` (`NoTls`).
pub struct PostgresMapStore {
    client: Mutex<Client>,
    schema: PostgresSqlSchema,
}

impl PostgresMapStore {
    pub fn connect(
        conn_str: &str,
        table: &str,
        key_column: &str,
        value_column: &str,
    ) -> Result<Self, String> {
        let schema = PostgresSqlSchema::new(table, key_column, value_column)?;
        let mut client = Client::connect(conn_str, NoTls).map_err(|e| e.to_string())?;
        client
            .batch_execute(&schema.ddl_create_table())
            .map_err(|e| e.to_string())?;
        Ok(Self {
            client: Mutex::new(client),
            schema,
        })
    }

    pub fn schema(&self) -> &PostgresSqlSchema {
        &self.schema
    }
}

impl MapLoader for PostgresMapStore {
    fn load(&self, key: &[u8]) -> Result<Option<Vec<u8>>, BoxError> {
        let mut client = self.client.lock().unwrap();
        let row = client.query_opt(&self.schema.sql_load(), &[&key])?;
        Ok(row.map(|r| r.get::<_, Vec<u8>>(0)))
    }

    fn load_all(&self, keys: &[&[u8]]) -> Result<HashMap<Vec<u8>, Vec<u8>>, BoxError> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let mut client = self.client.lock().unwrap();
        let rows = client.query(&self.schema.sql_load_all(), &[&keys])?;
        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let k: Vec<u8> = row.get(0);
            let v: Vec<u8> = row.get(1);
            out.insert(k, v);
        }
        Ok(out)
    }

    fn load_all_keys(&self) -> Result<Vec<Vec<u8>>, BoxError> {
        let mut client = self.client.lock().unwrap();
        let rows = client.query(&self.schema.sql_load_all_keys(), &[])?;
        Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
    }
}

impl MapStore for PostgresMapStore {
    fn store(&self, key: &[u8], value: &[u8]) -> Result<(), BoxError> {
        let mut client = self.client.lock().unwrap();
        client.execute(&self.schema.sql_store(), &[&key, &value])?;
        Ok(())
    }

    fn store_all(&self, entries: HashMap<&[u8], &[u8]>) -> Result<(), BoxError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut client = self.client.lock().unwrap();
        let sql = self.schema.sql_store();
        let mut tx = client.transaction()?;
        let stmt = tx.prepare(&sql)?;
        for (k, v) in entries {
            tx.execute(&stmt, &[&k, &v])?;
        }
        tx.commit()?;
        Ok(())
    }

    fn delete(&self, key: &[u8]) -> Result<(), BoxError> {
        let mut client = self.client.lock().unwrap();
        client.execute(&self.schema.sql_delete(), &[&key])?;
        Ok(())
    }

    fn delete_all(&self, keys: &[&[u8]]) -> Result<(), BoxError> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut client = self.client.lock().unwrap();
        let mut tx = client.transaction()?;
        tx.execute(&self.schema.sql_delete_all(), &[&keys])?;
        tx.commit()?;
        Ok(())
    }
}

// =============================================================================
// WriteBehindMapStore (write-through / batched coalescing write-behind + overlay)
// =============================================================================

struct WbState {
    /// Latest staged mutation per key (`Some(v)` = pending put, `None` = pending delete).
    staged: HashMap<Vec<u8>, Option<Vec<u8>>>,
    /// FIFO key order when `write_coalescing == true`.
    coalesced_order: VecDeque<Vec<u8>>,
    /// Uncoalesced op queue when `write_coalescing == false`.
    raw_ops: VecDeque<(Vec<u8>, Option<Vec<u8>>)>,
    /// Per-key count of entries currently in `raw_ops`.
    raw_counts: HashMap<Vec<u8>, usize>,
    /// Snapshot of keys currently being flushed to `inner` (between dequeue and completion).
    inflight: HashMap<Vec<u8>, Option<Vec<u8>>>,
    flush_gen: u64,
    flush_requested: bool,
    stop: bool,
}

impl WbState {
    fn new() -> Self {
        Self {
            staged: HashMap::new(),
            coalesced_order: VecDeque::new(),
            raw_ops: VecDeque::new(),
            raw_counts: HashMap::new(),
            inflight: HashMap::new(),
            flush_gen: 0,
            flush_requested: false,
            stop: false,
        }
    }

    fn pending_len(&self, coalescing: bool) -> usize {
        if coalescing {
            self.coalesced_order.len()
        } else {
            self.raw_ops.len()
        }
    }

    fn enqueue(&mut self, key: Vec<u8>, val: Option<Vec<u8>>, coalescing: bool) {
        if coalescing {
            if !self.staged.contains_key(&key) {
                self.coalesced_order.push_back(key.clone());
            }
            self.staged.insert(key, val);
        } else {
            *self.raw_counts.entry(key.clone()).or_insert(0) += 1;
            self.staged.insert(key.clone(), val.clone());
            self.raw_ops.push_back((key, val));
        }
    }

    fn drain_batch(
        &mut self,
        max_items: usize,
        coalescing: bool,
    ) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        let mut batch = Vec::new();
        if coalescing {
            while batch.len() < max_items {
                let Some(k) = self.coalesced_order.pop_front() else {
                    break;
                };
                if let Some(op) = self.staged.remove(&k) {
                    self.inflight.insert(k.clone(), op.clone());
                    batch.push((k, op));
                }
            }
        } else {
            while batch.len() < max_items {
                let Some((k, op)) = self.raw_ops.pop_front() else {
                    break;
                };
                if let Some(cnt) = self.raw_counts.get_mut(&k) {
                    *cnt -= 1;
                    if *cnt == 0 {
                        self.raw_counts.remove(&k);
                        self.staged.remove(&k);
                    }
                }
                self.inflight.insert(k.clone(), op.clone());
                batch.push((k, op));
            }
        }
        batch
    }

    fn overlay_lookup(&self, key: &[u8]) -> Option<Option<&[u8]>> {
        if let Some(v) = self.staged.get(key) {
            return Some(v.as_deref());
        }
        if let Some(v) = self.inflight.get(key) {
            return Some(v.as_deref());
        }
        None
    }
}

struct WriteBehindShared {
    state: Mutex<WbState>,
    wake_worker: Condvar,
    wake_flushers: Condvar,
}

/// Write-through (`write_delay_ms == 0`) or batched off-hot-path write-behind
/// (`write_delay_ms > 0`) `MapStore` wrapper with read-your-writes `staged` +
/// `inflight` overlay on `load`, `load_all`, and `load_all_keys`.
pub struct WriteBehindMapStore {
    inner: Arc<dyn MapStore>,
    write_delay_ms: u64,
    write_batch_size: usize,
    write_coalescing: bool,
    load_on_miss: bool,
    shared: Option<Arc<WriteBehindShared>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl WriteBehindMapStore {
    pub fn new(
        inner: Arc<dyn MapStore>,
        write_delay_ms: u64,
        write_batch_size: usize,
        write_coalescing: bool,
        load_on_miss: bool,
    ) -> Self {
        let batch_size = write_batch_size.max(1);
        if write_delay_ms == 0 {
            return Self {
                inner,
                write_delay_ms: 0,
                write_batch_size: batch_size,
                write_coalescing,
                load_on_miss,
                shared: None,
                worker: Mutex::new(None),
            };
        }

        let shared = Arc::new(WriteBehindShared {
            state: Mutex::new(WbState::new()),
            wake_worker: Condvar::new(),
            wake_flushers: Condvar::new(),
        });

        let w_shared = shared.clone();
        let w_inner = inner.clone();
        let handle = std::thread::Builder::new()
            .name("mapstore-wb".to_string())
            .spawn(move || {
                write_behind_loop(
                    w_shared,
                    w_inner,
                    write_delay_ms,
                    batch_size,
                    write_coalescing,
                );
            })
            .expect("failed to spawn write-behind mapstore thread");

        Self {
            inner,
            write_delay_ms,
            write_batch_size: batch_size,
            write_coalescing,
            load_on_miss,
            shared: Some(shared),
            worker: Mutex::new(Some(handle)),
        }
    }

    pub fn write_delay_ms(&self) -> u64 {
        self.write_delay_ms
    }

    pub fn load_on_miss(&self) -> bool {
        self.load_on_miss
    }

    /// Block until all currently staged and in-flight writes are flushed to `inner`.
    pub fn flush(&self) {
        let Some(shared) = &self.shared else {
            return;
        };
        let mut st = shared.state.lock().unwrap();
        if st.pending_len(self.write_coalescing) == 0 && st.inflight.is_empty() {
            return;
        }
        st.flush_requested = true;
        shared.wake_worker.notify_all();
        while st.pending_len(self.write_coalescing) > 0 || !st.inflight.is_empty() {
            if st.stop && self.worker.lock().unwrap().is_none() {
                break;
            }
            st = shared.wake_flushers.wait(st).unwrap();
        }
    }

    /// Flush all pending writes and join the background worker thread cleanly.
    pub fn shutdown(&self) {
        if let Some(shared) = &self.shared {
            {
                let mut st = shared.state.lock().unwrap();
                st.stop = true;
                st.flush_requested = true;
                shared.wake_worker.notify_all();
            }
        }
        if let Some(h) = self.worker.lock().unwrap().take() {
            let _ = h.join();
        }
    }

    /// Load all keys and values bypassing `load_on_miss == false` (used by startup `loadAll`).
    pub fn load_all_for_startup(
        &self,
        keys: &[&[u8]],
    ) -> Result<HashMap<Vec<u8>, Vec<u8>>, BoxError> {
        self.load_all_overlay(keys)
    }

    fn load_all_overlay(&self, keys: &[&[u8]]) -> Result<HashMap<Vec<u8>, Vec<u8>>, BoxError> {
        let Some(shared) = &self.shared else {
            return self.inner.load_all(keys);
        };

        let mut result = HashMap::with_capacity(keys.len());
        let mut missing = Vec::new();
        {
            let st = shared.state.lock().unwrap();
            for &k in keys {
                match st.overlay_lookup(k) {
                    Some(Some(v)) => {
                        result.insert(k.to_vec(), v.to_vec());
                    }
                    Some(None) => {
                        // Pending or in-flight delete: do not fall back to inner.
                    }
                    None => {
                        missing.push(k);
                    }
                }
            }
        }

        if !missing.is_empty() {
            let from_inner = self.inner.load_all(&missing)?;
            let st = shared.state.lock().unwrap();
            for &k in &missing {
                match st.overlay_lookup(k) {
                    Some(Some(v)) => {
                        result.insert(k.to_vec(), v.to_vec());
                    }
                    Some(None) => {}
                    None => {
                        if let Some(v) = from_inner.get(k) {
                            result.insert(k.to_vec(), v.clone());
                        }
                    }
                }
            }
        }

        Ok(result)
    }
}

impl Drop for WriteBehindMapStore {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl MapLoader for WriteBehindMapStore {
    fn load(&self, key: &[u8]) -> Result<Option<Vec<u8>>, BoxError> {
        if !self.load_on_miss {
            return Ok(None);
        }
        if let Some(shared) = &self.shared {
            let st = shared.state.lock().unwrap();
            if let Some(overlay) = st.overlay_lookup(key) {
                return Ok(overlay.map(|v| v.to_vec()));
            }
        }
        self.inner.load(key)
    }

    fn load_all(&self, keys: &[&[u8]]) -> Result<HashMap<Vec<u8>, Vec<u8>>, BoxError> {
        self.load_all_overlay(keys)
    }

    fn load_all_keys(&self) -> Result<Vec<Vec<u8>>, BoxError> {
        let mut set: HashSet<Vec<u8>> = self.inner.load_all_keys()?.into_iter().collect();
        if let Some(shared) = &self.shared {
            let st = shared.state.lock().unwrap();
            for (k, op) in &st.inflight {
                match op {
                    Some(_) => {
                        set.insert(k.clone());
                    }
                    None => {
                        set.remove(k);
                    }
                }
            }
            for (k, op) in &st.staged {
                match op {
                    Some(_) => {
                        set.insert(k.clone());
                    }
                    None => {
                        set.remove(k);
                    }
                }
            }
        }
        Ok(set.into_iter().collect())
    }
}

impl MapStore for WriteBehindMapStore {
    fn store(&self, key: &[u8], value: &[u8]) -> Result<(), BoxError> {
        let Some(shared) = &self.shared else {
            return self.inner.store(key, value);
        };
        let mut st = shared.state.lock().unwrap();
        st.enqueue(key.to_vec(), Some(value.to_vec()), self.write_coalescing);
        if st.pending_len(self.write_coalescing) >= self.write_batch_size {
            shared.wake_worker.notify_one();
        }
        Ok(())
    }

    fn store_all(&self, entries: HashMap<&[u8], &[u8]>) -> Result<(), BoxError> {
        if entries.is_empty() {
            return Ok(());
        }
        let Some(shared) = &self.shared else {
            return self.inner.store_all(entries);
        };
        let mut st = shared.state.lock().unwrap();
        for (k, v) in entries {
            st.enqueue(k.to_vec(), Some(v.to_vec()), self.write_coalescing);
        }
        if st.pending_len(self.write_coalescing) >= self.write_batch_size {
            shared.wake_worker.notify_one();
        }
        Ok(())
    }

    fn delete(&self, key: &[u8]) -> Result<(), BoxError> {
        let Some(shared) = &self.shared else {
            return self.inner.delete(key);
        };
        let mut st = shared.state.lock().unwrap();
        st.enqueue(key.to_vec(), None, self.write_coalescing);
        if st.pending_len(self.write_coalescing) >= self.write_batch_size {
            shared.wake_worker.notify_one();
        }
        Ok(())
    }

    fn delete_all(&self, keys: &[&[u8]]) -> Result<(), BoxError> {
        if keys.is_empty() {
            return Ok(());
        }
        let Some(shared) = &self.shared else {
            return self.inner.delete_all(keys);
        };
        let mut st = shared.state.lock().unwrap();
        for &k in keys {
            st.enqueue(k.to_vec(), None, self.write_coalescing);
        }
        if st.pending_len(self.write_coalescing) >= self.write_batch_size {
            shared.wake_worker.notify_one();
        }
        Ok(())
    }
}

fn write_behind_loop(
    shared: Arc<WriteBehindShared>,
    inner: Arc<dyn MapStore>,
    write_delay_ms: u64,
    batch_size: usize,
    coalescing: bool,
) {
    let delay = Duration::from_millis(write_delay_ms);
    loop {
        let batch = {
            let mut st = shared.state.lock().unwrap();
            loop {
                let pending = st.pending_len(coalescing);
                if st.stop && pending == 0 {
                    st.flush_gen = st.flush_gen.wrapping_add(1);
                    shared.wake_flushers.notify_all();
                    return;
                }
                if pending >= batch_size || (pending > 0 && (st.flush_requested || st.stop)) {
                    break;
                }
                if pending == 0 {
                    st.flush_requested = false;
                    st = shared.wake_worker.wait(st).unwrap();
                } else {
                    let (next_st, timeout_res) =
                        shared.wake_worker.wait_timeout(st, delay).unwrap();
                    st = next_st;
                    if timeout_res.timed_out() && st.pending_len(coalescing) > 0 {
                        break;
                    }
                }
            }
            let max_items = if st.flush_requested || st.stop {
                usize::MAX
            } else {
                batch_size
            };
            let batch = st.drain_batch(max_items, coalescing);
            if st.pending_len(coalescing) == 0 {
                st.flush_requested = false;
            }
            batch
        };

        if !batch.is_empty() {
            flush_batch(&*inner, &batch, coalescing);
        }

        let mut st = shared.state.lock().unwrap();
        st.inflight.clear();
        if st.pending_len(coalescing) == 0 {
            st.flush_gen = st.flush_gen.wrapping_add(1);
            shared.wake_flushers.notify_all();
        }
    }
}

fn flush_batch(inner: &dyn MapStore, batch: &[(Vec<u8>, Option<Vec<u8>>)], coalescing: bool) {
    if coalescing {
        let mut puts: HashMap<&[u8], &[u8]> = HashMap::new();
        let mut dels: Vec<&[u8]> = Vec::new();
        for (k, op) in batch {
            match op {
                Some(v) => {
                    puts.insert(k.as_slice(), v.as_slice());
                }
                None => dels.push(k.as_slice()),
            }
        }
        if !puts.is_empty() {
            if let Err(e) = inner.store_all(puts) {
                crate::logging::log_error!(
                    "server::map_store",
                    "write-behind store_all failed",
                    err = %e,
                );
            }
        }
        if !dels.is_empty() {
            if let Err(e) = inner.delete_all(&dels) {
                crate::logging::log_error!(
                    "server::map_store",
                    "write-behind delete_all failed",
                    err = %e,
                );
            }
        }
        return;
    }

    // Non-coalescing mode: execute contiguous runs in exact arrival order.
    let mut i = 0;
    while i < batch.len() {
        if batch[i].1.is_some() {
            let mut puts: HashMap<&[u8], &[u8]> = HashMap::new();
            while i < batch.len() {
                let Some(v) = batch[i].1.as_deref() else {
                    break;
                };
                if puts.contains_key(batch[i].0.as_slice()) {
                    // Preserve duplicate uncoalesced puts for the same key as separate calls.
                    break;
                }
                puts.insert(batch[i].0.as_slice(), v);
                i += 1;
            }
            if let Err(e) = inner.store_all(puts) {
                crate::logging::log_error!(
                    "server::map_store",
                    "write-behind store_all failed",
                    err = %e,
                );
            }
        } else {
            let mut dels: Vec<&[u8]> = Vec::new();
            while i < batch.len() && batch[i].1.is_none() {
                dels.push(batch[i].0.as_slice());
                i += 1;
            }
            if let Err(e) = inner.delete_all(&dels) {
                crate::logging::log_error!(
                    "server::map_store",
                    "write-behind delete_all failed",
                    err = %e,
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn tmp_path(tag: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "bonsai-mapstore-{tag}-{}-{nanos}.jsonl",
            std::process::id()
        ))
    }

    #[test]
    fn filesystem_jsonl_roundtrip_torn_tail_and_compaction() {
        let path = tmp_path("fs");
        {
            let fs = FilesystemMapStore::open(&path).unwrap();
            fs.store(b"k1", b"v1").unwrap();
            fs.store(b"k2", b"v2").unwrap();
            assert_eq!(fs.load(b"k1").unwrap(), Some(b"v1".to_vec()));
            fs.delete(b"k1").unwrap();
            assert_eq!(fs.load(b"k1").unwrap(), None);
        }

        // Append a simulated incomplete torn tail line.
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(b"{\"op\":\"put\",\"k\":\"6b33\",\"v\":\"76")
                .unwrap();
            f.sync_data().unwrap();
        }

        // Reopen: torn tail is safely truncated, committed state preserved.
        let fs2 = FilesystemMapStore::open(&path).unwrap();
        assert_eq!(fs2.load(b"k1").unwrap(), None);
        assert_eq!(fs2.load(b"k2").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(fs2.load_all_keys().unwrap(), vec![b"k2".to_vec()]);

        // Overwrite k2 300 times to trigger automatic compaction (>=256 lines and >2x live keys).
        for i in 0..300u32 {
            fs2.store(b"k2", i.to_string().as_bytes()).unwrap();
        }
        assert!(
            fs2.log_line_count() < 256,
            "compaction should have shrunk log"
        );
        drop(fs2);

        let fs3 = FilesystemMapStore::open(&path).unwrap();
        assert_eq!(fs3.load(b"k2").unwrap(), Some(b"299".to_vec()));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn postgres_identifier_validation_and_sql_generation() {
        assert!(validate_identifier("users_v1").is_ok());
        assert!(validate_identifier("_private").is_ok());
        assert!(validate_identifier("").is_err());
        assert!(validate_identifier("1abc").is_err());
        assert!(validate_identifier("users; DROP TABLE x").is_err());
        assert!(validate_identifier("a-b").is_err());
        assert_eq!(sanitize_identifier("orders-v1.items"), "orders_v1_items");
        assert_eq!(sanitize_identifier("123map"), "m_123map");

        let schema = PostgresSqlSchema::new("my_map", "k", "v").unwrap();
        assert_eq!(
            schema.ddl_create_table(),
            "CREATE TABLE IF NOT EXISTS my_map (k BYTEA PRIMARY KEY, v BYTEA NOT NULL)"
        );
        assert!(schema.sql_store().contains("ON CONFLICT (k) DO UPDATE"));
    }

    #[test]
    fn write_behind_overlay_prevents_stale_read_and_delete_resurrection() {
        struct CountingStore {
            data: Mutex<HashMap<Vec<u8>, Vec<u8>>>,
            store_all_calls: AtomicUsize,
            gate: Mutex<bool>,
        }
        impl MapLoader for CountingStore {
            fn load(&self, key: &[u8]) -> Result<Option<Vec<u8>>, BoxError> {
                Ok(self.data.lock().unwrap().get(key).cloned())
            }
            fn load_all_keys(&self) -> Result<Vec<Vec<u8>>, BoxError> {
                Ok(self.data.lock().unwrap().keys().cloned().collect())
            }
        }
        impl MapStore for CountingStore {
            fn store(&self, key: &[u8], value: &[u8]) -> Result<(), BoxError> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_vec(), value.to_vec());
                Ok(())
            }
            fn store_all(&self, entries: HashMap<&[u8], &[u8]>) -> Result<(), BoxError> {
                while *self.gate.lock().unwrap() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                self.store_all_calls.fetch_add(1, Ordering::Relaxed);
                let mut g = self.data.lock().unwrap();
                for (k, v) in entries {
                    g.insert(k.to_vec(), v.to_vec());
                }
                Ok(())
            }
            fn delete(&self, key: &[u8]) -> Result<(), BoxError> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
            fn delete_all(&self, keys: &[&[u8]]) -> Result<(), BoxError> {
                let mut g = self.data.lock().unwrap();
                for k in keys {
                    g.remove(*k);
                }
                Ok(())
            }
        }

        let inner = Arc::new(CountingStore {
            data: Mutex::new(HashMap::from([(b"k_del".to_vec(), b"old".to_vec())])),
            store_all_calls: AtomicUsize::new(0),
            gate: Mutex::new(false),
        });
        let wb = WriteBehindMapStore::new(inner.clone(), 500, 10, true, true);

        // Staged put & coalescing before flush.
        wb.store(b"k1", b"v1").unwrap();
        wb.store(b"k1", b"v2").unwrap();
        wb.delete(b"k_del").unwrap();

        // Read-your-writes overlay: k1 returns v2, k_del returns None (not resurrected!).
        assert_eq!(wb.load(b"k1").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(wb.load(b"k_del").unwrap(), None);
        let keys = wb.load_all_keys().unwrap();
        assert_eq!(keys, vec![b"k1".to_vec()]);
        let all = wb.load_all(&[b"k1", b"k_del"]).unwrap();
        assert_eq!(all.get(b"k1".as_slice()), Some(&b"v2".to_vec()));
        assert!(!all.contains_key(b"k_del".as_slice()));

        wb.flush();
        assert_eq!(inner.store_all_calls.load(Ordering::Relaxed), 1);
        assert_eq!(inner.load(b"k1").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(inner.load(b"k_del").unwrap(), None);
    }
}
