//! Streaming source connectors beyond Kafka/MapStore. v1 adds a file source: read
//! a text file line by line and emit each line as an `Item::Data`, then `Done`.
//! A source ignores its inbox and produces from the external resource.

use crate::processor::{Item, Processor};
use std::collections::VecDeque;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;

/// Default maximum buffered bytes for [`SocketSource`] before rejecting an
/// unterminated line to prevent unbounded memory growth.
pub const DEFAULT_MAX_BUF_BYTES: usize = 1024 * 1024;

/// Reads a text file and emits one `Item::Data(line_bytes)` per line, then `Done`.
/// Lines are buffered at construction so `process` is pure (no I/O in the loop).
pub struct FileSource {
    lines: VecDeque<Vec<u8>>,
    done: bool,
    error: Option<std::io::Error>,
}

impl FileSource {
    /// Open `path` and buffer its lines, propagating any I/O error.
    pub fn try_open(path: &std::path::Path) -> std::io::Result<FileSource> {
        let content = std::fs::read_to_string(path)?;
        let lines = content.lines().map(|l| l.as_bytes().to_vec()).collect();
        Ok(FileSource {
            lines,
            done: false,
            error: None,
        })
    }

    /// Open `path` and buffer its lines. On I/O failure, records `self.error()`
    /// and yields an empty source that finishes with `Done`.
    pub fn open(path: &std::path::Path) -> FileSource {
        match Self::try_open(path) {
            Ok(src) => src,
            Err(e) => FileSource {
                lines: VecDeque::new(),
                done: false,
                error: Some(e),
            },
        }
    }

    /// A source over already-collected lines (tests / in-memory).
    pub fn from_lines(lines: Vec<Vec<u8>>) -> FileSource {
        FileSource {
            lines: lines.into(),
            done: false,
            error: None,
        }
    }

    /// Returns the I/O error encountered by [`FileSource::open`], if any.
    pub fn error(&self) -> Option<&std::io::Error> {
        self.error.as_ref()
    }

    /// Takes and clears the I/O error encountered by [`FileSource::open`], if any.
    pub fn take_error(&mut self) -> Option<std::io::Error> {
        self.error.take()
    }
}

impl Processor for FileSource {
    /// Emits all buffered lines then `Done`. Subsequent calls are no-ops. The
    /// inbox is ignored (a source has no upstream).
    fn process(&mut self, _inbox: &mut VecDeque<Item>, outbox: &mut VecDeque<Item>) -> bool {
        if self.done {
            return false;
        }
        while let Some(line) = self.lines.pop_front() {
            outbox.push_back(Item::Data(line));
        }
        outbox.push_back(Item::Done);
        self.done = true;
        true
    }
}

/// Socket source: reads newline-delimited records from a TCP connection and emits
/// one `Item::Data(line)` per line, `Item::Done` when the peer closes. The stream is
/// non-blocking so `process` drains whatever has arrived and returns without waiting
/// (the DAG scheduler calls it again). A trailing partial line at EOF is flushed.
pub struct SocketSource {
    stream: Option<TcpStream>,
    buf: Vec<u8>,
    read_pos: usize,
    scan_pos: usize,
    max_buf: usize,
    done: bool,
    error: Option<std::io::Error>,
}

impl SocketSource {
    pub fn connect(addr: &str) -> std::io::Result<SocketSource> {
        SocketSource::from_stream(TcpStream::connect(addr)?)
    }
    pub fn from_stream(stream: TcpStream) -> std::io::Result<SocketSource> {
        stream.set_nonblocking(true)?;
        Ok(SocketSource {
            stream: Some(stream),
            buf: Vec::new(),
            read_pos: 0,
            scan_pos: 0,
            max_buf: DEFAULT_MAX_BUF_BYTES,
            done: false,
            error: None,
        })
    }

    pub fn with_max_buf_bytes(mut self, max_bytes: usize) -> Self {
        self.max_buf = max_bytes.max(1);
        self
    }

    pub fn error(&self) -> Option<&std::io::Error> {
        self.error.as_ref()
    }

    pub fn take_error(&mut self) -> Option<std::io::Error> {
        self.error.take()
    }

    fn live_len(&self) -> usize {
        self.buf.len().saturating_sub(self.read_pos)
    }

    fn compact(&mut self) {
        if self.read_pos == 0 {
            return;
        }
        if self.read_pos >= self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
            self.scan_pos = 0;
            return;
        }
        let rem = self.buf.len() - self.read_pos;
        self.buf.copy_within(self.read_pos.., 0);
        self.buf.truncate(rem);
        self.scan_pos = self.scan_pos.saturating_sub(self.read_pos);
        self.read_pos = 0;
    }

    fn emit_lines(&mut self, outbox: &mut VecDeque<Item>) {
        while self.scan_pos < self.buf.len() {
            if let Some(rel) = self.buf[self.scan_pos..].iter().position(|&b| b == b'\n') {
                let end = self.scan_pos + rel;
                let mut line = self.buf[self.read_pos..end].to_vec();
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                outbox.push_back(Item::Data(line));
                self.read_pos = end + 1;
                self.scan_pos = self.read_pos;
            } else {
                self.scan_pos = self.buf.len();
            }
        }
        if self.read_pos >= self.buf.len()
            || (self.read_pos >= 64 * 1024 && self.read_pos * 2 >= self.buf.len())
        {
            self.compact();
        }
    }
}

impl Processor for SocketSource {
    fn process(&mut self, _inbox: &mut VecDeque<Item>, outbox: &mut VecDeque<Item>) -> bool {
        if self.done {
            return false;
        }
        let mut progressed = false;
        let mut eof = false;
        let mut overflowed = false;
        if let Some(mut s) = self.stream.take() {
            let mut tmp = [0u8; 8192];
            loop {
                if self.live_len() >= self.max_buf {
                    self.compact();
                    if self.live_len() >= self.max_buf {
                        self.error = Some(std::io::Error::new(
                            ErrorKind::InvalidData,
                            "socket source line buffer exceeded max capacity",
                        ));
                        overflowed = true;
                        eof = true;
                        progressed = true;
                        break;
                    }
                }
                let to_read = tmp.len().min(self.max_buf - self.live_len());
                match s.read(&mut tmp[..to_read]) {
                    Ok(0) => {
                        eof = true;
                        progressed = true;
                        break;
                    }
                    Ok(n) => {
                        self.buf.extend_from_slice(&tmp[..n]);
                        self.emit_lines(outbox);
                        progressed = true;
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(e) => {
                        self.error = Some(e);
                        eof = true;
                        progressed = true;
                        break;
                    }
                }
            }
            if !eof {
                self.stream = Some(s);
            }
        }
        self.emit_lines(outbox);
        if eof {
            if !overflowed && self.live_len() > 0 {
                let rem = self.buf[self.read_pos..].to_vec();
                outbox.push_back(Item::Data(rem));
            }
            self.buf.clear();
            self.read_pos = 0;
            self.scan_pos = 0;
            outbox.push_back(Item::Done);
            self.done = true;
        }
        progressed
    }
}

/// Socket sink: writes each inbound `Item::Data` as a newline-terminated record to a
/// TCP connection.
pub struct SocketSink {
    stream: TcpStream,
    error: Option<std::io::Error>,
}

impl SocketSink {
    pub fn connect(addr: &str) -> std::io::Result<SocketSink> {
        Ok(SocketSink {
            stream: TcpStream::connect(addr)?,
            error: None,
        })
    }
    pub fn from_stream(stream: TcpStream) -> SocketSink {
        SocketSink {
            stream,
            error: None,
        }
    }

    pub fn error(&self) -> Option<&std::io::Error> {
        self.error.as_ref()
    }

    pub fn take_error(&mut self) -> Option<std::io::Error> {
        self.error.take()
    }

    pub fn try_process(
        &mut self,
        inbox: &mut VecDeque<Item>,
        _outbox: &mut VecDeque<Item>,
    ) -> std::io::Result<bool> {
        if let Some(e) = &self.error {
            return Err(std::io::Error::new(e.kind(), e.to_string()));
        }
        let mut progressed = false;
        while let Some(item) = inbox.pop_front() {
            match item {
                Item::Data(mut line) => {
                    line.push(b'\n');
                    if let Err(e) = self.stream.write_all(&line) {
                        self.error = Some(std::io::Error::new(e.kind(), e.to_string()));
                        return Err(e);
                    }
                    progressed = true;
                }
                Item::Done => {
                    progressed = true;
                }
                Item::Watermark(_) => {
                    progressed = true;
                }
            }
        }
        if progressed {
            if let Err(e) = self.stream.flush() {
                self.error = Some(std::io::Error::new(e.kind(), e.to_string()));
                return Err(e);
            }
        }
        Ok(progressed)
    }
}

impl Processor for SocketSink {
    fn process(&mut self, inbox: &mut VecDeque<Item>, outbox: &mut VecDeque<Item>) -> bool {
        if self.error.is_some() {
            return false;
        }
        self.try_process(inbox, outbox).unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(src: &mut FileSource) -> (Vec<Vec<u8>>, bool) {
        let mut inbox = VecDeque::new();
        let mut outbox = VecDeque::new();
        src.process(&mut inbox, &mut outbox);
        let mut data = Vec::new();
        let mut done = false;
        for i in outbox {
            match i {
                Item::Data(b) => data.push(b),
                Item::Done => done = true,
                _ => {}
            }
        }
        (data, done)
    }

    #[test]
    fn emits_each_line_then_done() {
        let mut src = FileSource::from_lines(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        let (data, done) = run(&mut src);
        assert_eq!(data, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert!(done, "source terminates with Done");
        // Idempotent: a second pass produces nothing.
        assert_eq!(run(&mut src), (vec![], false));
    }

    #[test]
    fn reads_a_real_file() {
        let mut path = std::env::temp_dir();
        path.push(format!("bonsai-filesource-{}.txt", std::process::id()));
        std::fs::write(&path, "line1\nline2\n").unwrap();
        let mut src = FileSource::open(&path);
        let (data, done) = run(&mut src);
        assert_eq!(data, vec![b"line1".to_vec(), b"line2".to_vec()]);
        assert!(done);
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn missing_file_is_empty_source() {
        let mut src = FileSource::open(std::path::Path::new("/no/such/file/xyz"));
        assert_eq!(run(&mut src), (vec![], true)); // just Done
    }

    #[test]
    fn socket_source_reads_lines_then_done_on_eof() {
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            conn.write_all(b"alpha\nbeta\ngamma\r\n").unwrap(); // incl. a CRLF line
            conn.write_all(b"delta").unwrap(); // trailing partial line, flushed at EOF
                                               // drop conn -> EOF
        });
        let mut src = SocketSource::connect(&addr.to_string()).unwrap();
        let (mut lines, mut done) = (Vec::new(), false);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !done && std::time::Instant::now() < deadline {
            let (mut inbox, mut outbox) = (VecDeque::new(), VecDeque::new());
            src.process(&mut inbox, &mut outbox);
            for i in outbox {
                match i {
                    Item::Data(b) => lines.push(b),
                    Item::Done => done = true,
                    _ => {}
                }
            }
            if !done {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
        server.join().unwrap();
        assert!(done, "source terminates on peer EOF");
        assert_eq!(
            lines,
            vec![
                b"alpha".to_vec(),
                b"beta".to_vec(),
                b"gamma".to_vec(),
                b"delta".to_vec()
            ]
        );
    }

    #[test]
    fn socket_sink_writes_newline_records() {
        use std::io::{BufRead, BufReader};
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (conn, _) = listener.accept().unwrap();
            let mut r = BufReader::new(conn);
            let mut got = Vec::new();
            for _ in 0..2 {
                let mut line = String::new();
                r.read_line(&mut line).unwrap();
                got.push(line.trim_end().to_string());
            }
            got
        });
        let mut sink = SocketSink::connect(&addr.to_string()).unwrap();
        let mut inbox: VecDeque<Item> = VecDeque::new();
        inbox.push_back(Item::Data(b"one".to_vec()));
        inbox.push_back(Item::Data(b"two".to_vec()));
        sink.process(&mut inbox, &mut VecDeque::new());
        assert_eq!(
            server.join().unwrap(),
            vec!["one".to_string(), "two".to_string()]
        );
    }

    #[test]
    fn file_source_try_open_and_open_record_errors() {
        let missing = std::path::Path::new("/no/such/file/jet_missing_test");
        assert!(FileSource::try_open(missing).is_err());
        let src = FileSource::open(missing);
        assert!(src.error().is_some());
    }

    #[test]
    fn socket_source_bounds_unterminated_line_buffer() {
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let payload = vec![b'x'; 256]; // no newline
            let _ = conn.write_all(&payload);
            std::thread::sleep(std::time::Duration::from_millis(50));
        });
        let mut src = SocketSource::connect(&addr.to_string())
            .unwrap()
            .with_max_buf_bytes(64);
        let mut done = false;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while !done && std::time::Instant::now() < deadline {
            let (mut inbox, mut outbox) = (VecDeque::new(), VecDeque::new());
            src.process(&mut inbox, &mut outbox);
            for item in outbox {
                if matches!(item, Item::Done) {
                    done = true;
                }
            }
            if !done {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
        server.join().unwrap();
        assert!(done);
        assert!(src.error().is_some());
    }

    #[test]
    fn socket_sink_propagates_write_error() {
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (conn, _) = listener.accept().unwrap();
            drop(conn); // immediately close peer
        });
        let mut sink = SocketSink::connect(&addr.to_string()).unwrap();
        server.join().unwrap();

        let mut hit_err = false;
        for _ in 0..16 {
            let mut inbox = VecDeque::new();
            inbox.push_back(Item::Data(vec![b'a'; 4096]));
            if sink.try_process(&mut inbox, &mut VecDeque::new()).is_err() {
                hit_err = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(hit_err);
        assert!(sink.error().is_some());
    }
}
