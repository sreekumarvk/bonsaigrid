use codecs::{mc, sql as sql_codec};
use protocol::fixed::{try_read_i32_le, write_i32_le};
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use protocol::primitives::{data_frame, decode_string, null_frame, string_frame};
use security::credential::{bytes_to_hex, hash_password, MIN_PBKDF2_ITERATIONS};
use security::optable::{OP_CLIENT_AUTHENTICATION, OP_MAP_GET, OP_MAP_PUT, OP_MAP_REMOVE};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const BONSAI_BIN: &str = env!("CARGO_BIN_EXE_bonsaigrid");

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn free_contiguous_ports(count: u16) -> u16 {
    for _ in 0..64 {
        let base = free_port();
        if base.checked_add(count).is_none() {
            continue;
        }
        let mut held = Vec::with_capacity(count as usize);
        let mut ok = true;
        for off in 0..count {
            match TcpListener::bind(("127.0.0.1", base + off)) {
                Ok(l) => held.push(l),
                Err(_) => {
                    ok = false;
                    break;
                }
            }
        }
        if ok {
            drop(held);
            return base;
        }
    }
    panic!("failed to reserve {count} contiguous ports");
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn stop(&mut self) {
        if let Some(ref mut c) = self.0 {
            unsafe { libc::kill(c.id() as libc::pid_t, libc::SIGTERM) };
            let _ = c.wait();
            self.0 = None;
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(ref mut c) = self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn spawn_bonsai(args: &[&str], envs: &[(&str, &str)]) -> (u16, ChildGuard) {
    let cport = free_port();
    let mport = free_port();
    let tpc = free_contiguous_ports(1);
    let mut cmd = Command::new(BONSAI_BIN);
    cmd.args([
        "--client-port",
        &cport.to_string(),
        "--member-port",
        &mport.to_string(),
        "--tpc-base-port",
        &tpc.to_string(),
        "--cores",
        "1",
    ]);
    cmd.args(args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.stdout(Stdio::null()).stderr(Stdio::piped());
    let child = cmd.spawn().unwrap();
    let guard = ChildGuard(Some(child));
    wait_ready(cport);
    (cport, guard)
}

fn http_request(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> std::io::Result<(u16, String, String)> {
    let mut s = TcpStream::connect_timeout(
        &format!("127.0.0.1:{port}").parse().unwrap(),
        Duration::from_millis(800),
    )?;
    s.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    let mut has_cl = false;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("content-length") {
            has_cl = true;
        }
        req.push_str(k);
        req.push_str(": ");
        req.push_str(v);
        req.push_str("\r\n");
    }
    if let Some(b) = body {
        if !has_cl {
            req.push_str(&format!("Content-Length: {}\r\n", b.len()));
        }
    }
    req.push_str("\r\n");
    s.write_all(req.as_bytes())?;
    if let Some(b) = body {
        s.write_all(b)?;
    }
    s.flush()?;
    let mut raw = String::new();
    s.read_to_string(&mut raw)?;
    let (hdr, resp_body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let code = hdr
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((code, hdr.to_string(), resp_body.to_string()))
}

fn http_raw(port: u16, raw_bytes: &[u8]) -> std::io::Result<(u16, String)> {
    let mut s = TcpStream::connect_timeout(
        &format!("127.0.0.1:{port}").parse().unwrap(),
        Duration::from_millis(800),
    )?;
    s.set_read_timeout(Some(Duration::from_secs(10)))?;
    s.write_all(raw_bytes)?;
    s.flush()?;
    let mut raw = String::new();
    s.read_to_string(&mut raw)?;
    let (hdr, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let code = hdr
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((code, body.to_string()))
}

fn wait_ready(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok((200, _, _)) = http_request(port, "GET", "/hazelcast/health/ready", &[], None) {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("server on port {port} did not become ready in time");
}

fn basic_auth_header(user: &str, pass: &str) -> String {
    const TBL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let raw = format!("{user}:{pass}");
    let bytes = raw.as_bytes();
    let mut out = String::from("Basic ");
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = chunk.get(1).copied().unwrap_or(0) as usize;
        let b2 = chunk.get(2).copied().unwrap_or(0) as usize;
        out.push(TBL[b0 >> 2] as char);
        out.push(TBL[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
        out.push(if chunk.len() > 1 {
            TBL[((b1 & 0x0f) << 2) | (b2 >> 6)] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TBL[b2 & 0x3f] as char
        } else {
            '='
        });
    }
    out
}

fn read_wire_msg(s: &mut TcpStream) -> Vec<Frame> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        if let Some((frames, _)) = read_message(&buf) {
            return frames;
        }
        let n = s.read(&mut tmp).unwrap();
        assert!(n > 0, "unexpected EOF reading wire message");
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn connect_cp2(port: u16, cluster: &str, user: Option<&str>, pass: Option<&str>) -> TcpStream {
    let mut s = TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"CP2").unwrap();
    let mut c = vec![0u8; 40];
    write_i32_le(&mut c, 0, OP_CLIENT_AUTHENTICATION);
    c[33] = 1;
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(cluster),
        user.map(string_frame).unwrap_or_else(null_frame),
        pass.map(string_frame).unwrap_or_else(null_frame),
        string_frame("rust-test"),
    ];
    set_correlation_id(&mut frames, 1);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(&mut s);
    assert_eq!(msg_type(&resp), OP_CLIENT_AUTHENTICATION + 1);
    assert_eq!(resp[0].content[13], 0, "auth failed");
    s
}

fn send_cp2(s: &mut TcpStream, corr: i64, mut frames: Vec<Frame>) -> Vec<Frame> {
    set_correlation_id(&mut frames, corr);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(s);
    assert_eq!(correlation_id(&resp), corr);
    resp
}

fn decode_hz_error(resp: &[Frame]) -> Option<(i32, String, String)> {
    if msg_type(resp) != 0 || resp.len() < 6 {
        return None;
    }
    let code = try_read_i32_le(&resp[3].content, 0)?;
    let class = decode_string(&resp[4]).ok()?;
    let msg = if resp[5].is_null() {
        String::new()
    } else {
        decode_string(&resp[5]).ok()?
    };
    Some((code, class, msg))
}

fn json_data(s: &str) -> Vec<u8> {
    let mut out = vec![0u8; 12 + s.len()];
    out[4..8].copy_from_slice(&(-130i32).to_be_bytes());
    out[8..12].copy_from_slice(&(s.len() as i32).to_be_bytes());
    out[12..].copy_from_slice(s.as_bytes());
    out
}

fn str_data(s: &str) -> Vec<u8> {
    let mut out = vec![0u8; 12 + s.len()];
    out[4..8].copy_from_slice(&(-11i32).to_be_bytes());
    out[8..12].copy_from_slice(&(s.len() as i32).to_be_bytes());
    out[12..].copy_from_slice(s.as_bytes());
    out
}

fn map_put_raw(s: &mut TcpStream, corr: i64, map: &str, key: &[u8], val: &[u8]) -> Vec<Frame> {
    let mut c = vec![0u8; 32];
    write_i32_le(&mut c, 0, OP_MAP_PUT);
    send_cp2(
        s,
        corr,
        vec![
            Frame {
                flags: UNFRAGMENTED,
                content: c,
            },
            string_frame(map),
            data_frame(key),
            data_frame(val),
        ],
    )
}

fn map_get_raw(s: &mut TcpStream, corr: i64, map: &str, key: &[u8]) -> Option<Vec<u8>> {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, OP_MAP_GET);
    let resp = send_cp2(
        s,
        corr,
        vec![
            Frame {
                flags: UNFRAGMENTED,
                content: c,
            },
            string_frame(map),
            data_frame(key),
        ],
    );
    assert_eq!(msg_type(&resp), OP_MAP_GET + 1);
    if resp[1].is_null() {
        None
    } else {
        Some(resp[1].content.clone())
    }
}

fn map_remove_raw(s: &mut TcpStream, corr: i64, map: &str, key: &[u8]) {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, OP_MAP_REMOVE);
    let resp = send_cp2(
        s,
        corr,
        vec![
            Frame {
                flags: UNFRAGMENTED,
                content: c,
            },
            string_frame(map),
            data_frame(key),
        ],
    );
    assert_eq!(msg_type(&resp), OP_MAP_REMOVE + 1);
}

fn metric_value(body: &str, metric_line_prefix: &str) -> Option<f64> {
    for line in body.lines() {
        if line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix(metric_line_prefix) {
            if rest.starts_with(' ') {
                return rest.trim().parse::<f64>().ok();
            }
        }
    }
    None
}

// ---- Minimal strict RFC 8259 JSON AST for validating /ui/api/status & /ui/api/sql ----

#[derive(Debug, PartialEq)]
enum JsonVal {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<JsonVal>),
    Obj(BTreeMap<String, JsonVal>),
}

impl JsonVal {
    fn parse(input: &str) -> Result<Self, String> {
        let bytes = input.as_bytes();
        let mut p = 0;
        let v = Self::parse_val(bytes, &mut p)?;
        Self::skip_ws(bytes, &mut p);
        if p != bytes.len() {
            return Err(format!("trailing bytes at {p}"));
        }
        Ok(v)
    }

    fn skip_ws(b: &[u8], p: &mut usize) {
        while *p < b.len() && matches!(b[*p], b' ' | b'\t' | b'\r' | b'\n') {
            *p += 1;
        }
    }

    fn parse_str(b: &[u8], p: &mut usize) -> Result<String, String> {
        if b.get(*p) != Some(&b'"') {
            return Err("expected '\"'".into());
        }
        *p += 1;
        let mut s = String::new();
        while *p < b.len() {
            let ch = b[*p];
            if ch == b'"' {
                *p += 1;
                return Ok(s);
            }
            if ch == b'\\' {
                *p += 1;
                let esc = *b.get(*p).ok_or("eof in escape")?;
                *p += 1;
                match esc {
                    b'"' => s.push('"'),
                    b'\\' => s.push('\\'),
                    b'/' => s.push('/'),
                    b'b' => s.push('\x08'),
                    b'f' => s.push('\x0c'),
                    b'n' => s.push('\n'),
                    b'r' => s.push('\r'),
                    b't' => s.push('\t'),
                    b'u' => {
                        let hex =
                            std::str::from_utf8(b.get(*p..*p + 4).ok_or("short \\u")?).unwrap();
                        let u = u32::from_str_radix(hex, 16).map_err(|_| "bad \\u")?;
                        *p += 4;
                        if let Some(c) = char::from_u32(u) {
                            s.push(c);
                        }
                    }
                    _ => return Err("bad escape".into()),
                }
            } else {
                let tail = std::str::from_utf8(&b[*p..]).map_err(|_| "bad utf8")?;
                let c = tail.chars().next().ok_or("eof")?;
                s.push(c);
                *p += c.len_utf8();
            }
        }
        Err("unterminated str".into())
    }

    fn parse_val(b: &[u8], p: &mut usize) -> Result<Self, String> {
        Self::skip_ws(b, p);
        match b.get(*p) {
            Some(b'n') if b.get(*p..*p + 4) == Some(b"null") => {
                *p += 4;
                Ok(JsonVal::Null)
            }
            Some(b't') if b.get(*p..*p + 4) == Some(b"true") => {
                *p += 4;
                Ok(JsonVal::Bool(true))
            }
            Some(b'f') if b.get(*p..*p + 5) == Some(b"false") => {
                *p += 5;
                Ok(JsonVal::Bool(false))
            }
            Some(b'"') => Ok(JsonVal::Str(Self::parse_str(b, p)?)),
            Some(b'[') => {
                *p += 1;
                let mut arr = Vec::new();
                Self::skip_ws(b, p);
                if b.get(*p) == Some(&b']') {
                    *p += 1;
                    return Ok(JsonVal::Arr(arr));
                }
                loop {
                    arr.push(Self::parse_val(b, p)?);
                    Self::skip_ws(b, p);
                    match b.get(*p) {
                        Some(b',') => *p += 1,
                        Some(b']') => {
                            *p += 1;
                            return Ok(JsonVal::Arr(arr));
                        }
                        _ => return Err("expected ',' or ']'".into()),
                    }
                }
            }
            Some(b'{') => {
                *p += 1;
                let mut map = BTreeMap::new();
                Self::skip_ws(b, p);
                if b.get(*p) == Some(&b'}') {
                    *p += 1;
                    return Ok(JsonVal::Obj(map));
                }
                loop {
                    Self::skip_ws(b, p);
                    let k = Self::parse_str(b, p)?;
                    Self::skip_ws(b, p);
                    if b.get(*p) != Some(&b':') {
                        return Err("expected ':'".into());
                    }
                    *p += 1;
                    let v = Self::parse_val(b, p)?;
                    map.insert(k, v);
                    Self::skip_ws(b, p);
                    match b.get(*p) {
                        Some(b',') => *p += 1,
                        Some(b'}') => {
                            *p += 1;
                            return Ok(JsonVal::Obj(map));
                        }
                        _ => return Err("expected ',' or '}'".into()),
                    }
                }
            }
            Some(b'-' | b'0'..=b'9') => {
                let start = *p;
                while *p < b.len()
                    && matches!(b[*p], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                {
                    *p += 1;
                }
                Ok(JsonVal::Num(
                    String::from_utf8_lossy(&b[start..*p]).into_owned(),
                ))
            }
            other => Err(format!("unexpected byte {other:?} at {p}")),
        }
    }

    fn as_obj(&self) -> &BTreeMap<String, JsonVal> {
        match self {
            JsonVal::Obj(m) => m,
            other => panic!("expected object, got {other:?}"),
        }
    }

    fn as_arr(&self) -> &[JsonVal] {
        match self {
            JsonVal::Arr(a) => a,
            other => panic!("expected array, got {other:?}"),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            JsonVal::Str(s) => s,
            other => panic!("expected string, got {other:?}"),
        }
    }

    fn as_u64(&self) -> u64 {
        match self {
            JsonVal::Num(n) => n.parse::<u64>().unwrap(),
            other => panic!("expected u64 number, got {other:?}"),
        }
    }
}

fn resp_cmd(port: u16, cmd: &[u8]) -> String {
    let mut s = TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    s.write_all(cmd).unwrap();
    s.write_all(b"QUIT\r\n").unwrap();
    s.flush().unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).unwrap();
    String::from_utf8_lossy(&buf).into_owned()
}

fn memcache_cmd(port: u16, cmd: &[u8]) -> String {
    let mut s = TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    s.write_all(cmd).unwrap();
    s.write_all(b"quit\r\n").unwrap();
    s.flush().unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).unwrap();
    String::from_utf8_lossy(&buf).into_owned()
}

// =============================================================================
// 1. Memory Guardrails: reject, lru, lfu across Hazelcast / RESP / Memcache
// =============================================================================

#[test]
fn memory_cap_reject_enforces_oom_across_hazelcast_resp_and_memcache() {
    let (port, mut guard) =
        spawn_bonsai(&["--max-memory", "20K", "--eviction-policy", "reject"], &[]);
    let mut hz = connect_cp2(port, "dev", None, None);

    // Fill the store until Hazelcast MapPut rejects with OOM (error code 72).
    let payload = vec![b'x'; 2048];
    let mut inserted_keys = Vec::new();
    let mut saw_hz_oom = false;
    for i in 0..64 {
        let key = str_data(&format!("oom-k-{i}"));
        let resp = map_put_raw(&mut hz, i + 10, "oom_map", &key, &payload);
        if msg_type(&resp) == OP_MAP_PUT + 1 {
            inserted_keys.push(key);
        } else {
            let (code, class, msg) = decode_hz_error(&resp).expect("expected Hazelcast error");
            assert_eq!(
                code, 72,
                "expected OutOfMemoryError code 72, got {code}: {class} {msg}"
            );
            assert_eq!(class, "java.lang.OutOfMemoryError");
            saw_hz_oom = true;
            break;
        }
    }
    assert!(
        saw_hz_oom,
        "expected MapPut to hit OOM under --eviction-policy reject"
    );
    assert!(!inserted_keys.is_empty());

    // RESP SET must return -OOM.
    let big_val = "v".repeat(2048);
    let resp_out = resp_cmd(
        port,
        format!(
            "*3\r\n$3\r\nSET\r\n$7\r\nrespkey\r\n${}\r\n{big_val}\r\n",
            big_val.len()
        )
        .as_bytes(),
    );
    assert!(
        resp_out.starts_with("-OOM "),
        "expected RESP -OOM error, got: {resp_out:?}"
    );

    // Memcache set must return SERVER_ERROR out of memory.
    let mc_out = memcache_cmd(
        port,
        format!("set mckey 0 0 {}\r\n{big_val}\r\n", big_val.len()).as_bytes(),
    );
    assert!(
        mc_out.starts_with("SERVER_ERROR out of memory\r\n"),
        "expected Memcache SERVER_ERROR out of memory, got: {mc_out:?}"
    );

    // Check /metrics reflects OOM rejections >= 3 and bytes_used <= 20K.
    let (code, _, metrics_body) = http_request(port, "GET", "/metrics", &[], None).unwrap();
    assert_eq!(code, 200);
    let oom_rejs = metric_value(&metrics_body, "bonsaigrid_store_oom_rejections_total")
        .expect("missing bonsaigrid_store_oom_rejections_total");
    assert!(
        oom_rejs >= 3.0,
        "expected >= 3 OOM rejections, got {oom_rejs}"
    );
    let bytes_used =
        metric_value(&metrics_body, "bonsaigrid_store_bytes_used").expect("missing bytes_used");
    let bytes_limit =
        metric_value(&metrics_body, "bonsaigrid_store_bytes_limit").expect("missing bytes_limit");
    assert_eq!(bytes_limit, 20_480.0);
    assert!(
        bytes_used <= bytes_limit,
        "bytes_used ({bytes_used}) exceeded bytes_limit ({bytes_limit})"
    );

    // Freeing entries allows writes to succeed again.
    for (idx, k) in inserted_keys.iter().take(4).enumerate() {
        map_remove_raw(&mut hz, 1000 + idx as i64, "oom_map", k);
    }
    let after_free = map_put_raw(&mut hz, 2000, "oom_map", &str_data("post-free"), &payload);
    assert_eq!(
        msg_type(&after_free),
        OP_MAP_PUT + 1,
        "put after freeing space must succeed"
    );

    drop(hz);
    guard.stop();
}

#[test]
fn memory_cap_lru_and_lfu_evict_bounded_and_increment_eviction_metrics() {
    // 1. Default policy when --max-memory is set without --eviction-policy must be lru.
    let (port_lru, mut guard_lru) = spawn_bonsai(&["--max-memory", "24K"], &[]);
    let (status_code, _, status_body) =
        http_request(port_lru, "GET", "/ui/api/status", &[], None).unwrap();
    assert_eq!(status_code, 200);
    let status_json = JsonVal::parse(&status_body).unwrap();
    assert_eq!(
        status_json.as_obj()["memory"].as_obj()["evictionPolicy"].as_str(),
        "lru"
    );
    assert_eq!(
        status_json.as_obj()["memory"].as_obj()["bytesLimit"].as_u64(),
        24 * 1024
    );

    let mut hz = connect_cp2(port_lru, "dev", None, None);
    let hot_key = str_data("hot-lru");
    let val = vec![b'a'; 1536];
    assert_eq!(
        msg_type(&map_put_raw(&mut hz, 10, "lru_map", &hot_key, &val)),
        OP_MAP_PUT + 1
    );
    for i in 0..24 {
        std::thread::sleep(Duration::from_millis(2));
        assert!(map_get_raw(&mut hz, 100 + i, "lru_map", &hot_key).is_some());
        let cold_key = str_data(&format!("cold-lru-{i}"));
        let resp = map_put_raw(&mut hz, 200 + i, "lru_map", &cold_key, &val);
        assert_eq!(
            msg_type(&resp),
            OP_MAP_PUT + 1,
            "LRU put should evict instead of failing: {resp:?}"
        );
    }

    let (_, _, metrics_lru) = http_request(port_lru, "GET", "/metrics", &[], None).unwrap();
    let used_lru = metric_value(&metrics_lru, "bonsaigrid_store_bytes_used").unwrap();
    let limit_lru = metric_value(&metrics_lru, "bonsaigrid_store_bytes_limit").unwrap();
    let evict_lru = metric_value(&metrics_lru, "bonsaigrid_store_evictions_total").unwrap();
    let oom_lru = metric_value(&metrics_lru, "bonsaigrid_store_oom_rejections_total").unwrap();
    assert!(used_lru <= limit_lru, "used {used_lru} > limit {limit_lru}");
    assert!(evict_lru > 0.0, "expected LRU evictions > 0");
    assert_eq!(oom_lru, 0.0, "expected 0 OOM rejections under LRU");
    assert!(
        map_get_raw(&mut hz, 999, "lru_map", &hot_key).is_some(),
        "hot recently-read key should survive LRU eviction"
    );
    drop(hz);
    guard_lru.stop();

    // 2. LFU policy
    let (port_lfu, mut guard_lfu) =
        spawn_bonsai(&["--max-memory", "24K", "--eviction-policy", "lfu"], &[]);
    let mut hz_lfu = connect_cp2(port_lfu, "dev", None, None);
    let freq_key = str_data("hot-lfu");
    assert_eq!(
        msg_type(&map_put_raw(&mut hz_lfu, 10, "lfu_map", &freq_key, &val)),
        OP_MAP_PUT + 1
    );
    for g in 0..30 {
        assert!(map_get_raw(&mut hz_lfu, 20 + g, "lfu_map", &freq_key).is_some());
    }
    for i in 0..24 {
        let cold = str_data(&format!("cold-lfu-{i}"));
        let resp = map_put_raw(&mut hz_lfu, 100 + i, "lfu_map", &cold, &val);
        assert_eq!(msg_type(&resp), OP_MAP_PUT + 1);
    }
    let (_, _, metrics_lfu) = http_request(port_lfu, "GET", "/metrics", &[], None).unwrap();
    assert!(
        metric_value(&metrics_lfu, "bonsaigrid_store_bytes_used").unwrap()
            <= metric_value(&metrics_lfu, "bonsaigrid_store_bytes_limit").unwrap()
    );
    assert!(metric_value(&metrics_lfu, "bonsaigrid_store_evictions_total").unwrap() > 0.0);
    assert!(
        map_get_raw(&mut hz_lfu, 999, "lfu_map", &freq_key).is_some(),
        "frequently-accessed key should survive LFU eviction"
    );
    drop(hz_lfu);
    guard_lfu.stop();
}

// =============================================================================
// 2. Prometheus /metrics exposition (ops, store, connections, persistence, CP, WAN)
// =============================================================================

#[test]
fn prometheus_metrics_export_all_subsystems_histograms_persistence_cp_and_wan() {
    let dir = std::env::temp_dir().join(format!("bonsai-obs-metrics-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let persist_dir = dir.join("persist");
    let cp_dir = dir.join("cp");
    let wan_dir = dir.join("wan");
    std::fs::create_dir_all(&persist_dir).unwrap();
    std::fs::create_dir_all(&cp_dir).unwrap();
    std::fs::create_dir_all(&wan_dir).unwrap();
    let wan_port = free_port();

    let (port, mut guard) = spawn_bonsai(
        &[
            "--persistence",
            "async",
            "--persistence-dir",
            persist_dir.to_str().unwrap(),
            "--persistence-flush-ms",
            "5",
            "--persistence-snapshot-mb",
            "1",
            "--cp",
            "--cp-dir",
            cp_dir.to_str().unwrap(),
            "--wan-port",
            &wan_port.to_string(),
            "--wan-dir",
            wan_dir.to_str().unwrap(),
        ],
        &[],
    );

    // Exercise Hazelcast MapPut, MapGet (hit & miss), SQL, RESP, Memcache.
    let mut hz = connect_cp2(port, "dev", None, None);
    for i in 0..10 {
        let resp = map_put_raw(
            &mut hz,
            10 + i,
            "metrics_map",
            &str_data(&format!("mk{i}")),
            &str_data(&format!("mv{i}")),
        );
        assert_eq!(msg_type(&resp), OP_MAP_PUT + 1);
    }
    assert!(map_get_raw(&mut hz, 30, "metrics_map", &str_data("mk0")).is_some());
    assert!(map_get_raw(&mut hz, 31, "metrics_map", &str_data("missing")).is_none());

    let sql_resp = send_cp2(
        &mut hz,
        32,
        sql_codec::encode_execute_request("SELECT * FROM metrics_map", [7u8; 32], 100),
    );
    assert_ne!(msg_type(&sql_resp), 0, "SQL execute failed: {sql_resp:?}");
    drop(hz);

    assert_eq!(
        resp_cmd(port, b"*3\r\n$3\r\nSET\r\n$2\r\nrk\r\n$2\r\nrv\r\n"),
        "+OK\r\n+OK\r\n"
    );
    assert_eq!(
        memcache_cmd(port, b"set mck 0 0 3\r\nmcv\r\n"),
        "STORED\r\n+END\r\n".replace("+END\r\n", "")
    );

    // Allow async persistence thread to flush WAL & fsync.
    std::thread::sleep(Duration::from_millis(80));

    let (code, _, body) = http_request(port, "GET", "/metrics", &[], None).unwrap();
    assert_eq!(code, 200);

    // Operation requests & histograms for map_get, map_put, sql, memcache, resp
    for op in ["map_get", "map_put", "sql", "memcache", "resp"] {
        assert!(
            metric_value(
                &body,
                &format!("bonsaigrid_op_requests_total{{op=\"{op}\"}}")
            )
            .is_some_and(|v| v >= 1.0),
            "expected >= 1 request for op={op} in:\n{body}"
        );
        assert!(
            body.contains(&format!(
                "bonsaigrid_op_duration_seconds_bucket{{op=\"{op}\",le=\"0.00005\"}}"
            )),
            "missing histogram bucket for op={op}"
        );
        assert!(
            body.contains(&format!(
                "bonsaigrid_op_duration_seconds_bucket{{op=\"{op}\",le=\"+Inf\"}}"
            )),
            "missing +Inf bucket for op={op}"
        );
        assert!(
            metric_value(
                &body,
                &format!("bonsaigrid_op_duration_seconds_sum{{op=\"{op}\"}}")
            )
            .is_some(),
            "missing histogram sum for op={op}"
        );
        assert!(
            metric_value(
                &body,
                &format!("bonsaigrid_op_duration_seconds_count{{op=\"{op}\"}}")
            )
            .is_some_and(|v| v >= 1.0),
            "missing histogram count >= 1 for op={op}"
        );
    }

    // Store / slab metrics
    for name in [
        "bonsaigrid_store_bytes_used",
        "bonsaigrid_store_bytes_limit",
        "bonsaigrid_store_entries_total",
        "bonsaigrid_store_maps_total",
        "bonsaigrid_store_evictions_total",
        "bonsaigrid_store_oom_rejections_total",
        "bonsaigrid_store_hits_total",
        "bonsaigrid_store_misses_total",
    ] {
        assert!(metric_value(&body, name).is_some(), "missing {name}");
    }
    assert!(metric_value(&body, "bonsaigrid_store_bytes_used").unwrap() > 0.0);
    assert!(metric_value(&body, "bonsaigrid_store_entries_total").unwrap() >= 10.0);
    assert!(metric_value(&body, "bonsaigrid_store_hits_total").unwrap() >= 1.0);
    assert!(metric_value(&body, "bonsaigrid_store_misses_total").unwrap() >= 1.0);

    // Connections metrics
    assert!(metric_value(&body, "bonsaigrid_connections_active").is_some());
    assert!(metric_value(&body, "bonsaigrid_connections_accepted_total").unwrap() >= 4.0);
    assert!(metric_value(&body, "bonsaigrid_connections_closed_total").unwrap() >= 3.0);

    // Persistence metrics
    assert!(
        metric_value(&body, "bonsaigrid_persistence_wal_records_written_total").unwrap() >= 10.0
    );
    assert!(metric_value(&body, "bonsaigrid_persistence_wal_records_dropped_total").is_some());
    assert!(metric_value(&body, "bonsaigrid_persistence_fsync_total").unwrap() >= 1.0);
    assert!(body.contains("bonsaigrid_persistence_fsync_duration_seconds_bucket{le=\"+Inf\"}"));
    assert!(metric_value(&body, "bonsaigrid_persistence_snapshots_total").is_some());
    assert!(metric_value(&body, "bonsaigrid_persistence_snapshot_errors_total").is_some());

    // CP metrics on single-node (CP thread only runs in multi-node clusters)
    assert_eq!(
        metric_value(&body, "bonsaigrid_cp_groups"),
        Some(0.0),
        "expected 0 CP groups on single-node:\n{body}"
    );

    // WAN metrics
    for name in [
        "bonsaigrid_wan_queued_records",
        "bonsaigrid_wan_queued_bytes",
        "bonsaigrid_wan_shipped_batches_total",
        "bonsaigrid_wan_errors_total",
    ] {
        assert!(metric_value(&body, name).is_some(), "missing {name}");
    }

    guard.stop();

    // Multi-node CP cluster exports live Raft/CP group metrics
    let c0 = free_port();
    let m0 = free_port();
    let t0 = free_contiguous_ports(1);
    let c1 = free_port();
    let m1 = free_port();
    let t1 = free_contiguous_ports(1);
    let peers = format!("127.0.0.1:{c0}@{m0},127.0.0.1:{c1}@{m1}");
    let cp0 = dir.join("cp0");
    let cp1 = dir.join("cp1");
    std::fs::create_dir_all(&cp0).unwrap();
    std::fs::create_dir_all(&cp1).unwrap();

    let mut n0 = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--bind-host",
                "127.0.0.1",
                "--client-port",
                &c0.to_string(),
                "--member-port",
                &m0.to_string(),
                "--tpc-base-port",
                &t0.to_string(),
                "--cores",
                "1",
                "--peers",
                &peers,
                "--cp",
                "--cp-group-size",
                "2",
                "--cp-dir",
                cp0.to_str().unwrap(),
                "--hb-interval-ms",
                "100",
                "--hb-timeout-ms",
                "400",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    let mut n1 = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--bind-host",
                "127.0.0.1",
                "--client-port",
                &c1.to_string(),
                "--member-port",
                &m1.to_string(),
                "--tpc-base-port",
                &t1.to_string(),
                "--cores",
                "1",
                "--peers",
                &peers,
                "--cp",
                "--cp-group-size",
                "2",
                "--cp-dir",
                cp1.to_str().unwrap(),
                "--hb-interval-ms",
                "100",
                "--hb-timeout-ms",
                "400",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));

    let cp_deadline = Instant::now() + Duration::from_secs(10);
    let mut cp_metrics = String::new();
    while Instant::now() < cp_deadline {
        if let Ok((200, _, m)) = http_request(c0, "GET", "/metrics", &[], None) {
            if metric_value(&m, "bonsaigrid_cp_groups") == Some(1.0)
                && (metric_value(&m, "bonsaigrid_cp_is_leader{group=\"default\"}") == Some(1.0)
                    || http_request(c1, "GET", "/metrics", &[], None)
                        .ok()
                        .and_then(|(_, _, m1)| {
                            metric_value(&m1, "bonsaigrid_cp_is_leader{group=\"default\"}")
                        })
                        == Some(1.0))
            {
                cp_metrics = m;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        metric_value(&cp_metrics, "bonsaigrid_cp_groups"),
        Some(1.0),
        "expected 1 CP group on 2-node --cp cluster:\n{cp_metrics}"
    );
    assert!(cp_metrics.contains("bonsaigrid_cp_term{group=\"default\"}"));
    assert!(cp_metrics.contains("bonsaigrid_cp_is_leader{group=\"default\"}"));
    assert!(cp_metrics.contains("bonsaigrid_cp_commit_index{group=\"default\"}"));
    assert!(cp_metrics.contains("bonsaigrid_cp_last_applied{group=\"default\"}"));

    n0.stop();
    n1.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

// =============================================================================
// 3. Built-in /ui, /ui/api/status, /ui/api/sql (unsecured + RBAC-gated)
// =============================================================================

#[test]
fn ui_unsecured_html_status_sql_and_http_framing() {
    let (port, mut guard) = spawn_bonsai(&["--max-memory", "64M"], &[]);

    // GET /ui -> 200 HTML with zero external CDN / script / link references
    let (code, hdr, html) = http_request(port, "GET", "/ui", &[], None).unwrap();
    assert_eq!(code, 200);
    assert!(hdr.to_ascii_lowercase().contains("text/html"));
    assert!(html.contains("BonsaiGrid"));
    assert!(!html.contains("http://") && !html.contains("https://"));
    assert!(!html.contains("<script src="));
    assert!(!html.contains("<link "));

    // Populate a map + SQL mapping so /ui/api/status and /ui/api/sql see live rows
    let mut hz = connect_cp2(port, "dev", None, None);
    let resp = map_put_raw(
        &mut hz,
        10,
        "orders",
        &str_data("ord1"),
        &json_data(r#"{"item":"alpha"}"#),
    );
    assert_eq!(msg_type(&resp), OP_MAP_PUT + 1);
    let map_sql = send_cp2(
        &mut hz,
        11,
        sql_codec::encode_execute_request(
            "CREATE MAPPING orders (__key VARCHAR, item VARCHAR) TYPE IMap OPTIONS ('keyFormat'='varchar', 'valueFormat'='json-flat')",
            [9u8; 32],
            10,
        ),
    );
    assert_ne!(msg_type(&map_sql), 0, "CREATE MAPPING failed: {map_sql:?}");
    drop(hz);

    // GET /ui/api/status -> 200 JSON with expected sections
    let (scode, shdr, sbody) = http_request(port, "GET", "/ui/api/status", &[], None).unwrap();
    assert_eq!(scode, 200);
    assert!(shdr.to_ascii_lowercase().contains("application/json"));
    let sj = JsonVal::parse(&sbody).expect("invalid /ui/api/status JSON");
    let root = sj.as_obj();
    for key in [
        "node",
        "cluster",
        "memory",
        "maps",
        "cp",
        "persistence",
        "wan",
        "connections",
    ] {
        assert!(root.contains_key(key), "missing {key} in /ui/api/status");
    }
    assert_eq!(root["cluster"].as_obj()["name"].as_str(), "dev");
    assert_eq!(
        root["memory"].as_obj()["bytesLimit"].as_u64(),
        64 * 1024 * 1024
    );
    assert_eq!(root["memory"].as_obj()["evictionPolicy"].as_str(), "lru");
    let maps = root["maps"].as_arr();
    assert!(
        maps.iter()
            .any(|m| m.as_obj()["name"].as_str() == "orders"
                && m.as_obj()["entryCount"].as_u64() == 1),
        "expected orders map in status: {sbody}"
    );

    // POST /ui/api/sql -> SELECT succeeds (testing JSON escapes including \u0020 and \n)
    let (qcode, _, qbody) = http_request(
        port,
        "POST",
        "/ui/api/sql",
        &[("Content-Type", "application/json")],
        Some(br#"{"sql":"SELECT *\u0020FROM\norders"}"#),
    )
    .unwrap();
    assert_eq!(qcode, 200, "SQL SELECT failed: {qbody}");
    let qj = JsonVal::parse(&qbody).expect("invalid SQL JSON");
    let cols = qj.as_obj()["columns"].as_arr();
    let rows = qj.as_obj()["rows"].as_arr();
    assert!(!cols.is_empty());
    assert_eq!(rows.len(), 1);
    let row_cells: Vec<&str> = rows[0].as_arr().iter().map(JsonVal::as_str).collect();
    assert!(row_cells.contains(&"ord1") && row_cells.contains(&"alpha"));

    // POST /ui/api/sql rejects INSERT / CREATE MAPPING / malformed SQL with 400
    for bad_sql in [
        r#"{"sql":"INSERT INTO orders (__key, this) VALUES ('k2', 'v2')"}"#,
        r#"{"sql":"DROP TABLE orders"}"#,
        r#"{"sql":"SELECT STREAM * FROM orders"}"#,
        r#"{"sql":"NOT VALID SQL"}"#,
    ] {
        let (bcode, _, _) = http_request(
            port,
            "POST",
            "/ui/api/sql",
            &[("Content-Type", "application/json")],
            Some(bad_sql.as_bytes()),
        )
        .unwrap();
        assert_eq!(bcode, 400, "expected 400 for {bad_sql}");
    }

    // Method not allowed -> 405
    assert_eq!(
        http_request(port, "POST", "/ui", &[], Some(b"")).unwrap().0,
        405
    );
    assert_eq!(
        http_request(port, "POST", "/ui/api/status", &[], Some(b""))
            .unwrap()
            .0,
        405
    );
    assert_eq!(
        http_request(port, "GET", "/ui/api/sql", &[], None)
            .unwrap()
            .0,
        405
    );

    // Reactor HTTP framing checks: chunked -> 411/400, conflicting Content-Length -> 400, > 64K -> 413
    let (chunk_code, _) = http_raw(
        port,
        b"POST /ui/api/sql HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
    )
    .unwrap();
    assert!(matches!(chunk_code, 400 | 411), "got {chunk_code}");

    let (cl_conflict, _) = http_raw(
        port,
        b"POST /ui/api/sql HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nContent-Length: 10\r\n\r\nhello",
    )
    .unwrap();
    assert_eq!(cl_conflict, 400);

    let (too_big, _) = http_raw(
        port,
        b"POST /ui/api/sql HTTP/1.1\r\nHost: localhost\r\nContent-Length: 999999\r\n\r\n",
    )
    .unwrap();
    assert_eq!(too_big, 413);

    guard.stop();
}

fn write_rbac_security_json(path: &PathBuf) {
    let salt = [0x42u8; 16];
    let hash_no_ui = hash_password(b"nouipw", &salt, MIN_PBKDF2_ITERATIONS);
    let hash_viewer = hash_password(b"viewerpw", &salt, MIN_PBKDF2_ITERATIONS);
    let hash_admin = hash_password(b"adminpw", &salt, MIN_PBKDF2_ITERATIONS);
    let salt_hex = bytes_to_hex(&salt);

    let json = format!(
        r#"{{
  "principals": [
    {{
      "name": "no_ui",
      "credential": {{"salt_hex": "{salt_hex}", "hash_hex": "{}", "iterations": {MIN_PBKDF2_ITERATIONS}}},
      "permissions": [
        {{"resource_type": "map", "name": "public*", "actions": ["read"]}}
      ]
    }},
    {{
      "name": "viewer",
      "credential": {{"salt_hex": "{salt_hex}", "hash_hex": "{}", "iterations": {MIN_PBKDF2_ITERATIONS}}},
      "permissions": [
        {{"resource_type": "cluster", "name": "*", "actions": ["read"]}},
        {{"resource_type": "sql", "name": "*", "actions": ["read"]}},
        {{"resource_type": "map", "name": "public*", "actions": ["read"]}}
      ]
    }},
    {{
      "name": "ops",
      "admin": true,
      "credential": {{"salt_hex": "{salt_hex}", "hash_hex": "{}", "iterations": {MIN_PBKDF2_ITERATIONS}}},
      "permissions": []
    }}
  ]
}}"#,
        bytes_to_hex(&hash_no_ui),
        bytes_to_hex(&hash_viewer),
        bytes_to_hex(&hash_admin),
    );
    std::fs::write(path, json).unwrap();
}

#[test]
fn ui_rbac_and_live_mc_operations_enforce_auth_and_permissions() {
    let dir = std::env::temp_dir().join(format!("bonsai-ui-rbac-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let sec_path = dir.join("security.json");
    write_rbac_security_json(&sec_path);

    let admin_token = "super-secret-bearer-token";
    let (port, mut guard) = spawn_bonsai(
        &[
            "--security-config",
            sec_path.to_str().unwrap(),
            "--admin-token",
            admin_token,
        ],
        &[("BONSAI_SECRET_DEMO", "do-not-leak-me")],
    );

    // Seed public_items and secret_items as admin over CP2
    let mut admin_hz = connect_cp2(port, "dev", Some("ops"), Some("adminpw"));
    assert_eq!(
        msg_type(&map_put_raw(
            &mut admin_hz,
            10,
            "public_items",
            &str_data("pk1"),
            &str_data("pval1")
        )),
        OP_MAP_PUT + 1
    );
    assert_eq!(
        msg_type(&map_put_raw(
            &mut admin_hz,
            11,
            "secret_items",
            &str_data("sk1"),
            &str_data("sval1")
        )),
        OP_MAP_PUT + 1
    );

    // 1. Unauthenticated / wrong credentials -> 401 on ALL /ui routes
    for (method, path, body) in [
        ("GET", "/ui", None),
        ("GET", "/ui/api/status", None),
        (
            "POST",
            "/ui/api/sql",
            Some(&br#"{"sql":"SELECT * FROM public_items"}"#[..]),
        ),
    ] {
        assert_eq!(
            http_request(port, method, path, &[], body).unwrap().0,
            401,
            "unauthenticated {method} {path} must return 401"
        );
        let bad_basic = basic_auth_header("ops", "wrong-pass");
        assert_eq!(
            http_request(port, method, path, &[("Authorization", &bad_basic)], body)
                .unwrap()
                .0,
            401,
            "wrong Basic creds on {method} {path} must return 401"
        );
        assert_eq!(
            http_request(
                port,
                method,
                path,
                &[("Authorization", "Bearer wrong-token")],
                body
            )
            .unwrap()
            .0,
            401,
            "wrong Bearer token on {method} {path} must return 401"
        );
    }

    // 2. Non-privileged user lacking Cluster:Read & Sql -> 403 on all /ui routes
    let no_ui_hdr = basic_auth_header("no_ui", "nouipw");
    assert_eq!(
        http_request(port, "GET", "/ui", &[("Authorization", &no_ui_hdr)], None)
            .unwrap()
            .0,
        403
    );
    assert_eq!(
        http_request(
            port,
            "GET",
            "/ui/api/status",
            &[("Authorization", &no_ui_hdr)],
            None
        )
        .unwrap()
        .0,
        403
    );
    assert_eq!(
        http_request(
            port,
            "POST",
            "/ui/api/sql",
            &[("Authorization", &no_ui_hdr)],
            Some(br#"{"sql":"SELECT * FROM public_items"}"#)
        )
        .unwrap()
        .0,
        403
    );

    // 3. Viewer user: Cluster:Read + Sql:Read + Map(public*):Read
    let viewer_hdr = basic_auth_header("viewer", "viewerpw");
    assert_eq!(
        http_request(port, "GET", "/ui", &[("Authorization", &viewer_hdr)], None)
            .unwrap()
            .0,
        200
    );
    assert_eq!(
        http_request(
            port,
            "GET",
            "/ui/api/status",
            &[("Authorization", &viewer_hdr)],
            None
        )
        .unwrap()
        .0,
        200
    );
    assert_eq!(
        http_request(
            port,
            "POST",
            "/ui/api/sql",
            &[("Authorization", &viewer_hdr)],
            Some(br#"{"sql":"SELECT * FROM public_items"}"#)
        )
        .unwrap()
        .0,
        200
    );
    // Ungranted table -> 403
    assert_eq!(
        http_request(
            port,
            "POST",
            "/ui/api/sql",
            &[("Authorization", &viewer_hdr)],
            Some(br#"{"sql":"SELECT * FROM secret_items"}"#)
        )
        .unwrap()
        .0,
        403
    );
    // Malformed SQL by non-admin fails closed with 403
    assert_eq!(
        http_request(
            port,
            "POST",
            "/ui/api/sql",
            &[("Authorization", &viewer_hdr)],
            Some(br#"{"sql":"SELECT FROM"}"#)
        )
        .unwrap()
        .0,
        403
    );

    // 4. Admin Basic and Bearer admin_token -> 200 on all /ui routes including secret_items
    let admin_hdr = basic_auth_header("ops", "adminpw");
    let bearer_hdr = format!("Bearer {admin_token}");
    for auth in [&admin_hdr, &bearer_hdr] {
        assert_eq!(
            http_request(port, "GET", "/ui", &[("Authorization", auth)], None)
                .unwrap()
                .0,
            200
        );
        assert_eq!(
            http_request(
                port,
                "GET",
                "/ui/api/status",
                &[("Authorization", auth)],
                None
            )
            .unwrap()
            .0,
            200
        );
        assert_eq!(
            http_request(
                port,
                "POST",
                "/ui/api/sql",
                &[("Authorization", auth)],
                Some(br#"{"sql":"SELECT * FROM secret_items"}"#)
            )
            .unwrap()
            .0,
            200
        );
        assert_eq!(
            http_request(
                port,
                "POST",
                "/ui/api/sql",
                &[("Authorization", auth)],
                Some(br#"{"sql":"INSERT INTO secret_items (__key, this) VALUES ('x', 'y')"}"#)
            )
            .unwrap()
            .0,
            400
        );
    }

    // 5. Live Hazelcast binary client MC* checks: non-admin denied, admin succeeds
    let mut viewer_hz = connect_cp2(port, "dev", Some("viewer"), Some("viewerpw"));
    for (idx, req) in [
        mc::encode_get_cluster_metadata_request(),
        mc::encode_change_cluster_state_request(2),
        mc::encode_get_map_config_request("public_items"),
        mc::encode_get_system_properties_request(),
        mc::encode_get_thread_dump_request(false),
        mc::encode_op38_get_cluster_name_request(),
        mc::encode_get_diagnostics_config_request(),
    ]
    .into_iter()
    .enumerate()
    {
        let resp = send_cp2(&mut viewer_hz, 50 + idx as i64, req);
        let (_, class, _) = decode_hz_error(&resp).expect("non-admin MC op must fail");
        assert_eq!(class, "java.security.AccessControlException");
    }
    drop(viewer_hz);

    // Admin MC* operations
    let meta_resp = send_cp2(
        &mut admin_hz,
        100,
        mc::encode_get_cluster_metadata_request(),
    );
    let meta = mc::decode_get_cluster_metadata_response(&meta_resp).unwrap();
    assert_eq!(meta.current_state, 0);
    assert_eq!(meta.member_version, "5.8.0");

    // MCChangeClusterState(2 = FROZEN) -> reflected in MCGetClusterMetadata, /ui/api/status, MCPollMCEvents
    let ch_resp = send_cp2(
        &mut admin_hz,
        101,
        mc::encode_change_cluster_state_request(2),
    );
    assert_eq!(msg_type(&ch_resp), mc::MC_CHANGE_CLUSTER_STATE_RESP);
    let meta2 = mc::decode_get_cluster_metadata_response(&send_cp2(
        &mut admin_hz,
        102,
        mc::encode_get_cluster_metadata_request(),
    ))
    .unwrap();
    assert_eq!(meta2.current_state, 2);
    let (_, _, st_frozen) = http_request(
        port,
        "GET",
        "/ui/api/status",
        &[("Authorization", &bearer_hdr)],
        None,
    )
    .unwrap();
    assert_eq!(
        JsonVal::parse(&st_frozen).unwrap().as_obj()["cluster"].as_obj()["state"].as_str(),
        "FROZEN"
    );
    let events = mc::decode_poll_mc_events_response(&send_cp2(
        &mut admin_hz,
        103,
        mc::encode_poll_mc_events_request(),
    ))
    .unwrap();
    assert!(events.iter().any(|e| e.data_json.contains("FROZEN")));
    // Restore ACTIVE (0)
    assert_eq!(
        msg_type(&send_cp2(
            &mut admin_hz,
            104,
            mc::encode_change_cluster_state_request(0)
        )),
        mc::MC_CHANGE_CLUSTER_STATE_RESP
    );

    // MCUpdateMapConfig + MCGetMapConfig
    assert_eq!(
        msg_type(&send_cp2(
            &mut admin_hz,
            105,
            mc::encode_update_map_config_request(&mc::McUpdateMapConfigRequest {
                map_name: "public_items".into(),
                time_to_live_seconds: 0,
                max_idle_seconds: 90,
                eviction_policy: 1,
                read_backup_data: false,
                max_size: 450,
                max_size_policy: 0,
                wan_replication_ref: None,
            })
        )),
        mc::MC_UPDATE_MAP_CONFIG_RESP
    );
    let mcfg = mc::decode_get_map_config_response(&send_cp2(
        &mut admin_hz,
        106,
        mc::encode_get_map_config_request("public_items"),
    ))
    .unwrap();
    assert_eq!(mcfg.max_size, 450);
    assert_eq!(mcfg.eviction_policy, 1);
    assert_eq!(mcfg.max_idle_seconds, 90);

    // MCGetSystemProperties redacts secrets
    let props = mc::decode_get_system_properties_response(&send_cp2(
        &mut admin_hz,
        107,
        mc::encode_get_system_properties_request(),
    ))
    .unwrap();
    assert!(!props.iter().any(|(_, v)| v.contains("do-not-leak-me")));
    assert!(!props.iter().any(|(_, v)| v.contains(admin_token)));
    assert!(props
        .iter()
        .any(|(k, v)| k == "BONSAI_SECRET_DEMO" && v == "[REDACTED]"));

    // MCGetThreadDump, MCOp38GetClusterName, MCGetMemberConfig, MCReadMetrics
    let dump = mc::decode_get_thread_dump_response(&send_cp2(
        &mut admin_hz,
        108,
        mc::encode_get_thread_dump_request(true),
    ))
    .unwrap();
    assert!(dump.contains("BonsaiGrid") && dump.contains("cluster=dev"));

    let cname = mc::decode_op38_get_cluster_name_response(&send_cp2(
        &mut admin_hz,
        109,
        mc::encode_op38_get_cluster_name_request(),
    ))
    .unwrap();
    assert_eq!(cname, "dev");

    let mem_cfg = mc::decode_get_member_config_response(&send_cp2(
        &mut admin_hz,
        110,
        mc::encode_get_member_config_request(),
    ))
    .unwrap();
    assert!(mem_cfg.contains("\"clusterName\":\"dev\""));

    let (elements, next_sequence) = mc::decode_read_metrics_response(&send_cp2(
        &mut admin_hz,
        111,
        mc::encode_read_metrics_request(None, 0),
    ))
    .unwrap();
    assert_eq!(next_sequence, 1);
    assert!(!elements.is_empty());

    // MCUpdateDiagnosticsConfig + MCGetDiagnosticsConfig
    let diag_req = mc::McDiagnosticsConfig {
        enabled: true,
        include_epoch_time: false,
        max_rolled_file_size_mb: 32.0,
        max_rolled_file_count: 7,
        auto_off_duration_minutes: 15,
        file_name_prefix: Some("bonsai-diag".into()),
        output_type: "STDOUT".into(),
        log_directory: Some("/tmp".into()),
        properties: vec![("k".into(), "v".into())],
    };
    assert_eq!(
        msg_type(&send_cp2(
            &mut admin_hz,
            112,
            mc::encode_update_diagnostics_config_request(&diag_req)
        )),
        mc::MC_UPDATE_DIAGNOSTICS_CONFIG_RESP
    );
    let diag_got = mc::decode_get_diagnostics_config_response(&send_cp2(
        &mut admin_hz,
        113,
        mc::encode_get_diagnostics_config_request(),
    ))
    .unwrap();
    assert!(diag_got.is_configured);
    assert!(diag_got.config.enabled);
    assert_eq!(diag_got.config.max_rolled_file_count, 7);
    assert_eq!(diag_got.config.output_type, "STDOUT");

    // MCApplyMCConfig + MCMatchMCConfig
    assert_eq!(
        msg_type(&send_cp2(
            &mut admin_hz,
            114,
            mc::encode_apply_mc_config_request(&mc::McApplyMcConfigRequest {
                e_tag: "test-etag-1".into(),
                client_bw_list_mode: 0,
                client_bw_list_entries: vec![],
            })
        )),
        mc::MC_APPLY_MC_CONFIG_RESP
    );
    assert!(mc::decode_match_mc_config_response(&send_cp2(
        &mut admin_hz,
        115,
        mc::encode_match_mc_config_request("test-etag-1")
    ))
    .unwrap());
    assert!(!mc::decode_match_mc_config_response(&send_cp2(
        &mut admin_hz,
        116,
        mc::encode_match_mc_config_request("wrong-etag")
    ))
    .unwrap());

    // MCRunScript & MCRunConsoleCommand -> UNSUPPORTED_OPERATION (61)
    let script_resp = send_cp2(
        &mut admin_hz,
        117,
        mc::encode_run_script_request("js", "1+1"),
    );
    let (scode, sclass, _) = decode_hz_error(&script_resp).unwrap();
    assert_eq!(scode, 61);
    assert_eq!(sclass, "java.lang.UnsupportedOperationException");

    let console_resp = send_cp2(
        &mut admin_hz,
        118,
        mc::encode_run_console_command_request(None, "help"),
    );
    let (ccode, cclass, _) = decode_hz_error(&console_resp).unwrap();
    assert_eq!(ccode, 61);
    assert_eq!(cclass, "java.lang.UnsupportedOperationException");

    drop(admin_hz);
    guard.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
