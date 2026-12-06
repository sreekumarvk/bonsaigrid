use protocol::fixed::write_i32_le;
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use protocol::primitives::{data_frame, null_frame, string_frame};
use security::optable::{OP_CLIENT_AUTHENTICATION, OP_MAP_GET, OP_MAP_PUT};
use server::events::EventBroker;
use server::handlers::http_health_with_state;
use server::reactor::{self, ReactorConfig};
use server::shutdown::ShutdownFlag;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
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
        for offset in 0..count {
            match TcpListener::bind(("127.0.0.1", base + offset)) {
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
    fn signal_and_wait(&mut self, sig: libc::c_int) -> (i32, Duration) {
        let start = Instant::now();
        if let Some(ref mut c) = self.0 {
            unsafe { libc::kill(c.id() as libc::pid_t, sig) };
            let st = c.wait().unwrap();
            self.0 = None;
            return (st.code().unwrap_or(-1), start.elapsed());
        }
        (-1, Duration::ZERO)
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

fn http_get(port: u16, path: &str) -> std::io::Result<(u16, String)> {
    let mut s = TcpStream::connect_timeout(
        &format!("127.0.0.1:{port}").parse().unwrap(),
        Duration::from_millis(500),
    )?;
    s.set_read_timeout(Some(Duration::from_secs(2)))?;
    s.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes(),
    )?;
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
        if let Ok((200, _)) = http_get(port, "/hazelcast/health/ready") {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("server on port {port} did not become ready");
}

fn wait_cluster_size(port: u16, expected: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok((200, body)) = http_get(port, "/hazelcast/health/cluster-size") {
            if body.trim() == expected.to_string() {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let last = http_get(port, "/hazelcast/health/cluster-size");
    panic!("node :{port} did not reach cluster-size {expected}: {last:?}");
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

fn connect_and_auth(port: u16) -> TcpStream {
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
        string_frame("dev"),
        null_frame(),
        null_frame(),
        string_frame("rust-test"),
    ];
    set_correlation_id(&mut frames, 1);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(&mut s);
    assert_eq!(msg_type(&resp), OP_CLIENT_AUTHENTICATION + 1);
    assert_eq!(resp[0].content[13], 0);
    s
}

fn str_data(s: &str) -> Vec<u8> {
    let mut out = vec![0u8; 12 + s.len()];
    out[4..8].copy_from_slice(&(-11i32).to_be_bytes());
    out[8..12].copy_from_slice(&(s.len() as i32).to_be_bytes());
    out[12..].copy_from_slice(s.as_bytes());
    out
}

fn map_put(s: &mut TcpStream, corr: i64, map: &str, key: &[u8], val: &[u8]) {
    let mut c = vec![0u8; 32];
    write_i32_le(&mut c, 0, OP_MAP_PUT);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(map),
        data_frame(key),
        data_frame(val),
    ];
    set_correlation_id(&mut frames, corr);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(s);
    assert_eq!(msg_type(&resp), OP_MAP_PUT + 1);
    assert_eq!(correlation_id(&resp), corr);
}

fn map_get(s: &mut TcpStream, corr: i64, map: &str, key: &[u8]) -> Option<Vec<u8>> {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, OP_MAP_GET);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(map),
        data_frame(key),
    ];
    set_correlation_id(&mut frames, corr);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(s);
    assert_eq!(msg_type(&resp), OP_MAP_GET + 1);
    assert_eq!(correlation_id(&resp), corr);
    if resp[1].is_null() {
        None
    } else {
        Some(resp[1].content.clone())
    }
}

#[test]
fn sigterm_and_sigint_exit_zero_and_idle_keepalive_does_not_stall() {
    for sig in [libc::SIGTERM, libc::SIGINT] {
        let cport = free_port();
        let mport = free_port();
        let tpc = free_contiguous_ports(2);
        let mut child = ChildGuard(Some(
            Command::new(BONSAI_BIN)
                .args([
                    "--client-port",
                    &cport.to_string(),
                    "--member-port",
                    &mport.to_string(),
                    "--tpc-base-port",
                    &tpc.to_string(),
                    "--cores",
                    "2",
                    "--shutdown-drain-ms",
                    "5000",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        ));
        wait_ready(cport);

        // Hold both an idle binary keepalive socket and an idle HTTP/1.1 keepalive socket.
        let mut bin_conn = connect_and_auth(cport);
        map_put(&mut bin_conn, 10, "m", &str_data("k1"), &str_data("v1"));
        let mut http_keepalive = TcpStream::connect(format!("127.0.0.1:{cport}")).unwrap();
        http_keepalive
            .write_all(b"GET /hazelcast/health/ready HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        let mut buf = [0u8; 256];
        let n = http_keepalive.read(&mut buf).unwrap();
        assert!(String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200"));

        let (code, elapsed) = child.signal_and_wait(sig);
        assert_eq!(code, 0, "signal {sig} must exit 0");
        assert!(
            elapsed < Duration::from_secs(2),
            "idle keepalive stalled shutdown for {elapsed:?} (drain_ms=5000)"
        );
    }
}

#[test]
fn readiness_transitions_to_503_and_inflight_deferred_drains_before_exit() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let shutdown = ShutdownFlag::new();
    let inflight = Arc::new(AtomicUsize::new(0));
    let broker = Arc::new(EventBroker::new((1, 1)));
    let exited = Arc::new(AtomicUsize::new(0));

    let sh_r = shutdown.clone();
    let sh_arc = shutdown.clone_arc();
    let inf_r = inflight.clone();
    let br_r = broker.clone();
    let ex_r = exited.clone();

    let handle = std::thread::spawn(move || {
        let res = reactor::run_ex(
            vec![listener],
            ReactorConfig::new(
                |_msg, _cid, _cert, _out| {},
                move |_method, path, _auth| {
                    let draining = sh_r.is_draining();
                    let live = if draining { 0 } else { 1 };
                    http_health_with_state(path, live, draining)
                },
                |_cmd, _cid, _cert, _out| false,
                |_cmd, _cid, _cert, _out| false,
                |_cid, _out| {},
                |_cid| {},
                || {},
            )
            .with_broker(Some(br_r))
            .with_shutdown(Some(sh_arc))
            .with_inflight_counter(Some(inf_r))
            .with_shutdown_drain_ms(5000),
        );
        assert!(res.is_ok());
        ex_r.store(1, Ordering::Release);
    });

    // Open two connections before drain starts: conn1 checks 200 OK now; conn2 stays
    // open until draining begins so we can observe the live 503 transition.
    let mut conn1 = TcpStream::connect(addr).unwrap();
    conn1
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut conn2 = TcpStream::connect(addr).unwrap();
    conn2
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();

    conn1
        .write_all(b"GET /hazelcast/health/ready HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut buf = [0u8; 512];
    let n = conn1.read(&mut buf).unwrap();
    assert!(String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200"));

    // Simulate an active in-flight deferred op, then start draining.
    inflight.store(1, Ordering::Release);
    shutdown.set_draining();
    broker.wake_reactors();

    // Readiness endpoint on the pre-opened socket must now report 503 NOT READY.
    conn2
        .write_all(b"GET /hazelcast/health/ready HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let n2 = conn2.read(&mut buf).unwrap();
    let resp2 = String::from_utf8_lossy(&buf[..n2]);
    assert!(
        resp2.starts_with("HTTP/1.1 503"),
        "expected 503, got {resp2}"
    );
    assert!(resp2.contains("NOT READY"));

    // Reactor must NOT exit while inflight_deferred == 1.
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(exited.load(Ordering::Acquire), 0);

    // Complete the deferred op -> reactor drains and exits promptly.
    inflight.store(0, Ordering::Release);
    broker.wake_reactors();
    handle.join().unwrap();
    assert_eq!(exited.load(Ordering::Acquire), 1);
}

#[test]
fn persistence_async_and_sync_flush_wal_and_snapshot_recover_all_keys() {
    for mode in ["async", "sync"] {
        let dir = std::env::temp_dir().join(format!(
            "bonsai-shutdown-persist-{mode}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cport = free_port();
        let mport = free_port();
        let tpc = free_port();

        let mut child = ChildGuard(Some(
            Command::new(BONSAI_BIN)
                .args([
                    "--client-port",
                    &cport.to_string(),
                    "--member-port",
                    &mport.to_string(),
                    "--tpc-base-port",
                    &tpc.to_string(),
                    "--cores",
                    "1",
                    "--persistence",
                    mode,
                    "--persistence-dir",
                    dir.to_str().unwrap(),
                    "--persistence-flush-ms",
                    "60000",
                    "--persistence-snapshot-mb",
                    "1024",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        ));
        wait_ready(cport);

        {
            let mut conn = connect_and_auth(cport);
            for i in 0..50 {
                map_put(
                    &mut conn,
                    i + 1,
                    "durable",
                    &str_data(&format!("pk-{i}")),
                    &str_data(&format!("pv-{i}")),
                );
            }
        }

        let (code, _) = child.signal_and_wait(libc::SIGTERM);
        assert_eq!(code, 0, "persistence {mode} SIGTERM must exit 0");

        let snaps: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("snapshot."))
            .collect();
        assert!(
            !snaps.is_empty(),
            "mode {mode}: expected final snapshot on shutdown"
        );

        // Fresh restart must recover 100% of keys.
        let cport2 = free_port();
        let mport2 = free_port();
        let tpc2 = free_port();
        let mut restarted = ChildGuard(Some(
            Command::new(BONSAI_BIN)
                .args([
                    "--client-port",
                    &cport2.to_string(),
                    "--member-port",
                    &mport2.to_string(),
                    "--tpc-base-port",
                    &tpc2.to_string(),
                    "--cores",
                    "1",
                    "--persistence",
                    mode,
                    "--persistence-dir",
                    dir.to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        ));
        wait_ready(cport2);

        let mut conn2 = connect_and_auth(cport2);
        for i in 0..50 {
            assert_eq!(
                map_get(&mut conn2, i + 1, "durable", &str_data(&format!("pk-{i}"))),
                Some(str_data(&format!("pv-{i}"))),
                "mode {mode}: key pk-{i} missing after restart"
            );
        }

        assert_eq!(restarted.signal_and_wait(libc::SIGTERM).0, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn wan_flushes_and_ships_pending_records_before_exit() {
    let dir = std::env::temp_dir().join(format!("bonsai-shutdown-wan-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let wan_src_dir = dir.join("src-wan");
    let wan_dst_dir = dir.join("dst-wan");

    let c_dst = free_port();
    let m_dst = free_port();
    let t_dst = free_port();
    let w_dst = free_port();

    let c_src = free_port();
    let m_src = free_port();
    let t_src = free_port();
    let w_src = free_port();

    // Target cluster (must have wan_targets non-empty so inbound WAN listener starts).
    let mut dst = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--client-port",
                &c_dst.to_string(),
                "--member-port",
                &m_dst.to_string(),
                "--tpc-base-port",
                &t_dst.to_string(),
                "--cores",
                "1",
                "--wan-port",
                &w_dst.to_string(),
                "--wan-targets",
                &format!("127.0.0.1:{w_src}"),
                "--wan-dir",
                wan_dst_dir.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    wait_ready(c_dst);

    let mut src = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--client-port",
                &c_src.to_string(),
                "--member-port",
                &m_src.to_string(),
                "--tpc-base-port",
                &t_src.to_string(),
                "--cores",
                "1",
                "--wan-port",
                &w_src.to_string(),
                "--wan-targets",
                &format!("127.0.0.1:{w_dst}"),
                "--wan-dir",
                wan_src_dir.to_str().unwrap(),
                "--wan-poll-ms",
                "500",
                "--shutdown-wan-timeout-ms",
                "4000",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    wait_ready(c_src);

    {
        let mut conn = connect_and_auth(c_src);
        for i in 0..20 {
            map_put(
                &mut conn,
                i + 1,
                "wan-map",
                &str_data(&format!("wk-{i}")),
                &str_data(&format!("wv-{i}")),
            );
        }
    }

    // Immediately trigger SIGTERM before the 60s poll interval fires.
    let (code, elapsed) = src.signal_and_wait(libc::SIGTERM);
    assert_eq!(code, 0);
    assert!(
        elapsed < Duration::from_secs(4),
        "WAN shutdown took {elapsed:?}"
    );

    let mut dst_conn = connect_and_auth(c_dst);
    for i in 0..20 {
        assert_eq!(
            map_get(
                &mut dst_conn,
                i + 1,
                "wan-map",
                &str_data(&format!("wk-{i}"))
            ),
            Some(str_data(&format!("wv-{i}"))),
            "WAN target missing wk-{i} after source graceful shutdown"
        );
    }

    assert_eq!(dst.signal_and_wait(libc::SIGTERM).0, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn three_node_cluster_clean_leave_updates_cluster_size_under_1_5s_including_master() {
    let c0 = free_port();
    let c1 = free_port();
    let c2 = free_port();
    let m0 = free_port();
    let m1 = free_port();
    let m2 = free_port();
    let peers = format!("127.0.0.1:{c0}@{m0},127.0.0.1:{c1}@{m1},127.0.0.1:{c2}@{m2}");

    let spawn_node = |cport: u16, mport: u16| {
        ChildGuard(Some(
            Command::new(BONSAI_BIN)
                .args([
                    "--bind-host",
                    "127.0.0.1",
                    "--client-port",
                    &cport.to_string(),
                    "--member-port",
                    &mport.to_string(),
                    "--peers",
                    &peers,
                    "--backups",
                    "1",
                    "--quorum",
                    "2",
                    "--hb-interval-ms",
                    "500",
                    "--hb-timeout-ms",
                    "10000",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        ))
    };

    let mut n0 = spawn_node(c0, m0);
    let mut n1 = spawn_node(c1, m1);
    let mut n2 = spawn_node(c2, m2);

    wait_cluster_size(c0, 3, Duration::from_secs(10));
    wait_cluster_size(c1, 3, Duration::from_secs(10));
    wait_cluster_size(c2, 3, Duration::from_secs(10));

    // Write a key owned by master (node 0, partition % 3 == 0) so node 1 holds backup.
    let key0 = (0..5000)
        .map(|i| str_data(&format!("leave-k-{i}")))
        .find(|k| serialization::partition_id(k, server::handlers::PARTITION_COUNT) % 3 == 0)
        .unwrap();
    let val0 = str_data("survived-master-leave");
    {
        let mut conn0 = connect_and_auth(c0);
        map_put(&mut conn0, 1, "leave-map", &key0, &val0);
    }

    // Send SIGTERM to master node 0; peers have 10s hb_timeout_ms so < 1.5s proves Msg::Leave!
    let t0 = Instant::now();
    let (code0, _) = n0.signal_and_wait(libc::SIGTERM);
    assert_eq!(code0, 0);

    wait_cluster_size(c1, 2, Duration::from_millis(1500));
    wait_cluster_size(c2, 2, Duration::from_millis(1500));
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(1500),
        "cluster-size 3 -> 2 took {elapsed:?} (expected < 1.5s via Msg::Leave)"
    );

    // Key previously owned by node 0 must be served by successor owner node 1.
    let mut conn1 = connect_and_auth(c1);
    assert_eq!(map_get(&mut conn1, 2, "leave-map", &key0), Some(val0));

    assert_eq!(n1.signal_and_wait(libc::SIGTERM).0, 0);
    assert_eq!(n2.signal_and_wait(libc::SIGTERM).0, 0);
}
