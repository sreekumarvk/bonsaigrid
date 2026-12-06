use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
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

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn terminate(&mut self) -> i32 {
        if let Some(ref mut c) = self.0 {
            unsafe { libc::kill(c.id() as libc::pid_t, libc::SIGTERM) };
            let st = c.wait().unwrap();
            self.0 = None;
            return st.code().unwrap_or(-1);
        }
        -1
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
        format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").as_bytes(),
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

fn wait_cluster_size(port: u16, expected: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok((200, body)) = http_get(port, "/hazelcast/health/cluster-size") {
            if body.trim() == expected.to_string() {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    let last = http_get(port, "/hazelcast/health/cluster-size");
    panic!("node :{port} did not reach cluster-size {expected}: {last:?}");
}

fn spawn_peer(cport: u16, mport: u16, peers: &str) -> ChildGuard {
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
                peers,
                "--hb-interval-ms",
                "150",
                "--hb-timeout-ms",
                "500",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ))
}

#[test]
fn staggered_two_node_explicit_peers_default_quorum_converges_both_orders() {
    // Order A: node 0 starts first, node 1 starts after hb_timeout_ms expires.
    let c0 = free_port();
    let m0 = free_port();
    let c1 = free_port();
    let m1 = free_port();
    let peers_a = format!("127.0.0.1:{c0}@{m0},127.0.0.1:{c1}@{m1}");

    let mut n0 = spawn_peer(c0, m0, &peers_a);
    std::thread::sleep(Duration::from_millis(900));
    let mut n1 = spawn_peer(c1, m1, &peers_a);

    wait_cluster_size(c0, 2, Duration::from_secs(5));
    wait_cluster_size(c1, 2, Duration::from_secs(5));
    assert_eq!(n0.terminate(), 0);
    assert_eq!(n1.terminate(), 0);

    // Order B: node 1 starts first, node 0 starts after hb_timeout_ms expires.
    let c2 = free_port();
    let m2 = free_port();
    let c3 = free_port();
    let m3 = free_port();
    let peers_b = format!("127.0.0.1:{c2}@{m2},127.0.0.1:{c3}@{m3}");

    let mut m_first = spawn_peer(c3, m3, &peers_b);
    std::thread::sleep(Duration::from_millis(900));
    let mut m_second = spawn_peer(c2, m2, &peers_b);

    wait_cluster_size(c2, 2, Duration::from_secs(5));
    wait_cluster_size(c3, 2, Duration::from_secs(5));
    assert_eq!(m_second.terminate(), 0);
    assert_eq!(m_first.terminate(), 0);
}

#[test]
fn staggered_three_node_explicit_peers_default_quorum_converges_when_two_peers_delayed() {
    let c0 = free_port();
    let m0 = free_port();
    let c1 = free_port();
    let m1 = free_port();
    let c2 = free_port();
    let m2 = free_port();
    let peers = format!("127.0.0.1:{c0}@{m0},127.0.0.1:{c1}@{m1},127.0.0.1:{c2}@{m2}");

    let mut n0 = spawn_peer(c0, m0, &peers);
    std::thread::sleep(Duration::from_millis(900));
    let mut n1 = spawn_peer(c1, m1, &peers);
    let mut n2 = spawn_peer(c2, m2, &peers);

    wait_cluster_size(c0, 3, Duration::from_secs(5));
    wait_cluster_size(c1, 3, Duration::from_secs(5));
    wait_cluster_size(c2, 3, Duration::from_secs(5));

    assert_eq!(n0.terminate(), 0);
    assert_eq!(n1.terminate(), 0);
    assert_eq!(n2.terminate(), 0);
}
