use protocol::fixed::{read_i32_le, write_i32_le};
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{msg_type, set_correlation_id};
use protocol::primitives::{null_frame, string_frame};
use server::config::ServerConfig;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const BONSAI_BIN: &str = env!("CARGO_BIN_EXE_bonsaigrid");
const SERVER_BIN: &str = env!("CARGO_BIN_EXE_server");

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn kill_sigterm(&mut self) -> i32 {
        if let Some(ref mut c) = self.0 {
            unsafe { libc::kill(c.id() as libc::pid_t, libc::SIGTERM) };
            let status = c.wait().unwrap();
            self.0 = None;
            return status.code().unwrap_or(-1);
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
    panic!("server on port {port} did not become ready in time");
}

fn auth_status(port: u16, cluster_name: &str) -> u8 {
    let mut s = TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    s.write_all(b"CP2").unwrap();
    let mut c = vec![0u8; 40];
    write_i32_le(&mut c, 0, 256);
    c[33] = 1;
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(cluster_name),
        null_frame(),
        null_frame(),
        string_frame("rust-test"),
    ];
    set_correlation_id(&mut frames, 1);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();

    let mut buf = vec![0u8; 8192];
    let n = s.read(&mut buf).unwrap();
    let (resp, _) = read_message(&buf[..n]).unwrap();
    assert_eq!(msg_type(&resp), 257);
    assert_eq!(read_i32_le(&resp[0].content, 0), 257);
    resp[0].content[13]
}

#[test]
fn bonsaigrid_and_server_help_and_version() {
    for bin in [BONSAI_BIN, SERVER_BIN] {
        let help = Command::new(bin).arg("--help").output().unwrap();
        assert!(help.status.success(), "{bin} --help failed");
        let stdout = String::from_utf8_lossy(&help.stdout);
        assert!(stdout.contains("Usage:"), "missing usage in {stdout}");
        assert!(stdout.contains("--config"));
        assert!(stdout.contains("--peers"));
        assert!(stdout.contains("--discover-dns"));

        let ver = Command::new(bin).arg("--version").output().unwrap();
        assert!(ver.status.success(), "{bin} --version failed");
        let vout = String::from_utf8_lossy(&ver.stdout);
        assert!(
            vout.starts_with("bonsaigrid "),
            "expected bonsaigrid version, got {vout:?}"
        );
    }
}

#[test]
fn example_toml_is_valid_and_boots_with_cli_overrides() {
    let example = repo_root().join("bonsaigrid.example.toml");
    let parsed =
        ServerConfig::from_toml_file(&example).expect("bonsaigrid.example.toml must validate");
    assert_eq!(parsed.cluster.name, "dev");

    let cport = free_port();
    let mport = free_port();
    let tpc = free_port();
    let child = Command::new(BONSAI_BIN)
        .args([
            "--config",
            example.to_str().unwrap(),
            "--client-port",
            &cport.to_string(),
            "--member-port",
            &mport.to_string(),
            "--tpc-base-port",
            &tpc.to_string(),
            "--cores",
            "1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(Some(child));
    wait_ready(cport);
    assert_eq!(auth_status(cport, "dev"), 0);
    assert_eq!(guard.kill_sigterm(), 0);
}

#[test]
fn precedence_cli_over_env_over_toml_over_defaults_live() {
    let dir = std::env::temp_dir().join(format!("bonsai-cli-cfg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let toml_path = dir.join("bonsaigrid.toml");

    let toml_port = free_port();
    let env_port = free_port();
    let cli_port = free_port();
    let mport = free_port();
    let tpc = free_port();

    std::fs::write(
        &toml_path,
        format!(
            "[server]\nclient_port = {toml_port}\ncores = 2\n[cluster]\nname = \"toml-cluster\"\n"
        ),
    )
    .unwrap();

    let child = Command::new(SERVER_BIN)
        .args([
            "--config",
            toml_path.to_str().unwrap(),
            "--client-port",
            &cli_port.to_string(),
            "--member-port",
            &mport.to_string(),
            "--tpc-base-port",
            &tpc.to_string(),
            "--cluster-name",
            "cli-cluster",
            "--cores",
            "1",
        ])
        .env("BONSAI_CLIENT_PORT", env_port.to_string())
        .env("BONSAI_CLUSTER", "env-cluster")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(Some(child));

    wait_ready(cli_port);
    assert_eq!(auth_status(cli_port, "cli-cluster"), 0);
    assert_eq!(auth_status(cli_port, "env-cluster"), 3);
    assert_eq!(auth_status(cli_port, "toml-cluster"), 3);
    assert!(TcpStream::connect(format!("127.0.0.1:{env_port}")).is_err());
    assert!(TcpStream::connect(format!("127.0.0.1:{toml_port}")).is_err());

    assert_eq!(guard.kill_sigterm(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fail_fast_exits_2_before_binding_ports() {
    let dir = std::env::temp_dir().join(format!("bonsai-fail-fast-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Hold a listener on `occupied_port` so if the binary tried to bind before
    // validation it would fail with AddrInUse rather than a config error.
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied_port = occupied.local_addr().unwrap().port();

    let bad_toml = dir.join("bad_key.toml");
    std::fs::write(&bad_toml, "[server]\ncorse = 4\n").unwrap();

    let bad_sec = dir.join("bad_sec.toml");
    std::fs::write(&bad_sec, "[clustre]\nname = \"x\"\n").unwrap();

    type FailCase<'a> = (Vec<String>, Vec<(&'a str, &'a str)>, &'a str);
    let cases: Vec<FailCase<'_>> = vec![
        (
            vec!["--config".into(), bad_toml.to_str().unwrap().into()],
            vec![],
            "unknown configuration key",
        ),
        (
            vec!["--config".into(), bad_sec.to_str().unwrap().into()],
            vec![],
            "unknown configuration section",
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--cores".into(),
                "999".into(),
            ],
            vec![],
            "server.cores",
        ),
        (
            vec!["--client-port".into(), "0".into()],
            vec![],
            "1..=65535",
        ),
        (vec!["--cores".into(), "0".into()], vec![], "server.cores"),
        (
            vec!["--persistence".into(), "async".into()],
            vec![],
            "persistence.dir",
        ),
        (vec!["--tls-mode".into(), "bogus".into()], vec![], "tls"),
        (
            vec!["--tls-mode".into(), "required".into()],
            vec![],
            "tls_cert",
        ),
        (
            vec![
                "--discover-dns".into(),
                "bonsai-headless".into(),
                "--peers".into(),
                "127.0.0.1:5701".into(),
            ],
            vec![],
            "mutually exclusive",
        ),
        (
            vec!["--user".into(), "alice".into()],
            vec![],
            "security.pass",
        ),
        (
            vec!["--definitely-unknown-flag".into()],
            vec![],
            "unexpected argument",
        ),
        (
            vec![],
            vec![("BONSAI_CLIENT_PORT", "70000")],
            "BONSAI_CLIENT_PORT",
        ),
    ];

    for (args, envs, expected_substr) in cases {
        let mut cmd = Command::new(BONSAI_BIN);
        cmd.args(&args);
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let out = cmd.output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit code 2 for args={args:?}, got {:?}, stderr={}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );
        let stderr = String::from_utf8_lossy(&out.stderr).to_lowercase();
        assert!(
            stderr.contains(&expected_substr.to_lowercase()),
            "expected stderr containing {expected_substr:?} for args={args:?}, got: {stderr}"
        );
    }

    drop(occupied);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn invalid_peer_hosts_fail_fast_with_exit_2() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied_port = occupied.local_addr().unwrap().port();

    for bad_peer in [
        "[not_an_ipv6]:5701",
        "[::1::2]:5701",
        "[bad!host]",
        "bad/host:5701",
    ] {
        let out = Command::new(BONSAI_BIN)
            .args([
                "--client-port",
                &occupied_port.to_string(),
                "--peers",
                bad_peer,
            ])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit code 2 for --peers {bad_peer:?}, got {:?}, stderr={}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !out.stderr.is_empty(),
            "expected diagnostic on stderr for --peers {bad_peer:?}"
        );
    }

    drop(occupied);
}
