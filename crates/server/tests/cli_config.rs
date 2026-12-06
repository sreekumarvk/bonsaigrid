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
        assert!(stdout.contains("--max-memory"));
        assert!(stdout.contains("--eviction-policy"));
        assert!(stdout.contains("--log-format"));
        assert!(stdout.contains("--log-level"));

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

#[test]
fn memory_and_eviction_and_logging_cli_env_toml_precedence_and_parsing() {
    use server::config::{CliAction, GlobalEvictionPolicy, LogFormat, LogLevel};
    use std::collections::HashMap;

    let parse_with = |args: &[&str], envs: &[(&str, &str)]| {
        let map: HashMap<String, String> = envs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        let mut argv = vec!["bonsaigrid"];
        argv.extend_from_slice(args);
        match ServerConfig::parse_cli_from(argv, |k| map.get(k).cloned()).unwrap() {
            CliAction::Run(cfg) => cfg,
            other => panic!("expected Run, got {other:?}"),
        }
    };

    // Units: 512M, 4G, 1024MiB, integer bytes in TOML
    assert_eq!(
        parse_with(&["--max-memory", "512M"], &[]).server.max_memory,
        Some(512 * 1024 * 1024)
    );
    assert_eq!(
        parse_with(&["--max-memory", "4G"], &[]).server.max_memory,
        Some(4 * 1024 * 1024 * 1024)
    );
    assert_eq!(
        parse_with(&["--max-memory", "1024MiB"], &[])
            .server
            .max_memory,
        Some(1024 * 1024 * 1024)
    );
    assert_eq!(
        parse_with(&[], &[("BONSAI_MAX_MEMORY", "65536")])
            .server
            .max_memory,
        Some(65_536)
    );
    let toml_int = ServerConfig::from_toml_str("[server]\nmax_memory = 1048576\n").unwrap();
    assert_eq!(toml_int.server.max_memory, Some(1_048_576));
    assert_eq!(
        toml_int.effective_eviction_policy(),
        GlobalEvictionPolicy::Lru,
        "default policy must be lru when max_memory is set without eviction_policy"
    );

    // Default when neither max_memory nor eviction_policy is set
    let default_cfg = parse_with(&[], &[]);
    assert_eq!(default_cfg.server.max_memory, None);
    assert_eq!(
        default_cfg.effective_eviction_policy(),
        GlobalEvictionPolicy::None
    );

    // Eviction policy variants across CLI / env / TOML
    for (raw, expected) in [
        ("lru", GlobalEvictionPolicy::Lru),
        ("LFU", GlobalEvictionPolicy::Lfu),
        ("reject", GlobalEvictionPolicy::Reject),
        ("none", GlobalEvictionPolicy::None),
    ] {
        assert_eq!(
            parse_with(&["--eviction-policy", raw], &[]).effective_eviction_policy(),
            expected
        );
        assert_eq!(
            parse_with(&[], &[("BONSAI_EVICTION_POLICY", raw)]).effective_eviction_policy(),
            expected
        );
        let t = ServerConfig::from_toml_str(&format!("[server]\neviction_policy = \"{raw}\"\n"))
            .unwrap();
        assert_eq!(t.effective_eviction_policy(), expected);
    }

    // Log format & level variants across CLI / env / TOML
    for (raw, expected) in [("text", LogFormat::Text), ("JSON", LogFormat::Json)] {
        assert_eq!(
            parse_with(&["--log-format", raw], &[]).server.log_format,
            expected
        );
        assert_eq!(
            parse_with(&[], &[("BONSAI_LOG_FORMAT", raw)])
                .server
                .log_format,
            expected
        );
        let t =
            ServerConfig::from_toml_str(&format!("[server]\nlog_format = \"{raw}\"\n")).unwrap();
        assert_eq!(t.server.log_format, expected);
    }
    for (raw, expected) in [
        ("error", LogLevel::Error),
        ("warn", LogLevel::Warn),
        ("info", LogLevel::Info),
        ("debug", LogLevel::Debug),
        ("TRACE", LogLevel::Trace),
    ] {
        assert_eq!(
            parse_with(&["--log-level", raw], &[]).server.log_level,
            expected
        );
        assert_eq!(
            parse_with(&[], &[("BONSAI_LOG_LEVEL", raw)])
                .server
                .log_level,
            expected
        );
        let t = ServerConfig::from_toml_str(&format!("[server]\nlog_level = \"{raw}\"\n")).unwrap();
        assert_eq!(t.server.log_level, expected);
    }

    // Precedence: CLI > env > TOML
    let dir = std::env::temp_dir().join(format!("bonsai-mem-prec-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let toml_path = dir.join("cfg.toml");
    std::fs::write(
        &toml_path,
        "[server]\nmax_memory = \"128M\"\neviction_policy = \"none\"\nlog_format = \"text\"\nlog_level = \"warn\"\n",
    )
    .unwrap();
    let from_env = parse_with(
        &["--config", toml_path.to_str().unwrap()],
        &[
            ("BONSAI_MAX_MEMORY", "256M"),
            ("BONSAI_EVICTION_POLICY", "lfu"),
            ("BONSAI_LOG_FORMAT", "json"),
            ("BONSAI_LOG_LEVEL", "debug"),
        ],
    );
    assert_eq!(from_env.server.max_memory, Some(256 * 1024 * 1024));
    assert_eq!(
        from_env.effective_eviction_policy(),
        GlobalEvictionPolicy::Lfu
    );
    assert_eq!(from_env.server.log_format, LogFormat::Json);
    assert_eq!(from_env.server.log_level, LogLevel::Debug);

    let from_cli = parse_with(
        &[
            "--config",
            toml_path.to_str().unwrap(),
            "--max-memory",
            "512MiB",
            "--eviction-policy",
            "reject",
            "--log-format",
            "text",
            "--log-level",
            "trace",
        ],
        &[
            ("BONSAI_MAX_MEMORY", "256M"),
            ("BONSAI_EVICTION_POLICY", "lfu"),
            ("BONSAI_LOG_FORMAT", "json"),
            ("BONSAI_LOG_LEVEL", "debug"),
        ],
    );
    assert_eq!(from_cli.server.max_memory, Some(512 * 1024 * 1024));
    assert_eq!(
        from_cli.effective_eviction_policy(),
        GlobalEvictionPolicy::Reject
    );
    assert_eq!(from_cli.server.log_format, LogFormat::Text);
    assert_eq!(from_cli.server.log_level, LogLevel::Trace);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn invalid_memory_eviction_and_logging_values_exit_2_before_binding() {
    let dir = std::env::temp_dir().join(format!("bonsai-fail-new-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied_port = occupied.local_addr().unwrap().port();

    let zero_mem_toml = dir.join("zero_mem.toml");
    std::fs::write(&zero_mem_toml, "[server]\nmax_memory = 0\n").unwrap();
    let bad_evict_toml = dir.join("bad_evict.toml");
    std::fs::write(&bad_evict_toml, "[server]\neviction_policy = \"fifo\"\n").unwrap();
    let bad_log_fmt_toml = dir.join("bad_log_fmt.toml");
    std::fs::write(&bad_log_fmt_toml, "[server]\nlog_format = \"xml\"\n").unwrap();
    let bad_log_lvl_toml = dir.join("bad_log_lvl.toml");
    std::fs::write(&bad_log_lvl_toml, "[server]\nlog_level = \"verbose\"\n").unwrap();

    type EnvFailCase<'a> = (Vec<String>, Vec<(&'a str, &'a str)>);
    let cases: Vec<EnvFailCase<'_>> = vec![
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--max-memory".into(),
                "0".into(),
            ],
            vec![],
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--max-memory".into(),
                "0M".into(),
            ],
            vec![],
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--max-memory".into(),
                "128Z".into(),
            ],
            vec![],
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--max-memory".into(),
                "-5M".into(),
            ],
            vec![],
        ),
        (
            vec!["--client-port".into(), occupied_port.to_string()],
            vec![("BONSAI_MAX_MEMORY", "not-a-size")],
        ),
        (
            vec!["--config".into(), zero_mem_toml.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--eviction-policy".into(),
                "random-bogus".into(),
            ],
            vec![],
        ),
        (
            vec!["--client-port".into(), occupied_port.to_string()],
            vec![("BONSAI_EVICTION_POLICY", "fifo")],
        ),
        (
            vec!["--config".into(), bad_evict_toml.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--log-format".into(),
                "yaml".into(),
            ],
            vec![],
        ),
        (
            vec!["--client-port".into(), occupied_port.to_string()],
            vec![("BONSAI_LOG_FORMAT", "pretty")],
        ),
        (
            vec!["--config".into(), bad_log_fmt_toml.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--log-level".into(),
                "loud".into(),
            ],
            vec![],
        ),
        (
            vec!["--client-port".into(), occupied_port.to_string()],
            vec![("BONSAI_LOG_LEVEL", "fatal")],
        ),
        (
            vec!["--config".into(), bad_log_lvl_toml.to_str().unwrap().into()],
            vec![],
        ),
    ];

    for (args, envs) in cases {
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
        assert!(
            !out.stderr.is_empty(),
            "expected error diagnostic on stderr for args={args:?}"
        );
    }

    drop(occupied);
    let _ = std::fs::remove_dir_all(&dir);
}

fn is_valid_utc_rfc3339_millis(ts: &str) -> bool {
    // Expected: YYYY-MM-DDTHH:MM:SS(.sss)?Z
    let b = ts.as_bytes();
    if b.len() < 20 || !ts.ends_with('Z') {
        return false;
    }
    b[4] == b'-'
        && b[7] == b'-'
        && b[10] == b'T'
        && b[13] == b':'
        && b[16] == b':'
        && b[..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit)
        && b[11..13].iter().all(u8::is_ascii_digit)
        && b[14..16].iter().all(u8::is_ascii_digit)
        && b[17..19].iter().all(u8::is_ascii_digit)
}

fn parse_json_object_fields(line: &str) -> Result<Vec<(String, String)>, String> {
    let bytes = line.as_bytes();
    let mut pos = 0usize;
    let skip_ws = |p: &mut usize| {
        while *p < bytes.len() && bytes[*p].is_ascii_whitespace() {
            *p += 1;
        }
    };
    let parse_str = |p: &mut usize| -> Result<String, String> {
        if bytes.get(*p) != Some(&b'"') {
            return Err(format!("expected '\"' at {p}"));
        }
        *p += 1;
        let mut s = String::new();
        while *p < bytes.len() {
            let b = bytes[*p];
            if b == b'"' {
                *p += 1;
                return Ok(s);
            }
            if b == b'\\' {
                *p += 1;
                let esc = *bytes.get(*p).ok_or("dangling escape")?;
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
                            std::str::from_utf8(bytes.get(*p..*p + 4).ok_or("short \\uXXXX")?)
                                .map_err(|_| "bad utf8 in \\uXXXX")?;
                        let code =
                            u32::from_str_radix(hex, 16).map_err(|_| "bad hex in \\uXXXX")?;
                        *p += 4;
                        if let Some(c) = char::from_u32(code) {
                            s.push(c);
                        }
                    }
                    other => return Err(format!("invalid escape \\{}", other as char)),
                }
            } else if b < 0x20 {
                return Err("unescaped control char".into());
            } else {
                let tail = std::str::from_utf8(&bytes[*p..]).map_err(|_| "invalid utf8")?;
                let ch = tail.chars().next().ok_or("eof")?;
                s.push(ch);
                *p += ch.len_utf8();
            }
        }
        Err("unterminated string".into())
    };
    let parse_val = |p: &mut usize| -> Result<String, String> {
        skip_ws(p);
        match bytes.get(*p) {
            Some(b'"') => parse_str(p),
            Some(b't') if bytes.get(*p..*p + 4) == Some(b"true") => {
                *p += 4;
                Ok("true".into())
            }
            Some(b'f') if bytes.get(*p..*p + 5) == Some(b"false") => {
                *p += 5;
                Ok("false".into())
            }
            Some(b'n') if bytes.get(*p..*p + 4) == Some(b"null") => {
                *p += 4;
                Ok("null".into())
            }
            Some(b'-' | b'0'..=b'9') => {
                let start = *p;
                while *p < bytes.len()
                    && matches!(bytes[*p], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                {
                    *p += 1;
                }
                Ok(String::from_utf8_lossy(&bytes[start..*p]).into_owned())
            }
            other => Err(format!("unexpected token {other:?} at {p}")),
        }
    };

    skip_ws(&mut pos);
    if bytes.get(pos) != Some(&b'{') {
        return Err("expected '{'".into());
    }
    pos += 1;
    let mut out = Vec::new();
    skip_ws(&mut pos);
    if bytes.get(pos) == Some(&b'}') {
        pos += 1;
        skip_ws(&mut pos);
        if pos != bytes.len() {
            return Err("trailing bytes".into());
        }
        return Ok(out);
    }
    loop {
        skip_ws(&mut pos);
        let k = parse_str(&mut pos)?;
        skip_ws(&mut pos);
        if bytes.get(pos) != Some(&b':') {
            return Err("expected ':'".into());
        }
        pos += 1;
        let v = parse_val(&mut pos)?;
        out.push((k, v));
        skip_ws(&mut pos);
        match bytes.get(pos) {
            Some(b',') => pos += 1,
            Some(b'}') => {
                pos += 1;
                skip_ws(&mut pos);
                if pos != bytes.len() {
                    return Err("trailing bytes".into());
                }
                return Ok(out);
            }
            _ => return Err("expected ',' or '}'".into()),
        }
    }
}

#[test]
fn subprocess_logs_emit_valid_rfc3339_text_and_single_line_json() {
    // 1. JSON format with debug level
    let cport = free_port();
    let mport = free_port();
    let tpc = free_port();
    let child = Command::new(BONSAI_BIN)
        .args([
            "--client-port",
            &cport.to_string(),
            "--member-port",
            &mport.to_string(),
            "--tpc-base-port",
            &tpc.to_string(),
            "--cores",
            "1",
            "--max-memory",
            "32M",
            "--log-format",
            "json",
            "--log-level",
            "debug",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(Some(child));
    wait_ready(cport);
    // Shut down via SIGTERM and inspect captured stderr.
    let c = guard.0.take().unwrap();
    unsafe { libc::kill(c.id() as libc::pid_t, libc::SIGTERM) };
    let out = c.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    let stderr = String::from_utf8_lossy(&out.stderr);
    let lines: Vec<&str> = stderr.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(
        !lines.is_empty(),
        "expected structured JSON log lines on stderr"
    );
    let mut saw_listening = false;
    for line in &lines {
        let fields = parse_json_object_fields(line)
            .unwrap_or_else(|e| panic!("invalid JSON log line {line:?}: {e}"));
        let ts = fields
            .iter()
            .find(|(k, _)| k == "ts")
            .map(|(_, v)| v.as_str())
            .expect("JSON log missing ts");
        assert!(
            is_valid_utc_rfc3339_millis(ts),
            "invalid RFC3339 timestamp {ts:?} in {line:?}"
        );
        let level = fields
            .iter()
            .find(|(k, _)| k == "level")
            .map(|(_, v)| v.as_str())
            .expect("JSON log missing level");
        assert!(matches!(
            level,
            "ERROR" | "WARN" | "INFO" | "DEBUG" | "TRACE"
        ));
        assert!(fields.iter().any(|(k, _)| k == "target"));
        if let Some((_, msg)) = fields.iter().find(|(k, _)| k == "msg") {
            if msg.contains("listening") {
                saw_listening = true;
            }
        }
    }
    assert!(
        saw_listening,
        "expected listening message in JSON logs: {stderr}"
    );

    // 2. Text format with info level
    let cport2 = free_port();
    let mport2 = free_port();
    let tpc2 = free_port();
    let child2 = Command::new(BONSAI_BIN)
        .args([
            "--client-port",
            &cport2.to_string(),
            "--member-port",
            &mport2.to_string(),
            "--tpc-base-port",
            &tpc2.to_string(),
            "--cores",
            "1",
            "--log-format",
            "text",
            "--log-level",
            "info",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard2 = ChildGuard(Some(child2));
    wait_ready(cport2);
    let c2 = guard2.0.take().unwrap();
    unsafe { libc::kill(c2.id() as libc::pid_t, libc::SIGTERM) };
    let out2 = c2.wait_with_output().unwrap();
    assert_eq!(out2.status.code(), Some(0));
    let stderr2 = String::from_utf8_lossy(&out2.stderr);
    let lines2: Vec<&str> = stderr2.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(!lines2.is_empty(), "expected text log lines on stderr");
    for line in &lines2 {
        let mut parts = line.split_whitespace();
        let ts = parts.next().expect("missing ts");
        let lvl = parts.next().expect("missing level");
        let target = parts.next().expect("missing target");
        assert!(
            is_valid_utc_rfc3339_millis(ts),
            "invalid RFC3339 timestamp {ts:?} in text log {line:?}"
        );
        assert!(matches!(lvl, "ERROR" | "WARN" | "INFO"));
        assert!(
            target.starts_with('[') && target.ends_with(']'),
            "expected [target] bracket in text log {line:?}"
        );
    }
}

#[test]
fn map_store_and_wan_options_toml_env_cli_precedence_and_validation() {
    use server::config::CliAction;
    use server::map_store::{InitialLoadMode, MapStoreKind, WriteMode};
    use std::collections::HashMap;
    use store::WanMergePolicy;

    let parse_with = |args: &[&str], envs: &[(&str, &str)]| {
        let map: HashMap<String, String> = envs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        let mut argv = vec!["bonsaigrid"];
        argv.extend_from_slice(args);
        match ServerConfig::parse_cli_from(argv, |k| map.get(k).cloned()).unwrap() {
            CliAction::Run(cfg) => cfg,
            other => panic!("expected Run, got {other:?}"),
        }
    };

    let dir = std::env::temp_dir().join(format!("bonsai-ms-wan-cfg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let toml_path = dir.join("cfg.toml");
    std::fs::write(
        &toml_path,
        r#"
[wan]
enabled = true
merge_policy = "higher_hits"
initial_sync = true
compression = false
delta_encoding = false

[map_stores.orders]
kind = "filesystem"
path = "/tmp/toml-orders.jsonl"
write_delay_ms = 250
write_batch_size = 32
write_coalescing = false
load_on_miss = true
initial_load_mode = "lazy"

[map_stores.app/users-v1.0]
kind = "postgres"
conn_str = "host=127.0.0.1 dbname=bonsai"
table = "app_users"
write_mode = "write-behind"
"#,
    )
    .unwrap();

    // 1. TOML parsing + inferred write_mode / write_delay_ms
    let toml_cfg = ServerConfig::from_toml_file(&toml_path).unwrap();
    assert!(toml_cfg.wan.enabled);
    assert_eq!(toml_cfg.wan.merge_policy, WanMergePolicy::HigherHits);
    assert!(toml_cfg.wan.initial_sync);
    assert!(!toml_cfg.wan.compression);
    assert!(!toml_cfg.wan.delta_encoding);
    assert!(toml_cfg.build_wan_config().unwrap().is_some());

    assert_eq!(toml_cfg.map_stores.len(), 2);
    let ms_orders = toml_cfg
        .map_stores
        .iter()
        .find(|m| m.map_name == "orders")
        .unwrap();
    assert_eq!(ms_orders.kind, MapStoreKind::Filesystem);
    assert_eq!(ms_orders.write_mode, WriteMode::WriteBehind);
    assert_eq!(ms_orders.write_delay_ms, 250);
    assert_eq!(ms_orders.write_batch_size, 32);
    assert!(!ms_orders.write_coalescing);
    assert_eq!(ms_orders.initial_load_mode, InitialLoadMode::Lazy);

    let ms_users = toml_cfg
        .map_stores
        .iter()
        .find(|m| m.map_name == "app/users-v1.0")
        .unwrap();
    assert_eq!(ms_users.kind, MapStoreKind::Postgres);
    assert_eq!(ms_users.write_mode, WriteMode::WriteBehind);
    assert_eq!(ms_users.write_delay_ms, 1000); // default when write_delay_ms omitted

    // 2. Env overrides TOML, CLI overrides Env
    let env_cfg = parse_with(
        &["--config", toml_path.to_str().unwrap()],
        &[
            ("BONSAI_WAN_ENABLED", "false"),
            ("BONSAI_WAN_MERGE_POLICY", "put_if_absent"),
            ("BONSAI_WAN_INITIAL_SYNC", "0"),
            ("BONSAI_WAN_COMPRESSION", "true"),
            ("BONSAI_WAN_DELTA", "1"),
            (
                "BONSAI_MAP_STORES",
                "orders:filesystem:/tmp/env-orders.jsonl,write_mode=write-through;sessions:fs:/tmp/env-sess.jsonl,write_delay_ms=150",
            ),
        ],
    );
    assert!(!env_cfg.wan.enabled);
    assert_eq!(env_cfg.wan.merge_policy, WanMergePolicy::PutIfAbsent);
    assert!(!env_cfg.wan.initial_sync);
    assert!(env_cfg.wan.compression);
    assert!(env_cfg.wan.delta_encoding);
    assert_eq!(env_cfg.map_stores.len(), 3);
    let env_orders = env_cfg
        .map_stores
        .iter()
        .find(|m| m.map_name == "orders")
        .unwrap();
    assert_eq!(
        env_orders.path,
        Some(PathBuf::from("/tmp/env-orders.jsonl"))
    );
    assert_eq!(env_orders.write_mode, WriteMode::WriteThrough);

    let cli_cfg = parse_with(
        &[
            "--config",
            toml_path.to_str().unwrap(),
            "--wan-enabled",
            "--wan-merge-policy",
            "discard",
            "--wan-initial-sync",
            "true",
            "--wan-compression",
            "false",
            "--wan-delta",
            "false",
            "--map-store",
            "orders:jsonl:/tmp/cli-orders.jsonl,write_mode=write-behind,write_delay_ms=75",
            "--map-store",
            "extra:fs:/tmp/cli-extra.jsonl",
        ],
        &[
            ("BONSAI_WAN_ENABLED", "false"),
            ("BONSAI_WAN_MERGE_POLICY", "put_if_absent"),
            (
                "BONSAI_MAP_STORES",
                "orders:filesystem:/tmp/env-orders.jsonl",
            ),
        ],
    );
    assert!(cli_cfg.wan.enabled);
    assert_eq!(cli_cfg.wan.merge_policy, WanMergePolicy::Discard);
    assert!(cli_cfg.wan.initial_sync);
    assert!(!cli_cfg.wan.compression);
    assert!(!cli_cfg.wan.delta_encoding);
    assert_eq!(cli_cfg.map_stores.len(), 3);
    let cli_orders = cli_cfg
        .map_stores
        .iter()
        .find(|m| m.map_name == "orders")
        .unwrap();
    assert_eq!(
        cli_orders.path,
        Some(PathBuf::from("/tmp/cli-orders.jsonl"))
    );
    assert_eq!(cli_orders.write_delay_ms, 75);

    // 3. Invalid TOML/Env/CLI fail fast with exit code 2 before binding ports
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied_port = occupied.local_addr().unwrap().port();

    let bad_empty_name = dir.join("bad_empty_name.toml");
    std::fs::write(&bad_empty_name, "[map_stores.]\nkind = \"filesystem\"\n").unwrap();
    let bad_dup_sec = dir.join("bad_dup_sec.toml");
    std::fs::write(
        &bad_dup_sec,
        "[map_stores.a]\nkind = \"filesystem\"\npath = \"/tmp/a\"\n[map_stores.a]\nkind = \"filesystem\"\npath = \"/tmp/b\"\n",
    )
    .unwrap();
    let bad_unknown_key = dir.join("bad_unknown_key.toml");
    std::fs::write(
        &bad_unknown_key,
        "[map_stores.a]\nkind = \"filesystem\"\npath = \"/tmp/a\"\nbogus = 1\n",
    )
    .unwrap();
    let bad_missing_path = dir.join("bad_missing_path.toml");
    std::fs::write(&bad_missing_path, "[map_stores.a]\nkind = \"filesystem\"\n").unwrap();
    let bad_missing_conn = dir.join("bad_missing_conn.toml");
    std::fs::write(&bad_missing_conn, "[map_stores.a]\nkind = \"postgres\"\n").unwrap();
    let bad_contradict = dir.join("bad_contradict.toml");
    std::fs::write(
        &bad_contradict,
        "[map_stores.a]\nkind = \"filesystem\"\npath = \"/tmp/a\"\nwrite_mode = \"write-through\"\nwrite_delay_ms = 50\n",
    )
    .unwrap();

    for (args, envs) in [
        (
            vec!["--config".into(), bad_empty_name.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec!["--config".into(), bad_dup_sec.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec!["--config".into(), bad_unknown_key.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec!["--config".into(), bad_missing_path.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec!["--config".into(), bad_missing_conn.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec!["--config".into(), bad_contradict.to_str().unwrap().into()],
            vec![],
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--map-store".into(),
                "orders:filesystem:/tmp/a.jsonl,write_mode=write-behind,write_delay_ms=0".into(),
            ],
            vec![],
        ),
        (
            vec![
                "--client-port".into(),
                occupied_port.to_string(),
                "--wan-merge-policy".into(),
                "bogus_policy".into(),
            ],
            vec![],
        ),
        (
            vec!["--client-port".into(), occupied_port.to_string()],
            vec![("BONSAI_MAP_STORES", "broken_spec")],
        ),
        (
            vec!["--client-port".into(), occupied_port.to_string()],
            vec![("BONSAI_WAN_COMPRESSION", "maybe")],
        ),
    ] {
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
    }

    drop(occupied);
    let _ = std::fs::remove_dir_all(&dir);
}
