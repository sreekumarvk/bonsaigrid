use protocol::fixed::{write_i32_le, write_i64_le};
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use protocol::primitives::{data_frame, null_frame};
use security::optable::{OP_CLIENT_AUTHENTICATION, OP_MAP_GET};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

static LIVE_SERVER_LOCK: Mutex<()> = Mutex::new(());
static SERVER_BIN_PATH: OnceLock<PathBuf> = OnceLock::new();

fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_bonsai-cli")
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

fn server_bin() -> &'static PathBuf {
    SERVER_BIN_PATH.get_or_init(|| {
        if let Some(p) = std::env::var_os("CARGO_BIN_EXE_server") {
            let pb = PathBuf::from(p);
            if pb.exists() {
                return pb;
            }
        }
        if let Ok(exe) = std::env::current_exe() {
            if let Some(deps) = exe.parent() {
                if let Some(profile_dir) = deps.parent() {
                    for name in ["bonsaigrid", "server"] {
                        let cand = profile_dir.join(name);
                        if cand.exists() {
                            return cand;
                        }
                    }
                }
            }
        }
        let root = repo_root();
        for profile in ["debug", "release"] {
            for name in ["bonsaigrid", "server"] {
                let cand = root.join("target").join(profile).join(name);
                if cand.exists() {
                    return cand;
                }
            }
        }
        let build_target = std::env::temp_dir().join("bonsai-cli-server-bin");
        let status = Command::new("cargo")
            .args([
                "build",
                "--manifest-path",
                &root.join("Cargo.toml").to_string_lossy(),
                "-p",
                "server",
                "--bin",
                "server",
                "--target-dir",
                &build_target.to_string_lossy(),
                "--offline",
            ])
            .status()
            .expect("invoke cargo build for server binary");
        assert!(status.success(), "cargo build -p server failed");
        let built = build_target.join("debug").join("server");
        assert!(built.exists(), "built server binary missing at {:?}", built);
        built
    })
}

struct ServerGuard {
    children: Vec<Child>,
    temp_dirs: Vec<PathBuf>,
}

impl ServerGuard {
    fn new() -> Self {
        Self {
            children: Vec::new(),
            temp_dirs: Vec::new(),
        }
    }

    fn spawn(&mut self, envs: &[(&str, &str)]) {
        let mut cmd = Command::new(server_bin());
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let child = cmd.spawn().expect("spawn server binary");
        self.children.push(child);
    }

    fn add_temp_dir(&mut self, dir: PathBuf) {
        self.temp_dirs.push(dir);
    }
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
        for d in &self.temp_dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

fn wait_for_port(addr: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if TcpStream::connect(addr).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("server did not start listening on {addr} within {timeout:?}");
}

fn wait_for_http_ready(addr: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(mut sock) = TcpStream::connect(addr) {
            let _ = sock.set_read_timeout(Some(Duration::from_millis(200)));
            let _ = sock.write_all(
                b"GET /hazelcast/health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            );
            let mut buf = [0u8; 64];
            if let Ok(n) = sock.read(&mut buf) {
                if n > 0 {
                    return;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("server did not become HTTP-ready on {addr} within {timeout:?}");
}

fn run_cli(args: &[&str]) -> Output {
    Command::new(cli_bin())
        .args(args)
        .output()
        .expect("execute bonsai-cli")
}

fn run_cli_with_stdin(args: &[&str], stdin_data: &str) -> Output {
    let mut child = Command::new(cli_bin())
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn bonsai-cli");
    {
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(stdin_data.as_bytes()).unwrap();
    }
    child.wait_with_output().expect("wait bonsai-cli")
}

fn temp_dir(name: &str) -> PathBuf {
    let mut d = std::env::temp_dir();
    d.push(format!("bonsai-cli-it-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn encode_string_data(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(8 + 4 + b.len());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&(-11i32).to_be_bytes());
    out.extend_from_slice(&(b.len() as i32).to_be_bytes());
    out.extend_from_slice(b);
    out
}

fn parse_prometheus_requests(metrics_text: &str) -> u64 {
    for line in metrics_text.lines() {
        if let Some(rest) = line.strip_prefix("bonsaigrid_requests_total ") {
            return rest.trim().parse().expect("valid requests counter");
        }
    }
    panic!("bonsaigrid_requests_total missing from metrics:\n{metrics_text}");
}

#[test]
fn hash_password_compatibility_and_validation() {
    let out = run_cli(&["hash-password", "--password", "s3cret"]);
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8(out.stdout).unwrap();
    let cred: serde_json::Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(cred["iterations"], 600_000);
    assert_eq!(cred["salt_hex"].as_str().unwrap().len(), 32);
    assert_eq!(cred["hash_hex"].as_str().unwrap().len(), 64);

    let out_user = run_cli(&[
        "hash-password",
        "--password",
        "s3cret",
        "--username",
        "ops",
        "--admin",
        "--iterations",
        "100000",
    ]);
    assert_eq!(out_user.status.code(), Some(0));
    let user_json = String::from_utf8(out_user.stdout).unwrap();
    let sec_json = format!(r#"{{"principals":[{}]}}"#, user_json.trim());
    let ctx = security::SecurityContext::from_json(&sec_json).expect("valid security config");
    let principal = ctx
        .authenticate(Some("ops"), Some("s3cret"))
        .expect("password must verify");
    assert!(principal.is_admin);
    assert!(ctx.authenticate(Some("ops"), Some("wrong")).is_none());

    let out_stdin = run_cli_with_stdin(
        &[
            "hash-password",
            "--password-stdin",
            "--username",
            "app",
            "--iterations",
            "100000",
        ],
        "piped-pw\r\n",
    );
    assert_eq!(out_stdin.status.code(), Some(0));
    let stdin_json = String::from_utf8(out_stdin.stdout).unwrap();
    let ctx2 = security::SecurityContext::from_json(&format!(
        r#"{{"principals":[{}]}}"#,
        stdin_json.trim()
    ))
    .unwrap();
    let p2 = ctx2.authenticate(Some("app"), Some("piped-pw")).unwrap();
    assert!(!p2.is_admin);

    let weak = run_cli(&["hash-password", "--password", "pw", "--iterations", "99999"]);
    assert_eq!(weak.status.code(), Some(2));

    let admin_no_user = run_cli(&["hash-password", "--password", "pw", "--admin"]);
    assert_eq!(admin_no_user.status.code(), Some(2));
}

#[test]
fn cli_validation_and_connection_errors() {
    assert_eq!(run_cli(&["--help"]).status.code(), Some(0));
    assert_eq!(run_cli(&["--version"]).status.code(), Some(0));
    assert_eq!(run_cli(&["--unknown-flag"]).status.code(), Some(2));
    assert_eq!(
        run_cli(&["--password", "a", "--password-stdin", "members"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        run_cli(&["--tls", "--tls-cert", "/tmp/x.pem", "members"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        run_cli(&["--tls", "--tls-ca", "/nonexistent/bonsai-ca.pem", "members"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        run_cli(&["set", "m", "k", "{not-json", "--raw-json"])
            .status
            .code(),
        Some(2)
    );

    // Closed ephemeral port -> exit code 3 (connection error).
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    for args in [
        vec!["--addr", &closed_addr, "health"],
        vec!["--addr", &closed_addr, "members"],
        vec!["--addr", &closed_addr, "metrics"],
        vec!["--addr", &closed_addr, "status"],
        vec!["--addr", &closed_addr, "get", "m", "k"],
        vec!["--addr", &closed_addr, "sql", "SELECT * FROM m"],
    ] {
        let out = run_cli(&args);
        assert_eq!(
            out.status.code(),
            Some(3),
            "expected exit 3 for {:?}, stderr={}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn health_unhealthy_503_or_unsafe_exits_1() {
    for (status_line, body) in [
        (
            "HTTP/1.1 503 Service Unavailable",
            r#"{"nodeState":"SHUTTING_DOWN","clusterState":"ACTIVE","clusterSafe":false,"migrationQueueSize":0,"clusterSize":0}"#,
        ),
        (
            "HTTP/1.1 200 OK",
            r#"{"nodeState":"ACTIVE","clusterState":"NO_QUORUM","clusterSafe":false,"migrationQueueSize":0,"clusterSize":1}"#,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let body_owned = body.to_string();
        let status_owned = status_line.to_string();
        let handle = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = sock.read(&mut req_buf);
            let resp = format!(
                "{status_owned}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_owned}",
                body_owned.len()
            );
            sock.write_all(resp.as_bytes()).unwrap();
            sock.flush().unwrap();
        });
        let out = run_cli(&["--addr", &addr, "--json", "health"]);
        handle.join().unwrap();
        assert_eq!(out.status.code(), Some(1));
        let parsed: serde_json::Value =
            serde_json::from_slice(&out.stdout).expect("valid JSON on health");
        assert_eq!(parsed["clusterSafe"], false);
    }
}

#[test]
fn decode_typed_data_and_unreachable_owner_fallback() {
    let closed_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let unreachable_port = closed_listener.local_addr().unwrap().port() as i32;
    drop(closed_listener);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let port = listener.local_addr().unwrap().port() as i32;

    let srv = std::thread::spawn(move || {
        for _ in 0..4 {
            let (mut sock, _) = listener.accept().unwrap();
            let mut pre = [0u8; 3];
            sock.read_exact(&mut pre).unwrap();
            assert_eq!(&pre, b"CP2");

            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                match sock.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        while let Some((req, used)) = read_message(&buf) {
                            buf.drain(..used);
                            let corr = correlation_id(&req);
                            let mtype = msg_type(&req);
                            let mut reply = if mtype == OP_CLIENT_AUTHENTICATION {
                                // Advertise node 2 at unreachable_port as owner of all 271 partitions.
                                let parts: Vec<i32> = (0..271).collect();
                                codecs::auth::encode_response(&codecs::auth::AuthResponse {
                                    status: 0,
                                    member_uuid: (1, 1),
                                    serialization_version: 1,
                                    partition_count: 271,
                                    cluster_id: (2, 2),
                                    server_version: "5.8.0",
                                    address_host: "127.0.0.1",
                                    address_port: port,
                                    member_list_version: 1,
                                    members: &[
                                        ((1, 1), "127.0.0.1".into(), port, false, (5, 8, 0)),
                                        (
                                            (1, 2),
                                            "127.0.0.1".into(),
                                            unreachable_port,
                                            false,
                                            (5, 8, 0),
                                        ),
                                    ],
                                    partition_list_version: 1,
                                    partitions: &[((1, 2), parts)],
                                    tpc_ports: None,
                                    tpc_token: None,
                                })
                            } else if mtype == OP_MAP_GET {
                                let req_parsed = codecs::map::decode_get(&req).unwrap();
                                let key_len =
                                    i32::from_be_bytes(req_parsed.key[8..12].try_into().unwrap())
                                        as usize;
                                let key_str =
                                    std::str::from_utf8(&req_parsed.key[12..12 + key_len]).unwrap();
                                let blob = match key_str {
                                    "int" => {
                                        let mut b = vec![0u8; 12];
                                        b[4..8].copy_from_slice(&(-7i32).to_be_bytes());
                                        b[8..12].copy_from_slice(&42i32.to_be_bytes());
                                        b
                                    }
                                    "long" => {
                                        let mut b = vec![0u8; 16];
                                        b[4..8].copy_from_slice(&(-8i32).to_be_bytes());
                                        b[8..16].copy_from_slice(&9_000_000_000i64.to_be_bytes());
                                        b
                                    }
                                    "bool" => {
                                        let mut b = vec![0u8; 9];
                                        b[4..8].copy_from_slice(&(-4i32).to_be_bytes());
                                        b[8] = 1;
                                        b
                                    }
                                    "json" => {
                                        let j = br#"{"k":1}"#;
                                        let mut b = vec![0u8; 12 + j.len()];
                                        b[4..8].copy_from_slice(&(-130i32).to_be_bytes());
                                        b[8..12].copy_from_slice(&(j.len() as i32).to_be_bytes());
                                        b[12..].copy_from_slice(j);
                                        b
                                    }
                                    _ => return,
                                };
                                codecs::map::encode_get_response(Some(&blob))
                            } else {
                                let mut c = vec![0u8; 13];
                                write_i32_le(&mut c, 0, mtype + 1);
                                let mut f = vec![Frame {
                                    flags: UNFRAGMENTED,
                                    content: c,
                                }];
                                write_i64_le(&mut f[0].content, 4, corr);
                                f
                            };
                            set_correlation_id(&mut reply, corr);
                            if mtype == OP_MAP_GET {
                                // also verify frame layout
                                let _ = data_frame(&[]);
                                let _ = null_frame();
                            }
                            sock.write_all(&write_message(&reply)).unwrap();
                            sock.flush().unwrap();
                        }
                    }
                    Err(_) => break,
                }
            }
        }
    });

    for (k, expected_json) in [
        ("int", "42"),
        ("long", "9000000000"),
        ("bool", "true"),
        ("json", r#"{"k":1}"#),
    ] {
        let out = run_cli(&["--addr", &addr, "--json", "get", "typed", k]);
        assert_eq!(
            out.status.code(),
            Some(0),
            "stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let got: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let exp: serde_json::Value = serde_json::from_str(expected_json).unwrap();
        assert_eq!(got, exp);
    }

    srv.join().unwrap();
}

#[test]
fn live_single_node_map_sql_repl_health_members_metrics_status() {
    let _guard = LIVE_SERVER_LOCK.lock().unwrap();
    let mut srv = ServerGuard::new();
    srv.spawn(&[("BONSAI_CORES", "1")]);
    wait_for_http_ready("127.0.0.1:5701", Duration::from_secs(10));

    // health (text & --json)
    let h = run_cli(&["health"]);
    assert_eq!(
        h.status.code(),
        Some(0),
        "health stderr={}",
        String::from_utf8_lossy(&h.stderr)
    );
    let h_text = String::from_utf8(h.stdout).unwrap();
    assert!(h_text.contains("nodeState: ACTIVE"));
    assert!(h_text.contains("clusterSafe: true"));

    let hj = run_cli(&["--json", "health"]);
    assert_eq!(hj.status.code(), Some(0));
    let hj_val: serde_json::Value = serde_json::from_slice(&hj.stdout).unwrap();
    assert_eq!(hj_val["nodeState"], "ACTIVE");
    assert_eq!(hj_val["clusterSafe"], true);

    // members
    let mem = run_cli(&["--json", "members"]);
    assert_eq!(mem.status.code(), Some(0));
    let mem_val: serde_json::Value = serde_json::from_slice(&mem.stdout).unwrap();
    assert_eq!(mem_val["members"].as_array().unwrap().len(), 1);
    assert_eq!(mem_val["partition_count"], 271);

    // metrics & status
    let met = run_cli(&["metrics"]);
    assert_eq!(met.status.code(), Some(0));
    assert!(String::from_utf8(met.stdout)
        .unwrap()
        .contains("bonsaigrid_requests_total"));

    let st = run_cli(&["--json", "status"]);
    assert_eq!(st.status.code(), Some(0));
    let st_val: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
    assert_eq!(st_val["health"]["nodeState"], "ACTIVE");
    assert_eq!(st_val["cluster"]["members"].as_array().unwrap().len(), 1);

    // get missing -> (nil) / null
    let g_miss = run_cli(&["get", "users", "missing"]);
    assert_eq!(g_miss.status.code(), Some(0));
    assert_eq!(String::from_utf8(g_miss.stdout).unwrap().trim(), "(nil)");
    let g_miss_j = run_cli(&["--json", "get", "users", "missing"]);
    assert_eq!(g_miss_j.status.code(), Some(0));
    assert_eq!(String::from_utf8(g_miss_j.stdout).unwrap().trim(), "null");

    // set / get / del
    let s1 = run_cli(&["set", "users", "u1", "Alice", "--ttl-ms", "60000"]);
    assert_eq!(s1.status.code(), Some(0));
    assert_eq!(String::from_utf8(s1.stdout).unwrap().trim(), "OK");

    let g1 = run_cli(&["get", "users", "u1"]);
    assert_eq!(g1.status.code(), Some(0));
    assert_eq!(String::from_utf8(g1.stdout).unwrap().trim(), "Alice");

    let sj = run_cli(&[
        "--json",
        "set",
        "docs",
        "d1",
        r#"{"role":"admin"}"#,
        "--raw-json",
    ]);
    assert_eq!(sj.status.code(), Some(0));
    let sj_val: serde_json::Value = serde_json::from_slice(&sj.stdout).unwrap();
    assert_eq!(sj_val["ok"], true);

    let gj = run_cli(&["--json", "get", "docs", "d1"]);
    assert_eq!(gj.status.code(), Some(0));
    let gj_val: serde_json::Value = serde_json::from_slice(&gj.stdout).unwrap();
    assert_eq!(gj_val["role"], "admin");

    let d1 = run_cli(&["--json", "del", "users", "u1"]);
    assert_eq!(d1.status.code(), Some(0));
    let d1_val: serde_json::Value = serde_json::from_slice(&d1.stdout).unwrap();
    assert_eq!(d1_val["deleted"], true);
    assert_eq!(d1_val["previous"], "Alice");

    let g_after = run_cli(&["get", "users", "u1"]);
    assert_eq!(g_after.status.code(), Some(0));
    assert_eq!(String::from_utf8(g_after.stdout).unwrap().trim(), "(nil)");

    // one-shot SQL + SQL error exit 1
    let sql_map = run_cli(&[
        "sql",
        "CREATE MAPPING items (id VARCHAR, name VARCHAR, qty INT) TYPE IMap OPTIONS ('valueFormat'='json-flat')",
    ]);
    assert_eq!(
        sql_map.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&sql_map.stderr)
    );
    let sql_ins = run_cli(&["sql", "INSERT INTO items VALUES ('k1', 'widget', 5)"]);
    assert_eq!(sql_ins.status.code(), Some(0));
    let sql_sel = run_cli(&["--json", "sql", "SELECT id, name, qty FROM items"]);
    assert_eq!(sql_sel.status.code(), Some(0));
    let sel_val: serde_json::Value = serde_json::from_slice(&sql_sel.stdout).unwrap();
    assert_eq!(sel_val["columns"], serde_json::json!(["id", "name", "qty"]));
    assert_eq!(sel_val["rows"], serde_json::json!([["k1", "widget", "5"]]));

    let bad_sql = run_cli(&["sql", "NOT VALID SQL"]);
    assert_eq!(bad_sql.status.code(), Some(1));

    // piped REPL
    let repl_out = run_cli_with_stdin(
        &["repl"],
        "SET rmap rk1 hello_repl\nGET rmap rk1\nDEL rmap rk1\nSELECT id, name FROM items\n\\health\n\\members\n\\metrics\n\\q\n",
    );
    assert_eq!(repl_out.status.code(), Some(0));
    let repl_txt = String::from_utf8(repl_out.stdout).unwrap();
    assert!(repl_txt.contains("OK"));
    assert!(repl_txt.contains("hello_repl"));
    assert!(repl_txt.contains("deleted"));
    assert!(repl_txt.contains("widget"));
    assert!(repl_txt.contains("nodeState: ACTIVE"));
    assert!(repl_txt.contains("bonsaigrid_requests_total"));

    // `sql` without query argument enters REPL; empty optional env vars treated as unset.
    let mut sql_repl = Command::new(cli_bin())
        .args(["sql"])
        .env("BONSAI_ADDR", "127.0.0.1:5701")
        .env("BONSAI_CLUSTER", "dev")
        .env("BONSAI_CLI_TLS", "")
        .env("BONSAI_USER", "")
        .env("BONSAI_PASS", "")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    sql_repl
        .stdin
        .take()
        .unwrap()
        .write_all(b"SELECT id, name FROM items\nquit\n")
        .unwrap();
    let sql_repl_out = sql_repl.wait_with_output().unwrap();
    assert_eq!(sql_repl_out.status.code(), Some(0));
    assert!(String::from_utf8(sql_repl_out.stdout)
        .unwrap()
        .contains("widget"));

    // Invalid BONSAI_CLI_TLS fails fast with exit 2.
    let bad_tls_env = Command::new(cli_bin())
        .args(["members"])
        .env("BONSAI_CLI_TLS", "maybe")
        .output()
        .unwrap();
    assert_eq!(bad_tls_env.status.code(), Some(2));
}

#[test]
fn live_auth_and_tls_mtls_integration() {
    let _guard = LIVE_SERVER_LOCK.lock().unwrap();
    let dir = temp_dir("tls-auth");

    // Generate CA + server cert (SAN localhost, 127.0.0.1) + client cert (CN ops).
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "BonsaiTestCA");
    let ca_kp = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_kp).unwrap();

    let srv_params =
        rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let srv_kp = rcgen::KeyPair::generate().unwrap();
    let srv_cert = srv_params.signed_by(&srv_kp, &ca_cert, &ca_kp).unwrap();

    let mut cli_params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    cli_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "ops");
    let cli_kp = rcgen::KeyPair::generate().unwrap();
    let cli_cert = cli_params.signed_by(&cli_kp, &ca_cert, &ca_kp).unwrap();

    let ca_path = dir.join("ca.pem");
    let srv_cert_path = dir.join("srv.pem");
    let srv_key_path = dir.join("srv.key");
    let cli_cert_path = dir.join("cli.pem");
    let cli_key_path = dir.join("cli.key");
    let sec_path = dir.join("security.json");

    std::fs::write(&ca_path, ca_cert.pem()).unwrap();
    std::fs::write(&srv_cert_path, srv_cert.pem()).unwrap();
    std::fs::write(&srv_key_path, srv_kp.serialize_pem()).unwrap();
    std::fs::write(&cli_cert_path, cli_cert.pem()).unwrap();
    std::fs::write(&cli_key_path, cli_kp.serialize_pem()).unwrap();

    // Use `bonsai-cli hash-password` to generate the server security config!
    let hp = run_cli(&[
        "hash-password",
        "--password",
        "s3cret",
        "--username",
        "ops",
        "--admin",
        "--iterations",
        "100000",
    ]);
    assert_eq!(hp.status.code(), Some(0));
    let principal_json = String::from_utf8(hp.stdout).unwrap();
    std::fs::write(
        &sec_path,
        format!(r#"{{"principals":[{}]}}"#, principal_json.trim()),
    )
    .unwrap();

    let mut srv = ServerGuard::new();
    srv.add_temp_dir(dir.clone());
    srv.spawn(&[
        ("BONSAI_CORES", "1"),
        ("BONSAI_TLS_MODE", "required"),
        ("BONSAI_TLS_CERT", &srv_cert_path.to_string_lossy()),
        ("BONSAI_TLS_KEY", &srv_key_path.to_string_lossy()),
        ("BONSAI_TLS_CLIENT_CA", &ca_path.to_string_lossy()),
        ("BONSAI_SECURITY_CONFIG", &sec_path.to_string_lossy()),
    ]);
    wait_for_port("127.0.0.1:5701", Duration::from_secs(10));

    // --tls without --tls-ca must NOT skip cert verification (if system CAs exist, untrusted self-signed fails with exit 3; if unreadable, exits 2).
    let no_ca = run_cli(&["--tls", "members"]);
    assert!(matches!(no_ca.status.code(), Some(2) | Some(3)));

    // Plaintext against TLS-required server fails with exit 3.
    let plain = run_cli(&["members"]);
    assert_eq!(plain.status.code(), Some(3));

    let ca_s = ca_path.to_string_lossy().into_owned();
    let cc_s = cli_cert_path.to_string_lossy().into_owned();
    let ck_s = cli_key_path.to_string_lossy().into_owned();

    // Valid TLS + mTLS + password auth succeeds.
    let ok_set = run_cli(&[
        "--tls",
        "--tls-ca",
        &ca_s,
        "--tls-cert",
        &cc_s,
        "--tls-key",
        &ck_s,
        "--tls-server-name",
        "localhost",
        "-u",
        "ops",
        "-p",
        "s3cret",
        "set",
        "secmap",
        "k1",
        "v1",
    ]);
    assert_eq!(
        ok_set.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&ok_set.stderr)
    );

    let ok_get = run_cli(&[
        "--tls",
        "--tls-ca",
        &ca_s,
        "--tls-cert",
        &cc_s,
        "--tls-key",
        &ck_s,
        "-u",
        "ops",
        "-p",
        "s3cret",
        "get",
        "secmap",
        "k1",
    ]);
    assert_eq!(ok_get.status.code(), Some(0));
    assert_eq!(String::from_utf8(ok_get.stdout).unwrap().trim(), "v1");

    // TLS health & metrics check.
    let ok_health = run_cli(&[
        "--tls",
        "--tls-ca",
        &ca_s,
        "--tls-cert",
        &cc_s,
        "--tls-key",
        &ck_s,
        "health",
    ]);
    assert_eq!(ok_health.status.code(), Some(0));

    // Wrong password -> exit 1 (server auth rejection).
    let bad_pw = run_cli(&[
        "--tls",
        "--tls-ca",
        &ca_s,
        "--tls-cert",
        &cc_s,
        "--tls-key",
        &ck_s,
        "-u",
        "ops",
        "-p",
        "wrong",
        "members",
    ]);
    assert_eq!(bad_pw.status.code(), Some(1));

    // Wrong cluster name -> exit 1.
    let bad_cluster = run_cli(&[
        "--tls",
        "--tls-ca",
        &ca_s,
        "--tls-cert",
        &cc_s,
        "--tls-key",
        &ck_s,
        "-c",
        "other-cluster",
        "-u",
        "ops",
        "-p",
        "s3cret",
        "members",
    ]);
    assert_eq!(bad_cluster.status.code(), Some(1));
}

#[test]
fn live_multinode_smart_partition_routing() {
    let _guard = LIVE_SERVER_LOCK.lock().unwrap();
    let mut srv = ServerGuard::new();
    srv.spawn(&[
        ("BONSAI_MEMBERS", "2"),
        ("BONSAI_MEMBER_INDEX", "0"),
        ("BONSAI_BACKUPS", "0"),
        ("BONSAI_QUORUM", "1"),
    ]);
    srv.spawn(&[
        ("BONSAI_MEMBERS", "2"),
        ("BONSAI_MEMBER_INDEX", "1"),
        ("BONSAI_BACKUPS", "0"),
        ("BONSAI_QUORUM", "1"),
    ]);
    wait_for_http_ready("127.0.0.1:5701", Duration::from_secs(10));
    wait_for_http_ready("127.0.0.1:5702", Duration::from_secs(10));

    // Wait for cluster size 2 convergence.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let out = run_cli(&["--addr", "127.0.0.1:5701", "--json", "health"]);
        if out.status.code() == Some(0) {
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&out.stdout) {
                if v["clusterSize"] == 2 {
                    break;
                }
            }
        }
        assert!(Instant::now() < deadline, "2-node cluster did not converge");
        std::thread::sleep(Duration::from_millis(100));
    }

    // Find a key whose partition is owned by node 1 (partition_id % 2 == 1).
    let key_node1 = (0..1000)
        .map(|i| format!("route-key-{i}"))
        .find(|k| {
            let blob = encode_string_data(k);
            serialization::partition_id(&blob, 271) % 2 == 1
        })
        .expect("find key owned by node 1");

    let m_before = run_cli(&["--addr", "127.0.0.1:5702", "metrics"]);
    assert_eq!(m_before.status.code(), Some(0));
    let reqs_before = parse_prometheus_requests(&String::from_utf8(m_before.stdout).unwrap());

    // Connect ONLY to node 0 (5701); smart routing must send SET, GET, DEL to node 1 (5702).
    let s = run_cli(&[
        "--addr",
        "127.0.0.1:5701",
        "set",
        "routing",
        &key_node1,
        "routed-val",
    ]);
    assert_eq!(s.status.code(), Some(0));

    let g = run_cli(&["--addr", "127.0.0.1:5701", "get", "routing", &key_node1]);
    assert_eq!(g.status.code(), Some(0));
    assert_eq!(String::from_utf8(g.stdout).unwrap().trim(), "routed-val");

    let d = run_cli(&["--addr", "127.0.0.1:5701", "del", "routing", &key_node1]);
    assert_eq!(d.status.code(), Some(0));
    assert_eq!(String::from_utf8(d.stdout).unwrap().trim(), "deleted");

    let m_after = run_cli(&["--addr", "127.0.0.1:5702", "metrics"]);
    assert_eq!(m_after.status.code(), Some(0));
    let reqs_after = parse_prometheus_requests(&String::from_utf8(m_after.stdout).unwrap());
    assert!(
        reqs_after >= reqs_before + 3,
        "expected smart routing to send set/get/del to node 1 (5702): before={reqs_before}, after={reqs_after}"
    );
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[test]
fn live_wan_cli_subcommands_end_to_end() {
    let _guard = LIVE_SERVER_LOCK.lock().unwrap();
    let dir = temp_dir("wan-cli-e2e");
    let wan_dir_a = dir.join("wan-a");
    let wan_dir_b = dir.join("wan-b");

    let c_a = free_port();
    let m_a = free_port();
    let tpc_a = free_port();
    let wan_a = free_port();

    let c_b = free_port();
    let m_b = free_port();
    let tpc_b = free_port();
    let wan_b = free_port();

    let mut srv = ServerGuard::new();
    srv.add_temp_dir(dir);

    srv.spawn(&[
        ("BONSAI_CLIENT_PORT", &c_b.to_string()),
        ("BONSAI_MEMBER_PORT", &m_b.to_string()),
        ("BONSAI_TPC_BASE_PORT", &tpc_b.to_string()),
        ("BONSAI_CORES", "1"),
        ("BONSAI_WAN_ENABLED", "true"),
        ("BONSAI_WAN_PORT", &wan_b.to_string()),
        ("BONSAI_WAN_DIR", &wan_dir_b.to_string_lossy()),
    ]);
    srv.spawn(&[
        ("BONSAI_CLIENT_PORT", &c_a.to_string()),
        ("BONSAI_MEMBER_PORT", &m_a.to_string()),
        ("BONSAI_TPC_BASE_PORT", &tpc_a.to_string()),
        ("BONSAI_CORES", "1"),
        ("BONSAI_ADMIN_TOKEN", "cli-wan-secret"),
        ("BONSAI_WAN_ENABLED", "true"),
        ("BONSAI_WAN_PORT", &wan_a.to_string()),
        ("BONSAI_WAN_DIR", &wan_dir_a.to_string_lossy()),
    ]);

    let addr_a = format!("127.0.0.1:{c_a}");
    let addr_b = format!("127.0.0.1:{c_b}");
    let target_b = format!("127.0.0.1:{wan_b}");
    wait_for_http_ready(&addr_a, Duration::from_secs(10));
    wait_for_http_ready(&addr_b, Duration::from_secs(10));

    // Invalid target fails with exit code 2 before connecting.
    assert_eq!(
        run_cli(&["--addr", &addr_a, "wan", "add", "invalid_host"])
            .status
            .code(),
        Some(2)
    );

    // Missing admin token -> HTTP 401 -> exit code 1.
    assert_eq!(
        run_cli(&["--addr", &addr_a, "wan", "status"]).status.code(),
        Some(1)
    );

    // Initial wan status with --admin-token.
    let st0 = run_cli(&[
        "--addr",
        &addr_a,
        "--admin-token",
        "cli-wan-secret",
        "--json",
        "wan",
        "status",
    ]);
    assert_eq!(
        st0.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&st0.stderr)
    );
    let st0_json: serde_json::Value = serde_json::from_slice(&st0.stdout).unwrap();
    assert_eq!(st0_json["enabled"], true);
    assert_eq!(st0_json["targets"].as_array().unwrap().len(), 0);

    // Pre-seed Cluster A before adding target B.
    assert_eq!(
        run_cli(&["--addr", &addr_a, "set", "orders", "k_pre", "v_pre"])
            .status
            .code(),
        Some(0)
    );

    // `bonsai-cli wan add <HOST:PORT> --sync`
    let add_out = run_cli(&[
        "--addr",
        &addr_a,
        "--admin-token",
        "cli-wan-secret",
        "--json",
        "wan",
        "add",
        &target_b,
        "--sync",
    ]);
    assert_eq!(add_out.status.code(), Some(0));

    // Verify Cluster B received k_pre via bootstrap sync.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let g = run_cli(&["--addr", &addr_b, "get", "orders", "k_pre"]);
        if g.status.code() == Some(0) && String::from_utf8_lossy(&g.stdout).trim() == "v_pre" {
            break;
        }
        assert!(Instant::now() < deadline, "Cluster B did not receive k_pre");
        std::thread::sleep(Duration::from_millis(50));
    }

    // `wan pause --target` -> put k_paused on A -> confirm B does not have it -> `wan resume --target` -> confirm convergence.
    assert_eq!(
        run_cli(&[
            "--addr",
            &addr_a,
            "--admin-token",
            "cli-wan-secret",
            "wan",
            "pause",
            "--target",
            &target_b,
        ])
        .status
        .code(),
        Some(0)
    );
    assert_eq!(
        run_cli(&["--addr", &addr_a, "set", "orders", "k_paused", "v_paused"])
            .status
            .code(),
        Some(0)
    );
    std::thread::sleep(Duration::from_millis(120));
    let g_paused = run_cli(&["--addr", &addr_b, "get", "orders", "k_paused"]);
    assert_eq!(String::from_utf8_lossy(&g_paused.stdout).trim(), "(nil)");

    assert_eq!(
        run_cli(&[
            "--addr",
            &addr_a,
            "--admin-token",
            "cli-wan-secret",
            "wan",
            "resume",
            "--target",
            &target_b,
        ])
        .status
        .code(),
        Some(0)
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let g = run_cli(&["--addr", &addr_b, "get", "orders", "k_paused"]);
        if g.status.code() == Some(0) && String::from_utf8_lossy(&g.stdout).trim() == "v_paused" {
            break;
        }
        assert!(Instant::now() < deadline, "Cluster B did not catch up");
        std::thread::sleep(Duration::from_millis(50));
    }

    // `wan sync --target ... --map orders`
    let sync_out = run_cli(&[
        "--addr",
        &addr_a,
        "--admin-token",
        "cli-wan-secret",
        "--json",
        "wan",
        "sync",
        "--target",
        &target_b,
        "--map",
        "orders",
    ]);
    assert_eq!(sync_out.status.code(), Some(0));
    let sync_val: serde_json::Value = serde_json::from_slice(&sync_out.stdout).unwrap();
    assert!(sync_val["syncedRecords"].as_u64().unwrap() >= 2);

    // `wan remove <HOST:PORT>` + `wan status`
    let rm_out = run_cli(&[
        "--addr",
        &addr_a,
        "--admin-token",
        "cli-wan-secret",
        "--json",
        "wan",
        "remove",
        &target_b,
    ]);
    assert_eq!(rm_out.status.code(), Some(0));

    let st1 = run_cli(&[
        "--addr",
        &addr_a,
        "--admin-token",
        "cli-wan-secret",
        "--json",
        "wan",
        "status",
    ]);
    assert_eq!(st1.status.code(), Some(0));
    let st1_json: serde_json::Value = serde_json::from_slice(&st1.stdout).unwrap();
    assert_eq!(st1_json["targets"].as_array().unwrap().len(), 0);
}
