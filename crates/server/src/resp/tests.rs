use super::*;

fn have(acc: &[u8]) -> Option<usize> {
    match frame(acc) {
        Frame::Have(n) => Some(n),
        Frame::Need => None,
    }
}
// build a RESP array request from string args
fn req(parts: &[&str]) -> Vec<u8> {
    let mut v = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        v.extend_from_slice(format!("${}\r\n{}\r\n", p.len(), p).as_bytes());
    }
    v
}
fn run(store: &Store, parts: &[&str]) -> String {
    let (out, _) = execute(store, &parse(&req(parts)).unwrap());
    String::from_utf8_lossy(&out).into_owned()
}

#[test]
fn frame_waits_for_full_array() {
    let full = req(&["SET", "k", "v"]);
    assert_eq!(have(&full), Some(full.len()));
    assert_eq!(have(&full[..full.len() - 3]), None); // data incomplete
    assert_eq!(have(b"*2\r\n$3\r\nGET"), None); // missing value+crlf
}

#[test]
fn parse_extracts_bulk_args() {
    assert_eq!(
        parse(&req(&["SET", "key", "val"])).unwrap(),
        vec![b"SET".to_vec(), b"key".to_vec(), b"val".to_vec()]
    );
    // binary-safe value with embedded CRLF
    let mut m = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\n".to_vec();
    m.extend_from_slice(b"a\r\nb\r\n");
    assert_eq!(parse(&m).unwrap()[2], b"a\r\nb");
}

#[test]
fn set_get_del_exists() {
    let s = Store::new();
    assert_eq!(run(&s, &["SET", "k", "hello"]), "+OK\r\n");
    assert_eq!(run(&s, &["GET", "k"]), "$5\r\nhello\r\n");
    assert_eq!(run(&s, &["GET", "missing"]), "$-1\r\n");
    assert_eq!(run(&s, &["EXISTS", "k", "missing"]), ":1\r\n");
    assert_eq!(run(&s, &["DEL", "k"]), ":1\r\n");
    assert_eq!(run(&s, &["GET", "k"]), "$-1\r\n");
}

#[test]
fn set_nx_xx() {
    let s = Store::new();
    assert_eq!(run(&s, &["SET", "k", "1", "NX"]), "+OK\r\n"); // absent → stored
    assert_eq!(run(&s, &["SET", "k", "2", "NX"]), "$-1\r\n"); // present → nil
    assert_eq!(run(&s, &["SET", "k", "3", "XX"]), "+OK\r\n"); // present → stored
    assert_eq!(run(&s, &["GET", "k"]), "$1\r\n3\r\n");
    assert_eq!(run(&s, &["SET", "absent", "9", "XX"]), "$-1\r\n"); // absent → nil
}

#[test]
fn ping_echo_flush_quit_unknown() {
    let s = Store::new();
    assert_eq!(run(&s, &["PING"]), "+PONG\r\n");
    assert_eq!(run(&s, &["PING", "hi"]), "$2\r\nhi\r\n");
    assert_eq!(run(&s, &["ECHO", "yo"]), "$2\r\nyo\r\n");
    run(&s, &["SET", "a", "1"]);
    assert_eq!(run(&s, &["FLUSHALL"]), "+OK\r\n");
    assert_eq!(run(&s, &["GET", "a"]), "$-1\r\n");
    assert!(run(&s, &["FROBNICATE"]).starts_with("-ERR unknown command"));
    let (_, close) = execute(&s, &parse(&req(&["QUIT"])).unwrap());
    assert!(close);
}

#[test]
fn handshake_noops() {
    let s = Store::new();
    assert_eq!(run(&s, &["SELECT", "0"]), "+OK\r\n");
    assert_eq!(run(&s, &["CONFIG", "GET", "maxmemory"]), "*0\r\n");
    assert_eq!(run(&s, &["COMMAND"]), "*0\r\n");
}

#[test]
fn rejects_oom_counts_and_malformed_bulk_strings() {
    // 14-byte *1000000000\r\nX OOM vector must not wait or allocate.
    let oom = b"*1000000000\r\nX";
    assert_eq!(have(oom), Some(13));
    assert!(parse(b"*1000000000\r\n").is_none());
    assert!(parse(oom).is_none());

    // Oversize bulk string length must be rejected before buffering.
    let big_bulk = format!("*1\r\n${}\r\n", MAX_BULK_LEN + 1);
    assert_eq!(have(big_bulk.as_bytes()), Some(big_bulk.len()));
    assert!(parse(big_bulk.as_bytes()).is_none());

    // Missing trailing \r\n on bulk string must fail parse().
    assert!(parse(b"*1\r\n$3\r\nGETXY").is_none());
    assert!(parse(b"*1\r\n$3\r\nGET\n\r").is_none());
    // Trailing garbage after last element must fail parse().
    assert!(parse(b"*1\r\n$4\r\nPING\r\nextra").is_none());
}

#[test]
fn sanitizes_unknown_command_and_checks_ttl_overflow() {
    let s = Store::new();
    // CRLF response-splitting payload in unknown command must NOT be reflected.
    let (out, _) = execute(&s, &[b"BAD\r\n+OK\r\n".to_vec()]);
    assert_eq!(out, b"-ERR unknown command\r\n");

    // Checked arithmetic on EX overflow and invalid/zero TTLs.
    let ovf = run(&s, &["SET", "k", "v", "EX", "18446744073709551615"]);
    assert!(ovf.starts_with("-ERR"));
    assert!(run(&s, &["SET", "k", "v", "EX", "0"]).starts_with("-ERR"));
    assert!(run(&s, &["SET", "k", "v", "EX"]).starts_with("-ERR"));
    assert!(run(&s, &["SET", "k", "v", "PX", "0"]).starts_with("-ERR"));
}

#[test]
fn set_keepttl_preserves_existing_ttl() {
    let s = Store::new();
    assert_eq!(run(&s, &["SET", "k", "v1", "PX", "5000"]), "+OK\r\n");
    assert_eq!(run(&s, &["SET", "k", "v2", "KEEPTTL"]), "+OK\r\n");
    assert_eq!(run(&s, &["GET", "k"]), "$2\r\nv2\r\n");

    // Verify the entry in store still has a non-zero remaining TTL <= 5000ms.
    let entries = s.all_entries_with_ttl();
    let (_, _, val, ttl_ms, _) = entries
        .into_iter()
        .find(|(m, k, _, _, _)| m == MAP && k == b"k")
        .expect("entry present");
    assert_eq!(val, b"v2");
    assert!(
        ttl_ms > 0 && ttl_ms <= 5000,
        "KEEPTTL must preserve remaining TTL, got {ttl_ms}"
    );

    // KEEPTTL + XX updates existing and rejects absent.
    assert_eq!(run(&s, &["SET", "k", "v3", "XX", "KEEPTTL"]), "+OK\r\n");
    assert_eq!(
        run(&s, &["SET", "missing", "v", "XX", "KEEPTTL"]),
        "$-1\r\n"
    );
}

#[test]
fn auth_and_rbac_enforced_when_configured() {
    use security::credential::{bytes_to_hex, hash_password, MIN_PBKDF2_ITERATIONS};
    use security::SecurityContext;

    let salt = [4u8; 16];
    let hash = hash_password(b"s3cret", &salt, MIN_PBKDF2_ITERATIONS);
    let json = format!(
        r#"{{"principals":[
            {{"name":"default","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"permissions":[{{"resource_type":"map","name":"redis","actions":["read"]}}]}},
            {{"name":"rw","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"permissions":[{{"resource_type":"map","name":"redis","actions":["read","put","remove"]}}]}}
        ]}}"#,
        bytes_to_hex(&salt),
        bytes_to_hex(&hash),
        MIN_PBKDF2_ITERATIONS,
        bytes_to_hex(&salt),
        bytes_to_hex(&hash),
        MIN_PBKDF2_ITERATIONS,
    );
    let mut cfg = Cfg::single();
    cfg.security = Arc::new(SecurityContext::from_json(&json).unwrap());

    let store = Store::new();
    let mut p = cfg.initial_principal();
    assert!(!p.is_authenticated());

    let exec =
        |parts: &[&str], princ: &mut Arc<Principal>, cert: Option<&[u8]>| -> (String, bool) {
            let args = parse(&req(parts)).unwrap();
            let (out, close) = execute_with_auth(
                &store,
                &args,
                AuthCtx {
                    cfg: &cfg,
                    principal: princ,
                    peer_cert: cert,
                },
            );
            (String::from_utf8_lossy(&out).into_owned(), close)
        };

    // Unauthenticated ops rejected with -NOAUTH; QUIT still works.
    assert_eq!(
        exec(&["PING"], &mut p, None).0,
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(
        exec(&["GET", "k"], &mut p, None).0,
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(exec(&["QUIT"], &mut p, None), ("+OK\r\n".to_string(), true));

    // Wrong password returns -WRONGPASS (never +OK).
    assert_eq!(
        exec(&["AUTH", "wrong"], &mut p, None).0,
        "-WRONGPASS invalid username-password pair\r\n"
    );
    assert!(!p.is_authenticated());

    // Single-arg AUTH binds "default" (read-only on redis).
    assert_eq!(exec(&["AUTH", "s3cret"], &mut p, None).0, "+OK\r\n");
    assert_eq!(exec(&["GET", "k"], &mut p, None).0, "$-1\r\n");
    assert!(exec(&["SET", "k", "v"], &mut p, None)
        .0
        .starts_with("-NOPERM"));
    assert!(exec(&["DEL", "k"], &mut p, None).0.starts_with("-NOPERM"));
    assert!(exec(&["FLUSHALL"], &mut p, None).0.starts_with("-NOPERM"));

    // Two-arg AUTH switches to rw user.
    assert_eq!(exec(&["AUTH", "rw", "s3cret"], &mut p, None).0, "+OK\r\n");
    assert_eq!(exec(&["SET", "k", "v"], &mut p, None).0, "+OK\r\n");
    assert_eq!(exec(&["GET", "k"], &mut p, None).0, "$1\r\nv\r\n");
    assert_eq!(exec(&["DEL", "k"], &mut p, None).0, ":1\r\n");

    // mTLS peer_cert binds principal automatically.
    let mut cert_params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    cert_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "default");
    let kp = rcgen::KeyPair::generate().unwrap();
    let cert = cert_params.self_signed(&kp).unwrap();
    let mut cert_p = cfg.initial_principal();
    assert_eq!(
        exec(&["GET", "k"], &mut cert_p, Some(cert.der().as_ref())).0,
        "$-1\r\n"
    );
    assert_eq!(cert_p.name, "default");
}

#[test]
fn legacy_user_pass_enforced_in_resp() {
    let mut cfg = Cfg::single();
    cfg.username = Some("ops".into());
    cfg.password = Some("topsecret".into());
    assert!(cfg.requires_auth());

    let store = Store::new();
    let mut p = cfg.initial_principal();
    assert!(!p.is_authenticated());

    let exec = |parts: &[&str], princ: &mut Arc<Principal>| -> String {
        let args = parse(&req(parts)).unwrap();
        let (out, _) = execute_with_auth(
            &store,
            &args,
            AuthCtx {
                cfg: &cfg,
                principal: princ,
                peer_cert: None,
            },
        );
        String::from_utf8_lossy(&out).into_owned()
    };

    assert_eq!(
        exec(&["GET", "k"], &mut p),
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(
        exec(&["AUTH", "ops", "wrong"], &mut p),
        "-WRONGPASS invalid username-password pair\r\n"
    );
    assert!(!p.is_authenticated());
    assert_eq!(exec(&["AUTH", "ops", "topsecret"], &mut p), "+OK\r\n");
    assert!(p.is_authenticated());
    assert_eq!(exec(&["SET", "k", "v"], &mut p), "+OK\r\n");
    assert_eq!(exec(&["GET", "k"], &mut p), "$1\r\nv\r\n");
}
