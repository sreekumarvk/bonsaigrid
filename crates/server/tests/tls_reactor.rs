//! End-to-end proof that the io_uring reactor speaks TLS: a real rustls client
//! completes a TLS 1.3 handshake against the reactor (which drives the handshake
//! over io_uring and installs kTLS), then sends the `CP2` preamble + a framed
//! request inside the TLS session and reads back the dispatcher's response —
//! decrypted by the client. This exercises handshake-over-io_uring, the
//! kTLS transition, and the plaintext data path on a kTLS socket.

use protocol::fixed::write_i32_le;
use protocol::frame::{write_message, Frame, UNFRAGMENTED};
use protocol::primitives::{data_frame, string_frame};
use rustls::pki_types::ServerName;
use rustls::ClientConnection;
use security::tls;
use std::io::{Read, Write};
use std::net::TcpStream;

const MARKER: &[u8] = b"REACTOR-TLS-OK";

fn framed_request() -> Vec<u8> {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, 66048); // MapGet (any valid type; dispatcher ignores it here)
    let frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame("m"),
        data_frame(b"k"),
    ];
    write_message(&frames)
}

/// Drive a rustls client handshake to completion over a blocking stream.
fn client_handshake(conn: &mut ClientConnection, sock: &mut TcpStream) {
    loop {
        while conn.wants_write() {
            conn.write_tls(sock).expect("write_tls");
        }
        if !conn.is_handshaking() {
            break;
        }
        conn.read_tls(sock).expect("read_tls");
        conn.process_new_packets().expect("process");
    }
    while conn.wants_write() {
        conn.write_tls(sock).expect("write_tls");
    }
}

/// In `permissive` mode a PLAINTEXT client (first byte `C` of `CP2`, not the TLS
/// `0x16`) must still be served — the zero-downtime-rollout invariant.
#[test]
fn permissive_mode_serves_a_plaintext_client() {
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let server_cfg = tls::server_config(
        tls::load_certs(ck.cert.pem().as_bytes()).unwrap(),
        tls::load_private_key(ck.key_pair.serialize_pem().as_bytes()).unwrap(),
        None,
    )
    .unwrap();
    let acceptor = tls::TlsAcceptor::new(tls::TlsMode::Permissive, server_cfg);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = server::reactor::run(
            vec![listener],
            move |_msg, _conn_id, _pc: Option<&[u8]>, out: &mut Vec<u8>| {
                out.extend_from_slice(MARKER)
            },
            |_p| (404, "text/plain", "no".to_string()),
            |_cmd: &[u8], _out: &mut Vec<u8>| false,
            |_cmd: &[u8], _out: &mut Vec<u8>| false,
            |_c, _o| {},
            |_c| {},
            || {},
            Some(acceptor),
        );
    });

    // Plain TCP (no TLS): send CP2 + request, expect the marker back in clear.
    let mut sock = TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    sock.write_all(b"CP2").unwrap();
    sock.write_all(&framed_request()).unwrap();
    sock.flush().unwrap();
    let mut got = Vec::new();
    let mut buf = [0u8; 256];
    while !got.windows(MARKER.len()).any(|w| w == MARKER) {
        match sock.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => got.extend_from_slice(&buf[..n]),
        }
    }
    assert!(
        got.windows(MARKER.len()).any(|w| w == MARKER),
        "permissive mode must serve a plaintext client"
    );
}

#[test]
fn tls_client_round_trips_a_request_through_the_reactor() {
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = ck.cert.pem();
    let key_pem = ck.key_pair.serialize_pem();

    // Server-side acceptor in `required` mode.
    let server_cfg = tls::server_config(
        tls::load_certs(cert_pem.as_bytes()).unwrap(),
        tls::load_private_key(key_pem.as_bytes()).unwrap(),
        None,
    )
    .unwrap();
    let acceptor = tls::TlsAcceptor::new(tls::TlsMode::Required, server_cfg);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    // Run the reactor on its own thread; it never returns, so we detach it.
    std::thread::spawn(move || {
        let _ = server::reactor::run(
            vec![listener],
            move |_msg, _conn_id, _pc: Option<&[u8]>, out: &mut Vec<u8>| {
                // Any dispatched binary request gets the marker response.
                out.extend_from_slice(MARKER);
            },
            |_path| (404, "text/plain", "no".to_string()),
            |_cmd: &[u8], _out: &mut Vec<u8>| false,
            |_cmd: &[u8], _out: &mut Vec<u8>| false,
            |_conn_id, _out| {},
            |_conn_id| {},
            || {},
            Some(acceptor),
        );
    });

    // Client: trust the self-signed cert, connect, handshake, send inside TLS.
    let mut roots = rustls::RootCertStore::empty();
    for c in tls::load_certs(cert_pem.as_bytes()).unwrap() {
        roots.add(c).unwrap();
    }
    let client_cfg = tls::client_config(roots, None).unwrap();

    let mut sock = TcpStream::connect(addr).unwrap();
    let name = ServerName::try_from("localhost").unwrap();
    let mut conn = ClientConnection::new(client_cfg, name).unwrap();
    client_handshake(&mut conn, &mut sock);

    // Send the CP2 preamble + a framed request as TLS application data.
    conn.writer().write_all(b"CP2").unwrap();
    conn.writer().write_all(&framed_request()).unwrap();
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    sock.flush().unwrap();

    // Read the decrypted response and look for the marker.
    let mut got: Vec<u8> = Vec::new();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    while !got.windows(MARKER.len()).any(|w| w == MARKER) {
        if conn.read_tls(&mut sock).unwrap() == 0 {
            break;
        }
        conn.process_new_packets().unwrap();
        let mut buf = [0u8; 256];
        if let Ok(n) = conn.reader().read(&mut buf) {
            if n > 0 {
                got.extend_from_slice(&buf[..n]);
            }
        }
    }
    assert!(
        got.windows(MARKER.len()).any(|w| w == MARKER),
        "TLS client did not receive the reactor's response through the encrypted channel"
    );
}

#[test]
fn required_mode_rejects_plaintext_client_fail_closed() {
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let server_cfg = tls::server_config(
        tls::load_certs(ck.cert.pem().as_bytes()).unwrap(),
        tls::load_private_key(ck.key_pair.serialize_pem().as_bytes()).unwrap(),
        None,
    )
    .unwrap();
    let acceptor = tls::TlsAcceptor::new(tls::TlsMode::Required, server_cfg);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = server::reactor::run(
            vec![listener],
            move |_msg, _conn_id, _pc, out| out.extend_from_slice(MARKER),
            |_p| (200, "text/plain", "ok".to_string()),
            |_cmd, _out| false,
            |_cmd, _out| false,
            |_c, _o| {},
            |_c| {},
            || {},
            Some(acceptor),
        );
    });

    // Send plaintext CP2 + request to a TlsMode::Required listener: must fail closed.
    let mut sock = TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let _ = sock.write_all(b"CP2");
    let _ = sock.write_all(&framed_request());
    let _ = sock.flush();

    let mut got = Vec::new();
    let mut buf = [0u8; 256];
    loop {
        match sock.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => got.extend_from_slice(&buf[..n]),
        }
    }
    assert!(
        !got.windows(MARKER.len()).any(|w| w == MARKER),
        "Required mode must NEVER serve plaintext fallback"
    );
}

#[test]
fn permissive_mode_closes_broken_tls_handshake_without_plaintext_fallback() {
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let server_cfg = tls::server_config(
        tls::load_certs(ck.cert.pem().as_bytes()).unwrap(),
        tls::load_private_key(ck.key_pair.serialize_pem().as_bytes()).unwrap(),
        None,
    )
    .unwrap();
    let acceptor = tls::TlsAcceptor::new(tls::TlsMode::Permissive, server_cfg);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = server::reactor::run(
            vec![listener],
            move |_msg, _conn_id, _pc, out| out.extend_from_slice(MARKER),
            |_p| (200, "text/plain", "ok".to_string()),
            |_cmd, _out| false,
            |_cmd, _out| false,
            |_c, _o| {},
            |_c| {},
            || {},
            Some(acceptor),
        );
    });

    // Leading 0x16 triggers TLS handshake, followed by invalid TLS bytes + plaintext CP2.
    let mut sock = TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let _ = sock.write_all(&[0x16, 0x03, 0x01, 0x00, 0x05, 1, 2, 3, 4, 5]);
    let _ = sock.write_all(b"CP2");
    let _ = sock.write_all(&framed_request());
    let _ = sock.flush();

    let mut got = Vec::new();
    let mut buf = [0u8; 256];
    loop {
        match sock.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => got.extend_from_slice(&buf[..n]),
        }
    }
    assert!(
        !got.windows(MARKER.len()).any(|w| w == MARKER),
        "broken TLS handshake must close without falling back to Plain"
    );
}

#[test]
fn protocol_sniffing_and_http_64k_cap() {
    let store = std::sync::Arc::new(store::Store::new());
    let mc_store = store.clone();
    let resp_store = store.clone();
    let mc_cas = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = server::reactor::run_ex(
            vec![listener],
            server::reactor::ReactorConfig::new(
                |_msg, _cid, _pc, _out| {},
                |method, path, _auth| (200, "text/plain", format!("{method}:{path}")),
                move |cmd, _cid, _pc, out| {
                    let (r, c) = server::memcache::execute(
                        &mc_store,
                        &server::memcache::parse(cmd),
                        1_000_000,
                        &mc_cas,
                        "test",
                    );
                    out.extend_from_slice(&r);
                    c
                },
                move |cmd, _cid, _pc, out| {
                    let (r, c) = match server::resp::parse(cmd) {
                        Some(args) => server::resp::execute(&resp_store, &args),
                        None => (b"-ERR protocol error\r\n".to_vec(), false),
                    };
                    out.extend_from_slice(&r);
                    c
                },
                |_cid, _out| {},
                |_cid| {},
                || {},
            ),
        );
    });

    // 1) Uppercase inline RESP: PING and GET mykey (without HTTP/) -> RESP.
    let mut s_resp = TcpStream::connect(addr).unwrap();
    s_resp
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    s_resp.write_all(b"PING\r\nGET mykey\r\nQUIT\r\n").unwrap();
    let mut buf = Vec::new();
    s_resp.read_to_end(&mut buf).unwrap();
    assert_eq!(String::from_utf8_lossy(&buf), "+PONG\r\n$-1\r\n+OK\r\n");

    // 2) HTTP GET with / target -> Http.
    let mut s_http = TcpStream::connect(addr).unwrap();
    s_http
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    s_http
        .write_all(b"GET /hazelcast/health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut hbuf = Vec::new();
    s_http.read_to_end(&mut hbuf).unwrap();
    let hstr = String::from_utf8_lossy(&hbuf);
    assert!(hstr.contains("200 OK") && hstr.contains("GET:/hazelcast/health"));

    // 3) Lowercase Memcache -> Memcache.
    let mut s_mc = TcpStream::connect(addr).unwrap();
    s_mc.set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    s_mc.write_all(b"get mykey\r\nquit\r\n").unwrap();
    let mut mbuf = Vec::new();
    s_mc.read_to_end(&mut mbuf).unwrap();
    assert_eq!(String::from_utf8_lossy(&mbuf), "END\r\n");

    // 4) Oversize HTTP headers (> 64 KiB) -> 431 and close.
    let mut s_big = TcpStream::connect(addr).unwrap();
    s_big
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    s_big.write_all(b"GET /big HTTP/1.1\r\nX-Pad: ").unwrap();
    let pad = vec![b'a'; 70 * 1024];
    let _ = s_big.write_all(&pad);
    let _ = s_big.write_all(b"\r\n\r\n");
    let mut bbuf = Vec::new();
    let _ = s_big.read_to_end(&mut bbuf);
    assert!(
        String::from_utf8_lossy(&bbuf).starts_with("HTTP/1.1 431"),
        "expected 431 response, got {:?}",
        String::from_utf8_lossy(&bbuf)
    );
}

#[test]
fn run_ex_wakes_via_eventfd_and_calls_on_close() {
    let broker = std::sync::Arc::new(server::events::EventBroker::new((1, 1)));
    let broker_srv = broker.clone();
    let (closed_tx, closed_rx) = std::sync::mpsc::channel::<u64>();
    let (seen_tx, seen_rx) = std::sync::mpsc::channel::<u64>();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let eb = broker_srv.clone();
        let cb = broker_srv.clone();
        let _ = server::reactor::run_ex(
            vec![listener],
            server::reactor::ReactorConfig::new(
                move |_msg, conn_id, _pc, _out| {
                    let _ = seen_tx.send(conn_id);
                },
                |_m, _p, _a| (404, "text/plain", "no".to_string()),
                |_cmd, _cid, _pc, _out| false,
                |_cmd, _cid, _pc, _out| false,
                move |conn_id, out| {
                    for ev in eb.drain(conn_id) {
                        out.extend_from_slice(&ev);
                    }
                },
                move |conn_id| {
                    cb.drop_conn(conn_id);
                    let _ = closed_tx.send(conn_id);
                },
                || {},
            )
            .with_broker(Some(broker_srv)),
        );
    });

    let mut sock = TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    sock.write_all(b"CP2").unwrap();
    sock.write_all(&framed_request()).unwrap();
    sock.flush().unwrap();

    let cid = seen_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    broker.enqueue(cid, b"EVENTFD-PUSH".to_vec());

    let mut buf = [0u8; 64];
    let n = sock.read(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"EVENTFD-PUSH");

    drop(sock);
    let closed_cid = closed_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    assert_eq!(closed_cid, cid);
}

#[test]
fn auth_pool_offload_wakes_reactor_and_preserves_pipelined_order() {
    use security::credential::{bytes_to_hex, hash_password, MIN_PBKDF2_ITERATIONS};
    use std::cell::RefCell;
    use std::collections::{HashMap, VecDeque};
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};

    let salt = [3u8; 16];
    let hash = hash_password(b"pw", &salt, MIN_PBKDF2_ITERATIONS);
    let json = format!(
        r#"{{"principals":[{{"name":"default","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"permissions":[{{"resource_type":"map","name":"redis","actions":["read","put"]}}]}}]}}"#,
        bytes_to_hex(&salt),
        bytes_to_hex(&hash),
        MIN_PBKDF2_ITERATIONS,
    );
    let mut cfg = server::handlers::Cfg::single();
    cfg.security = Arc::new(security::SecurityContext::from_json(&json).unwrap());
    let cfg = Arc::new(cfg);
    let store = Arc::new(store::Store::new());
    let pool = Arc::new(server::reactor::AuthPool::new(2, 64));

    type RespAuthRes = Result<Arc<security::Principal>, &'static [u8]>;
    type DoneQueue = Arc<Mutex<VecDeque<(u64, RespAuthRes)>>>;

    struct TestRespOffload {
        pool: Arc<server::reactor::AuthPool>,
        cfg: Arc<server::handlers::Cfg>,
        conns: Rc<RefCell<HashMap<u64, Arc<security::Principal>>>>,
        done: DoneQueue,
    }
    impl server::reactor::AuthOffload for TestRespOffload {
        fn offload_binary(
            &mut self,
            _cid: u64,
            _msg: &[u8],
            _pc: Option<&[u8]>,
            _wake: &Arc<server::events::EventFd>,
        ) -> server::reactor::OffloadResult {
            server::reactor::OffloadResult::PassThrough
        }
        fn offload_memcache(
            &mut self,
            _cid: u64,
            _cmd: &[u8],
            _pc: Option<&[u8]>,
            _wake: &Arc<server::events::EventFd>,
        ) -> server::reactor::OffloadResult {
            server::reactor::OffloadResult::PassThrough
        }
        fn offload_resp(
            &mut self,
            conn_id: u64,
            cmd: &[u8],
            _pc: Option<&[u8]>,
            wake: &Arc<server::events::EventFd>,
        ) -> server::reactor::OffloadResult {
            let Some(args) = server::resp::parse(cmd) else {
                return server::reactor::OffloadResult::PassThrough;
            };
            if !args
                .first()
                .is_some_and(|v| v.eq_ignore_ascii_case(b"AUTH"))
            {
                return server::reactor::OffloadResult::PassThrough;
            }
            let cfg = self.cfg.clone();
            let done = self.done.clone();
            let wake_c = wake.clone();
            assert!(self.pool.try_spawn(Box::new(move || {
                let res = server::resp::verify_resp_auth(&cfg, &args);
                done.lock().unwrap().push_back((conn_id, res));
                wake_c.notify();
            })));
            server::reactor::OffloadResult::Submitted
        }
        fn drain_completions(&mut self, on_done: &mut dyn FnMut(u64, Vec<u8>)) {
            let mut items = Vec::new();
            items.extend(self.done.lock().unwrap().drain(..));
            for (cid, res) in items {
                match res {
                    Ok(p) => {
                        self.conns.borrow_mut().insert(cid, p);
                        on_done(cid, b"+OK\r\n".to_vec());
                    }
                    Err(e) => on_done(cid, e.to_vec()),
                }
            }
        }
    }

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let resp_conns: Rc<RefCell<HashMap<u64, Arc<security::Principal>>>> =
            Rc::new(RefCell::new(HashMap::new()));
        let init_p = cfg.initial_principal();
        let offload = TestRespOffload {
            pool,
            cfg: cfg.clone(),
            conns: resp_conns.clone(),
            done: Arc::new(Mutex::new(VecDeque::new())),
        };
        let _ = server::reactor::run_ex(
            vec![listener],
            server::reactor::ReactorConfig::new(
                |_m, _c, _pc, _o| {},
                |_m, _p, _a| (404, "text/plain", "no".to_string()),
                |_cmd, _cid, _pc, _out| false,
                move |cmd, cid, pc, out| {
                    let mut p = resp_conns
                        .borrow()
                        .get(&cid)
                        .cloned()
                        .unwrap_or_else(|| init_p.clone());
                    let (r, c) = match server::resp::parse(cmd) {
                        Some(args) => server::resp::execute_with_auth(
                            &store,
                            &args,
                            server::resp::AuthCtx {
                                cfg: &cfg,
                                principal: &mut p,
                                peer_cert: pc,
                            },
                        ),
                        None => (b"-ERR protocol error\r\n".to_vec(), false),
                    };
                    resp_conns.borrow_mut().insert(cid, p);
                    out.extend_from_slice(&r);
                    c
                },
                |_cid, _out| {},
                |_cid| {},
                || {},
            )
            .with_auth_offload(Some(Box::new(offload))),
        );
    });

    // Pipeline AUTH + SET + GET + QUIT in one write: SET/GET must wait for
    // offloaded PBKDF2 AUTH to finish, then execute with the bound principal!
    let mut sock = TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    sock.write_all(b"AUTH pw\r\nSET k ok\r\nGET k\r\nQUIT\r\n")
        .unwrap();
    let mut got = Vec::new();
    sock.read_to_end(&mut got).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&got),
        "+OK\r\n+OK\r\n$2\r\nok\r\n+OK\r\n"
    );
}

#[test]
fn tls_draining_pipelined_client_finished_plus_app_data_encrypts_reply() {
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = ck.cert.pem();
    let key_pem = ck.key_pair.serialize_pem();
    let server_cfg = tls::server_config(
        tls::load_certs(cert_pem.as_bytes()).unwrap(),
        tls::load_private_key(key_pem.as_bytes()).unwrap(),
        None,
    )
    .unwrap();
    let acceptor = tls::TlsAcceptor::new(tls::TlsMode::Required, server_cfg);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = server::reactor::run(
            vec![listener],
            move |_msg, _conn_id, _pc, out| out.extend_from_slice(MARKER),
            |_path| (404, "text/plain", "no".to_string()),
            |_cmd, _out| false,
            |_cmd, _out| false,
            |_conn_id, _out| {},
            |_conn_id| {},
            || {},
            Some(acceptor),
        );
    });

    let mut roots = rustls::RootCertStore::empty();
    for c in tls::load_certs(cert_pem.as_bytes()).unwrap() {
        roots.add(c).unwrap();
    }
    let client_cfg = tls::client_config(roots, None).unwrap();
    let mut sock = TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    let name = ServerName::try_from("localhost").unwrap();
    let mut conn = ClientConnection::new(client_cfg, name).unwrap();

    // Send ClientHello, read ServerHello..ServerFinished (do not flush ClientFinished yet).
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    while conn.is_handshaking() {
        conn.read_tls(&mut sock).unwrap();
        conn.process_new_packets().unwrap();
        if !conn.is_handshaking() {
            break;
        }
    }
    // Pipeline ClientFinished + CP2 + framed_request() into a single write burst!
    conn.writer().write_all(b"CP2").unwrap();
    conn.writer().write_all(&framed_request()).unwrap();
    let mut burst = Vec::new();
    while conn.wants_write() {
        conn.write_tls(&mut burst).unwrap();
    }
    sock.write_all(&burst).unwrap();
    sock.flush().unwrap();

    // Reply must arrive properly encrypted under kTLS (plaintext would fail TLS framing).
    let mut got = Vec::new();
    while !got.windows(MARKER.len()).any(|w| w == MARKER) {
        if conn.read_tls(&mut sock).unwrap() == 0 {
            break;
        }
        conn.process_new_packets().unwrap();
        let mut buf = [0u8; 256];
        if let Ok(n) = conn.reader().read(&mut buf) {
            if n > 0 {
                got.extend_from_slice(&buf[..n]);
            }
        }
    }
    assert!(
        got.windows(MARKER.len()).any(|w| w == MARKER),
        "pipelined ClientFinished + app request must produce encrypted reply via kTLS"
    );
}

#[test]
fn rapid_connect_disconnect_and_async_cancel_under_load() {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    let closed_ids = Arc::new(Mutex::new(HashSet::<u64>::new()));
    let closed_count = Arc::new(AtomicUsize::new(0));
    let closed_ids_srv = closed_ids.clone();
    let closed_count_srv = closed_count.clone();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = server::reactor::run_ex(
            vec![listener],
            server::reactor::ReactorConfig::new(
                |_msg, _cid, _pc, out| {
                    // Emit enough bytes to overlap OP_SEND with client disconnect.
                    out.extend_from_slice(&[b'X'; 4096]);
                },
                |_m, _p, _a| (200, "text/plain", "ok".to_string()),
                |_cmd, _cid, _pc, out| {
                    out.extend_from_slice(b"END\r\n");
                    false
                },
                |_cmd, _cid, _pc, out| {
                    out.extend_from_slice(b"+PONG\r\n");
                    false
                },
                |_cid, _out| {},
                move |conn_id| {
                    let inserted = closed_ids_srv.lock().unwrap().insert(conn_id);
                    assert!(inserted, "duplicate on_close for conn_id {conn_id}");
                    closed_count_srv.fetch_add(1, Ordering::Relaxed);
                },
                || {},
            ),
        );
    });

    const THREADS: usize = 12;
    const CONNS_PER_THREAD: usize = 40;
    let total_conns = THREADS * CONNS_PER_THREAD;

    let handles: Vec<_> = (0..THREADS)
        .map(|tid| {
            std::thread::spawn(move || {
                for i in 0..CONNS_PER_THREAD {
                    let mut sock = TcpStream::connect(addr).unwrap();
                    sock.set_read_timeout(Some(std::time::Duration::from_secs(2)))
                        .unwrap();
                    match (tid + i) % 4 {
                        0 => {
                            // Immediate disconnect while OP_RECV is armed (triggers AsyncCancel).
                            drop(sock);
                        }
                        1 => {
                            // Partial CP2 preamble + abrupt close.
                            let _ = sock.write_all(b"CP");
                            drop(sock);
                        }
                        2 => {
                            // Binary request then immediate shutdown/drop while OP_SEND may be in flight.
                            let _ = sock.write_all(b"CP2");
                            let _ = sock.write_all(&framed_request());
                            let _ = sock.shutdown(std::net::Shutdown::Both);
                        }
                        _ => {
                            // RESP PING then close.
                            let _ = sock.write_all(b"PING\r\n");
                            let mut buf = [0u8; 32];
                            let _ = sock.read(&mut buf);
                        }
                    }
                }
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while closed_count.load(Ordering::Relaxed) < total_conns {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for AsyncCancel reap: closed {} / {}",
            closed_count.load(Ordering::Relaxed),
            total_conns
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(closed_ids.lock().unwrap().len(), total_conns);

    // Also stress TlsMode::Required against rapid oversize/invalid TLS records -> fail closed.
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let server_cfg = tls::server_config(
        tls::load_certs(ck.cert.pem().as_bytes()).unwrap(),
        tls::load_private_key(ck.key_pair.serialize_pem().as_bytes()).unwrap(),
        None,
    )
    .unwrap();
    let acceptor = tls::TlsAcceptor::new(tls::TlsMode::Required, server_cfg);
    let tls_closed = Arc::new(AtomicUsize::new(0));
    let tls_closed_srv = tls_closed.clone();

    let tls_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = server::reactor::run(
            vec![tls_listener],
            move |_msg, _cid, _pc, out| out.extend_from_slice(MARKER),
            |_p| (200, "text/plain", "ok".into()),
            |_cmd, _out| false,
            |_cmd, _out| false,
            |_c, _o| {},
            move |_c| {
                tls_closed_srv.fetch_add(1, Ordering::Relaxed);
            },
            || {},
            Some(acceptor),
        );
    });

    const TLS_ATTEMPTS: usize = 32;
    let tls_handles: Vec<_> = (0..8)
        .map(|_| {
            std::thread::spawn(move || {
                for _ in 0..(TLS_ATTEMPTS / 8) {
                    let mut sock = TcpStream::connect(tls_addr).unwrap();
                    sock.set_read_timeout(Some(std::time::Duration::from_secs(2)))
                        .unwrap();
                    // Oversize TLS record header (payload 0xFFFF > MAX_TLS_RECORD_CIPHERTEXT).
                    let _ = sock.write_all(&[0x16, 0x03, 0x01, 0xFF, 0xFF]);
                    let mut buf = [0u8; 64];
                    let n = sock.read(&mut buf).unwrap_or(0);
                    assert_eq!(n, 0, "Required TLS must close without plaintext reply");
                }
            })
        })
        .collect();
    for h in tls_handles {
        h.join().unwrap();
    }
    let tls_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while tls_closed.load(Ordering::Relaxed) < TLS_ATTEMPTS {
        assert!(std::time::Instant::now() < tls_deadline);
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn userspace_tls_fallback_serves_map_put_get_when_forced() {
    use protocol::fixed::write_i64_le;
    use protocol::frame::read_message;
    use protocol::message::{correlation_id, msg_type};
    use security::Principal;
    use server::events::EventBroker;
    use server::executor::ExecutorService;
    use server::handlers::{dispatch_bytes, Cfg, DispatchCtx};
    use server::membership::{Cluster, MemberInfo};
    use server::txn::TransactionService;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::Arc;

    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = ck.cert.pem();
    let key_pem = ck.key_pair.serialize_pem();
    let server_cfg = tls::server_config(
        tls::load_certs(cert_pem.as_bytes()).unwrap(),
        tls::load_private_key(key_pem.as_bytes()).unwrap(),
        None,
    )
    .unwrap();
    let acceptor =
        tls::TlsAcceptor::new(tls::TlsMode::Required, server_cfg).with_force_userspace(true);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    std::thread::spawn(move || {
        let store = Arc::new(store::Store::new());
        let cfg = Cfg::single();
        let broker = EventBroker::new((1, 1));
        let schemas = serialization::schema::SchemaService::new();
        let cluster = Cluster::new(
            vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
            0,
            1,
        );
        let executor = ExecutorService::new();
        let txn_service = TransactionService::new();
        let jet_service = jet::executor::JetService::new();
        let principals: Rc<RefCell<HashMap<u64, Arc<Principal>>>> =
            Rc::new(RefCell::new(HashMap::new()));
        let principals_close = principals.clone();
        let default_principal = Arc::new(Principal::anonymous_full());

        let _ = server::reactor::run(
            vec![listener],
            move |msg, conn_id, peer_cert, out| {
                let mut map = principals.borrow_mut();
                let principal = map
                    .entry(conn_id)
                    .or_insert_with(|| default_principal.clone());
                let ctx = DispatchCtx {
                    store: &store,
                    cfg: &cfg,
                    broker: &broker,
                    schemas: &schemas,
                    cluster: &cluster,
                    replicator: None,
                    executor: &executor,
                    txn_service: &txn_service,
                    jet_service: &jet_service,
                };
                dispatch_bytes(msg, conn_id, &ctx, principal, peer_cert, out);
            },
            |_path| (404, "text/plain", "no".to_string()),
            |_cmd, _out| false,
            |_cmd, _out| false,
            |_conn_id, _out| {},
            move |conn_id| {
                principals_close.borrow_mut().remove(&conn_id);
            },
            || {},
            Some(acceptor),
        );
    });

    // 1) TLS 1.3 client handshake -> MapPut -> MapGet over forced userspace TLS fallback.
    let mut roots = rustls::RootCertStore::empty();
    for c in tls::load_certs(cert_pem.as_bytes()).unwrap() {
        roots.add(c).unwrap();
    }
    let client_cfg = tls::client_config(roots, None).unwrap();

    let mut sock = TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    let name = ServerName::try_from("localhost").unwrap();
    let mut conn = ClientConnection::new(client_cfg, name).unwrap();
    client_handshake(&mut conn, &mut sock);

    let read_tls_msg = |conn: &mut ClientConnection, sock: &mut TcpStream, rx_buf: &mut Vec<u8>| loop {
        if let Some(len) = protocol::frame::message_len(rx_buf) {
            let (frames, consumed) = read_message(&rx_buf[..len]).unwrap();
            rx_buf.drain(..consumed);
            return frames;
        }
        if conn.read_tls(sock).unwrap() == 0 {
            panic!("TLS stream closed before complete reply arrived");
        }
        conn.process_new_packets().unwrap();
        let mut tmp = [0u8; 4096];
        loop {
            match conn.reader().read(&mut tmp) {
                Ok(0) | Err(_) => break,
                Ok(n) => rx_buf.extend_from_slice(&tmp[..n]),
            }
        }
    };

    // Build MapPut (65792): corr=11, name="users", key=b"k1", value=b"alice".
    let mut put_hdr = vec![0u8; 32];
    write_i32_le(&mut put_hdr, 0, 65792);
    write_i64_le(&mut put_hdr, 4, 11);
    let put_req = write_message(&[
        Frame {
            flags: UNFRAGMENTED,
            content: put_hdr,
        },
        string_frame("users"),
        data_frame(b"k1"),
        data_frame(b"alice"),
    ]);

    conn.writer().write_all(b"CP2").unwrap();
    conn.writer().write_all(&put_req).unwrap();
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    sock.flush().unwrap();

    let mut rx_buf = Vec::new();
    let put_resp = read_tls_msg(&mut conn, &mut sock, &mut rx_buf);
    assert_eq!(msg_type(&put_resp), 65793);
    assert_eq!(correlation_id(&put_resp), 11);
    assert!(put_resp[1].is_null(), "initial MapPut has no old value");

    // Build MapGet (66048): corr=12, name="users", key=b"k1".
    let mut get_hdr = vec![0u8; 24];
    write_i32_le(&mut get_hdr, 0, 66048);
    write_i64_le(&mut get_hdr, 4, 12);
    let get_req = write_message(&[
        Frame {
            flags: UNFRAGMENTED,
            content: get_hdr,
        },
        string_frame("users"),
        data_frame(b"k1"),
    ]);

    conn.writer().write_all(&get_req).unwrap();
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    sock.flush().unwrap();

    let get_resp = read_tls_msg(&mut conn, &mut sock, &mut rx_buf);
    assert_eq!(msg_type(&get_resp), 66049);
    assert_eq!(correlation_id(&get_resp), 12);
    assert_eq!(get_resp[1].content, b"alice");

    // 2) Plaintext client against TlsMode::Required + forced userspace TLS must fail closed.
    let mut plain_sock = TcpStream::connect(addr).unwrap();
    plain_sock
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let _ = plain_sock.write_all(b"CP2");
    let _ = plain_sock.write_all(&get_req);
    let _ = plain_sock.flush();

    let mut plain_got = Vec::new();
    let mut buf = [0u8; 256];
    loop {
        match plain_sock.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => plain_got.extend_from_slice(&buf[..n]),
        }
    }
    assert!(
        !plain_got.windows(b"alice".len()).any(|w| w == b"alice"),
        "Required mode on forced userspace TLS must reject plaintext fail-closed"
    );
}

#[test]
fn userspace_tls_fallback_serves_large_map_put_get_when_forced() {
    use protocol::fixed::write_i64_le;
    use protocol::frame::read_message;
    use protocol::message::{correlation_id, msg_type};
    use security::Principal;
    use server::events::EventBroker;
    use server::executor::ExecutorService;
    use server::handlers::{dispatch_bytes, Cfg, DispatchCtx};
    use server::membership::{Cluster, MemberInfo};
    use server::txn::TransactionService;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::Arc;

    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = ck.cert.pem();
    let key_pem = ck.key_pair.serialize_pem();
    let server_cfg = tls::server_config(
        tls::load_certs(cert_pem.as_bytes()).unwrap(),
        tls::load_private_key(key_pem.as_bytes()).unwrap(),
        None,
    )
    .unwrap();
    let acceptor =
        tls::TlsAcceptor::new(tls::TlsMode::Required, server_cfg).with_force_userspace(true);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    std::thread::spawn(move || {
        let store = Arc::new(store::Store::new());
        let cfg = Cfg::single();
        let broker = EventBroker::new((1, 1));
        let schemas = serialization::schema::SchemaService::new();
        let cluster = Cluster::new(
            vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
            0,
            1,
        );
        let executor = ExecutorService::new();
        let txn_service = TransactionService::new();
        let jet_service = jet::executor::JetService::new();
        let principals: Rc<RefCell<HashMap<u64, Arc<Principal>>>> =
            Rc::new(RefCell::new(HashMap::new()));
        let principals_close = principals.clone();
        let default_principal = Arc::new(Principal::anonymous_full());

        let _ = server::reactor::run(
            vec![listener],
            move |msg, conn_id, peer_cert, out| {
                let mut map = principals.borrow_mut();
                let principal = map
                    .entry(conn_id)
                    .or_insert_with(|| default_principal.clone());
                let ctx = DispatchCtx {
                    store: &store,
                    cfg: &cfg,
                    broker: &broker,
                    schemas: &schemas,
                    cluster: &cluster,
                    replicator: None,
                    executor: &executor,
                    txn_service: &txn_service,
                    jet_service: &jet_service,
                };
                dispatch_bytes(msg, conn_id, &ctx, principal, peer_cert, out);
            },
            |_path| (404, "text/plain", "no".to_string()),
            |_cmd, _out| false,
            |_cmd, _out| false,
            |_conn_id, _out| {},
            move |conn_id| {
                principals_close.borrow_mut().remove(&conn_id);
            },
            || {},
            Some(acceptor),
        );
    });

    let mut roots = rustls::RootCertStore::empty();
    for c in tls::load_certs(cert_pem.as_bytes()).unwrap() {
        roots.add(c).unwrap();
    }
    let client_cfg = tls::client_config(roots, None).unwrap();

    let mut sock = TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    let name = ServerName::try_from("localhost").unwrap();
    let mut conn = ClientConnection::new(client_cfg, name).unwrap();
    client_handshake(&mut conn, &mut sock);

    let read_tls_msg = |conn: &mut ClientConnection, sock: &mut TcpStream, rx_buf: &mut Vec<u8>| loop {
        if let Some(len) = protocol::frame::message_len(rx_buf) {
            let (frames, consumed) = read_message(&rx_buf[..len]).unwrap();
            rx_buf.drain(..consumed);
            return frames;
        }
        if conn.read_tls(sock).unwrap() == 0 {
            panic!("TLS stream closed before complete reply arrived");
        }
        conn.process_new_packets().unwrap();
        let mut tmp = [0u8; 4096];
        loop {
            match conn.reader().read(&mut tmp) {
                Ok(0) | Err(_) => break,
                Ok(n) => rx_buf.extend_from_slice(&tmp[..n]),
            }
        }
    };

    // 20 KiB value exercises multi-record (> 4,096 B / > 16 KiB) userspace TLS
    // decryption on MapPut and multi-record encryption on MapGet response.
    let large_val: Vec<u8> = (0..(20 * 1024))
        .map(|i| ((i * 17 + 3) & 0xff) as u8)
        .collect();

    let mut put_hdr = vec![0u8; 32];
    write_i32_le(&mut put_hdr, 0, 65792);
    write_i64_le(&mut put_hdr, 4, 21);
    let put_req = write_message(&[
        Frame {
            flags: UNFRAGMENTED,
            content: put_hdr,
        },
        string_frame("users"),
        data_frame(b"large-k"),
        data_frame(&large_val),
    ]);

    conn.writer().write_all(b"CP2").unwrap();
    conn.writer().write_all(&put_req).unwrap();
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    sock.flush().unwrap();

    let mut rx_buf = Vec::new();
    let put_resp = read_tls_msg(&mut conn, &mut sock, &mut rx_buf);
    assert_eq!(msg_type(&put_resp), 65793);
    assert_eq!(correlation_id(&put_resp), 21);
    assert!(put_resp[1].is_null());

    let mut get_hdr = vec![0u8; 24];
    write_i32_le(&mut get_hdr, 0, 66048);
    write_i64_le(&mut get_hdr, 4, 22);
    let get_req = write_message(&[
        Frame {
            flags: UNFRAGMENTED,
            content: get_hdr,
        },
        string_frame("users"),
        data_frame(b"large-k"),
    ]);

    conn.writer().write_all(&get_req).unwrap();
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    sock.flush().unwrap();

    let get_resp = read_tls_msg(&mut conn, &mut sock, &mut rx_buf);
    assert_eq!(msg_type(&get_resp), 66049);
    assert_eq!(correlation_id(&get_resp), 22);
    assert_eq!(
        get_resp[1].content, large_val,
        "20 KiB MapGet payload must round-trip cleanly over forced userspace TLS"
    );
}
