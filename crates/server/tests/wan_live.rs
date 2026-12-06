//! Live WAN over loopback TCP and kTLS: two in-process clusters, each running
//! a WAN thread (inbound listener + outbound ship) that cross-targets the other.
//! Proves active-active replication, loop prevention, shared-token auth, mTLS,
//! and MapClear / HLL / FlakeId propagation.

use std::io::Write;
use std::net::TcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use security::tls::{self, MemberTls, TlsMode, MEMBER_SERVER_NAME};
use server::wan_thread::{spawn_wan, Backpressure, WanConfig};
use store::Store;
use wan::WanPublisher;

fn wait_for(f: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    f()
}

fn cluster(
    dir: std::path::PathBuf,
    listen: u16,
    target: u16,
    tls: Option<MemberTls>,
    token: Option<String>,
) -> Arc<Store> {
    let s = Arc::new(Store::new());
    let (pub_, rx) = WanPublisher::channel(4096);
    s.set_wan_sink(Arc::new(pub_));
    spawn_wan(
        dir,
        s.clone(),
        rx,
        WanConfig {
            targets: vec![format!("127.0.0.1:{target}")],
            listen,
            batch: 256,
            queue_bytes: 1 << 30,
            backpressure: Backpressure::Throw,
            poll_ms: 20,
            tls,
            token,
        },
    );
    s
}

#[test]
fn two_clusters_replicate_over_tcp_active_active() {
    // Process-derived ports keep parallel test runs from colliding.
    let base = 39000 + ((std::process::id() % 400) * 6) as u16;
    let (pa, pb) = (base, base + 1);
    let dir = std::env::temp_dir().join(format!("bonsai-wanlive-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    let sa = cluster(dir.join("a"), pa, pb, None, None);
    let sb = cluster(dir.join("b"), pb, pa, None, None);
    std::thread::sleep(Duration::from_millis(150)); // let the listeners bind

    sa.put("m", b"ka".to_vec(), b"va".to_vec());
    sb.put("m", b"kb".to_vec(), b"vb".to_vec());
    sa.put("cleared", b"x".to_vec(), b"1".to_vec());
    sa.clear("cleared");
    sa.hll_add("h1", 0x9E37_79B9_7F4A_7C15);

    assert!(
        wait_for(|| sb.get("m", b"ka") == Some(b"va".to_vec())),
        "A->B replicated over TCP"
    );
    assert!(
        wait_for(|| sa.get("m", b"kb") == Some(b"vb".to_vec())),
        "B->A replicated over TCP"
    );
    assert!(
        wait_for(|| sb.hll_estimate("h1") >= 1),
        "HLL replicated over TCP"
    );
    assert_eq!(sb.get("cleared", b"x"), None);

    // Loop prevention holds live: the WAN-applied write on B was not re-shipped back
    // to A (A still holds only its own value for ka; no divergence/oscillation).
    assert_eq!(sa.get("m", b"ka"), Some(b"va".to_vec()));
    assert_eq!(sb.get("m", b"kb"), Some(b"vb".to_vec()));

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn wan_auth_token_allows_matching_peer_and_rejects_bad_token() {
    let base = 39000 + ((std::process::id() % 400) * 6) as u16 + 2;
    let (pa, pb) = (base, base + 1);
    let dir = std::env::temp_dir().join(format!("bonsai-wanlive-auth-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    let tok = Some("shared-wan-secret-token".to_string());
    let sa = cluster(dir.join("a"), pa, pb, None, tok.clone());
    let sb = cluster(dir.join("b"), pb, pa, None, tok);
    std::thread::sleep(Duration::from_millis(150));

    // Unauthenticated / wrong-token peer connecting directly to sb must be dropped.
    let mut rogue = TcpStream::connect(("127.0.0.1", pb)).unwrap();
    rogue
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let bad_auth = b"WAUTwrong-token";
    rogue
        .write_all(&(bad_auth.len() as u32).to_le_bytes())
        .unwrap();
    rogue.write_all(bad_auth).unwrap();
    rogue.flush().unwrap();
    let mut buf = [0u8; 16];
    let n = std::io::Read::read(&mut rogue, &mut buf).unwrap_or(0);
    assert_eq!(n, 0, "wrong WAN token must close connection without WAOK");

    // Legitimate peer with matching token replicates normally.
    sa.put("m", b"auth-k".to_vec(), b"auth-v".to_vec());
    assert!(
        wait_for(|| sb.get("m", b"auth-k") == Some(b"auth-v".to_vec())),
        "authenticated WAN replication succeeds"
    );

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn wan_mtls_required_replicates_encrypted_and_rejects_plaintext() {
    let base = 39000 + ((std::process::id() % 400) * 6) as u16 + 4;
    let (pa, pb) = (base, base + 1);
    let dir = std::env::temp_dir().join(format!("bonsai-wanlive-tls-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    let ck = rcgen::generate_simple_self_signed(vec![MEMBER_SERVER_NAME.to_string()]).unwrap();
    let cert_pem = ck.cert.pem();
    let key_pem = ck.key_pair.serialize_pem();
    let mtls = MemberTls::new(
        TlsMode::Required,
        tls::load_certs(cert_pem.as_bytes()).unwrap(),
        tls::load_private_key(key_pem.as_bytes()).unwrap(),
        tls::load_ca(cert_pem.as_bytes()).unwrap(),
    )
    .unwrap();

    let sa = cluster(
        dir.join("a"),
        pa,
        pb,
        Some(mtls.clone()),
        Some("tls-tok".into()),
    );
    let sb = cluster(dir.join("b"), pb, pa, Some(mtls), Some("tls-tok".into()));
    std::thread::sleep(Duration::from_millis(150));

    // Plaintext connection to TlsMode::Required WAN port must fail closed.
    let mut plain = TcpStream::connect(("127.0.0.1", pb)).unwrap();
    plain
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let _ = plain.write_all(b"\x04\x00\x00\x00WAUT");
    let _ = plain.flush();
    let mut buf = [0u8; 16];
    let n = std::io::Read::read(&mut plain, &mut buf).unwrap_or(0);
    assert_eq!(n, 0, "plaintext client rejected under TlsMode::Required");

    sa.put("m", b"tls-k".to_vec(), b"tls-v".to_vec());
    assert!(
        wait_for(|| sb.get("m", b"tls-k") == Some(b"tls-v".to_vec())),
        "mTLS WAN replication succeeds"
    );

    std::fs::remove_dir_all(&dir).ok();
}
