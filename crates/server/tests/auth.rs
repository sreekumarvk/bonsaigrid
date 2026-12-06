//! Phase 3 authentication hardening: a ClientAuthentication carrying valid
//! hashed credentials binds the connection's principal (so subsequent ops use
//! its grants); wrong credentials do not; and with no security config, anyone is
//! the full anonymous principal (back-compat).

use protocol::fixed::{read_i32_le, read_uuid, write_i32_le, write_uuid};
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::msg_type;
use protocol::primitives::{data_frame, null_frame, string_frame};
use security::credential::{bytes_to_hex, hash_password, DEFAULT_ITERATIONS};
use security::{Principal, SecurityContext};
use server::events::EventBroker;
use server::handlers::{dispatch_bytes, Cfg, DispatchCtx};
use server::membership::{Cluster, MemberInfo};
use std::sync::Arc;
use store::Store;

const ACCESS_CONTROL_CLASS: &[u8] = b"java.security.AccessControlException";

fn cluster() -> Cluster {
    Cluster::new(
        vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
        0,
        1,
    )
}

fn build_auth_msg(cluster: &str, user: Option<&str>, pass: Option<&str>) -> Vec<u8> {
    let mut c = vec![0u8; 40]; // fixed fields incl. serializationVersion@33, routingMode@34
    write_i32_le(&mut c, 0, 256); // ClientAuthentication
    let frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(cluster),
        user.map(string_frame).unwrap_or_else(null_frame),
        pass.map(string_frame).unwrap_or_else(null_frame),
        string_frame("rust-test"), // clientType
    ];
    write_message(&frames)
}

fn build_put_msg(name: &str, key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut c = vec![0u8; 32];
    write_i32_le(&mut c, 0, 65792); // MapPut
    let frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(name),
        data_frame(key),
        data_frame(value),
    ];
    write_message(&frames)
}

/// A security context with one principal `app` (password "s3cret") holding
/// read+put on `orders*`.
fn secured_context() -> SecurityContext {
    let salt = [8u8; 16];
    let hash = hash_password(b"s3cret", &salt, DEFAULT_ITERATIONS);
    let json = format!(
        r#"{{"principals":[{{"name":"app",
            "credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},
            "permissions":[{{"resource_type":"map","name":"orders*","actions":["read","put"]}}]}}]}}"#,
        bytes_to_hex(&salt),
        bytes_to_hex(&hash),
        DEFAULT_ITERATIONS
    );
    SecurityContext::from_json(&json).unwrap()
}

fn cfg_with(security: SecurityContext) -> Cfg {
    let mut cfg = Cfg::single();
    cfg.cluster_name = "dev".into();
    cfg.security = Arc::new(security);
    cfg
}

/// Drive a sequence of messages on one "connection" (shared principal handle),
/// returning the response bytes of the final message.
fn session(cfg: &Cfg, principal: &mut Arc<Principal>, msgs: &[Vec<u8>]) -> Vec<u8> {
    let store = Store::new();
    let broker = EventBroker::new((1, 1));
    let schemas = serialization::schema::SchemaService::new();
    let cl = cluster();
    let executor = server::executor::ExecutorService::new();
    let txn = server::txn::TransactionService::new();
    let jet = jet::executor::JetService::new();
    let ctx = DispatchCtx {
        store: &store,
        cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cl,
        replicator: None,
        executor: &executor,
        txn_service: &txn,
        jet_service: &jet,
    };
    let mut out = Vec::new();
    for msg in msgs {
        out.clear();
        dispatch_bytes(msg, 1, &ctx, principal, None, &mut out);
    }
    out
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

#[test]
fn correct_auth_binds_principal_and_grants_apply() {
    let cfg = cfg_with(secured_context());
    let mut principal = cfg.security.anonymous(); // starts unauthenticated (deny-all)
                                                  // Authenticate, then PUT on a granted map.
    let out = session(
        &cfg,
        &mut principal,
        &[
            build_auth_msg("dev", Some("app"), Some("s3cret")),
            build_put_msg("orders1", b"k", b"v"),
        ],
    );
    assert_eq!(principal.name, "app", "principal must be bound after auth");
    assert!(
        !contains(&out, ACCESS_CONTROL_CLASS),
        "granted PUT after auth must succeed"
    );
}

#[test]
fn authenticated_principal_still_denied_outside_grant() {
    let cfg = cfg_with(secured_context());
    let mut principal = cfg.security.anonymous();
    // Authenticated as `app` (orders* only), then PUT on a non-granted map.
    let out = session(
        &cfg,
        &mut principal,
        &[
            build_auth_msg("dev", Some("app"), Some("s3cret")),
            build_put_msg("secrets1", b"k", b"v"),
        ],
    );
    assert_eq!(principal.name, "app");
    assert!(
        contains(&out, ACCESS_CONTROL_CLASS),
        "PUT outside the principal's grant must be denied"
    );
}

#[test]
fn wrong_password_does_not_bind_principal() {
    let cfg = cfg_with(secured_context());
    let mut principal = cfg.security.anonymous();
    let out = session(
        &cfg,
        &mut principal,
        &[
            build_auth_msg("dev", Some("app"), Some("WRONG")),
            build_put_msg("orders1", b"k", b"v"),
        ],
    );
    assert_ne!(principal.name, "app", "wrong password must not bind app");
    assert!(
        contains(&out, ACCESS_CONTROL_CLASS),
        "unauthenticated principal must be denied the PUT"
    );
}

#[test]
fn no_security_config_is_anonymous_full() {
    // open() context: no auth required, anonymous is full-grant (back-compat).
    let cfg = cfg_with(SecurityContext::open());
    let mut principal = cfg.security.anonymous();
    let out = session(
        &cfg,
        &mut principal,
        &[
            build_auth_msg("dev", None, None),
            build_put_msg("anything", b"k", b"v"),
        ],
    );
    assert!(
        !contains(&out, ACCESS_CONTROL_CLASS),
        "with no security config, all ops are allowed"
    );
}

fn build_auth_msg_with_uuid(
    msg_type_id: i32,
    cluster: &str,
    uuid: (i64, i64),
    frames_after_cluster: Vec<Frame>,
) -> Vec<u8> {
    let mut c = vec![0u8; 40];
    write_i32_le(&mut c, 0, msg_type_id);
    write_uuid(&mut c, 16, Some(uuid));
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(cluster),
    ];
    frames.extend(frames_after_cluster);
    write_message(&frames)
}

fn build_tpc_auth_msg(uuid: (i64, i64), token: Option<&[u8]>) -> Vec<u8> {
    let mut c = vec![0u8; 33];
    write_i32_le(&mut c, 0, 5632); // ClientTpcAuthentication
    write_uuid(&mut c, 16, Some(uuid));
    let mut frames = vec![Frame {
        flags: UNFRAGMENTED,
        content: c,
    }];
    if let Some(tok) = token {
        frames.push(Frame {
            flags: 0,
            content: tok.to_vec(),
        });
    }
    write_message(&frames)
}

#[test]
fn legacy_username_password_requires_auth_and_rejects_unauthenticated() {
    let mut cfg = Cfg::single();
    cfg.username = Some("admin".into());
    cfg.password = Some("s3cret".into());
    assert!(cfg.requires_auth());

    let mut principal = cfg.initial_principal();
    assert!(!principal.is_authenticated());

    // Unauthenticated PUT must be rejected.
    let out = session(
        &cfg,
        &mut principal,
        &[build_put_msg("orders1", b"k", b"v")],
    );
    assert!(contains(&out, ACCESS_CONTROL_CLASS));

    // None / empty / wrong password must be rejected.
    for (u, p) in [
        (None, None),
        (Some("admin"), None),
        (Some("admin"), Some("")),
        (Some("admin"), Some("wrong")),
        (Some("other"), Some("s3cret")),
    ] {
        let out = session(
            &cfg,
            &mut principal,
            &[
                build_auth_msg("dev", u, p),
                build_put_msg("orders1", b"k", b"v"),
            ],
        );
        assert!(
            !principal.is_authenticated(),
            "bad legacy creds ({u:?}) must not bind"
        );
        assert!(contains(&out, ACCESS_CONTROL_CLASS));
    }

    // Exact non-empty credential match binds admin principal.
    let out = session(
        &cfg,
        &mut principal,
        &[
            build_auth_msg("dev", Some("admin"), Some("s3cret")),
            build_put_msg("orders1", b"k", b"v"),
        ],
    );
    assert!(principal.is_authenticated());
    assert!(principal.is_admin);
    assert!(!contains(&out, ACCESS_CONTROL_CLASS));
}

#[test]
fn failed_auth_does_not_leak_topology_or_tpc_token() {
    let mut cfg = cfg_with(secured_context());
    cfg.tpc_ports = vec![12001, 12002];
    let mut principal = cfg.initial_principal();
    let out = session(
        &cfg,
        &mut principal,
        &[build_auth_msg("dev", Some("app"), Some("WRONG"))],
    );
    let (frames, _) = read_message(&out).expect("valid auth failure frame");
    assert_eq!(msg_type(&frames), 257);
    assert_eq!(
        frames[0].content[13], 1,
        "status must be CREDENTIALS_FAILED"
    );
    assert_eq!(read_uuid(&frames[0].content, 14), Some((0, 0)));
    assert_eq!(
        read_i32_le(&frames[0].content, 32),
        0,
        "partition_count must be 0"
    );
    assert_eq!(read_uuid(&frames[0].content, 36), Some((0, 0)));
    assert!(
        !contains(&out, &cfg.tpc_token),
        "failed auth must never leak real tpc_token"
    );
    assert!(
        !contains(&out, b"127.0.0.1"),
        "failed auth must never leak member host"
    );
    assert!(
        !contains(&out, b"5.8.0"),
        "failed auth must never leak server version"
    );
}

#[test]
fn tpc_authentication_verifies_token_and_binds_session_principal() {
    let mut cfg = cfg_with(secured_context());
    cfg.tpc_ports = vec![12001];
    let client_uuid = (42, 99);

    // Main connection authenticates as restricted `app` (orders* only).
    let mut main_principal = cfg.initial_principal();
    let auth_msg = build_auth_msg_with_uuid(
        256,
        "dev",
        client_uuid,
        vec![
            string_frame("app"),
            string_frame("s3cret"),
            string_frame("rust-test"),
        ],
    );
    let auth_out = session(&cfg, &mut main_principal, &[auth_msg]);
    assert!(contains(&auth_out, &cfg.tpc_token));

    // TPC connection with wrong or missing token is rejected.
    let mut bad_tpc = cfg.initial_principal();
    let out_wrong = session(
        &cfg,
        &mut bad_tpc,
        &[build_tpc_auth_msg(client_uuid, Some(&[0xAAu8; 16]))],
    );
    assert!(contains(&out_wrong, ACCESS_CONTROL_CLASS));
    assert!(!bad_tpc.is_authenticated());

    let out_missing = session(&cfg, &mut bad_tpc, &[build_tpc_auth_msg(client_uuid, None)]);
    assert!(contains(&out_missing, ACCESS_CONTROL_CLASS));

    // TPC connection with valid token + matching client_uuid inherits `app`'s restricted grants.
    let mut tpc_principal = cfg.initial_principal();
    let out_ok = session(
        &cfg,
        &mut tpc_principal,
        &[
            build_tpc_auth_msg(client_uuid, Some(&cfg.tpc_token)),
            build_put_msg("orders1", b"k", b"v"),
        ],
    );
    assert_eq!(tpc_principal.name, "app");
    assert!(!contains(&out_ok, ACCESS_CONTROL_CLASS));

    let out_denied = session(
        &cfg,
        &mut tpc_principal,
        &[build_put_msg("secrets1", b"k", b"v")],
    );
    assert!(contains(&out_denied, ACCESS_CONTROL_CLASS));

    // Unknown client_uuid with valid token must NOT escalate to admin.
    let mut spoof_principal = cfg.initial_principal();
    let out_spoof = session(
        &cfg,
        &mut spoof_principal,
        &[
            build_tpc_auth_msg((999, 999), Some(&cfg.tpc_token)),
            build_put_msg("orders1", b"k", b"v"),
        ],
    );
    assert!(!spoof_principal.is_admin);
    assert!(contains(&out_spoof, ACCESS_CONTROL_CLASS));
}

#[test]
fn client_authentication_custom_verifies_and_fails_closed() {
    let cfg = cfg_with(secured_context());
    let mut principal = cfg.initial_principal();

    let bad_custom = build_auth_msg_with_uuid(
        512,
        "dev",
        (7, 7),
        vec![
            Frame {
                flags: 0,
                content: b"app:WRONG".to_vec(),
            },
            string_frame("rust-test"),
        ],
    );
    let out = session(&cfg, &mut principal, &[bad_custom]);
    let (frames, _) = read_message(&out).unwrap();
    assert_eq!(msg_type(&frames), 513);
    assert_eq!(frames[0].content[13], 1);
    assert!(!principal.is_authenticated());

    let ok_custom = build_auth_msg_with_uuid(
        512,
        "dev",
        (7, 8),
        vec![
            Frame {
                flags: 0,
                content: b"app:s3cret".to_vec(),
            },
            string_frame("rust-test"),
        ],
    );
    let out = session(
        &cfg,
        &mut principal,
        &[ok_custom, build_put_msg("orders1", b"k", b"v")],
    );
    assert_eq!(principal.name, "app");
    assert!(!contains(&out, ACCESS_CONTROL_CLASS));
}

#[test]
fn client_cert_as_principal_resolves_subject_cn() {
    let cfg = cfg_with(secured_context());
    let kp = rcgen::KeyPair::generate().unwrap();

    let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "app");
    let cert_app = params.self_signed(&kp).unwrap();

    let mut rogue_params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    rogue_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "rogue");
    let cert_rogue = rogue_params.self_signed(&kp).unwrap();

    let store = Store::new();
    let broker = EventBroker::new((1, 1));
    let schemas = serialization::schema::SchemaService::new();
    let cl = cluster();
    let executor = server::executor::ExecutorService::new();
    let txn = server::txn::TransactionService::new();
    let jet = jet::executor::JetService::new();
    let ctx = DispatchCtx {
        store: &store,
        cfg: &cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cl,
        replicator: None,
        executor: &executor,
        txn_service: &txn,
        jet_service: &jet,
    };

    // Valid mTLS cert with no password authenticates as `app`.
    let mut principal = cfg.initial_principal();
    let mut out = Vec::new();
    dispatch_bytes(
        &build_auth_msg("dev", None, None),
        1,
        &ctx,
        &mut principal,
        Some(cert_app.der().as_ref()),
        &mut out,
    );
    assert_eq!(principal.name, "app");
    let (frames, _) = read_message(&out).unwrap();
    assert_eq!(frames[0].content[13], 0);

    // Explicit wrong password must NOT fall back to peer_cert.
    let mut p2 = cfg.initial_principal();
    out.clear();
    dispatch_bytes(
        &build_auth_msg("dev", Some("app"), Some("WRONG")),
        2,
        &ctx,
        &mut p2,
        Some(cert_app.der().as_ref()),
        &mut out,
    );
    assert!(!p2.is_authenticated());
    let (frames, _) = read_message(&out).unwrap();
    assert_eq!(frames[0].content[13], 1);

    // Unknown cert CN must fail.
    let mut p3 = cfg.initial_principal();
    out.clear();
    dispatch_bytes(
        &build_auth_msg("dev", None, None),
        3,
        &ctx,
        &mut p3,
        Some(cert_rogue.der().as_ref()),
        &mut out,
    );
    assert!(!p3.is_authenticated());
    let (frames, _) = read_message(&out).unwrap();
    assert_eq!(frames[0].content[13], 1);
}

#[test]
fn bonsai_user_without_password_fails_closed() {
    let mut cfg = Cfg::single();
    cfg.username = Some("admin".into());
    cfg.password = None;
    assert!(cfg.requires_auth());

    let mut p = cfg.initial_principal();
    assert!(!p.is_authenticated());

    for (u, pass) in [
        (None, None),
        (Some("admin"), None),
        (Some("admin"), Some("")),
        (Some("admin"), Some("anything")),
    ] {
        let out = session(
            &cfg,
            &mut p,
            &[
                build_auth_msg("dev", u, pass),
                build_put_msg("orders1", b"k", b"v"),
            ],
        );
        assert!(!p.is_authenticated());
        assert!(contains(&out, ACCESS_CONTROL_CLASS));
    }
}

#[test]
fn tpc_authentication_rejects_zero_token() {
    let mut cfg = cfg_with(secured_context());
    cfg.tpc_ports = vec![12001];
    let mut p = cfg.initial_principal();
    let out = session(
        &cfg,
        &mut p,
        &[
            build_tpc_auth_msg((1, 2), Some(&[0u8; 16])),
            build_put_msg("orders1", b"k", b"v"),
        ],
    );
    assert!(!p.is_authenticated());
    assert!(contains(&out, ACCESS_CONTROL_CLASS));
}
