//! RBAC enforcement in the dispatch path: a read-only principal may GET but not
//! PUT; an admin may do both; an unmapped op is default-denied for non-admins.
//! Denials come back as a Hazelcast `AccessControlException` frame.

use protocol::fixed::write_i32_le;
use protocol::frame::{write_message, Frame, UNFRAGMENTED};
use protocol::primitives::{data_frame, string_frame};
use security::optable::*;
use security::permission::{Action, ActionSet, Permission, ResourceType};
use security::Principal;
use server::events::EventBroker;
use server::handlers::{dispatch_bytes, Cfg, DispatchCtx};
use server::membership::{Cluster, MemberInfo};
use store::Store;

const ACCESS_CONTROL_CLASS: &[u8] = b"java.security.AccessControlException";

fn build_msg(msg_type: i32, name: &str, key: &[u8], value: Option<&[u8]>) -> Vec<u8> {
    let mut c = vec![0u8; 32]; // room for type@0, corr@4, partition@12, threadId@16, ttl@24
    write_i32_le(&mut c, 0, msg_type);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(name),
        data_frame(key),
    ];
    if let Some(v) = value {
        frames.push(data_frame(v));
    }
    write_message(&frames)
}

fn cluster() -> Cluster {
    Cluster::new(
        vec![MemberInfo::new((1, 1), "127.0.0.1".into(), 5701, 7701, 0)],
        0,
        1,
    )
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// Run one op through dispatch as `principal`, returning the response bytes.
fn run(principal: Principal, msg: &[u8]) -> Vec<u8> {
    let store = Store::new();
    store.put("orders1", b"k".to_vec(), b"value".to_vec());
    let cfg = Cfg::single();
    let broker = EventBroker::new((1, 1));
    let schemas = serialization::schema::SchemaService::new();
    let cl = cluster();
    let mut principal = std::sync::Arc::new(principal);
    let executor = server::executor::ExecutorService::new();
    let txn_service = server::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();
    let ctx = DispatchCtx {
        store: &store,
        cfg: &cfg,
        broker: &broker,
        schemas: &schemas,
        cluster: &cl,
        replicator: None,
        executor: &executor,
        txn_service: &txn_service,
        jet_service: &jet_service,
    };
    let mut out = Vec::new();
    dispatch_bytes(msg, 1, &ctx, &mut principal, None, &mut out);
    out
}

fn read_only_on_orders() -> Principal {
    Principal {
        name: "app".into(),
        grants: vec![Permission {
            resource_type: ResourceType::Map,
            name: "orders*".into(),
            actions: ActionSet::of(Action::Read),
        }],
        is_admin: false,
    }
}

#[test]
fn read_only_principal_can_get() {
    let out = run(
        read_only_on_orders(),
        &build_msg(66048, "orders1", b"k", None),
    );
    assert!(contains(&out, b"value"), "GET should return the value");
    assert!(
        !contains(&out, ACCESS_CONTROL_CLASS),
        "GET must not be denied"
    );
}

#[test]
fn read_only_principal_cannot_put() {
    let out = run(
        read_only_on_orders(),
        &build_msg(65792, "orders1", b"k", Some(b"v2")),
    );
    assert!(
        contains(&out, ACCESS_CONTROL_CLASS),
        "PUT by a read-only principal must be denied with AccessControlException"
    );
}

#[test]
fn read_only_principal_cannot_get_ungranted_map() {
    // "cart1" is not covered by the "orders*" grant → denied even for a read.
    let out = run(
        read_only_on_orders(),
        &build_msg(66048, "cart1", b"k", None),
    );
    assert!(
        contains(&out, ACCESS_CONTROL_CLASS),
        "GET on a non-granted map must be denied"
    );
}

#[test]
fn admin_principal_can_put() {
    let admin = Principal::anonymous_full(); // is_admin = true
    let out = run(admin, &build_msg(65792, "orders1", b"k", Some(b"v2")));
    assert!(
        !contains(&out, ACCESS_CONTROL_CLASS),
        "admin PUT must be allowed"
    );
}

#[test]
fn non_admin_denied_admin_only_op() {
    // MCGetTimedMemberState (2099968) is AdminOnly.
    let out = run(read_only_on_orders(), &build_msg(2099968, "x", b"", None));
    assert!(
        contains(&out, ACCESS_CONTROL_CLASS),
        "AdminOnly op must be denied for a non-admin principal"
    );
}

fn build_create_proxy_msg(name: &str, service_name: &str) -> Vec<u8> {
    let mut c = vec![0u8; 16];
    write_i32_le(&mut c, 0, OP_CLIENT_CREATE_PROXY);
    write_message(&[
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(name),
        string_frame(service_name),
    ])
}

fn build_sql_msg(sql: &str) -> Vec<u8> {
    write_message(&codecs::sql::encode_execute_request(sql, [1u8; 32], 10))
}

#[test]
fn create_proxy_authorizes_using_service_name_and_fails_closed() {
    let p = Principal {
        name: "creator".into(),
        grants: vec![Permission {
            resource_type: ResourceType::Map,
            name: "orders*".into(),
            actions: ActionSet::of(Action::Create),
        }],
        is_admin: false,
    };

    assert!(!contains(
        &run(
            p.clone(),
            &build_create_proxy_msg("orders1", "hz:impl:mapService")
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(
            p.clone(),
            &build_create_proxy_msg("secrets1", "hz:impl:mapService")
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(
            p.clone(),
            &build_create_proxy_msg("orders1", "hz:impl:queueService")
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(
            p,
            &build_create_proxy_msg("orders1", "hz:impl:unknownService")
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(
            Principal::unauthenticated(),
            &build_create_proxy_msg("orders1", "hz:impl:mapService")
        ),
        ACCESS_CONTROL_CLASS
    ));
}

#[test]
fn sql_rbac_checks_ast_tables_and_denies_malformed_sql() {
    let sql_actions = ActionSet::of(Action::Read)
        .with(Action::Put)
        .with(Action::Create);
    let orders_actions = ActionSet::of(Action::Read).with(Action::Put);

    let sql_user = Principal {
        name: "sql_app".into(),
        grants: vec![
            Permission {
                resource_type: ResourceType::Sql,
                name: "*".into(),
                actions: sql_actions,
            },
            Permission {
                resource_type: ResourceType::Map,
                name: "orders*".into(),
                actions: orders_actions,
            },
            Permission {
                resource_type: ResourceType::Map,
                name: "users*".into(),
                actions: ActionSet::of(Action::Read),
            },
        ],
        is_admin: false,
    };

    assert!(!contains(
        &run(sql_user.clone(), &build_sql_msg("SELECT * FROM orders1")),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(sql_user.clone(), &build_sql_msg("SELECT * FROM secrets1")),
        ACCESS_CONTROL_CLASS
    ));
    assert!(!contains(
        &run(
            sql_user.clone(),
            &build_sql_msg("SELECT * FROM orders1 JOIN users1 ON id = uid")
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(
            sql_user.clone(),
            &build_sql_msg("SELECT * FROM orders1 JOIN secrets1 ON id = uid")
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(!contains(
        &run(
            sql_user.clone(),
            &build_sql_msg("INSERT INTO orders1 VALUES ('1', 'x')")
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(
            sql_user.clone(),
            &build_sql_msg("INSERT INTO users1 VALUES ('1', 'x')")
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(
            sql_user.clone(),
            &build_sql_msg("CREATE MAPPING orders_new (id VARCHAR) TYPE IMap")
        ),
        ACCESS_CONTROL_CLASS
    ));
    // Malformed / unrecognized SQL must be denied cleanly
    assert!(contains(
        &run(sql_user.clone(), &build_sql_msg("DROP TABLE orders1")),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(sql_user, &build_sql_msg("SELEC ???")),
        ACCESS_CONTROL_CLASS
    ));

    // Missing ResourceType::Sql grant denies SQL even when Map grant is present
    assert!(contains(
        &run(
            read_only_on_orders(),
            &build_sql_msg("SELECT * FROM orders1")
        ),
        ACCESS_CONTROL_CLASS
    ));
}

#[test]
fn non_map_structures_and_authenticated_infra_enforce_rbac() {
    let q_actions = ActionSet::of(Action::Read).with(Action::Offer);
    let c_actions = ActionSet::of(Action::Read).with(Action::Put);
    let p = Principal {
        name: "worker".into(),
        grants: vec![
            Permission {
                resource_type: ResourceType::Queue,
                name: "q*".into(),
                actions: q_actions,
            },
            Permission {
                resource_type: ResourceType::Cache,
                name: "c*".into(),
                actions: c_actions,
            },
        ],
        is_admin: false,
    };

    // Queue: Offer/Peek allowed, Poll denied
    assert!(!contains(
        &run(p.clone(), &build_msg(OP_QUEUE_OFFER, "q1", b"v", None)),
        ACCESS_CONTROL_CLASS
    ));
    assert!(!contains(
        &run(p.clone(), &build_msg(OP_QUEUE_PEEK, "q1", b"", None)),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(p.clone(), &build_msg(OP_QUEUE_POLL, "q1", b"", None)),
        ACCESS_CONTROL_CLASS
    ));

    // Cache: Put allowed, Remove denied
    assert!(!contains(
        &run(p.clone(), &build_msg(OP_CACHE_PUT, "c1", b"k", Some(b"v"))),
        ACCESS_CONTROL_CLASS
    ));
    assert!(contains(
        &run(p.clone(), &build_msg(OP_CACHE_REMOVE, "c1", b"k", None)),
        ACCESS_CONTROL_CLASS
    ));

    // Authenticated infra ops: denied for unauthenticated, allowed for authenticated
    assert!(contains(
        &run(
            Principal::unauthenticated(),
            &build_msg(OP_CLIENT_ADD_CLUSTER_VIEW_LISTENER, "", b"", None)
        ),
        ACCESS_CONTROL_CLASS
    ));
    assert!(!contains(
        &run(
            p,
            &build_msg(OP_CLIENT_ADD_CLUSTER_VIEW_LISTENER, "", b"", None)
        ),
        ACCESS_CONTROL_CLASS
    ));
}
