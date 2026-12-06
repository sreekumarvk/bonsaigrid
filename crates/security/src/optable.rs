//! Maps a client message type to the authorization decision the dispatcher must
//! make before executing it.
//!
//! Hazelcast encodes the owning *service* in the high bits of the message type
//! (`service = msg_type >> 16`):
//! - `0`: Client (auth, cluster view, create proxy, schema service, TPC auth)
//! - `1`: Map
//! - `2`: MultiMap
//! - `3`: Queue
//! - `4`: Topic
//! - `5`: List
//! - `6`: Set
//! - `7`: FencedLock (CP)
//! - `8`: Executor
//! - `9`: AtomicLong (CP)
//! - `10`: AtomicReference (CP)
//! - `11`: CountDownLatch (CP)
//! - `12`: Semaphore (CP)
//! - `13`: ReplicatedMap
//! - `14`: TransactionalMap
//! - `19`: Cache
//! - `20`: XATransaction
//! - `21`: Transaction
//! - `23`: Ringbuffer
//! - `25`: CardinalityEstimator (HLL)
//! - `28`: FlakeIdGenerator
//! - `29`: PNCounter
//! - `31`: CPSession
//! - `32`: ManagementCenter (AdminOnly)
//! - `33`: SQL
//! - `35`: CPMap (CP)
//! - `254`: Jet

use crate::permission::{Action, ResourceType};
use crate::principal::Principal;

// ---- Service IDs (`msg_type >> 16`) -----------------------------------------

pub const SVC_CLIENT: i32 = 0;
pub const SVC_MAP: i32 = 1;
pub const SVC_MULTIMAP: i32 = 2;
pub const SVC_QUEUE: i32 = 3;
pub const SVC_TOPIC: i32 = 4;
pub const SVC_LIST: i32 = 5;
pub const SVC_SET: i32 = 6;
pub const SVC_FENCED_LOCK: i32 = 7;
pub const SVC_EXECUTOR: i32 = 8;
pub const SVC_ATOMIC_LONG: i32 = 9;
pub const SVC_ATOMIC_REF: i32 = 10;
pub const SVC_COUNT_DOWN_LATCH: i32 = 11;
pub const SVC_SEMAPHORE: i32 = 12;
pub const SVC_REPLICATED_MAP: i32 = 13;
pub const SVC_TXN_MAP: i32 = 14;
pub const SVC_CACHE: i32 = 19;
pub const SVC_XA_TXN: i32 = 20;
pub const SVC_TXN: i32 = 21;
pub const SVC_RINGBUFFER: i32 = 23;
pub const SVC_HLL: i32 = 25;
pub const SVC_FLAKE_ID: i32 = 28;
pub const SVC_PN_COUNTER: i32 = 29;
pub const SVC_CP_SESSION: i32 = 31;
pub const SVC_MC: i32 = 32;
pub const SVC_SQL: i32 = 33;
pub const SVC_CP_MAP: i32 = 35;
pub const SVC_JET: i32 = 254;

// ---- Named Client-Protocol Request Opcodes ----------------------------------

// Client (service 0)
pub const OP_CLIENT_AUTHENTICATION: i32 = 256;
pub const OP_CLIENT_AUTHENTICATION_CUSTOM: i32 = 512;
pub const OP_CLIENT_ADD_CLUSTER_VIEW_LISTENER: i32 = 768;
pub const OP_CLIENT_CREATE_PROXY: i32 = 1024;
pub const OP_CLIENT_STATISTICS: i32 = 3072;
pub const OP_CLIENT_LOCAL_BACKUP_LISTENER: i32 = 3840;
pub const OP_CLIENT_SEND_SCHEMA: i32 = 4864;
pub const OP_CLIENT_FETCH_SCHEMA: i32 = 5120;
pub const OP_CLIENT_SEND_ALL_SCHEMAS: i32 = 5376;
pub const OP_CLIENT_TPC_AUTHENTICATION: i32 = 5632;

// Map (service 1)
pub const OP_MAP_PUT: i32 = 65792;
pub const OP_MAP_GET: i32 = 66048;
pub const OP_MAP_REMOVE: i32 = 66304;
pub const OP_MAP_REPLACE: i32 = 66560;
pub const OP_MAP_CONTAINS_KEY: i32 = 67072;
pub const OP_MAP_CONTAINS_VALUE: i32 = 67328;
pub const OP_MAP_DELETE: i32 = 67840;
pub const OP_MAP_PUT_IF_ABSENT: i32 = 69120;
pub const OP_MAP_SET: i32 = 69376;
pub const OP_MAP_LOCK: i32 = 69632;
pub const OP_MAP_TRY_LOCK: i32 = 69888;
pub const OP_MAP_IS_LOCKED: i32 = 70144;
pub const OP_MAP_UNLOCK: i32 = 70400;
pub const OP_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE: i32 = 71424;
pub const OP_MAP_ADD_ENTRY_LISTENER: i32 = 71936;
pub const OP_MAP_ADD_PARTITION_LOST_LISTENER: i32 = 72448;
pub const OP_MAP_KEY_SET: i32 = 74240;
pub const OP_MAP_GET_ALL: i32 = 74496;
pub const OP_MAP_VALUES: i32 = 74752;
pub const OP_MAP_ENTRY_SET: i32 = 75008;
pub const OP_MAP_KEY_SET_WITH_PREDICATE: i32 = 75264;
pub const OP_MAP_VALUES_WITH_PREDICATE: i32 = 75520;
pub const OP_MAP_ENTRIES_WITH_PREDICATE: i32 = 75776;
pub const OP_MAP_ADD_INDEX: i32 = 76032;
pub const OP_MAP_SIZE: i32 = 76288;
pub const OP_MAP_IS_EMPTY: i32 = 76544;
pub const OP_MAP_PUT_ALL: i32 = 76800;
pub const OP_MAP_CLEAR: i32 = 77056;
pub const OP_MAP_EXECUTE_ON_KEY: i32 = 77312;
pub const OP_MAP_FORCE_UNLOCK: i32 = 78592;
pub const OP_MAP_PROJECT: i32 = 80640;
pub const OP_MAP_PROJECT_WITH_PREDICATE: i32 = 80896;
pub const OP_MAP_FETCH_NEAR_CACHE_METADATA: i32 = 81152;
pub const OP_MAP_ADD_NEAR_CACHE_LISTENER: i32 = 81664;
pub const OP_MAP_AGGREGATE: i32 = 87552;
pub const OP_MAP_AGGREGATE_WITH_PREDICATE: i32 = 87808;

// MultiMap (service 2)
pub const OP_MULTIMAP_PUT: i32 = 131328;
pub const OP_MULTIMAP_GET: i32 = 131584;
pub const OP_MULTIMAP_REMOVE: i32 = 131840;
pub const OP_MULTIMAP_SIZE: i32 = 133632;
pub const OP_MULTIMAP_VALUE_COUNT: i32 = 134144;

// Queue (service 3)
pub const OP_QUEUE_OFFER: i32 = 196864;
pub const OP_QUEUE_SIZE: i32 = 197376;
pub const OP_QUEUE_REMOVE: i32 = 197632;
pub const OP_QUEUE_POLL: i32 = 197888;
pub const OP_QUEUE_PEEK: i32 = 198400;
pub const OP_QUEUE_CONTAINS: i32 = 199424;
pub const OP_QUEUE_CLEAR: i32 = 200448;
pub const OP_QUEUE_IS_EMPTY: i32 = 201728;

// Topic (service 4)
pub const OP_TOPIC_PUBLISH: i32 = 262400;
pub const OP_TOPIC_ADD_MESSAGE_LISTENER: i32 = 262656;
pub const OP_TOPIC_REMOVE_MESSAGE_LISTENER: i32 = 262912;
pub const OP_TOPIC_PUBLISH_ALL: i32 = 263168;

// List (service 5)
pub const OP_LIST_SIZE: i32 = 327936;
pub const OP_LIST_CONTAINS: i32 = 328192;
pub const OP_LIST_ADD: i32 = 328704;
pub const OP_LIST_REMOVE: i32 = 328960;
pub const OP_LIST_CLEAR: i32 = 329984;
pub const OP_LIST_GET_ALL: i32 = 330240;
pub const OP_LIST_IS_EMPTY: i32 = 331008;
pub const OP_LIST_GET: i32 = 331520;

// Set (service 6)
pub const OP_SET_SIZE: i32 = 393472;
pub const OP_SET_CONTAINS: i32 = 393728;
pub const OP_SET_ADD: i32 = 394240;
pub const OP_SET_REMOVE: i32 = 394496;
pub const OP_SET_CLEAR: i32 = 395520;
pub const OP_SET_GET_ALL: i32 = 395776;

// FencedLock (service 7)
pub const OP_FENCED_LOCK_LOCK: i32 = 459008;
pub const OP_FENCED_LOCK_TRY_LOCK: i32 = 459264;
pub const OP_FENCED_LOCK_UNLOCK: i32 = 459520;
pub const OP_FENCED_LOCK_GET_OWNERSHIP: i32 = 459776;

// Executor (service 8)
pub const OP_EXECUTOR_SUBMIT_TO_PARTITION: i32 = 525568;
pub const OP_EXECUTOR_SUBMIT_TO_MEMBER: i32 = 525824;

// AtomicLong (service 9)
pub const OP_ATOMIC_LONG_ADD_AND_GET: i32 = 590592;
pub const OP_ATOMIC_LONG_COMPARE_AND_SET: i32 = 590848;
pub const OP_ATOMIC_LONG_GET: i32 = 591104;
pub const OP_ATOMIC_LONG_GET_AND_ADD: i32 = 591360;
pub const OP_ATOMIC_LONG_GET_AND_SET: i32 = 591616;
pub const OP_ATOMIC_LONG_SET: i32 = 591872;

// AtomicReference (service 10)
pub const OP_ATOMIC_REF_COMPARE_AND_SET: i32 = 655872;
pub const OP_ATOMIC_REF_CONTAINS: i32 = 656128;
pub const OP_ATOMIC_REF_GET: i32 = 656384;
pub const OP_ATOMIC_REF_SET: i32 = 656640;

// CountDownLatch (service 11)
pub const OP_CDL_TRY_SET_COUNT: i32 = 721152;
pub const OP_CDL_COUNT_DOWN: i32 = 721664;
pub const OP_CDL_GET_COUNT: i32 = 721920;

// Semaphore (service 12)
pub const OP_SEM_INIT: i32 = 786688;
pub const OP_SEM_ACQUIRE: i32 = 786944;
pub const OP_SEM_RELEASE: i32 = 787200;
pub const OP_SEM_DRAIN: i32 = 787456;
pub const OP_SEM_AVAILABLE_PERMITS: i32 = 787968;

// ReplicatedMap (service 13)
pub const OP_REPLICATED_MAP_PUT: i32 = 852224;
pub const OP_REPLICATED_MAP_SIZE: i32 = 852480;
pub const OP_REPLICATED_MAP_IS_EMPTY: i32 = 852736;
pub const OP_REPLICATED_MAP_CONTAINS_KEY: i32 = 852992;
pub const OP_REPLICATED_MAP_CONTAINS_VALUE: i32 = 853248;
pub const OP_REPLICATED_MAP_GET: i32 = 853504;
pub const OP_REPLICATED_MAP_REMOVE: i32 = 853760;
pub const OP_REPLICATED_MAP_PUT_ALL: i32 = 854016;
pub const OP_REPLICATED_MAP_CLEAR: i32 = 854272;
pub const OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE: i32 = 854528;
pub const OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE: i32 = 854784;
pub const OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY: i32 = 855040;
pub const OP_REPLICATED_MAP_ADD_ENTRY_LISTENER: i32 = 855296;
pub const OP_REPLICATED_MAP_REMOVE_ENTRY_LISTENER: i32 = 855552;
pub const OP_REPLICATED_MAP_KEY_SET: i32 = 855808;
pub const OP_REPLICATED_MAP_VALUES: i32 = 856064;
pub const OP_REPLICATED_MAP_ENTRY_SET: i32 = 856320;
pub const OP_REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER: i32 = 856576;

// TransactionalMap (service 14)
pub const OP_TXN_MAP_PUT: i32 = 919040;

// Cache (service 19)
pub const OP_CACHE_ADD_ENTRY_LISTENER: i32 = 1245440;
pub const OP_CACHE_CLEAR: i32 = 1245696;
pub const OP_CACHE_REMOVE_ALL_KEYS: i32 = 1245952;
pub const OP_CACHE_REMOVE_ALL: i32 = 1246208;
pub const OP_CACHE_CONTAINS_KEY: i32 = 1246464;
pub const OP_CACHE_CREATE_CONFIG: i32 = 1246720;
pub const OP_CACHE_DESTROY: i32 = 1246976;
pub const OP_CACHE_GET_ALL: i32 = 1247488;
pub const OP_CACHE_GET_AND_REMOVE: i32 = 1247744;
pub const OP_CACHE_GET_AND_REPLACE: i32 = 1248000;
pub const OP_CACHE_GET_CONFIG: i32 = 1248256;
pub const OP_CACHE_GET: i32 = 1248512;
pub const OP_CACHE_ITERATE: i32 = 1248768;
pub const OP_CACHE_LISTENER_REGISTRATION: i32 = 1249024;
pub const OP_CACHE_PUT_IF_ABSENT: i32 = 1249792;
pub const OP_CACHE_PUT: i32 = 1250048;
pub const OP_CACHE_REMOVE_ENTRY_LISTENER: i32 = 1250304;
pub const OP_CACHE_REMOVE_INVALIDATION_LISTENER: i32 = 1250560;
pub const OP_CACHE_REMOVE: i32 = 1250816;
pub const OP_CACHE_REPLACE: i32 = 1251072;
pub const OP_CACHE_SIZE: i32 = 1251328;
pub const OP_CACHE_PUT_ALL: i32 = 1252096;
pub const OP_CACHE_ITERATE_ENTRIES: i32 = 1252352;
pub const OP_CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER: i32 = 1252608;
pub const OP_CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA: i32 = 1252864;
pub const OP_CACHE_SET_EXPIRY_POLICY: i32 = 1253632;

// XATransaction (service 20) & Transaction (service 21)
pub const OP_XA_TXN_CREATE: i32 = 1312000;
pub const OP_TXN_COMMIT: i32 = 1376512;
pub const OP_TXN_CREATE: i32 = 1376768;
pub const OP_TXN_ROLLBACK: i32 = 1377024;

// Ringbuffer (service 23)
pub const OP_RINGBUFFER_SIZE: i32 = 1507584;
pub const OP_RINGBUFFER_TAIL_SEQUENCE: i32 = 1507840;
pub const OP_RINGBUFFER_HEAD_SEQUENCE: i32 = 1508096;
pub const OP_RINGBUFFER_CAPACITY: i32 = 1508352;
pub const OP_RINGBUFFER_REMAINING_CAPACITY: i32 = 1508608;
pub const OP_RINGBUFFER_ADD: i32 = 1508864;
pub const OP_RINGBUFFER_READ_ONE: i32 = 1509120;
pub const OP_RINGBUFFER_ADD_ALL: i32 = 1509376;
pub const OP_RINGBUFFER_READ_MANY: i32 = 1509632;

// CardinalityEstimator / HLL (service 25)
pub const OP_HLL_ADD: i32 = 1638656;
pub const OP_HLL_ESTIMATE: i32 = 1638912;

// FlakeIdGenerator (service 28)
pub const OP_FLAKE_ID_NEW_ID_BATCH: i32 = 1835264;

// PNCounter (service 29)
pub const OP_PN_COUNTER_GET: i32 = 1900800;
pub const OP_PN_COUNTER_ADD: i32 = 1901056;
pub const OP_PN_COUNTER_GET_REPLICA_COUNT: i32 = 1901312;

// CPSession (service 31)
pub const OP_CP_SESSION_CREATE: i32 = 2031872;
pub const OP_CP_SESSION_CLOSE: i32 = 2032128;
pub const OP_CP_SESSION_HEARTBEAT: i32 = 2032384;
pub const OP_CP_SESSION_GENERATE_THREAD_ID: i32 = 2032640;

// ManagementCenter (service 32, ops 1..=40)
pub const OP_MC_READ_METRICS: i32 = 2_097_408;
pub const OP_MC_CHANGE_CLUSTER_STATE: i32 = 2_097_664;
pub const OP_MC_GET_MAP_CONFIG: i32 = 2_097_920;
pub const OP_MC_UPDATE_MAP_CONFIG: i32 = 2_098_176;
pub const OP_MC_GET_MEMBER_CONFIG: i32 = 2_098_432;
pub const OP_MC_RUN_GC: i32 = 2_098_688;
pub const OP_MC_GET_THREAD_DUMP: i32 = 2_098_944;
pub const OP_MC_SHUTDOWN_MEMBER: i32 = 2_099_200;
pub const OP_MC_PROMOTE_LITE_MEMBER: i32 = 2_099_456;
pub const OP_MC_GET_SYSTEM_PROPERTIES: i32 = 2_099_712;
pub const OP_MC_GET_TIMED_MEMBER_STATE: i32 = 2_099_968;
pub const OP_MC_MATCH_MC_CONFIG: i32 = 2_100_224;
pub const OP_MC_APPLY_MC_CONFIG: i32 = 2_100_480;
pub const OP_MC_GET_CLUSTER_METADATA: i32 = 2_100_736;
pub const OP_MC_SHUTDOWN_CLUSTER: i32 = 2_100_992;
pub const OP_MC_CHANGE_CLUSTER_VERSION: i32 = 2_101_248;
pub const OP_MC_RUN_SCRIPT: i32 = 2_101_504;
pub const OP_MC_RUN_CONSOLE_COMMAND: i32 = 2_101_760;
pub const OP_MC_CHANGE_WAN_REPLICATION_STATE: i32 = 2_102_016;
pub const OP_MC_CLEAR_WAN_QUEUES: i32 = 2_102_272;
pub const OP_MC_ADD_WAN_BATCH_PUBLISHER_CONFIG: i32 = 2_102_528;
pub const OP_MC_WAN_SYNC_MAP: i32 = 2_102_784;
pub const OP_MC_CHECK_WAN_CONSISTENCY: i32 = 2_103_040;
pub const OP_MC_POLL_MC_EVENTS: i32 = 2_103_296;
pub const OP_MC_GET_CP_MEMBERS: i32 = 2_103_552;
pub const OP_MC_PROMOTE_TO_CP_MEMBER: i32 = 2_103_808;
pub const OP_MC_REMOVE_CP_MEMBER: i32 = 2_104_064;
pub const OP_MC_RESET_CP_SUBSYSTEM: i32 = 2_104_320;
pub const OP_MC_TRIGGER_PARTIAL_START: i32 = 2_104_576;
pub const OP_MC_TRIGGER_FORCE_START: i32 = 2_104_832;
pub const OP_MC_TRIGGER_HOT_RESTART_BACKUP: i32 = 2_105_088;
pub const OP_MC_INTERRUPT_HOT_RESTART_BACKUP: i32 = 2_105_344;
pub const OP_MC_RESET_QUEUE_AGE_STATISTICS: i32 = 2_105_600;
pub const OP_MC_RELOAD_CONFIG: i32 = 2_105_856;
pub const OP_MC_UPDATE_CONFIG: i32 = 2_106_112;
pub const OP_MC_FORCE_CLOSE_CP_SESSION: i32 = 2_106_368;
pub const OP_MC_DEMOTE_DATA_MEMBER: i32 = 2_106_624;
pub const OP_MC_OP38_GET_STRING: i32 = 2_106_880;
pub const OP_MC_UPDATE_DIAGNOSTICS_CONFIG: i32 = 2_107_136;
pub const OP_MC_GET_DIAGNOSTICS_CONFIG: i32 = 2_107_392;

// SQL (service 33)
pub const OP_SQL_CLOSE: i32 = 2163456;
pub const OP_SQL_EXECUTE: i32 = 2163712;
pub const OP_SQL_FETCH: i32 = 2163968;

// CPMap (service 35)
pub const OP_CPMAP_GET: i32 = 2294016;
pub const OP_CPMAP_PUT: i32 = 2294272;
pub const OP_CPMAP_SET: i32 = 2294528;
pub const OP_CPMAP_REMOVE: i32 = 2294784;
pub const OP_CPMAP_DELETE: i32 = 2295040;
pub const OP_CPMAP_CAS: i32 = 2295296;
pub const OP_CPMAP_PUT_IF_ABSENT: i32 = 2295552;

// Jet (service 254)
pub const OP_JET_SUBMIT_JOB: i32 = 16646400;
pub const OP_JET_GET_JOB_STATUS: i32 = 16646912;
pub const OP_JET_JOIN_SUBMITTED_JOB: i32 = 16647424;

/// What the dispatcher should do with an operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    /// Gate on `authorize(resource_type, resource_name, action)`.
    Data(ResourceType, Action),
    /// Pre-authentication infrastructure: allowed BEFORE authentication ONLY for
    /// `ClientAuthentication (256)`, `ClientAuthenticationCustom (512)`, and
    /// token-gated `ClientTpcAuthentication (5632)`.
    Infra,
    /// Requires an authenticated principal (or open-mode anonymous admin),
    /// without a per-resource data-structure grant.
    Authenticated,
    /// Requires an admin principal (e.g. Management Center).
    AdminOnly,
    /// Not classified — fail closed (default-deny). No dispatched op should map
    /// here; the coverage test guards that.
    Unknown,
}

/// Classify a message type into an authorization [`Decision`].
pub fn classify(msg_type: i32) -> Decision {
    let service = msg_type >> 16;
    match service {
        SVC_CLIENT => match msg_type {
            OP_CLIENT_AUTHENTICATION
            | OP_CLIENT_AUTHENTICATION_CUSTOM
            | OP_CLIENT_TPC_AUTHENTICATION => Decision::Infra,
            OP_CLIENT_ADD_CLUSTER_VIEW_LISTENER
            | OP_CLIENT_CREATE_PROXY
            | OP_CLIENT_STATISTICS
            | OP_CLIENT_LOCAL_BACKUP_LISTENER
            | OP_CLIENT_SEND_SCHEMA
            | OP_CLIENT_FETCH_SCHEMA
            | OP_CLIENT_SEND_ALL_SCHEMAS => Decision::Authenticated,
            _ => Decision::Unknown,
        },
        SVC_MAP => Decision::Data(ResourceType::Map, map_action(msg_type)),
        SVC_MULTIMAP => Decision::Data(ResourceType::MultiMap, multimap_action(msg_type)),
        SVC_QUEUE => Decision::Data(ResourceType::Queue, queue_action(msg_type)),
        SVC_TOPIC => Decision::Data(ResourceType::Topic, topic_action(msg_type)),
        SVC_LIST => Decision::Data(ResourceType::List, list_action(msg_type)),
        SVC_SET => Decision::Data(ResourceType::Set, set_action(msg_type)),
        SVC_FENCED_LOCK => Decision::Data(ResourceType::Lock, fencedlock_action(msg_type)),
        SVC_EXECUTOR => Decision::Data(ResourceType::Executor, executor_action(msg_type)),
        SVC_ATOMIC_LONG => Decision::Data(ResourceType::Cp, atomiclong_action(msg_type)),
        SVC_ATOMIC_REF => Decision::Data(ResourceType::Cp, atomicref_action(msg_type)),
        SVC_COUNT_DOWN_LATCH => Decision::Data(ResourceType::Cp, cdl_action(msg_type)),
        SVC_SEMAPHORE => Decision::Data(ResourceType::Cp, sem_action(msg_type)),
        SVC_REPLICATED_MAP => {
            Decision::Data(ResourceType::ReplicatedMap, replicated_map_action(msg_type))
        }
        SVC_TXN_MAP => Decision::Data(ResourceType::Map, txn_map_action(msg_type)),
        SVC_CACHE => Decision::Data(ResourceType::Cache, cache_action(msg_type)),
        SVC_XA_TXN | SVC_TXN => Decision::Data(ResourceType::Txn, txn_action(msg_type)),
        SVC_RINGBUFFER => Decision::Data(ResourceType::Ringbuffer, ringbuffer_action(msg_type)),
        SVC_HLL => Decision::Data(ResourceType::Hll, hll_action(msg_type)),
        SVC_FLAKE_ID => Decision::Data(ResourceType::FlakeId, flake_id_action(msg_type)),
        SVC_PN_COUNTER => Decision::Data(ResourceType::PnCounter, pn_counter_action(msg_type)),
        SVC_CP_SESSION => match msg_type {
            OP_CP_SESSION_CREATE
            | OP_CP_SESSION_CLOSE
            | OP_CP_SESSION_HEARTBEAT
            | OP_CP_SESSION_GENERATE_THREAD_ID => Decision::Authenticated,
            _ => Decision::Unknown,
        },
        SVC_MC => Decision::AdminOnly,
        SVC_SQL => Decision::Data(ResourceType::Sql, sql_action(msg_type)),
        SVC_CP_MAP => Decision::Data(ResourceType::Cp, cpmap_action(msg_type)),
        SVC_JET => Decision::Data(ResourceType::Jet, jet_action(msg_type)),
        _ => Decision::Unknown,
    }
}

/// Frame-aware RBAC target for `ClientCreateProxy (1024)` using Frame 2
/// `serviceName` (e.g. `"hz:impl:mapService"` → `(ResourceType::Map, Action::Create)`).
/// Returns `None` for unknown service names (caller should fail closed).
pub fn classify_create_proxy(service_name: &str) -> Option<(ResourceType, Action)> {
    let rt = match service_name {
        "hz:impl:mapService" => ResourceType::Map,
        "hz:impl:multiMapService" => ResourceType::MultiMap,
        "hz:impl:queueService" => ResourceType::Queue,
        "hz:impl:topicService" | "hz:impl:reliableTopicService" => ResourceType::Topic,
        "hz:impl:listService" => ResourceType::List,
        "hz:impl:setService" => ResourceType::Set,
        "hz:impl:ringbufferService" => ResourceType::Ringbuffer,
        "hz:impl:pnCounterService" => ResourceType::PnCounter,
        "hz:impl:replicatedMapService" => ResourceType::ReplicatedMap,
        "hz:impl:cacheService" => ResourceType::Cache,
        "hz:impl:flakeIdGeneratorService" => ResourceType::FlakeId,
        "hz:impl:executorService"
        | "hz:impl:durableExecutorService"
        | "hz:impl:scheduledExecutorService" => ResourceType::Executor,
        "hz:impl:cardinalityEstimatorService" => ResourceType::Hll,
        "hz:impl:lockService" | "hz:raft:lockService" => ResourceType::Lock,
        "hz:raft:atomicLongService"
        | "hz:raft:atomicRefService"
        | "hz:raft:countDownLatchService"
        | "hz:raft:semaphoreService"
        | "hz:raft:mapService"
        | "hz:impl:cpSubsystem" => ResourceType::Cp,
        "hz:impl:jetService" => ResourceType::Jet,
        _ => return None,
    };
    Some((rt, Action::Create))
}

/// High-level SQL statement kind passed from the server SQL handler after
/// parsing the SQL AST (without coupling `crates/security` to `crates/query`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlOpKind {
    Select,
    Insert,
    CreateMapping,
    CreateJob,
    DropJob,
}

/// Authorize a parsed SQL statement: requires both `ResourceType::Sql` and
/// `ResourceType::Map` on every referenced table name.
pub fn check_sql_access(principal: &Principal, op: SqlOpKind, tables: &[String]) -> bool {
    let (sql_action, map_action) = match op {
        SqlOpKind::Select => (Action::Read, Action::Read),
        SqlOpKind::Insert => (Action::Put, Action::Put),
        SqlOpKind::CreateMapping => (Action::Create, Action::Create),
        SqlOpKind::CreateJob => (Action::Create, Action::Put),
        SqlOpKind::DropJob => (Action::Destroy, Action::Destroy),
    };
    if !principal.authorize(ResourceType::Sql, "", sql_action) {
        return false;
    }
    tables
        .iter()
        .all(|t| principal.authorize(ResourceType::Map, t, map_action))
}

fn map_action(msg_type: i32) -> Action {
    match msg_type {
        OP_MAP_GET
        | OP_MAP_CONTAINS_KEY
        | OP_MAP_CONTAINS_VALUE
        | OP_MAP_IS_LOCKED
        | OP_MAP_GET_ALL
        | OP_MAP_KEY_SET
        | OP_MAP_VALUES
        | OP_MAP_ENTRY_SET
        | OP_MAP_KEY_SET_WITH_PREDICATE
        | OP_MAP_VALUES_WITH_PREDICATE
        | OP_MAP_ENTRIES_WITH_PREDICATE
        | OP_MAP_SIZE
        | OP_MAP_IS_EMPTY
        | OP_MAP_PROJECT
        | OP_MAP_PROJECT_WITH_PREDICATE
        | OP_MAP_FETCH_NEAR_CACHE_METADATA
        | OP_MAP_AGGREGATE
        | OP_MAP_AGGREGATE_WITH_PREDICATE => Action::Read,
        OP_MAP_PUT
        | OP_MAP_REPLACE
        | OP_MAP_PUT_IF_ABSENT
        | OP_MAP_SET
        | OP_MAP_ADD_INDEX
        | OP_MAP_PUT_ALL
        | OP_MAP_EXECUTE_ON_KEY => Action::Put,
        OP_MAP_REMOVE | OP_MAP_DELETE | OP_MAP_CLEAR => Action::Remove,
        OP_MAP_LOCK | OP_MAP_TRY_LOCK | OP_MAP_UNLOCK | OP_MAP_FORCE_UNLOCK => Action::Lock,
        OP_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE
        | OP_MAP_ADD_ENTRY_LISTENER
        | OP_MAP_ADD_PARTITION_LOST_LISTENER
        | OP_MAP_ADD_NEAR_CACHE_LISTENER => Action::Listen,
        _ => Action::Put,
    }
}

fn multimap_action(msg_type: i32) -> Action {
    match msg_type {
        OP_MULTIMAP_GET | OP_MULTIMAP_SIZE | OP_MULTIMAP_VALUE_COUNT => Action::Read,
        OP_MULTIMAP_PUT => Action::Put,
        OP_MULTIMAP_REMOVE => Action::Remove,
        _ => Action::Put,
    }
}

fn queue_action(msg_type: i32) -> Action {
    match msg_type {
        OP_QUEUE_SIZE | OP_QUEUE_PEEK | OP_QUEUE_CONTAINS | OP_QUEUE_IS_EMPTY => Action::Read,
        OP_QUEUE_OFFER => Action::Offer,
        OP_QUEUE_POLL => Action::Poll,
        OP_QUEUE_REMOVE | OP_QUEUE_CLEAR => Action::Remove,
        _ => Action::Put,
    }
}

fn topic_action(msg_type: i32) -> Action {
    match msg_type {
        OP_TOPIC_PUBLISH | OP_TOPIC_PUBLISH_ALL => Action::Put,
        OP_TOPIC_ADD_MESSAGE_LISTENER | OP_TOPIC_REMOVE_MESSAGE_LISTENER => Action::Listen,
        _ => Action::Put,
    }
}

fn list_action(msg_type: i32) -> Action {
    match msg_type {
        OP_LIST_SIZE | OP_LIST_CONTAINS | OP_LIST_GET_ALL | OP_LIST_IS_EMPTY | OP_LIST_GET => {
            Action::Read
        }
        OP_LIST_ADD => Action::Put,
        OP_LIST_REMOVE | OP_LIST_CLEAR => Action::Remove,
        _ => Action::Put,
    }
}

fn set_action(msg_type: i32) -> Action {
    match msg_type {
        OP_SET_SIZE | OP_SET_CONTAINS | OP_SET_GET_ALL => Action::Read,
        OP_SET_ADD => Action::Put,
        OP_SET_REMOVE | OP_SET_CLEAR => Action::Remove,
        _ => Action::Put,
    }
}

fn fencedlock_action(msg_type: i32) -> Action {
    match msg_type {
        OP_FENCED_LOCK_GET_OWNERSHIP => Action::Read,
        OP_FENCED_LOCK_LOCK | OP_FENCED_LOCK_TRY_LOCK | OP_FENCED_LOCK_UNLOCK => Action::Lock,
        _ => Action::Lock,
    }
}

fn executor_action(msg_type: i32) -> Action {
    match msg_type {
        OP_EXECUTOR_SUBMIT_TO_PARTITION | OP_EXECUTOR_SUBMIT_TO_MEMBER => Action::Put,
        _ => Action::Put,
    }
}

fn atomiclong_action(msg_type: i32) -> Action {
    match msg_type {
        OP_ATOMIC_LONG_GET => Action::Read,
        OP_ATOMIC_LONG_ADD_AND_GET
        | OP_ATOMIC_LONG_COMPARE_AND_SET
        | OP_ATOMIC_LONG_GET_AND_ADD
        | OP_ATOMIC_LONG_GET_AND_SET
        | OP_ATOMIC_LONG_SET => Action::Put,
        _ => Action::Put,
    }
}

fn atomicref_action(msg_type: i32) -> Action {
    match msg_type {
        OP_ATOMIC_REF_GET | OP_ATOMIC_REF_CONTAINS => Action::Read,
        OP_ATOMIC_REF_COMPARE_AND_SET | OP_ATOMIC_REF_SET => Action::Put,
        _ => Action::Put,
    }
}

fn cdl_action(msg_type: i32) -> Action {
    match msg_type {
        OP_CDL_GET_COUNT => Action::Read,
        OP_CDL_TRY_SET_COUNT | OP_CDL_COUNT_DOWN => Action::Put,
        _ => Action::Put,
    }
}

fn sem_action(msg_type: i32) -> Action {
    match msg_type {
        OP_SEM_AVAILABLE_PERMITS => Action::Read,
        OP_SEM_ACQUIRE | OP_SEM_RELEASE => Action::Lock,
        OP_SEM_DRAIN => Action::Remove,
        OP_SEM_INIT => Action::Put,
        _ => Action::Put,
    }
}

fn replicated_map_action(msg_type: i32) -> Action {
    match msg_type {
        OP_REPLICATED_MAP_SIZE
        | OP_REPLICATED_MAP_IS_EMPTY
        | OP_REPLICATED_MAP_CONTAINS_KEY
        | OP_REPLICATED_MAP_CONTAINS_VALUE
        | OP_REPLICATED_MAP_GET
        | OP_REPLICATED_MAP_KEY_SET
        | OP_REPLICATED_MAP_VALUES
        | OP_REPLICATED_MAP_ENTRY_SET => Action::Read,
        OP_REPLICATED_MAP_PUT | OP_REPLICATED_MAP_PUT_ALL => Action::Put,
        OP_REPLICATED_MAP_REMOVE | OP_REPLICATED_MAP_CLEAR => Action::Remove,
        OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE
        | OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE
        | OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY
        | OP_REPLICATED_MAP_ADD_ENTRY_LISTENER
        | OP_REPLICATED_MAP_REMOVE_ENTRY_LISTENER
        | OP_REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER => Action::Listen,
        _ => Action::Put,
    }
}

fn txn_map_action(msg_type: i32) -> Action {
    match msg_type {
        OP_TXN_MAP_PUT => Action::Put,
        _ => Action::Put,
    }
}

fn cache_action(msg_type: i32) -> Action {
    match msg_type {
        OP_CACHE_CONTAINS_KEY
        | OP_CACHE_GET_ALL
        | OP_CACHE_GET_CONFIG
        | OP_CACHE_GET
        | OP_CACHE_ITERATE
        | OP_CACHE_SIZE
        | OP_CACHE_ITERATE_ENTRIES
        | OP_CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA => Action::Read,
        OP_CACHE_PUT
        | OP_CACHE_PUT_IF_ABSENT
        | OP_CACHE_PUT_ALL
        | OP_CACHE_GET_AND_REPLACE
        | OP_CACHE_REPLACE
        | OP_CACHE_SET_EXPIRY_POLICY => Action::Put,
        OP_CACHE_REMOVE
        | OP_CACHE_CLEAR
        | OP_CACHE_REMOVE_ALL_KEYS
        | OP_CACHE_REMOVE_ALL
        | OP_CACHE_GET_AND_REMOVE => Action::Remove,
        OP_CACHE_CREATE_CONFIG => Action::Create,
        OP_CACHE_DESTROY => Action::Destroy,
        OP_CACHE_ADD_ENTRY_LISTENER
        | OP_CACHE_LISTENER_REGISTRATION
        | OP_CACHE_REMOVE_ENTRY_LISTENER
        | OP_CACHE_REMOVE_INVALIDATION_LISTENER
        | OP_CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER => Action::Listen,
        _ => Action::Put,
    }
}

fn txn_action(msg_type: i32) -> Action {
    match msg_type {
        OP_XA_TXN_CREATE | OP_TXN_CREATE => Action::Create,
        OP_TXN_COMMIT => Action::Put,
        OP_TXN_ROLLBACK => Action::Remove,
        _ => Action::Put,
    }
}

fn ringbuffer_action(msg_type: i32) -> Action {
    match msg_type {
        OP_RINGBUFFER_SIZE
        | OP_RINGBUFFER_TAIL_SEQUENCE
        | OP_RINGBUFFER_HEAD_SEQUENCE
        | OP_RINGBUFFER_CAPACITY
        | OP_RINGBUFFER_REMAINING_CAPACITY
        | OP_RINGBUFFER_READ_ONE
        | OP_RINGBUFFER_READ_MANY => Action::Read,
        OP_RINGBUFFER_ADD | OP_RINGBUFFER_ADD_ALL => Action::Put,
        _ => Action::Put,
    }
}

fn hll_action(msg_type: i32) -> Action {
    match msg_type {
        OP_HLL_ESTIMATE => Action::Read,
        OP_HLL_ADD => Action::Put,
        _ => Action::Put,
    }
}

fn flake_id_action(msg_type: i32) -> Action {
    match msg_type {
        OP_FLAKE_ID_NEW_ID_BATCH => Action::Read,
        _ => Action::Read,
    }
}

fn pn_counter_action(msg_type: i32) -> Action {
    match msg_type {
        OP_PN_COUNTER_GET | OP_PN_COUNTER_GET_REPLICA_COUNT => Action::Read,
        OP_PN_COUNTER_ADD => Action::Put,
        _ => Action::Put,
    }
}

fn sql_action(msg_type: i32) -> Action {
    match msg_type {
        OP_SQL_CLOSE | OP_SQL_FETCH => Action::Read,
        OP_SQL_EXECUTE => Action::Put,
        _ => Action::Put,
    }
}

fn cpmap_action(msg_type: i32) -> Action {
    match msg_type {
        OP_CPMAP_GET => Action::Read,
        OP_CPMAP_REMOVE | OP_CPMAP_DELETE => Action::Remove,
        OP_CPMAP_PUT | OP_CPMAP_SET | OP_CPMAP_CAS | OP_CPMAP_PUT_IF_ABSENT => Action::Put,
        _ => Action::Put,
    }
}

fn jet_action(msg_type: i32) -> Action {
    match msg_type {
        OP_JET_GET_JOB_STATUS | OP_JET_JOIN_SUBMITTED_JOB => Action::Read,
        OP_JET_SUBMIT_JOB => Action::Put,
        _ => Action::Put,
    }
}

/// Extract the resource name (the first string frame — the object name, by
/// Hazelcast convention) as a borrowed slice. Allocation-free.
pub fn resource_name<'a>(req_frames: &'a [&'a [u8]]) -> Option<&'a str> {
    // frame[0] is the initial fixed frame; frame[1] is the object name.
    req_frames.get(1).and_then(|c| std::str::from_utf8(c).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::permission::{ActionSet, Permission};

    #[test]
    fn map_ops_classified_precisely() {
        assert_eq!(
            classify(OP_MAP_PUT),
            Decision::Data(ResourceType::Map, Action::Put)
        );
        assert_eq!(
            classify(OP_MAP_SET),
            Decision::Data(ResourceType::Map, Action::Put)
        );
        assert_eq!(
            classify(OP_MAP_GET),
            Decision::Data(ResourceType::Map, Action::Read)
        );
        assert_eq!(
            classify(OP_MAP_REMOVE),
            Decision::Data(ResourceType::Map, Action::Remove)
        );
        assert_eq!(
            classify(OP_MAP_LOCK),
            Decision::Data(ResourceType::Map, Action::Lock)
        );
        assert_eq!(
            classify(OP_MAP_ADD_ENTRY_LISTENER),
            Decision::Data(ResourceType::Map, Action::Listen)
        );
    }

    #[test]
    fn non_map_structures_distinguish_read_vs_mutating_actions() {
        // MultiMap
        assert_eq!(
            classify(OP_MULTIMAP_GET),
            Decision::Data(ResourceType::MultiMap, Action::Read)
        );
        assert_eq!(
            classify(OP_MULTIMAP_PUT),
            Decision::Data(ResourceType::MultiMap, Action::Put)
        );
        assert_eq!(
            classify(OP_MULTIMAP_REMOVE),
            Decision::Data(ResourceType::MultiMap, Action::Remove)
        );

        // Queue
        assert_eq!(
            classify(OP_QUEUE_PEEK),
            Decision::Data(ResourceType::Queue, Action::Read)
        );
        assert_eq!(
            classify(OP_QUEUE_OFFER),
            Decision::Data(ResourceType::Queue, Action::Offer)
        );
        assert_eq!(
            classify(OP_QUEUE_POLL),
            Decision::Data(ResourceType::Queue, Action::Poll)
        );
        assert_eq!(
            classify(OP_QUEUE_REMOVE),
            Decision::Data(ResourceType::Queue, Action::Remove)
        );

        // List & Set
        assert_eq!(
            classify(OP_LIST_GET_ALL),
            Decision::Data(ResourceType::List, Action::Read)
        );
        assert_eq!(
            classify(OP_LIST_ADD),
            Decision::Data(ResourceType::List, Action::Put)
        );
        assert_eq!(
            classify(OP_LIST_CLEAR),
            Decision::Data(ResourceType::List, Action::Remove)
        );
        assert_eq!(
            classify(OP_SET_GET_ALL),
            Decision::Data(ResourceType::Set, Action::Read)
        );
        assert_eq!(
            classify(OP_SET_ADD),
            Decision::Data(ResourceType::Set, Action::Put)
        );
        assert_eq!(
            classify(OP_SET_REMOVE),
            Decision::Data(ResourceType::Set, Action::Remove)
        );

        // Ringbuffer & Topic & PNCounter
        assert_eq!(
            classify(OP_RINGBUFFER_READ_ONE),
            Decision::Data(ResourceType::Ringbuffer, Action::Read)
        );
        assert_eq!(
            classify(OP_RINGBUFFER_ADD),
            Decision::Data(ResourceType::Ringbuffer, Action::Put)
        );
        assert_eq!(
            classify(OP_TOPIC_PUBLISH),
            Decision::Data(ResourceType::Topic, Action::Put)
        );
        assert_eq!(
            classify(OP_TOPIC_ADD_MESSAGE_LISTENER),
            Decision::Data(ResourceType::Topic, Action::Listen)
        );
        assert_eq!(
            classify(OP_PN_COUNTER_GET),
            Decision::Data(ResourceType::PnCounter, Action::Read)
        );
        assert_eq!(
            classify(OP_PN_COUNTER_ADD),
            Decision::Data(ResourceType::PnCounter, Action::Put)
        );

        // Cache & ReplicatedMap
        assert_eq!(
            classify(OP_CACHE_GET),
            Decision::Data(ResourceType::Cache, Action::Read)
        );
        assert_eq!(
            classify(OP_CACHE_PUT),
            Decision::Data(ResourceType::Cache, Action::Put)
        );
        assert_eq!(
            classify(OP_CACHE_REMOVE),
            Decision::Data(ResourceType::Cache, Action::Remove)
        );
        assert_eq!(
            classify(OP_REPLICATED_MAP_GET),
            Decision::Data(ResourceType::ReplicatedMap, Action::Read)
        );
        assert_eq!(
            classify(OP_REPLICATED_MAP_PUT),
            Decision::Data(ResourceType::ReplicatedMap, Action::Put)
        );
        assert_eq!(
            classify(OP_REPLICATED_MAP_REMOVE),
            Decision::Data(ResourceType::ReplicatedMap, Action::Remove)
        );

        // Executor, FlakeId, HLL, Txn, CP, Jet, SQL
        assert_eq!(
            classify(OP_EXECUTOR_SUBMIT_TO_PARTITION),
            Decision::Data(ResourceType::Executor, Action::Put)
        );
        assert_eq!(
            classify(OP_FLAKE_ID_NEW_ID_BATCH),
            Decision::Data(ResourceType::FlakeId, Action::Read)
        );
        assert_eq!(
            classify(OP_HLL_ESTIMATE),
            Decision::Data(ResourceType::Hll, Action::Read)
        );
        assert_eq!(
            classify(OP_HLL_ADD),
            Decision::Data(ResourceType::Hll, Action::Put)
        );
        assert_eq!(
            classify(OP_TXN_CREATE),
            Decision::Data(ResourceType::Txn, Action::Create)
        );
        assert_eq!(
            classify(OP_TXN_COMMIT),
            Decision::Data(ResourceType::Txn, Action::Put)
        );
        assert_eq!(
            classify(OP_TXN_ROLLBACK),
            Decision::Data(ResourceType::Txn, Action::Remove)
        );
        assert_eq!(
            classify(OP_FENCED_LOCK_LOCK),
            Decision::Data(ResourceType::Lock, Action::Lock)
        );
        assert_eq!(
            classify(OP_FENCED_LOCK_GET_OWNERSHIP),
            Decision::Data(ResourceType::Lock, Action::Read)
        );
        assert_eq!(
            classify(OP_ATOMIC_LONG_GET),
            Decision::Data(ResourceType::Cp, Action::Read)
        );
        assert_eq!(
            classify(OP_ATOMIC_LONG_SET),
            Decision::Data(ResourceType::Cp, Action::Put)
        );
        assert_eq!(
            classify(OP_CPMAP_REMOVE),
            Decision::Data(ResourceType::Cp, Action::Remove)
        );
        assert_eq!(
            classify(OP_JET_SUBMIT_JOB),
            Decision::Data(ResourceType::Jet, Action::Put)
        );
        assert_eq!(
            classify(OP_JET_GET_JOB_STATUS),
            Decision::Data(ResourceType::Jet, Action::Read)
        );
        assert_eq!(
            classify(OP_SQL_EXECUTE),
            Decision::Data(ResourceType::Sql, Action::Put)
        );
        assert_eq!(
            classify(OP_SQL_FETCH),
            Decision::Data(ResourceType::Sql, Action::Read)
        );
    }

    #[test]
    fn infra_strictly_restricted_to_preauth_and_no_wildcard_bypass() {
        // ONLY 256, 512, 5632 are pre-auth Infra.
        assert_eq!(classify(OP_CLIENT_AUTHENTICATION), Decision::Infra);
        assert_eq!(classify(OP_CLIENT_AUTHENTICATION_CUSTOM), Decision::Infra);
        assert_eq!(classify(OP_CLIENT_TPC_AUTHENTICATION), Decision::Infra);

        // Post-auth client control ops require Authenticated.
        assert_eq!(
            classify(OP_CLIENT_ADD_CLUSTER_VIEW_LISTENER),
            Decision::Authenticated
        );
        assert_eq!(classify(OP_CLIENT_CREATE_PROXY), Decision::Authenticated);
        assert_eq!(classify(OP_CLIENT_SEND_SCHEMA), Decision::Authenticated);
        assert_eq!(classify(OP_CLIENT_FETCH_SCHEMA), Decision::Authenticated);
        assert_eq!(
            classify(OP_CLIENT_SEND_ALL_SCHEMAS),
            Decision::Authenticated
        );
        assert_eq!(classify(OP_CP_SESSION_CREATE), Decision::Authenticated);

        // Unmapped service-0 op must fail closed (Unknown), never Infra!
        assert_eq!(classify(999), Decision::Unknown);
        assert_eq!(classify(0), Decision::Unknown);

        // All 40 Management Center operations are AdminOnly.
        for op in [
            OP_MC_READ_METRICS,
            OP_MC_CHANGE_CLUSTER_STATE,
            OP_MC_GET_MAP_CONFIG,
            OP_MC_UPDATE_MAP_CONFIG,
            OP_MC_GET_MEMBER_CONFIG,
            OP_MC_RUN_GC,
            OP_MC_GET_THREAD_DUMP,
            OP_MC_SHUTDOWN_MEMBER,
            OP_MC_PROMOTE_LITE_MEMBER,
            OP_MC_GET_SYSTEM_PROPERTIES,
            OP_MC_GET_TIMED_MEMBER_STATE,
            OP_MC_MATCH_MC_CONFIG,
            OP_MC_APPLY_MC_CONFIG,
            OP_MC_GET_CLUSTER_METADATA,
            OP_MC_SHUTDOWN_CLUSTER,
            OP_MC_CHANGE_CLUSTER_VERSION,
            OP_MC_RUN_SCRIPT,
            OP_MC_RUN_CONSOLE_COMMAND,
            OP_MC_CHANGE_WAN_REPLICATION_STATE,
            OP_MC_CLEAR_WAN_QUEUES,
            OP_MC_ADD_WAN_BATCH_PUBLISHER_CONFIG,
            OP_MC_WAN_SYNC_MAP,
            OP_MC_CHECK_WAN_CONSISTENCY,
            OP_MC_POLL_MC_EVENTS,
            OP_MC_GET_CP_MEMBERS,
            OP_MC_PROMOTE_TO_CP_MEMBER,
            OP_MC_REMOVE_CP_MEMBER,
            OP_MC_RESET_CP_SUBSYSTEM,
            OP_MC_TRIGGER_PARTIAL_START,
            OP_MC_TRIGGER_FORCE_START,
            OP_MC_TRIGGER_HOT_RESTART_BACKUP,
            OP_MC_INTERRUPT_HOT_RESTART_BACKUP,
            OP_MC_RESET_QUEUE_AGE_STATISTICS,
            OP_MC_RELOAD_CONFIG,
            OP_MC_UPDATE_CONFIG,
            OP_MC_FORCE_CLOSE_CP_SESSION,
            OP_MC_DEMOTE_DATA_MEMBER,
            OP_MC_OP38_GET_STRING,
            OP_MC_UPDATE_DIAGNOSTICS_CONFIG,
            OP_MC_GET_DIAGNOSTICS_CONFIG,
        ] {
            assert_eq!(classify(op), Decision::AdminOnly);
        }
    }

    #[test]
    fn create_proxy_classification() {
        assert_eq!(
            classify_create_proxy("hz:impl:mapService"),
            Some((ResourceType::Map, Action::Create))
        );
        assert_eq!(
            classify_create_proxy("hz:impl:queueService"),
            Some((ResourceType::Queue, Action::Create))
        );
        assert_eq!(
            classify_create_proxy("hz:impl:cacheService"),
            Some((ResourceType::Cache, Action::Create))
        );
        assert_eq!(
            classify_create_proxy("hz:impl:flakeIdGeneratorService"),
            Some((ResourceType::FlakeId, Action::Create))
        );
        assert_eq!(classify_create_proxy("hz:impl:unknownService"), None);
    }

    #[test]
    fn sql_access_checks_sql_and_every_table_map_grant() {
        let orders_reader = Principal {
            name: "reader".into(),
            grants: vec![
                Permission {
                    resource_type: ResourceType::Sql,
                    name: "*".into(),
                    actions: ActionSet::of(Action::Read),
                },
                Permission {
                    resource_type: ResourceType::Map,
                    name: "orders*".into(),
                    actions: ActionSet::of(Action::Read),
                },
            ],
            is_admin: false,
        };
        assert!(check_sql_access(
            &orders_reader,
            SqlOpKind::Select,
            &["orders1".into()]
        ));
        // Joining a table not covered by grant must fail.
        assert!(!check_sql_access(
            &orders_reader,
            SqlOpKind::Select,
            &["orders1".into(), "secrets".into()]
        ));
        // Write SQL op denied for read-only principal.
        assert!(!check_sql_access(
            &orders_reader,
            SqlOpKind::Insert,
            &["orders1".into()]
        ));
        assert!(!check_sql_access(
            &orders_reader,
            SqlOpKind::CreateMapping,
            &["orders1".into()]
        ));

        // Missing ResourceType::Sql grant denies even if Map is granted.
        let map_only = Principal {
            name: "map-only".into(),
            grants: vec![Permission {
                resource_type: ResourceType::Map,
                name: "*".into(),
                actions: ActionSet::all(),
            }],
            is_admin: false,
        };
        assert!(!check_sql_access(
            &map_only,
            SqlOpKind::Select,
            &["orders1".into()]
        ));

        // Unauthenticated principal denied.
        assert!(!check_sql_access(
            &Principal::unauthenticated(),
            SqlOpKind::Select,
            &["orders1".into()]
        ));

        // Admin allowed.
        assert!(check_sql_access(
            &Principal::anonymous_full(),
            SqlOpKind::Insert,
            &["orders1".into()]
        ));
    }

    #[test]
    fn resource_name_is_first_string_frame() {
        let initial: &[u8] = &[0u8; 24];
        let name: &[u8] = b"orders";
        let frames: Vec<&[u8]> = vec![initial, name];
        assert_eq!(resource_name(&frames), Some("orders"));
    }

    /// COVERAGE GUARD: every message type the server dispatches must classify to
    /// something other than `Unknown`, so no operation silently bypasses authz.
    #[test]
    fn every_dispatched_op_is_classified() {
        const DISPATCHED: &[i32] = &[
            OP_CLIENT_AUTHENTICATION,
            OP_CLIENT_AUTHENTICATION_CUSTOM,
            OP_CLIENT_ADD_CLUSTER_VIEW_LISTENER,
            OP_CLIENT_CREATE_PROXY,
            OP_CLIENT_STATISTICS,
            OP_CLIENT_LOCAL_BACKUP_LISTENER,
            OP_CLIENT_SEND_SCHEMA,
            OP_CLIENT_FETCH_SCHEMA,
            OP_CLIENT_SEND_ALL_SCHEMAS,
            OP_CLIENT_TPC_AUTHENTICATION,
            OP_MAP_PUT,
            OP_MAP_GET,
            OP_MAP_REMOVE,
            OP_MAP_REPLACE,
            OP_MAP_CONTAINS_KEY,
            OP_MAP_CONTAINS_VALUE,
            OP_MAP_DELETE,
            OP_MAP_PUT_IF_ABSENT,
            OP_MAP_SET,
            OP_MAP_LOCK,
            OP_MAP_TRY_LOCK,
            OP_MAP_IS_LOCKED,
            OP_MAP_UNLOCK,
            OP_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE,
            OP_MAP_ADD_ENTRY_LISTENER,
            OP_MAP_ADD_PARTITION_LOST_LISTENER,
            OP_MAP_KEY_SET,
            OP_MAP_GET_ALL,
            OP_MAP_VALUES,
            OP_MAP_ENTRY_SET,
            OP_MAP_KEY_SET_WITH_PREDICATE,
            OP_MAP_VALUES_WITH_PREDICATE,
            OP_MAP_ENTRIES_WITH_PREDICATE,
            OP_MAP_ADD_INDEX,
            OP_MAP_SIZE,
            OP_MAP_IS_EMPTY,
            OP_MAP_PUT_ALL,
            OP_MAP_CLEAR,
            OP_MAP_EXECUTE_ON_KEY,
            OP_MAP_FORCE_UNLOCK,
            OP_MAP_PROJECT,
            OP_MAP_PROJECT_WITH_PREDICATE,
            OP_MAP_FETCH_NEAR_CACHE_METADATA,
            OP_MAP_ADD_NEAR_CACHE_LISTENER,
            OP_MAP_AGGREGATE,
            OP_MAP_AGGREGATE_WITH_PREDICATE,
            OP_MULTIMAP_PUT,
            OP_MULTIMAP_GET,
            OP_MULTIMAP_REMOVE,
            OP_MULTIMAP_SIZE,
            OP_MULTIMAP_VALUE_COUNT,
            OP_QUEUE_OFFER,
            OP_QUEUE_SIZE,
            OP_QUEUE_REMOVE,
            OP_QUEUE_POLL,
            OP_QUEUE_PEEK,
            OP_QUEUE_CONTAINS,
            OP_QUEUE_CLEAR,
            OP_QUEUE_IS_EMPTY,
            OP_TOPIC_PUBLISH,
            OP_TOPIC_ADD_MESSAGE_LISTENER,
            OP_TOPIC_REMOVE_MESSAGE_LISTENER,
            OP_TOPIC_PUBLISH_ALL,
            OP_LIST_SIZE,
            OP_LIST_CONTAINS,
            OP_LIST_ADD,
            OP_LIST_REMOVE,
            OP_LIST_CLEAR,
            OP_LIST_GET_ALL,
            OP_LIST_IS_EMPTY,
            OP_LIST_GET,
            OP_SET_SIZE,
            OP_SET_CONTAINS,
            OP_SET_ADD,
            OP_SET_REMOVE,
            OP_SET_CLEAR,
            OP_SET_GET_ALL,
            OP_FENCED_LOCK_LOCK,
            OP_FENCED_LOCK_TRY_LOCK,
            OP_FENCED_LOCK_UNLOCK,
            OP_FENCED_LOCK_GET_OWNERSHIP,
            OP_EXECUTOR_SUBMIT_TO_PARTITION,
            OP_EXECUTOR_SUBMIT_TO_MEMBER,
            OP_ATOMIC_LONG_ADD_AND_GET,
            OP_ATOMIC_LONG_COMPARE_AND_SET,
            OP_ATOMIC_LONG_GET,
            OP_ATOMIC_LONG_GET_AND_ADD,
            OP_ATOMIC_LONG_GET_AND_SET,
            OP_ATOMIC_LONG_SET,
            OP_ATOMIC_REF_COMPARE_AND_SET,
            OP_ATOMIC_REF_CONTAINS,
            OP_ATOMIC_REF_GET,
            OP_ATOMIC_REF_SET,
            OP_CDL_TRY_SET_COUNT,
            OP_CDL_COUNT_DOWN,
            OP_CDL_GET_COUNT,
            OP_SEM_INIT,
            OP_SEM_ACQUIRE,
            OP_SEM_RELEASE,
            OP_SEM_DRAIN,
            OP_SEM_AVAILABLE_PERMITS,
            OP_REPLICATED_MAP_PUT,
            OP_REPLICATED_MAP_SIZE,
            OP_REPLICATED_MAP_IS_EMPTY,
            OP_REPLICATED_MAP_CONTAINS_KEY,
            OP_REPLICATED_MAP_CONTAINS_VALUE,
            OP_REPLICATED_MAP_GET,
            OP_REPLICATED_MAP_REMOVE,
            OP_REPLICATED_MAP_PUT_ALL,
            OP_REPLICATED_MAP_CLEAR,
            OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE,
            OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE,
            OP_REPLICATED_MAP_ADD_ENTRY_LISTENER_TO_KEY,
            OP_REPLICATED_MAP_ADD_ENTRY_LISTENER,
            OP_REPLICATED_MAP_REMOVE_ENTRY_LISTENER,
            OP_REPLICATED_MAP_KEY_SET,
            OP_REPLICATED_MAP_VALUES,
            OP_REPLICATED_MAP_ENTRY_SET,
            OP_REPLICATED_MAP_ADD_NEAR_CACHE_ENTRY_LISTENER,
            OP_TXN_MAP_PUT,
            OP_CACHE_ADD_ENTRY_LISTENER,
            OP_CACHE_CLEAR,
            OP_CACHE_REMOVE_ALL_KEYS,
            OP_CACHE_REMOVE_ALL,
            OP_CACHE_CONTAINS_KEY,
            OP_CACHE_CREATE_CONFIG,
            OP_CACHE_DESTROY,
            OP_CACHE_GET_ALL,
            OP_CACHE_GET_AND_REMOVE,
            OP_CACHE_GET_AND_REPLACE,
            OP_CACHE_GET_CONFIG,
            OP_CACHE_GET,
            OP_CACHE_ITERATE,
            OP_CACHE_LISTENER_REGISTRATION,
            OP_CACHE_PUT_IF_ABSENT,
            OP_CACHE_PUT,
            OP_CACHE_REMOVE_ENTRY_LISTENER,
            OP_CACHE_REMOVE_INVALIDATION_LISTENER,
            OP_CACHE_REMOVE,
            OP_CACHE_REPLACE,
            OP_CACHE_SIZE,
            OP_CACHE_PUT_ALL,
            OP_CACHE_ITERATE_ENTRIES,
            OP_CACHE_ADD_NEAR_CACHE_INVALIDATION_LISTENER,
            OP_CACHE_FETCH_NEAR_CACHE_INVALIDATION_METADATA,
            OP_CACHE_SET_EXPIRY_POLICY,
            OP_XA_TXN_CREATE,
            OP_TXN_COMMIT,
            OP_TXN_CREATE,
            OP_TXN_ROLLBACK,
            OP_RINGBUFFER_SIZE,
            OP_RINGBUFFER_TAIL_SEQUENCE,
            OP_RINGBUFFER_HEAD_SEQUENCE,
            OP_RINGBUFFER_CAPACITY,
            OP_RINGBUFFER_REMAINING_CAPACITY,
            OP_RINGBUFFER_ADD,
            OP_RINGBUFFER_READ_ONE,
            OP_RINGBUFFER_ADD_ALL,
            OP_RINGBUFFER_READ_MANY,
            OP_HLL_ADD,
            OP_HLL_ESTIMATE,
            OP_FLAKE_ID_NEW_ID_BATCH,
            OP_PN_COUNTER_GET,
            OP_PN_COUNTER_ADD,
            OP_PN_COUNTER_GET_REPLICA_COUNT,
            OP_CP_SESSION_CREATE,
            OP_CP_SESSION_CLOSE,
            OP_CP_SESSION_HEARTBEAT,
            OP_CP_SESSION_GENERATE_THREAD_ID,
            OP_MC_READ_METRICS,
            OP_MC_CHANGE_CLUSTER_STATE,
            OP_MC_GET_MAP_CONFIG,
            OP_MC_UPDATE_MAP_CONFIG,
            OP_MC_GET_MEMBER_CONFIG,
            OP_MC_RUN_GC,
            OP_MC_GET_THREAD_DUMP,
            OP_MC_SHUTDOWN_MEMBER,
            OP_MC_PROMOTE_LITE_MEMBER,
            OP_MC_GET_SYSTEM_PROPERTIES,
            OP_MC_GET_TIMED_MEMBER_STATE,
            OP_MC_MATCH_MC_CONFIG,
            OP_MC_APPLY_MC_CONFIG,
            OP_MC_GET_CLUSTER_METADATA,
            OP_MC_SHUTDOWN_CLUSTER,
            OP_MC_CHANGE_CLUSTER_VERSION,
            OP_MC_RUN_SCRIPT,
            OP_MC_RUN_CONSOLE_COMMAND,
            OP_MC_CHANGE_WAN_REPLICATION_STATE,
            OP_MC_CLEAR_WAN_QUEUES,
            OP_MC_ADD_WAN_BATCH_PUBLISHER_CONFIG,
            OP_MC_WAN_SYNC_MAP,
            OP_MC_CHECK_WAN_CONSISTENCY,
            OP_MC_POLL_MC_EVENTS,
            OP_MC_GET_CP_MEMBERS,
            OP_MC_PROMOTE_TO_CP_MEMBER,
            OP_MC_REMOVE_CP_MEMBER,
            OP_MC_RESET_CP_SUBSYSTEM,
            OP_MC_TRIGGER_PARTIAL_START,
            OP_MC_TRIGGER_FORCE_START,
            OP_MC_TRIGGER_HOT_RESTART_BACKUP,
            OP_MC_INTERRUPT_HOT_RESTART_BACKUP,
            OP_MC_RESET_QUEUE_AGE_STATISTICS,
            OP_MC_RELOAD_CONFIG,
            OP_MC_UPDATE_CONFIG,
            OP_MC_FORCE_CLOSE_CP_SESSION,
            OP_MC_DEMOTE_DATA_MEMBER,
            OP_MC_OP38_GET_STRING,
            OP_MC_UPDATE_DIAGNOSTICS_CONFIG,
            OP_MC_GET_DIAGNOSTICS_CONFIG,
            OP_SQL_CLOSE,
            OP_SQL_EXECUTE,
            OP_SQL_FETCH,
            OP_CPMAP_GET,
            OP_CPMAP_PUT,
            OP_CPMAP_SET,
            OP_CPMAP_REMOVE,
            OP_CPMAP_DELETE,
            OP_CPMAP_CAS,
            OP_CPMAP_PUT_IF_ABSENT,
            OP_JET_SUBMIT_JOB,
            OP_JET_GET_JOB_STATUS,
            OP_JET_JOIN_SUBMITTED_JOB,
        ];
        for &id in DISPATCHED {
            assert_ne!(
                classify(id),
                Decision::Unknown,
                "msg_type {id} (service {}) is unclassified — it would bypass or wrongly deny authz",
                id >> 16
            );
        }
    }
}
