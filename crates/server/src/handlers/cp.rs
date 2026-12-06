use crate::handlers::{error_response, invalid_arg_response};
use crate::member_thread::Replicator;
use protocol::frame::Frame;
use protocol::message::set_correlation_id;

/// The CP group a request targets: the name carried in its RaftGroupId (frame 3 of a
/// CP request — BEGIN, [seed,id], name, END), or "default" when absent/empty.
fn cp_group_name(req: &[Frame]) -> String {
    let name = req
        .get(3)
        .map(|f| String::from_utf8_lossy(&f.content).into_owned())
        .unwrap_or_default();
    if name.is_empty() {
        "default".to_string()
    } else {
        name
    }
}

fn cp_unavailable(corr: i64) -> Vec<Vec<Frame>> {
    let mut e = error_response(
        42,
        "com.hazelcast.cp.exception.CPSubsystemException",
        "CP subsystem is not enabled on this member",
    );
    set_correlation_id(&mut e, corr);
    vec![e]
}

fn cp_queue_saturated(corr: i64) -> Vec<Vec<Frame>> {
    let mut e = error_response(
        42,
        "com.hazelcast.cp.exception.CPSubsystemException",
        "CP subsystem queue saturated",
    );
    set_correlation_id(&mut e, corr);
    vec![e]
}

fn submit_cp_or_err(
    rep: &Replicator,
    group: &str,
    conn_id: u64,
    corr: i64,
    resp_type: i32,
    kind: crate::member_thread::ReplyKind,
    command: Vec<u8>,
) -> Vec<Vec<Frame>> {
    if rep.submit_cp(group, conn_id, corr, resp_type, kind, command) {
        vec![] // deferred: delivered after lease-read or Raft commit
    } else {
        cp_queue_saturated(corr)
    }
}

/// Dispatch an AtomicLong CP request (linearizable reads served via `has_read_lease`
/// in `cp_driver` when leader holds a valid lease; writes replicate via Raft).
fn cp_atomiclong(
    msg_type: i32,
    req: &[Frame],
    conn_id: u64,
    corr: i64,
    replicator: Option<&Replicator>,
) -> Vec<Vec<Frame>> {
    use crate::member_thread::ReplyKind;
    use codecs::atomiclong::AtomicLongOp as Op;
    use raft::atomiclong::AlOp;

    let Some(rep) = replicator else {
        return cp_unavailable(corr);
    };
    let Some(dec) = codecs::atomiclong::decode_request(msg_type, req) else {
        return invalid_arg_response("Invalid AtomicLong request");
    };
    let resp_type = codecs::atomiclong::response_type(msg_type).unwrap_or(msg_type + 1);
    let (op, kind) = match dec.op {
        Op::Get => (AlOp::Get, ReplyKind::Long),
        Op::Set(v) => (AlOp::Set(v), ReplyKind::Void),
        Op::GetAndSet(v) => (AlOp::GetAndSet(v), ReplyKind::Long),
        Op::AddAndGet(v) => (AlOp::AddAndGet(v), ReplyKind::Long),
        Op::GetAndAdd(v) => (AlOp::GetAndAdd(v), ReplyKind::Long),
        Op::CompareAndSet(e, u) => (AlOp::CompareAndSet(e, u), ReplyKind::Bool),
    };
    let command = raft::cp::al_command(&dec.name, &op);
    submit_cp_or_err(
        rep,
        &cp_group_name(req),
        conn_id,
        corr,
        resp_type,
        kind,
        command,
    )
}

fn cp_cpmap(
    msg_type: i32,
    req: &[Frame],
    conn_id: u64,
    corr: i64,
    replicator: Option<&Replicator>,
) -> Vec<Vec<Frame>> {
    use crate::member_thread::ReplyKind;
    use codecs::cpmap::CpMapReq as R;
    use raft::cpmap::MapOp;

    let Some(rep) = replicator else {
        return cp_unavailable(corr);
    };
    let Some(dec) = codecs::cpmap::decode_request(msg_type, req) else {
        return invalid_arg_response("Invalid CPMap request");
    };
    let resp_type = msg_type + 1;
    let (op, kind) = match dec.op {
        R::Get(k) => (MapOp::Get(k), ReplyKind::Data),
        R::Put(k, v) => (MapOp::Put(k, v), ReplyKind::Data),
        R::Set(k, v) => (MapOp::Set(k, v), ReplyKind::Void),
        R::Remove(k) => (MapOp::Remove(k), ReplyKind::Data),
        R::Delete(k) => (MapOp::Remove(k), ReplyKind::Void),
        R::CompareAndSet(k, e, n) => (MapOp::CompareAndSet(k, e, n), ReplyKind::Bool),
        R::PutIfAbsent(k, v) => (MapOp::PutIfAbsent(k, v), ReplyKind::Data),
    };
    submit_cp_or_err(
        rep,
        &cp_group_name(req),
        conn_id,
        corr,
        resp_type,
        kind,
        raft::cp::cm_command(&dec.name, &op),
    )
}

fn cp_atomicref(
    msg_type: i32,
    req: &[Frame],
    conn_id: u64,
    corr: i64,
    replicator: Option<&Replicator>,
) -> Vec<Vec<Frame>> {
    use crate::member_thread::ReplyKind;
    use codecs::atomicref::ArReq;
    use raft::atomicref::ArOp;

    let Some(rep) = replicator else {
        return cp_unavailable(corr);
    };
    let Some(dec) = codecs::atomicref::decode_request(msg_type, req) else {
        return invalid_arg_response("Invalid AtomicReference request");
    };
    let resp_type = codecs::atomicref::response_type(msg_type).unwrap_or(msg_type + 1);
    let (op, kind) = match dec.op {
        ArReq::Get => (ArOp::Get, ReplyKind::Data),
        ArReq::Set { new, return_old } if return_old => (ArOp::GetAndSet(new), ReplyKind::Data),
        ArReq::Set { new, .. } => (ArOp::Set(new), ReplyKind::Data),
        ArReq::CompareAndSet { old, new } => (ArOp::CompareAndSet(old, new), ReplyKind::Bool),
        ArReq::Contains { value } => (ArOp::Contains(value), ReplyKind::Bool),
    };
    let command = raft::cp::ar_command(&dec.name, &op);
    submit_cp_or_err(
        rep,
        &cp_group_name(req),
        conn_id,
        corr,
        resp_type,
        kind,
        command,
    )
}

fn cp_counter(
    msg_type: i32,
    req: &[Frame],
    conn_id: u64,
    corr: i64,
    replicator: Option<&Replicator>,
) -> Vec<Vec<Frame>> {
    use crate::member_thread::ReplyKind;
    use codecs::cpcount::CpCountReq as R;
    use raft::countdownlatch::CdlOp;
    use raft::semaphore::SemOp;

    let Some(rep) = replicator else {
        return cp_unavailable(corr);
    };
    let Some(dec) = codecs::cpcount::decode_request(msg_type, req) else {
        return invalid_arg_response("Invalid CP counter request");
    };
    let resp_type = codecs::cpcount::response_type(msg_type).unwrap_or(msg_type + 1);
    let (command, kind) = match dec.op {
        R::CdlGetCount => (
            raft::cp::cdl_command(&dec.name, &CdlOp::GetCount),
            ReplyKind::Int,
        ),
        R::CdlCountDown => (
            raft::cp::cdl_command(&dec.name, &CdlOp::CountDown),
            ReplyKind::Void,
        ),
        R::CdlTrySetCount(n) => (
            raft::cp::cdl_command(&dec.name, &CdlOp::TrySetCount(n)),
            ReplyKind::Bool,
        ),
        R::SemInit(n) => (
            raft::cp::sem_command(&dec.name, &SemOp::Init(n)),
            ReplyKind::Bool,
        ),
        R::SemAcquire(n) => (
            raft::cp::sem_command(
                &dec.name,
                &SemOp::Acquire {
                    permits: n,
                    session: dec.session,
                },
            ),
            ReplyKind::Bool,
        ),
        R::SemRelease(n) => (
            raft::cp::sem_command(
                &dec.name,
                &SemOp::Release {
                    permits: n,
                    session: dec.session,
                },
            ),
            ReplyKind::Bool,
        ),
        R::SemDrain => (
            raft::cp::sem_command(
                &dec.name,
                &SemOp::Drain {
                    session: dec.session,
                },
            ),
            ReplyKind::Int,
        ),
        R::SemAvailablePermits => (
            raft::cp::sem_command(&dec.name, &SemOp::AvailablePermits),
            ReplyKind::Int,
        ),
    };
    submit_cp_or_err(
        rep,
        &cp_group_name(req),
        conn_id,
        corr,
        resp_type,
        kind,
        command,
    )
}

fn cp_fencedlock(
    msg_type: i32,
    req: &[Frame],
    conn_id: u64,
    corr: i64,
    replicator: Option<&Replicator>,
) -> Vec<Vec<Frame>> {
    use crate::member_thread::ReplyKind;
    use codecs::fencedlock::FlReq;
    use raft::fencedlock::FlOp;

    let Some(rep) = replicator else {
        return cp_unavailable(corr);
    };
    let Some(dec) = codecs::fencedlock::decode_request(msg_type, req) else {
        return invalid_arg_response("Invalid FencedLock request");
    };
    let resp_type = codecs::fencedlock::response_type(msg_type).unwrap_or(msg_type + 1);
    let (session, thread) = (dec.session, dec.thread);
    let (op, kind) = match dec.op {
        FlReq::Lock => (FlOp::Lock { session, thread }, ReplyKind::Long),
        FlReq::TryLock => (FlOp::TryLock { session, thread }, ReplyKind::Long),
        FlReq::Unlock => (FlOp::Unlock { session, thread }, ReplyKind::Bool),
        FlReq::GetLockOwnershipState => (FlOp::GetLockOwnershipState, ReplyKind::LockOwnership),
    };
    let command = raft::cp::fl_command(&dec.name, &op);
    submit_cp_or_err(
        rep,
        &cp_group_name(req),
        conn_id,
        corr,
        resp_type,
        kind,
        command,
    )
}

fn cp_session(
    msg_type: i32,
    req: &[Frame],
    conn_id: u64,
    corr: i64,
    replicator: Option<&Replicator>,
) -> Vec<Vec<Frame>> {
    use crate::member_thread::ReplyKind;
    use codecs::cpsession::CpSessionReq as R;
    use raft::session::SessOp;

    let Some(rep) = replicator else {
        return cp_unavailable(corr);
    };
    let Some(dec) = codecs::cpsession::decode_request(msg_type, req) else {
        return invalid_arg_response("Invalid CPSession request");
    };
    let resp_type = codecs::cpsession::response_type(msg_type).unwrap_or(msg_type + 1);
    let (op, kind) = match dec {
        R::Create => (SessOp::Create, ReplyKind::Session),
        R::Close(id) => (SessOp::Close(id), ReplyKind::Bool),
        R::Heartbeat(id) => (SessOp::Heartbeat(id), ReplyKind::Void),
        R::GenerateThreadId => (SessOp::GenerateThreadId, ReplyKind::Long),
    };
    submit_cp_or_err(
        rep,
        &cp_group_name(req),
        conn_id,
        corr,
        resp_type,
        kind,
        raft::cp::sess_command(&op),
    )
}

pub(super) fn handle_cp(
    msg_type: i32,
    req: &[Frame],
    conn_id: u64,
    corr: i64,
    replicator: Option<&Replicator>,
) -> Option<Vec<Vec<Frame>>> {
    match msg_type {
        t if codecs::atomiclong::is_atomiclong(t) => {
            Some(cp_atomiclong(t, req, conn_id, corr, replicator))
        }
        t if codecs::atomicref::is_atomicref(t) => {
            Some(cp_atomicref(t, req, conn_id, corr, replicator))
        }
        t if codecs::cpmap::is_cpmap(t) => Some(cp_cpmap(t, req, conn_id, corr, replicator)),
        t if codecs::cpcount::is_cp_count(t) => Some(cp_counter(t, req, conn_id, corr, replicator)),
        t if codecs::cpsession::is_cp_session(t) => {
            Some(cp_session(t, req, conn_id, corr, replicator))
        }
        t if codecs::fencedlock::is_fencedlock(t) => {
            Some(cp_fencedlock(t, req, conn_id, corr, replicator))
        }
        _ => None,
    }
}
