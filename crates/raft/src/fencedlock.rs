//! `FencedLock` as a deterministic replicated state machine: mutual exclusion
//! with a **monotonic fencing token**. Each successful acquisition of a free lock
//! returns a strictly increasing fence, so a client that stalls and loses the
//! lock can be fenced off by comparing tokens. Reentrant for the same
//! `(session, thread)` owner.
//!
//! v1 is non-blocking (lock == tryLock: it fails immediately if another owner
//! holds it); session-expiry auto-release is driven by CP sessions via
//! [`FencedLockSm::release_session`]. [`FlOp::GetLockOwnershipState`] returns
//! the 4-field ownership state `(fence, lock_count, session_id, thread_id)`.

use crate::cp::CpReply;
use std::collections::HashMap;

/// Snapshot of a FencedLock's current ownership state (Hazelcast's 4-field
/// `FencedLockOwnershipState`). When unlocked: `fence=0, lock_count=0,
/// session_id=-1, thread_id=-1`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LockOwnershipState {
    pub fence: i64,
    pub lock_count: i32,
    pub session_id: i64,
    pub thread_id: i64,
}

impl LockOwnershipState {
    pub const UNLOCKED: LockOwnershipState = LockOwnershipState {
        fence: 0,
        lock_count: 0,
        session_id: -1,
        thread_id: -1,
    };

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(28);
        buf.extend_from_slice(&self.fence.to_le_bytes());
        buf.extend_from_slice(&self.lock_count.to_le_bytes());
        buf.extend_from_slice(&self.session_id.to_le_bytes());
        buf.extend_from_slice(&self.thread_id.to_le_bytes());
        buf
    }

    pub fn from_bytes(b: &[u8]) -> Option<LockOwnershipState> {
        if b.len() < 28 {
            return None;
        }
        Some(LockOwnershipState {
            fence: i64::from_le_bytes(b[0..8].try_into().ok()?),
            lock_count: i32::from_le_bytes(b[8..12].try_into().ok()?),
            session_id: i64::from_le_bytes(b[12..20].try_into().ok()?),
            thread_id: i64::from_le_bytes(b[20..28].try_into().ok()?),
        })
    }
}

/// A FencedLock operation, identified by its `(session, thread)` owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlOp {
    Lock { session: i64, thread: i64 },
    TryLock { session: i64, thread: i64 },
    Unlock { session: i64, thread: i64 },
    GetLockOwnershipState,
}

const TAG_LOCK: u8 = 0;
const TAG_TRY_LOCK: u8 = 1;
const TAG_UNLOCK: u8 = 2;
const TAG_GET_OWNERSHIP: u8 = 3;

fn owner(op: &FlOp) -> (i64, i64) {
    match *op {
        FlOp::Lock { session, thread }
        | FlOp::TryLock { session, thread }
        | FlOp::Unlock { session, thread } => (session, thread),
        FlOp::GetLockOwnershipState => (0, 0),
    }
}

pub fn encode(name: &str, op: &FlOp) -> Vec<u8> {
    let tag = match op {
        FlOp::Lock { .. } => TAG_LOCK,
        FlOp::TryLock { .. } => TAG_TRY_LOCK,
        FlOp::Unlock { .. } => TAG_UNLOCK,
        FlOp::GetLockOwnershipState => TAG_GET_OWNERSHIP,
    };
    let (session, thread) = owner(op);
    let mut buf = Vec::with_capacity(17 + name.len());
    buf.push(tag);
    buf.extend_from_slice(&session.to_le_bytes());
    buf.extend_from_slice(&thread.to_le_bytes());
    buf.extend_from_slice(name.as_bytes());
    buf
}

pub fn decode(body: &[u8]) -> Option<(String, FlOp)> {
    if body.len() < 17 {
        return None;
    }
    let tag = body[0];
    let session = i64::from_le_bytes(body[1..9].try_into().ok()?);
    let thread = i64::from_le_bytes(body[9..17].try_into().ok()?);
    let op = match tag {
        TAG_LOCK => FlOp::Lock { session, thread },
        TAG_TRY_LOCK => FlOp::TryLock { session, thread },
        TAG_UNLOCK => FlOp::Unlock { session, thread },
        TAG_GET_OWNERSHIP => FlOp::GetLockOwnershipState,
        _ => return None,
    };
    let name = std::str::from_utf8(&body[17..]).ok()?.to_string();
    Some((name, op))
}

#[derive(Clone)]
struct LockState {
    fence: i64,
    session: i64,
    thread: i64,
    count: i32,
}

/// The replicated FencedLock state machine.
#[derive(Default)]
pub struct FencedLockSm {
    locks: HashMap<String, LockState>,
    /// Group-wide monotonic fence source (only ever increases).
    next_fence: i64,
}

impl FencedLockSm {
    pub fn new() -> FencedLockSm {
        FencedLockSm::default()
    }

    pub fn apply(&mut self, body: &[u8]) -> CpReply {
        self.apply_with_session_check(body, |sid| sid > 0)
    }

    /// Apply a committed FencedLock command, validating that any acquiring
    /// `session` is currently active according to `is_active`.
    pub fn apply_with_session_check(
        &mut self,
        body: &[u8],
        is_active: impl FnOnce(i64) -> bool,
    ) -> CpReply {
        let Some((name, op)) = decode(body) else {
            return CpReply::Nil;
        };
        match op {
            FlOp::Lock { session, thread } | FlOp::TryLock { session, thread } => {
                CpReply::Long(self.acquire(&name, session, thread, is_active))
            }
            FlOp::Unlock { session, thread } => CpReply::Bool(self.release(&name, session, thread)),
            FlOp::GetLockOwnershipState => CpReply::Data(Some(self.ownership(&name).to_bytes())),
        }
    }

    /// Acquire (or reenter). Returns the fence, or 0 if held by another owner,
    /// the session is invalid/inactive, or a counter/fence would overflow.
    fn acquire(
        &mut self,
        name: &str,
        session: i64,
        thread: i64,
        is_active: impl FnOnce(i64) -> bool,
    ) -> i64 {
        if session <= 0 || !is_active(session) {
            return 0;
        }
        match self.locks.get_mut(name) {
            Some(l) if l.count > 0 => {
                if l.session == session && l.thread == thread {
                    let Some(next_count) = l.count.checked_add(1) else {
                        return 0;
                    };
                    l.count = next_count;
                    l.fence // reentrant: same fence
                } else {
                    0 // held by another owner
                }
            }
            _ => {
                let Some(next_fence) = self.next_fence.checked_add(1) else {
                    return 0;
                };
                self.next_fence = next_fence;
                self.locks.insert(
                    name.to_string(),
                    LockState {
                        fence: self.next_fence,
                        session,
                        thread,
                        count: 1,
                    },
                );
                self.next_fence
            }
        }
    }

    /// Release one hold. Returns true if this owner held it.
    fn release(&mut self, name: &str, session: i64, thread: i64) -> bool {
        match self.locks.get_mut(name) {
            Some(l) if l.count > 0 && l.session == session && l.thread == thread => {
                l.count -= 1;
                if l.count == 0 {
                    self.locks.remove(name);
                }
                true
            }
            _ => false,
        }
    }

    /// Release every lock held by an expired/closed session (auto-release).
    pub fn release_session(&mut self, session: i64) {
        self.locks.retain(|_, l| l.session != session);
    }

    /// Current fence of `name` (0 if unlocked).
    pub fn fence(&self, name: &str) -> i64 {
        self.locks.get(name).map(|l| l.fence).unwrap_or(0)
    }
    pub fn is_locked(&self, name: &str) -> bool {
        self.locks.get(name).is_some_and(|l| l.count > 0)
    }

    /// Full ownership state for `name` (`UNLOCKED` when not held).
    pub fn ownership(&self, name: &str) -> LockOwnershipState {
        match self.locks.get(name) {
            Some(l) if l.count > 0 => LockOwnershipState {
                fence: l.fence,
                lock_count: l.count,
                session_id: l.session,
                thread_id: l.thread,
            },
            _ => LockOwnershipState::UNLOCKED,
        }
    }

    pub(crate) fn encode_snapshot(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.next_fence.to_le_bytes());
        out.extend_from_slice(&(self.locks.len() as u32).to_le_bytes());
        for (k, l) in &self.locks {
            out.extend_from_slice(&(k.len() as u32).to_le_bytes());
            out.extend_from_slice(k.as_bytes());
            out.extend_from_slice(&l.fence.to_le_bytes());
            out.extend_from_slice(&l.session.to_le_bytes());
            out.extend_from_slice(&l.thread.to_le_bytes());
            out.extend_from_slice(&l.count.to_le_bytes());
        }
    }

    pub(crate) fn decode_snapshot(b: &[u8], p: &mut usize) -> Option<FencedLockSm> {
        let nf_end = p.checked_add(8)?;
        let next_fence = i64::from_le_bytes(b.get(*p..nf_end)?.try_into().ok()?);
        *p = nf_end;
        let n_end = p.checked_add(4)?;
        let n = u32::from_le_bytes(b.get(*p..n_end)?.try_into().ok()?) as usize;
        *p = n_end;
        let rem = b.len().saturating_sub(*p);
        if n > rem / 32 {
            return None;
        }
        let mut locks = HashMap::with_capacity(n.min(4096));
        for _ in 0..n {
            let kl_end = p.checked_add(4)?;
            let kl = u32::from_le_bytes(b.get(*p..kl_end)?.try_into().ok()?) as usize;
            *p = kl_end;
            let k_end = p.checked_add(kl)?;
            let k = std::str::from_utf8(b.get(*p..k_end)?).ok()?.to_string();
            *p = k_end;
            let f_end = p.checked_add(8)?;
            let fence = i64::from_le_bytes(b.get(*p..f_end)?.try_into().ok()?);
            *p = f_end;
            let s_end = p.checked_add(8)?;
            let session = i64::from_le_bytes(b.get(*p..s_end)?.try_into().ok()?);
            *p = s_end;
            let t_end = p.checked_add(8)?;
            let thread = i64::from_le_bytes(b.get(*p..t_end)?.try_into().ok()?);
            *p = t_end;
            let c_end = p.checked_add(4)?;
            let count = i32::from_le_bytes(b.get(*p..c_end)?.try_into().ok()?);
            *p = c_end;
            locks.insert(
                k,
                LockState {
                    fence,
                    session,
                    thread,
                    count,
                },
            );
        }
        Some(FencedLockSm { locks, next_fence })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        for op in [
            FlOp::Lock {
                session: 1,
                thread: 2,
            },
            FlOp::TryLock {
                session: 3,
                thread: 4,
            },
            FlOp::Unlock {
                session: 5,
                thread: 6,
            },
            FlOp::GetLockOwnershipState,
        ] {
            let (n, d) = decode(&encode("lk", &op)).unwrap();
            assert_eq!(n, "lk");
            assert_eq!(d, op);
        }
    }

    #[test]
    fn fencing_is_monotonic_and_exclusive() {
        let mut sm = FencedLockSm::new();
        // A acquires -> fence f1.
        let f1 = match sm.apply(&encode(
            "lk",
            &FlOp::Lock {
                session: 1,
                thread: 1,
            },
        )) {
            CpReply::Long(f) => f,
            _ => panic!(),
        };
        assert!(f1 > 0);
        // B cannot acquire while A holds it.
        assert_eq!(
            sm.apply(&encode(
                "lk",
                &FlOp::TryLock {
                    session: 2,
                    thread: 2
                }
            )),
            CpReply::Long(0)
        );
        // A reenters -> same fence.
        assert_eq!(
            sm.apply(&encode(
                "lk",
                &FlOp::Lock {
                    session: 1,
                    thread: 1
                }
            )),
            CpReply::Long(f1)
        );
        // Two unlocks release (count was 2).
        assert_eq!(
            sm.apply(&encode(
                "lk",
                &FlOp::Unlock {
                    session: 1,
                    thread: 1
                }
            )),
            CpReply::Bool(true)
        );
        assert!(sm.is_locked("lk"));
        assert_eq!(
            sm.apply(&encode(
                "lk",
                &FlOp::Unlock {
                    session: 1,
                    thread: 1
                }
            )),
            CpReply::Bool(true)
        );
        assert!(!sm.is_locked("lk"));
        // B now acquires -> a STRICTLY GREATER fence (the fencing guarantee).
        let f2 = match sm.apply(&encode(
            "lk",
            &FlOp::Lock {
                session: 2,
                thread: 2,
            },
        )) {
            CpReply::Long(f) => f,
            _ => panic!(),
        };
        assert!(f2 > f1, "fence must strictly increase across acquisitions");
        // A's stale unlock is rejected.
        assert_eq!(
            sm.apply(&encode(
                "lk",
                &FlOp::Unlock {
                    session: 1,
                    thread: 1
                }
            )),
            CpReply::Bool(false)
        );
    }

    #[test]
    fn ownership_state_tracks_lock_reentry_and_release() {
        let mut sm = FencedLockSm::new();
        let query = |sm: &mut FencedLockSm| -> LockOwnershipState {
            match sm.apply(&encode("lk", &FlOp::GetLockOwnershipState)) {
                CpReply::Data(Some(b)) => LockOwnershipState::from_bytes(&b).unwrap(),
                other => panic!("unexpected reply: {other:?}"),
            }
        };
        assert_eq!(query(&mut sm), LockOwnershipState::UNLOCKED);
        sm.apply(&encode(
            "lk",
            &FlOp::Lock {
                session: 7,
                thread: 9,
            },
        ));
        assert_eq!(
            query(&mut sm),
            LockOwnershipState {
                fence: 1,
                lock_count: 1,
                session_id: 7,
                thread_id: 9,
            }
        );
        sm.apply(&encode(
            "lk",
            &FlOp::Lock {
                session: 7,
                thread: 9,
            },
        ));
        assert_eq!(
            query(&mut sm),
            LockOwnershipState {
                fence: 1,
                lock_count: 2,
                session_id: 7,
                thread_id: 9,
            }
        );
        sm.release_session(7);
        assert_eq!(query(&mut sm), LockOwnershipState::UNLOCKED);
    }

    #[test]
    fn rejects_invalid_sessions_and_guards_overflow() {
        let mut sm = FencedLockSm::new();
        assert_eq!(
            sm.apply(&encode(
                "lk",
                &FlOp::Lock {
                    session: 0,
                    thread: 1
                }
            )),
            CpReply::Long(0)
        );
        assert_eq!(
            sm.apply(&encode(
                "lk",
                &FlOp::Lock {
                    session: -5,
                    thread: 1
                }
            )),
            CpReply::Long(0)
        );
        assert_eq!(
            sm.apply_with_session_check(
                &encode(
                    "lk",
                    &FlOp::Lock {
                        session: 42,
                        thread: 1
                    }
                ),
                |_| false,
            ),
            CpReply::Long(0)
        );
        assert!(!sm.is_locked("lk"));

        // Reentrant count overflow is rejected without panic.
        sm.locks.insert(
            "reent".to_string(),
            LockState {
                fence: 10,
                session: 1,
                thread: 1,
                count: i32::MAX,
            },
        );
        assert_eq!(
            sm.apply(&encode(
                "reent",
                &FlOp::Lock {
                    session: 1,
                    thread: 1
                }
            )),
            CpReply::Long(0)
        );
        assert_eq!(sm.ownership("reent").lock_count, i32::MAX);

        // Fence overflow is rejected without panic.
        sm.next_fence = i64::MAX;
        assert_eq!(
            sm.apply(&encode(
                "fresh",
                &FlOp::Lock {
                    session: 1,
                    thread: 1
                }
            )),
            CpReply::Long(0)
        );
        assert!(!sm.is_locked("fresh"));
    }
}
