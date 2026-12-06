//! `ISemaphore` as a deterministic replicated state machine: a named permit
//! counter with per-session permit tracking. When a CP session closes or
//! expires, [`SemaphoreSm::release_session`] restores all permits acquired
//! under that session.

use crate::cp::CpReply;
use std::collections::HashMap;

/// A Semaphore operation. Permit counts are non-negative.
/// `session > 0` binds acquired/drained permits to that CP session for
/// auto-release on close/expiry; `session <= 0` is sessionless.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SemOp {
    /// Initialise the permit count, only if not already initialised.
    Init(i32),
    /// Acquire `permits` if available (non-blocking), attributing them to `session`.
    Acquire {
        permits: i32,
        session: i64,
    },
    /// Release `permits` back to the pool, decrementing `session`'s held count.
    Release {
        permits: i32,
        session: i64,
    },
    /// Take all available permits, attributing them to `session`, returning how many.
    Drain {
        session: i64,
    },
    AvailablePermits,
}

const TAG_INIT: u8 = 0;
const TAG_ACQUIRE: u8 = 1;
const TAG_RELEASE: u8 = 2;
const TAG_DRAIN: u8 = 3;
const TAG_AVAILABLE: u8 = 4;

pub fn encode(name: &str, op: &SemOp) -> Vec<u8> {
    let mut buf = Vec::new();
    match *op {
        SemOp::Init(n) => {
            buf.push(TAG_INIT);
            buf.extend_from_slice(&n.to_le_bytes());
        }
        SemOp::Acquire { permits, session } => {
            buf.push(TAG_ACQUIRE);
            buf.extend_from_slice(&permits.to_le_bytes());
            buf.extend_from_slice(&session.to_le_bytes());
        }
        SemOp::Release { permits, session } => {
            buf.push(TAG_RELEASE);
            buf.extend_from_slice(&permits.to_le_bytes());
            buf.extend_from_slice(&session.to_le_bytes());
        }
        SemOp::Drain { session } => {
            buf.push(TAG_DRAIN);
            buf.extend_from_slice(&session.to_le_bytes());
        }
        SemOp::AvailablePermits => buf.push(TAG_AVAILABLE),
    }
    buf.extend_from_slice(name.as_bytes());
    buf
}

pub fn decode(body: &[u8]) -> Option<(String, SemOp)> {
    let tag = *body.first()?;
    let mut p = 1;
    let i32_at = |body: &[u8], off: usize| -> Option<i32> {
        Some(i32::from_le_bytes(body.get(off..off + 4)?.try_into().ok()?))
    };
    let i64_at = |body: &[u8], off: usize| -> Option<i64> {
        Some(i64::from_le_bytes(body.get(off..off + 8)?.try_into().ok()?))
    };
    let op = match tag {
        TAG_INIT => {
            p = 5;
            SemOp::Init(i32_at(body, 1)?)
        }
        TAG_ACQUIRE => {
            p = 13;
            SemOp::Acquire {
                permits: i32_at(body, 1)?,
                session: i64_at(body, 5)?,
            }
        }
        TAG_RELEASE => {
            p = 13;
            SemOp::Release {
                permits: i32_at(body, 1)?,
                session: i64_at(body, 5)?,
            }
        }
        TAG_DRAIN => {
            p = 9;
            SemOp::Drain {
                session: i64_at(body, 1)?,
            }
        }
        TAG_AVAILABLE => SemOp::AvailablePermits,
        _ => return None,
    };
    let name = std::str::from_utf8(&body[p..]).ok()?.to_string();
    Some((name, op))
}

/// The replicated Semaphore state machine.
#[derive(Default)]
pub struct SemaphoreSm {
    permits: HashMap<String, i32>,
    /// `(semaphore_name, session_id) -> held permit count` (for `session_id > 0`).
    held: HashMap<(String, i64), i32>,
}

impl SemaphoreSm {
    pub fn new() -> SemaphoreSm {
        SemaphoreSm::default()
    }

    pub fn apply(&mut self, body: &[u8]) -> CpReply {
        let Some((name, op)) = decode(body) else {
            return CpReply::Nil;
        };
        match op {
            SemOp::Init(n) => match self.permits.entry(name) {
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(n.max(0));
                    CpReply::Bool(true)
                }
                std::collections::hash_map::Entry::Occupied(_) => CpReply::Bool(false),
            },
            SemOp::Acquire {
                permits: n,
                session,
            } => {
                let p = self.permits.entry(name.clone()).or_insert(0);
                if n >= 0 && *p >= n {
                    if session > 0 && n > 0 {
                        let held_entry = self.held.entry((name, session)).or_insert(0);
                        let Some(next_held) = held_entry.checked_add(n) else {
                            return CpReply::Bool(false);
                        };
                        *held_entry = next_held;
                    }
                    *p -= n;
                    CpReply::Bool(true)
                } else {
                    CpReply::Bool(false)
                }
            }
            SemOp::Release {
                permits: n,
                session,
            } => {
                let n = n.max(0);
                let p = self.permits.entry(name.clone()).or_insert(0);
                *p = p.saturating_add(n);
                if session > 0 && n > 0 {
                    if let Some(h) = self.held.get_mut(&(name.clone(), session)) {
                        *h = h.saturating_sub(n).max(0);
                        if *h == 0 {
                            self.held.remove(&(name, session));
                        }
                    }
                }
                CpReply::Bool(true)
            }
            SemOp::Drain { session } => {
                let p = self.permits.entry(name.clone()).or_insert(0);
                let drained = (*p).max(0);
                *p = 0;
                if session > 0 && drained > 0 {
                    let held_entry = self.held.entry((name, session)).or_insert(0);
                    *held_entry = held_entry.saturating_add(drained);
                }
                CpReply::Long(drained as i64)
            }
            SemOp::AvailablePermits => CpReply::Long(*self.permits.get(&name).unwrap_or(&0) as i64),
        }
    }

    /// Release every permit held by an expired or closed session across all semaphores.
    pub fn release_session(&mut self, session: i64) {
        let mut to_release: Vec<(String, i32)> = Vec::new();
        self.held.retain(|(name, sid), count| {
            if *sid == session {
                to_release.push((name.clone(), *count));
                false
            } else {
                true
            }
        });
        for (name, count) in to_release {
            let p = self.permits.entry(name).or_insert(0);
            *p = p.saturating_add(count.max(0));
        }
    }

    pub fn available(&self, name: &str) -> i32 {
        *self.permits.get(name).unwrap_or(&0)
    }

    pub fn held_by(&self, name: &str, session: i64) -> i32 {
        *self.held.get(&(name.to_string(), session)).unwrap_or(&0)
    }

    pub(crate) fn encode_snapshot(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.permits.len() as u32).to_le_bytes());
        for (k, &v) in &self.permits {
            out.extend_from_slice(&(k.len() as u32).to_le_bytes());
            out.extend_from_slice(k.as_bytes());
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.extend_from_slice(&(self.held.len() as u32).to_le_bytes());
        for ((k, sid), &cnt) in &self.held {
            out.extend_from_slice(&(k.len() as u32).to_le_bytes());
            out.extend_from_slice(k.as_bytes());
            out.extend_from_slice(&sid.to_le_bytes());
            out.extend_from_slice(&cnt.to_le_bytes());
        }
    }

    pub(crate) fn decode_snapshot(b: &[u8], p: &mut usize) -> Option<SemaphoreSm> {
        let np_end = p.checked_add(4)?;
        let np = u32::from_le_bytes(b.get(*p..np_end)?.try_into().ok()?) as usize;
        *p = np_end;
        let rem = b.len().saturating_sub(*p);
        if np > rem / 8 {
            return None;
        }
        let mut permits = HashMap::with_capacity(np.min(4096));
        for _ in 0..np {
            let kl_end = p.checked_add(4)?;
            let kl = u32::from_le_bytes(b.get(*p..kl_end)?.try_into().ok()?) as usize;
            *p = kl_end;
            let k_end = p.checked_add(kl)?;
            let k = std::str::from_utf8(b.get(*p..k_end)?).ok()?.to_string();
            *p = k_end;
            let v_end = p.checked_add(4)?;
            let v = i32::from_le_bytes(b.get(*p..v_end)?.try_into().ok()?);
            *p = v_end;
            permits.insert(k, v);
        }
        let nh_end = p.checked_add(4)?;
        let nh = u32::from_le_bytes(b.get(*p..nh_end)?.try_into().ok()?) as usize;
        *p = nh_end;
        let rem = b.len().saturating_sub(*p);
        if nh > rem / 16 {
            return None;
        }
        let mut held = HashMap::with_capacity(nh.min(4096));
        for _ in 0..nh {
            let kl_end = p.checked_add(4)?;
            let kl = u32::from_le_bytes(b.get(*p..kl_end)?.try_into().ok()?) as usize;
            *p = kl_end;
            let k_end = p.checked_add(kl)?;
            let k = std::str::from_utf8(b.get(*p..k_end)?).ok()?.to_string();
            *p = k_end;
            let sid_end = p.checked_add(8)?;
            let sid = i64::from_le_bytes(b.get(*p..sid_end)?.try_into().ok()?);
            *p = sid_end;
            let cnt_end = p.checked_add(4)?;
            let cnt = i32::from_le_bytes(b.get(*p..cnt_end)?.try_into().ok()?);
            *p = cnt_end;
            held.insert((k, sid), cnt);
        }
        Some(SemaphoreSm { permits, held })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_semantics() {
        for op in [
            SemOp::Init(5),
            SemOp::Acquire {
                permits: 2,
                session: 11,
            },
            SemOp::Release {
                permits: 1,
                session: 11,
            },
            SemOp::Drain { session: 11 },
            SemOp::AvailablePermits,
        ] {
            let (n, d) = decode(&encode("s", &op)).unwrap();
            assert_eq!(n, "s");
            assert_eq!(d, op);
        }
        let mut sm = SemaphoreSm::new();
        assert_eq!(sm.apply(&encode("s", &SemOp::Init(3))), CpReply::Bool(true));
        assert_eq!(
            sm.apply(&encode("s", &SemOp::Init(9))),
            CpReply::Bool(false)
        ); // already init
        assert_eq!(
            sm.apply(&encode(
                "s",
                &SemOp::Acquire {
                    permits: 2,
                    session: 1
                }
            )),
            CpReply::Bool(true)
        );
        assert_eq!(sm.held_by("s", 1), 2);
        assert_eq!(
            sm.apply(&encode(
                "s",
                &SemOp::Acquire {
                    permits: 2,
                    session: 2
                }
            )),
            CpReply::Bool(false)
        ); // only 1 left
        assert_eq!(
            sm.apply(&encode("s", &SemOp::AvailablePermits)),
            CpReply::Long(1)
        );
        assert_eq!(
            sm.apply(&encode(
                "s",
                &SemOp::Release {
                    permits: 4,
                    session: 1
                }
            )),
            CpReply::Bool(true)
        );
        assert_eq!(sm.held_by("s", 1), 0);
        assert_eq!(
            sm.apply(&encode("s", &SemOp::Drain { session: 2 })),
            CpReply::Long(5)
        );
        assert_eq!(sm.available("s"), 0);
        assert_eq!(sm.held_by("s", 2), 5);
        // Session 2 expires -> drained permits auto-return!
        sm.release_session(2);
        assert_eq!(sm.available("s"), 5);
        assert_eq!(sm.held_by("s", 2), 0);
    }

    #[test]
    fn permit_overflow_is_guarded() {
        let mut sm = SemaphoreSm::new();
        assert_eq!(
            sm.apply(&encode("s", &SemOp::Init(i32::MAX - 5))),
            CpReply::Bool(true)
        );
        // Release saturates instead of overflowing negative.
        assert_eq!(
            sm.apply(&encode(
                "s",
                &SemOp::Release {
                    permits: 100,
                    session: 1
                }
            )),
            CpReply::Bool(true)
        );
        assert_eq!(sm.available("s"), i32::MAX);

        // Acquiring in two batches cannot overflow held count.
        assert_eq!(
            sm.apply(&encode(
                "s",
                &SemOp::Acquire {
                    permits: i32::MAX,
                    session: 1
                }
            )),
            CpReply::Bool(true)
        );
        assert_eq!(
            sm.apply(&encode(
                "s",
                &SemOp::Release {
                    permits: 10,
                    session: 0
                }
            )),
            CpReply::Bool(true)
        );
        assert_eq!(
            sm.apply(&encode(
                "s",
                &SemOp::Acquire {
                    permits: 5,
                    session: 1
                }
            )),
            CpReply::Bool(false)
        );
        // Session release saturates permits cleanly.
        sm.release_session(1);
        assert_eq!(sm.available("s"), i32::MAX);
    }
}
