//! RESP2 (Redis serialization protocol) — a fourth protocol on the reactor port, so
//! standard Redis clients and memtier_benchmark can drive BonsaiGrid. Requests are
//! arrays of bulk strings (`*N\r\n$len\r\n<data>\r\n…`). See docs/specs/resp-protocol.md.
//!
//! Scope: PING, ECHO, SET (EX/PX/NX/XX/KEEPTTL), GET, DEL, EXISTS, DBSIZE,
//! FLUSHDB/FLUSHALL, SELECT/AUTH/CONFIG/COMMAND/INFO/RESET (handshake no-ops), QUIT.
//! INCR/DECR/EXPIRE/TTL are phase 2 (RMW / TTL-preserving).

use crate::handlers::Cfg;
use security::{Action, Principal, ResourceType};
use std::sync::Arc;
use store::{McAction, Store};

/// Keyspace map for RESP keys (isolated from Hazelcast and memcache maps).
pub const MAP: &str = "redis";
pub const MAX_RESP_ARGS: usize = 1024;
pub const MAX_BULK_LEN: usize = 64 * 1024 * 1024;
pub const MAX_ACC_LEN: usize = 64 * 1024 * 1024;
pub const MAX_INLINE_LEN: usize = 64 * 1024;

pub enum Frame {
    Need,
    Have(usize),
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

fn crlf(b: &[u8], from: usize) -> Option<usize> {
    b.get(from..)?
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|p| from + p)
}

/// Length of the next complete RESP command in `acc` (best-effort on malformed
/// framing — returns the header line so parse() can emit an error).
pub fn frame(acc: &[u8]) -> Frame {
    if acc.is_empty() {
        return Frame::Need;
    }
    if acc[0] != b'*' {
        // Inline command (rare; real clients use arrays).
        return match crlf(acc, 0) {
            Some(e) => Frame::Have(e + 2),
            None if acc.len() > MAX_INLINE_LEN => Frame::Have(acc.len()),
            None => Frame::Need,
        };
    }
    let Some(e0) = crlf(acc, 0) else {
        return if acc.len() > 64 {
            Frame::Have(acc.len())
        } else {
            Frame::Need
        };
    };
    let count: i64 = match std::str::from_utf8(&acc[1..e0])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(c) => c,
        None => return Frame::Have(e0 + 2),
    };
    if count <= 0 || (count as usize) > MAX_RESP_ARGS {
        return Frame::Have(e0 + 2);
    }
    let mut pos = e0 + 2;
    for _ in 0..count {
        if pos >= acc.len() {
            return Frame::Need;
        }
        if acc[pos] != b'$' {
            return Frame::Have(e0 + 2);
        }
        let Some(el) = crlf(acc, pos) else {
            return if acc.len().saturating_sub(pos) > 64 {
                Frame::Have(acc.len())
            } else {
                Frame::Need
            };
        };
        let len: i64 = match std::str::from_utf8(&acc[pos + 1..el])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(l) => l,
            None => return Frame::Have(el + 2),
        };
        pos = el + 2;
        if len < 0 {
            continue;
        }
        let len_usize = len as usize;
        if len_usize > MAX_BULK_LEN {
            return Frame::Have(el + 2);
        }
        let Some(need) = pos.checked_add(len_usize).and_then(|n| n.checked_add(2)) else {
            return Frame::Have(el + 2);
        };
        if need > MAX_ACC_LEN {
            return Frame::Have(el + 2);
        }
        if acc.len() < need {
            return Frame::Need;
        }
        pos = need;
    }
    Frame::Have(pos)
}

/// Extract the bulk-string arguments of one complete command, or None if malformed.
pub fn parse(cmd: &[u8]) -> Option<Vec<Vec<u8>>> {
    if cmd.first() != Some(&b'*') {
        let e = crlf(cmd, 0)?;
        if e > MAX_INLINE_LEN {
            return None;
        }
        return Some(
            cmd[..e]
                .split(|&b| b == b' ')
                .filter(|t| !t.is_empty())
                .map(|t| t.to_vec())
                .collect(),
        );
    }
    let e0 = crlf(cmd, 0)?;
    let count: i64 = std::str::from_utf8(&cmd[1..e0]).ok()?.parse().ok()?;
    if count < 0 {
        return Some(vec![]);
    }
    let count_usize = usize::try_from(count).ok()?;
    if count_usize > MAX_RESP_ARGS {
        return None;
    }
    let mut pos = e0 + 2;
    let mut args = Vec::with_capacity(count_usize);
    let mut total_bytes: usize = 0;
    for _ in 0..count_usize {
        if cmd.get(pos) != Some(&b'$') {
            return None;
        }
        let el = crlf(cmd, pos)?;
        let len: i64 = std::str::from_utf8(&cmd[pos + 1..el]).ok()?.parse().ok()?;
        pos = el + 2;
        if len < 0 {
            args.push(Vec::new());
            continue;
        }
        let len_usize = usize::try_from(len).ok()?;
        if len_usize > MAX_BULK_LEN {
            return None;
        }
        total_bytes = total_bytes.checked_add(len_usize)?;
        if total_bytes > MAX_ACC_LEN {
            return None;
        }
        let end = pos.checked_add(len_usize)?;
        let next_pos = end.checked_add(2)?;
        if cmd.get(end..next_pos) != Some(&b"\r\n"[..]) {
            return None;
        }
        args.push(cmd.get(pos..end)?.to_vec());
        pos = next_pos;
    }
    if pos != cmd.len() {
        return None;
    }
    Some(args)
}

// ---- reply encoders ----
fn bulk(out: &mut Vec<u8>, v: Option<&[u8]>) {
    match v {
        Some(d) => {
            out.extend_from_slice(format!("${}\r\n", d.len()).as_bytes());
            out.extend_from_slice(d);
            out.extend_from_slice(b"\r\n");
        }
        None => out.extend_from_slice(b"$-1\r\n"),
    }
}
fn integer(out: &mut Vec<u8>, n: i64) {
    out.extend_from_slice(format!(":{n}\r\n").as_bytes());
}
fn simple(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(format!("+{s}\r\n").as_bytes());
}
fn error(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(format!("-ERR {s}\r\n").as_bytes());
}
fn oom(out: &mut Vec<u8>) {
    out.extend_from_slice(b"-OOM command not allowed when used memory > 'maxmemory'.\r\n");
}

fn u64_arg(v: &[u8]) -> Option<u64> {
    std::str::from_utf8(v).ok()?.parse().ok()
}

/// Per-connection auth & RBAC context for [`execute_with_auth`].
pub struct AuthCtx<'a> {
    pub cfg: &'a Cfg,
    pub principal: &'a mut Arc<Principal>,
    pub peer_cert: Option<&'a [u8]>,
}

/// Verify RESP `AUTH [user] password` credentials against `Cfg`.
/// Returns `Ok(principal)` on success or the exact RESP error wire reply on failure.
pub fn verify_resp_auth(cfg: &Cfg, args: &[Vec<u8>]) -> Result<Arc<Principal>, &'static [u8]> {
    if args.len() != 2 && args.len() != 3 {
        return Err(b"-ERR wrong number of arguments for 'auth' command\r\n");
    }
    let (user, pass) = if args.len() == 3 {
        let Ok(u) = std::str::from_utf8(&args[1]) else {
            return Err(b"-WRONGPASS invalid username-password pair\r\n");
        };
        let Ok(p) = std::str::from_utf8(&args[2]) else {
            return Err(b"-WRONGPASS invalid username-password pair\r\n");
        };
        (u, p)
    } else {
        let Ok(p) = std::str::from_utf8(&args[1]) else {
            return Err(b"-WRONGPASS invalid username-password pair\r\n");
        };
        ("default", p)
    };
    if !cfg.requires_auth() {
        return Ok(cfg.security.anonymous());
    }
    if cfg.security.requires_auth() {
        return cfg
            .security
            .authenticate(Some(user), Some(pass))
            .ok_or(&b"-WRONGPASS invalid username-password pair\r\n"[..]);
    }
    if let Some(expected_user) = &cfg.username {
        let expected_pass = cfg.password.as_deref().unwrap_or("");
        let user_ok = !expected_user.is_empty()
            && !user.is_empty()
            && ct_eq(user.as_bytes(), expected_user.as_bytes());
        let pass_ok = !expected_pass.is_empty()
            && !pass.is_empty()
            && ct_eq(pass.as_bytes(), expected_pass.as_bytes());
        if user_ok && pass_ok {
            return Ok(Arc::new(Principal {
                name: expected_user.clone(),
                grants: Vec::new(),
                is_admin: true,
            }));
        }
    }
    Err(b"-WRONGPASS invalid username-password pair\r\n")
}

/// Execute one parsed command without auth enforcement (open mode).
/// Returns the RESP reply and whether to close (`QUIT`).
pub fn execute(store: &Store, args: &[Vec<u8>]) -> (Vec<u8>, bool) {
    execute_inner(store, args, None)
}

/// Execute one parsed command with authentication and RBAC enforcement against
/// `auth.cfg`, `auth.principal`, and optional mTLS `auth.peer_cert`.
pub fn execute_with_auth(store: &Store, args: &[Vec<u8>], auth: AuthCtx<'_>) -> (Vec<u8>, bool) {
    execute_inner(store, args, Some(auth))
}

fn required_action(verb_upper: &[u8]) -> Option<Action> {
    match verb_upper {
        b"GET" | b"EXISTS" | b"DBSIZE" => Some(Action::Read),
        b"SET" => Some(Action::Put),
        b"DEL" | b"FLUSHDB" | b"FLUSHALL" => Some(Action::Remove),
        _ => None,
    }
}

fn execute_inner(
    store: &Store,
    args: &[Vec<u8>],
    mut auth: Option<AuthCtx<'_>>,
) -> (Vec<u8>, bool) {
    let mut out = Vec::new();

    if let Some(a) = auth.as_mut() {
        if a.cfg.requires_auth() && !a.principal.is_authenticated() {
            if let Some(der) = a.peer_cert {
                if let Some(p) = a.cfg.security.authenticate_cert(der) {
                    *a.principal = p;
                }
            }
        }
    }

    let Some(verb) = args.first() else {
        error(&mut out, "empty command");
        return (out, false);
    };
    let upper = verb.to_ascii_uppercase();

    if upper == b"QUIT" {
        simple(&mut out, "OK");
        return (out, true);
    }

    if upper == b"AUTH" {
        if let Some(a) = auth {
            match verify_resp_auth(a.cfg, args) {
                Ok(p) => {
                    *a.principal = p;
                    simple(&mut out, "OK");
                }
                Err(err_bytes) => {
                    out.extend_from_slice(err_bytes);
                }
            }
        } else {
            simple(&mut out, "OK");
        }
        return (out, false);
    }

    if let Some(a) = auth {
        if a.cfg.requires_auth() && !a.principal.is_authenticated() {
            out.extend_from_slice(b"-NOAUTH Authentication required.\r\n");
            return (out, false);
        }
        if let Some(action) = required_action(&upper) {
            if !a.principal.authorize(ResourceType::Map, MAP, action) {
                out.extend_from_slice(
                    b"-NOPERM this user has no permissions to run the command\r\n",
                );
                return (out, false);
            }
        }
    }

    match upper.as_slice() {
        b"PING" => match args.get(1) {
            Some(m) => bulk(&mut out, Some(m)),
            None => simple(&mut out, "PONG"),
        },
        b"ECHO" => bulk(&mut out, args.get(1).map(|v| v.as_slice())),
        b"GET" => {
            let Some(key) = args.get(1) else {
                error(&mut out, "wrong number of arguments for 'get'");
                return (out, false);
            };
            let v = store.get(MAP, key);
            bulk(&mut out, v.as_deref());
        }
        b"SET" => set(store, args, &mut out),
        b"DEL" => {
            let mut n = 0;
            for k in &args[1..] {
                if store.remove(MAP, k).is_some() {
                    n += 1;
                }
            }
            integer(&mut out, n);
        }
        b"EXISTS" => {
            let mut n = 0;
            for k in &args[1..] {
                if store.get(MAP, k).is_some() {
                    n += 1;
                }
            }
            integer(&mut out, n);
        }
        b"DBSIZE" => integer(&mut out, store.size(MAP) as i64),
        b"FLUSHDB" | b"FLUSHALL" => {
            store.clear(MAP);
            simple(&mut out, "OK");
        }
        b"SELECT" => simple(&mut out, "OK"),
        b"CONFIG" | b"COMMAND" => out.extend_from_slice(b"*0\r\n"),
        b"INFO" => bulk(&mut out, Some(b"# Server\r\nserver:bonsaigrid\r\n")),
        b"RESET" => simple(&mut out, "RESET"),
        _ => error(&mut out, "unknown command"),
    }
    (out, false)
}

fn set(store: &Store, args: &[Vec<u8>], out: &mut Vec<u8>) {
    if args.len() < 3 {
        return error(out, "wrong number of arguments for 'set'");
    }
    let (key, val) = (&args[1], &args[2]);
    let mut ttl_ms: u64 = 0;
    let (mut nx, mut xx, mut keep_ttl) = (false, false, false);
    let mut i = 3;
    while i < args.len() {
        match args[i].to_ascii_uppercase().as_slice() {
            b"EX" => {
                i += 1;
                let Some(secs) = args.get(i).and_then(|v| u64_arg(v)) else {
                    return error(out, "value is not an integer or out of range");
                };
                if secs == 0 {
                    return error(out, "invalid expire time in 'set' command");
                }
                let Some(ms) = secs.checked_mul(1000) else {
                    return error(out, "invalid expire time in 'set' command");
                };
                ttl_ms = ms;
                keep_ttl = false;
            }
            b"PX" => {
                i += 1;
                let Some(ms) = args.get(i).and_then(|v| u64_arg(v)) else {
                    return error(out, "value is not an integer or out of range");
                };
                if ms == 0 {
                    return error(out, "invalid expire time in 'set' command");
                }
                ttl_ms = ms;
                keep_ttl = false;
            }
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"KEEPTTL" => {
                keep_ttl = true;
                ttl_ms = 0;
            }
            _ => return error(out, "syntax error"),
        }
        i += 1;
    }
    if nx && xx {
        return error(out, "syntax error");
    }
    if keep_ttl {
        if nx {
            match store.try_mc_update(MAP, key, |cur| {
                if cur.is_some() {
                    (McAction::Keep, false)
                } else {
                    (McAction::Store(val.clone(), 0), true)
                }
            }) {
                Ok(true) => simple(out, "OK"),
                Ok(false) => out.extend_from_slice(b"$-1\r\n"),
                Err(_) => oom(out),
            }
        } else if xx {
            match store.try_replace(MAP, key.clone(), val.clone()) {
                Ok(Some(_)) => simple(out, "OK"),
                Ok(None) => out.extend_from_slice(b"$-1\r\n"),
                Err(_) => oom(out),
            }
        } else {
            let ok = match store.try_replace(MAP, key.clone(), val.clone()) {
                Ok(Some(_)) => true,
                Ok(None) => match store.try_put_if_absent(MAP, key.clone(), val.clone(), 0) {
                    Ok(None) => true,
                    Ok(Some(_)) => match store.try_replace(MAP, key.clone(), val.clone()) {
                        Ok(Some(_)) => true,
                        Ok(None) => store.try_put_ttl(MAP, key.clone(), val.clone(), 0).is_ok(),
                        Err(_) => false,
                    },
                    Err(_) => false,
                },
                Err(_) => false,
            };
            if ok {
                simple(out, "OK");
            } else {
                oom(out);
            }
        }
        return;
    }
    if nx || xx {
        match store.try_mc_update(MAP, key, |cur| {
            let present = cur.is_some();
            if (nx && present) || (xx && !present) {
                (McAction::Keep, false)
            } else {
                (McAction::Store(val.clone(), ttl_ms), true)
            }
        }) {
            Ok(true) => simple(out, "OK"),
            Ok(false) => out.extend_from_slice(b"$-1\r\n"), // nil: condition not met
            Err(_) => oom(out),
        }
    } else {
        match store.try_put_ttl(MAP, key.clone(), val.clone(), ttl_ms) {
            Ok(_) => simple(out, "OK"),
            Err(_) => oom(out),
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod oom_tests {
    use super::*;
    use store::GlobalEvictionPolicy;

    #[test]
    fn resp_set_variants_return_oom_at_memory_limit() {
        let store = Store::with_shards_seed_and_limit(1, 0, None, GlobalEvictionPolicy::Reject);
        let (seed, _) = execute(
            &store,
            &[b"SET".to_vec(), b"existing".to_vec(), b"a".to_vec()],
        );
        assert_eq!(seed, b"+OK\r\n");

        let used = store.memory_stats().bytes_used;
        store.set_memory_limit(Some(used), GlobalEvictionPolicy::Reject);

        let big = vec![b'x'; 256];
        for args in [
            vec![b"SET".to_vec(), b"k".to_vec(), big.clone()],
            vec![b"SET".to_vec(), b"k".to_vec(), big.clone(), b"NX".to_vec()],
            vec![
                b"SET".to_vec(),
                b"existing".to_vec(),
                big.clone(),
                b"XX".to_vec(),
            ],
            vec![
                b"SET".to_vec(),
                b"k".to_vec(),
                big.clone(),
                b"KEEPTTL".to_vec(),
            ],
            vec![
                b"SET".to_vec(),
                b"existing".to_vec(),
                big,
                b"XX".to_vec(),
                b"KEEPTTL".to_vec(),
            ],
        ] {
            let (reply, close) = execute(&store, &args);
            assert!(!close);
            assert_eq!(
                reply,
                b"-OOM command not allowed when used memory > 'maxmemory'.\r\n"
            );
        }
    }
}
