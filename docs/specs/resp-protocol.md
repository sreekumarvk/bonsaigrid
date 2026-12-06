# Spec: RESP2 (Redis protocol) for BonsaiGrid

**Status:** implemented. **Date:** 2026-12-06.
Companion to [`memcache-protocol.md`](memcache-protocol.md) — same idea, Redis wire.

## Motivation

A fourth protocol on the reactor's shared port (after Hazelcast binary, HTTP/REST,
and memcached ASCII), so standard **Redis clients** and **`memtier_benchmark`
`--protocol redis`** can drive BonsaiGrid. This gives a same-thin-client,
apples-to-apples comparison against real Redis, and is a real drop-in feature.

## Detection & framing

- The reactor (`reactor.rs::sniff_mode`) sniffs the initial bytes: `CP2` -> Hazelcast
  binary, `*` -> **RESP** array, HTTP methods with `/path` or ` HTTP/` -> HTTP,
  uppercase RESP inline commands (`PING`, `QUIT`, `AUTH`, `HELLO`, `ECHO`, `INFO`,
  `COMMAND`, `SET`, `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `TTL`, `MGET`, `MSET`,
  `FLUSHALL`, `FLUSHDB`, `SELECT`, `DBSIZE`, `CONFIG`, `RESET`) -> **RESP**, lowercase
  memcached verbs -> Memcached.
- `resp::frame(acc)` returns the length of the next complete command array or inline
  line (or `Need`), enforcing `MAX_RESP_ARGS = 1024`, `MAX_BULK_LEN = 64 MiB`,
  `MAX_ACC_LEN = 64 MiB`, and `MAX_INLINE_LEN = 64 KiB` before allocating; `resp::parse`
  validates bulk trailing `\r\n` and extracts binary-safe arguments.

## Command surface

| Command | Status | Notes |
|---|:--:|---|
| `PING` / `ECHO` | ✅ | |
| `GET` | ✅ | bulk reply or `$-1` (nil) |
| `SET key val [EX s|PX ms|NX|XX|KEEPTTL]` | ✅ | conditional (`NX`/`XX`) via atomic `mc_update`; checked `EX`/`PX` math; `KEEPTTL` supported |
| `DEL` / `EXISTS` (variadic) | ✅ | integer reply |
| `DBSIZE` / `FLUSHDB` / `FLUSHALL` | ✅ | scoped to the `redis` map |
| `AUTH [user] password` | ✅ | validates against `Cfg`/`SecurityContext` (offloaded via `AuthPool` when enabled); returns `+OK` or `-WRONGPASS` |
| `SELECT` / `CONFIG` / `COMMAND` / `INFO` / `RESET` | ✅ | handshake responses so clients connect |
| `QUIT` | ✅ | `+OK` then close |
| `INCR` / `DECR` / `EXPIRE` / `TTL` / `MSET` / `MGET` | ❌ phase 2 | RMW / TTL-preserving / multi-key atomicity |
| `EXAT` / `PXAT` (absolute) | ❌ phase 2 | memtier uses relative EX/PX |

## Storage

Keys live in a dedicated `redis` store map (isolated from Hazelcast and memcache
maps). Values are stored raw (RESP has no per-item flags/cas). `SET EX/PX` maps to
the store's relative `ttl_ms`. `NX`/`XX` use `Store::mc_update` for atomic
check-and-set under the shard lock.

## Security & errors

When `Cfg::requires_auth()` is enabled (via `BONSAI_USER` or `BONSAI_SECURITY_CONFIG`),
unauthenticated connections are rejected with `-NOAUTH Authentication required.\r\n` on
all commands except `AUTH`/`QUIT` (unless authenticated via mTLS `peer_cert`).
Authenticated principals are checked against RBAC (`ResourceType::Map`, `"redis"`,
`Read`/`Put`/`Remove`), returning `-NOPERM this user has no permissions to run the command\r\n`
when denied.

RESP simple errors: unknown command -> fixed `-ERR unknown command\r\n` (no raw verb
reflection, preventing CRLF response splitting); malformed framing ->
`-ERR protocol error\r\n`; wrong arity -> `-ERR wrong number of arguments…`.

## Tests

Unit: framing (need/have), parse (binary-safe args), SET/GET/DEL/EXISTS, NX/XX,
PING/ECHO/FLUSHALL/QUIT/unknown, handshake no-ops. Over-the-wire: a raw RESP socket
round-trip, and the full `memtier_benchmark --protocol redis` run against the
`bonsaigrid-redis` target (a real Redis client end-to-end).
