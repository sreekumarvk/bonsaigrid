use jni::objects::JClass;
use jni::JNIEnv;
use socket2::{Domain, Protocol, Socket, Type};
use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use server::handlers::{Cfg, DispatchCtx, Member};
use server::membership::{Cluster, MemberInfo};

const TPC_BASE: i32 = 12000;
const BASE_PORT: i32 = 5701;
const MEMBER_BASE: i32 = 7701;

const STATE_STOPPED: u8 = 0;
const STATE_STARTING: u8 = 1;
const STATE_RUNNING: u8 = 2;

struct LifecycleInner {
    state: u8,
    generation: u64,
    thread_exited: bool,
}

struct ServerLifecycle {
    inner: Mutex<LifecycleInner>,
    cv: Condvar,
}

static SERVER_LIFECYCLE: ServerLifecycle = ServerLifecycle::new();

impl ServerLifecycle {
    const fn new() -> Self {
        Self {
            inner: Mutex::new(LifecycleInner {
                state: STATE_STOPPED,
                generation: 0,
                thread_exited: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn state(&self) -> u8 {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).state
    }

    fn mark_exited(&self, generation: u64) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.generation == generation {
            guard.thread_exited = true;
            if guard.state != STATE_STOPPED {
                guard.state = STATE_STOPPED;
                self.cv.notify_all();
            }
        }
    }

    fn start_with<F>(&self, starter: F) -> Result<(), String>
    where
        F: FnOnce(u64) -> Result<(), String>,
    {
        let generation = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            while guard.state == STATE_STARTING {
                guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
            if guard.state == STATE_RUNNING {
                return Ok(());
            }
            guard.generation = guard.generation.wrapping_add(1);
            guard.state = STATE_STARTING;
            guard.thread_exited = false;
            guard.generation
        };

        struct StartingGuard<'a> {
            lifecycle: &'a ServerLifecycle,
            generation: u64,
            armed: bool,
        }

        impl Drop for StartingGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let mut guard = self
                        .lifecycle
                        .inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if guard.generation == self.generation && guard.state == STATE_STARTING {
                        guard.state = STATE_STOPPED;
                        self.lifecycle.cv.notify_all();
                    }
                }
            }
        }

        let mut reset_guard = StartingGuard {
            lifecycle: self,
            generation,
            armed: true,
        };

        let result = starter(generation);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        reset_guard.armed = false;

        match result {
            Ok(()) if !guard.thread_exited && guard.generation == generation => {
                guard.state = STATE_RUNNING;
                self.cv.notify_all();
                Ok(())
            }
            Ok(()) => {
                if guard.generation == generation {
                    guard.state = STATE_STOPPED;
                }
                self.cv.notify_all();
                Err("Embedded server thread exited immediately after startup".into())
            }
            Err(err) => {
                if guard.generation == generation {
                    guard.state = STATE_STOPPED;
                }
                self.cv.notify_all();
                Err(err)
            }
        }
    }
}

/// Returns `true` if the embedded BonsaiGrid server is currently running.
pub fn is_server_running() -> bool {
    SERVER_LIFECYCLE.state() == STATE_RUNNING
}

fn reuseport_listener(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let sock = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_reuse_address(true)?;
    sock.set_reuse_port(true)?;
    sock.bind(&addr.into())?;
    sock.listen(1024)?;
    Ok(sock.into())
}

fn build_embedded_cfg(tpc_ports: Vec<i32>) -> Arc<Cfg> {
    Arc::new(Cfg {
        members: vec![Member {
            uuid: (1, 1),
            host: "127.0.0.1".into(),
            port: BASE_PORT,
        }],
        self_index: 0,
        tpc_ports,
        ..Cfg::single()
    })
}

fn embedded_http_route(
    path: &str,
    metrics: &server::metrics::Metrics,
    cluster_size: usize,
) -> (u16, &'static str, String) {
    if path == "/metrics" {
        (200, "text/plain", metrics.prometheus(cluster_size))
    } else {
        server::handlers::http_health(path, cluster_size)
    }
}

fn handle_disabled_memcache(_cmd: &[u8], out: &mut Vec<u8>) -> bool {
    out.extend_from_slice(b"ERROR memcache disabled\r\n");
    true
}

fn handle_disabled_resp(_cmd: &[u8], out: &mut Vec<u8>) -> bool {
    out.extend_from_slice(b"-ERR RESP disabled\r\n");
    true
}

fn run_embedded_server(
    lifecycle: &'static ServerLifecycle,
    generation: u64,
    ready_tx: std::sync::mpsc::SyncSender<Result<(), String>>,
) {
    struct ExitGuard<'a> {
        lifecycle: &'a ServerLifecycle,
        generation: u64,
    }

    impl Drop for ExitGuard<'_> {
        fn drop(&mut self) {
            self.lifecycle.mark_exited(self.generation);
        }
    }

    let _exit_guard = ExitGuard {
        lifecycle,
        generation,
    };

    let cores = 1usize; // Simplify for embedded mode
    let addr = SocketAddr::from(([127, 0, 0, 1], BASE_PORT as u16));
    let tpc_addr = SocketAddr::from(([127, 0, 0, 1], TPC_BASE as u16));
    let tpc_ports: Vec<i32> = (0..cores as i32).map(|i| TPC_BASE + i).collect();

    let main_listener = match reuseport_listener(addr) {
        Ok(l) => l,
        Err(e) => {
            let _ = ready_tx.send(Err(format!("Failed to bind main port {addr}: {e}")));
            return;
        }
    };
    let tpc_listener = match reuseport_listener(tpc_addr) {
        Ok(l) => l,
        Err(e) => {
            let _ = ready_tx.send(Err(format!("Failed to bind TPC port {tpc_addr}: {e}")));
            return;
        }
    };

    let cfg = build_embedded_cfg(tpc_ports);
    let store = Arc::new(store::Store::with_shards(cores));
    server::jobs::set_store(store.clone());
    let cluster = Arc::new(Cluster::new(
        vec![MemberInfo::new(
            (1, 1),
            "127.0.0.1".into(),
            BASE_PORT,
            MEMBER_BASE,
            0,
        )],
        0,
        1,
    ));
    let broker = Arc::new(server::events::EventBroker::new(cfg.members[0].uuid));
    let metrics = Arc::new(server::metrics::Metrics::new());
    let schemas = Arc::new(serialization::schema::SchemaService::new());
    let executor = server::executor::ExecutorService::new();
    let txn_service = server::txn::TransactionService::new();
    let jet_service = jet::executor::JetService::new();

    eprintln!("BonsaiGrid Embedded Server starting on {addr}");

    let (eb, cb) = (broker.clone(), broker.clone());
    let (md, mh) = (metrics.clone(), metrics.clone());

    let conns: Rc<RefCell<HashMap<u64, Arc<security::Principal>>>> =
        Rc::new(RefCell::new(HashMap::new()));
    let conns_drop = conns.clone();
    let initial_principal = cfg.initial_principal();

    if ready_tx.send(Ok(())).is_err() {
        return;
    }

    if let Err(e) = server::reactor::run(
        vec![main_listener, tpc_listener],
        move |msg, conn_id, _peer_cert, out| {
            md.inc_request();
            let mut principal = conns
                .borrow()
                .get(&conn_id)
                .cloned()
                .unwrap_or_else(|| initial_principal.clone());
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
            server::handlers::dispatch_bytes(
                msg,
                conn_id,
                &ctx,
                &mut principal,
                None, // embedded listener: no TLS, so no client cert
                out,
            );
            conns.borrow_mut().insert(conn_id, principal);
        },
        move |path| embedded_http_route(path, &mh, 1),
        handle_disabled_memcache,
        handle_disabled_resp,
        move |conn_id, out| {
            for ev in eb.drain(conn_id) {
                out.extend_from_slice(&ev);
            }
        },
        move |conn_id| {
            conns_drop.borrow_mut().remove(&conn_id);
            cb.drop_conn(conn_id);
        },
        || {},
        None, // embedded: TLS not applied on the in-process listener
    ) {
        eprintln!("BonsaiGrid embedded reactor exited with error: {e}");
    }
}

fn start_embedded_server() -> Result<(), String> {
    SERVER_LIFECYCLE.start_with(|generation| {
        let (ready_tx, ready_rx) = sync_channel::<Result<(), String>>(1);
        thread::Builder::new()
            .name("bonsaigrid-embedded".into())
            .spawn(move || {
                run_embedded_server(&SERVER_LIFECYCLE, generation, ready_tx);
            })
            .map_err(|e| format!("Failed to spawn embedded server thread: {e}"))?;

        match ready_rx.recv() {
            Ok(res) => res,
            Err(_) => Err("Embedded server thread exited before reporting bind readiness".into()),
        }
    })
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

fn throw_runtime_exception(env: &mut JNIEnv, message: &str) {
    if matches!(env.exception_check(), Ok(true)) {
        return;
    }
    let _ = env.throw_new("java/lang/RuntimeException", message);
}

#[no_mangle]
pub extern "system" fn Java_com_bonsaigrid_BonsaiGrid_startServer(mut env: JNIEnv, _class: JClass) {
    // SAFETY: `err_env` is only used to throw an exception on the current JNI
    // thread if the `catch_unwind` closure panics; it creates no long-lived
    // local references.
    let mut err_env = unsafe { env.unsafe_clone() };
    let res = catch_unwind(AssertUnwindSafe(move || {
        if let Err(err) = start_embedded_server() {
            throw_runtime_exception(&mut env, &err);
        }
    }));
    if let Err(payload) = res {
        let msg = format!(
            "BonsaiGrid embedded server panicked: {}",
            panic_message(&payload)
        );
        throw_runtime_exception(&mut err_env, &msg);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Barrier;

    #[test]
    fn lifecycle_start_is_idempotent() {
        let lifecycle = ServerLifecycle::new();
        let starts = AtomicUsize::new(0);

        assert_eq!(lifecycle.state(), STATE_STOPPED);
        assert!(lifecycle
            .start_with(|_| {
                starts.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .is_ok());
        assert_eq!(lifecycle.state(), STATE_RUNNING);
        assert!(lifecycle
            .start_with(|_| {
                starts.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .is_ok());
        assert_eq!(starts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lifecycle_resets_on_failure_and_allows_retry() {
        let lifecycle = ServerLifecycle::new();
        let err = lifecycle
            .start_with(|_| Err("port in use".to_string()))
            .unwrap_err();
        assert_eq!(err, "port in use");
        assert_eq!(lifecycle.state(), STATE_STOPPED);

        assert!(lifecycle.start_with(|_| Ok(())).is_ok());
        assert_eq!(lifecycle.state(), STATE_RUNNING);
    }

    #[test]
    fn lifecycle_resets_on_panic_and_allows_retry() {
        let lifecycle = ServerLifecycle::new();
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = lifecycle.start_with(|_| -> Result<(), String> {
                panic!("boom");
            });
        }));
        assert!(panicked.is_err());
        assert_eq!(lifecycle.state(), STATE_STOPPED);

        assert!(lifecycle.start_with(|_| Ok(())).is_ok());
        assert_eq!(lifecycle.state(), STATE_RUNNING);
    }

    #[test]
    fn lifecycle_concurrent_calls_start_once() {
        let lifecycle = Arc::new(ServerLifecycle::new());
        let starts = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered_rx) = sync_channel::<()>(1);
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let barrier = Arc::new(Barrier::new(4));

        let mut handles = Vec::new();
        for _ in 0..4 {
            let l = lifecycle.clone();
            let s = starts.clone();
            let b = barrier.clone();
            let tx = entered_tx.clone();
            let rel = release.clone();
            handles.push(thread::spawn(move || {
                b.wait();
                l.start_with(|_| {
                    s.fetch_add(1, Ordering::SeqCst);
                    let _ = tx.send(());
                    let (mu, cv) = &*rel;
                    let mut ready = mu.lock().unwrap();
                    while !*ready {
                        ready = cv.wait(ready).unwrap();
                    }
                    Ok(())
                })
            }));
        }
        drop(entered_tx);

        entered_rx.recv().unwrap();
        {
            let (mu, cv) = &*release;
            *mu.lock().unwrap() = true;
            cv.notify_all();
        }

        for h in handles {
            assert!(h.join().unwrap().is_ok());
        }
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle.state(), STATE_RUNNING);
    }

    #[test]
    fn lifecycle_thread_early_exit_prevents_stale_running_state() {
        let lifecycle = ServerLifecycle::new();
        let res = lifecycle.start_with(|generation| {
            lifecycle.mark_exited(generation);
            Ok(())
        });
        assert!(res.is_err());
        assert_eq!(lifecycle.state(), STATE_STOPPED);
    }

    #[test]
    fn http_route_returns_valid_content_type() {
        let metrics = server::metrics::Metrics::new();
        assert_eq!(
            embedded_http_route("/unknown", &metrics, 1),
            (404, "text/plain", "Not Found".to_string())
        );
        let (status, ctype, body) = embedded_http_route("/hazelcast/health/ready", &metrics, 1);
        assert_eq!(status, 200);
        assert_eq!(ctype, "text/plain");
        assert!(body.is_empty());

        let (m_status, m_ctype, _) = embedded_http_route("/metrics", &metrics, 1);
        assert_eq!(m_status, 200);
        assert_eq!(m_ctype, "text/plain");
    }

    #[test]
    fn memcache_and_resp_callbacks_return_error_and_close() {
        let mut mc_out = Vec::new();
        let mc_close = handle_disabled_memcache(b"get foo\r\n", &mut mc_out);
        assert!(mc_close, "memcache callback must close rather than hang");
        assert!(mc_out.starts_with(b"ERROR "));
        assert!(mc_out.ends_with(b"\r\n"));

        let mut resp_out = Vec::new();
        let resp_close = handle_disabled_resp(b"*1\r\n$4\r\nPING\r\n", &mut resp_out);
        assert!(resp_close, "RESP callback must close rather than hang");
        assert!(resp_out.starts_with(b"-ERR "));
        assert!(resp_out.ends_with(b"\r\n"));
    }

    #[test]
    fn cfg_embedded_uses_single_defaults_and_initial_principal() {
        let cfg = build_embedded_cfg(vec![TPC_BASE]);
        assert_eq!(cfg.tpc_ports, vec![TPC_BASE]);
        assert_eq!(cfg.members.len(), 1);
        assert!(!cfg.requires_auth());
        let p = cfg.initial_principal();
        assert!(p.is_admin);
    }

    #[test]
    fn reuseport_listener_reports_bind_conflict() {
        let occupied = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = occupied.local_addr().unwrap();
        let err = reuseport_listener(addr).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
    }

    #[test]
    fn panic_message_handles_common_payloads() {
        let s: Box<dyn Any + Send> = Box::new("bad state");
        assert_eq!(panic_message(&*s), "bad state");

        let owned: Box<dyn Any + Send> = Box::new(String::from("owned panic"));
        assert_eq!(panic_message(&*owned), "owned panic");

        let num: Box<dyn Any + Send> = Box::new(42usize);
        assert_eq!(panic_message(&*num), "unknown panic");
    }
}
