//! Graceful shutdown coordination: POSIX `SIGTERM`/`SIGINT` signal handling
//! via `libc::sigaction` + async-signal-safe `eventfd(2)` wakeup, plus shared
//! draining flag state.

use std::io;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

static SIGNAL_TRIGGERED: AtomicBool = AtomicBool::new(false);
static SIGNAL_EFD: AtomicI32 = AtomicI32::new(-1);

extern "C" fn handle_posix_signal(_sig: libc::c_int) {
    SIGNAL_TRIGGERED.store(true, Ordering::Release);
    let fd = SIGNAL_EFD.load(Ordering::Acquire);
    if fd >= 0 {
        let val: u64 = 1;
        // SAFETY: `write(2)` on an `eventfd` is async-signal-safe per POSIX.1-2008.
        let _ = unsafe { libc::write(fd, (&val as *const u64).cast(), std::mem::size_of::<u64>()) };
    }
}

/// Shared boolean flag indicating the server is draining for shutdown.
#[derive(Clone, Debug)]
pub struct ShutdownFlag {
    draining: Arc<AtomicBool>,
}

impl ShutdownFlag {
    pub fn new() -> Self {
        Self {
            draining: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn from_arc(draining: Arc<AtomicBool>) -> Self {
        Self { draining }
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub fn set_draining(&self) {
        self.draining.store(true, Ordering::Release);
    }

    pub fn as_arc(&self) -> &Arc<AtomicBool> {
        &self.draining
    }

    pub fn clone_arc(&self) -> Arc<AtomicBool> {
        self.draining.clone()
    }
}

impl Default for ShutdownFlag {
    fn default() -> Self {
        Self::new()
    }
}

struct HandleInner {
    triggered: AtomicBool,
    efd: RawFd,
    installed: bool,
}

impl Drop for HandleInner {
    fn drop(&mut self) {
        if self.installed {
            let _ = SIGNAL_EFD.compare_exchange(self.efd, -1, Ordering::AcqRel, Ordering::Acquire);
        }
        // SAFETY: `self.efd` is a valid owned `eventfd` descriptor created in `new_inner`.
        unsafe { libc::close(self.efd) };
    }
}

/// Process-wide (or standalone test) shutdown handle backed by an async-signal-safe
/// `eventfd(2)` descriptor (`EFD_NONBLOCK | EFD_CLOEXEC`).
#[derive(Clone)]
pub struct ShutdownHandle {
    inner: Arc<HandleInner>,
}

impl ShutdownHandle {
    fn new_inner(installed: bool) -> io::Result<Self> {
        // SAFETY: `eventfd` with valid flags has no memory safety preconditions.
        let efd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if efd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            inner: Arc::new(HandleInner {
                triggered: AtomicBool::new(false),
                efd,
                installed,
            }),
        })
    }

    /// Create a standalone `ShutdownHandle` without installing process signal handlers.
    pub fn new() -> io::Result<Self> {
        Self::new_inner(false)
    }

    /// Create a `ShutdownHandle` and register `SIGTERM` and `SIGINT` handlers via
    /// `libc::sigaction` without `SA_RESTART`.
    pub fn install() -> io::Result<Self> {
        let handle = Self::new_inner(true)?;
        SIGNAL_TRIGGERED.store(false, Ordering::Release);
        SIGNAL_EFD.store(handle.inner.efd, Ordering::Release);

        // SAFETY: `sigaction` struct is zero-initialized and populated with a valid
        // async-signal-safe handler and empty signal mask.
        unsafe {
            let mut sa: libc::sigaction = std::mem::zeroed();
            sa.sa_sigaction = handle_posix_signal as *const () as libc::sighandler_t;
            sa.sa_flags = 0; // Explicitly omit SA_RESTART so blocking syscalls observe EINTR.
            libc::sigemptyset(&mut sa.sa_mask);
            if libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut()) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut()) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(handle)
    }

    /// Returns `true` if shutdown has been triggered via signal or [`Self::trigger`].
    pub fn is_triggered(&self) -> bool {
        self.inner.triggered.load(Ordering::Acquire)
            || (self.inner.installed && SIGNAL_TRIGGERED.load(Ordering::Acquire))
    }

    /// Programmatically trigger shutdown and wake any waiter blocked on the `eventfd`.
    pub fn trigger(&self) {
        self.inner.triggered.store(true, Ordering::Release);
        let val: u64 = 1;
        // SAFETY: `self.inner.efd` is a live `eventfd` owned by `Arc<HandleInner>`.
        let _ = unsafe {
            libc::write(
                self.inner.efd,
                (&val as *const u64).cast(),
                std::mem::size_of::<u64>(),
            )
        };
    }

    /// Underlying `eventfd(2)` file descriptor (readable when triggered).
    pub fn event_fd(&self) -> RawFd {
        self.inner.efd
    }

    fn drain_eventfd(&self) {
        let mut buf: u64 = 0;
        // SAFETY: non-blocking read of 8 bytes from owned `eventfd`.
        let _ = unsafe {
            libc::read(
                self.inner.efd,
                (&mut buf as *mut u64).cast(),
                std::mem::size_of::<u64>(),
            )
        };
    }

    /// Block the calling thread until shutdown is triggered.
    pub fn wait_blocking(&self) {
        while !self.is_triggered() {
            let mut pfd = libc::pollfd {
                fd: self.inner.efd,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: valid single-element `pollfd` slice.
            let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
            if rc > 0 {
                self.drain_eventfd();
            }
        }
    }

    /// Block until shutdown is triggered or `timeout` elapses. Returns `true` if triggered.
    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        if self.is_triggered() {
            return true;
        }
        let deadline = Instant::now() + timeout;
        loop {
            if self.is_triggered() {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return self.is_triggered();
            }
            let rem_ms = deadline
                .saturating_duration_since(now)
                .as_millis()
                .min(i32::MAX as u128) as i32;
            let mut pfd = libc::pollfd {
                fd: self.inner.efd,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: valid single-element `pollfd` slice.
            let rc = unsafe { libc::poll(&mut pfd, 1, rem_ms) };
            if rc > 0 {
                self.drain_eventfd();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static SIGNAL_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn shutdown_flag_tracks_draining_state() {
        let flag = ShutdownFlag::new();
        assert!(!flag.is_draining());
        let arc = flag.clone_arc();
        assert!(!arc.load(Ordering::Acquire));
        flag.set_draining();
        assert!(flag.is_draining());
        assert!(arc.load(Ordering::Acquire));

        let wrapped = ShutdownFlag::from_arc(Arc::new(AtomicBool::new(true)));
        assert!(wrapped.is_draining());
    }

    #[test]
    fn trigger_wakes_wait_timeout() {
        let handle = ShutdownHandle::new().unwrap();
        assert!(!handle.is_triggered());
        assert!(handle.event_fd() >= 0);

        let h2 = handle.clone();
        let starter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            h2.trigger();
        });

        let start = Instant::now();
        let triggered = handle.wait_timeout(Duration::from_secs(5));
        assert!(triggered, "trigger() must wake wait_timeout");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "wait_timeout should wake promptly on trigger()"
        );
        assert!(handle.is_triggered());
        starter.join().unwrap();
    }

    #[test]
    fn wait_timeout_expires_when_not_triggered() {
        let handle = ShutdownHandle::new().unwrap();
        assert!(!handle.wait_timeout(Duration::from_millis(25)));
        assert!(!handle.is_triggered());
    }

    #[test]
    fn wait_blocking_returns_after_trigger() {
        let handle = ShutdownHandle::new().unwrap();
        let h2 = handle.clone();
        let t = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            h2.trigger();
        });
        handle.wait_blocking();
        assert!(handle.is_triggered());
        t.join().unwrap();
    }

    #[test]
    fn install_handles_sigterm_and_wakes_waiter() {
        let _guard = SIGNAL_TEST_LOCK.lock().unwrap();
        let mut prev_term: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut prev_int: libc::sigaction = unsafe { std::mem::zeroed() };
        unsafe {
            libc::sigaction(libc::SIGTERM, std::ptr::null(), &mut prev_term);
            libc::sigaction(libc::SIGINT, std::ptr::null(), &mut prev_int);
        }

        let handle = ShutdownHandle::install().unwrap();
        assert!(!handle.is_triggered());
        unsafe { libc::raise(libc::SIGTERM) };
        assert!(handle.wait_timeout(Duration::from_secs(1)));
        assert!(handle.is_triggered());

        drop(handle);
        SIGNAL_TRIGGERED.store(false, Ordering::Release);
        unsafe {
            libc::sigaction(libc::SIGTERM, &prev_term, std::ptr::null_mut());
            libc::sigaction(libc::SIGINT, &prev_int, std::ptr::null_mut());
        }
    }
}
