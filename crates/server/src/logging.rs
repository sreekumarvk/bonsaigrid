//! Lightweight, zero-external-dependency structured logger.
//!
//! Writes single-line `text` or RFC 8259-escaped `json` records to locked
//! `stderr` with UTC RFC3339 millisecond timestamps. Disabled levels short-circuit
//! with a single `Relaxed` atomic load before evaluating any formatting args.

use crate::config::{LogFormat, LogLevel};
use chrono::{SecondsFormat, Utc};
use std::fmt::{self, Write as _};
use std::io::Write as _;
use std::sync::atomic::{AtomicU8, Ordering};

static LOG_LEVEL: AtomicU8 = AtomicU8::new(LogLevel::Info as u8);
static LOG_FORMAT: AtomicU8 = AtomicU8::new(LogFormat::Text as u8);

/// Initialize the process-wide log level and output format.
pub fn init(level: LogLevel, format: LogFormat) {
    LOG_LEVEL.store(level as u8, Ordering::Relaxed);
    LOG_FORMAT.store(format as u8, Ordering::Relaxed);
}

/// Return the currently configured minimum log level.
#[inline]
pub fn current_level() -> LogLevel {
    match LOG_LEVEL.load(Ordering::Relaxed) {
        0 => LogLevel::Error,
        1 => LogLevel::Warn,
        2 => LogLevel::Info,
        3 => LogLevel::Debug,
        _ => LogLevel::Trace,
    }
}

/// Return the currently configured log output format.
#[inline]
pub fn current_format() -> LogFormat {
    match LOG_FORMAT.load(Ordering::Relaxed) {
        1 => LogFormat::Json,
        _ => LogFormat::Text,
    }
}

/// Fast-path level filter checked before evaluating macro arguments.
#[inline]
pub fn enabled(level: LogLevel) -> bool {
    (level as u8) <= LOG_LEVEL.load(Ordering::Relaxed)
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum LogValue<'a> {
    Str(&'a str),
    I64(i64),
    U64(u64),
    F64(f64),
    Bool(bool),
    Display(&'a dyn fmt::Display),
}

#[doc(hidden)]
pub struct DebugDisplay<'a, T: ?Sized>(pub &'a T);

impl<T: fmt::Debug + ?Sized> fmt::Display for DebugDisplay<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.0, f)
    }
}

/// Autoref specialization probe so primitive numbers/booleans emit native JSON
/// types while any `Display` type formats cleanly without moving ownership.
#[doc(hidden)]
pub struct Probe<'a, T: ?Sized>(pub &'a T);

impl<'a> Probe<'a, bool> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::Bool(*self.0)
    }
}

impl<'a> Probe<'a, u8> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::U64(u64::from(*self.0))
    }
}

impl<'a> Probe<'a, u16> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::U64(u64::from(*self.0))
    }
}

impl<'a> Probe<'a, u32> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::U64(u64::from(*self.0))
    }
}

impl<'a> Probe<'a, u64> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::U64(*self.0)
    }
}

impl<'a> Probe<'a, usize> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::U64(*self.0 as u64)
    }
}

impl<'a> Probe<'a, i8> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::I64(i64::from(*self.0))
    }
}

impl<'a> Probe<'a, i16> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::I64(i64::from(*self.0))
    }
}

impl<'a> Probe<'a, i32> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::I64(i64::from(*self.0))
    }
}

impl<'a> Probe<'a, i64> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::I64(*self.0)
    }
}

impl<'a> Probe<'a, isize> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::I64(*self.0 as i64)
    }
}

impl<'a> Probe<'a, f32> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::F64(f64::from(*self.0))
    }
}

impl<'a> Probe<'a, f64> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::F64(*self.0)
    }
}

impl<'a> Probe<'a, &str> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::Str(self.0)
    }
}

impl<'a> Probe<'a, str> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::Str(self.0)
    }
}

impl<'a> Probe<'a, String> {
    #[inline]
    pub fn as_log_value(&self) -> LogValue<'a> {
        LogValue::Str(self.0.as_str())
    }
}

#[doc(hidden)]
pub trait DisplayLogFallback<'a> {
    fn as_log_value(&self) -> LogValue<'a>;
}

impl<'a, T: fmt::Display> DisplayLogFallback<'a> for Probe<'a, T> {
    #[inline]
    fn as_log_value(&self) -> LogValue<'a> {
        LogValue::Display(self.0)
    }
}

/// Write a string wrapped in quotes with full RFC 8259 JSON escaping.
pub fn write_json_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn needs_text_quoting(s: &str) -> bool {
    s.is_empty()
        || s.chars()
            .any(|c| c.is_whitespace() || c == '"' || c == '\\' || c == '=' || (c as u32) < 0x20)
}

fn write_text_value(out: &mut String, s: &str) {
    if needs_text_quoting(s) {
        write_json_str(out, s);
    } else {
        out.push_str(s);
    }
}

fn write_text_message(out: &mut String, msg: &str) {
    for ch in msg.chars() {
        match ch {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 && c != '\t' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
}

/// Format a single structured log line (with trailing newline) using explicit
/// timestamp, format, level, target, message, and key-value fields.
pub fn format_record(
    ts: &str,
    format: LogFormat,
    level: LogLevel,
    target: &str,
    msg: fmt::Arguments<'_>,
    fields: &[(&str, LogValue<'_>)],
) -> String {
    let mut line = String::with_capacity(128);
    let mut msg_buf = String::new();
    let _ = msg_buf.write_fmt(msg);

    match format {
        LogFormat::Text => {
            let _ = write!(line, "{ts} {} [{target}] ", level.as_str());
            write_text_message(&mut line, &msg_buf);
            let mut val_buf = String::new();
            for (k, v) in fields {
                line.push(' ');
                line.push_str(k);
                line.push('=');
                match v {
                    LogValue::Str(s) => write_text_value(&mut line, s),
                    LogValue::I64(n) => {
                        let _ = write!(line, "{n}");
                    }
                    LogValue::U64(n) => {
                        let _ = write!(line, "{n}");
                    }
                    LogValue::F64(n) => {
                        let _ = write!(line, "{n}");
                    }
                    LogValue::Bool(b) => {
                        let _ = write!(line, "{b}");
                    }
                    LogValue::Display(d) => {
                        val_buf.clear();
                        let _ = write!(val_buf, "{d}");
                        write_text_value(&mut line, &val_buf);
                    }
                }
            }
            line.push('\n');
        }
        LogFormat::Json => {
            line.push_str("{\"ts\":");
            write_json_str(&mut line, ts);
            line.push_str(",\"level\":");
            write_json_str(&mut line, level.as_str());
            line.push_str(",\"target\":");
            write_json_str(&mut line, target);
            line.push_str(",\"msg\":");
            write_json_str(&mut line, &msg_buf);
            let mut val_buf = String::new();
            for (k, v) in fields {
                line.push(',');
                write_json_str(&mut line, k);
                line.push(':');
                match v {
                    LogValue::Str(s) => write_json_str(&mut line, s),
                    LogValue::I64(n) => {
                        let _ = write!(line, "{n}");
                    }
                    LogValue::U64(n) => {
                        let _ = write!(line, "{n}");
                    }
                    LogValue::F64(n) => {
                        if n.is_finite() {
                            let _ = write!(line, "{n}");
                        } else {
                            let _ = write!(line, "\"{n}\"");
                        }
                    }
                    LogValue::Bool(b) => {
                        let _ = write!(line, "{b}");
                    }
                    LogValue::Display(d) => {
                        val_buf.clear();
                        let _ = write!(val_buf, "{d}");
                        write_json_str(&mut line, &val_buf);
                    }
                }
            }
            line.push_str("}\n");
        }
    }
    line
}

#[doc(hidden)]
pub fn write_record(
    level: LogLevel,
    target: &str,
    msg: fmt::Arguments<'_>,
    fields: &[(&str, LogValue<'_>)],
) {
    if !enabled(level) {
        return;
    }
    let ts = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let line = format_record(&ts, current_format(), level, target, msg, fields);
    let stderr = std::io::stderr();
    let mut lock = stderr.lock();
    let _ = lock.write_all(line.as_bytes());
}

#[macro_export]
#[doc(hidden)]
macro_rules! __bonsai_log_fields {
    ($level:expr, $target:expr, $msg:expr, [$($acc:tt)*],) => {
        $crate::logging::write_record($level, $target, $msg, &[$($acc)*])
    };
    ($level:expr, $target:expr, $msg:expr, [$($acc:tt)*], $k:ident = % $v:expr $(, $($rest:tt)*)?) => {
        $crate::__bonsai_log_fields!(
            $level,
            $target,
            $msg,
            [$($acc)* (stringify!($k), $crate::logging::LogValue::Display(&$v)),],
            $($($rest)*)?
        )
    };
    ($level:expr, $target:expr, $msg:expr, [$($acc:tt)*], $k:ident = ? $v:expr $(, $($rest:tt)*)?) => {
        $crate::__bonsai_log_fields!(
            $level,
            $target,
            $msg,
            [$($acc)* (stringify!($k), $crate::logging::LogValue::Display(&$crate::logging::DebugDisplay(&$v))),],
            $($($rest)*)?
        )
    };
    ($level:expr, $target:expr, $msg:expr, [$($acc:tt)*], $k:ident = $v:expr $(, $($rest:tt)*)?) => {
        $crate::__bonsai_log_fields!(
            $level,
            $target,
            $msg,
            [$($acc)* (stringify!($k), $crate::logging::Probe(&$v).as_log_value()),],
            $($($rest)*)?
        )
    };
}

#[macro_export]
#[doc(hidden)]
macro_rules! __bonsai_log_impl {
    ($level:expr, $target:expr, $msg:expr $(,)?) => {
        if $crate::logging::enabled($level) {
            $crate::logging::write_record($level, $target, format_args!("{}", $msg), &[]);
        }
    };
    ($level:expr, $target:expr, $msg:expr, $k:ident = $($rest:tt)+) => {
        if $crate::logging::enabled($level) {
            #[allow(unused_imports)]
            use $crate::logging::DisplayLogFallback as _;
            $crate::__bonsai_log_fields!(
                $level,
                $target,
                format_args!("{}", $msg),
                [],
                $k = $($rest)+
            );
        }
    };
    ($level:expr, $target:expr, $fmt:literal, $($arg:expr),+ $(,)?) => {
        if $crate::logging::enabled($level) {
            $crate::logging::write_record($level, $target, format_args!($fmt, $($arg),+), &[]);
        }
    };
}

macro_rules! log_error {
    ($($tt:tt)+) => {
        $crate::__bonsai_log_impl!($crate::config::LogLevel::Error, $($tt)+)
    };
}

macro_rules! log_warn {
    ($($tt:tt)+) => {
        $crate::__bonsai_log_impl!($crate::config::LogLevel::Warn, $($tt)+)
    };
}

macro_rules! log_info {
    ($($tt:tt)+) => {
        $crate::__bonsai_log_impl!($crate::config::LogLevel::Info, $($tt)+)
    };
}

macro_rules! log_debug {
    ($($tt:tt)+) => {
        $crate::__bonsai_log_impl!($crate::config::LogLevel::Debug, $($tt)+)
    };
}

macro_rules! log_trace {
    ($($tt:tt)+) => {
        $crate::__bonsai_log_impl!($crate::config::LogLevel::Trace, $($tt)+)
    };
}

pub(crate) use {log_debug, log_error, log_info, log_trace, log_warn};

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    #[test]
    fn text_format_renders_timestamp_level_target_and_fields() {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 5701);
        let cores = 4usize;
        let line = format_record(
            "2026-12-06T12:34:56.789Z",
            LogFormat::Text,
            LogLevel::Info,
            "server::bootstrap",
            format_args!("Server listening"),
            &[
                ("addr", Probe(&addr).as_log_value()),
                ("cores", Probe(&cores).as_log_value()),
                ("tls", Probe(&true).as_log_value()),
                ("note", Probe(&"with space").as_log_value()),
            ],
        );
        assert_eq!(
            line,
            "2026-12-06T12:34:56.789Z INFO [server::bootstrap] Server listening addr=127.0.0.1:5701 cores=4 tls=true note=\"with space\"\n"
        );
    }

    #[test]
    fn json_format_escapes_rfc8259_and_preserves_scalar_types() {
        let addr = "127.0.0.1:5701";
        let cores = 4usize;
        let line = format_record(
            "2026-12-06T12:34:56.789Z",
            LogFormat::Json,
            LogLevel::Warn,
            "server::\"quoted\"",
            format_args!("line1\nline2\t\"q\"\\ctrl\x07"),
            &[
                ("addr", Probe(&addr).as_log_value()),
                ("cores", Probe(&cores).as_log_value()),
                ("ok", Probe(&false).as_log_value()),
                ("err", Probe(&"bad\r\nmsg").as_log_value()),
            ],
        );
        assert_eq!(
            line,
            "{\"ts\":\"2026-12-06T12:34:56.789Z\",\"level\":\"WARN\",\"target\":\"server::\\\"quoted\\\"\",\"msg\":\"line1\\nline2\\t\\\"q\\\"\\\\ctrl\\u0007\",\"addr\":\"127.0.0.1:5701\",\"cores\":4,\"ok\":false,\"err\":\"bad\\r\\nmsg\"}\n"
        );
    }

    #[test]
    fn json_non_finite_floats_serialize_as_valid_json_strings() {
        let nan = f64::NAN;
        let inf = f64::INFINITY;
        let line = format_record(
            "2026-12-06T12:34:56.789Z",
            LogFormat::Json,
            LogLevel::Debug,
            "server::test",
            format_args!("floats"),
            &[
                ("nan", Probe(&nan).as_log_value()),
                ("inf", Probe(&inf).as_log_value()),
            ],
        );
        assert!(line.contains("\"nan\":\"NaN\""));
        assert!(line.contains("\"inf\":\"inf\""));
    }

    #[test]
    fn level_filtering_skips_disabled_argument_evaluation() {
        let prev_level = current_level();
        let prev_fmt = current_format();
        init(LogLevel::Warn, LogFormat::Text);

        assert!(enabled(LogLevel::Error));
        assert!(enabled(LogLevel::Warn));
        assert!(!enabled(LogLevel::Info));
        assert!(!enabled(LogLevel::Debug));
        assert!(!enabled(LogLevel::Trace));

        let evaluated = AtomicUsize::new(0);
        let side_effect = || {
            evaluated.fetch_add(1, AtomicOrdering::Relaxed);
            "computed"
        };

        log_debug!("server::test", "should be skipped", val = side_effect());
        log_trace!("server::test", "also skipped {}", side_effect());
        assert_eq!(evaluated.load(AtomicOrdering::Relaxed), 0);

        init(prev_level, prev_fmt);
    }

    #[test]
    fn macros_compile_with_all_field_forms() {
        let prev_level = current_level();
        let prev_fmt = current_format();
        init(LogLevel::Error, LogFormat::Json);

        let port = 5701u16;
        let targets = vec!["a:7801"];
        let name = String::from("dev");
        if false {
            log_error!("server::test", "disabled/enabled check", port = port);
        }
        log_warn!("server::test", "warn message", cluster = name);
        log_info!("server::test", "plain message");
        log_info!("server::test", "formatted {}", port);
        log_info!(
            "server::test",
            "fields",
            port = port,
            cluster = name,
            display = %port,
            debug = ?targets,
        );
        // Ensure `name` and `targets` were not moved by the macro.
        assert_eq!(name, "dev");
        assert_eq!(targets.len(), 1);

        init(prev_level, prev_fmt);
    }
}
