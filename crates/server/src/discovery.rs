//! DNS / Kubernetes headless-service peer discovery and background refresh.

use crate::config::{deterministic_endpoint_uuid, ClusterMode, ClusterPlan, ServerConfig};
use crate::membership::{default_quorum, MemberInfo};
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Pluggable DNS resolver abstraction for production (`StdDnsResolver`) and
/// deterministic unit tests.
pub trait DnsResolver: Send + Sync {
    /// Resolve `target` (`host`, `host:port`, or `[ipv6]:port`) into a sorted,
    /// deduplicated list of IP addresses.
    fn resolve(&self, target: &str, default_port: u16) -> io::Result<Vec<IpAddr>>;
}

/// Production DNS resolver backed by `std::net::ToSocketAddrs`.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdDnsResolver;

impl DnsResolver for StdDnsResolver {
    fn resolve(&self, target: &str, default_port: u16) -> io::Result<Vec<IpAddr>> {
        let s = target.trim();
        if s.is_empty() {
            return Ok(Vec::new());
        }
        if let Ok(ip) = s.parse::<IpAddr>() {
            return Ok(vec![ip]);
        }
        let lookup = format_lookup_target(s, default_port);
        let addrs = lookup.to_socket_addrs()?;
        let mut ips: Vec<IpAddr> = addrs.map(|a| a.ip()).collect();
        ips.sort();
        ips.dedup();
        Ok(ips)
    }
}

fn format_lookup_target(target: &str, default_port: u16) -> String {
    if target.starts_with('[') {
        if target.contains("]:") {
            return target.to_string();
        }
        return format!("{target}:{default_port}");
    }
    if target.contains(':') {
        // Check whether this is `host:port` vs an unbracketed IPv6 literal.
        if let Some((h, p)) = target.rsplit_once(':') {
            if !h.contains(':') && p.parse::<u16>().is_ok() {
                return target.to_string();
            }
        }
        return format!("[{target}]:{default_port}");
    }
    format!("{target}:{default_port}")
}

/// Resolve this node's own IP(s) from `advertise_host` (and non-wildcard
/// `bind_host` if applicable).
pub fn resolve_self_ips(
    resolver: &dyn DnsResolver,
    advertise_host: &str,
    bind_host: &str,
    client_port: u16,
) -> Vec<IpAddr> {
    let mut ips = Vec::new();
    if let Ok(ip) = advertise_host.parse::<IpAddr>() {
        if !ip.is_unspecified() {
            ips.push(ip);
        }
    } else if let Ok(resolved) = resolver.resolve(advertise_host, client_port) {
        for ip in resolved {
            if !ip.is_unspecified() {
                ips.push(ip);
            }
        }
    }
    if ips.is_empty() {
        if let Ok(ip) = bind_host.parse::<IpAddr>() {
            if !ip.is_unspecified() {
                ips.push(ip);
            }
        }
    }
    ips.sort();
    ips.dedup();
    ips
}

/// Poll `target` every 100ms up to `wait_ms` until enough peers appear in DNS:
/// - when `expected_members > 1`: returns early once `ips.len() >= expected_members`;
/// - when `expected_members <= 1`: returns early once at least 1 remote peer
///   (not in `self_ips`) resolves.
pub fn wait_for_peers(
    resolver: &dyn DnsResolver,
    target: &str,
    default_port: u16,
    self_ips: &[IpAddr],
    expected_members: usize,
    wait_ms: u64,
) -> Vec<IpAddr> {
    let deadline = Instant::now() + Duration::from_millis(wait_ms);
    loop {
        let mut ips = resolver.resolve(target, default_port).unwrap_or_default();
        ips.sort();
        ips.dedup();

        let ready = if expected_members > 1 {
            ips.len() >= expected_members
        } else {
            ips.iter().any(|ip| !self_ips.contains(ip))
        };
        if ready {
            return ips;
        }
        let now = Instant::now();
        if now >= deadline {
            return ips;
        }
        let remaining = deadline.saturating_duration_since(now);
        std::thread::sleep(remaining.min(Duration::from_millis(100)));
    }
}

/// Compute strictly lower-IP peers from a sorted/unsorted list of discovered IPs.
pub fn lower_peer_ips(discovered_ips: &[IpAddr], self_ips: &[IpAddr]) -> Vec<IpAddr> {
    let mut sorted = discovered_ips.to_vec();
    sorted.sort();
    sorted.dedup();

    let Some(my_ip) = self_ips
        .iter()
        .find(|ip| sorted.contains(ip))
        .or_else(|| self_ips.first())
        .copied()
    else {
        return Vec::new();
    };

    sorted
        .into_iter()
        .filter(|ip| !self_ips.contains(ip) && *ip < my_ip)
        .collect()
}

/// Build the DNS bootstrap [`ClusterPlan`] from discovered peer IPs.
///
/// - If self has the lowest IP (or no lower peers exist), boots as initial
///   master (`join_id = 0`, `join_as = None`).
/// - If one or more peers sort strictly lower than self, creates placeholder
///   members with sentinel UUIDs `(0, idx as i64)` (strictly distinct from
///   `self_uuid`) and sets `join_as = Some(self_info)`.
/// - Preserves `backups` as configured without clamping to `0` at startup.
pub fn build_dns_bootstrap_plan(
    cfg: &ServerConfig,
    discovered_ips: &[IpAddr],
    self_ips: &[IpAddr],
) -> ClusterPlan {
    let adv = cfg.effective_advertise_host();
    let client_port = cfg.effective_client_port();
    let member_port = cfg.effective_member_port();
    let cores = cfg.effective_cores();
    let tpc_ports = cfg.effective_tpc_ports();
    let self_uuid = deterministic_endpoint_uuid(&adv, client_port, member_port);
    let quorum = cfg
        .cluster
        .quorum
        .unwrap_or_else(|| default_quorum(cfg.cluster.members.max(1)));
    let backups = cfg.cluster.backups;

    let lower = lower_peer_ips(discovered_ips, self_ips);
    if lower.is_empty() {
        let self_info = MemberInfo::new(
            self_uuid,
            adv.clone(),
            i32::from(client_port),
            i32::from(member_port),
            0,
        );
        ClusterPlan {
            mode: ClusterMode::DnsDiscovery,
            self_uuid,
            self_index: 0,
            advertise_host: adv,
            client_port,
            member_port,
            tpc_ports,
            cores,
            backups,
            quorum,
            bootstrap_members: vec![self_info],
            join_as: None,
            joining: false,
        }
    } else {
        let mut bootstrap_members = Vec::with_capacity(lower.len() + 1);
        for (idx, ip) in lower.iter().enumerate() {
            bootstrap_members.push(MemberInfo::new(
                (0, idx as i64),
                ip.to_string(),
                i32::from(client_port),
                i32::from(member_port),
                idx as u64,
            ));
        }
        let self_index = lower.len();
        let self_info = MemberInfo::new(
            self_uuid,
            adv.clone(),
            i32::from(client_port),
            i32::from(member_port),
            self_index as u64,
        );
        bootstrap_members.push(self_info.clone());
        ClusterPlan {
            mode: ClusterMode::DnsDiscovery,
            self_uuid,
            self_index,
            advertise_host: adv,
            client_port,
            member_port,
            tpc_ports,
            cores,
            backups,
            quorum,
            bootstrap_members,
            join_as: Some(self_info),
            joining: true,
        }
    }
}

/// Run startup DNS wait and construct the initial [`ClusterPlan`] plus resolved
/// self IP(s) for background refresh.
pub fn bootstrap_dns_cluster(
    cfg: &ServerConfig,
    resolver: &dyn DnsResolver,
) -> (ClusterPlan, Vec<IpAddr>) {
    let adv = cfg.effective_advertise_host();
    let client_port = cfg.effective_client_port();
    let self_ips = resolve_self_ips(resolver, &adv, &cfg.server.bind_host, client_port);
    let target = cfg.cluster.discover_dns.as_deref().unwrap_or_default();
    let discovered = wait_for_peers(
        resolver,
        target,
        client_port,
        &self_ips,
        cfg.cluster.members,
        cfg.cluster.discover_wait_ms,
    );
    let plan = build_dns_bootstrap_plan(cfg, &discovered, &self_ips);
    (plan, self_ips)
}

/// Configuration for [`spawn_dns_refresh`].
#[derive(Clone)]
pub struct DnsRefreshConfig {
    pub target: String,
    pub advertise_host: String,
    pub bind_host: String,
    pub client_port: u16,
    pub member_port: u16,
    pub self_ips: Vec<IpAddr>,
    pub interval: Duration,
    pub stop: Arc<AtomicBool>,
}

/// Spawn a background DNS refresh thread that polls `cfg.target` every
/// `cfg.interval` and invokes `on_lower_peers` whenever the set of lower-IP
/// peer `SocketAddr`s changes and is non-empty.
pub fn spawn_dns_refresh<F>(
    resolver: Arc<dyn DnsResolver>,
    mut cfg: DnsRefreshConfig,
    mut on_lower_peers: F,
) -> std::thread::JoinHandle<()>
where
    F: FnMut(Vec<SocketAddr>) + Send + 'static,
{
    std::thread::spawn(move || {
        let mut last_emitted: Vec<SocketAddr> = Vec::new();
        let sleep_slice = Duration::from_millis(50);

        while !cfg.stop.load(Ordering::Acquire) {
            let mut waited = Duration::ZERO;
            while waited < cfg.interval {
                if cfg.stop.load(Ordering::Acquire) {
                    return;
                }
                let step = (cfg.interval - waited).min(sleep_slice);
                std::thread::sleep(step);
                waited += step;
            }
            if cfg.stop.load(Ordering::Acquire) {
                return;
            }

            if cfg.self_ips.is_empty() {
                cfg.self_ips = resolve_self_ips(
                    resolver.as_ref(),
                    &cfg.advertise_host,
                    &cfg.bind_host,
                    cfg.client_port,
                );
            }

            let Ok(discovered) = resolver.resolve(&cfg.target, cfg.client_port) else {
                continue;
            };
            let lower: Vec<SocketAddr> = lower_peer_ips(&discovered, &cfg.self_ips)
                .into_iter()
                .map(|ip| SocketAddr::new(ip, cfg.member_port))
                .collect();

            if lower != last_emitted {
                if !lower.is_empty() {
                    on_lower_peers(lower.clone());
                }
                last_emitted = lower;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::net::Ipv4Addr;
    use std::sync::Mutex;

    struct MockDnsResolver {
        records: Mutex<HashMap<String, Vec<Vec<IpAddr>>>>,
        calls: Mutex<usize>,
    }

    impl MockDnsResolver {
        fn fixed(entries: &[(&str, Vec<IpAddr>)]) -> Self {
            let records = entries
                .iter()
                .map(|(k, v)| ((*k).to_string(), vec![v.clone()]))
                .collect();
            Self {
                records: Mutex::new(records),
                calls: Mutex::new(0),
            }
        }

        fn sequenced(entries: &[(&str, Vec<Vec<IpAddr>>)]) -> Self {
            let records = entries
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect();
            Self {
                records: Mutex::new(records),
                calls: Mutex::new(0),
            }
        }
    }

    impl DnsResolver for MockDnsResolver {
        fn resolve(&self, target: &str, _default_port: u16) -> io::Result<Vec<IpAddr>> {
            let host = target.split_once(':').map(|(h, _)| h).unwrap_or(target);
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            let mut guard = self.records.lock().unwrap();
            let Some(seq) = guard.get_mut(host) else {
                return Ok(Vec::new());
            };
            let mut list = if seq.len() > 1 {
                seq.remove(0)
            } else {
                seq.first().cloned().unwrap_or_default()
            };
            list.sort();
            list.dedup();
            Ok(list)
        }
    }

    fn ip(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, last))
    }

    #[test]
    fn wait_for_peers_returns_early_when_quorum_reached() {
        let resolver = MockDnsResolver::sequenced(&[(
            "bonsai-headless",
            vec![vec![ip(2)], vec![ip(2), ip(1), ip(3)]],
        )]);
        let self_ips = vec![ip(2)];
        let start = Instant::now();
        let got = wait_for_peers(&resolver, "bonsai-headless", 5701, &self_ips, 3, 3000);
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(got, vec![ip(1), ip(2), ip(3)]);
    }

    #[test]
    fn wait_for_peers_single_member_waits_for_remote_peer() {
        let resolver = MockDnsResolver::sequenced(&[(
            "bonsai-headless",
            vec![vec![ip(1)], vec![ip(1), ip(2)]],
        )]);
        let got = wait_for_peers(&resolver, "bonsai-headless", 5701, &[ip(1)], 1, 2000);
        assert_eq!(got, vec![ip(1), ip(2)]);
    }

    #[test]
    fn build_dns_bootstrap_plan_lowest_ip_boots_as_master_and_keeps_backups() {
        let mut cfg = ServerConfig::default();
        cfg.server.advertise_host = Some("10.0.0.1".into());
        cfg.cluster.discover_dns = Some("bonsai-headless".into());
        cfg.cluster.members = 3;
        cfg.cluster.backups = 2;

        let plan = build_dns_bootstrap_plan(&cfg, &[ip(3), ip(1), ip(2)], &[ip(1)]);
        assert_eq!(plan.self_index, 0);
        assert!(!plan.joining);
        assert!(plan.join_as.is_none());
        assert_eq!(plan.bootstrap_members.len(), 1);
        assert_eq!(plan.bootstrap_members[0].join_id, 0);
        assert_eq!(plan.backups, 2); // never clamped to 0 at startup
        assert_eq!(plan.quorum, 2);
        assert!(plan.self_uuid.0 > 1 && plan.self_uuid.1 > 0);
    }

    #[test]
    fn build_dns_bootstrap_plan_higher_ip_uses_distinct_placeholders_and_join_as() {
        let mut cfg = ServerConfig::default();
        cfg.server.advertise_host = Some("pod-2.bonsai-headless".into());
        cfg.cluster.discover_dns = Some("bonsai-headless".into());
        cfg.cluster.members = 3;
        cfg.cluster.backups = 1;

        let resolver = MockDnsResolver::fixed(&[
            ("pod-2.bonsai-headless", vec![ip(3)]),
            ("bonsai-headless", vec![ip(3), ip(1), ip(2)]),
        ]);
        let (plan, self_ips) = bootstrap_dns_cluster(&cfg, &resolver);
        assert_eq!(self_ips, vec![ip(3)]);
        assert!(plan.joining);
        assert!(plan.join_as.is_some());
        assert_eq!(plan.self_index, 2);
        assert_eq!(plan.bootstrap_members.len(), 3);
        assert_eq!(plan.bootstrap_members[0].uuid, (0, 0));
        assert_eq!(plan.bootstrap_members[0].host, "10.0.0.1");
        assert_eq!(plan.bootstrap_members[1].uuid, (0, 1));
        assert_eq!(plan.bootstrap_members[1].host, "10.0.0.2");
        assert_eq!(plan.bootstrap_members[2].uuid, plan.self_uuid);
        assert_ne!(plan.bootstrap_members[0].uuid, plan.self_uuid);
        assert_ne!(plan.bootstrap_members[1].uuid, plan.self_uuid);
    }

    #[test]
    fn spawn_dns_refresh_emits_newly_discovered_lower_peers_and_stops() {
        let resolver = Arc::new(MockDnsResolver::sequenced(&[(
            "bonsai-headless",
            vec![vec![ip(5)], vec![ip(5), ip(2), ip(1)]],
        )]));
        let stop = Arc::new(AtomicBool::new(false));
        let received: Arc<Mutex<Vec<Vec<SocketAddr>>>> = Arc::new(Mutex::new(Vec::new()));
        let rx_clone = received.clone();

        let jh = spawn_dns_refresh(
            resolver,
            DnsRefreshConfig {
                target: "bonsai-headless".into(),
                advertise_host: "10.0.0.5".into(),
                bind_host: "0.0.0.0".into(),
                client_port: 5701,
                member_port: 7701,
                self_ips: vec![ip(5)],
                interval: Duration::from_millis(25),
                stop: stop.clone(),
            },
            move |peers| {
                rx_clone.lock().unwrap().push(peers);
            },
        );

        let deadline = Instant::now() + Duration::from_secs(2);
        while received.lock().unwrap().is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, Ordering::Release);
        jh.join().unwrap();

        let batches = received.lock().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0],
            vec![SocketAddr::new(ip(1), 7701), SocketAddr::new(ip(2), 7701)]
        );
    }

    #[test]
    fn std_dns_resolver_handles_localhost_and_literals() {
        let r = StdDnsResolver;
        assert_eq!(
            r.resolve("127.0.0.1", 5701).unwrap(),
            vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]
        );
        let ips = r.resolve("localhost:5701", 5701).unwrap();
        assert!(!ips.is_empty());
    }
}
