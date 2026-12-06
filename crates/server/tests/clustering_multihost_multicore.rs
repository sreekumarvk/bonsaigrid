use protocol::fixed::{read_i32_le, read_uuid, write_i32_le, write_uuid};
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use protocol::primitives::{data_frame, null_frame, string_frame};
use security::optable::{
    OP_CLIENT_AUTHENTICATION, OP_CLIENT_TPC_AUTHENTICATION, OP_MAP_GET, OP_MAP_PUT,
};
use server::config::{ClusterMode, ServerConfig};
use server::discovery::{self, DnsRefreshConfig, DnsResolver};
use server::events::EventBroker;
use server::handlers::PARTITION_COUNT;
use server::member_thread::{
    spawn_with_opts, ClusterEvent, MemberJob, MemberJobRx, MemberSpawnOpts, SharedCluster,
};
use server::membership::Cluster;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use store::Store;

const BONSAI_BIN: &str = env!("CARGO_BIN_EXE_bonsaigrid");
const SERVER_BIN: &str = env!("CARGO_BIN_EXE_server");

fn free_port_on(ip: &str) -> u16 {
    TcpListener::bind(format!("{ip}:0"))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn free_contiguous_ports(count: u16) -> u16 {
    for _ in 0..64 {
        let base = free_port_on("127.0.0.1");
        if base.checked_add(count).is_none() {
            continue;
        }
        let mut held = Vec::with_capacity(count as usize);
        let mut ok = true;
        for offset in 0..count {
            match TcpListener::bind(("127.0.0.1", base + offset)) {
                Ok(l) => held.push(l),
                Err(_) => {
                    ok = false;
                    break;
                }
            }
        }
        if ok {
            drop(held);
            return base;
        }
    }
    panic!("failed to reserve {count} contiguous free ports");
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn terminate(&mut self) -> i32 {
        if let Some(ref mut c) = self.0 {
            unsafe { libc::kill(c.id() as libc::pid_t, libc::SIGTERM) };
            let st = c.wait().unwrap();
            self.0 = None;
            return st.code().unwrap_or(-1);
        }
        -1
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(ref mut c) = self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn http_get(host: &str, port: u16, path: &str) -> std::io::Result<(u16, String)> {
    let mut s = TcpStream::connect_timeout(
        &format!("{host}:{port}").parse().unwrap(),
        Duration::from_millis(500),
    )?;
    s.set_read_timeout(Some(Duration::from_secs(2)))?;
    s.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n").as_bytes(),
    )?;
    let mut raw = String::new();
    s.read_to_string(&mut raw)?;
    let (hdr, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let code = hdr
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((code, body.to_string()))
}

fn wait_cluster_size(host: &str, port: u16, expected: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok((200, body)) = http_get(host, port, "/hazelcast/health/cluster-size") {
            if body.trim() == expected.to_string() {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    let last = http_get(host, port, "/hazelcast/health/cluster-size");
    panic!("node {host}:{port} did not reach cluster-size {expected}: {last:?}");
}

fn read_wire_msg(s: &mut TcpStream) -> Vec<Frame> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        if let Some((frames, _)) = read_message(&buf) {
            return frames;
        }
        let n = s.read(&mut tmp).unwrap();
        assert!(n > 0, "unexpected EOF reading wire message");
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn connect_and_auth(host: &str, port: u16, client_uuid: (i64, i64)) -> (TcpStream, Vec<Frame>) {
    let mut s = TcpStream::connect(format!("{host}:{port}")).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"CP2").unwrap();

    let mut c = vec![0u8; 40];
    write_i32_le(&mut c, 0, OP_CLIENT_AUTHENTICATION);
    write_uuid(&mut c, 16, Some(client_uuid));
    c[33] = 1;
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame("dev"),
        null_frame(),
        null_frame(),
        string_frame("rust-test"),
    ];
    set_correlation_id(&mut frames, 1);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(&mut s);
    assert_eq!(msg_type(&resp), OP_CLIENT_AUTHENTICATION + 1);
    assert_eq!(resp[0].content[13], 0, "expected AUTHENTICATED");
    (s, resp)
}

fn connect_tpc(host: &str, port: u16, client_uuid: (i64, i64), token: &[u8]) -> TcpStream {
    let mut s = TcpStream::connect(format!("{host}:{port}")).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"CP2").unwrap();
    let mut c = vec![0u8; 33];
    write_i32_le(&mut c, 0, OP_CLIENT_TPC_AUTHENTICATION);
    write_uuid(&mut c, 16, Some(client_uuid));
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        Frame {
            flags: 0,
            content: token.to_vec(),
        },
    ];
    set_correlation_id(&mut frames, 2);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(&mut s);
    assert_eq!(
        msg_type(&resp),
        OP_CLIENT_TPC_AUTHENTICATION + 1,
        "expected TPC auth reply, got {:?}",
        msg_type(&resp)
    );
    s
}

fn extract_tpc_ports_and_token(auth_resp: &[Frame]) -> (Vec<i32>, Vec<u8>) {
    // Frame layout: [0]=init, [1..=4]=address, [5]=serverVersion, [6]=tpcPorts, [7]=tpcToken
    let ports_f = &auth_resp[6];
    let mut ports = Vec::new();
    if !ports_f.is_null() {
        for chunk in ports_f.content.chunks_exact(4) {
            ports.push(read_i32_le(chunk, 0));
        }
    }
    let token = if auth_resp[7].is_null() {
        Vec::new()
    } else {
        auth_resp[7].content.clone()
    };
    (ports, token)
}

fn str_data(s: &str) -> Vec<u8> {
    let mut out = vec![0u8; 12 + s.len()];
    out[4..8].copy_from_slice(&(-11i32).to_be_bytes());
    out[8..12].copy_from_slice(&(s.len() as i32).to_be_bytes());
    out[12..].copy_from_slice(s.as_bytes());
    out
}

fn map_put(s: &mut TcpStream, corr: i64, map: &str, key: &[u8], val: &[u8]) {
    let mut c = vec![0u8; 32];
    write_i32_le(&mut c, 0, OP_MAP_PUT);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(map),
        data_frame(key),
        data_frame(val),
    ];
    set_correlation_id(&mut frames, corr);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(s);
    assert_eq!(msg_type(&resp), OP_MAP_PUT + 1, "put failed: {resp:?}");
    assert_eq!(correlation_id(&resp), corr);
}

fn map_get(s: &mut TcpStream, corr: i64, map: &str, key: &[u8]) -> Option<Vec<u8>> {
    let mut c = vec![0u8; 24];
    write_i32_le(&mut c, 0, OP_MAP_GET);
    let mut frames = vec![
        Frame {
            flags: UNFRAGMENTED,
            content: c,
        },
        string_frame(map),
        data_frame(key),
    ];
    set_correlation_id(&mut frames, corr);
    s.write_all(&write_message(&frames)).unwrap();
    s.flush().unwrap();
    let resp = read_wire_msg(s);
    assert_eq!(msg_type(&resp), OP_MAP_GET + 1);
    assert_eq!(correlation_id(&resp), corr);
    if resp[1].is_null() {
        None
    } else {
        Some(resp[1].content.clone())
    }
}

fn key_for_partition_predicate(pred: impl Fn(i32) -> bool) -> Vec<u8> {
    for i in 0..10_000 {
        let k = str_data(&format!("k-{i}"));
        let p = serialization::partition_id(&k, PARTITION_COUNT);
        if pred(p) {
            return k;
        }
    }
    panic!("no key found matching partition predicate");
}

#[test]
fn explicit_advertise_host_and_peers_forms_cluster_and_replicates() {
    let c0 = free_port_on("127.0.0.1");
    let m0 = free_port_on("127.0.0.1");
    let c1 = free_port_on("127.0.0.2");
    let m1 = free_port_on("127.0.0.2");
    let peers = format!("127.0.0.1:{c0}@{m0},127.0.0.2:{c1}@{m1}");

    let mut n0 = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--bind-host",
                "0.0.0.0",
                "--client-port",
                &c0.to_string(),
                "--member-port",
                &m0.to_string(),
                "--peers",
                &peers,
                "--backups",
                "1",
                "--quorum",
                "1",
            ])
            .env("BONSAI_ADVERTISE_HOST", "127.0.0.1")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    let mut n1 = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--bind-host",
                "0.0.0.0",
                "--client-port",
                &c1.to_string(),
                "--member-port",
                &m1.to_string(),
                "--peers",
                &peers,
                "--backups",
                "1",
                "--quorum",
                "1",
            ])
            .env("BONSAI_ADVERTISE_HOST", "127.0.0.2")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));

    wait_cluster_size("127.0.0.1", c0, 2, Duration::from_secs(10));
    wait_cluster_size("127.0.0.2", c1, 2, Duration::from_secs(10));

    let (mut conn0, auth0) = connect_and_auth("127.0.0.1", c0, (10, 1));
    assert_eq!(read_uuid(&auth0[0].content, 14), Some((1, 1)));
    assert_eq!(
        protocol::primitives::decode_string(&auth0[3]).unwrap(),
        "127.0.0.1"
    );

    // Key owned by node 0 (partition % 2 == 0).
    let k0 = key_for_partition_predicate(|p| p % 2 == 0);
    let v0 = str_data("replicated-from-adv-host");
    map_put(&mut conn0, 10, "m-adv", &k0, &v0);
    drop(conn0);

    // Terminate node 0 cleanly -> node 1 owns partition and holds backup replica.
    assert_eq!(n0.terminate(), 0);
    wait_cluster_size("127.0.0.2", c1, 1, Duration::from_secs(3));

    let (mut conn1, _) = connect_and_auth("127.0.0.2", c1, (10, 2));
    assert_eq!(map_get(&mut conn1, 11, "m-adv", &k0), Some(v0));
    assert_eq!(n1.terminate(), 0);
}

#[test]
fn dns_discovery_convergence_dynamic_join_and_generation_rebase() {
    // Part 1: Live processes using `--discover-dns 127.0.0.1` across 127.0.0.1 & 127.0.0.2.
    let cport = free_port_on("127.0.0.1");
    let mport = free_port_on("127.0.0.1");

    let mut seed = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--bind-host",
                "127.0.0.1",
                "--advertise-host",
                "127.0.0.1",
                "--client-port",
                &cport.to_string(),
                "--member-port",
                &mport.to_string(),
                "--discover-dns",
                "127.0.0.1",
                "--discover-wait-ms",
                "200",
                "--discover-interval-ms",
                "100",
                "--members",
                "1",
                "--backups",
                "1",
                "--quorum",
                "1",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    wait_cluster_size("127.0.0.1", cport, 1, Duration::from_secs(5));

    let mut joiner = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--bind-host",
                "127.0.0.2",
                "--advertise-host",
                "127.0.0.2",
                "--client-port",
                &cport.to_string(),
                "--member-port",
                &mport.to_string(),
                "--discover-dns",
                "127.0.0.1",
                "--discover-wait-ms",
                "300",
                "--discover-interval-ms",
                "100",
                "--members",
                "2",
                "--backups",
                "1",
                "--quorum",
                "1",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));

    wait_cluster_size("127.0.0.1", cport, 2, Duration::from_secs(10));
    wait_cluster_size("127.0.0.2", cport, 2, Duration::from_secs(10));

    let (mut c_seed, a_seed) = connect_and_auth("127.0.0.1", cport, (20, 1));
    let (_c_join, a_join) = connect_and_auth("127.0.0.2", cport, (20, 2));
    assert_ne!(
        read_uuid(&a_seed[0].content, 14),
        read_uuid(&a_join[0].content, 14)
    );
    let k = str_data("dns-key");
    let v = str_data("dns-val");
    map_put(&mut c_seed, 12, "m-dns", &k, &v);
    assert_eq!(map_get(&mut c_seed, 13, "m-dns", &k), Some(v));

    assert_eq!(joiner.terminate(), 0);
    assert_eq!(seed.terminate(), 0);

    // Part 2: Mocked DnsResolver proving late discovery + generation rebase from isolated gen=1 -> 2-node cluster.
    struct SeqDns {
        records: Mutex<Vec<Vec<IpAddr>>>,
    }
    impl DnsResolver for SeqDns {
        fn resolve(&self, _target: &str, _default_port: u16) -> std::io::Result<Vec<IpAddr>> {
            let mut g = self.records.lock().unwrap();
            let mut list = if g.len() > 1 {
                g.remove(0)
            } else {
                g.first().cloned().unwrap_or_default()
            };
            list.sort();
            list.dedup();
            Ok(list)
        }
    }

    let ip1 = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
    let ip2 = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
    let cp_mock = free_port_on("127.0.0.1");
    let mp_mock = free_port_on("127.0.0.1");

    let mut cfg0 = ServerConfig::default();
    cfg0.server.bind_host = "127.0.0.1".into();
    cfg0.server.advertise_host = Some("127.0.0.1".into());
    cfg0.server.client_port = Some(cp_mock);
    cfg0.server.member_port = Some(mp_mock);
    cfg0.cluster.discover_dns = Some("bonsai-headless".into());
    cfg0.cluster.discover_wait_ms = 50;
    cfg0.cluster.members = 1;

    let mut cfg1 = cfg0.clone();
    cfg1.server.bind_host = "127.0.0.2".into();
    cfg1.server.advertise_host = Some("127.0.0.2".into());

    let dns0 = Arc::new(SeqDns {
        records: Mutex::new(vec![vec![ip1]]),
    });
    let dns1 = Arc::new(SeqDns {
        records: Mutex::new(vec![vec![ip2], vec![ip2], vec![ip1, ip2]]),
    });

    let (plan0, _) = discovery::bootstrap_dns_cluster(&cfg0, dns0.as_ref());
    let (plan1, ips1) = discovery::bootstrap_dns_cluster(&cfg1, dns1.as_ref());
    assert!(
        !plan1.joining,
        "node 2 starts isolated before node 1 appears"
    );

    let sc0 = Arc::new(SharedCluster::new(Cluster::new(
        plan0.bootstrap_members.clone(),
        1,
        1,
    )));
    let sc1 = Arc::new(SharedCluster::new(Cluster::new(
        plan1.bootstrap_members.clone(),
        1,
        1,
    )));
    let (tx0, rx0) = spsc::mpsc_channel::<MemberJob>(64);
    let (ev0, _erx0) = spsc::channel::<ClusterEvent>(64);
    let h0 = spawn_with_opts(
        MemberSpawnOpts {
            self_index: 0,
            member_ports: vec![i32::from(mp_mock)],
            cluster: sc0.snapshot(),
            self_uuid: plan0.self_uuid,
            hb_interval_ticks: 100,
            hb_timeout_ticks: 30_000,
            merge_latest: true,
            join_as: None,
            member_tls: None,
            cp_enabled: false,
            bind_host: Some("127.0.0.1".into()),
            cp_group_size: None,
            cp_dir: None,
            persistence_dir: None,
            shared_cluster: Some(sc0.clone()),
            inflight_ops: None,
        },
        Arc::new(Store::new()),
        Arc::new(EventBroker::new(plan0.self_uuid)),
        MemberJobRx::Mpsc(rx0),
        ev0,
    );

    let (tx1, rx1) = spsc::mpsc_channel::<MemberJob>(64);
    let (ev1, _erx1) = spsc::channel::<ClusterEvent>(64);
    let h1 = spawn_with_opts(
        MemberSpawnOpts {
            self_index: 0,
            member_ports: vec![i32::from(mp_mock)],
            cluster: sc1.snapshot(),
            self_uuid: plan1.self_uuid,
            hb_interval_ticks: 100,
            hb_timeout_ticks: 30_000,
            merge_latest: true,
            join_as: None,
            member_tls: None,
            cp_enabled: false,
            bind_host: Some("127.0.0.2".into()),
            cp_group_size: None,
            cp_dir: None,
            persistence_dir: None,
            shared_cluster: Some(sc1.clone()),
            inflight_ops: None,
        },
        Arc::new(Store::new()),
        Arc::new(EventBroker::new(plan1.self_uuid)),
        MemberJobRx::Mpsc(rx1),
        ev1,
    );

    let dns_stop = Arc::new(AtomicBool::new(false));
    let tx1_dns = tx1.clone();
    let dns_jh = discovery::spawn_dns_refresh(
        dns1,
        DnsRefreshConfig {
            target: "bonsai-headless".into(),
            advertise_host: "127.0.0.2".into(),
            bind_host: "127.0.0.2".into(),
            client_port: cp_mock,
            member_port: mp_mock,
            self_ips: ips1,
            interval: Duration::from_millis(30),
            stop: dns_stop.clone(),
        },
        move |addrs: Vec<SocketAddr>| {
            let mapped = addrs.into_iter().map(|a| (a, cp_mock, mp_mock)).collect();
            let _ = tx1_dns.push(MemberJob::DiscoveredPeers(mapped));
        },
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    while (sc0.live_count() < 2 || sc1.live_count() < 2) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(sc0.live_count(), 2);
    assert_eq!(sc1.live_count(), 2);

    dns_stop.store(true, Ordering::Release);
    dns_jh.join().unwrap();
    let (d0_tx, d0_rx) = std::sync::mpsc::sync_channel(1);
    let (d1_tx, d1_rx) = std::sync::mpsc::sync_channel(1);
    let _ = tx0.push(MemberJob::GracefulLeave(d0_tx));
    let _ = tx1.push(MemberJob::GracefulLeave(d1_tx));
    let _ = d0_rx.recv_timeout(Duration::from_secs(2));
    let _ = d1_rx.recv_timeout(Duration::from_secs(2));
    h0.join().unwrap();
    h1.join().unwrap();
}

#[test]
fn multinode_multicore_pinned_reactors_tpc_ports_and_cross_core_replication() {
    let c0 = free_port_on("127.0.0.1");
    let m0 = free_port_on("127.0.0.1");
    let tpc0 = free_contiguous_ports(2);
    let c1 = free_port_on("127.0.0.1");
    let m1 = free_port_on("127.0.0.1");
    let tpc1 = free_contiguous_ports(2);
    let peers = format!("127.0.0.1:{c0}@{m0},127.0.0.1:{c1}@{m1}");

    let mut n0 = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--bind-host",
                "127.0.0.1",
                "--client-port",
                &c0.to_string(),
                "--member-port",
                &m0.to_string(),
                "--tpc-base-port",
                &tpc0.to_string(),
                "--peers",
                &peers,
                "--backups",
                "1",
                "--quorum",
                "1",
            ])
            .env("BONSAI_CORES", "2")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    let mut n1 = ChildGuard(Some(
        Command::new(BONSAI_BIN)
            .args([
                "--bind-host",
                "127.0.0.1",
                "--client-port",
                &c1.to_string(),
                "--member-port",
                &m1.to_string(),
                "--tpc-base-port",
                &tpc1.to_string(),
                "--peers",
                &peers,
                "--backups",
                "1",
                "--quorum",
                "1",
            ])
            .env("BONSAI_CORES", "2")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));

    wait_cluster_size("127.0.0.1", c0, 2, Duration::from_secs(10));
    wait_cluster_size("127.0.0.1", c1, 2, Duration::from_secs(10));

    let client_uuid = (77, 88);
    let (_main0, auth0) = connect_and_auth("127.0.0.1", c0, client_uuid);
    let (ports0, tok0) = extract_tpc_ports_and_token(&auth0);
    assert_eq!(ports0, vec![i32::from(tpc0), i32::from(tpc0) + 1]);
    assert_eq!(tok0.len(), 16);

    let mut tpc0_c0 = connect_tpc("127.0.0.1", tpc0, client_uuid, &tok0);
    let mut tpc0_c1 = connect_tpc("127.0.0.1", tpc0 + 1, client_uuid, &tok0);

    // Keys owned by node 0 (p % 2 == 0), sent through core 0 (tpc0) and core 1 (tpc0 + 1).
    let k_core0 = key_for_partition_predicate(|p| p % 4 == 0);
    let k_core1 = key_for_partition_predicate(|p| p % 4 == 2);
    let v_core0 = str_data("val-from-core-0");
    let v_core1 = str_data("val-from-core-1");

    map_put(&mut tpc0_c0, 100, "tpc-map", &k_core0, &v_core0);
    map_put(&mut tpc0_c1, 101, "tpc-map", &k_core1, &v_core1);

    // Cross-core read on node 0 (TPC fast path).
    assert_eq!(
        map_get(&mut tpc0_c1, 102, "tpc-map", &k_core0),
        Some(v_core0.clone())
    );
    assert_eq!(
        map_get(&mut tpc0_c0, 103, "tpc-map", &k_core1),
        Some(v_core1.clone())
    );
    drop(tpc0_c0);
    drop(tpc0_c1);
    drop(_main0);

    // Gracefully stop node 0 and read both keys on node 1's TPC ports!
    assert_eq!(n0.terminate(), 0);
    wait_cluster_size("127.0.0.1", c1, 1, Duration::from_secs(3));

    let (_main1, auth1) = connect_and_auth("127.0.0.1", c1, (77, 89));
    let (ports1, tok1) = extract_tpc_ports_and_token(&auth1);
    assert_eq!(ports1, vec![i32::from(tpc1), i32::from(tpc1) + 1]);
    let mut tpc1_c0 = connect_tpc("127.0.0.1", tpc1, (77, 89), &tok1);
    let mut tpc1_c1 = connect_tpc("127.0.0.1", tpc1 + 1, (77, 89), &tok1);
    assert_eq!(
        map_get(&mut tpc1_c0, 200, "tpc-map", &k_core0),
        Some(v_core0)
    );
    assert_eq!(
        map_get(&mut tpc1_c1, 201, "tpc-map", &k_core1),
        Some(v_core1)
    );

    assert_eq!(n1.terminate(), 0);
}

#[test]
fn legacy_bonsai_members_and_member_index_backwards_compatibility() {
    let cfg0 = match ServerConfig::parse_cli_from(["server"], |k| match k {
        "BONSAI_MEMBERS" => Some("3".into()),
        "BONSAI_MEMBER_INDEX" => Some("1".into()),
        _ => None,
    })
    .unwrap()
    {
        server::config::CliAction::Run(c) => *c,
        _ => unreachable!(),
    };
    assert_eq!(cfg0.cluster_mode(), ClusterMode::LegacyStatic);
    let plan = cfg0.resolve_cluster_plan();
    assert_eq!(plan.self_index, 1);
    assert_eq!(plan.self_uuid, (1, 2));
    assert_eq!(plan.client_port, 5702);
    assert_eq!(plan.member_port, 7702);
    assert_eq!(plan.bootstrap_members.len(), 3);

    // Also run live `server` binary processes with legacy BONSAI_MEMBERS=2 + BONSAI_MEMBER_INDEX=0/1
    // when default ports 5701, 5702, 7701, 7702 are free.
    let mut probes = Vec::new();
    for p in [5701u16, 5702, 7701, 7702] {
        if let Ok(l) = TcpListener::bind(("127.0.0.1", p)) {
            probes.push(l);
        }
    }
    if probes.len() < 4 {
        return;
    }
    drop(probes);

    let mut s0 = ChildGuard(Some(
        Command::new(SERVER_BIN)
            .env("BONSAI_MEMBERS", "2")
            .env("BONSAI_MEMBER_INDEX", "0")
            .env("BONSAI_QUORUM", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    let mut s1 = ChildGuard(Some(
        Command::new(SERVER_BIN)
            .env("BONSAI_MEMBERS", "2")
            .env("BONSAI_MEMBER_INDEX", "1")
            .env("BONSAI_QUORUM", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));

    wait_cluster_size("127.0.0.1", 5701, 2, Duration::from_secs(10));
    wait_cluster_size("127.0.0.1", 5702, 2, Duration::from_secs(10));

    let (mut c0, a0) = connect_and_auth("127.0.0.1", 5701, (30, 1));
    assert_eq!(read_uuid(&a0[0].content, 14), Some((1, 1)));
    let k = str_data("legacy-k");
    let v = str_data("legacy-v");
    map_put(&mut c0, 1, "legacy", &k, &v);
    assert_eq!(map_get(&mut c0, 2, "legacy", &k), Some(v));

    assert_eq!(s0.terminate(), 0);
    assert_eq!(s1.terminate(), 0);
}
