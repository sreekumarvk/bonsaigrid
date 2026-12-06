//! Drives `server::reactor::run` over a real loopback socket (no Hazelcast
//! client): sends the CP2 preamble + an auth-typed request, and asserts the
//! dispatched reply comes back framed with the echoed correlation id.

use protocol::fixed::write_i32_le;
use protocol::frame::{read_message, write_message, Frame, UNFRAGMENTED};
use protocol::message::{correlation_id, msg_type, set_correlation_id};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

#[test]
fn cp2_preamble_then_echo_correlation() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    std::thread::spawn(move || {
        let _ = server::reactor::run(
            vec![listener],
            |msg, _conn_id, _peer_cert, out| {
                let (req, _) = read_message(msg).unwrap();
                let mut c = vec![0u8; 13];
                write_i32_le(&mut c, 0, 257); // pretend auth response
                let mut reply = vec![Frame {
                    flags: UNFRAGMENTED,
                    content: c,
                }];
                set_correlation_id(&mut reply, correlation_id(&req));
                out.extend_from_slice(&write_message(&reply));
            },
            |_path| (404, "text/plain", "Not Found".to_string()),
            |_cmd, _out| false,
            |_cmd, _out| false,
            |_conn_id, _out| {},
            |_conn_id| {},
            || {},
            None,
        );
    });

    let mut client = TcpStream::connect(addr).unwrap();
    client
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    client.write_all(b"CP2").unwrap();

    let mut c = vec![0u8; 36];
    write_i32_le(&mut c, 0, 256); // auth request type
    let mut req = vec![Frame {
        flags: UNFRAGMENTED,
        content: c,
    }];
    set_correlation_id(&mut req, 7);
    client.write_all(&write_message(&req)).unwrap();
    client.flush().unwrap();

    let mut buf = vec![0u8; 1024];
    let n = client.read(&mut buf).unwrap();
    let (frames, _) = read_message(&buf[..n]).unwrap();
    assert_eq!(msg_type(&frames), 257);
    assert_eq!(correlation_id(&frames), 7);
}
