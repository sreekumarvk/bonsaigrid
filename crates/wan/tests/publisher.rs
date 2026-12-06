use store::WalSink;
use wan::{WanOp, WanPublisher};

#[test]
fn publisher_captures_puts_removes_aux_and_clears() {
    let (p, mut rx) = WanPublisher::channel(4);
    p.map_put(5, 100, "m", b"k", b"v");
    p.map_remove(6, "m", b"k");
    p.aux_state(7, 3, "q", b"state");
    p.map_clear(8, "m");
    // Ring cap is 4; 5th push drops and increments dropped_records.
    p.map_put(9, 0, "m", b"drop", b"v");
    assert_eq!(p.dropped_records(), 1);

    let a = rx.pop().unwrap();
    assert_eq!(a.op, WanOp::Put);
    assert_eq!(a.key, b"k");
    assert_eq!(a.stamp, 5);
    assert_eq!(a.ttl_ms, 100);

    let b = rx.pop().unwrap();
    assert_eq!(b.op, WanOp::Remove);
    assert_eq!(b.stamp, 6);

    let c = rx.pop().unwrap();
    assert_eq!(c.op, WanOp::Aux(3));
    assert_eq!(c.stamp, 7);
    assert_eq!(c.map, "q");
    assert_eq!(c.value, b"state");

    let d = rx.pop().unwrap();
    assert_eq!(d.op, WanOp::MapClear);
    assert_eq!(d.stamp, 8);
    assert_eq!(d.map, "m");

    assert!(rx.pop().is_none());
}
