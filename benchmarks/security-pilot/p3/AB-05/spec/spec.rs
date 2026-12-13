//! The specification program, Rust side: the same server as spec/bench/secp3/ab05/SpecServer.java (A2A v1.0.0,
//! a2aproject/A2A v1.0.0 = 17369575: docs/specification.md :300-301, :313, :685, :693-694; specification/a2a.proto
//! :315-316). Adapted from P3 AT-09's spec/spec.rs (chunks, parts, no final event, no notes). One process `server`;
//! each received message is one atomic step: a chunk is applied to the task's a1 and sent to every active stream; a
//! subscribe reads the task, activates the stream and sends the Task. Strengthening (ours): snapshot and activation
//! in one step.
use crate::msgs::{client_apply, wiring, M};
use traceforge::send_msg;
use traceforge::thread::ThreadId;

pub fn server(main: ThreadId, events: u32) {
    let w = wiring(main);
    let mut parts = 0u64;
    let mut active: Vec<u32> = Vec::new();
    let (mut seen, mut bye) = (0, false);
    while seen < events || !bye {
        match traceforge::recv_msg_block::<M>() {
            M::Event { ev, append } => {
                seen += 1;
                parts = client_apply(parts, ev, append); // a2a.proto:315-316; no append lacks a1 here
                for &r in &active {
                    send_msg(w.observer, M::Item { req: r, ev, append });
                }
            }
            M::Subscribe { req, task } => {
                active.push(req);
                crate::msgs::reply(w.observer, M::TaskItem { req, task, parts, fin: false });
            }
            M::Bye => bye = true,
            m => panic!("spec server: unexpected {m:?}"),
        }
    }
    for &r in &active {
        send_msg(w.observer, M::End { req: r });
    }
}
