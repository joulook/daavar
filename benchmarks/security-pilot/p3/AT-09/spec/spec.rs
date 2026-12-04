//! The specification program, Rust side: the same server as spec/bench/secp3/at09/SpecServer.java (A2A 1.0.0,
//! a2aproject/A2A 5f931b8a docs/specification.md :274-276, :282, :286, :288, :660, :668-669). One process `server`;
//! each received message is one atomic step: an event is applied and sent to every active stream; a subscribe reads
//! the task, activates the stream and sends the Task (refused on a terminal task); a final event ends the streams.
//! Strengthening (ours): snapshot and activation in one step. Notes from notifier 0, the only one.
use crate::monitor::Notifier;
use crate::msgs::{bit, wiring, M};
use traceforge::send_msg;
use traceforge::thread::ThreadId;

pub fn server(main: ThreadId, events: u32, nt: Notifier) {
    let w = wiring(main);
    let (mut committed, mut fin) = (0u32, false);
    let mut active: Vec<u32> = Vec::new();
    let (mut seen, mut bye) = (0, false);
    while seen < events || !bye {
        match traceforge::recv_msg_block::<M>() {
            M::Event { ev, fin: f } => {
                seen += 1;
                committed |= bit(ev);
                fin |= f;
                nt.commit(ev);
                for &r in &active {
                    nt.deliver(r, ev);
                    send_msg(w.observer, M::Item { req: r, ev, fin: f });
                }
                if f {
                    active.clear();
                }
            }
            M::Subscribe { req, task } => {
                if fin {
                    nt.refused(req);
                    crate::msgs::reply(w.observer, M::SubErr { req });
                } else {
                    active.push(req);
                    nt.snap(req, committed);
                    crate::msgs::reply(w.observer, M::TaskItem { req, task, events: committed, fin: false });
                }
            }
            M::Bye => bye = true,
            m => panic!("spec server: unexpected {m:?}"),
        }
    }
    for &r in &active {
        send_msg(w.observer, M::End { req: r });
    }
    nt.fin();
}
