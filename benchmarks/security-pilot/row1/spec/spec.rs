//! The specification program, Rust side: the same server as spec/bench/secpilot/row1/SpecServer.java (A2A 1.0.0,
//! a2aproject/A2A 5f931b8a docs/specification.md :312, :379, :821, :854, :861). One process `server`; each
//! received message is one atomic step: an update POSTs to every configuration present in its step; a deletion
//! removes and confirms in its step (so commit and confirmation are one step); the webhooks are closed once every
//! update is pushed and answered, independently of the owner's Bye. Notes: Effect before each POST, Revoke in the
//! deletion step (notifier 0, the only one).
use crate::monitor::Clock;
use crate::msgs::{wiring, C1, C2, M, TASK};
use traceforge::send_msg;
use traceforge::thread::ThreadId;

pub fn server(main: ThreadId, events: u32, mut clock: Clock) {
    let w = wiring(main);
    let mut configs: Vec<&str> = vec![C1, C2];
    let (mut seen, mut outstanding, mut bye, mut closed) = (0, 0, false, false);
    while !closed || !bye {
        match traceforge::recv_msg_block::<M>() {
            M::Event(ev) => {
                seen += 1;
                for c in configs.clone() {
                    clock.effect(c, ev);
                    send_msg(if c == C1 { w.hook1 } else { w.hook2 }, M::Post { task: TASK.into(), ev });
                    outstanding += 1;
                }
            }
            M::DeleteReq { task, config } => {
                if let Some(i) = configs.iter().position(|c| *c == config) {
                    configs.remove(i);
                    clock.revoke(&config);
                }
                send_msg(w.owner, M::DeleteOk { task, config });
            }
            M::PostResp => outstanding -= 1,
            M::Bye => bye = true,
            m => panic!("spec server: unexpected {m:?}"),
        }
        if !closed && seen == events && outstanding == 0 {
            send_msg(w.hook1, M::Close);
            send_msg(w.hook2, M::Close);
            closed = true;
        }
    }
    clock.fin();
}
