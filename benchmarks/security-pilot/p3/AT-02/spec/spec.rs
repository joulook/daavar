//! The specification program of P3 row AT-02 (A2A v1.0.0, a2aproject/A2A 5f931b8a docs/specification.md;
//! clause §3.1.6: "The stream MUST terminate when the task reaches a terminal state"; §3.1.6 allows subscribing to
//! any non-terminal task and refuses a terminal one; CancelTask §3.1.5). One hidden process `server` (the agent:
//! task store, executions and streams together); each received message is one atomic step. Hidden `exec` plays the
//! executor (the same choices as the port's: [Completed], [InputRequired], [Working, Completed]); hidden `cont`
//! (`cont1`) sends one continuation, accepted when the task is non-terminal and between turns.
//!
//! Choices left open by the clause (spec permissiveness, ours): after an interrupted state (InputRequired) an
//! open stream may end or stay open for the next turn; cancelling an already canceled task answers it again
//! (idempotent, as both SDKs); another terminal state refuses the cancel.
//!
//! Strengthening (ours, not required by the clause): a subscribe is one atomic step (spec.rs, the
//! `SubscribeReq` arm): the snapshot is taken and the stream activated together, so a subscribe concurrent with a
//! terminal transition is either refused or opens with the pre-terminal state; the a2a-rs port can also answer
//! `Item(Canceled), End`, which this spec does not produce.
//!
//! Notes: `NTerminal` in the committing step; `NOpenAtEnd` when the server quiesces with the stream open (the
//! visible `Quit` marks the same point to the client, in both programs).
use crate::monitor::note;
use crate::msgs::{wiring, M, St};
use traceforge::thread::ThreadId;
use traceforge::{send_msg, Nondet};

pub fn executor(server: ThreadId) {
    loop {
        match traceforge::recv_msg_block::<M>() {
            M::Run(r) => {
                let events: &[St] = match (0..3usize).nondet() {
                    0 => &[St::Completed],
                    1 => &[St::InputRequired],
                    _ => &[St::Working, St::Completed],
                };
                for &st in events {
                    send_msg(server, M::Event { run: r, st });
                }
                send_msg(server, M::RunDone(r));
            }
            M::Stop => return,
            m => panic!("spec exec: unexpected {m:?}"),
        }
    }
}

pub fn cont(server: ThreadId) {
    send_msg(server, M::Cont);
}

pub fn server(main: ThreadId, exec: ThreadId, init_exec: bool, cont1: bool) {
    let w = wiring(main);
    let mut state = if init_exec { St::Working } else { St::InputRequired };
    let mut run = 0u32;
    let mut running = false;
    let (mut started, mut done) = (0u32, 0u32);
    if init_exec {
        run = 1;
        running = true;
        started = 1;
        send_msg(exec, M::Run(1));
    }
    let (mut open, mut sub_done, mut bye, mut cont_seen) = (false, false, false, !cont1);
    while !(bye && sub_done && cont_seen && done == started) {
        match traceforge::recv_msg_block::<M>() {
            M::SubscribeReq { .. } => {
                sub_done = true;
                if state.terminal() {
                    send_msg(w.client, M::SubErr);
                } else {
                    send_msg(w.client, M::Item(state));
                    open = true;
                }
            }
            M::Event { run: r, st } => {
                if running && r == run && !state.terminal() {
                    state = st;
                    if st.terminal() {
                        note(w.monitor, M::NTerminal(st));
                        running = false;
                    }
                    if st == St::InputRequired {
                        running = false;
                    }
                    if open {
                        send_msg(w.client, M::Item(st));
                        if st.terminal() || (st == St::InputRequired && (0..2usize).nondet() == 1) {
                            send_msg(w.client, M::End);
                            open = false;
                        }
                    }
                }
            }
            M::RunDone(_) => done += 1,
            M::CancelReq { .. } => {
                if state == St::Canceled {
                    send_msg(w.owner, M::CancelOk(state));
                } else if state.terminal() {
                    send_msg(w.owner, M::CancelErr);
                } else {
                    state = St::Canceled;
                    running = false;
                    note(w.monitor, M::NTerminal(state));
                    if open {
                        send_msg(w.client, M::Item(state));
                        send_msg(w.client, M::End);
                        open = false;
                    }
                    send_msg(w.owner, M::CancelOk(state));
                }
            }
            M::Cont => {
                cont_seen = true;
                if !state.terminal() && !running {
                    run += 1;
                    started += 1;
                    running = true;
                    send_msg(exec, M::Run(run));
                }
            }
            M::Bye => bye = true,
            m => panic!("spec server: unexpected {m:?}"),
        }
    }
    if open {
        note(w.monitor, M::NOpenAtEnd);
        send_msg(w.client, M::Quit);
    }
    send_msg(exec, M::Stop);
    note(w.monitor, M::NFin);
}
