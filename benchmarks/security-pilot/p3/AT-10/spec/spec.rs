//! The specification program of P3 row AT-10, A2A cancel form: one server, one task t1, WORKING, with an open task
//! stream and one push configuration of the client, from A2A v1.0.0 (a2aproject/A2A tag v1.0.0,
//! docs/specification.md) and OUR STRENGTHENED CONTRACT (no literal MUST of v1.0.0 states it; see below).
//!
//! Text it follows (quoted, at most 15 words each):
//! * 3.1.5 Cancel Task: "The operation attempts to cancel the specified task and returns its updated state."
//! * 3.1.5 Errors: TaskNotCancelableError: "already completed, failed, or canceled".
//! * 3.1.6: "The stream MUST terminate when the task reaches a terminal state".
//! * 3.1.7 (push): "When task updates occur, the agent will send HTTP POST requests".
//! * Idempotency: "Cancel Task operations are idempotent".
//! This program is an idealized scenario contract, not an exact oracle for the monitor's property alone: it also
//! makes the cancel, its notifications and its acknowledgement one step and has no error items. A failed join is
//! attributed to a late write only where a monitor witness of the same cell shows one.
//! Our strengthening (catalogue AT-10, the cancellation mapping of MCP's "MUST NOT send any further messages for
//! it", stdio.mdx, carried to A2A): once a cancel is acknowledged, no further event of the task is written to the
//! client, on its stream or its webhook (property P of monitor/monitor.rs; the program also satisfies P'). A2A v1.0.0 states no such clause for CancelTask (its 3.1.10 states the
//! analogue only for a deleted push configuration: "No further notifications will be sent to the configured webhook
//! after deletion"). So a violation of this program is a mapped-property (robustness) result, as pilot row 2.
//!
//! The server handles each received message in one atomic step:
//! * `Emit(Artifact)`: while t1 is not terminal: push it and write it to the stream; otherwise drop it.
//! * `Emit(Status(Completed))`: while t1 is not terminal: t1 := COMPLETED, push, write it to the stream (the stream
//!   ends); otherwise drop it.
//! * `CancelReq`: t1 CANCELED: `CancelOk(Canceled)` (idempotent); t1 otherwise terminal: `CancelErr`; else: the
//!   executor's cancel callback reports CANCELED (here part of the step), t1 :=
//!   CANCELED, push CANCELED, write it to the stream (the stream ends), note the revoke, `CancelOk(Canceled)`.
//!   The cancel, its notifications and its acknowledgement are one step: nothing of t1 is written after it.
//! * `AgentDone` and `Bye`: the scenario's end; after both, `HookEnd` to the webhook's relay and the server ends.
//! Monitor runs: `NWrite` before each push, `NItem` before each stream item; `NRevoke` before `CancelOk` of the step that cancels.
use crate::monitor::note;
use crate::msgs::*;
use traceforge::thread::ThreadId;
use traceforge::send_msg;

pub fn server(client: ThreadId, reader: ThreadId, wire: ThreadId, mon: Option<ThreadId>) {
    let mut st = St::Working;
    let mut stream_open = true;
    let (mut agent_done, mut bye) = (false, false);
    let write = |ev: Ev, stream_open: &mut bool| {
        note(mon, M::NWrite(ev));
        send_msg(wire, M::Req(traceforge::thread::current().id(), Box::new(M::Push(ev)))); // the 200 is dropped
        if *stream_open {
            note(mon, M::NItem(ev));
            send_msg(reader, M::Item(ev));
            if ev.terminal() {
                *stream_open = false;
            }
        }
    };
    while !(agent_done && bye) {
        match traceforge::recv_msg_block::<M>() {
            M::Emit(ev) => {
                if !st.terminal() {
                    if let Ev::Status(s) = ev {
                        st = s;
                    }
                    write(ev, &mut stream_open);
                }
            }
            M::CancelReq => {
                if st == St::Canceled {
                    send_msg(client, M::CancelOk(st));
                } else if st.terminal() {
                    send_msg(client, M::CancelErr);
                } else {
                    st = St::Canceled;
                    write(Ev::Status(St::Canceled), &mut stream_open);
                    note(mon, M::NRevoke);
                    send_msg(client, M::CancelOk(st));
                }
            }
            M::PushOk => {}
            M::AgentDone => agent_done = true,
            M::Bye => bye = true,
            m => panic!("spec server: unexpected {m:?}"),
        }
    }
    send_msg(wire, M::HookEnd);
    note(mon, M::NFin);
}
