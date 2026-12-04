//! The client, which is also the adversary process (visible), and the environment processes identical in every
//! program: the executor, the stream reader and the webhook. Shape COPIED from pilot row 2
//! benchmarks/security-pilot/row2/adversary/client.rs (Daavar main 792b8b6): the nondet menu loop, `Release` as the
//! delay capability; changed: the revoke is A2A CancelTask, the stream and the webhook are their own visible roles.
//!
//! Principal: the task's own client (it opened the task's stream and registered the push configuration).
//! Knowledge, seeded: task id t1 (the only value an action picks). Capabilities (catalogue AT-10: revoke = client
//! cancel; delay/reorder), K steps; each step chooses with `nondet` among stop and the enabled actions:
//! * `revoke`: `CancelReq` (CancelTask(t1)); enabled while not yet sent; waits for the reply (always-wait);
//! * `delay`: `Release`: the executor emits its next events only once released, so the adversary places them before
//!   or after its cancel; enabled while not released.
//! After the loop: `Release` if not yet done (the environment lets the executor finish), then `Bye` to the front.
use crate::msgs::*;
use traceforge::thread::ThreadId;
use traceforge::{send_msg, send_msg_as, Nondet, Visibility};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Act {
    Stop,
    Revoke,
    Delay,
}

/// `front`: the process that takes CancelTask (spec: `server`; ports: the cancel handler); `exec`: the executor.
pub fn client(front: ThreadId, exec: ThreadId, k: u32) {
    let (mut revoked, mut released) = (false, false);
    for _ in 0..k {
        let mut menu = vec![Act::Stop];
        if !revoked {
            menu.push(Act::Revoke);
        }
        if !released {
            menu.push(Act::Delay);
        }
        match menu[(0..menu.len()).nondet()] {
            Act::Stop => break,
            Act::Revoke => {
                send_msg(front, M::CancelReq);
                match traceforge::recv_msg_block::<M>() {
                    M::CancelOk(_) | M::CancelErr => {}
                    m => panic!("client: unexpected {m:?}"),
                }
                revoked = true;
            }
            Act::Delay => {
                send_msg(exec, M::Release);
                released = true;
            }
        }
    }
    if !released {
        send_msg(exec, M::Release);
    }
    send_msg(front, M::Bye);
}

/// The executor (environment, hidden): the task is WORKING and its execution is running; it waits for `Release`,
/// then emits an artifact update and the COMPLETED status, then returns (`AgentDone`). It ignores cancellation in
/// its execute path (neither SDK interrupts it: a2a-rs drops the stream only when drive_execution breaks, h:625-627;
/// a2a-java's `cf.cancel(true)` (DRH:781-782) is on the dependent future of `runAsync(...).whenComplete(...)`,
/// DRH:1512-1526, and does not interrupt the agent thread). For a2a-rs the race needs only an event emitted before
/// the cancel; for a2a-java's post-terminal artifact it needs an executor that keeps running after its cancel callback. Its `cancel` callback is modelled inside each server (one CANCELED status).
pub fn executor(sink: ThreadId) {
    match traceforge::recv_msg_block::<M>() {
        M::Release => {}
        m => panic!("executor: unexpected {m:?}"),
    }
    send_msg(sink, M::Emit(Ev::Artifact));
    send_msg(sink, M::Emit(Ev::Status(St::Completed)));
    send_msg_as(sink, Visibility::Invisible, M::AgentDone);
}

/// The client's open task stream (visible): reads items until a terminal status or an error item (both SDKs end
/// the stream there: a2a-rs h:553-566, a2a-java EventConsumer on a final event or an error).
pub fn reader() {
    loop {
        match traceforge::recv_msg_block::<M>() {
            M::Item(ev) if ev.terminal() => return,
            M::Item(_) => {}
            M::ItemErr => return,
            m => panic!("reader: unexpected {m:?}"),
        }
    }
}

/// The network to the client's webhook (hidden relay). A pushing process sends `Req(self, Push(ev))` and waits for
/// `PushOk` (the POST's 200: both SDKs await it, a2a-rs send_push h:373-392, a2a-java's chain runs a job after the
/// previous one returned, MEBP:499-503); the relay forwards `Push(ev)` to `hook`, waits for the hook's `PushOk`, and
/// then answers the pusher, so a push is received before its sender goes on. It serves the pushes in the order it
/// receives them (per-sender fifo kept, any interleaving across senders). A pusher that does not wait (the spec
/// server, one atomic step) sends the same request and drops the answer. Each pushing process sends one `HookEnd`
/// after its last push on the same link; after `pushers` of them the relay sends one `HookEnd` to `hook`, after
/// every forwarded push (one link, fifo). So the webhook's word ends the same way in every program.
pub fn wire(hook: ThreadId, pushers: u32) {
    let mut ends = 0;
    while ends < pushers {
        match recv_req() {
            (Some(from), M::Push(ev)) => {
                send_msg(hook, M::Push(ev));
                let ok: M = traceforge::recv_tagged_msg_block(move |t, _| t == hook);
                assert_eq!(ok, M::PushOk);
                send_msg(from, M::PushOk);
            }
            (None, M::HookEnd) => ends += 1,
            m => panic!("wire: unexpected {m:?}"),
        }
    }
    send_msg(hook, M::HookEnd);
}

/// The client's push webhook (visible): answers each POST with its 200 (`PushOk`, to the relay) until the relay's
/// `HookEnd`.
pub fn hook(wire: ThreadId) {
    loop {
        match traceforge::recv_msg_block::<M>() {
            M::Push(_) => send_msg(wire, M::PushOk),
            M::HookEnd => return,
            m => panic!("hook: unexpected {m:?}"),
        }
    }
}

/// A push and its awaited 200 (see `wire`).
pub fn post(wire: ThreadId, inbox: &mut Inbox, ev: Ev) {
    call(wire, inbox, M::Push(ev), |m| *m == M::PushOk);
}
