//! The port of the a2a-rs subscribe path against concurrent event processing (a2aproject/a2a-rs 7b6de5d; `h` =
//! a2a-server/src/handler.rs, `ims` = a2a-server/src/task_store/inmemory.rs), the Rust twin of
//! port-java/bench/secp3/at09/PortJava.java. Processes (concurrency abstracted, semantics kept):
//! - `drive`: the spawned `drive_execution` (h:611-681). For each executor event (h:626): `apply_event_to_task`
//!   (h:641-642 -> h:430-475, `save_task` h:394 -> the store's update under its write lock, ims:92-116, replacing the
//!   task at ims:110): `Save`; push notifications (h:646-656; no push configuration in the scenario, so nothing is sent: not modelled); `active.publish`
//!   (h:657): `Publish`, awaited; a terminal event ends the loop (h:658-660). After the executor's stream ends:
//!   `execution_manager.finish` (h:680 -> h:194-201, the registry's write lock, removes the execution): `Finish`.
//!   The initial read of the snapshot (h:617-620) and `snapshot_is_terminal` (h:627) read only; the latter is false
//!   for every event the drive takes here (only the last event can be terminal, and the loop ends after it).
//! - `tstore`: the TaskStore (`InMemoryTaskStore`, a `RwLock`: each `get` (ims:139-140) and save one atomic step).
//! - `active`: the `ActiveExecution` (h:46-117: the broadcast sender and the `state` RwLock) together with the
//!   registry entry of t1 (h:121-201). `publish` (h:73-107) runs under the state's write lock: one atomic step (the
//!   terminal-snapshot check h:81-87, snapshot and sequence h:89-93, the receiver-count return h:97-99, the
//!   broadcast send h:106). `resubscribe` (h:67-71) is two steps: `sender.subscribe()` (h:68, outside the state
//!   lock: `SubRecv`) then the state read (h:69-70: `ReadState`). `ExecutionManager::subscribe` (h:161-180) holds
//!   the registry's read lock around both (h:163-175), so `finish`'s write lock (h:195) waits: `Finish` is deferred
//!   between the first of the two and `SubEnd`. A receiver gets every event broadcast after its subscribe;
//!   `subscription_stream` (h:527-583) yields the snapshot first (h:543-548; a terminal snapshot ends the stream),
//!   then the received events whose sequence exceeds the snapshot's (h:552-553), ending after a terminal event
//!   (h:555-556) or when the sender is gone (h:578: `finish` removes the registry's Arc, h:194-202, and the drive's
//!   own Arc is dropped when `drive_execution` returns, h:680-681, which drops the broadcast sender). Modelled: `active` buffers a
//!   receiver's events until its state read, then forwards those with a larger sequence, in order, as `Item`s to
//!   the observer; at `Finish`, `End` to every stream not yet ended.
//! - `handler`: `subscribe_to_task` (h:1439-1475): `authorize` (h:1444) and `require_streaming` (h:1445) pass; the
//!   registry subscribe (h:1448); attached (h:1449-1451): the stream of the snapshot read. Not registered (after
//!   `finish`): `load_task` (h:1457, h:982-987: `Get`); attached again (h:1460-1462) never holds (no later execution);
//!   terminal: UnsupportedOperation (h:1464-1469: `SubErr`); otherwise the stored task then the waiter's stream
//!   (h:1474-1475), which waits for an execution that never starts here: `End` at quiescence (harness).
//! Event payloads (restriction): every non-final event is a TaskArtifactUpdateEvent with its own new artifact id and
//! append = false, so applying it appends that artifact (h:456-459, :471-472) and later events never replace it; the
//! final event (option `final`) is a status update to a terminal state, which replaces only the status (h:437-446).
//! The task's effects are therefore cumulative and distinguishable: the event mask (and the terminal flag) of the
//! model's snapshots is exactly what the SDK's Task shows.
//! Scenario restrictions: t1's execution is registered when the run starts (its snapshot has no event yet); no
//! push configuration; no authorizer; streaming declared; the broadcast capacity (32, h:20) exceeds the events, so
//! no receiver lags (h:569-576); no cancel; persistence succeeds.
//! Variant `portswap` (a mutant, not an SDK form; the non-vacuity probe): the state read before `sender.subscribe()`.
//! Notes: Commit in tstore's save, Snap in the handler's step that sends the TaskItem, Deliver at each forwarded
//! Item (notifiers 0 tstore, 1 handler, 2 active).
use crate::monitor::Notifier;
use crate::msgs::{bit, hsend, recv_from, wiring, M, T_END};
use std::collections::BTreeMap;
use traceforge::send_msg;
use traceforge::thread::ThreadId;

pub fn tstore(main: ThreadId, nt: Notifier) {
    let w = wiring(main);
    let (mut events, mut fin) = (0u32, false);
    let (mut drive_done, mut handler_done) = (false, false);
    while !drive_done || !handler_done {
        match traceforge::recv_msg_block::<M>() {
            M::Get => hsend(w.front, M::Stored { events, fin }), // ims:139-140
            M::Save { ev, fin: f } => {
                // save_task h:394 -> ims:92-116 (write lock; replacement :110)
                events |= bit(ev);
                fin |= f;
                nt.commit(ev);
                hsend(w.sink, M::Saved);
            }
            M::DriveDone => drive_done = true,
            M::HandlerDone => handler_done = true,
            m => panic!("tstore: unexpected {m:?}"),
        }
    }
    nt.fin();
}

pub fn drive(main: ThreadId, events: u32) {
    let w = wiring(main);
    let (st, ac) = (w.tstore.unwrap(), w.active.unwrap());
    for _ in 0..events {
        let (ev, fin) = match traceforge::recv_tagged_msg_block::<_, M>(|_, tag| tag.is_none()) {
            M::Event { ev, fin } => (ev, fin), // h:626
            m => panic!("drive: unexpected {m:?}"),
        };
        hsend(st, M::Save { ev, fin }); // h:641-642
        assert!(recv_from(st) == M::Saved);
        hsend(ac, M::Publish { ev, fin }); // h:657
        assert!(recv_from(ac) == M::Published);
        if fin {
            break; // h:658-660
        }
    }
    traceforge::send_tagged_msg(ac, T_END, M::Finish); // h:680
    traceforge::send_tagged_msg(ac, T_END, M::DriveDone);
    hsend(st, M::DriveDone);
}

struct Rcv {
    min: Option<u32>,
    buf: Vec<(u32, u32, bool)>,
    closed: bool,
}

pub fn active(main: ThreadId, nt: Notifier) {
    let w = wiring(main);
    let (hd, dr) = (w.front, w.sink);
    let obs = w.observer;
    let (mut present, mut events, mut fin, mut seq) = (true, 0u32, false, 0u32);
    let mut rcvs: BTreeMap<u32, Rcv> = BTreeMap::new();
    let mut pending: BTreeMap<u32, (u32, bool)> = BTreeMap::new(); // portswap: state read before subscribe
    let mut in_sub = false;
    let (mut drive_done, mut handler_done) = (false, false);
    let deliver = |r: u32, rc: &mut Rcv, s: u32, ev: u32, f: bool| {
        if rc.closed || s <= rc.min.unwrap() {
            return; // h:552
        }
        rc.min = Some(s); // h:554
        nt.deliver(r, ev);
        send_msg(obs, M::Item { req: r, ev, fin: f });
        if f {
            rc.closed = true; // h:555-556
        }
    };
    while !drive_done || !handler_done {
        let block = in_sub;
        match traceforge::recv_tagged_msg_block::<_, M>(move |_, tag| !(block && tag == Some(T_END))) {
            M::Publish { ev, fin: f } => {
                if !fin {
                    // h:81-87 passed
                    events |= bit(ev);
                    fin |= f;
                    seq += 1; // h:89-93
                    for (&r, rc) in rcvs.iter_mut() {
                        // h:97-106: the receivers present now get the event
                        if rc.min.is_none() {
                            rc.buf.push((seq, ev, f));
                        } else {
                            deliver(r, rc, seq, ev, f);
                        }
                    }
                }
                hsend(dr, M::Published);
            }
            M::SubRecv { req } => {
                // h:68
                if present {
                    in_sub = true;
                    let mut rc = Rcv { min: None, buf: Vec::new(), closed: false };
                    if let Some((s, f)) = pending.remove(&req) {
                        rc.min = Some(s);
                        rc.closed = f;
                    }
                    rcvs.insert(req, rc);
                }
                hsend(hd, M::SubOk { present });
            }
            M::ReadState { req } => {
                // h:69-70
                hsend(hd, M::State { present, events, fin, seq });
                if present {
                    in_sub = true;
                    match rcvs.get_mut(&req) {
                        Some(rc) => {
                            rc.min = Some(seq);
                            rc.closed = fin; // h:544-548: a terminal snapshot ends the stream
                            for (s, ev, f) in std::mem::take(&mut rc.buf) {
                                deliver(req, rc, s, ev, f);
                            }
                        }
                        None => {
                            pending.insert(req, (seq, fin));
                        }
                    }
                }
            }
            M::SubEnd => in_sub = false, // h:175
            M::Finish => {
                // h:194-202 and h:680-681: the sender is dropped, open streams end (h:578)
                present = false;
                for (&r, rc) in rcvs.iter_mut() {
                    if !rc.closed {
                        rc.closed = true;
                        send_msg(obs, M::End { req: r });
                    }
                }
            }
            M::DriveDone => drive_done = true,
            M::HandlerDone => handler_done = true,
            m => panic!("active: unexpected {m:?}"),
        }
    }
    nt.fin();
}

pub fn handler(main: ThreadId, swap: bool, nt: Notifier) {
    let w = wiring(main);
    let (st, ac, obs) = (w.tstore.unwrap(), w.active.unwrap(), w.observer);
    let mut waiting: Vec<u32> = Vec::new();
    loop {
        match recv_from(obs) {
            M::Subscribe { req, task } => {
                // h:1444-1445 pass; h:1448 -> h:161-180
                let ops = if swap {
                    [M::ReadState { req }, M::SubRecv { req }]
                } else {
                    [M::SubRecv { req }, M::ReadState { req }]
                };
                let mut snap: Option<(u32, bool)> = None;
                let mut present = true;
                for op in ops {
                    hsend(ac, op);
                    match recv_from(ac) {
                        M::SubOk { present: p } => present = p,
                        M::State { present: p, events, fin, .. } => {
                            present = p;
                            snap = Some((events, fin));
                        }
                        m => panic!("handler: unexpected {m:?}"),
                    }
                    if !present {
                        break;
                    }
                }
                hsend(ac, M::SubEnd); // h:175
                if present {
                    let (events, fin) = snap.unwrap(); // h:1449-1451, h:543-548
                    nt.snap(req, events);
                    crate::msgs::reply(obs, M::TaskItem { req, task, events, fin });
                } else {
                    hsend(st, M::Get); // h:1457
                    let (events, fin) = match recv_from(st) {
                        M::Stored { events, fin } => (events, fin),
                        m => panic!("handler: unexpected {m:?}"),
                    };
                    if fin {
                        nt.refused(req); // h:1464-1469
                        crate::msgs::reply(obs, M::SubErr { req });
                    } else {
                        nt.snap(req, events); // h:1474-1475
                        crate::msgs::reply(obs, M::TaskItem { req, task, events, fin: false });
                        waiting.push(req);
                    }
                }
            }
            M::Bye => {
                for r in waiting {
                    send_msg(obs, M::End { req: r }); // harness: still open at quiescence
                }
                hsend(st, M::HandlerDone);
                hsend(ac, M::HandlerDone);
                nt.fin();
                return;
            }
            m => panic!("handler: unexpected {m:?}"),
        }
    }
}
