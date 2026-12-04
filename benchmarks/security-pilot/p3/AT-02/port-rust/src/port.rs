//! The port of the a2a-rs subscribe path and the paths that make a task terminal (a2aproject/a2a-rs 7b6de5d;
//! `h` = a2a-server/src/handler.rs, `ts` = a2a-server/src/task_store/inmemory.rs).
//!
//! Tasks to processes (concurrency abstracted, semantics kept):
//! - `store`: `InMemoryTaskStore` (ts:45-142), one `RwLock` taken once per call, so each call is one atomic step:
//!   `get` (ts:139-142), `update` (ts:92-117: refuses a terminal task's change to another state, ts:102-107),
//!   `begin_cancel` (ts:119-137: refuses a terminal task, else CANCELED). Only state is modelled.
//! - `mgr`: `ExecutionManager` (h:119-203) with its `ActiveExecution`s (h:45-117) and their broadcast channels. Every
//!   method is one critical section of one lock (`executions` RwLock, `waiting` Mutex, an execution's `state`
//!   RwLock) or a oneshot operation, and is one atomic step here; serialising them in one process gives their
//!   linearizations. `subscribe` (h:161-181) holds `executions` across `resubscribe` (h:67-71), which subscribes
//!   the receiver and then reads `state`; a `publish` between the two is received and skipped by its sequence
//!   number (h:552), the same stream as a `publish` before the step, so `resubscribe` is one step.
//!   Reference counts of `Arc<ActiveExecution>` are kept: the registry's (start h:142, finish h:194-202), the
//!   drive's (h:1142, h:1145-1146, dropped when `drive_execution` returns, h:681), `start_execution`'s local
//!   (dropped at its return, h:1149-1150), the cancel handler's (h:1336-1337: the local and the guard's clone, coalesced into one
//!   reference here; both are dropped at its return, before ReleaseOnDrop, with no operation between). The broadcast sender lives in the
//!   execution, so the subscription's receiver sees `Closed` (h:578) when the count reaches 0.
//!   Broadcast items reach the subscription's receiver in order (fifo link); `Lagged` (h:569-577) cannot occur
//!   (at most three events; `EXECUTION_BUFFER_CAPACITY` = 32, h:20).
//! - `drive` (one per execution, spawned): `drive_execution` (h:611-681) with the executor's `execute` stream as a
//!   nondeterministic choice: [Completed], [InputRequired] or [Working, Completed].
//! - `canceler`: the request future of `cancel_task` (h:1286-1437) with the executor's `cancel` stream as a
//!   nondeterministic choice: one CANCELED status update, or nothing.
//! - `subh`: the request future of `subscribe_to_task` (h:1439-1477) followed by the SSE writer of the returned
//!   stream (`subscription_stream` h:526-583; the between-turns stream `once(Task).chain(waiter.into_stream())`,
//!   h:1474-1476, `Waiter::into_stream` h:290-297): every stream item is sent to the client as it is produced; the
//!   stream's end is `End`.
//! - `hsend` (`cont1` only): one continuation `SendMessage` to the task: `start_execution` (h:1097-1153) through
//!   `prepare_task_for_execution` (h:989-1073; the terminal check h:1003-1011) and `execution_manager.start`.
//!
//! Scenario restrictions (model restrictions, not SDK guarantees): one task t1 that exists; no authorizer
//! (h:1444 passes), streaming declared (h:1445); no push configuration store (`send_push_notifications` returns
//! at h:379-381); the executor emits status updates only (no Message, no artifact), so h:633-636 never fails;
//! `update` fails only by ts:102-107. The continuation's requester stream is dropped at once (no consumer).
//!
//! Probe (`probe`, non-vacuity; not the SDK): two mutations of the subscribe handler: it reads the store BEFORE
//! registering with the manager (a2a-java's order, a2a-java #1370 point 1), and it skips the first `attached()` check (h:1449); everything
//! else unchanged.
//!
//! What orders register-before-read in the SDK (upstream a2a-rs 1515cb5, #444; not ours): h:1448 subscribes under the
//! `executions` lock (h:161-181); `start` hands queued waiters to the new execution (h:142-148); `release` ends them on
//! cancel (h:1435; ReleaseOnDrop h:1324, h:212-216); a second `attached()` runs after the store read (h:1460).
use crate::monitor::note;
use crate::msgs::{recv_req, wiring, Ev, Inbox, Resub, St, M};
use traceforge::thread::{self, ThreadId};
use traceforge::{send_msg, Nondet};

fn call(to: ThreadId, inbox: &mut Inbox, req: M, is_resp: impl Fn(&M) -> bool) -> M {
    send_msg(to, M::Req(thread::current().id(), Box::new(req)));
    inbox.take(is_resp)
}

// ---------------------------------------------------------------- store
pub fn store(main: ThreadId, init: St) {
    let w = wiring(main);
    let mut state = init;
    loop {
        let (from, m) = recv_req(main);
        match m {
            M::SGet => send_msg(from, M::SGetResp(state)), // ts:139-142
            M::SUpdate(s) => {
                // ts:92-117
                if state.terminal() && state != s {
                    send_msg(from, M::SUpdateResp(false));
                } else {
                    let retired = !state.terminal() && s.terminal();
                    state = s;
                    if retired {
                        note(w.monitor, M::NTerminal(s));
                    }
                    send_msg(from, M::SUpdateResp(true));
                }
            }
            M::SBeginCancel => {
                // ts:119-137
                if state.terminal() {
                    send_msg(from, M::SBeginCancelResp(None));
                } else {
                    state = St::Canceled;
                    note(w.monitor, M::NTerminal(St::Canceled));
                    send_msg(from, M::SBeginCancelResp(Some(St::Canceled)));
                }
            }
            M::SEnd => break,
            m => panic!("store: unexpected {m:?}"),
        }
    }
    note(w.monitor, M::NFin);
}

// ---------------------------------------------------------------- execution manager
struct Exec {
    snap: St,
    seq: u32,
    sub_rx: bool,
    refs: u32,
}

#[derive(PartialEq)]
enum Waiter {
    None,
    Pending,
    Set(Resub),
}

pub fn mgr(main: ThreadId, init_exec: bool, init: St) {
    let w = wiring(main);
    let subh = w.subh;
    let mut execs: Vec<Exec> = Vec::new(); // id = index + 1
    let mut registry: Option<u32> = None;
    if init_exec {
        // an execution already running: registry + drive hold it (start_execution has returned)
        execs.push(Exec { snap: init, seq: 0, sub_rx: false, refs: 2 });
        registry = Some(1);
    }
    let mut waiter = Waiter::None;
    let mut awaiting = false;
    let (mut shutdown, mut sub_done) = (false, false);
    let drop_ref = |execs: &mut Vec<Exec>, e: u32| {
        let x = &mut execs[(e - 1) as usize];
        x.refs -= 1;
        if x.refs == 0 && x.sub_rx {
            send_msg(subh, M::BcClosed); // h:578
        }
    };
    while !(shutdown && sub_done) {
        let (from, m) = recv_req(main);
        match m {
            M::XSub => {
                // h:161-181 (+ resubscribe h:67-71)
                let r = match registry {
                    Some(e) => {
                        let x = &mut execs[(e - 1) as usize];
                        x.sub_rx = true;
                        Some(Resub { exec: e, snap: x.snap, seq: x.seq, closed: false })
                    }
                    None => {
                        waiter = Waiter::Pending;
                        None
                    }
                };
                send_msg(from, M::XSubResp(r));
            }
            M::XTryRecv => {
                // h:284-286 oneshot try_recv: takes the value if sent
                let r = match waiter {
                    Waiter::Set(r) => {
                        waiter = Waiter::None;
                        Some(r)
                    }
                    _ => None,
                };
                send_msg(from, M::XTryRecvResp(r));
            }
            M::XAwait => {
                // h:292 the oneshot awaited
                if let Waiter::Set(r) = waiter {
                    waiter = Waiter::None;
                    send_msg(subh, M::XOneshot(r));
                } else {
                    awaiting = true;
                }
            }
            M::XStart(snap) => {
                // h:133-150
                if registry.is_some() {
                    send_msg(from, M::XStartResp(None));
                    continue;
                }
                // registry + start_execution's local + the drive's clone
                execs.push(Exec { snap, seq: 0, sub_rx: false, refs: 3 });
                let e = execs.len() as u32;
                registry = Some(e);
                if waiter == Waiter::Pending {
                    // h:145-148: subscribed now, snapshot = the task, sequence 0
                    execs[(e - 1) as usize].sub_rx = true;
                    let r = Resub { exec: e, snap, seq: 0, closed: false };
                    if awaiting {
                        awaiting = false;
                        waiter = Waiter::None;
                        send_msg(subh, M::XOneshot(r));
                    } else {
                        waiter = Waiter::Set(r);
                    }
                }
                send_msg(from, M::XStartResp(Some(e)));
            }
            M::XSnap(e) => send_msg(from, M::XSnapResp(execs[(e - 1) as usize].snap)), // h:617-620
            M::XIsTerm(e) => send_msg(from, M::XIsTermResp(execs[(e - 1) as usize].snap.terminal())), // h:109-115
            M::XPublish { exec, ev, snap } => {
                // h:73-107
                let x = &mut execs[(exec - 1) as usize];
                if !x.snap.terminal() {
                    if let Some(s) = snap {
                        x.snap = s;
                    }
                    x.seq += 1;
                    if x.sub_rx {
                        send_msg(subh, M::Bc { seq: x.seq, ev });
                    }
                }
                send_msg(from, M::XPublishResp);
            }
            M::XFinish(e) => {
                // h:194-202
                if registry == Some(e) {
                    registry = None;
                    drop_ref(&mut execs, e);
                }
                send_msg(from, M::XFinishResp);
            }
            M::XGet => {
                // h:152-155 (the clone the caller holds)
                if let Some(e) = registry {
                    execs[(e - 1) as usize].refs += 1;
                }
                send_msg(from, M::XGetResp(registry));
            }
            M::XRelease(snap) => {
                // h:186-192: a waiting subscription gets a closed channel and the final snapshot
                if waiter == Waiter::Pending {
                    let r = Resub { exec: 0, snap, seq: 0, closed: true };
                    if awaiting {
                        awaiting = false;
                        waiter = Waiter::None;
                        send_msg(subh, M::XOneshot(r));
                    } else {
                        waiter = Waiter::Set(r);
                    }
                }
                send_msg(from, M::XReleaseResp);
            }
            M::XDrop(e) => {
                drop_ref(&mut execs, e);
                send_msg(from, M::XDropResp);
            }
            M::XSubDone => sub_done = true,
            M::XShutdown => shutdown = true,
            m => panic!("mgr: unexpected {m:?}"),
        }
    }
    // quiescence: nothing more can reach the stream
    send_msg(subh, M::XEnd);
    send_msg(w.store.unwrap(), M::SEnd);
}

// ---------------------------------------------------------------- drive_execution
pub fn drive(store: ThreadId, mgr: ThreadId, e: u32) {
    let mut ib = Inbox(Vec::new());
    // h:617-620 current_task = the snapshot
    let mut current = match call(mgr, &mut ib, M::XSnap(e), |m| matches!(m, M::XSnapResp(_))) {
        M::XSnapResp(s) => s,
        _ => unreachable!(),
    };
    // the executor's execute stream (h:621, h:626)
    let events: &[St] = match (0..3usize).nondet() {
        0 => &[St::Completed],
        1 => &[St::InputRequired],
        _ => &[St::Working, St::Completed],
    };
    let mut failure = false;
    for &st in events {
        // h:627
        if let M::XIsTermResp(true) = call(mgr, &mut ib, M::XIsTerm(e), |m| matches!(m, M::XIsTermResp(_))) {
            break;
        }
        // h:641 apply_event_to_task -> save_task -> update
        match call(store, &mut ib, M::SUpdate(st), |m| matches!(m, M::SUpdateResp(_))) {
            M::SUpdateResp(true) => {}
            _ => {
                failure = true; // h:662-665 (update's error)
                break;
            }
        }
        current = st;
        // h:646-656 no push configuration store: Ok
        call(mgr, &mut ib, M::XPublish { exec: e, ev: Ev::Item(st), snap: Some(st) }, |m| *m == M::XPublishResp); // h:657
        if st.terminal() {
            break; // h:658-660
        }
    }
    if failure {
        // h:675-678, fail_task h:487-515
        let failed = if current.terminal() {
            None
        } else {
            match call(store, &mut ib, M::SUpdate(St::Failed), |m| matches!(m, M::SUpdateResp(_))) {
                M::SUpdateResp(true) => Some(St::Failed),
                _ => None,
            }
        };
        call(mgr, &mut ib, M::XPublish { exec: e, ev: Ev::Err, snap: failed }, |m| *m == M::XPublishResp);
    }
    call(mgr, &mut ib, M::XFinish(e), |m| *m == M::XFinishResp); // h:680
    call(mgr, &mut ib, M::XDrop(e), |m| *m == M::XDropResp); // the drive's Arc, at return (h:681)
}

// ---------------------------------------------------------------- cancel_task
pub fn canceler(main: ThreadId) {
    let w = wiring(main);
    let (store, mgr) = (w.store.unwrap(), w.mgr.unwrap());
    let mut ib = Inbox(Vec::new());
    let get = |ib: &mut Inbox| match call(store, ib, M::SGet, |m| matches!(m, M::SGetResp(_))) {
        M::SGetResp(s) => s,
        _ => unreachable!(),
    };
    loop {
        match ib.take(|m| matches!(m, M::CancelReq { .. } | M::Bye)) {
            M::Bye => return,
            M::CancelReq { .. } => {}
            _ => unreachable!(),
        }
        let s = get(&mut ib); // h:1292
        if s == St::Canceled {
            send_msg(w.owner, M::CancelOk(s)); // h:1297-1299
            continue;
        }
        if s.terminal() {
            send_msg(w.owner, M::CancelErr); // h:1300-1302
            continue;
        }
        let t = match call(store, &mut ib, M::SBeginCancel, |m| matches!(m, M::SBeginCancelResp(_))) {
            M::SBeginCancelResp(Some(t)) => t, // h:1306-1307
            _ => {
                // h:1308-1318
                let raced = get(&mut ib);
                send_msg(w.owner, if raced == St::Canceled { M::CancelOk(raced) } else { M::CancelErr });
                continue;
            }
        };
        // h:1324-1335 ReleaseOnDrop / FinishCancelOnDrop armed; h:1336-1337
        let active = match call(mgr, &mut ib, M::XGet, |m| matches!(m, M::XGetResp(_))) {
            M::XGetResp(a) => a,
            _ => unreachable!(),
        };
        // h:1349-1414 the executor's cancel stream: one CANCELED status update, or nothing
        let mut terminal_pushed = false;
        if (0..2usize).nondet() == 1 {
            call(store, &mut ib, M::SUpdate(St::Canceled), |m| matches!(m, M::SUpdateResp(_))); // h:1358-1370 (CANCELED to CANCELED: ts:102 allows it)
            // h:1373-1385 no push store
            if let Some(a) = active {
                call(mgr, &mut ib, M::XPublish { exec: a, ev: Ev::Item(St::Canceled), snap: Some(St::Canceled) }, |m| {
                    *m == M::XPublishResp
                }); // h:1387-1389
            }
            terminal_pushed = true; // h:1391-1393
        }
        // h:1416 finish(!terminal_pushed), h:229-241
        if let Some(a) = active {
            if !terminal_pushed {
                call(mgr, &mut ib, M::XPublish { exec: a, ev: Ev::Item(t), snap: Some(t) }, |m| *m == M::XPublishResp);
            }
            call(mgr, &mut ib, M::XFinish(a), |m| *m == M::XFinishResp);
        }
        let t2 = get(&mut ib); // h:1423
        // h:1426-1434 no push store
        call(mgr, &mut ib, M::XRelease(t2), |m| *m == M::XReleaseResp); // h:1435
        // return Ok(t2) h:1436; locals drop in reverse declaration order: active_execution (h:1336) and the guard's
        // clone (h:1337; disarmed), then _release (h:1324)
        if let Some(a) = active {
            call(mgr, &mut ib, M::XDrop(a), |m| *m == M::XDropResp);
        }
        call(mgr, &mut ib, M::XRelease(t), |m| *m == M::XReleaseResp); // ReleaseOnDrop::drop h:212-216
        send_msg(w.owner, M::CancelOk(t2));
    }
}

// ---------------------------------------------------------------- subscribe_to_task + its SSE writer
pub fn subh(main: ThreadId, probe: bool) {
    let w = wiring(main);
    let (store, mgr, client) = (w.store.unwrap(), w.mgr.unwrap(), w.client);
    let mut ib = Inbox(Vec::new());
    ib.take(|m| matches!(m, M::SubscribeReq { .. }));
    // h:1444-1445 pass
    let get = |ib: &mut Inbox| match call(store, ib, M::SGet, |m| matches!(m, M::SGetResp(_))) {
        M::SGetResp(s) => s,
        _ => unreachable!(),
    };
    let try_recv = |ib: &mut Inbox| match call(mgr, ib, M::XTryRecv, |m| matches!(m, M::XTryRecvResp(_))) {
        M::XTryRecvResp(r) => r,
        _ => unreachable!(),
    };
    let early = if probe { Some(get(&mut ib)) } else { None }; // probe: the store first
    // h:1448 register
    let hit = match call(mgr, &mut ib, M::XSub, |m| matches!(m, M::XSubResp(_))) {
        M::XSubResp(r) => r,
        _ => unreachable!(),
    };
    let resub = if let Some(r) = hit {
        Some(r) // h:1449-1451
    } else if let Some(r) = if probe { None } else { try_recv(&mut ib) } {
        Some(r)
    } else {
        let s = match early {
            Some(s) => s,
            None => get(&mut ib), // h:1457
        };
        if let Some(r) = try_recv(&mut ib) {
            Some(r) // h:1460-1462
        } else if s.terminal() {
            // h:1463-1467
            send_msg(client, M::SubErr);
            send_msg(mgr, M::XSubDone);
            note(w.monitor, M::NFin);
            return;
        } else {
            // h:1474-1476: Task(task), then the waiter's stream
            send_msg(client, M::Item(s));
            send_msg(mgr, M::XAwait);
            None
        }
    };
    send_msg(mgr, M::XSubDone);
    let r = match resub {
        Some(r) => r,
        None => match ib.take(|m| matches!(m, M::XOneshot(_) | M::XEnd)) {
            M::XOneshot(r) => r,
            _ => {
                open_at_end(&w);
                return;
            }
        },
    };
    // subscription_stream h:526-583
    send_msg(client, M::Item(r.snap)); // h:543-547
    if r.snap.terminal() {
        return end(&w);
    }
    if r.closed {
        return end(&w); // h:578 Closed: the stream ends
    }
    let mut min = r.seq;
    loop {
        match ib.take(|m| matches!(m, M::Bc { .. } | M::BcClosed | M::XEnd)) {
            M::Bc { seq, ev } => {
                if seq <= min {
                    continue; // h:552
                }
                min = seq;
                match ev {
                    Ev::Item(st) => {
                        send_msg(client, M::Item(st));
                        if st.terminal() {
                            return end(&w); // h:556
                        }
                    }
                    Ev::Err => {
                        send_msg(client, M::ItemErr);
                        return end(&w); // h:564
                    }
                }
            }
            M::BcClosed => return end(&w), // h:578
            _ => return open_at_end(&w),
        }
    }
}

fn end(w: &crate::msgs::Wiring) {
    send_msg(w.client, M::End);
    note(w.monitor, M::NFin);
}

fn open_at_end(w: &crate::msgs::Wiring) {
    note(w.monitor, M::NOpenAtEnd);
    send_msg(w.client, M::Quit);
    note(w.monitor, M::NFin);
}

// ---------------------------------------------------------------- the continuation (cont1)
pub fn hsend(store: ThreadId, mgr: ThreadId) {
    let mut ib = Inbox(Vec::new());
    // h:1114 prepare_task_for_execution: get, terminal check (h:1003-1011)
    let s = match call(store, &mut ib, M::SGet, |m| matches!(m, M::SGetResp(_))) {
        M::SGetResp(s) => s,
        _ => unreachable!(),
    };
    if s.terminal() {
        return;
    }
    // h:1117 start
    let e = match call(mgr, &mut ib, M::XStart(s), |m| matches!(m, M::XStartResp(_))) {
        M::XStartResp(Some(e)) => e,
        _ => return,
    };
    let d = thread::Builder::new().name("drive2".into()).spawn(move || drive(store, mgr, e)).unwrap(); // h:1145-1147
    call(mgr, &mut ib, M::XDrop(e), |m| *m == M::XDropResp); // the local `active` at return (h:1149-1150)
    let _ = d.join();
}
