//! The port of a2a-rs's CancelTask path racing a running execution, with the client's open task stream and its push
//! configuration (a2aproject/a2a-rs 7b6de5d; `h` = a2a-server/src/handler.rs, `ts` =
//! a2a-server/src/task_store/inmemory.rs). Process shapes (`store`, the manager, `drive`, `canceler`) and the
//! `call`/`Inbox` helpers are copied from p3/AT-02 port-rust/src/port.rs
//! and cut to this scenario; new here: the push notifications (h:373-392 at h:646-656 and
//! h:1372-1385), the monitor notes, the fix and the probe.
//!
//! Tasks to processes (concurrency abstracted, semantics kept):
//! - `store`: `InMemoryTaskStore`, one `RwLock` per call, so each call is one atomic step: `get` (ts:139-142),
//!   `update` (ts:92-117: refuses a terminal task's change to another state, ts:102-107), `begin_cancel`
//!   (ts:119-137: refuses a terminal task, else CANCELED). Only the state is modelled.
//! - `mgr`: the `ExecutionManager` registry (h:119-203) and the one `ActiveExecution` (h:45-117): `get` (h:152-155),
//!   `finish` (h:194-202), `snapshot_is_terminal` (h:109-115), `publish` (h:73-107: under the state write lock,
//!   drops the event once the snapshot is terminal, h:79-89; then sets the snapshot and broadcasts). Each is one
//!   critical section, one atomic step. The broadcast's one receiver is the client's open task stream (the
//!   `send_streaming_message` stream, h:1118 subscribe, h:1150 `subscription_stream(receiver, None, 0)`): every
//!   published item reaches it in order (fifo link; no `Lagged`: two items at most, capacity 32, h:20) until it
//!   yields a terminal item or an error and ends (h:553-566); the hand-off to it is the write.
//! - `drive`: `drive_execution` (h:611-681), already running: the task is WORKING, `current_task` = the snapshot
//!   (h:617-620); the executor's `execute` stream is the `executor` process (its `Emit`s, `AgentDone` = the stream's
//!   end, h:626).
//! - `canceler`: the request future of `cancel_task` (h:1286-1437); the executor's `cancel` stream yields one
//!   CANCELED status update (h:1350; a model restriction: AT-02 also had the empty stream).
//! Pushes: `send_push_notifications` (h:373-392) with one configuration (the client's webhook): the POST is the
//! write, noted in the step that sends it; the pusher waits for the 200 (the webhook's relay `wire`, client.rs,
//! answers after the webhook received the POST). ASSUMED: every push
//! and the configuration store succeed (h:650-655 and h:1379-1384, the push-error paths, are not modelled), and no
//! request future is dropped (FinishCancelOnDrop's Drop path, h:244-271, is not modelled).
//!
//! Scenario restrictions (not SDK guarantees): one task t1, WORKING, its execution registered and running, the
//! client's stream attached from the start; no authorizer (h:1291 passes); no waiting subscription (so `release`,
//! h:1435 and ReleaseOnDrop h:1324, has nothing to do and is not modelled); Arc reference counts are not modelled
//! (the stream always ends on a terminal item or an error before its receiver could see `Closed`, h:578); the
//! executor emits an artifact update then COMPLETED (h:630-636 never fail: no Message).
//!
//! `fixed` (OUR proposed fix rev 2, "synchronized send admission"; not upstream; scenario-scoped). The first form, an emit lock,
//! is withdrawn: it hangs upstream's test_cancel_push_failure_rejects_in_flight_older_event. Now
//! `ActiveExecution` holds a push gate (a tokio Mutex over a `canceled` flag). `cancel_task`, right after
//! `begin_cancel` (h:1306) and `get` (h:1336), takes the gate and sets the flag (it waits only for an admission in
//! progress, never for a configuration lookup). `drive_execution`, after the lookup (`list`, h:379) and just before
//! `send_push` (h:386-388), takes the gate, skips the push if the flag is set, otherwise admits it, releases the gate,
//! and then sends the POST and awaits the 200. The flag, not `snapshot_is_terminal`, is checked: the snapshot is
//! terminal only after the cancel's publish. A push admitted before the flag is set may still be sent and
//! delivered after the acknowledgement: the remaining window, which this fix does not close (monitor runs at the POST
//! show it; option `admit` moves the write point to the admission, the fix's guarantee). The
//! failure path's FAILED push (h:504-510) is not gated (the save it follows is refused once the store is CANCELED).
//!
//! `probe` (non-vacuity of the stream channel; not the SDK): `cancel_task` acknowledges right after `get`
//! (h:1336), before its own events, so an execution's item can be published to the stream after the acknowledgement.
use crate::monitor::note;
use crate::msgs::*;
use traceforge::thread::ThreadId;
use traceforge::send_msg;

// ---------------------------------------------------------------- store (ts)
pub fn store() {
    let mut state = St::Working;
    loop {
        let (from, m) = recv_req();
        let from = || from.expect("store: request without reply address");
        match m {
            M::SGet => send_msg(from(), M::SGetResp(state)), // ts:139-142
            M::SUpdate(s) => {
                // ts:92-117
                if state.terminal() && state != s {
                    send_msg(from(), M::SUpdateResp(false));
                } else {
                    state = s;
                    send_msg(from(), M::SUpdateResp(true));
                }
            }
            M::SBeginCancel => {
                // ts:119-137
                if state.terminal() {
                    send_msg(from(), M::SBeginCancelResp(None));
                } else {
                    state = St::Canceled;
                    send_msg(from(), M::SBeginCancelResp(Some(St::Canceled)));
                }
            }
            M::SEnd => break,
            m => panic!("store: unexpected {m:?}"),
        }
    }
}

// ---------------------------------------------------------------- ExecutionManager + ActiveExecution
pub fn mgr(reader: ThreadId, mon: Option<ThreadId>) {
    let mut snap = St::Working; // snapshot_task's state (h:56-59)
    let mut registered = true; // the registry holds the execution (h:142)
    let mut rx_open = true; // the client's stream receiver
    let mut locked = false; // fixed only: the push gate
    let mut canceled = false; // fixed only: the gate's flag
    let mut lock_q: std::collections::VecDeque<ThreadId> = Default::default();
    loop {
        let (from, m) = recv_req();
        let from = || from.expect("mgr: request without reply address");
        match m {
            M::XIsTerm => send_msg(from(), M::XIsTermResp(snap.terminal())), // h:109-115
            M::XPublish { ev, snap: s } => {
                // h:73-107
                if !snap.terminal() {
                    if let Some(s) = s {
                        snap = s;
                    }
                    if rx_open {
                        // h:96-106: one receiver; the hand-off to it is the write
                        match ev {
                            Some(ev) => {
                                note(mon, M::NItem(ev));
                                send_msg(reader, M::Item(ev));
                                rx_open = !ev.terminal(); // h:553
                            }
                            None => {
                                note(mon, M::NItemErr);
                                send_msg(reader, M::ItemErr);
                                rx_open = false; // h:564
                            }
                        }
                    }
                }
                send_msg(from(), M::XPublishResp);
            }
            M::XFinish => {
                registered = false; // h:194-202 (the one execution is the current one)
                send_msg(from(), M::XFinishResp);
            }
            M::XGet => send_msg(from(), M::XGetResp(registered)), // h:152-155
            M::XLock => {
                if locked {
                    lock_q.push_back(from());
                } else {
                    locked = true;
                    send_msg(from(), M::XLockResp);
                }
            }
            M::XIsCanceled => send_msg(from(), M::XCanceledResp(canceled)),
            M::XSetCanceled => {
                canceled = true;
                send_msg(from(), M::XCanceledResp(true));
            }
            M::XUnlock => match lock_q.pop_front() {
                Some(t) => send_msg(t, M::XLockResp),
                None => locked = false,
            },
            M::XEnd => break,
            m => panic!("mgr: unexpected {m:?}"),
        }
    }
    note(mon, M::NFin);
}

fn push(hook: ThreadId, ib: &mut Inbox, mon: Option<ThreadId>, ev: Ev) {
    // send_push_notifications h:373-392: list (one config), send_push = the POST, awaited
    note(mon, M::NWrite(ev));
    crate::client::post(hook, ib, ev);
}

/// fixed: the execution's push through the gate (fix-push-admission.patch, `send_execution_push`): the decision
/// (admission) under the gate, then the gate released, then the POST (the patch's spawned `send_push`, which may first
/// run after the cancel has returned) and its 200. `admit`: the monitor's write point is the admission
/// (the fix's guarantee); otherwise the POST (property P; what remains is the admitted-before-the-flag window).
fn gated_push(hook: ThreadId, mgr: ThreadId, ib: &mut Inbox, mon: Option<ThreadId>, ev: Ev, admit: bool) {
    call(mgr, ib, M::XLock, |m| *m == M::XLockResp);
    let canceled = matches!(call(mgr, ib, M::XIsCanceled, |m| matches!(m, M::XCanceledResp(_))), M::XCanceledResp(true));
    if !canceled && admit {
        note(mon, M::NWrite(ev));
    }
    send_msg(mgr, M::Req(traceforge::thread::current().id(), Box::new(M::XUnlock)));
    if !canceled {
        if !admit {
            note(mon, M::NWrite(ev));
        }
        crate::client::post(hook, ib, ev);
    }
}

// ---------------------------------------------------------------- drive_execution (h:611-681)
pub fn drive(store: ThreadId, mgr: ThreadId, hook: ThreadId, mon: Option<ThreadId>, fixed: bool, admit: bool) {
    let mut ib = Inbox(Vec::new());
    let mut current = St::Working; // h:617-620
    let mut failure = false;
    loop {
        // h:626 stream.next()
        let ev = match ib.take(|m| matches!(m, M::Emit(_) | M::AgentDone)) {
            M::Emit(ev) => ev,
            _ => break, // the stream ended
        };
        // h:627-629 snapshot_is_terminal
        if let M::XIsTermResp(true) = call(mgr, &mut ib, M::XIsTerm, |m| matches!(m, M::XIsTermResp(_))) {
            break;
        }
        // h:633-639 (no Message: passes); h:641 apply_event_to_task (h:430-481): the artifact is applied to
        // current_task (its state unchanged, h:451-480), a status sets the state (h:439-449); save_task -> update
        let new = match ev {
            Ev::Artifact => current,
            Ev::Status(s) => s,
        };
        match call(store, &mut ib, M::SUpdate(new), |m| matches!(m, M::SUpdateResp(_))) {
            M::SUpdateResp(true) => {}
            _ => {
                failure = true; // h:662-665
                break;
            }
        }
        current = new; // h:645
        if fixed {
            gated_push(hook, mgr, &mut ib, mon, ev, admit); // h:646-656 with the gate
        } else {
            push(hook, &mut ib, mon, ev); // h:646-656
        }
        call(mgr, &mut ib, M::XPublish { ev: Some(ev), snap: Some(current) }, |m| *m == M::XPublishResp); // h:657
        if ev.terminal() {
            break; // h:658-660
        }
    }
    if failure {
        // h:675-678; fail_task h:487-515: a non-terminal current_task is set FAILED and saved; pushed if saved
        let failed = if current.terminal() {
            None
        } else {
            match call(store, &mut ib, M::SUpdate(St::Failed), |m| matches!(m, M::SUpdateResp(_))) {
                M::SUpdateResp(true) => {
                    push(hook, &mut ib, mon, Ev::Status(St::Failed)); // h:504-510
                    Some(St::Failed)
                }
                _ => None, // h:503 `.ok()?`
            }
        };
        call(mgr, &mut ib, M::XPublish { ev: None, snap: failed }, |m| *m == M::XPublishResp); // h:677
    }
    call(mgr, &mut ib, M::XFinish, |m| *m == M::XFinishResp); // h:680
    send_msg(hook, M::HookEnd);
    note(mon, M::NFin);
}

// ---------------------------------------------------------------- cancel_task (h:1286-1437)
pub fn canceler(store: ThreadId, mgr: ThreadId, client: ThreadId, hook: ThreadId, mon: Option<ThreadId>, fixed: bool, probe: bool) {
    let mut ib = Inbox(Vec::new());
    let get = |ib: &mut Inbox| match call(store, ib, M::SGet, |m| matches!(m, M::SGetResp(_))) {
        M::SGetResp(s) => s,
        _ => unreachable!(),
    };
    let ack = |s: St| {
        note(mon, M::NRevoke);
        send_msg(client, M::CancelOk(s));
    };
    loop {
        if let M::Bye = ib.take(|m| matches!(m, M::CancelReq | M::Bye)) {
            break;
        }
        let s = get(&mut ib); // h:1292 load_task
        if s == St::Canceled {
            ack(s); // h:1297-1299
            continue;
        }
        if s.terminal() {
            send_msg(client, M::CancelErr); // h:1300-1302
            continue;
        }
        let t = match call(store, &mut ib, M::SBeginCancel, |m| matches!(m, M::SBeginCancelResp(_))) {
            M::SBeginCancelResp(Some(t)) => t, // h:1306-1307
            _ => {
                // h:1308-1318
                let raced = get(&mut ib);
                if raced == St::Canceled {
                    ack(raced);
                } else {
                    send_msg(client, M::CancelErr);
                }
                continue;
            }
        };
        // h:1329-1337: guards armed; active_execution
        let active = matches!(call(mgr, &mut ib, M::XGet, |m| matches!(m, M::XGetResp(_))), M::XGetResp(true));
        if fixed && active {
            // fixed: close the push gate (waits only for an admission in progress)
            call(mgr, &mut ib, M::XLock, |m| *m == M::XLockResp);
            call(mgr, &mut ib, M::XSetCanceled, |m| matches!(m, M::XCanceledResp(_)));
            send_msg(mgr, M::Req(traceforge::thread::current().id(), Box::new(M::XUnlock)));
        }
        if probe {
            ack(t); // PROBE (not the SDK): acknowledged before the cancel's own events
        }
        // h:1350-1394: the cancel stream's one event, CANCELED (h:1354)
        let ev = Ev::Status(St::Canceled);
        let applied = matches!(
            call(store, &mut ib, M::SUpdate(St::Canceled), |m| matches!(m, M::SUpdateResp(_))),
            M::SUpdateResp(true)
        ); // h:1358-1370 apply_event_to_task (CANCELED to CANCELED: ts:102-107 allows it)
        let mut terminal_pushed = false;
        if applied {
            push(hook, &mut ib, mon, ev); // h:1373-1385
            if active {
                call(mgr, &mut ib, M::XPublish { ev: Some(ev), snap: Some(St::Canceled) }, |m| *m == M::XPublishResp);
                // h:1387-1389
            }
            terminal_pushed = true; // h:1391-1394
        }
        // h:1416 finish(!terminal_pushed), h:229-241 (applied = false: h:1366-1368 finish(true) then Err)
        if active {
            if !terminal_pushed {
                call(mgr, &mut ib, M::XPublish { ev: Some(Ev::Status(t)), snap: Some(t) }, |m| *m == M::XPublishResp);
            }
            call(mgr, &mut ib, M::XFinish, |m| *m == M::XFinishResp);
        }
        if !applied {
            if !probe {
                send_msg(client, M::CancelErr);
            }
            continue;
        }
        let t2 = get(&mut ib); // h:1423
        // h:1426-1434: terminal_pushed, no push; h:1435 release: no waiter
        if !probe {
            ack(t2); // h:1436
        }
    }
    send_msg(hook, M::HookEnd);
    note(mon, M::NFin);
}
