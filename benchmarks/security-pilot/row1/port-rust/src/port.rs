//! The port of the a2a-rs push-notification path (a2aproject/a2a-rs 7b6de5d; `h` = a2a-server/src/handler.rs,
//! `st` = a2a-server/src/push/store.rs, `se` = a2a-server/src/push/sender.rs), the Rust twin of
//! port-java/bench/secpilot/row1/PortJava.java.
//!
//! Tasks to processes (concurrency abstracted, semantics kept):
//! - `store`: `InMemoryPushConfigStore` (st:42-138), a `tokio::sync::RwLock<HashMap<task, HashMap<id, config>>>`
//!   (st:43). Each method takes the lock once and releases it before returning, so each call is one atomic step:
//!   `list` (st:117-123, read lock, clones the configurations) and `delete` (st:125-131, write lock).
//!   `list` returns `configs.values()` in the inner HashMap's iteration order (st:121), unspecified; the store
//!   chooses that order once, nondeterministically (one map, the same keys).
//! - `handler`: the request future of `delete_push_config` (h:1530-1539): `authorize` (h:1535) and
//!   `push_config_store_checked` (h:1536, h:960-974) pass in the scenario (no authorizer, push declared);
//!   `delete` (h:1537) is one store call; the function returns and the transport sends the confirmation.
//! - `drive`: the spawned execution task `drive_execution` (h:611-681). For each executor event (h:626):
//!   `snapshot_is_terminal` (h:627, false: no cancel in the scenario), `apply_event_to_task` (h:641, the task store,
//!   no push state; not modelled), `send_push_notifications` (h:646-656 -> h:373-392): `list` (h:386), then for
//!   each configuration in that order `send_push(&config, ..).await` (h:387-389), one after another. `send_push`
//!   (se:82-159) passes its checks in the scenario (valid public URL se:87-88, no token se:93-99, no
//!   authentication se:100-119), serialises (se:121), POSTs and awaits the response (se:126-149), success
//!   (se:150-155). Then `publish` (h:657; no subscriber here, not modelled); a non-terminal event continues (h:658).
//!
//! Scenario restrictions (model restrictions, not SDK guarantees): the executor's events are
//! valid non-terminal task events (no Message after a task, h:633-636; not terminal, h:658); the task store accepts
//! them (h:641-644, no failure branch h:662-670); no cancel (h:627 false); serialisation succeeds (se:121); the URLs
//! are public and answer 2xx without redirects (se:87-88, se:149-155), so `fail_on_error` (se:161-167) never acts.
//! The publish guard (h:82-88) runs after the event's POSTs (h:657) and cannot stop them; with no cancel it never acts.
//!
//! Fixed form (`fixed`; the proposed fix on this SDK): the configuration list and every send_push of one
//! `send_push_notifications` are serialised with `delete` through one per-task lock, held from before `list`
//! (Hold, answered with the list) until the last send_push returned (Release); `delete` waits while it is held.
//!
//! Notes: Effect before each POST (drive, notifier 2); Revoke in the store's delete step (`commit`, notifier 0) or
//! in the handler's confirming step (`ack`, notifier 1). Every hidden message carries the sender's clock.
use crate::monitor::Clock;
use crate::msgs::{wiring, Inbox, M, C1, C2, TASK};
use traceforge::thread::ThreadId;
use traceforge::{send_msg, Nondet};

pub fn store(main: ThreadId, ack_reading: bool, mut clock: Clock) {
    let w = wiring(main);
    let (handler, drive) = (w.front, w.poster);
    // the inner HashMap's iteration order over {c1, c2}, fixed for this map (st:121)
    let mut configs: Vec<String> =
        if (0..2usize).nondet() == 0 { vec![C1.into(), C2.into()] } else { vec![C2.into(), C1.into()] };
    let mut inbox = Inbox(Vec::new());
    let (mut held, mut drive_done, mut handler_done) = (false, false, false);
    while !drive_done || !handler_done {
        let locked = held;
        match inbox.take(move |m| !(locked && matches!(m, M::Del { .. }))) {
            M::List { vc } => {
                // list, st:117-123
                clock.recv(vc);
                send_msg(drive, M::ListResp { order: configs.clone(), vc: clock.vc });
            }
            M::Hold { vc } => {
                // fixed: the per-task lock, then list
                clock.recv(vc);
                held = true;
                send_msg(drive, M::ListResp { order: configs.clone(), vc: clock.vc });
            }
            M::Release { vc } => {
                clock.recv(vc);
                held = false;
            }
            M::Del { config, vc } => {
                // delete, st:125-131
                clock.recv(vc);
                if let Some(i) = configs.iter().position(|c| *c == config) {
                    configs.remove(i);
                    if !ack_reading {
                        clock.revoke(&config);
                    }
                }
                send_msg(handler, M::DelOk { vc: clock.vc });
            }
            M::DriveDone { vc } => {
                clock.recv(vc);
                drive_done = true;
            }
            M::HandlerDone { vc } => {
                clock.recv(vc);
                handler_done = true;
            }
            m => panic!("store: unexpected {m:?}"),
        }
    }
    clock.fin();
}

pub fn handler(main: ThreadId, ack_reading: bool, mut clock: Clock) {
    let w = wiring(main);
    let store = w.store.unwrap();
    let mut inbox = Inbox(Vec::new());
    loop {
        match inbox.take(|m| matches!(m, M::DeleteReq { .. } | M::Bye)) {
            M::DeleteReq { task, config } => {
                // h:1535-1536 pass; h:1537 delete
                send_msg(store, M::Del { config: config.clone(), vc: clock.vc });
                if let M::DelOk { vc } = inbox.take(|m| matches!(m, M::DelOk { .. })) {
                    clock.recv(vc);
                }
                // h:1538 returns; the transport confirms
                if ack_reading {
                    clock.revoke(&config);
                }
                send_msg(w.owner, M::DeleteOk { task, config });
            }
            M::Bye => {
                send_msg(store, M::HandlerDone { vc: clock.vc });
                clock.fin();
                return;
            }
            _ => unreachable!(),
        }
    }
}

pub fn drive(main: ThreadId, events: u32, fixed: bool, mut clock: Clock) {
    let w = wiring(main);
    let store = w.store.unwrap();
    let mut inbox = Inbox(Vec::new());
    for _ in 0..events {
        let ev = match inbox.take(|m| matches!(m, M::Event(_))) {
            M::Event(ev) => ev, // h:626
            _ => unreachable!(),
        };
        // h:627 not terminal; h:641 apply (not modelled); h:646 -> h:386 list (fixed: lock first)
        send_msg(store, if fixed { M::Hold { vc: clock.vc } } else { M::List { vc: clock.vc } });
        let order = match inbox.take(|m| matches!(m, M::ListResp { .. })) {
            M::ListResp { order, vc } => {
                clock.recv(vc);
                order
            }
            _ => unreachable!(),
        };
        for c in order {
            // h:387-389, send_push se:82-159
            clock.effect(&c, ev);
            send_msg(if c == C1 { w.hook1 } else { w.hook2 }, M::Post { task: TASK.into(), ev });
            inbox.take(|m| *m == M::PostResp); // se:149-155
        }
        if fixed {
            send_msg(store, M::Release { vc: clock.vc });
        }
        // h:657 publish (no subscriber), h:658 not terminal
    }
    send_msg(w.hook1, M::Close);
    send_msg(w.hook2, M::Close);
    send_msg(store, M::DriveDone { vc: clock.vc });
    clock.fin();
}
