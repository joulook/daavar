//! The port of a2a-java's CancelTask path racing a running agent, with the client's open task stream and its push
//! configuration (a2aproject/a2a-java 369ee867, server-common/src/main/java/org/a2aproject/sdk/server/; `DRH` =
//! requesthandlers/DefaultRequestHandler.java, `MEBP` = events/MainEventBusProcessor.java, `EQ` =
//! events/EventQueue.java, `EC` = events/EventConsumer.java, `TM` = tasks/TaskManager.java, `AE` =
//! tasks/AgentEmitter.java, `RA` = tasks/ResultAggregator.java). Written as a TraceForge (Rust) program: a process
//! model of the Java code, each step citing its lines (the README says why not a JMC Java program).
//! Revised after a faithfulness review: POST as the push write, first-event wake-up and store reconciliation of the
//! cancel, tap registration independent of the processor, the consumer abstraction stated narrowly, the fix's scope.
//!
//! Threads to processes (concurrency abstracted, semantics kept):
//! - `processor`: the MainEventBusProcessor thread (MEBP:241-262), one bus item at a time, `processEvent`
//!   (MEBP:264-371) in three steps: (1) `updateTaskStore` (MEBP:281-318) = the `store` call; (2) on success the
//!   push job is handed to the task's push chain (MEBP:324-328, :475-505); (3) the persisted event, or on failure an
//!   InternalError (MEBP:309-318), is distributed (MEBP:336) to the children in the snapshot it takes then
//!   (EQ:808-830: `children.forEach` over a CopyOnWriteArrayList), read from `children` (so a tap can be added between
//!   (1) and (3)). The bus (MainEventBus) is the processor's mailbox: the agent's emitter and the
//!   cancel's emitter submit to it through their queues (AE:238; EQ:955-961 child to parent; EQ:678 submit).
//! - `children`: MainQueue's children list: `tap()` adds (EQ:568-570), distribution reads the list. The client's
//!   stream child is present from the start.
//! - Stream write point: an item handed (EQ:829 `internalEnqueueItem`) to the client stream's child while its
//!   consumer will still deliver it: the consumer (EC) sends every item and stops at its first final event or error
//!   (EC:248-297); a later enqueue (the child may still be open, or awaiting-final, EQ:822) reaches no client and is
//!   not a write (this is the delivered prefix, not the queue's lifecycle).
//! - `pusher`: the task's push chain (MEBP:499-503: each job `thenRunAsync` after the previous one): a worker taking
//!   the jobs in order from its mailbox (asynchronous to the processor: nothing waits for it, DRH:788-800 included);
//!   each job POSTs to the client's webhook (MEBP:476-480 pushSender.sendNotification; one configuration): the POST
//!   is the push write. Option `handoff` notes the write at the processor's hand-off instead (the
//!   row-2 convention "the item enters the client's channel"; both readings are reported).
//! - `store`: TaskManager.process + InMemoryTaskStore.save as one step (the processor is its only writer): a status
//!   event is refused when it would overwrite a terminal state with a different one (TM:106-111, TM:285-296); an
//!   ARTIFACT event is applied with NO state check (TM:141-156); `get` = InMemoryTaskStore.get.
//! - `canceler`: `onCancelTask` (DRH:705-723; the per-task cancel lock is uncontended: one cancel) and
//!   `doCancelTask` (DRH:725-801): `taskStore.get` (DRH:726); the final-state refusal (DRH:732-735); `createOrTap`
//!   (DRH:746 → `tap()`, EQ:568-570); `agentExecutor.cancel` whose emitter submits one CANCELED status (DRH:764;
//!   AE:379-); `cf.cancel(true)` (DRH:781-782; no effect on the agent thread, DRH:1512-1526); then
//!   `consumeAndBreakOnInterrupt(consumer, true)` (DRH:788): with blocking = true the FIRST item of any kind on the tap
//!   completes the wait (RA:155-171; an error item rethrows, RA:100-104, :223-241), the rest is consumed in the
//!   background (RA:173-191; no client effect); with no Task event captured the result is `reconcileTaskStore`
//!   (RA:246-253, :268-269, TaskManager.getTask TM:54-64: a store read, the cancel's TaskManager having no cached task); CANCELED
//!   → the task is returned (DRH:795-800, the acknowledgement), else TaskNotCancelableError (DRH:795-797).
//! - the agent: the shared `executor` process, its sink = the bus (`Emit`s from `AgentEmitter.addArtifact`/
//!   `complete`, AE:193-260; `AgentDone` after `execute` returns, DRH:1462-1493).
//!
//! Scenario restrictions (not SDK guarantees): one task t1, WORKING, its agent running, the client's stream attached
//! from the start; one push configuration, every POST succeeds; the agent's own emitter has not reached a terminal
//! state (AE:105-136, per emitter: the cancel's emitter is another one); no replication (MEBP:298-307); no
//! TaskStreamLifecycleHook (MEBP:341-348; EQ:571-577).
//!
//! `fixed` (OUR proposed fix, not upstream; upstream main 2e258a9a leaves TM, MEBP, RA
//! and DRH:725-801 as at the pin). Two parts, each local: (a) TaskManager refuses an artifact event on a task in a
//! final state, like the status path (TM:106-111): the processor then distributes an InternalError and pushes
//! nothing (MEBP:309-318, :324); this changes accepted post-terminal artifacts into errors; (b) doCancelTask waits for
//! the CANCELED event on its tap (as DRH:785-787's comment says it does, instead of the first event) and then for the
//! task's push chain up to that event (its tail future, MEBP:499-503) before it returns: every push handed off before
//! CANCELED is POSTed before the acknowledgement. Modelled as: the canceler consumes to its first final item, then
//! waits for the pusher's report that it has POSTed the CANCELED job.
use crate::monitor::note;
use crate::msgs::*;
use traceforge::thread::ThreadId;
use traceforge::{send_msg, send_msg_as, Visibility};

// ---------------------------------------------------------------- store (TM.process + InMemoryTaskStore)
pub fn store(fixed: bool) {
    let mut state = St::Working;
    loop {
        let (from, m) = recv_req();
        let from = || from.expect("store: request without reply address");
        match m {
            M::SGet => send_msg(from(), M::SGetResp(state)), // DRH:726, TM:61
            M::SProcess(Ev::Status(s)) => {
                // TM:101-134, validateStateTransition TM:285-296
                if state.terminal() && state != s {
                    send_msg(from(), M::SUpdateResp(false));
                } else {
                    state = s;
                    send_msg(from(), M::SUpdateResp(true));
                }
            }
            M::SProcess(Ev::Artifact) => {
                // TM:141-156: appended and saved, the state is not checked; FIXED (a): refused on a final task
                send_msg(from(), M::SUpdateResp(!(fixed && state.terminal())));
            }
            M::SEnd => break,
            m => panic!("store: unexpected {m:?}"),
        }
    }
}

// ---------------------------------------------------------------- MainQueue children (EQ:568-570, :808-814)
pub fn children() {
    let mut tap: Option<ThreadId> = None;
    loop {
        let (from, m) = recv_req();
        match m {
            M::Tap => {
                tap = from; // EQ:569-570
                send_msg(from.unwrap(), M::Tap);
            }
            M::XGet => send_msg(from.unwrap(), M::Tapped(tap)), // the snapshot taken by forEach (EQ:814)
            M::SEnd => break,
            m => panic!("children: unexpected {m:?}"),
        }
    }
}

// ---------------------------------------------------------------- MainEventBusProcessor (MEBP:241-371)
pub fn processor(store: ThreadId, kids: ThreadId, pusher: ThreadId, reader: ThreadId, mon: Option<ThreadId>, handoff: bool) {
    let mut ib = Inbox(Vec::new());
    let mut reader_live = true; // the stream consumer has not passed its final item
    let mut tap_live = true; // the cancel consumer has not passed its final item (only its first matters)
    let (mut agent_done, mut c_done) = (false, false);
    while !(agent_done && c_done) {
        match ib.take(|m| matches!(m, M::Emit(_) | M::AgentDone | M::CDone)) {
            M::Emit(ev) => {
                // (1) MEBP:281-318 updateTaskStore (TM.process)
                let ok = matches!(call(store, &mut ib, M::SProcess(ev), |m| matches!(m, M::SUpdateResp(_))), M::SUpdateResp(true));
                // (2) MEBP:324-328: the push job handed to the task's chain
                if ok {
                    if handoff {
                        note(mon, M::NWrite(ev));
                    }
                    send_msg(pusher, M::Job(ev));
                }
                // (3) MEBP:331-336, EQ:808-830: the snapshot of the children, then each one
                let tap = match call(kids, &mut ib, M::XGet, |m| matches!(m, M::Tapped(_))) {
                    M::Tapped(t) => t,
                    _ => unreachable!(),
                };
                let fin = !ok || ev.terminal(); // EC:248-266: a final status or an error
                if reader_live {
                    if ok {
                        note(mon, M::NItem(ev));
                        send_msg(reader, M::Item(ev));
                    } else {
                        note(mon, M::NItemErr);
                        send_msg(reader, M::ItemErr);
                    }
                    reader_live = !fin; // EC:278-297
                }
                if let Some(c) = tap {
                    if tap_live {
                        send_msg(c, if ok { M::Item(ev) } else { M::ItemErr });
                        tap_live = !fin;
                    }
                }
            }
            M::AgentDone => agent_done = true,
            M::CDone => c_done = true,
            m => panic!("processor: unexpected {m:?}"),
        }
    }
    send_msg(pusher, M::PEnd);
    send_msg(store, M::SEnd);
    send_msg(kids, M::Req(traceforge::thread::current().id(), Box::new(M::SEnd)));
    note(mon, M::NFin);
}

// ---------------------------------------------------------------- the task's push chain (MEBP:475-505)
/// `canceler`: fixed (b) only: told when the CANCELED job has been POSTed (the chain's tail future completing).
pub fn pusher(wire: ThreadId, mon: Option<ThreadId>, handoff: bool, canceler: Option<ThreadId>) {
    let mut ib = Inbox(Vec::new());
    loop {
        match ib.take(|m| matches!(m, M::Job(_) | M::PEnd)) {
            M::Job(ev) => {
                // MEBP:476-480: pushSender.sendNotification, the POST
                if !handoff {
                    note(mon, M::NWrite(ev));
                }
                crate::client::post(wire, &mut ib, ev); // awaited: the chain's next job runs after this one returned
                if let (Some(c), Ev::Status(St::Canceled)) = (canceler, ev) {
                    send_msg(c, M::PushedCanceled);
                }
            }
            M::PEnd => break,
            m => panic!("pusher: unexpected {m:?}"),
        }
    }
    send_msg(wire, M::HookEnd);
    note(mon, M::NFin);
}

// ---------------------------------------------------------------- onCancelTask / doCancelTask (DRH:705-801)
pub fn canceler(store: ThreadId, kids: ThreadId, processor: ThreadId, client: ThreadId, mon: Option<ThreadId>, fixed: bool) {
    let mut ib = Inbox(Vec::new());
    let get = |ib: &mut Inbox| match call(store, ib, M::SGet, |m| matches!(m, M::SGetResp(_))) {
        M::SGetResp(s) => s,
        _ => unreachable!(),
    };
    loop {
        if let M::Bye = ib.take(|m| matches!(m, M::CancelReq | M::Bye)) {
            break;
        }
        let s = get(&mut ib); // DRH:726
        if s.terminal() {
            send_msg(client, M::CancelErr); // DRH:732-735
            continue;
        }
        call(kids, &mut ib, M::Tap, |m| *m == M::Tap); // DRH:746, EQ:568-570
        send_msg(processor, M::Emit(Ev::Status(St::Canceled))); // DRH:764, AE:379-: emitter.cancel()
        // DRH:781-782 cf.cancel(true): no effect on the agent thread
        // DRH:788: RA:155-171 the first item wakes the caller (fixed (b): the first final item)
        let mut err = false;
        loop {
            match ib.take(|m| matches!(m, M::Item(_) | M::ItemErr)) {
                M::ItemErr => {
                    err = true; // RA:100-104, :223-241 rethrown
                    break;
                }
                M::Item(ev) if !fixed || ev.terminal() => break,
                M::Item(_) => {}
                _ => unreachable!(),
            }
        }
        if err {
            send_msg(client, M::CancelErr);
            continue;
        }
        // RA:246-253, :268-269 reconcileTaskStore -> TM:54-64 getTask: the store
        if get(&mut ib) == St::Canceled {
            if fixed {
                ib.take(|m| *m == M::PushedCanceled); // fixed (b): the push chain up to CANCELED
            }
            note(mon, M::NRevoke);
            send_msg(client, M::CancelOk(St::Canceled)); // DRH:795-800
        } else {
            send_msg(client, M::CancelErr); // DRH:795-797 TaskNotCancelableError
        }
    }
    send_msg_as(processor, Visibility::Invisible, M::CDone);
    note(mon, M::NFin);
}
