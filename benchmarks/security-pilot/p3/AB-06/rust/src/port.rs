//! The a2a-rs port of row AB-06: `SendMessage` with the `taskId` of a task in INPUT_REQUIRED (the
//! continuation path), in a2a-rs `a2aproject/a2a-rs` at `7b6de5dacd9c2f33b74269c9a3605e1ea1dd1fbb`,
//! files `a2a-server/src/handler.rs` (h) and `a2a-server/src/task_store/inmemory.rs` (im) (read
//! with `git show 7b6de5d:<path>`).
//!
//! Map (each port step, the SDK lines it follows):
//!
//! | step | a2a-rs at 7b6de5d | port |
//! |---|---|---|
//! | hook | `send_message`: `self.authorize(params, req.message.task_id.as_deref())?` (h:1160); no authorizer installed, or one that admits both principals (the prototype adversary's configuration D: both may answer) | receipt of `Answer`: passes |
//! | role/content | `start_execution` h:1103-1113 | omitted: well-formed requests only |
//! | admission read | `prepare_task_for_execution` (h:989): `self.task_store.get(&task_id).await?` (h:1000); terminal → `unsupported_operation` (h:1003-1011); the snapshot gets the message appended to its history, in memory only (h:1035-1054) | same receipt step: `store == 0` (COMPLETED) → `Err`; else the request remembers `q` = the stored question (the snapshot); `Nocheck` skips the terminal test |
//! | await | `save_request_push_config(..).await?` (h:1116), `self.executions.write().await` (h:134) | the `Step` and `Tap` the server sends itself: scheduling points, no state change (the vocabulary's `Tap` is a2a-java's queue tap) |
//! | start | `execution_manager.start(task)` (h:1117): under the registry write lock, an execution already registered for the task → `invalid_request("task execution is already in progress")` (h:133-140); else registered (h:142-143); then `tokio::spawn(drive_execution(..))` (h:1145-1147) with `exec_ctx.message` = this answer and `stored_task` = the snapshot (h:1119-1130) | at `Start`: `Sdk`: `running` → `Err`; else `running`, `NApply{who, q}`, `Turn`. `Fixed`: `running` or the fresh read COMPLETED → `Err`; else `q` = the fresh read (our patch, see below). `Nocheck`: no guard |
//! | turn | `drive_execution` (h:611-681): `runtime.executor.execute(exec_ctx)` (h:621); each event `apply_event_to_task(.., current_task = the snapshot, ..)` (h:641, h:430-445) → `save_task` → `task_store.update` (h:402); the in-memory store refuses to overwrite a terminal state with a different state (im:92-104, the test at im:102); a failure → `fail_task` (h:487-500: FAILED, refused again by im:102 when the stored state is COMPLETED) and an error published (h:676-678); `finish` (h:680) unregisters | at `Turn`: outcome by `nondet` (COMPLETED or INPUT_REQUIRED with a new question); stored COMPLETED and outcome INPUT_REQUIRED → refused, `Err`; else stored, `NState`, `TaskOk`; `running` cleared |
//! | answer | `send_message` consumes the stream: an error item returns `Err` (`item?`, h:1172); the last task event → `SendMessageResponse::Task` (h:1184-1200) | in the `Turn` step |
//!
//! Abstractions: the model selects executors that emit one final status event per turn (no WORKING
//! first: such an executor would store WORKING too, adding states and interleavings that are not
//! modelled); the store's state is the stored question or
//! COMPLETED; one task; history is not modelled (h:1035-1054 appends on the snapshot, so a stale
//! snapshot also overwrites the other turn's history: not monitored). `finish` (h:680) is in the
//! same step as the answer; in the SDK the answer can precede it (the stream ends at the terminal
//! publish, h:657-660), which only widens the guard's window.
//!
//! **The form at the pin is `Sdk`**: the terminal check is at the admission read, the in-progress
//! guard at the start, and nothing re-reads the task between them (`snapshot_is_terminal`, h:627,
//! tests the new execution's own snapshot, not the store). `Fixed` models our patch
//! (`native/a2a-rs-fix.diff`): a per-task admission lock taken before `prepare_task_for_execution` and
//! released after `execution_manager.start`; under it, an execution still registered for the task
//! refuses the message ("already in progress"), then the task is read and checked, then the execution
//! is registered. No other turn of the task can then run or persist between the read and the
//! registration, so the port does the three in the `Start` step (the receipt does no read). The lock is
//! per task, not the server-wide registry lock. Beyond the race, the patch also refuses earlier: every
//! message with a `taskId` (refinements too) is refused while an execution of the task is registered,
//! including one that would have finished before the message reached `start` at the pin; and an answer
//! waiting for the lock while a turn ends in a new INPUT_REQUIRED is admitted as an answer to the new
//! request (the protocol carries no request identity). `Nocheck` is the probe that the monitor fires
//! on a sequential schedule.

use traceforge::recv_msg_block;
use traceforge::send_msg;
use traceforge::thread::{self, ThreadId};
use traceforge::Nondet;

use crate::env::{answer, note, spawn_clients, Args, Prog};
use crate::msgs::{Msg, Principal, St};

enum Pending {
    /// Admitted; `q` = the question the admission read (h:1000).
    Admitted { from: Principal, q: u32 },
    /// Started (h:1117); the turn waits for `Turn`.
    Started { from: Principal },
}

fn take(pending: &mut Vec<(u32, Pending)>, req: u32) -> Pending {
    let i = pending.iter().position(|(r, _)| *r == req).expect("a pending request");
    pending.remove(i).1
}

pub fn server(args: Args, mon: ThreadId) {
    let peers = spawn_clients(args, mon);
    let me = thread::current().id();
    // the stored task: its question, 0 = COMPLETED (initially INPUT_REQUIRED, question 1)
    let mut store: u32 = 1;
    let mut next_q: u32 = 2;
    // an execution registered for the task (h:133-143, h:680)
    let mut running = false;
    let mut pending: Vec<(u32, Pending)> = vec![];
    let mut byes = 0;
    // the server's work ends when both clients said Bye and no admitted request is outstanding
    while byes < 2 || !pending.is_empty() {
        match recv_msg_block::<Msg>() {
            // hook (h:1160) passes; admission read (h:1000) and terminal test (h:1003-1011)
            Msg::Answer { req, from } => {
                if args.prog == Prog::Fixed {
                    // fixed: the read moves under the task's admission lock, into the `Start` step
                    pending.push((req, Pending::Admitted { from, q: 0 }));
                    send_msg(me, Msg::Step { req });
                } else if args.prog != Prog::Nocheck && store == 0 {
                    answer(&peers, from, Msg::Err { req });
                } else {
                    pending.push((req, Pending::Admitted { from, q: store }));
                    send_msg(me, Msg::Step { req });
                }
            }
            // awaits: push config (h:1116), the executions lock (h:134): no state change
            Msg::Step { req } => send_msg(me, Msg::Tap { req }),
            Msg::Tap { req } => send_msg(me, Msg::Start { req }),
            // start (h:1117, h:133-143), spawn (h:1145-1147)
            Msg::Start { req } => match take(&mut pending, req) {
                Pending::Admitted { from, q } => {
                    // fixed: under the task's admission lock, the registry check, the read (h:1000-1011)
                    // and the registration are one step (our hardening)
                    let q = if args.prog == Prog::Fixed { store } else { q };
                    let ok = match args.prog {
                        Prog::Sdk => !running,
                        Prog::Fixed => !running && store != 0,
                        Prog::Nocheck => true,
                        Prog::Spec | Prog::SpecFix | Prog::SpecFixRcv => unreachable!(),
                    };
                    if ok {
                        running = true;
                        note(&peers, Msg::NApply { who: from, q });
                        pending.push((req, Pending::Started { from }));
                        send_msg(me, Msg::Turn { req });
                    } else {
                        answer(&peers, from, Msg::Err { req });
                    }
                }
                Pending::Started { .. } => panic!("port server: Start of a started request"),
            },
            // drive_execution (h:611-681): the event, update (h:402, im:92-104), finish (h:680); answer (h:1172-1200)
            Msg::Turn { req } => match take(&mut pending, req) {
                Pending::Started { from } => {
                    let completed = (0..2usize).nondet() == 0;
                    if store == 0 && !completed {
                        // im:102 refuses; fail_task's FAILED refused too (h:487-500); error published (h:676-678)
                        answer(&peers, from, Msg::Err { req });
                    } else if completed {
                        store = 0;
                        note(&peers, Msg::NState { q: 0 });
                        answer(&peers, from, Msg::TaskOk { req, st: St::Completed });
                    } else {
                        store = next_q;
                        next_q += 1;
                        note(&peers, Msg::NState { q: store });
                        answer(&peers, from, Msg::TaskOk { req, st: St::InputRequired });
                    }
                    running = false;
                }
                Pending::Admitted { .. } => panic!("port server: Turn of an unstarted request"),
            },
            Msg::Bye { .. } => byes += 1,
            m => panic!("port server: unexpected {m:?}"),
        }
    }
    note(&peers, Msg::NFin);
}
