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
//!
//! ## The reply wait (a2aproject/a2a-rs#620): forms `wait` and `bounded`
//!
//! The pull request a2aproject/a2a-rs#620 (`a2a-server/src/handler.rs` read with `git show <commit>:<path>`:
//! at 5b1c23e for `wait` (w), at the pull request's head 0601fe3, the bounded grace, for `bounded`
//! (b)) keeps the per-task
//! admission lock of `Fixed`, but a reply to a turn that asked for input no longer is refused while
//! that turn's execution is registered: it waits (`gave_way`) for the turn to end its stream. In `wait`
//! the wait has no bound; in `bounded` it lasts at most a grace counted from the publish of the
//! question, and a reply still waiting at the deadline, or arriving after it, is refused as in progress.
//!
//! The turn of an answer that asks for input is split into the steps the handler has, run by an
//! invisible daemon thread `driver` (the registry, the turn state and the store; it sends every note,
//! so the monitor reads them in the order they happen). The server keeps the requests and the
//! admission lock, and calls the driver with invisible messages; its visible word has the same
//! vocabulary as the other forms. Map (each port step, the handler lines it follows; w = 5b1c23e, b =
//! the bounded change):
//!
//! | step | a2a-rs#620 | port |
//! |---|---|---|
//! | admission | `send_message`: `authorize` (w:1305, b:1371, passes); `start_execution`: `admit(task_id).await` (w:1246, b:1311; w:209-226, b:253-270: the per-task lock); `execution_manager.get` (w:1247, b:1312); `gave_way` (w:1248, b:1313), its first test of the turn | receipt of `Answer` (tagged; the server takes one only while the lock is free); `Check`: no execution registered → on (`Step`); `Working` → refused, lock released, `Err` at `Step`; `Asked` (and in `b` `Published` before the deadline) → the reply waits: the server sends its `Step` to the driver, which relays a `Step` when the wait ends |
//! | wait | w:104-108: `wait_for(turn != Asked)`, true iff `Over` (a WORKING status also ends it, refused); b:131-153: waits in `Asked` (no bound, b:139), in `Published{until}` until `until` (`timeout_at` → false), true iff `Over` | the driver's release (`Outcome`, then `Step`) at `End` (true), `Work` (false), in `b` at `Deadline` (false); refused → lock released, `Err` at `Step` |
//! | read | `prepare_task_for_execution` (w:1258, b:1323): `task_store.get`, terminal → `unsupported_operation` (b:1187-1198) | at `Tap`: `Read`; COMPLETED → refused, lock released, `Err` at `Start`; else `q` = the stored question |
//! | start | `save_request_push_config` (w:1260, b:1325, no state change); `execution_manager.start` (w:1261, b:1326; w:232-249, b:276-293: registered → "already in progress"); `drop(admission)` (w:1262, b:1327); `tokio::spawn(drive_execution)` (w:1290, b:1356) | at `Start`: lock released; `Register`: an execution registered → `Err`; else registered (`Working`), `NApply{who, q}`, outcome chosen by `nondet` (completes, or asks for input), `Turn` |
//! | follow | `drive_execution`: `active.follow(&event)` before the store (w:763, b:808; w:81-99, b:90-108): INPUT_REQUIRED → `Asked`, else `Working` | driver tick `Follow` (asking turns): `Asked` |
//! | store | `apply_event_to_task` (w:764, b:809); the in-memory store refuses to overwrite a terminal state (im:92-104) → `failure`, `fail_task`, error published (w:798-801, b:845-848) | driver tick `Store`: a new question stored, `NState{q}`; stored COMPLETED → the turn failed |
//! | publish | `send_push_notifications` (w:769, b:814), `active.publish` (w:780, b:825); `send_message` returns at the INPUT_REQUIRED event (`should_interrupt_non_streaming`, w:1319, b:1385), with the task it reloads then; b only: `active.published(grace)` (b:827, b:112-124): `Asked` → `Published{until}` | at `Turn`: `Publish` (the follow and the store first if their ticks are still pending); `TaskOk{IR}` to the requester; in `b` `Published` and the driver's tick `Deadline` sent; the executor's tail chosen by `nondet` |
//! | tail | the executor after asking: the stream ends (`while let` w:746, b:791 exits; `finish` w:803, b:850; w:293-304, b:337-348: deregisters, `Over` under the registry lock); or a WORKING status (`follow` → `Working`) and later its final status; or nothing (the stream stays open) | `End`: deregistered, `Over`; `Work`: `Working`, then tick `Done`: COMPLETED stored, `NState{0}`, deregistered; linger: no tick |
//! | deadline | b only: `timeout_at(until, ..)` in `gave_way` (b:142-147); a reply arriving after `until` is refused at once | tick `Deadline`, armed at the publish and sent back by an invisible daemon `timer` (so it comes before or after the tail), taken only in `Published`: the waiting reply is refused, and every later `Check` refuses |
//! | completing turn | a COMPLETED status: follow (`Working`), store, push, publish, `is_terminal_event` → `finish` | at `Turn`: `Publish`: COMPLETED stored, `NState{0}`, deregistered, `TaskOk{Completed}` (as the other forms) |
//!
//! The forms model selected executions of the handler, not every interleaving of it. Executors: a turn
//! emits COMPLETED (one event), or INPUT_REQUIRED and then one of three tails: the stream ends; WORKING and
//! later COMPLETED; nothing more (the stream stays open). Kept from the forms above: one task, no history,
//! the turn's outcome by `nondet`. Abstractions: the WORKING status of the second tail is not stored in
//! the model (the store keeps the question until COMPLETED; no admission reads the task while the
//! execution is registered, but the response does: `send_message` reloads the task when it returns at the
//! INPUT_REQUIRED event (b:1385), so a real response can show a later WORKING or COMPLETED where the model
//! answers INPUT_REQUIRED); `Done` stores COMPLETED and finishes in one step (a `Check` in between finds
//! `Working` either way); a waiting reply is resolved at the modelled transition that ends its wait, while
//! the handler's watch receiver reads the state when it is scheduled and can miss intermediate states (for
//! example WORKING, then `Over`); a WORKING status ends the wait with a refusal, as `Over` ends it with an
//! admission. Lifted: the turn of an answer that asks for input is no longer one step (`Follow`,
//! `Store`, the publish at `Turn`, the tail), because a reply waits or is refused depending on where that
//! turn is; the task read (`Tap`) and the registration (`Start`) are separate steps, as in the handler.
//! The grace is a step (`Deadline`) that may come before or after the tail; time has no other effect.
//! The `Err` of a refused reply is sent at the server's next step of that request (`Step` or `Start`),
//! not at the step that decides it, and a waiting reply's relayed `Step` is taken only after the errors
//! of the replies refused before it (`refused_out`): an order the handler does not impose on responses.
//! Assumed, as the bound on the wait rests on them: the store and the push of the question complete
//! (`Asked` has no bound, b:139; store b:809, push b:814), and the grace is representable
//! (`Instant::checked_add` fails → the turn stays `Asked`, the wait unbounded, b:114). Not modelled, and so
//! outside what the runs show: an executor that panics (`AbandonOnDrop`, `Abandoned`; the execution then
//! stays registered and every later reply is refused), cancel, streaming requests, other event sequences.

use traceforge::recv_msg_block;
use traceforge::send_msg;
use traceforge::thread::{self, ThreadId};
use traceforge::Nondet;
use traceforge::{recv_tagged_msg_block, recv_tagged_msg_block_as, send_msg_as, send_tagged_msg, Visibility};

use crate::env::{answer, note, spawn_clients, Args, Peers, Prog};
use crate::msgs::{Msg, Op, Principal, Ret, St, Tk, TAG_ANSWER, TAG_OUTCOME, TAG_REPLY};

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
    if args.prog.waits() {
        return wait_server(args, mon);
    }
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
                        Prog::Spec | Prog::SpecFix | Prog::SpecFixRcv | Prog::Wait | Prog::Bounded => {
                            unreachable!()
                        }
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

// ---- forms `wait` and `bounded` (the reply wait of a2aproject/a2a-rs#620) ----

/// A request of the server (forms `wait`, `bounded`).
struct WReq {
    req: u32,
    from: Principal,
    /// It waited for the turn that asked (its `Step` comes from the driver, after an `Outcome`).
    waited: bool,
    /// Refused: its `Err` goes at its next step.
    refused: bool,
    /// The question the read found.
    q: u32,
}

fn wfind(reqs: &mut [WReq], req: u32) -> &mut WReq {
    reqs.iter_mut().find(|r| r.req == req).expect("a known request")
}

fn wtake(reqs: &mut Vec<WReq>, req: u32) -> WReq {
    let i = reqs.iter().position(|r| r.req == req).expect("a known request");
    reqs.remove(i)
}

/// A call on the driver and its result (invisible both ways).
fn call(drv: ThreadId, op: Op) -> Ret {
    send_msg_as(drv, Visibility::Invisible, Msg::Call { op });
    match recv_tagged_msg_block_as::<_, Msg>(Visibility::Invisible, |_, t| t == Some(TAG_REPLY)) {
        Msg::Ret { r } => r,
        m => panic!("wait server: unexpected reply {m:?}"),
    }
}

fn wait_server(args: Args, mon: ThreadId) {
    let peers = spawn_clients(args, mon);
    let me = thread::current().id();
    let drv = thread::Builder::new()
        .name("driver".to_string())
        .spawn_daemon(move || driver(args, peers, me))
        .unwrap()
        .thread()
        .id();
    let mut reqs: Vec<WReq> = vec![];
    // the per-task admission lock's holder (w:209-228, b:253-272)
    let mut lock: Option<u32> = None;
    // requests refused at the admission whose `Step` (and `Err`) the server has not taken yet
    let mut refused_out = 0;
    let mut byes = 0;
    while byes < 2 || !reqs.is_empty() {
        // an `Answer` is taken only while the admission lock is free (`admit(..).await`); a waiting reply's
        // `Step`, relayed by the driver, only after the errors of the replies refused before it (the
        // handler returns those at once; the model sends them at the request's `Step`, and the relay
        // must not overtake them)
        let free = lock.is_none();
        let relay = refused_out == 0;
        let m: Msg = recv_tagged_msg_block(move |tid, t| {
            (t.is_none() && (relay || tid != drv)) || (free && t == Some(TAG_ANSWER))
        });
        match m {
            // hook, admission lock, registry read, the first test of `gave_way`
            Msg::Answer { req, from } => {
                lock = Some(req);
                let mut r = WReq { req, from, waited: false, refused: false, q: 0 };
                match call(drv, Op::Check { req }) {
                    Ret::Pass => send_msg(me, Msg::Step { req }),
                    Ret::Refuse => {
                        r.refused = true;
                        refused_out += 1;
                        lock = None;
                        send_msg(me, Msg::Step { req });
                    }
                    Ret::Wait => {
                        r.waited = true;
                        send_msg(drv, Msg::Step { req });
                    }
                    x => panic!("wait server: Check returned {x:?}"),
                }
                reqs.push(r);
            }
            // the end of the wait, or the refusal's error
            Msg::Step { req } => {
                let r = wfind(&mut reqs, req);
                if r.refused {
                    refused_out -= 1;
                }
                if r.waited {
                    match recv_tagged_msg_block_as::<_, Msg>(Visibility::Invisible, |_, t| t == Some(TAG_OUTCOME)) {
                        Msg::Outcome { pass } => {
                            if !pass {
                                r.refused = true;
                                lock = None;
                            }
                        }
                        m => panic!("wait server: unexpected outcome {m:?}"),
                    }
                }
                if r.refused {
                    let r = wtake(&mut reqs, req);
                    answer(&peers, r.from, Msg::Err { req });
                } else {
                    send_msg(me, Msg::Tap { req });
                }
            }
            // prepare_task_for_execution: the read, the terminal test
            Msg::Tap { req } => {
                let r = wfind(&mut reqs, req);
                match call(drv, Op::Read) {
                    Ret::Stored { q: 0 } => {
                        r.refused = true;
                        lock = None;
                    }
                    Ret::Stored { q } => r.q = q,
                    x => panic!("wait server: Read returned {x:?}"),
                }
                send_msg(me, Msg::Start { req });
            }
            // execution_manager.start, drop(admission), spawn
            Msg::Start { req } => {
                let r = wfind(&mut reqs, req);
                let ok = !r.refused && call(drv, Op::Register { req, from: r.from, q: r.q }) == Ret::Registered;
                lock = None;
                if ok {
                    send_msg(me, Msg::Turn { req });
                } else {
                    let r = wtake(&mut reqs, req);
                    answer(&peers, r.from, Msg::Err { req });
                }
            }
            // the publish of the turn's status: the requester's answer
            Msg::Turn { req } => {
                let r = wtake(&mut reqs, req);
                let m = match call(drv, Op::Publish { req }) {
                    Ret::Asked => Msg::TaskOk { req, st: St::InputRequired },
                    Ret::Completed => Msg::TaskOk { req, st: St::Completed },
                    Ret::Failed => Msg::Err { req },
                    x => panic!("wait server: Publish returned {x:?}"),
                };
                answer(&peers, r.from, m);
            }
            Msg::Bye { .. } => byes += 1,
            m => panic!("wait server: unexpected {m:?}"),
        }
    }
    send_msg_as(drv, Visibility::Invisible, Msg::Call { op: Op::Fin });
}

/// Where the registered execution's turn stands (`Over`: none registered).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum WTurn {
    Working,
    Asked,
    /// `bounded` only.
    Published,
}

/// The registered execution (forms `wait`, `bounded`).
struct Exec {
    req: u32,
    /// The turn asks for input (else it completes).
    ask: bool,
    turn: WTurn,
    followed: bool,
    stored: bool,
    /// The store refused the question (stored COMPLETED).
    failed: bool,
    /// `bounded`: the grace ran out.
    expired: bool,
    /// Ticks sent and not yet received (a step the handler takes before another is taken with it).
    follow_sent: bool,
    store_sent: bool,
    deadline_sent: bool,
}

/// The tag of a tick of kind `k` (the driver sends its ticks tagged, so it can take a pending one
/// out of order when a later step of the same execution comes first).
fn tick_tag(k: Tk) -> u32 {
    10 + match k {
        Tk::Follow => 0,
        Tk::Store => 1,
        Tk::End => 2,
        Tk::Work => 3,
        Tk::Done => 4,
        Tk::Deadline => 5,
    }
}

/// The execution manager, the registered execution's driver and executor, the store and the grace
/// timer (forms `wait`, `bounded`): an invisible daemon. Its own steps are ticks it sends itself.
fn driver(args: Args, peers: Peers, srv: ThreadId) {
    let me = thread::current().id();
    let bounded = args.prog == Prog::Bounded;
    let tick = |exec: u32, k: Tk| send_tagged_msg(me, tick_tag(k), Msg::Tick { exec, k });
    // the grace timer: a daemon of its own, so its deadline and the executor's tail come in either order
    // (two ticks the driver sends itself arrive in the order sent)
    let timer = thread::Builder::new()
        .name("timer".to_string())
        .spawn_daemon(move || loop {
            match recv_msg_block::<Msg>() {
                Msg::Tick { exec, k: Tk::Deadline } => {
                    send_tagged_msg(me, tick_tag(Tk::Deadline), Msg::Tick { exec, k: Tk::Deadline })
                }
                m => panic!("timer: unexpected {m:?}"),
            }
        })
        .unwrap()
        .thread()
        .id();
    let arm = |exec: u32| send_msg(timer, Msg::Tick { exec, k: Tk::Deadline });
    // a pending tick taken now: the step it stands for happens before (or with) this one
    let take_tick = |k: Tk| {
        let tag = tick_tag(k);
        match recv_tagged_msg_block::<_, Msg>(move |_, t| t == Some(tag)) {
            Msg::Tick { k: got, .. } if got == k => {}
            m => panic!("driver: expected tick {k:?}, got {m:?}"),
        }
    };
    let ret = |r: Ret| send_tagged_msg(srv, TAG_REPLY, Msg::Ret { r });
    // the waiting reply's wait ends: `gave_way`'s result, then the reply's `Step`
    let release = |waiter: &mut Option<u32>, pass: bool| {
        if let Some(w) = waiter.take() {
            send_tagged_msg(srv, TAG_OUTCOME, Msg::Outcome { pass });
            send_msg(srv, Msg::Step { req: w });
        }
    };
    let mut store: u32 = 1;
    let mut next_q: u32 = 2;
    let mut exec: Option<Exec> = None;
    let mut waiter: Option<u32> = None;
    // the store step of an asking turn (apply_event_to_task; im:92-104 refuses over COMPLETED)
    let store_step = |e: &mut Exec, store: &mut u32, next_q: &mut u32| {
        e.stored = true;
        if *store == 0 {
            e.failed = true;
        } else {
            *store = *next_q;
            *next_q += 1;
            note(&peers, Msg::NState { q: *store });
        }
    };
    loop {
        match recv_msg_block::<Msg>() {
            // the server's visible `Step` of a waiting reply: the driver relays its own at the release
            Msg::Step { .. } => {}
            Msg::Call { op } => match op {
                Op::Check { req } => {
                    let r = match &exec {
                        None => Ret::Pass,
                        Some(e) => match e.turn {
                            WTurn::Working => Ret::Refuse,
                            WTurn::Asked => Ret::Wait,
                            WTurn::Published if e.expired => Ret::Refuse,
                            WTurn::Published => Ret::Wait,
                        },
                    };
                    if r == Ret::Wait {
                        waiter = Some(req);
                    }
                    ret(r);
                }
                Op::Read => ret(Ret::Stored { q: store }),
                Op::Register { req, from, q } => {
                    if exec.is_some() {
                        ret(Ret::InProgress);
                    } else {
                        let ask = (0..2usize).nondet() == 1;
                        exec = Some(Exec {
                            req,
                            ask,
                            turn: WTurn::Working,
                            followed: false,
                            stored: false,
                            failed: false,
                            expired: false,
                            follow_sent: ask,
                            store_sent: false,
                            deadline_sent: false,
                        });
                        note(&peers, Msg::NApply { who: from, q });
                        if ask {
                            tick(req, Tk::Follow);
                        }
                        ret(Ret::Registered);
                    }
                }
                Op::Publish { req } => {
                    let e = exec.as_mut().filter(|e| e.req == req).expect("the turn's execution");
                    if !e.ask {
                        // COMPLETED: stored, published, finish (as the other forms)
                        store = 0;
                        note(&peers, Msg::NState { q: 0 });
                        exec = None;
                        ret(Ret::Completed);
                        continue;
                    }
                    // follow and store come before the publish: pending ticks are taken now
                    if e.follow_sent {
                        take_tick(Tk::Follow);
                        e.follow_sent = false;
                    }
                    if e.store_sent {
                        take_tick(Tk::Store);
                        e.store_sent = false;
                    }
                    if !e.followed {
                        e.followed = true;
                        e.turn = WTurn::Asked;
                    }
                    if !e.stored {
                        store_step(e, &mut store, &mut next_q);
                    }
                    if e.failed {
                        // fail_task, the error published, finish: `Over`
                        exec = None;
                        release(&mut waiter, true);
                        ret(Ret::Failed);
                        continue;
                    }
                    if bounded {
                        e.turn = WTurn::Published;
                        e.deadline_sent = true;
                        arm(req);
                    }
                    match (0..3usize).nondet() {
                        0 => tick(req, Tk::End),
                        1 => tick(req, Tk::Work),
                        _ => {} // the stream stays open
                    }
                    ret(Ret::Asked);
                }
                Op::Fin => note(&peers, Msg::NFin),
            },
            Msg::Tick { exec: x, k } => {
                let e = exec.as_mut().filter(|e| e.req == x).expect("a tick of the registered execution");
                match k {
                    Tk::Follow => {
                        e.follow_sent = false;
                        e.followed = true;
                        e.turn = WTurn::Asked;
                        e.store_sent = true;
                        tick(x, Tk::Store);
                    }
                    Tk::Store => {
                        e.store_sent = false;
                        store_step(e, &mut store, &mut next_q);
                    }
                    Tk::End => {
                        // the turn leaves `Published`: a pending deadline is taken now (no effect)
                        if e.deadline_sent {
                            take_tick(Tk::Deadline);
                        }
                        exec = None;
                        release(&mut waiter, true);
                    }
                    Tk::Work => {
                        if e.deadline_sent {
                            take_tick(Tk::Deadline);
                            e.deadline_sent = false;
                        }
                        e.turn = WTurn::Working;
                        release(&mut waiter, false);
                        tick(x, Tk::Done);
                    }
                    Tk::Done => {
                        store = 0;
                        note(&peers, Msg::NState { q: 0 });
                        exec = None;
                    }
                    Tk::Deadline => {
                        e.deadline_sent = false;
                        e.expired = true;
                        release(&mut waiter, false);
                    }
                }
            }
            m => panic!("driver: unexpected {m:?}"),
        }
    }
}
