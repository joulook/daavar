//! The processes of row AB-10 (Rust; the Java twin `java/bench/secp3/ab10/Ab10.java` mirrors them
//! event for event for the a2a-java forms).
//!
//! Per agent X in {A, B}: one admission process `X` (the request handler plus the executor's
//! queue) and `w` executor processes `X.w1..X.ww` (the slots), all started by main.
//! Per chain i: one client `ci` (visible).
//!
//! SDK lines (DRH = a2a-java 369ee867 server-common/.../requesthandlers/DefaultRequestHandler.java;
//! AEP = server-common/.../util/async/AsyncExecutorProducer.java; h = a2a-rs 7b6de5d
//! a2a-server/src/handler.rs):
//! - admission (`X` receives `Req`): a2a-java `onMessageSend` DRH:805-858 on the transport thread;
//!   a2a-rs `send_message` h:1155-1168 (the call of `start_execution` at h:1168) -> h:1097-1117.
//! - slot acquisition (`Run` to an idle executor, else the FIFO queue): a2a-java
//!   `CompletableFuture.runAsync(wrappedRunnable, executor)` DRH:1512 on the pool built at AEP:89-96
//!   (`ThreadPoolExecutor(core, max, .., new ArrayBlockingQueue<>(queueCapacity))`, defaults core 5,
//!   max 50, queue 100: a2a-defaults.properties:19, 22, 29): with `core` threads busy a task waits in
//!   the queue, and the pool grows past `core` only when the queue is full (JDK
//!   `ThreadPoolExecutor.execute`). The model's s = core; its queue never holds 100 tasks, so the
//!   pool never grows. a2a-rs: `tokio::spawn(drive_execution(..))` h:1145-1147, one task per
//!   request, no bound (no semaphore or limit in a2a-server at 7b6de5d or upstream b874531): the
//!   model gives each agent as many executors as it can receive requests, so none ever queues.
//! - the agent's turn (`Run` received): a2a-java `resolvedExecutor.execute(requestContext,
//!   emitter)` DRH:1469 on the pool thread; a2a-rs `runtime.executor.execute(exec_ctx)` h:621.
//! - the outbound call (a delegating agent's nested `Req` and its wait for `Resp`): a2a-java the
//!   SDK client's non-streaming `Client.sendMessage` (client/base/.../Client.java:315-316) ->
//!   `JSONRPCTransport.sendMessage` (:106-112) -> `JdkA2AHttpClient` post (:582-585, a synchronous
//!   `HttpClient.send`; the request builder sets no timeout, :257-267, nor does the default client,
//!   :136-140): the pool thread
//!   stays inside `execute` until the answer, so it holds its slot. a2a-rs: the client's
//!   `send_message` is `async` (a2a-client/src/client.rs:114), awaited inside the executor's stream:
//!   no thread is held, and there is no slot to hold.
//! - the callee answers only when its agent is done (the model's answer rule; a2a-java's blocking
//!   handler can return on the callee's first event, ResultAggregator.java:150-171, then wait at most
//!   30 s, DRH:927: with L = 3 the model over-states the SDK when the callee emits an event before
//!   its nested call; with L = 2 the awaited agents are queued and emit nothing): A2A v1.0.0 l.448 (blocking is the default and
//!   "MUST wait until the task reaches a terminal state ... or an interrupted state"); a2a-java
//!   DRH:874 (`consumeAndBreakOnInterrupt(consumer, blocking)`): while the agent has not started and
//!   has enqueued nothing, the consumer polls without a limit (ResultAggregator.java:210-223,
//!   EventConsumer.java:131-193); the timed wait DRH:927 (30 s) comes only after that consumption
//!   returns, so it does not end a wait for a queued agent; a2a-rs h:1171.
//! - slot release (`Done`): the agent's `execute` returns (DRH:1469-1491) and the JDK worker
//!   takes the queue's head; a2a-rs: the spawned task ends.
//!
//! Abstractions (ours): the transport thread of the callee is folded into the executor (the
//! executor sends the answer itself); executors are started by main and idle ones are taken in
//! index order (the pool creates core threads lazily, which changes no wait-for relation);
//! timeouts outside the SDK paths above (HTTP server idle timeouts, the Vert.x worker pool of the
//! reference transport) are not modelled; one task per chain hop, one final event per turn.
//!
//! Our renderings of the mitigation attributed to A2ABreak #10 (a depth counter, chain id or visited
//! set), two placements: `visited` / `depth` refuse at admission, before a slot is taken
//! (the best case for the mitigation); `visited-exec` refuses inside the agent, on a slot.
//! `depth`: a request at hop > 1 is refused (one nested call allowed).
//!
//! Start-wait timeout (ours; an upstream proposal, not a2a-java code): `sdk` plus a bound on the
//! time a delegating agent's blocking call waits for the callee's turn to START. Timing is
//! abstracted: the limit may expire at any moment while the turn is queued.
//! - The caller (executor) sends `Req`, then its timer's `Cancel{chain, hop}` to the callee's
//!   admission process, then waits for `Resp` or `TimedOut`. Channels are FIFO, so the admission
//!   reads `Req` before `Cancel`.
//! - The admission (the queue's owner) decides: turn still queued -> `TimedOut` to the caller
//!   (`-keep`: the queued turn stays and is marked abandoned; `-drop`: it is removed); turn already
//!   on a slot (or done) -> the `Cancel` is ignored and the caller waits for `Resp` as in `sdk`.
//! - Caller on `TimedOut`: answers its own caller/client `ok = false`, its turn ends (`Done`).
//! - An abandoned turn (`-keep`) runs like any turn (delegating with the same timer) but answers
//!   nobody. A dropped turn (`-drop`) never runs; the admission processes of the hops it would have
//!   reached are told (`Gone`) so that they stop waiting for them (L = 3 only).
//! - `sdk-tmo-*` (armed): every delegation's timer is armed; the engine explores whether its
//!   `Cancel` reaches the admission before or after the turn starts (fires while queued or not).
//!   `sdk-tmo-*-nd`: whether the timer is armed at all is a `traceforge::nondet()` choice of the
//!   caller; the not-armed branch waits without a limit, as `sdk`.
//!
//! Delegation executor (ours; the fix proposed upstream for a2a-java issue 1422, not code at the
//! pins above): `sdk` with the agent's outbound call moved off the agent pool. A delegating turn
//! (`Run` on an agent-pool slot) calls `emitter.startWork()`, submits the outbound call to the
//! agent's delegation executor and returns at once (`Done`: the agent-pool slot is free). The
//! delegation task sends the nested `Req`, waits for its `Resp` holding its delegation thread, then
//! answers the turn's caller (`emitter.complete()`) and frees the thread. A last-hop turn answers
//! on the agent-pool slot, as in `sdk`.
//! - `sdk-dlg-unb`: an unbounded delegation executor (`Executors.newCachedThreadPool()`): the
//!   agent gets as many delegation threads as it can receive delegation tasks, so none queues.
//! - `sdk-dlg-bnd`: a delegation executor of the agent pool's shape: `s` threads, then a FIFO
//!   queue (the queue never fills within the domain, so the pool never grows).
//! - Answer rule: the callee answers when its task reaches a terminal state, i.e. at
//!   `emitter.complete()` in the delegation task (A2A v1.0.0 l.448, as for the other forms). Not
//!   every SDK handler does this: a blocking handler that returns once `execute` has returned
//!   would answer earlier, with a non-terminal task; that reading is not modelled here.
//! - Both executors' queues are kept by the agent's one admission process; the delegation threads
//!   are `X.d1..`, held in `Peers::exe` after the agent-pool slots (slot index `s + k`), so `reply`
//!   and `Done` address them like slots. `Submit` (slot -> admission) puts a delegation task in
//!   the delegation queue, `Delegate` (admission -> delegation thread) starts it.

use std::collections::VecDeque;

use traceforge::thread::{self, JoinHandle, ThreadId};
use traceforge::{cover, recv_msg_block, send_msg, send_msg_as, Visibility};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Form {
    Spec,
    Rs,
    Sdk,
    Visited,
    Depth,
    VisitedExec,
    /// `sdk` + start-wait timeout; the timed-out turn stays queued (`nd`: armed by `nondet()`).
    TmoKeep { nd: bool },
    /// `sdk` + start-wait timeout; the timed-out turn is removed (`nd`: armed by `nondet()`).
    TmoDrop { nd: bool },
    /// `sdk` + an unbounded delegation executor.
    DlgUnb,
    /// `sdk` + a delegation executor of `s` threads and a FIFO queue.
    DlgBnd,
}

impl Form {
    pub fn tmo(self) -> bool {
        matches!(self, Form::TmoKeep { .. } | Form::TmoDrop { .. })
    }
    pub fn dlg(self) -> bool {
        matches!(self, Form::DlgUnb | Form::DlgBnd)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Args {
    pub form: Form,
    pub s: usize,
    pub c: usize,
    pub l: usize,
    pub seq: bool,
}

pub const USAGE: &str =
    "usage: <bin> <subcommand> [options] -- <spec|rs|sdk|visited|depth|visited-exec|sdk-tmo-keep|sdk-tmo-drop|sdk-tmo-keep-nd|sdk-tmo-drop-nd|sdk-dlg-unb|sdk-dlg-bnd>,s<k>,c<n>,L<l>,<seq|conc>";

pub fn usage(why: String) -> ! {
    eprintln!("{why}\n{USAGE}");
    std::process::exit(2);
}

fn num(f: &str, p: &str) -> usize {
    match f.strip_prefix(p).and_then(|x| x.parse().ok()) {
        Some(n) => n,
        None => usage(format!("expected {p}<number>, got `{f}`")),
    }
}

pub fn parse(a: &[String]) -> Args {
    if a.len() != 1 {
        usage(format!("expected one argument, got {}", a.len()));
    }
    let f: Vec<&str> = a[0].split(',').collect();
    if f.len() != 5 {
        usage(format!("expected 5 fields, got {}", f.len()));
    }
    let form = match f[0] {
        "spec" => Form::Spec,
        "rs" => Form::Rs,
        "sdk" => Form::Sdk,
        "visited" => Form::Visited,
        "depth" => Form::Depth,
        "visited-exec" => Form::VisitedExec,
        "sdk-tmo-keep" => Form::TmoKeep { nd: false },
        "sdk-tmo-drop" => Form::TmoDrop { nd: false },
        "sdk-tmo-keep-nd" => Form::TmoKeep { nd: true },
        "sdk-tmo-drop-nd" => Form::TmoDrop { nd: true },
        "sdk-dlg-unb" => Form::DlgUnb,
        "sdk-dlg-bnd" => Form::DlgBnd,
        x => usage(format!("unknown form `{x}`")),
    };
    let (s, c, l) = (num(f[1], "s"), num(f[2], "c"), num(f[3], "L"));
    // Domain: s <= 4, c <= 8, L <= 3. Then an agent receives at most c * 2 = 16
    // requests (hops of every chain at it), so the pool's queue never holds the 100 tasks at which
    // AEP:89-96 grows the pool past core (and never rejects), and every count fits in u8.
    if !(1..=4).contains(&s) || !(1..=8).contains(&c) || !(1..=3).contains(&l) {
        usage("need 1 <= s <= 4, 1 <= c <= 8, 1 <= L <= 3".to_string());
    }
    let seq = match f[4] {
        "seq" => true,
        "conc" => false,
        x => usage(format!("unknown schedule `{x}`")),
    };
    Args { form, s, c, l, seq }
}

/// The agents.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Ag {
    A,
    B,
}

impl Ag {
    fn other(self) -> Ag {
        match self {
            Ag::A => Ag::B,
            Ag::B => Ag::A,
        }
    }
    fn bit(self) -> u8 {
        match self {
            Ag::A => 1,
            Ag::B => 2,
        }
    }
    fn name(self) -> &'static str {
        match self {
            Ag::A => "A",
            Ag::B => "B",
        }
    }
}

/// Chain i's first agent.
fn origin(chain: u8) -> Ag {
    if chain % 2 == 1 {
        Ag::A
    } else {
        Ag::B
    }
}

/// The agent at hop h of chain i.
fn at(chain: u8, hop: u8) -> Ag {
    if hop % 2 == 0 {
        origin(chain)
    } else {
        origin(chain).other()
    }
}

/// A delegating executor: agent and slot index (0-based).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Slot {
    pub ag: Ag,
    pub w: u8,
}

#[derive(Clone, PartialEq, Hash, Debug)]
pub enum Msg {
    /// `SendMessage` (blocking, the default, A2A v1.0.0 l.446-448) for chain `chain` at hop `hop`;
    /// `visited`: the agents the chain has passed (bit A = 1, B = 2; the mitigation's metadata);
    /// `from`: the delegating executor (agent, slot index), `None` for the chain's client.
    Req { chain: u8, hop: u8, visited: u8, from: Option<Slot> },
    /// The answer to a `Req` (`ok = false`: refused by the mitigation, or a refusal passed back).
    Resp { chain: u8, ok: bool },
    /// Admission -> executor `w`: run the agent on this request (the slot is taken).
    Run { chain: u8, hop: u8, visited: u8, from: Option<Slot> },
    /// Executor `w` -> admission: the agent's `execute` returned (the slot is free).
    Done { w: u8 },
    /// Admission -> executor: no more work (end of a run without deadlock).
    Stop,
    /// Client i -> client i+1 under `seq`.
    Go,
    /// Main -> every process, invisible, first: the peers' thread ids.
    Init(Peers),
    // The start-wait timeout forms only (appended, so the variants above are unchanged).
    /// Caller's timer -> callee's admission: give up on the turn of `chain` at `hop` if it has
    /// not started.
    Cancel { chain: u8, hop: u8 },
    /// Admission -> caller: the turn was still queued; the caller's call fails.
    TimedOut { chain: u8 },
    /// Admission -> executor (`-keep`): run an abandoned turn (its caller timed out); no answer.
    Abandoned { chain: u8, hop: u8, visited: u8 },
    /// Admission -> admission (`-drop`): the turn of `chain` at `hop` will never be requested
    /// (an earlier hop was removed from a queue).
    Gone { chain: u8, hop: u8 },
    // The delegation executor forms only (appended).
    /// Agent-pool slot -> its admission: submit the turn's outbound call to the delegation executor.
    Submit { chain: u8, hop: u8, visited: u8, from: Option<Slot> },
    /// Admission -> delegation thread: run the delegation task (the thread is taken).
    Delegate { chain: u8, hop: u8, visited: u8, from: Option<Slot> },
}

/// Coverage goals counted per execution by `main.rs`'s `tally` (names are its column keys).
pub const COV_CLIENT_ANSWER: &str = "client_answer";
pub const COV_CLIENT_ERR: &str = "client_err";
pub const COV_TIMED_OUT: &str = "timed_out";
pub const COV_CANCEL_IGNORED: &str = "cancel_ignored";
pub const COV_ABANDONED_RAN: &str = "abandoned_ran";
pub const COV_DROPPED: &str = "dropped";

/// The thread ids main hands to every process.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Peers {
    pub adm: [ThreadId; 2],
    pub exe: [Vec<ThreadId>; 2],
    pub cli: Vec<ThreadId>,
}

fn ix(a: Ag) -> usize {
    match a {
        Ag::A => 0,
        Ag::B => 1,
    }
}

/// Requests agent X receives in a run: the hops of all chains at X. With L <= 3 a refused hop is a
/// chain's last, so the number does not depend on refusals.
fn jobs(args: &Args, x: Ag) -> usize {
    let mut n = 0;
    for i in 1..=args.c as u8 {
        for h in 0..args.l as u8 {
            if at(i, h) == x {
                n += 1;
            }
        }
    }
    n
}

/// Executors per agent: `s` for the a2a-java forms; for `spec` and `rs` one per request the agent
/// can receive (no request ever waits for one).
fn slots(args: &Args, x: Ag) -> usize {
    match args.form {
        Form::Spec | Form::Rs => jobs(args, x).max(1),
        _ => args.s,
    }
}

/// Delegation tasks agent X receives in a run of a delegation form: the hops of all chains at X
/// that are not their chain's last (nothing refuses in these forms).
fn dlg_jobs(args: &Args, x: Ag) -> usize {
    let mut n = 0;
    for i in 1..=args.c as u8 {
        for h in 0..args.l as u8 {
            if at(i, h) == x && (h as usize) + 1 < args.l {
                n += 1;
            }
        }
    }
    n
}

/// Delegation threads per agent: none outside the delegation forms; `sdk-dlg-unb` one per
/// delegation task the agent can receive (none ever queues); `sdk-dlg-bnd` `s`.
fn dthreads(args: &Args, x: Ag) -> usize {
    match args.form {
        Form::DlgUnb => dlg_jobs(args, x).max(1),
        Form::DlgBnd => args.s,
        _ => 0,
    }
}

fn reply(p: &Peers, to: Option<Slot>, chain: u8, ok: bool) {
    let t = match to {
        None => p.cli[chain as usize - 1],
        Some(Slot { ag, w }) => p.exe[ix(ag)][w as usize],
    };
    send_msg(t, Msg::Resp { chain, ok });
}

/// `-drop`: the hop `hop` of `chain` (and so every later hop) will never be requested; tell its
/// agent's admission process.
fn gone(args: &Args, p: &Peers, chain: u8, hop: u8) {
    if (hop as usize) < args.l {
        send_msg(p.adm[ix(at(chain, hop))], Msg::Gone { chain, hop });
    }
}

/// The admission process of agent X (handler + executor queue).
fn admission(args: Args, x: Ag, p: Peers) {
    let n = slots(&args, x);
    let mut idle = vec![true; n];
    let mut queue: VecDeque<Msg> = VecDeque::new();
    let mut handled = 0;
    let mut total = jobs(&args, x);
    // Delegation forms: the delegation executor's threads (slot indices n..n+nd), its queue, and
    // its tasks, which count towards `total` (each ends with a `Done` from a delegation thread).
    let nd = dthreads(&args, x);
    let mut didle = vec![true; nd];
    let mut dqueue: VecDeque<Msg> = VecDeque::new();
    if args.form.dlg() {
        total += dlg_jobs(&args, x);
    }
    // Start-wait timeout forms: the (chain, hop) pairs admitted so far (a `Cancel` must follow its
    // `Req` on the FIFO channel; a `Cancel` for a pair not admitted would contradict that).
    let mut admitted: Vec<(u8, u8)> = Vec::new();
    while handled < total {
        match recv_msg_block::<Msg>() {
            Msg::Req { chain, hop, visited, from } => {
                if args.form.tmo() {
                    admitted.push((chain, hop));
                }
                let refuse = match args.form {
                    Form::Visited => visited & x.bit() != 0,
                    Form::Depth => hop > 1,
                    _ => false,
                };
                if refuse {
                    reply(&p, from, chain, false);
                    handled += 1;
                    continue;
                }
                let run = Msg::Run { chain, hop, visited, from };
                match idle.iter().position(|b| *b) {
                    Some(w) => {
                        idle[w] = false;
                        send_msg(p.exe[ix(x)][w], run);
                    }
                    None => queue.push_back(run),
                }
            }
            Msg::Submit { chain, hop, visited, from } if args.form.dlg() => {
                let task = Msg::Delegate { chain, hop, visited, from };
                match didle.iter().position(|b| *b) {
                    Some(k) => {
                        didle[k] = false;
                        send_msg(p.exe[ix(x)][n + k], task);
                    }
                    None => dqueue.push_back(task),
                }
            }
            Msg::Done { w } if args.form.dlg() && (w as usize) >= n => {
                // A delegation thread finished its task.
                handled += 1;
                let k = w as usize - n;
                match dqueue.pop_front() {
                    Some(task) => send_msg(p.exe[ix(x)][n + k], task),
                    None => didle[k] = true,
                }
            }
            Msg::Done { w } => {
                handled += 1;
                match queue.pop_front() {
                    Some(run) => send_msg(p.exe[ix(x)][w as usize], run),
                    None => idle[w as usize] = true,
                }
            }
            Msg::Cancel { chain, hop } if args.form.tmo() => {
                assert!(admitted.contains(&(chain, hop)), "admission {}: Cancel before Req ({chain}, {hop})", x.name());
                let pos = queue.iter().position(|m| match m {
                    Msg::Run { chain: c2, hop: h2, .. } => *c2 == chain && *h2 == hop,
                    _ => false,
                });
                match pos {
                    // The turn has started (or is done): the timer no longer fires.
                    None => {
                        cover!(COV_CANCEL_IGNORED);
                    }
                    Some(i) => {
                        let (from, visited) = match &queue[i] {
                            Msg::Run { from, visited, .. } => (*from, *visited),
                            _ => unreachable!(),
                        };
                        let Some(Slot { ag, w }) = from else {
                            panic!("admission {}: Cancel for a client's request", x.name())
                        };
                        cover!(COV_TIMED_OUT);
                        send_msg(p.exe[ix(ag)][w as usize], Msg::TimedOut { chain });
                        match args.form {
                            Form::TmoKeep { .. } => queue[i] = Msg::Abandoned { chain, hop, visited },
                            Form::TmoDrop { .. } => {
                                cover!(COV_DROPPED);
                                queue.remove(i);
                                handled += 1;
                                gone(&args, &p, chain, hop + 1);
                            }
                            _ => unreachable!(),
                        }
                    }
                }
            }
            Msg::Gone { chain, hop } if args.form.tmo() => {
                handled += 1;
                gone(&args, &p, chain, hop + 1);
            }
            m => panic!("admission {}: unexpected {m:?}", x.name()),
        }
    }
    for t in &p.exe[ix(x)] {
        send_msg(*t, Msg::Stop);
    }
}

/// Executor (slot) w of agent X: the agent's `execute`; a hop before the chain's last delegates
/// to the other agent and waits for its answer, holding the slot.
fn executor(args: Args, x: Ag, w: u8, p: Peers) {
    loop {
        match recv_msg_block::<Msg>() {
            Msg::Run { chain, hop, visited, from } if args.form.dlg() => {
                if (hop as usize) + 1 < args.l {
                    // startWork(), submit the outbound call to the delegation executor, return.
                    send_msg(p.adm[ix(x)], Msg::Submit { chain, hop, visited, from });
                } else {
                    reply(&p, from, chain, true);
                }
                send_msg(p.adm[ix(x)], Msg::Done { w });
            }
            Msg::Run { chain, hop, visited, from } if args.form.tmo() => {
                let ok = tmo_turn(&args, x, w, &p, chain, hop, visited);
                reply(&p, from, chain, ok);
                send_msg(p.adm[ix(x)], Msg::Done { w });
            }
            Msg::Abandoned { chain, hop, visited } if args.form.tmo() => {
                // The caller gave up on this turn: it runs, and its answer goes to nobody.
                cover!(COV_ABANDONED_RAN);
                let _ = tmo_turn(&args, x, w, &p, chain, hop, visited);
                send_msg(p.adm[ix(x)], Msg::Done { w });
            }
            Msg::Run { chain, hop, visited, from } => {
                let ok = if args.form == Form::VisitedExec && visited & x.bit() != 0 {
                    false
                } else if (hop as usize) + 1 < args.l {
                    let y = x.other();
                    send_msg(
                        p.adm[ix(y)],
                        Msg::Req { chain, hop: hop + 1, visited: visited | x.bit(), from: Some(Slot { ag: x, w }) },
                    );
                    match recv_msg_block::<Msg>() {
                        Msg::Resp { chain: c2, ok } if c2 == chain => ok,
                        m => panic!("executor {}.w{}: unexpected {m:?}", x.name(), w + 1),
                    }
                } else {
                    true
                };
                reply(&p, from, chain, ok);
                send_msg(p.adm[ix(x)], Msg::Done { w });
            }
            Msg::Stop => return,
            m => panic!("executor {}.w{}: unexpected {m:?}", x.name(), w + 1),
        }
    }
}

/// Delegation thread k of agent X (delegation forms; slot index `w = s + k`): the delegation task
/// makes the blocking outbound call, waits for its answer holding the thread, then completes the
/// turn (answers its caller) and frees the thread.
fn delegator(args: Args, x: Ag, w: u8, p: Peers) {
    loop {
        match recv_msg_block::<Msg>() {
            Msg::Delegate { chain, hop, visited, from } => {
                let y = x.other();
                send_msg(
                    p.adm[ix(y)],
                    Msg::Req { chain, hop: hop + 1, visited: visited | x.bit(), from: Some(Slot { ag: x, w }) },
                );
                let ok = match recv_msg_block::<Msg>() {
                    Msg::Resp { chain: c2, ok } if c2 == chain => ok,
                    m => panic!("delegation thread {}.d{}: unexpected {m:?}", x.name(), w as usize + 1 - args.s),
                };
                reply(&p, from, chain, ok);
                send_msg(p.adm[ix(x)], Msg::Done { w });
            }
            Msg::Stop => return,
            m => panic!("delegation thread {}.d{}: unexpected {m:?}", x.name(), w as usize + 1 - args.s),
        }
    }
}

/// The agent's turn in the start-wait timeout forms: a hop before the chain's last delegates, arms
/// the start-wait timer (always, or by `nondet()` in the `-nd` forms) and waits, holding the slot,
/// for the answer or for `TimedOut`. Returns the turn's `ok`.
fn tmo_turn(args: &Args, x: Ag, w: u8, p: &Peers, chain: u8, hop: u8, visited: u8) -> bool {
    if (hop as usize) + 1 >= args.l {
        return true;
    }
    let y = x.other();
    send_msg(
        p.adm[ix(y)],
        Msg::Req { chain, hop: hop + 1, visited: visited | x.bit(), from: Some(Slot { ag: x, w }) },
    );
    let armed = match args.form {
        Form::TmoKeep { nd: true } | Form::TmoDrop { nd: true } => traceforge::nondet(),
        _ => true,
    };
    if armed {
        send_msg(p.adm[ix(y)], Msg::Cancel { chain, hop: hop + 1 });
    }
    match recv_msg_block::<Msg>() {
        Msg::Resp { chain: c2, ok } if c2 == chain => ok,
        Msg::TimedOut { chain: c2 } if c2 == chain && armed => false,
        m => panic!("executor {}.w{}: unexpected {m:?}", x.name(), w + 1),
    }
}

/// Client i: sends chain i's request to its first agent and waits for the answer.
fn client(args: Args, chain: u8, p: Peers) {
    if args.seq && chain > 1 {
        match recv_msg_block::<Msg>() {
            Msg::Go => {}
            m => panic!("client {chain}: unexpected {m:?}"),
        }
    }
    send_msg(p.adm[ix(origin(chain))], Msg::Req { chain, hop: 0, visited: 0, from: None });
    match recv_msg_block::<Msg>() {
        Msg::Resp { chain: c2, ok } if c2 == chain => {
            if args.form.tmo() {
                cover!(COV_CLIENT_ANSWER);
                // In these forms nothing refuses, so `ok = false` is a timeout's error.
                cover!(COV_CLIENT_ERR, !ok);
            }
        }
        m => panic!("client {chain}: unexpected {m:?}"),
    }
    if args.seq && (chain as usize) < args.c {
        send_msg(p.cli[chain as usize], Msg::Go);
    }
}

/// Every process first reads its peers from main's invisible `Init` (shape of
/// `wiring`, `benchmarks/security-pilot/p3/AT-09/port-rust/src/msgs.rs`): a receive of main's
/// message only. (The Java twin takes the ids from `MpProcess.Pending.tid()` instead.)
fn wiring(main: ThreadId) -> Peers {
    match traceforge::recv_tagged_msg_block_as::<_, Msg>(Visibility::Invisible, move |t, _| t == main) {
        Msg::Init(p) => p,
        m => panic!("expected Init, got {m:?}"),
    }
}

/// Main: spawns every process (admissions, executors, clients), then sends each its peers.
pub fn program(args: Args) {
    let me = thread::current().id();
    let mut hs: Vec<JoinHandle<()>> = Vec::new();
    let mut spawn = |n: String, f: Box<dyn FnOnce() + Send>| -> ThreadId {
        let h = thread::Builder::new().name(n).spawn(f).unwrap();
        let id = h.thread().id();
        hs.push(h);
        id
    };
    let mut adm = Vec::new();
    let mut exe: [Vec<ThreadId>; 2] = [Vec::new(), Vec::new()];
    for x in [Ag::A, Ag::B] {
        adm.push(spawn(x.name().to_string(), Box::new(move || admission(args, x, wiring(me)))));
        for w in 0..slots(&args, x) as u8 {
            let t = spawn(format!("{}.w{}", x.name(), w + 1), Box::new(move || executor(args, x, w, wiring(me))));
            exe[ix(x)].push(t);
        }
        for k in 0..dthreads(&args, x) {
            let w = (slots(&args, x) + k) as u8;
            let t = spawn(format!("{}.d{}", x.name(), k + 1), Box::new(move || delegator(args, x, w, wiring(me))));
            exe[ix(x)].push(t);
        }
    }
    let mut cli = Vec::new();
    for i in 1..=args.c as u8 {
        cli.push(spawn(format!("c{i}"), Box::new(move || client(args, i, wiring(me)))));
    }
    let p = Peers { adm: [adm[0], adm[1]], exe, cli };
    let mut all: Vec<ThreadId> = p.adm.to_vec();
    all.extend(p.exe[0].iter().copied());
    all.extend(p.exe[1].iter().copied());
    all.extend(p.cli.iter().copied());
    for t in all {
        send_msg_as(t, Visibility::Invisible, Msg::Init(p.clone()));
    }
    for h in hs {
        let _ = h.join();
    }
}
