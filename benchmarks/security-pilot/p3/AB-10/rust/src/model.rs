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

use std::collections::VecDeque;

use traceforge::thread::{self, JoinHandle, ThreadId};
use traceforge::{recv_msg_block, send_msg, send_msg_as, Visibility};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Form {
    Spec,
    Rs,
    Sdk,
    Visited,
    Depth,
    VisitedExec,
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
    "usage: <bin> <subcommand> [options] -- <spec|rs|sdk|visited|depth|visited-exec>,s<k>,c<n>,L<l>,<seq|conc>";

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
}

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

fn reply(p: &Peers, to: Option<Slot>, chain: u8, ok: bool) {
    let t = match to {
        None => p.cli[chain as usize - 1],
        Some(Slot { ag, w }) => p.exe[ix(ag)][w as usize],
    };
    send_msg(t, Msg::Resp { chain, ok });
}

/// The admission process of agent X (handler + executor queue).
fn admission(args: Args, x: Ag, p: Peers) {
    let n = slots(&args, x);
    let mut idle = vec![true; n];
    let mut queue: VecDeque<Msg> = VecDeque::new();
    let mut handled = 0;
    let total = jobs(&args, x);
    while handled < total {
        match recv_msg_block::<Msg>() {
            Msg::Req { chain, hop, visited, from } => {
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
            Msg::Done { w } => {
                handled += 1;
                match queue.pop_front() {
                    Some(run) => send_msg(p.exe[ix(x)][w as usize], run),
                    None => idle[w as usize] = true,
                }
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
        Msg::Resp { chain: c2, .. } if c2 == chain => {}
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
