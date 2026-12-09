//! The environment of row AB-06, shared by the specification and the port: arguments, the owner
//! (an honest client), the adversary (second authorised principal, K = 2), the monitor (property
//! P4 of the adversary note, and the `term` strengthening), and the server's helpers. Identical,
//! event for event, in `java/bench/secp3/ab06/Ab06.java`, except for the forms `wait` and `bounded`
//! (Rust only), whose clients tag their `Answer`.
//!
//! Copied from pilot row 3 (`benchmarks/security-pilot/row3/rust/src/env.rs`, Daavar main 9af88e0):
//! `parse`/`usage`/`named`, `Peers`, `note`, `Inbox`, the shape of `owner` (sequential schedule via
//! `AdvDone`) and of `adversary` (menu by `nondet`, K steps, always waits). Changed: the requests
//! (answers to the pending input, the prototype adversary's configuration D),
//! no `observe` (the adversary is seeded with the task id, as config D's delegation), the monitor.

use traceforge::thread::{self, ThreadId};
use traceforge::{recv_msg_block, send_msg, send_msg_as, send_tagged_msg, Nondet, Visibility};

use crate::msgs::{Msg, Principal, ADV_REQ0, OWNER_REQ, TAG_ANSWER};

/// The adversary's bound K.
pub const K_STEPS: usize = 2;

/// The program under check (the server's form).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Prog {
    /// The specification program (`spec.rs`).
    Spec,
    /// The specification program with the single-answer rule added (`spec.rs`, "The amended program").
    SpecFix,
    /// The amended program with the read of the task at the receipt of each message (`spec.rs`).
    SpecFixRcv,
    /// a2a-rs port, the form at the pin: terminal check at admission, in-progress guard at start.
    Sdk,
    /// a2a-rs port, hardened: guard and re-check of the stored question in the start step.
    Fixed,
    /// a2a-rs port without the terminal check and the guard (the monitor's non-vacuity probe).
    Nocheck,
    /// a2a-rs port, a2aproject/a2a-rs#620 at 5b1c23e: a reply to a turn that asked for input waits,
    /// without bound, for the turn to end its stream (port.rs, "The reply wait").
    Wait,
    /// a2a-rs port, a2aproject/a2a-rs#620 with the bounded grace: the wait ends at the grace's deadline.
    Bounded,
}

impl Prog {
    /// The forms of the reply wait (port.rs, "The reply wait").
    pub fn waits(self) -> bool {
        matches!(self, Prog::Wait | Prog::Bounded)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Args {
    pub prog: Prog,
    /// Sequential schedule: the owner answers only after the adversary is done.
    pub seq: bool,
    /// P4 assertion on (monitor run).
    pub mon: bool,
    /// `term` assertion on (monitor run of the strengthening).
    pub term: bool,
}

pub const USAGE: &str = "usage: <bin> <subcommand> [options] -- <spec|specfix|specfix-rcv|sdk|fixed|nocheck|wait|bounded>,<seq|conc>[,mon|term]";

pub fn usage(why: String) -> ! {
    eprintln!("{why}\n{USAGE}");
    std::process::exit(2);
}

pub fn parse(a: &[String]) -> Args {
    if a.len() != 1 {
        usage(format!("expected one argument, got {}", a.len()));
    }
    let f: Vec<&str> = a[0].split(',').collect();
    if f.len() != 2 && f.len() != 3 {
        usage(format!("expected 2 or 3 fields, got {}", f.len()));
    }
    let prog = match f[0] {
        "spec" => Prog::Spec,
        "specfix" => Prog::SpecFix,
        "specfix-rcv" => Prog::SpecFixRcv,
        "sdk" => Prog::Sdk,
        "fixed" => Prog::Fixed,
        "nocheck" => Prog::Nocheck,
        "wait" => Prog::Wait,
        "bounded" => Prog::Bounded,
        x => usage(format!("unknown program `{x}`")),
    };
    let seq = match f[1] {
        "seq" => true,
        "conc" => false,
        x => usage(format!("unknown schedule `{x}`")),
    };
    let (mon, term) = match f.get(2) {
        None => (false, false),
        Some(&"mon") => (true, false),
        Some(&"term") => (false, true),
        Some(x) => usage(format!("unknown flag `{x}`")),
    };
    Args { prog, seq, mon, term }
}

pub fn named<F: FnOnce() + Send + 'static>(n: &str, f: F) -> ThreadId {
    thread::Builder::new().name(n.to_string()).spawn(f).unwrap().thread().id()
}

/// The processes a server talks to.
#[derive(Clone, Copy)]
pub struct Peers {
    pub mon: ThreadId,
    pub owner: ThreadId,
    pub adv: ThreadId,
}

/// Called first by the server: spawns the owner and the adversary.
pub fn spawn_clients(args: Args, mon: ThreadId) -> Peers {
    let me = thread::current().id();
    let owner = named("owner", move || owner(args, me));
    let adv = named("adv", move || adversary(args, me, owner));
    Peers { mon, owner, adv }
}

/// A note to the monitor: invisible, sent in the step that performs the change, before the
/// answer that exposes it (the adversary note's soundness rule).
pub fn note(p: &Peers, n: Msg) {
    send_msg_as(p.mon, Visibility::Invisible, n);
}

/// An answer to a client.
pub fn answer(p: &Peers, to: Principal, m: Msg) {
    match to {
        Principal::Owner => send_msg(p.owner, m),
        Principal::Adv => send_msg(p.adv, m),
    }
}

/// A client's `Answer`: tagged `TAG_ANSWER` for the forms of the reply wait (their admission lock
/// gates it), untagged otherwise (every other form's execution unchanged).
fn send_answer(args: Args, srv: ThreadId, m: Msg) {
    if args.prog.waits() {
        send_tagged_msg(srv, TAG_ANSWER, m);
    } else {
        send_msg(srv, m);
    }
}

/// A buffered inbox (blocking receive of the first message satisfying `pred`, keeping others).
pub struct Inbox(pub Vec<Msg>);
impl Inbox {
    pub fn take(&mut self, pred: impl Fn(&Msg) -> bool) -> Msg {
        if let Some(i) = self.0.iter().position(&pred) {
            return self.0.remove(i);
        }
        loop {
            let m = recv_msg_block::<Msg>();
            if pred(&m) {
                return m;
            }
            self.0.push(m);
        }
    }
}

fn replied(req: u32) -> impl Fn(&Msg) -> bool {
    move |m| matches!(m, Msg::TaskOk { req: q, .. } | Msg::Err { req: q } if *q == req)
}

/// The owner: answers the pending input once (after the adversary is done when `seq`), waits
/// for the answer, then `Bye`.
fn owner(args: Args, srv: ThreadId) {
    let mut inbox = Inbox(vec![]);
    if args.seq {
        inbox.take(|m| *m == Msg::AdvDone);
    }
    send_answer(args, srv, Msg::Answer { req: OWNER_REQ, from: Principal::Owner });
    inbox.take(replied(OWNER_REQ));
    send_msg(srv, Msg::Bye { from: Principal::Owner });
}

/// The adversary (the prototype adversary's configuration D): principal Adv, authorised to
/// answer `t1`'s pending input (seeded with the task id); at most K_STEPS actions, each chosen by `nondet` from {stop, answer}; always
/// waits for the answer.
fn adversary(args: Args, srv: ThreadId, owner: ThreadId) {
    let mut inbox = Inbox(vec![]);
    let mut next = ADV_REQ0;
    for _ in 0..K_STEPS {
        let c: usize = (0..2).nondet();
        if c == 0 {
            break;
        }
        let req = next;
        next += 1;
        send_answer(args, srv, Msg::Answer { req, from: Principal::Adv });
        inbox.take(replied(req));
    }
    if args.seq {
        send_msg(owner, Msg::AdvDone);
    }
    send_msg(srv, Msg::Bye { from: Principal::Adv });
}

/// The monitor (a plain process): mirrors the stored status from `NState` (initially question 1
/// pending) and the consumed questions from `NApply`.
/// - P4 (`mon`; the prototype adversary's P4 with the catalogue row's "only against the current task revision"):
///   at `NApply{q}`, `q` is a question (not 0), it is the pending one now, and it was not consumed;
///   then it is consumed.
/// - `term` (ours, a strengthening): at `NState{q}`, a stored terminal state (`0`: COMPLETED, or the
///   spec's FAILED of R2) is never followed by INPUT_REQUIRED.
pub fn monitor(args: Args) {
    let mut pending: u32 = 1;
    let mut consumed: Vec<u32> = vec![];
    loop {
        match recv_msg_block::<Msg>() {
            Msg::NApply { q, .. } => {
                if args.mon {
                    traceforge::assert(q != 0 && pending == q && !consumed.contains(&q));
                }
                consumed.push(q);
            }
            Msg::NState { q } => {
                if args.term {
                    traceforge::assert(!(pending == 0 && q != 0));
                }
                pending = q;
            }
            Msg::NFin => break,
            m => panic!("monitor: unexpected {m:?}"),
        }
    }
}
