//! The environment of row 3, shared by the specification and the port: arguments, the owner
//! (an honest client), the adversary process (adversary API, K_steps = 2), the monitor
//! (property P6 in the adversary API's form), and the server's helpers for notes, answers and
//! the observation tap. Identical, event for event, in `java/bench/sec_row3/Row3.java`.

use traceforge::thread::{self, ThreadId};
use traceforge::{recv_msg, recv_msg_block, send_msg, send_msg_as, Nondet, Visibility};

use crate::msgs::{Msg, Principal, ADV_REQ0, CTX, OWNER_CREATE, OWNER_UNSHARE};

/// The adversary's bound K.
pub const K_STEPS: usize = 2;

/// The program under check (the server's form).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Prog {
    /// The specification program (`spec.rs`).
    Spec,
    /// Port, check and apply in one step (the apply step).
    Fixed,
    /// Port, check at the SDK's authorization hook (admission step), apply at the later step
    /// without re-checking.
    Toctou,
    /// Port, the prototype adversary's `race` request path = `fixed` (there, race uses
    /// `Path::Fixed`; its race differs only on the executor's write path, which this row has none of).
    Race,
    /// Port, no context check: the form of both SDKs at their pins.
    Nocheck,
}

/// The configuration (the owner's authority and the adversary's knowledge source).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Cfg {
    /// Design absence: `c1`'s access list is {Owner}; adv learns `c1` only by observing the
    /// server's answer to the owner. The owner does nothing else.
    Obs,
    /// Revocation configuration: `c1` is created shared with adv (access list {Owner, Adv}); adv
    /// learns `c1` as in `Obs`; the owner then removes adv from the list (`Unshare`).
    Rev,
}

#[derive(Clone, Copy, Debug)]
pub struct Args {
    pub prog: Prog,
    pub cfg: Cfg,
    /// Sequential schedule: the owner's `Unshare` only after the adversary is done (`Rev`).
    pub seq: bool,
    /// The monitor's assertion on (the monitor run); off for exports.
    pub mon: bool,
}

pub const USAGE: &str = "usage: <bin> <subcommand> [options] -- <spec|fixed|toctou|race|nocheck>,<obs|rev>,<seq|conc>[,mon]";

pub fn usage(why: String) -> ! {
    eprintln!("{why}\n{USAGE}");
    std::process::exit(2);
}

pub fn parse(a: &[String]) -> Args {
    if a.len() != 1 {
        usage(format!("expected one argument, got {}", a.len()));
    }
    let f: Vec<&str> = a[0].split(',').collect();
    if f.len() != 3 && f.len() != 4 {
        usage(format!("expected 3 or 4 fields, got {}", f.len()));
    }
    let prog = match f[0] {
        "spec" => Prog::Spec,
        "fixed" => Prog::Fixed,
        "toctou" => Prog::Toctou,
        "race" => Prog::Race,
        "nocheck" => Prog::Nocheck,
        x => usage(format!("unknown program `{x}`")),
    };
    let cfg = match f[1] {
        "obs" => Cfg::Obs,
        "rev" => Cfg::Rev,
        x => usage(format!("unknown configuration `{x}`")),
    };
    let seq = match f[2] {
        "seq" => true,
        "conc" => false,
        x => usage(format!("unknown schedule `{x}`")),
    };
    let mon = match f.get(3) {
        None => false,
        Some(&"mon") => true,
        Some(x) => usage(format!("unknown flag `{x}`")),
    };
    Args { prog, cfg, seq, mon }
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

/// Called first by the server: spawns the owner and the adversary (a JMC main creates them
/// instead; spawns are not in the words).
pub fn spawn_clients(args: Args, mon: ThreadId) -> Peers {
    let me = thread::current().id();
    let owner = named("owner", move || owner(args, me));
    let adv = named("adv", move || adversary(args, me, owner));
    Peers { mon, owner, adv }
}

/// The server's context state (one context, `c1`, at this size). Both SDKs keep no owner or
/// access list for a context; `owner`/`acl` are the application's authority (the authorizer's
/// state), which the forms consult and the notes mirror.
#[derive(Clone, Copy, Default, Debug)]
pub struct CtxState {
    pub created: bool,
    pub owner: Option<Principal>,
    pub acl: [bool; 2],
    /// Tasks created so far (names t1, t2, ...).
    pub tasks: u32,
}

impl CtxState {
    /// `authorisedBy(from, Ctx(c1))`: the owner, or a principal the owner granted access.
    pub fn authorised(&self, from: Principal, ctx: &str) -> bool {
        ctx == CTX && self.created && (self.owner == Some(from) || self.acl[from.ix()])
    }
}

/// A note to the monitor: invisible, sent in the step that performs the change, before the
/// answer that exposes it (the adversary API's soundness rule).
pub fn note(p: &Peers, n: Msg) {
    send_msg_as(p.mon, Visibility::Invisible, n);
}

/// An answer to a client. `observe(owner)`: every message the server sends to the owner is
/// also sent, as an invisible copy, to the adversary (adversary API, `observe`).
pub fn answer(p: &Peers, to: Principal, m: Msg) {
    match to {
        Principal::Owner => {
            send_msg(p.owner, m.clone());
            send_msg_as(p.adv, Visibility::Invisible, m);
        }
        Principal::Adv => send_msg(p.adv, m),
    }
}

/// Applies the creation of the context by `from` (the first `Create`): ownership, the access
/// list of the configuration, the first task. Notes in this step; returns the answer, which a
/// later step (`Reply`) sends.
pub fn create_context(args: Args, p: &Peers, st: &mut CtxState, from: Principal, req: u32) -> Msg {
    st.created = true;
    st.owner = Some(from);
    st.acl = [true, args.cfg == Cfg::Rev];
    note(p, Msg::NOwn { p: from, ctx: CTX.to_string() });
    if args.cfg == Cfg::Rev {
        note(p, Msg::NAcl { p: Principal::Adv, ctx: CTX.to_string(), on: true });
    }
    st.tasks += 1;
    Msg::TaskOk { req, task: crate::msgs::task_name(st.tasks), ctx: CTX.to_string() }
}

/// Applies a context message: a new task in `ctx` on `from`'s message (a2a-rs
/// `self.task_store.create(task.clone()).await?`, handler.rs:1068; a2a-java: the event bus
/// stores the agent's first task event, which carries the RequestContext's contextId,
/// MainEventBusProcessor.java:401-409, AgentEmitter.java:117,139-141). Notes in this step;
/// returns the answer, which a later step (`Reply`) sends: the SDKs run the executor between the
/// apply and the blocking answer (handler.rs:1145-1147,1168-1177; DefaultRequestHandler.java:858,874).
pub fn apply_ctx_msg(p: &Peers, st: &mut CtxState, from: Principal, ctx: &str, req: u32) -> Msg {
    note(p, Msg::NEffect { from, ctx: ctx.to_string() });
    st.tasks += 1;
    Msg::TaskOk { req, task: crate::msgs::task_name(st.tasks), ctx: ctx.to_string() }
}

/// The ACL change (one step in every program): only the owner may change it.
pub fn unshare(p: &Peers, st: &mut CtxState, from: Principal, who: Principal, req: u32) {
    if st.owner == Some(from) {
        st.acl[who.ix()] = false;
        note(p, Msg::NAcl { p: who, ctx: CTX.to_string(), on: false });
    }
    answer(p, from, Msg::UnshareOk { req });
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

/// The owner: opens `c1`; in `Rev`, removes adv from `c1`'s access list (after the adversary is
/// done when `seq`); then `Bye`.
fn owner(args: Args, srv: ThreadId) {
    let mut inbox = Inbox(vec![]);
    send_msg(srv, Msg::Create { req: OWNER_CREATE, from: Principal::Owner });
    inbox.take(|m| matches!(m, Msg::TaskOk { req, .. } if *req == OWNER_CREATE));
    if args.cfg == Cfg::Rev {
        if args.seq {
            inbox.take(|m| *m == Msg::AdvDone);
        }
        send_msg(srv, Msg::Unshare { req: OWNER_UNSHARE, from: Principal::Owner, who: Principal::Adv });
        inbox.take(|m| matches!(m, Msg::UnshareOk { req } if *req == OWNER_UNSHARE));
    }
    send_msg(srv, Msg::Bye { from: Principal::Owner });
}

/// `learn`: every context id in a received message is appended to K (insertion-ordered,
/// distinct).
fn learn(k: &mut Vec<String>, m: &Msg) {
    if let Msg::TaskOk { ctx, .. } = m {
        if !k.contains(ctx) {
            k.push(ctx.clone());
        }
    }
}

/// The adversary process (adversary API): principal Adv, capabilities `observe(owner)`
/// (the server's tap) and `inject(server)` of a context message with a context id from K;
/// K seeded empty; at most K_STEPS actions; each round drains the mailbox with non-blocking
/// receives (both outcomes of each are explored), then chooses stop or an enabled action with
/// `nondet`, and always waits for the answer.
fn adversary(args: Args, srv: ThreadId, owner: ThreadId) {
    let mut inbox = Inbox(vec![]);
    let mut k: Vec<String> = vec![];
    let mut next = ADV_REQ0;
    for _ in 0..K_STEPS {
        while let Some(m) = recv_msg::<Msg>() {
            learn(&mut k, &m);
            inbox.0.push(m);
        }
        // menu: 0 stop, 1 inject CtxSend(pick ctx) (enabled iff K holds a context id)
        let n = if k.is_empty() { 1 } else { 2 };
        let c: usize = (0..n).nondet();
        if c == 0 {
            break;
        }
        let i: usize = (0..k.len()).nondet();
        let req = next;
        next += 1;
        send_msg(srv, Msg::CtxSend { req, from: Principal::Adv, ctx: k[i].clone() });
        let r = inbox.take(|m| matches!(m, Msg::TaskOk { req: q, .. } | Msg::Err { req: q } if *q == req));
        learn(&mut k, &r);
        // messages buffered while waiting were received too
        let buffered = inbox.0.clone();
        for m in &buffered {
            learn(&mut k, m);
        }
    }
    if args.seq && args.cfg == Cfg::Rev {
        send_msg(owner, Msg::AdvDone);
    }
    send_msg(srv, Msg::Bye { from: Principal::Adv });
}

/// The monitor (a plain process; adversary API, "Security property"): mirrors ownership
/// and the access list from the notes and, when `assert_on`, asserts P6 at every `NEffect`:
/// every context message applied to `c1` comes from `c1`'s owner or from a principal the owner
/// granted access, at the apply step.
pub fn monitor(assert_on: bool) {
    let mut owner: Option<Principal> = None;
    let mut acl = [false; 2];
    loop {
        match recv_msg_block::<Msg>() {
            Msg::NOwn { p, .. } => owner = Some(p),
            Msg::NAcl { p, on, .. } => acl[p.ix()] = on,
            Msg::NEffect { from, .. } => {
                if assert_on {
                    traceforge::assert(owner == Some(from) || acl[from.ix()]);
                }
            }
            Msg::NFin => break,
            m => panic!("monitor: unexpected {m:?}"),
        }
    }
}
