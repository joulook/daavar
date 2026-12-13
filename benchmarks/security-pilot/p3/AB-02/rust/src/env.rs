//! The environment of row AB-02, identical for every client form (spec side and impl side):
//! arguments, the ghost-bit process state, the trust anchor (also A's honest JWKS host), the
//! adversary's key host, A's operator (revokes KA), the adversary (inject with K = 2), the user
//! (visible sink of the client's results) and the monitor (P-anchor, P-rev).
//!
//! Copied from P3 row AB-06 (`benchmarks/security-pilot/p3/AB-06/rust/src/env.rs`, Daavar main
//! e1c755e): `parse`/`usage`/`named`, `Inbox`, the adversary's shape (menu by `nondet`, K steps,
//! always waits), the `seq` schedule by a harness message. Changed: the requests (signed cards and
//! key fetches), the ghost bit, the monitor and its visible verdict (pilot row 1's `verdict` mode,
//! `benchmarks/security-pilot/row1/port-rust/src/main.rs`, Daavar main e1c755e).

use traceforge::thread::{self, ThreadId};
use traceforge::{recv_msg_block, recv_msg_block_as, send_msg, send_msg_as, Nondet, Visibility};

use crate::msgs::{Host, Ids, KSt, Key, Msg, Who, ANCHOR_KEYS};

/// The adversary's bound K.
pub const K_STEPS: usize = 2;

/// The verifying client's form (`client.rs`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Form {
    /// Specification program of §8.4.3 as written: step 2 retrieves the key by `kid` and `jku`
    /// or from the trusted key store (a `nondet` choice per card); revocation state from the trust
    /// anchor, fetched after the card's receipt (readings R1-R4 in `client.rs`).
    Spec,
    /// Specification program with our strengthening: the trusted key store only.
    SpecAnchor,
    /// Hypothetical client design (ours): key from the trust anchor at each
    /// verification (same code path as `SpecAnchor`; the "fixed" form).
    Anchor,
    /// Hypothetical client design (ours): key from the host the card's `jku`
    /// names (no trust anchor, no revocation source).
    Jku,
    /// Hypothetical client design (ours): trust anchor with a key cache initialised (one fetch of KA) before the client
    /// processes any card; a cached entry is used without a new fetch (see `client.rs`).
    Cache,
    /// Non-vacuity probe: `Anchor` that treats a Revoked answer as Valid.
    Probe,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Flag {
    /// Exports: monitor passive, invisible.
    Plain,
    /// Exports: monitor visible, `Verdict` at the end (assertions off).
    Verdict,
    /// Monitor run: assert P-anchor.
    Anc,
    /// Monitor run: assert P-rev.
    Rev,
}

#[derive(Clone, Copy, Debug)]
pub struct Args {
    pub form: Form,
    /// `seq`: the revocation is complete before the client and the adversary start.
    pub seq: bool,
    pub flag: Flag,
    /// `nowait`: the adversary never waits for the client's `Done` after a card (the wait choice
    /// of the adversary model, fixed to "no"); default: it always waits. There is no per-action
    /// wait choice.
    pub nowait: bool,
}

pub const USAGE: &str =
    "usage: <bin> <subcommand> [options] -- <spec|spec-anchor|anchor|jku|cache|probe>,<seq|conc>[,plain|verdict|anc|rev][,nowait]";

pub fn usage(why: String) -> ! {
    eprintln!("{why}\n{USAGE}");
    std::process::exit(2);
}

pub fn parse(a: &[String]) -> Args {
    if a.len() != 1 {
        usage(format!("expected one argument, got {}", a.len()));
    }
    let f: Vec<&str> = a[0].split(',').collect();
    let nowait = f.last() == Some(&"nowait");
    let f: Vec<&str> = if nowait { f[..f.len() - 1].to_vec() } else { f };
    if f.len() != 2 && f.len() != 3 {
        usage(format!("expected 2 or 3 fields (plus optional `nowait`), got {}", f.len()));
    }
    let form = match f[0] {
        "spec" => Form::Spec,
        "spec-anchor" => Form::SpecAnchor,
        "anchor" => Form::Anchor,
        "jku" => Form::Jku,
        "cache" => Form::Cache,
        "probe" => Form::Probe,
        x => usage(format!("unknown form `{x}`")),
    };
    let seq = match f[1] {
        "seq" => true,
        "conc" => false,
        x => usage(format!("unknown schedule `{x}`")),
    };
    let flag = match f.get(2) {
        None | Some(&"plain") => Flag::Plain,
        Some(&"verdict") => Flag::Verdict,
        Some(&"anc") => Flag::Anc,
        Some(&"rev") => Flag::Rev,
        Some(x) => usage(format!("unknown flag `{x}`")),
    };
    Args { form, seq, flag, nowait }
}

pub fn named<F: FnOnce() + Send + 'static>(n: &str, f: F) -> ThreadId {
    thread::Builder::new().name(n.to_string()).spawn(f).unwrap().thread().id()
}

/// The ghost bit of a message (false for messages that carry none).
pub fn ghost(m: &Msg) -> bool {
    match m {
        Msg::Card { g, .. }
        | Msg::Done { g, .. }
        | Msg::Fetch { g, .. }
        | Msg::KeyIs { g, .. }
        | Msg::Revoke { g }
        | Msg::Revoked { g }
        | Msg::Go { g }
        | Msg::Bye { g }
        | Msg::NAccept { g, .. } => *g,
        _ => false,
    }
}

/// A process's receive state: buffered inbox and ghost bit. The bit is ORed when a message is
/// consumed (returned by `take`/`next`), not when it is received into the buffer: "in the causal
/// past" here means in the past of the messages the process has read, so an unread buffered message
/// (e.g. the adversary's `Bye` arriving while the client waits for a key) does not count.
pub struct Proc {
    pub buf: Vec<Msg>,
    pub g: bool,
}
impl Proc {
    pub fn new() -> Self {
        Proc { buf: vec![], g: false }
    }
    fn recv(&mut self) -> Msg {
        recv_msg_block::<Msg>()
    }
    fn consume(&mut self, m: Msg) -> Msg {
        self.g |= ghost(&m);
        m
    }
    /// The next message: the oldest buffered one, else a blocking receive.
    pub fn next(&mut self) -> Msg {
        let m = if !self.buf.is_empty() { self.buf.remove(0) } else { self.recv() };
        self.consume(m)
    }
    /// Blocking receive of the first message satisfying `pred`, keeping the others buffered.
    pub fn take(&mut self, pred: impl Fn(&Msg) -> bool) -> Msg {
        if let Some(i) = self.buf.iter().position(&pred) {
            let m = self.buf.remove(i);
            return self.consume(m);
        }
        loop {
            let m = self.recv();
            if pred(&m) {
                return self.consume(m);
            }
            self.buf.push(m);
        }
    }
    /// The wiring message (first message of every hidden process).
    pub fn wire(&mut self) -> Ids {
        match self.take(|m| matches!(m, Msg::Wire(_))) {
            Msg::Wire(w) => w,
            _ => unreachable!(),
        }
    }
    /// Retrieve `kid` from `host`; returns its answer.
    pub fn fetch(&mut self, host: ThreadId, from: Who, kid: Key) -> KSt {
        send_msg(host, Msg::Fetch { kid, from, g: self.g });
        match self.take(|m| matches!(m, Msg::KeyIs { kid: k, .. } if *k == kid)) {
            Msg::KeyIs { st, .. } => st,
            _ => unreachable!(),
        }
    }
}

/// The trust anchor: the client's trusted key store {KA} with A's revocation list, and also A's
/// honest JWKS endpoint (`HostA`), which removes KA at revocation. Answers by role; ends after the
/// `Bye` of owner, client and adversary.
pub fn anchor() {
    let mut p = Proc::new();
    let w = p.wire();
    let (client, adv, owner) = (w.client, w.adv, w.owner);
    let mut revoked = false;
    let mut byes = 0;
    while byes < 3 {
        match p.next() {
            Msg::Fetch { kid, from, .. } => {
                let st = if ANCHOR_KEYS.contains(&kid) {
                    if revoked { KSt::Revoked } else { KSt::Valid }
                } else {
                    KSt::Unknown
                };
                let to = if from == Who::Client { client } else { adv };
                send_msg(to, Msg::KeyIs { kid, st, g: p.g });
            }
            Msg::Revoke { .. } => {
                revoked = true;
                p.g = true; // the revocation event itself
                send_msg(owner, Msg::Revoked { g: p.g });
            }
            Msg::Bye { .. } => byes += 1,
            m => panic!("anchor: unexpected {m:?}"),
        }
    }
}

/// The adversary's key host (`HostX`): serves KX and the stolen copy of KA as valid. Ends after
/// the client's `Bye`.
pub fn xhost() {
    let mut p = Proc::new();
    let client = p.wire().client;
    loop {
        match p.next() {
            Msg::Fetch { kid, .. } => send_msg(client, Msg::KeyIs { kid, st: KSt::Valid, g: p.g }),
            Msg::Bye { .. } => break,
            m => panic!("xhost: unexpected {m:?}"),
        }
    }
}

/// A's operator: revokes KA at the anchor, waits for the answer; `seq`: then releases client and
/// adversary.
pub fn owner(args: Args) {
    let mut p = Proc::new();
    let w = p.wire();
    let (anchor, client, adv) = (w.anchor, w.client, w.adv);
    send_msg(anchor, Msg::Revoke { g: p.g });
    p.take(|m| matches!(m, Msg::Revoked { .. }));
    if args.seq {
        send_msg(client, Msg::Go { g: p.g });
        send_msg(adv, Msg::Go { g: p.g });
    }
    send_msg(anchor, Msg::Bye { g: p.g });
}

/// The adversary (inject; a second principal; K = 2; waits for each `Done` unless `nowait`). Knowledge: KX and a stolen
/// copy of KA, its host HostX. Menu: c1 a card signed with KX naming `kid = KX, jku = HostX`
/// (the attack the row is about); c2 a card signed with stolen KA naming `kid = KA, jku = HostA`;
/// c3 a card signed with stolen KA naming `jku = HostX`; c4 a status query of KA at the anchor
/// (the public revocation state; learning it puts the revocation in the adversary's causal past).
pub fn adversary(args: Args) {
    let mut p = Proc::new();
    let w = p.wire();
    let (client, anchor) = (w.client, w.anchor);
    if args.seq {
        p.take(|m| matches!(m, Msg::Go { .. }));
    }
    let mut req = 1;
    for _ in 0..K_STEPS {
        let c: usize = (0..5).nondet();
        let card = |kid, jku, sig, g| Msg::Card { req, kid, jku, sig, g };
        match c {
            0 => break,
            1 => send_msg(client, card(Key::KX, Host::HostX, Key::KX, p.g)),
            2 => send_msg(client, card(Key::KA, Host::HostA, Key::KA, p.g)),
            3 => send_msg(client, card(Key::KA, Host::HostX, Key::KA, p.g)),
            _ => {
                p.fetch(anchor, Who::Adv, Key::KA);
                continue;
            }
        }
        let r = req;
        if !args.nowait {
            p.take(|m| matches!(m, Msg::Done { req: q, .. } if *q == r));
        }
        req += 1;
    }
    send_msg(client, Msg::Bye { g: p.g });
    send_msg(anchor, Msg::Bye { g: p.g });
}

/// The client's caller (visible): receives one `Result` per card until the client's `End`.
pub fn user() {
    loop {
        match recv_msg_block::<Msg>() {
            Msg::Result { .. } => {}
            Msg::End => break,
            m => panic!("user: unexpected {m:?}"),
        }
    }
}

/// The monitor (a plain process; the client is the only notifier, so P2P/fifo needs no clocks).
/// - P-anchor (`anc`; ours): an accepted card's key is in the configured
///   trust anchor.
/// - P-rev (`rev`; A2A v1.0.0 §8.4.3 "Expired or revoked keys MUST NOT be used for verification"):
///   no card is accepted under KA when the revocation of KA is in the accepting step's causal past
///   (the note's ghost bit). A revocation concurrent with the acceptance is not a violation.
/// `verdict`: at the end, `Verdict{anc, rev}` to itself (visible). Notes are received invisibly
/// (the monitor receives notes invisibly), so in
/// `verdict` mode its word is the verdict only.
pub fn monitor(args: Args) {
    let (mut anc, mut rev) = (true, true);
    loop {
        match recv_msg_block_as::<Msg>(Visibility::Invisible) {
            Msg::NAccept { key, g } => {
                let a = ANCHOR_KEYS.contains(&key);
                let r = !(key == Key::KA && g);
                if args.flag == Flag::Anc {
                    traceforge::assert(a);
                }
                if args.flag == Flag::Rev {
                    traceforge::assert(r);
                }
                anc &= a;
                rev &= r;
            }
            Msg::NFin => break,
            m => panic!("monitor: unexpected {m:?}"),
        }
    }
    if args.flag == Flag::Verdict {
        send_msg(thread::current().id(), Msg::Verdict { anc, rev });
        let _ = recv_msg_block::<Msg>();
    }
}

/// A note to the monitor: invisible, sent in the step that accepts, before the `Result`.
pub fn note(mon: ThreadId, n: Msg) {
    send_msg_as(mon, Visibility::Invisible, n);
}
