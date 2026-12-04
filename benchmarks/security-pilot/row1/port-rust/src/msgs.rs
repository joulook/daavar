//! Vocabulary of the Rust side of pilot row 1. The visible messages (`DeleteReq`, `DeleteOk`, `Bye`, `Post`,
//! `PostResp`, `Close`, `Verdict`) mirror the Java records of `program/bench/secpilot/row1/Msgs.java` field for
//! field. Every other variant travels between hidden roles only (or invisibly), so its value is never in a word.
use traceforge::thread::ThreadId;

pub const TASK: &str = "t1";
pub const C1: &str = "c1";
pub const C2: &str = "c2";

/// The webhook principal of a configuration (the owner of its URL).
pub fn principal_of(config: &str) -> &'static str {
    if config == C1 { "P1" } else { "P2" }
}

/// User-space vector clock of the notifiers: 0 store (port) / server (spec), 1 handler, 2 drive.
pub type Vc = [u32; 3];

pub fn merge(a: Vc, b: Vc) -> Vc {
    [a[0].max(b[0]), a[1].max(b[1]), a[2].max(b[2])]
}

/// Every process's peers, sent once by main (invisibly) before anything else.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Wiring {
    pub monitor: Option<ThreadId>,
    pub owner: ThreadId,
    pub hook1: ThreadId,
    pub hook2: ThreadId,
    /// spec: the server; port: the handler (the owner's requests)
    pub front: ThreadId,
    /// spec: the server; port: the drive (the agent's events, the POSTs)
    pub poster: ThreadId,
    pub store: Option<ThreadId>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum M {
    Init(Wiring),
    // ---- visible protocol
    DeleteReq { task: String, config: String },
    DeleteOk { task: String, config: String },
    Bye,
    Post { task: String, ev: u32 },
    PostResp,
    Close,
    Verdict(bool),
    // ---- hidden: the executor's events (the drive's execute stream)
    Event(u32),
    // ---- hidden: the port's push-config store (InMemoryPushConfigStore as a process)
    List { vc: Vc },
    /// the listed configurations, in the order the drive sends them
    ListResp { order: Vec<String>, vc: Vc },
    Del { config: String, vc: Vc },
    DelOk { vc: Vc },
    Hold { vc: Vc },
    Release { vc: Vc },
    DriveDone { vc: Vc },
    HandlerDone { vc: Vc },
    // ---- notes (invisible)
    NRevoke { config: String, src: usize, vc: Vc },
    NEffect { config: String, ev: u32, src: usize, vc: Vc },
    NFin { src: usize, vc: Vc },
    NVisFin,
}

/// A process inbox: take the first message (buffered or new) satisfying `pred`, buffering the others.
/// TraceForge receive guards test sender and tag only, so a value-selective receive is written this way
/// (as the prototype adversary's `Inbox`).
pub struct Inbox(pub Vec<M>);

impl Inbox {
    pub fn take(&mut self, pred: impl Fn(&M) -> bool) -> M {
        if let Some(i) = self.0.iter().position(|m| pred(m)) {
            return self.0.remove(i);
        }
        loop {
            let m: M = traceforge::recv_msg_block();
            if pred(&m) {
                return m;
            }
            self.0.push(m);
        }
    }
}

/// Every process starts by reading its wiring: an invisible receive of main's message only (other messages may
/// already be pending).
pub fn wiring(main: ThreadId) -> Wiring {
    match traceforge::recv_tagged_msg_block_as::<_, M>(traceforge::Visibility::Invisible, move |t, _| t == main) {
        M::Init(w) => w,
        m => panic!("expected Init, got {m:?}"),
    }
}
