//! Vocabulary of the Rust side of P3 AT-09. The visible messages (`Subscribe`, `TaskItem`, `SubErr`, `Item`, `End`,
//! `Bye`, `Verdict`) mirror the Java records of `program/bench/secp3/at09/Msgs.java` field for field. Every other
//! variant travels between hidden roles only (or invisibly), so its value is never in a word.
use traceforge::thread::ThreadId;

pub const TASK: &str = "t1";

/// The bit of event `ev` in an event mask.
pub fn bit(ev: u32) -> u32 {
    1 << (ev - 1)
}

/// Tag of hidden harness ends that a process may defer (`Finish`, `DriveDone`); every other hidden message is tag 1.
pub const T_END: u32 = 2;
pub const T_MSG: u32 = 1;
/// Tag of a subscribe's answer (`TaskItem`, `SubErr`) to the observer, so that the observer takes it before stream
/// items that may already be pending (the Java observer's value guard).
pub const T_REPLY: u32 = 3;

/// The answer to a subscribe, to the observer.
pub fn reply(to: ThreadId, m: M) {
    traceforge::send_tagged_msg(to, T_REPLY, m);
}

/// Every process's peers, sent once by main (invisibly) before anything else.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Wiring {
    pub monitor: Option<ThreadId>,
    pub observer: ThreadId,
    /// spec: the server; port: the handler (the observer's requests)
    pub front: ThreadId,
    /// spec: the server; port: the drive (the agent's events)
    pub sink: ThreadId,
    /// port only
    pub tstore: Option<ThreadId>,
    pub active: Option<ThreadId>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum M {
    Init(Wiring),
    // ---- visible protocol
    Subscribe { req: u32, task: String },
    TaskItem { req: u32, task: String, events: u32, fin: bool },
    SubErr { req: u32 },
    Item { req: u32, ev: u32, fin: bool },
    End { req: u32 },
    Bye,
    Verdict(bool),
    // ---- hidden: the executor's events
    Event { ev: u32, fin: bool },
    // ---- hidden: the port
    Get,
    Stored { events: u32, fin: bool },
    Save { ev: u32, fin: bool },
    Saved,
    Publish { ev: u32, fin: bool },
    Published,
    /// `self.sender.subscribe()` (h:68) on the registered execution, if any
    SubRecv { req: u32 },
    SubOk { present: bool },
    /// `self.state.read()` (h:69-70): the snapshot and its sequence
    ReadState { req: u32 },
    State { present: bool, events: u32, fin: bool, seq: u32 },
    /// the end of the registry's read lock of `ExecutionManager::subscribe` (h:175)
    SubEnd,
    Finish,
    DriveDone,
    HandlerDone,
    // ---- notes (invisible)
    NCommit { ev: u32, src: usize },
    NSnap { req: u32, events: u32, src: usize },
    NRefused { req: u32, src: usize },
    NDeliver { req: u32, ev: u32, src: usize },
    NFin { src: usize },
    NVisFin,
}

/// Every process starts by reading its wiring: an invisible receive of main's message only.
pub fn wiring(main: ThreadId) -> Wiring {
    match traceforge::recv_tagged_msg_block_as::<_, M>(traceforge::Visibility::Invisible, move |t, _| t == main) {
        M::Init(w) => w,
        m => panic!("expected Init, got {m:?}"),
    }
}

/// A blocking receive of the next message from `from` (FIFO per sender).
pub fn recv_from(from: ThreadId) -> M {
    traceforge::recv_tagged_msg_block::<_, M>(move |t, _| t == from)
}

/// A hidden send with the default tag.
pub fn hsend(to: ThreadId, m: M) {
    traceforge::send_tagged_msg(to, T_MSG, m);
}
