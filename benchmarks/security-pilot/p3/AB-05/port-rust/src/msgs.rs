//! Vocabulary of the Rust side of P3 AB-05, adapted from P3 AT-09's port-rust/src/msgs.rs (payloads: artifact
//! chunks and parts codes; notes: AB-05's). The visible messages (`Subscribe`, `TaskItem`, `SubErr`, `Item`, `End`,
//! `Bye`, `Verdict`) mirror the Java records of `program/bench/secp3/ab05/Msgs.java` field for field. Every other
//! variant travels between hidden roles only (or invisibly), so its value is never in a word.
//!
//! Parts codes (as Msgs.java): the parts of artifact a1 in order as decimal digits; 0 = no a1.
use traceforge::thread::ThreadId;

pub const TASK: &str = "t1";

/// Parts code `code` with part `p` appended.
pub fn append(code: u64, p: u32) -> u64 {
    code * 10 + p as u64
}

/// The client's artifact rule (harness, the same function as Msgs.appendArtifact: a2a-java's
/// Utils.appendArtifactToTask, Utils.java:116-182 at 3f321f1c, restricted to a1): append = false replaces or adds
/// (a1 = [ev]); append = true appends, or is ignored when there is no a1. a2a-rs has no client-side assembly; the
/// observer is the same client on every side and in both tools.
pub fn client_apply(code: u64, ev: u32, app: bool) -> u64 {
    if !app {
        ev as u64
    } else if code == 0 {
        0
    } else {
        append(code, ev)
    }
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
    pub agent: ThreadId,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum M {
    Init(Wiring),
    // ---- visible protocol
    Subscribe { req: u32, task: String },
    TaskItem { req: u32, task: String, parts: u64, fin: bool },
    SubErr { req: u32 },
    Item { req: u32, ev: u32, append: bool },
    End { req: u32 },
    Bye,
    Verdict(bool),
    // ---- hidden: the executor's events
    Event { ev: u32, append: bool },
    // ---- hidden: the port
    Get,
    Stored { parts: u64, fin: bool },
    /// save_task of the task the drive applied the event to (h:641-642 -> h:394 -> ims:92-116)
    Save { parts: u64 },
    Saved,
    /// `active.publish(Ok(&event), updated_task)` (h:657)
    Publish { ev: u32, append: bool, parts: u64 },
    Published,
    /// `self.sender.subscribe()` (h:68) on the registered execution, if any
    SubRecv { req: u32 },
    SubOk { present: bool },
    /// `self.state.read()` (h:69-70): the snapshot and its sequence
    ReadState { req: u32 },
    State { present: bool, parts: u64, fin: bool, seq: u32 },
    /// the end of the registry's read lock of `ExecutionManager::subscribe` (h:175)
    SubEnd,
    Finish,
    DriveDone,
    HandlerDone,
    // ---- notes (invisible)
    NSent { ev: u32, src: usize },
    NAssembled { id: u32, parts: u64, src: usize },
    NFin { src: usize },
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
