//! Vocabulary of P3 row AT-10, A2A cancel form (one message type: a TraceForge receive of another type panics).
//! Helpers `Inbox`, `recv_req` copied from p3/AT-02 port-rust/src/msgs.rs (itself from
//! pilot row 1), unchanged.
//!
//! Visible roles: `client` (the adversary), `reader` (the client's open task stream), `hook` (the client's push
//! webhook). Join keys are the messages these three send or receive: `CancelReq`, `CancelOk`, `CancelErr`,
//! `Release`, `Bye` (client); `Item`, `ItemErr` (reader); `Push` (received by the hook), `PushOk` (sent by the hook).
use traceforge::thread::ThreadId;

/// Task states of the scenario (A2A TaskState; terminal as a2a-rs `is_terminal` / a2a-java `isFinal`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum St {
    Working,
    Completed,
    Canceled,
    Failed,
}

impl St {
    pub fn terminal(self) -> bool {
        matches!(self, St::Completed | St::Canceled | St::Failed)
    }
}

/// A task event as the client sees it (StreamResponse kinds of the scenario).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Ev {
    /// TaskArtifactUpdateEvent (non-terminal)
    Artifact,
    /// TaskStatusUpdateEvent with state s
    Status(St),
}

impl Ev {
    pub fn terminal(self) -> bool {
        matches!(self, Ev::Status(s) if s.terminal())
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum M {
    /// a request to a hidden server process (store, manager, monitor) with its reply address
    Req(ThreadId, Box<M>),
    // ---- visible: client <-> server front (spec: server; ports: the cancel handler)
    CancelReq,
    CancelOk(St),
    CancelErr,
    /// the scenario is over (client -> server front)
    Bye,
    // ---- visible: client -> executor (the adversary's delay capability: the executor's next events wait for it)
    Release,
    // ---- visible: the task stream to `reader`
    Item(Ev),
    ItemErr,
    // ---- visible: push notification POST to `hook`, and its 200 (the hook's reply to the relay, which answers
    // the pushing process)
    Push(Ev),
    PushOk,
    // ---- hidden: executor -> its sink (spec: server; a2a-rs: drive; a2a-java: the event bus processor)
    Emit(Ev),
    /// the executor has returned (after its last Emit; same link, so fifo puts it last)
    AgentDone,
    // ---- hidden: task store
    SGet,
    SGetResp(St),
    /// a2a-rs `update(task)` with the task's state (ts:92-117)
    SUpdate(St),
    /// a2a-java TaskManager.process of one event (TM:97-156: status checked, artifact unchecked)
    SProcess(Ev),
    SUpdateResp(bool),
    SBeginCancel,
    SBeginCancelResp(Option<St>),
    SEnd,
    // ---- hidden: a2a-rs execution manager / ActiveExecution
    XIsTerm,
    XIsTermResp(bool),
    XPublish { ev: Option<Ev>, snap: Option<St> },
    XPublishResp,
    XFinish,
    XFinishResp,
    XGet,
    XGetResp(bool),
    /// portfix (rs): the push gate (tokio Mutex)
    XLock,
    XLockResp,
    XUnlock,
    /// portfix (rs): the push gate's flag
    XIsCanceled,
    XSetCanceled,
    XCanceledResp(bool),
    XEnd,
    // ---- hidden: a2a-java processor, pusher, cancel tap
    Tap,
    /// the children snapshot: the cancel's tap, if added
    Tapped(Option<ThreadId>),
    /// fixed (b): the push chain has POSTed the CANCELED job
    PushedCanceled,
    /// the cancel handler has ended (it answered `Bye`)
    CDone,
    /// a push job handed to the push executor chain (MEBP:475-505)
    Job(Ev),
    PEnd,
    HookEnd,
    // ---- notes to the monitor (monitor runs only)
    NRevoke,
    /// a push notification written (the POST, or for a2a-java its hand-off to the push chain)
    NWrite(Ev),
    /// an item handed to the client's task stream (an error item: `NItemErr`)
    NItem(Ev),
    NItemErr,
    NFin,
}

/// A process inbox: take the first message (buffered or new) satisfying `pred`, buffering the others.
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

/// A hidden server's receive: the request and its reply address (`None` for a message sent without `Req`).
pub fn recv_req() -> (Option<ThreadId>, M) {
    match traceforge::recv_msg_block::<M>() {
        M::Req(from, m) => (Some(from), *m),
        m => (None, m),
    }
}

/// A call to a hidden server: send the request, take the first reply satisfying `is_resp`.
pub fn call(to: ThreadId, inbox: &mut Inbox, req: M, is_resp: impl Fn(&M) -> bool) -> M {
    traceforge::send_msg(to, M::Req(traceforge::thread::current().id(), Box::new(req)));
    inbox.take(is_resp)
}

/// The program's arguments.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Args {
    /// the adversary's bound K
    pub k: u32,
    /// monitor run (notes on, the monitor asserts)
    pub mon: bool,
    /// the channels the monitor asserts on: (push, stream); `monp` / `mons` restrict it to one
    pub chans: (bool, bool),
    /// a2a-java: note the push write at the processor's hand-off instead of the POST
    pub handoff: bool,
    /// the monitor checks P' (the CANCELED status exempt) instead of P
    pub excan: bool,
    /// rsfix: the push write point is the admission under the gate instead of the POST
    pub admit: bool,
}
