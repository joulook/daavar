//! Vocabulary of P3 row AT-02 (Rust side). Visible messages (between the visible roles `owner`, `client` and the
//! hidden fronts `canceler`/`subh` or the spec's `server`): `SubscribeReq`, `Item`, `ItemErr`, `End`, `SubErr`,
//! `CancelReq`, `CancelOk`, `CancelErr`, `Bye`, `Verdict`. Every other variant travels between hidden roles (or is
//! sent invisibly), so it never appears in a word. Shape and helpers (`Inbox`, `wiring`) follow pilot row 1's
//! port-rust/src/msgs.rs, copied and adapted.
use traceforge::thread::ThreadId;

pub const TASK: &str = "t1";

/// Task states that occur in the scenario (a2a TaskState; `is_terminal` as a2a's).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum St {
    Working,
    InputRequired,
    Completed,
    Canceled,
    Failed,
}

impl St {
    pub fn terminal(self) -> bool {
        matches!(self, St::Completed | St::Canceled | St::Failed)
    }
}

/// A resubscription handed to a subscription (h:30-32 `Resubscription` = receiver, snapshot, sequence). `closed`:
/// the receiver is the fresh, already closed channel `release` creates (h:189-190).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Resub {
    pub exec: u32,
    pub snap: St,
    pub seq: u32,
    pub closed: bool,
}

/// A broadcast payload (h:35-38 `ExecutionEvent.result`): a status item or an error.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Ev {
    Item(St),
    Err,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Wiring {
    pub monitor: Option<ThreadId>,
    pub owner: ThreadId,
    pub client: ThreadId,
    /// port: the cancel handler; spec: the server
    pub canceler: ThreadId,
    /// port: the subscribe handler; spec: the server
    pub subh: ThreadId,
    /// port only
    pub store: Option<ThreadId>,
    pub mgr: Option<ThreadId>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum M {
    Init(Wiring),
    /// a request to a hidden server process (store, manager) with its reply address
    Req(ThreadId, Box<M>),
    // ---- visible protocol
    SubscribeReq { task: String },
    Item(St),
    ItemErr,
    End,
    SubErr,
    CancelReq { task: String },
    CancelOk(St),
    CancelErr,
    Bye,
    Verdict(bool),
    /// visible harness marker (spec and port): the stream is still open at quiescence; the client stops reading
    Quit,
    // ---- hidden: the task store (InMemoryTaskStore)
    SGet,
    SGetResp(St),
    SUpdate(St),
    SUpdateResp(bool),
    SBeginCancel,
    SBeginCancelResp(Option<St>),
    SEnd,
    // ---- hidden: the execution manager and its active executions
    XSub,
    XSubResp(Option<Resub>),
    XTryRecv,
    XTryRecvResp(Option<Resub>),
    XAwait,
    XOneshot(Resub),
    XStart(St),
    XStartResp(Option<u32>),
    XSnap(u32),
    XSnapResp(St),
    XIsTerm(u32),
    XIsTermResp(bool),
    XPublish { exec: u32, ev: Ev, snap: Option<St> },
    XPublishResp,
    XFinish(u32),
    XFinishResp,
    XGet,
    XGetResp(Option<u32>),
    XRelease(St),
    XReleaseResp,
    XDrop(u32),
    XDropResp,
    XSubDone,
    XShutdown,
    /// the manager has ended: nothing more reaches any stream (quiescence)
    XEnd,
    /// broadcast item to the subscription's receiver
    Bc { seq: u32, ev: Ev },
    /// the receiver's channel is closed (every Arc of the execution dropped)
    BcClosed,
    // ---- hidden, spec only: the executor's events
    Run(u32),
    Event { run: u32, st: St },
    RunDone(u32),
    Cont,
    Stop,
    // ---- notes (invisible)
    NTerminal(St),
    NOpenAtEnd,
    NFin,
    NVisFin,
}

/// A process inbox: take the first message (buffered or new) satisfying `pred`, buffering the others (row 1).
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

/// Every process starts by reading its wiring (invisible receive of main's message only).
pub fn wiring(main: ThreadId) -> Wiring {
    match traceforge::recv_tagged_msg_block_as::<_, M>(traceforge::Visibility::Invisible, move |t, _| t == main) {
        M::Init(w) => w,
        m => panic!("expected Init, got {m:?}"),
    }
}

/// A hidden server's receive: the request and its reply address (`main` for messages sent without `Req`).
pub fn recv_req(main: ThreadId) -> (ThreadId, M) {
    match traceforge::recv_msg_block::<M>() {
        M::Req(from, m) => (from, *m),
        m => (main, m),
    }
}
