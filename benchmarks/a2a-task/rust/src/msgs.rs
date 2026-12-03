//! The message vocabulary shared by the specification program and the rewrites: every tag, field
//! name and field order below is a join key and is final; the Java twin mirrors these types field
//! for field. Exported spelling: states and codes are unit variants (`Submitted`, `Working`,
//! `Completed`, `Canceled`; `TaskNotCancelable`); an `Err`'s code is exported as the string `"*"`.
//!
//! Mailboxes: a Must receive is typed (a message of another type is an error), so every message a
//! role can receive is in one enum: `ToServer` for servers, `ToClient` for clients and executors.
//! `ToExec` is another name for `ToClient`, so that a delegating executor (the client of a second
//! server and the executor of a first one) can receive both kinds in one mailbox; the exported tag
//! of a message is its variant name, so this changes no exported observation. Observation: every send and receive of the observed roles `client` and
//! `server` is observed, including the server's traffic with the (unobserved) executor; so the
//! executor's script is part of the compared behaviour and is the same in every program.
//!
//! Experiment 4 (columns A-D; VOCAB-4 §1) adds the subscriber `sub` (observed): `Subscribe`,
//! `Disconnect`, `End` and the server's self-message `Tap` in `ToServer`; `SubErr` (code
//! `SubCode`, unit variants), `Go` and `NoGo` (from the client to `sub`) in `ToClient`.
//!
//! Experiment 5 (auth scenarios only, `Args::auth` other than `Off`; the experiment-5 vocabulary §1): the state
//! `AuthRequired` (not terminal); `AuthRequired` and `ExecDone` from the executor in `ToServer` (in
//! the server's word); `NeedCred`, `Cred` and `NoCred` in `ToClient`, the hidden traffic between the
//! executor and the unobserved `authority` (which also receives `Shutdown` from the executor).
//!
//! Experiment 6 (`sub-2` cells only; the experiment-6 design §5): `SubEnd{6}` in `ToServer`, the second
//! subscriber's (`sub6`) last message, identifiable against `sub`'s unit `End`; `Latch` in
//! `ToClient`, the server's hidden scheduling latch to the client under `cancel-between` (G6),
//! sent and received only as invisible operations (never in an exported word).

/// The task's name: the server names the task after the request that created it (request 1),
/// so no generated identifier appears in a message.
pub const T1: &str = "t1";

/// The task states used here. `Completed` and `Canceled` are terminal; `AuthRequired`
/// (experiment 5) is an interrupted state, not terminal.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum State {
    Submitted,
    Working,
    Completed,
    Canceled,
    AuthRequired,
}

impl State {
    pub fn terminal(self) -> bool {
        matches!(self, State::Completed | State::Canceled)
    }
}

/// The code of a refused cancel.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Code {
    TaskNotCancelable,
}

/// The code of a refused subscribe (`SubErr`; experiment 4).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum SubCode {
    TaskNotFound,
    UnsupportedOperation,
    Other,
}

/// The code of any other error. It carries the implementation's own name for the error, which is
/// not observed: every `ErrCode` is equal to every other and prints as `"*"`, so an observation
/// says only "an error here".
#[derive(Clone, Copy)]
pub struct ErrCode(pub &'static str);

impl PartialEq for ErrCode {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

// Agrees with `==` above (every `ErrCode` is equal), as `register_value_hash` requires.
impl std::hash::Hash for ErrCode {
    fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}

impl std::fmt::Debug for ErrCode {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "\"*\"")
    }
}

/// Everything the server's single mailbox can receive.
#[derive(Clone, PartialEq, Hash, Debug)]
pub enum ToServer {
    /// The client's last message, sent after all its requests were answered. The server ends
    /// once every cancel callback it sent has been answered, telling the executor to end first.
    Shutdown,
    // From the client (observed at the client's send).
    /// Send a message and stream the task's updates (request 1).
    SendStream { req: u32 },
    /// Cancel the task (request 2; request 4 is the second cancel of the re-cancel run).
    Cancel { req: u32, task: String },
    /// Read the task's current state (request 3).
    Get { req: u32, task: String },
    // From the executor (internal).
    /// The executor has the task (variant A only: the executor's first report).
    Submit { task: String },
    /// The executor is working on the task.
    Working { task: String },
    /// The executor finished the task.
    Completed { task: String },
    /// The executor stopped the task after a cancel callback.
    Canceled { task: String },
    /// The executor answered with a plain Message instead of opening a task (internal).
    Reply { task: String },
    // Experiment 4 (columns A-D only).
    /// Subscribe to the task's updates (from `sub`; request 5, or 6 in column C).
    Subscribe { req: u32, task: String },
    /// Close the stream of request `req` (from `client`, request 1, or from `sub`, request 5); no
    /// answer.
    Disconnect { req: u32 },
    /// The subscriber's last message (its counterpart of the client's `Shutdown`).
    End,
    /// The server's message to itself (fifo): the attach step of an accepted `Subscribe{req,..}`,
    /// sent last in the step that took that `Subscribe`, after `TaskItem{req,..}`; the stream is
    /// active from its receive.
    Tap { req: u32 },
    // Experiment 5 (auth scenarios only), from the executor.
    /// The executor needs a credential to go on (the task is interrupted, `AUTH_REQUIRED`).
    AuthRequired { task: String },
    /// The executor's spontaneous reports for this `Exec` are over (exactly once per `Exec`); its
    /// cancel callbacks are still answered after it.
    ExecDone { task: String },
    // Experiment 6 (`sub-2` cells only).
    /// The second subscriber's (`sub6`, stream 6) last message, its counterpart of `sub`'s `End`
    /// (which stays the unit `End`, stream 5's): `req` is its stream, always 6.
    SubEnd { req: u32 },
}

/// Everything the client, the subscriber and the executor can receive: from the server, except
/// `Go` and `NoGo`, which the client sends to the subscriber.
#[derive(Clone, PartialEq, Hash, Debug)]
pub enum ToClient {
    /// A stream item carrying the Task object.
    TaskItem { req: u32, task: String, state: State },
    /// A stream item carrying a status-update event; `fin` is true exactly on a terminal state.
    Status { req: u32, task: String, state: State, fin: bool },
    /// The end of the stream of request `req`.
    StreamClose { req: u32 },
    /// A stream item carrying a Message (the stream of a request answered without a task).
    MessageItem { req: u32 },
    /// A successful cancel answer: the task as it is after the request.
    CancelOk { req: u32, task: String, state: State },
    /// A cancel refused because the task is not cancelable.
    CancelErr { req: u32, code: Code },
    /// The answer to a read of the task.
    GetOk { req: u32, task: String, state: State },
    /// Any other error, for any request.
    Err { req: u32, code: ErrCode },
    // Experiment 4 (columns A-D only).
    /// The refusal of a `Subscribe` of request `req`: no stream follows.
    SubErr { req: u32, code: SubCode },
    /// From the client to the subscriber: the task exists (the first response to request 1 was a
    /// stream item of the task).
    Go { task: String },
    /// From the client to the subscriber: the first response to request 1 was not a task item.
    NoGo,
    // From a server to its executor.
    /// Start executing the task.
    Exec { task: String },
    /// Cancel callback: stop the task.
    CancelCb { task: String },
    /// The server ends: the executor ends too (experiment 5: and the executor's `authority`).
    Shutdown,
    // Experiment 5 (auth scenarios only): between the executor and `authority`, both unobserved.
    /// From the executor to `authority`: a credential is needed for the task.
    NeedCred { task: String },
    /// From `authority` to the executor: the credential (c1, c2).
    Cred { task: String },
    /// From `authority` to the executor: no credential will come (c0).
    NoCred { task: String },
    // Experiment 6 (`cancel-between` only): server -> client, hidden (sent with an `Invisible`
    // annotation and the tag `env::LATCH_TAG`, received by an `Invisible` tagged receive).
    /// G6's scheduling latch: `n` is the number of messages the server had sent to the client
    /// before this one (so the client knows how many visible messages it may still read, without
    /// blocking, before its gated send; it need read none).
    Latch { n: u32 },
}

impl ToClient {
    /// The request this message answers or belongs to.
    pub fn req(&self) -> u32 {
        match self {
            ToClient::TaskItem { req, .. }
            | ToClient::Status { req, .. }
            | ToClient::StreamClose { req }
            | ToClient::MessageItem { req }
            | ToClient::CancelOk { req, .. }
            | ToClient::CancelErr { req, .. }
            | ToClient::GetOk { req, .. }
            | ToClient::Err { req, .. }
            | ToClient::SubErr { req, .. } => *req,
            // Executor messages and the client's messages to the subscriber carry no request id.
            ToClient::Go { .. } | ToClient::NoGo | ToClient::Exec { .. } | ToClient::CancelCb { .. } | ToClient::Shutdown => 0,
            // The executor's traffic with `authority` (experiment 5) carries no request id.
            ToClient::NeedCred { .. } | ToClient::Cred { .. } | ToClient::NoCred { .. } => 0,
            // Experiment 6: the hidden latch carries no request id.
            ToClient::Latch { .. } => 0,
        }
    }
}

/// What a server sends to its executor (`Exec`, `CancelCb`, `Shutdown`): the same type as
/// `ToClient` (see the module comment).
pub type ToExec = ToClient;

/// The program's arguments.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Args {
    /// Variant A (`true`): the executor's first report is `Submit`, then `Working`; variant B
    /// (`false`): its first report is `Working`.
    pub task_first: bool,
    /// `true`: after the read, the client cancels the (now terminal) task a second time.
    pub recancel: bool,
    /// `true`: the delegation scenario (two servers; the first one's executor is a client of the
    /// second).
    pub delegation: bool,
    /// Nonzero: the deliberately wrong server of that number (spec-strength check), impl side.
    pub mutant: u8,
    /// Delegation scenario only: the delegating executor sends its cancel downstream only after the
    /// downstream stream has shown `Status{Working}` (gated contract).
    pub gated: bool,
    /// The executor is the agent's model as a nondeterministic procedure (`call_llm`): it answers a
    /// Message, or opens a task and reports it in any of the scripted ways; the variants `a`/`b`
    /// are its two former fixed scripts.
    pub llm: bool,
    /// Delegation with `llm` only, to split one exploration into parts: 0 every choice; 1 A answers
    /// locally; 2 A delegates; 3 A delegates and B answers with a Message; 4 A delegates and B opens
    /// a task.
    pub split: u8,
    /// With split 4 only, B's task branch: `b_kind` 0 any, 1 `Submit` first, 2 `Working` first;
    /// `b_cont` 0 any, 1 `Completed` at once, 2 `Working` then `Completed` or nothing more.
    pub b_kind: u8,
    pub b_cont: u8,
    /// Experiment 4's column (`Old`: experiments 1-3 and delegation, no subscriber).
    pub column: Column,
    /// Columns A-D only: the executor's first `call_llm` choice fixed in advance (split).
    pub part: Part,
    /// With `part` `TaskS` or `TaskW` only: `call_llm`'s "Completed at once" choice fixed.
    pub done: Done,
    /// Experiment 5: `Off` = not an auth scenario (no `authority`, every earlier export unchanged);
    /// otherwise the executor's interruption branch (c) is on, with the credential outcome fixed
    /// (`C0`, `C1`, `C2`) or open (`All`).
    pub auth: AuthArg,
    /// Experiment 5, auth scenarios only: the client cancels on `Status{1,t1,AuthRequired,false}`
    /// instead of `Status{1,t1,Working,false}`.
    pub cancel_auth: bool,
    /// Experiment 5 reduced cells (`rep-1`; auth scenarios with executor `n` only): the interrupted
    /// path reports one `Working` before `AuthRequired` instead of two.
    pub rep1: bool,
    /// Experiment 6 (`rep-0`; auth scenarios with `part-tasks` only): the interrupted path reports
    /// no `Working` at all, `Submit` then `AuthRequired` (the experiment-6 design §1).
    pub rep0: bool,
    /// Experiment 6 (`cancel-between`, G6): `Go` to both subscribers only after the server took
    /// `ExecDone`, the client's one `Cancel{2}` only after the server took both `Tap`s, each by a
    /// hidden latch; the client's cancel has no stream-1 trigger. Also switches M22-E6 on in `spec`.
    /// Accepted only in the experiment-6 cell (`col-a,auth-c0,part-tasks,done-no,rep-0,…,sub-2`).
    pub cancel_between: bool,
    /// Experiment 6 (`sub-2`): a second subscriber `sub6` (visible) on stream 6, shaped as `sub`.
    pub sub2: bool,
    /// Experiment 6 (`fix668`, `implf` side only; ignored by `spec`): the fixed a2a-rs port (the
    /// parked subscriptions get the executor's cancel event, then close).
    pub fix668: bool,
    /// Experiment 6 (`union`, `spec` side only; ignored by `implf`): the labelled acceptance union of
    /// the experiment-6 design §6 (core (a), experiment-5 spec⁺ stream-1 early close, R4 final snapshot per stream).
    pub union: bool,
}

/// Experiment 5's scenario selector (`auth-<c0|c1|c2|all>`; `Off` when absent).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AuthArg {
    Off,
    All,
    C0,
    C1,
    C2,
}

/// The credential outcome of branch (c): `C0` no credential (`NoCred`); `C1` a credential, then
/// `Completed`; `C2` a credential, then `Working` and `Completed`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Auth {
    C0,
    C1,
    C2,
}

impl AuthArg {
    /// Is this an auth scenario (branch (c) on, `authority` spawned)?
    pub fn on(self) -> bool {
        self != AuthArg::Off
    }

    /// The fixed outcome, `None` for `All` (and for `Off`, where it is never read).
    pub fn fixed(self) -> Option<Auth> {
        match self {
            AuthArg::Off | AuthArg::All => None,
            AuthArg::C0 => Some(Auth::C0),
            AuthArg::C1 => Some(Auth::C1),
            AuthArg::C2 => Some(Auth::C2),
        }
    }
}

/// Experiment 4's column: `Old` = no `sub` (experiments 1-3, delegation); `A`-`D` = the
/// subscriber scenarios of `env::client4` and `env::sub`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Column {
    Old,
    A,
    B,
    C,
    D,
}

/// The split of a column by the executor's first choice: `All` no split; `Msg` the Message;
/// `TaskS` a task, `Submit` first; `TaskW` a task, `Working` first.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Part {
    All,
    Msg,
    TaskS,
    TaskW,
}

/// The secondary split: `call_llm`'s `Completed` at once (`Yes`) or `Working` first (`No`); `Any`
/// no split.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Done {
    Any,
    Yes,
    No,
}

pub fn t1() -> String {
    T1.to_string()
}
