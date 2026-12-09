//! The vocabulary of P3 row AB-06 (mirrored field for field by `java/bench/secp3/ab06/Ab06.java`, but
//! for the variants of the forms `wait` and `bounded`, Rust only).
//! Copied in shape from pilot row 3 (`benchmarks/security-pilot/row3/rust/src/msgs.rs`, Daavar main
//! 9af88e0): principals, visible self-messages, notes; the requests and notes are this row's.
//!
//! Visible role: `server`. Its word holds the clients' requests, its own `Step` and `Turn`
//! (sent to itself and received; in `wait` and `bounded` a waiting reply's `Step` is sent to the driver,
//! which sends one back) and its answers. Invisible: the notes to `monitor`.
//!
//! One task `t1`, created before the run in INPUT_REQUIRED with question `q1` (the pending input;
//! the initial state "pending input 1" of the prototype adversary's configuration D). Questions
//! are numbered 1, 2, ...; `0` stands for a terminal state (COMPLETED; in the spec also FAILED, its R2): no pending input.

/// Principals (values, not thread ids). `Owner` created `t1`; `Adv` is the second authorised
/// principal (configuration D: "adv has the answer delegation").
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Principal {
    Owner,
    Adv,
}

/// The task state carried by an answer.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum St {
    InputRequired,
    Completed,
}

#[derive(Clone, PartialEq, Hash, Debug)]
pub enum Msg {
    // ---- client -> server (visible at the server) ----
    /// `SendMessage` with `taskId = t1` (A2A v1.0.0 §3.4.3 l.635: "The client continues the
    /// interaction by sending a new message with the same `taskId` and `contextId`").
    Answer { req: u32, from: Principal },
    /// A client's last message.
    Bye { from: Principal },
    // ---- server -> itself (visible send and receive) ----
    /// After the admission read: a2a-java saves the snapshot here (`updateWithMessage`,
    /// TaskManager.java:233, DefaultRequestHandler.java:1670); in a2a-rs a scheduling point with no
    /// state change (the `save_request_push_config` await, handler.rs:1116).
    Step { req: u32 },
    /// a2a-java taps the task's queue (DefaultRequestHandler.java:836); in a2a-rs a scheduling point
    /// with no state change (the executions lock acquisition, handler.rs:134).
    Tap { req: u32 },
    /// The executor is started on the answer (a2a-rs `execution_manager.start`, handler.rs:1117,
    /// 133-143, spawn 1145-1147; a2a-java `registerAndExecuteAgentAsync`,
    /// DefaultRequestHandler.java:858, 1512, 1526).
    Start { req: u32 },
    /// The executor's turn on a started answer: its event persisted, then the answers (a2a-rs
    /// `drive_execution` handler.rs:611-681 and `send_message` 1168-1200; a2a-java the agent
    /// 1469, the event bus MainEventBusProcessor.java:284-336 distributing to every open tap, the
    /// blocking return 870-1035).
    Turn { req: u32 },
    // ---- server -> client ----
    /// The task state stored at the answering step (a2a-rs: the request's own turn; a2a-java and
    /// the spec: any turn while the request is open, A2A l.448).
    TaskOk { req: u32, st: St },
    /// Any error answer (UnsupportedOperationError for a terminal task, a2a-rs "task execution is
    /// already in progress", a rejected persistence).
    Err { req: u32 },
    // ---- harness (adv -> owner; invisible roles) ----
    /// Sequential schedule only: the adversary is done; the owner may answer.
    AdvDone,
    // ---- notes, server -> monitor (invisible) ----
    /// The executor is started on `who`'s answer, against question `q` (the question the
    /// admission read; 0 = the admission read no pending input). Sent in the step that starts it.
    NApply { who: Principal, q: u32 },
    /// The stored status changed: `q > 0` INPUT_REQUIRED with question `q`, `0` COMPLETED. Sent in
    /// the step that stores it, before the answer that exposes it.
    NState { q: u32 },
    /// The server's last note.
    NFin,
    // ---- forms `wait` and `bounded` only (port.rs, "The reply wait"; not in the Java twin) ----
    /// server -> driver (invisible): a call on the execution manager and the registered execution.
    Call { op: Op },
    /// driver -> server (invisible, tag `TAG_REPLY`): the result of a call.
    Ret { r: Ret },
    /// driver -> server (invisible, tag `TAG_OUTCOME`): how the wait of a reply ended (`gave_way`).
    Outcome { pass: bool },
    /// driver -> driver (invisible): a step of the registered execution's driver or its grace timer.
    Tick { exec: u32, k: Tk },
}

/// Forms `wait`, `bounded`: the server's calls on the driver.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Op {
    /// The registry read and the first test of `gave_way`, under the admission lock.
    Check { req: u32 },
    /// The task read (`prepare_task_for_execution`).
    Read,
    /// `execution_manager.start`: register an execution for `req` on question `q`.
    Register { req: u32, from: Principal, q: u32 },
    /// The publish of `req`'s turn (the requester's answer).
    Publish { req: u32 },
    /// The server is done: the driver sends `NFin`.
    Fin,
}

/// Forms `wait`, `bounded`: the driver's results.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Ret {
    Pass,
    Refuse,
    Wait,
    /// The stored question (0 = COMPLETED).
    Stored { q: u32 },
    Registered,
    InProgress,
    /// The turn's published status: INPUT_REQUIRED, COMPLETED, or the error of a refused store.
    Asked,
    Completed,
    Failed,
}

/// Forms `wait`, `bounded`: the steps of an execution after its start, and the grace deadline.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Tk {
    /// `follow` of an INPUT_REQUIRED status: the turn is `Asked`.
    Follow,
    /// The status stored (`apply_event_to_task`).
    Store,
    /// The executor ends its stream: `finish`, `Over`.
    End,
    /// The executor goes back to work: `follow` of a WORKING status, `Working`.
    Work,
    /// The executor's final COMPLETED status stored, then `finish`.
    Done,
    /// The grace runs out (`bounded` only).
    Deadline,
}

/// Forms `wait`, `bounded`: tags of the driver's messages to the server (the server's main receive takes
/// untagged messages and, while the admission lock is free, `TAG_ANSWER`).
pub const TAG_REPLY: u32 = 1;
pub const TAG_OUTCOME: u32 = 2;
/// Forms `wait`, `bounded`: the clients tag their `Answer` with it (the admission lock gates it).
pub const TAG_ANSWER: u32 = 3;

/// Requests: the owner uses 1; the adversary 11, 12.
pub const OWNER_REQ: u32 = 1;
pub const ADV_REQ0: u32 = 11;
