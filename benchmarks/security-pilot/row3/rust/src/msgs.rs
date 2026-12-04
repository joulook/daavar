//! The one vocabulary of row 3 (mirrored field for field by `java/bench/sec_row3/Row3.java`).
//!
//! Visible role: `server` only. Its word holds the clients' requests, its own `Step` and `Reply`
//! (sent to itself and received), and its answers. Invisible: the server's notes to `monitor` and the
//! observation copy of an answer to `adv` (`send_msg_as(.., Invisible, ..)`).

/// Principals (values, not thread ids). `Owner` opens context `c1`; `Adv` is the second
/// principal (adversary API).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Principal {
    Owner,
    Adv,
}

impl Principal {
    pub fn ix(self) -> usize {
        match self {
            Principal::Owner => 0,
            Principal::Adv => 1,
        }
    }
}

#[derive(Clone, PartialEq, Hash, Debug)]
pub enum Msg {
    // ---- client -> server (visible at the server) ----
    /// `SendMessage` with neither `taskId` nor `contextId`: a new task in a new context.
    Create { req: u32, from: Principal },
    /// `SendMessage` with `contextId` and no `taskId` (A2A v1.0.0 §3.4.3: "use contextId without
    /// taskId to start a new task within an existing conversation context").
    CtxSend { req: u32, from: Principal, ctx: String },
    /// Not an A2A operation: the application's own ACL change (the owner removes `who` from the
    /// context's access list; a2a-java `TaskAuthorizationProvider` / a2a-rs `RequestAuthorizer`
    /// state). One step in every program.
    Unshare { req: u32, from: Principal, who: Principal },
    /// A client's last message.
    Bye { from: Principal },
    // ---- server -> itself (visible send and receive) ----
    /// The apply step of an admitted request: the await / thread hand-off between the
    /// authorization hook and the store (a2a-rs `handler.rs:1160` hook, `1000` await, `1068`
    /// create; a2a-java `DefaultRequestHandler.java:813` hook, `858` hand-off to the agent, the
    /// event bus stores the task, `MainEventBusProcessor.java:401-409`).
    Step { req: u32 },
    /// The answer step of an applied request: the executor runs between the apply and the
    /// blocking answer (a2a-rs `handler.rs:1145-1147` spawn, `1168-1177` stream; a2a-java
    /// `DefaultRequestHandler.java:874` consume, `1032-1035` return).
    Reply { req: u32 },
    // ---- server -> client ----
    /// The new task, with its context.
    TaskOk { req: u32, task: String, ctx: String },
    /// Any refusal (`TaskNotFoundError` in a2a-java's `enforce*`, an `A2AError` in a2a-rs).
    Err { req: u32 },
    /// The ACL change is done.
    UnshareOk { req: u32 },
    // ---- harness (adv -> owner; invisible roles) ----
    /// Sequential schedules only: the adversary is done; the owner may act.
    AdvDone,
    // ---- notes, server -> monitor (invisible; adversary API, "semantic notes") ----
    /// `Own(p, ctx)`: `p` owns the context (noted in the step that creates it).
    NOwn { p: Principal, ctx: String },
    /// `Grant`/`Revoke` of context access for `p`, by the owner (`on` = granted).
    NAcl { p: Principal, ctx: String, on: bool },
    /// `Effect{op: ContextMsg, from, obj: ctx}`: a task was created in `ctx` on `from`'s message
    /// (noted in the step that applies it, before the answer that exposes it).
    NEffect { from: Principal, ctx: String },
    /// The server's last note.
    NFin,
}

pub const CTX: &str = "c1";

/// Requests: the owner uses 1 (create) and 2 (unshare); the adversary 11, 12, ...
pub const OWNER_CREATE: u32 = 1;
pub const OWNER_UNSHARE: u32 = 2;
pub const ADV_REQ0: u32 = 11;

pub fn task_name(n: u32) -> String {
    format!("t{n}")
}
