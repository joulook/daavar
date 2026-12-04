//! The one message type of the row-2 programs (TraceForge: a receive of another type panics, so
//! every mailbox takes `M`). Exported spelling is the `Debug` form; only the client is observed,
//! so only the variants the client sends or receives are join keys: `Post`, `Delete`, `Pull`,
//! `PullWait`, `Release`, `Fin`, `FinTool` (sent) and `Opened`, `Ack`, `Sse`, `End`, `Empty` (received).
//!
//! Tags on messages to the client: `CTRL` for the reply of an HTTP request (`Opened`, `Ack`),
//! `STREAM` for the request's SSE stream (`Sse`, `End`). The two are different HTTP connections, so
//! the client may read them in either order; the client selects by tag, in the specification and
//! the port alike.

use traceforge::thread::ThreadId;

/// Tag: the reply to an HTTP request (response status line and headers).
pub const CTRL: u32 = 1;
/// Tag: an item of request 1's SSE response stream.
pub const STREAM: u32 = 2;
/// Tag (hidden): the stream endpoint's `Dropped` to its writer (so that a stale `Room` is never
/// taken for it).
pub const DROPPED: u32 = 3;
/// Tag (hidden, port with capacity 1 only): the worker's `Took` to the HTTP layer.
pub const EVQ: u32 = 4;

/// An SSE item of a request's stream.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Item {
    /// `notifications/progress` for the request's progress token.
    Progress,
    /// The `tools/call` result (the JSON-RPC response).
    Result,
}

#[derive(Clone, PartialEq, Debug)]
pub enum M {
    // ---- client -> server (visible sends of the client) ----
    /// HTTP POST of `tools/call` with id `req` on the session (`Mcp-Session-Id` set).
    Post { req: u32 },
    /// HTTP DELETE of the session (the revocation: the client closes the session).
    Delete,
    /// End of the scenario: the server process is shut down (its cancellation token fires).
    Fin,
    // ---- client -> stream (visible sends of the client) ----
    /// Read one item of request 1's SSE stream if one is there (`Empty` otherwise).
    Pull,
    /// Read one item of request 1's SSE stream, waiting for it (or for the stream's end).
    PullWait,
    // ---- client -> tool (visible sends of the client) ----
    /// The environment lets the tool of request 1 finish (the adversary's delay capability:
    /// it holds the tool's completion until it chooses to release it).
    Release,
    /// The scenario is over: a tool that never started ends.
    FinTool,
    // ---- server -> client (visible receives of the client) ----
    /// CTRL: HTTP 200 with an SSE body for request `req` (the stream is open).
    Opened { req: u32 },
    /// CTRL: HTTP 202 for the DELETE (the close is acknowledged).
    Ack,
    /// STREAM: an SSE event of request `req`'s stream.
    Sse { req: u32, item: Item },
    /// STREAM: request `req`'s stream ended (the body's end).
    End { req: u32 },
    /// STREAM: the answer to `Pull` when no item is there.
    Empty,
    // ---- hidden: server side <-> tool ----
    /// Start the tool of request `req`.
    Work { req: u32 },
    /// The tool reports progress for request `req`. `ack`: the sender awaits the send (`ProgAck`
    /// or `Gone`); `false` for a notification sent from a task the tool spawned and never joins.
    Prog { req: u32, ack: bool },
    /// The progress notification was handled (`notify_progress` returns).
    ProgAck,
    /// The server side of the session is gone: a waiting `notify_progress` returns an error.
    Gone,
    /// The tool of request `req` returned.
    Done { req: u32 },
    // ---- hidden: writer -> stream endpoint ----
    /// Ask for room in the stream's channel (the bounded `Sender::send` acquiring its permit).
    Reserve,
    /// Stream -> writer: there is room (the permit).
    Room,
    /// Enqueue an item (the hand-off; with a permit when the channel is bounded).
    Put { item: Item },
    /// The pending send was dropped (its permit is returned, nothing enqueued).
    Abort,
    /// Every sender of the stream is dropped: after the buffered items, the stream ends.
    Drop,
    /// Stream -> writer (tag `DROPPED`): the `Drop` is applied (the channel is closed): the
    /// writer's drop of its sender is complete only then.
    Dropped,
    // ---- hidden: port only, the HTTP layer <-> the session worker ----
    /// `SessionEvent::EstablishRequestWiseChannel`.
    Establish,
    /// The worker's answer to `Establish` (the request-wise channel exists).
    Est,
    /// `SessionEvent::ClientMessage` of the POST: the request `req`.
    Msg { req: u32 },
    /// Worker -> HTTP layer (tag `EVQ`, capacity 1 only): the worker took `Msg` from the event
    /// queue, so the queue's one slot is free again (`local.rs:1345`, the bounded `send`).
    Took,
    /// `SessionEvent::Close`.
    Close,
    /// The server's cancellation token fired (see port.rs on what this abstracts).
    Shutdown,
    // ---- hidden: the patched port only ----
    /// HTTP layer -> closing token: `closing.cancel()`; `Bye` at shutdown if never cancelled.
    Cancel,
    Bye,
    /// Closing token -> worker: the token is cancelled.
    Closing,
    /// Worker -> HTTP layer: the worker was dropped (`worker_done` cancelled).
    WorkerDone,
    // ---- notes to the monitor (monitor runs only) ----
    /// The session's close is acknowledged (Revoke(Client, Session)).
    NoteRevoke,
    /// The server handed an item of the session to a response stream (Effect{Write, obj: s}).
    NoteWrite { req: u32, item: Item },
    /// A notifier ends.
    NoteFin,
    // ---- hidden: start-up, the peers' thread ids ----
    /// To a server-side process: the client, the tool, the stream endpoint (and the token).
    Init { client: ThreadId, h1: ThreadId, sse: ThreadId, token: Option<ThreadId> },
    /// To the tool: the client (the sender of `Release`, `FinTool`).
    InitTool { client: ThreadId },
}

/// The program's arguments.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Args {
    /// The adversary's bound K (number of actions), default 2.
    pub k: u32,
    /// Monitor run: notes are sent and the monitor asserts the property.
    pub mon: bool,
    /// The port's channel capacity (`SessionConfig::channel_capacity`, default 16).
    pub cap: usize,
    /// Progress notifications the tool sends and awaits before it waits for `Release` (default 1).
    pub prog: u32,
    /// Progress notifications the tool then sends from spawned tasks, not awaited (default 0).
    pub spawned: u32,
}
