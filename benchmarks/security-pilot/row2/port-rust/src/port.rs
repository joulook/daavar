//! The port of row 2: rmcp's Streamable HTTP server in legacy session mode, one initialized session
//! s, one `tools/call` in flight, the client's HTTP DELETE of s. Source: modelcontextprotocol/
//! rust-sdk 2d777864b4cf919d24e6cd4273c814ca5726e9b8 (main after #1558), crate `rmcp`, cited as
//! `tower.rs:N` (`src/transport/streamable_http_server/tower.rs`), `local.rs:N`
//! (`.../streamable_http_server/session/local.rs`), `worker.rs:N` (`src/transport/worker.rs`),
//! `service.rs:N` (`src/service.rs`). Configuration: `StreamableHttpService` with
//! `LocalSessionManager`, `legacy_session_mode = true` (DELETE is routed only then,
//! `tower.rs:1977`), no event store, `SessionConfig::sse_retry = None` (no priming event,
//! `local.rs:543-545`), `channel_capacity = cap` (default 16, `local.rs:1308`).
//!
//! Processes (hidden unless said; only `client` is observed):
//! * `http`: the tower handlers of the session's HTTP requests (`handle_post` `tower.rs:2129`,
//!   `handle_delete` `tower.rs:2506`) with `LocalSessionManager::sessions` (`local.rs:37`). One
//!   process: the client waits for each reply before its next request (client.rs), so no two of
//!   its HTTP requests overlap; each handler's awaits on the worker are kept as receives.
//! * `worker`: `LocalSessionWorker::run` (`local.rs:1090-1271`) after the handshake. A step per
//!   `select!` arm taken (`local.rs:1143-1180`; no `biased;`: the receive from any sender chooses
//!   among ready arms); within an arm its awaits are kept: a hand-off to the stream is
//!   `Reserve`, wait for `Room` (the bounded `Sender::send` waiting for a permit, `local.rs:325`,
//!   `672`), then `Put`; while it waits, the worker takes no other event (a queued `Close` stays
//!   queued).
//! * `stream` (`client::stream` with capacity `cap`): request 1's `mpsc` channel (`local.rs:535`)
//!   and the SSE body the client reads (`tower.rs:2239-2243`). A write is the `Put`'s
//!   application there (the item is in the channel); a `Drop` is complete when the stream
//!   answers `Dropped` (the channel is closed: a later read of an empty channel is its end,
//!   `ReceiverStream`, `local.rs:123`), and the worker waits for it.
//! * `handler1` (`client::handler`): the tool, environment, the same as in the specification;
//!   `p<P>` awaited progress notifications, then `s<S>` sent from spawned tasks (`notify<i>`,
//!   each its own process, not awaited, as the native tool's third). The serve loop
//!   (`service.rs`) is not a process: an awaited notification is awaited end to end
//!   (`Peer::notify_progress` -> `WorkerTransport::send`, `worker.rs:359-413`, which waits for the
//!   worker's responder, sent after the hand-off, `local.rs:1199-1205`): `ProgAck`. Progress goes
//!   through the gate at `service.rs:1879-1922` into a send task of its own; the response is
//!   scheduled by `service.rs:1828-1848` into another send task, without the tool waiting: `Done`.
//!   The two tasks enqueue into the worker's handler queue in either order; the spawned
//!   notifiers and the tool are separate senders, so the worker's receive takes their messages
//!   in either order too. The gate acts only on cancelled requests (`service.rs:740-758`: the
//!   response's `finish` closes no gate), and none is cancelled here.
//!
//! Channel bounds (all `channel_capacity` = `cap`): the event queue (`local.rs:1345`) is modelled
//! where it can bind: it holds `Establish` (awaited, alone), the POST's `Msg` and `Close`; with
//! `cap >= 2` the last two fit, with `cap = 1` the unpatched `close()` waits until the worker took
//! `Msg` (`local.rs:893-897`; the worker's `Took`). The request stream (`local.rs:535`): modelled.
//! The worker transport's queues (`local.rs:1086`; `worker.rs:211-215`): to the handler one
//! message (the `tools/call`), so it never binds; from the handler at most the awaited
//! notification (alone) or the spawned notifications and the response; with `cap = 1` and both
//! pending, the second enters when the worker takes the first, which the worker cannot observe
//! before its next loop top, where in the SDK it may already have entered: the set of choices at
//! that loop top is unchanged. The common channel (`local.rs:1346`): progress whose token is
//! registered goes to the request's stream (`local.rs:585-610`); a spawned notification taken
//! after the response (whose completion removed the registration, `local.rs:432-448`) goes to the
//! common channel (`local.rs:609`), which has no receiver here (no GET stream; its receiver is
//! dropped at `local.rs:1346`), so its send fails at once and is ignored (`local.rs:318-328`);
//! the client sees nothing of it. The port drops such a notification (`registered` is false),
//! the same for the client, without the cache, which this client cannot read. The service's
//! queues: a notification goes through the peer queue (`service.rs:1068-1073`, 1024 slots, read
//! by the serve loop at `:1734-1736`) and the sink proxy (`:1637-1639`, 64 slots, read at
//! `:1718-1720`); each holds at most S+1 of this scenario's messages, so neither binds for
//! S <= 63 (`main.rs` rejects larger S).
//!
//! The window under check: `handle_delete` replies 202 once `SessionEvent::Close` is queued
//! (`local.rs:893-899`, `96-109`; `tower.rs:2525-2537`), not once the worker has taken it.
//!
//! `fixed`: the patch native/fix-close-waits-for-worker.patch: `close()` cancels a `closing` token
//! (the `token` process, so that its signal is not ordered with the event queue) and waits until
//! the worker has been dropped (`WorkerDone`, sent after the stream's `Dropped`); the worker takes the
//! token at the top of its loop, in its `select!`, and while it waits for room (then `Abort`).
//! Only the initialized-session path of the patch is modelled.

use traceforge::thread::{self, ThreadId};
use traceforge::{recv_msg_block, recv_tagged_msg, recv_tagged_msg_block, send_msg, send_tagged_msg};

/// Drops the sender of the stream `sse` and waits until the drop is applied.
fn drop_stream(sse: ThreadId) {
    send_msg(sse, M::Drop);
    let d: M = recv_tagged_msg_block(move |tid, t| tid == sse && t == Some(DROPPED));
    assert_eq!(d, M::Dropped);
}

use crate::msgs::*;

/// The HTTP layer. `client`: its connections; `worker`: the session worker of s.
fn http(client: ThreadId, worker: ThreadId, token: Option<ThreadId>, cap: usize, mon: Option<ThreadId>) {
    let note = |n: M| {
        if let Some(m) = mon {
            send_msg(m, n);
        }
    };
    let mut in_map = true; // `sessions` holds s.
    let mut msg_queued = false; // `Msg` may still occupy the event queue (only tracked for cap 1).
    loop {
        let m: M = recv_tagged_msg_block(move |tid, _| tid == client);
        match m {
            M::Post { req } => {
                // `has_session` (tower.rs:2189-2192); a missing session is 404 (:2193-2205).
                assert!(in_map, "port: the client posts only once, first");
                // `create_stream` (tower.rs:2234-2238 -> local.rs:114-124):
                // `establish_request_wise_channel` waits for the worker (local.rs:920-930) ...
                send_msg(worker, M::Establish);
                let est: M = recv_tagged_msg_block(move |tid, _| tid == worker);
                assert_eq!(est, M::Est);
                // ... then `push_message` queues the request (local.rs:902-916) and returns.
                send_msg(worker, M::Msg { req });
                msg_queued = cap == 1;
                // `sse_stream_response` (tower.rs:2239-2243): HTTP 200, SSE body.
                send_tagged_msg(client, CTRL, M::Opened { req });
            }
            M::Delete => {
                // `handle_delete` (tower.rs:2506-2537) -> `close_session` (local.rs:96-109):
                // remove s from the map (local.rs:97-100), then `handle.close()`.
                in_map = false;
                match token {
                    // Unpatched `close()` (local.rs:893-899): queue `SessionEvent::Close`, return.
                    // With capacity 1 and `Msg` still queued, the bounded `send` waits for room.
                    None => {
                        if msg_queued {
                            let t: M = recv_tagged_msg_block(move |tid, t| tid == worker && t == Some(EVQ));
                            assert_eq!(t, M::Took);
                            msg_queued = false;
                        }
                        send_msg(worker, M::Close)
                    }
                    // Patched `close()`: cancel `closing`, wait until the worker is dropped.
                    Some(t) => {
                        send_msg(t, M::Cancel);
                        let d: M = recv_tagged_msg_block(move |tid, t| tid == worker && t.is_none());
                        assert_eq!(d, M::WorkerDone);
                    }
                }
                // `Ok(accepted_response())` (tower.rs:2537): HTTP 202. The close is acknowledged
                // here: the note is in this step, before the send that exposes it.
                note(M::NoteRevoke);
                send_tagged_msg(client, CTRL, M::Ack);
            }
            M::Fin => {
                // The end of the scenario. The server's token reaches the session through the
                // serve loop (tower.rs:1767-1771; service.rs:1770-1772, 2153-2166;
                // worker.rs:415-418); abstracted as one `Shutdown` to the worker. The client sends
                // `Fin` only after its stream ended, so this affects nothing it observes; no
                // lifecycle or latency claim rests on it.
                send_msg(worker, M::Shutdown);
                if let Some(t) = token {
                    if in_map {
                        send_msg(t, M::Bye);
                    }
                }
                break;
            }
            m => panic!("http: unexpected {m:?}"),
        }
    }
    note(M::NoteFin);
}

/// The patched port's `closing` token: one `Cancel` (or `Bye`), forwarded as `Closing`.
fn token(worker: ThreadId) {
    if recv_msg_block::<M>() == M::Cancel {
        send_msg(worker, M::Closing);
    }
}

/// `LocalSessionWorker::run` after the handshake (`local.rs:1140-1271`).
fn worker(
    http: ThreadId,
    h1_sse: (ThreadId, ThreadId),
    token: Option<ThreadId>,
    cap: usize,
    mon: Option<ThreadId>,
) {
    let (h1, sse) = h1_sse;
    let note = |n: M| {
        if let Some(m) = mon {
            send_msg(m, n);
        }
    };
    // `tx_router` entry of request 1 (its sender live) and its `resource_router` registration.
    let (mut stream, mut registered) = (false, false);
    // One hand-off (`handle_server_message`, local.rs:664-683, `tx.send`, :672): `false` when the
    // patched worker abandoned it for `closing`. The permit and the push are one poll of the
    // worker in the SDK; here the push is the stream's application of `Put` (its write point),
    // which the worker's later messages to the stream follow (FIFO); nothing the client observes
    // is ordered after this step but before that application (the client hears from the worker
    // only through the stream, and, patched, through `WorkerDone`, sent after `Dropped`).
    let handoff = |item: Item| -> bool {
        send_msg(sse, M::Reserve);
        let from_token = token;
        let m: M = recv_tagged_msg_block(move |tid, t| (tid == sse && t.is_none()) || Some(tid) == from_token);
        match m {
            M::Room => {
                send_msg(sse, M::Put { item });
                true
            }
            // Patched: the `select!` around `handle_server_message` takes `closing`.
            M::Closing => {
                send_msg(sse, M::Abort);
                false
            }
            m => panic!("worker: unexpected {m:?}"),
        }
    };
    loop {
        // Patched: `if closing.is_cancelled()` at the top of the loop (a non-blocking look).
        if let Some(t) = token {
            if let Some(M::Closing) = recv_tagged_msg::<_, M>(move |tid, _| tid == t) {
                break;
            }
        }
        // The `select!` (local.rs:1143-1180): the event queue (`http`), the handler queue (the
        // tool), and in the patched worker `closing`.
        let m: M = recv_msg_block();
        match m {
            M::Establish => {
                // local.rs:1227-1231 -> 531-559.
                stream = true;
                send_msg(http, M::Est);
            }
            M::Msg { req } => {
                // `ClientMessage` (local.rs:1210-1226): `register_request` (:1217, 470-486),
                // `send_to_handler` (:1225). Taking it frees the event queue's slot (cap 1).
                if cap == 1 && token.is_none() {
                    send_tagged_msg(http, EVQ, M::Took);
                }
                registered = true;
                send_msg(h1, M::Work { req });
            }
            M::Prog { ack, .. } => {
                // `FromHandler` (local.rs:1182-1208): a progress notification whose token is
                // registered goes to the request's stream (`resolve_outbound_channel`,
                // local.rs:585-601); then the responder (:1203): an awaiting tool's await returns.
                if registered && stream && !handoff(Item::Progress) {
                    break;
                }
                if ack {
                    send_msg(h1, M::ProgAck);
                }
            }
            M::Done { .. } => {
                // The response: request-wise with `close: true` (local.rs:645-658), sent
                // (:672), then `complete_request_wise_channel` (:674, 432-448) replaces the sender:
                // the stream ends. Then `unregister_resource` (:1207).
                if registered && stream {
                    if !handoff(Item::Result) {
                        break;
                    }
                    drop_stream(sse);
                    stream = false;
                    registered = false;
                }
            }
            // `SessionEvent::Close` (local.rs:1251-1253).
            M::Close => break,
            // The server's token (`ct.cancelled()`, local.rs:1154-1156; see `http`).
            M::Shutdown => break,
            // Patched: the `closing` arm of the `select!`.
            M::Closing => break,
            m => panic!("worker: unexpected {m:?}"),
        }
    }
    // The worker returns; dropping it drops every sender (`tx_router`, local.rs:369-383): the
    // open stream ends; queued handler sends fail (their responders are dropped): `Gone`.
    if stream {
        drop_stream(sse);
    }
    send_msg(h1, M::Gone);
    if token.is_some() {
        // Patched: `_done` is the worker's last field: dropped after the senders.
        send_msg(http, M::WorkerDone);
    }
    note(M::NoteFin);
}

/// Spawns the port: `http` spawns the worker, the token (patched), the stream, the tool and the
/// client, sends them their peers' ids, then serves.
pub fn launch(args: Args, mon: Option<ThreadId>, fixed: bool) {
    let named = |n: &str| thread::Builder::new().name(n.to_string());
    let h = named("http")
        .spawn(move || {
            let me = thread::current().id();
            let named = |n: &str| thread::Builder::new().name(n.to_string());
            let w = named("worker")
                .spawn(move || {
                    let init: M = recv_tagged_msg_block(move |tid, _| tid == me);
                    let M::Init { h1, sse, token, .. } = init else { panic!("worker: no Init") };
                    worker(me, (h1, sse), token, args.cap, mon)
                })
                .unwrap()
                .thread()
                .id();
            let tk = if fixed {
                Some(named("token").spawn(move || token(w)).unwrap().thread().id())
            } else {
                None
            };
            let h1 = named("handler1")
                .spawn(move || {
                    let init: M = recv_tagged_msg_block(move |tid, _| tid == me);
                    let M::InitTool { client } = init else { panic!("handler1: no Init") };
                    crate::client::handler(w, client, args.prog, args.spawned)
                })
                .unwrap()
                .thread()
                .id();
            let sse = named("stream")
                .spawn(move || {
                    let init: M = recv_tagged_msg_block(move |tid, _| tid == me);
                    let M::InitTool { client } = init else { panic!("stream: no Init") };
                    crate::client::stream(client, w, Some(args.cap), mon)
                })
                .unwrap()
                .thread()
                .id();
            let cl = named("client")
                .spawn(move || crate::client::client(me, sse, h1, args.k))
                .unwrap()
                .thread()
                .id();
            send_msg(w, M::Init { client: cl, h1, sse, token: tk });
            send_msg(h1, M::InitTool { client: cl });
            send_msg(sse, M::InitTool { client: cl });
            http(cl, w, tk, args.cap, mon);
        })
        .unwrap();
    h.join().unwrap();
}
