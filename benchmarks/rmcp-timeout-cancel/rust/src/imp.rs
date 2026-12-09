//! The implementation under check, rewritten as a TraceForge program (MAP.md maps it to its source):
//! rmcp, the Rust MCP SDK (modelcontextprotocol/rust-sdk), `crates/rmcp/src/service.rs`.
//!
//! Role `client`: an rmcp client during one request with a timeout, i.e. the caller's task in
//! `RequestHandle::await_response` together with the service task (`serve_inner`). The two tasks
//! communicate through in-process channels, so they are collapsed into the one visible process and the
//! points where they interleave in this scenario are `nondet`s:
//!   J1: the timer of `await_response` (`tokio::time::timeout(timeout, &mut self.rx)`) against the
//!       service loop reading the response. Modelled with the non-blocking `recv_msg` (its bottom = the
//!       timer fired with no response read).
//!   J2: the timer fired; the caller closed its receiver, removed the pending entry and queued
//!       `notifications/cancelled` on the service loop's channel (`send_timeout_cancel_notification`).
//!       The loop's unbiased `select!` then chooses between the queued notification (`peer_rx`) and a
//!       response that is readable (`transport.receive()`).
//!   J3: the timer fired and no response is read. The caller has its `Timeout` and may shut the client
//!       down at once. The `select!` then chooses between the queued notification and the shutdown; after
//!       the shutdown the loop may stop without taking the notification, which is dropped with the queue.
//!
//! `FIXED = false`, rust-sdk main `3727335`: if the loop reads the response first, it drops it (the
//! request has no pending entry any more) and in a later iteration hands the notification to the
//! transport. Nothing between the two checks whether a response to the request was read.
//!
//! `FIXED = true`, the proposed fix: the notification is queued together with the id of the request it
//! cancels, as a field for the loop (the notification itself names the request already). The caller marks
//! that request as unanswered if the notification was queued, the handle still names its original request
//! and the loop has not settled the request already. Reading a response removes the mark. The loop hands
//! the notification to the transport only while the request is marked or still has a waiter. If the loop
//! read the response first, the notification is dropped.
//!
//! A send of `Cancelled` is the point where the loop hands the notification to the transport
//! (`transport.send(..)`), and a receive is the point where `transport.receive()` returns the message to
//! the loop.

use traceforge::thread::ThreadId;
use traceforge::{nondet, recv_msg, send_msg};

use crate::env::ID;
use crate::msgs::{ToClient, ToServer};

pub fn client<const FIXED: bool>(server: ThreadId) {
    // `send_request_with_option` takes a fresh id (here `ID`) and queues the request; the loop takes it,
    // registers the pending response and hands the request to the transport.
    send_msg(server, ToServer::CallTool { id: ID });

    loop {
        // J1: a response read by the service loop, or bottom = the timer fired first.
        match recv_msg::<ToClient>() {
            Some(ToClient::Result { id: ID }) | Some(ToClient::Error { id: ID }) => {
                // J2: the loop read this response. Either the timer had not fired, the caller gets the
                // response and no cancellation exists; or the timer had fired before the loop took the
                // response, the response is dropped and a cancellation is queued behind it. The loop
                // then takes it, or the client shuts down first (as in J3).
                if !FIXED && nondet() {
                    send_msg(server, ToServer::Cancelled { request_id: ID });
                }
                break;
            }
            // responses for unknown ids are dropped; the wait goes on
            Some(ToClient::Result { .. }) | Some(ToClient::Error { .. }) => continue,
            // EOF. The environment sends `Close` only after `CloseStdin`, so this arm is never taken.
            Some(ToClient::Close) => return,
            // The timer fired with no response read. J3: the loop takes the queued notification, or the
            // client shuts down first and the notification is dropped.
            None => {
                if nondet() {
                    send_msg(server, ToServer::Cancelled { request_id: ID });
                }
                break;
            }
        }
    }

    // The call has returned. Scenario size: no further request. The client shuts down
    // (`RunningService::cancel`). Until its `select!` takes the cancellation token, the loop reads what
    // the server sends and drops it (no pending entry).
    loop {
        match recv_msg::<ToClient>() {
            Some(ToClient::Close) => break,
            Some(_) => continue,
            None => break,
        }
    }
    // `transport.close()`.
    send_msg(server, ToServer::CloseStdin);
}
