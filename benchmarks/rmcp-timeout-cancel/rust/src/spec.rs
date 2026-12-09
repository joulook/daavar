//! The specification of an MCP client that makes one `tools/call`, from the text of MCP 2026-07-28
//! (basic/patterns/cancellation.mdx, basic/transports/stdio.mdx). One process that, step by step, chooses
//! (nondet) one of these actions. It covers the rules on which requests a cancellation may reference, and
//! nothing else of the text:
//! - send the request `CallTool{1}` (once: scenario size), while the connection is open;
//! - send `Cancelled{1}` (at most once: scenario size), while the connection is open. The id MUST be the
//!   cancelled request's (stdio.mdx:78-79). "Cancellation notifications MUST only reference requests
//!   that: were previously issued by the client; are believed to still be in-progress"
//!   (cancellation.mdx:68-70).
//!   `issued`, the relaxed baseline: only the first clause, the request has been issued.
//!   `in-progress`, the reading under check: also the second clause, read as: not after the client has
//!   read the response for the request. The text does not define "believed". Under this reading a client
//!   that has read the response no longer believes the request is in progress. In support: "already
//!   completed requests" are among the invalid cancellation notifications (cancellation.mdx:113-117);
//! - close the connection, `CloseStdin` (at most once: scenario size);
//! - read the next message from the server;
//! - end.
//!
//! A `Cancelled` sent before the response is read may still cross the response on the wire
//! (cancellation.mdx:86-89): allowed in both.

use traceforge::thread::ThreadId;
use traceforge::{recv_msg_block, send_msg, Nondet};

use crate::env::ID;
use crate::msgs::{ToClient, ToServer};

#[derive(Clone, Copy)]
enum Act {
    Request,
    Cancel,
    CloseStdin,
    Read,
    End,
}

/// `in_progress`: the second clause is on. `cancel_id`, `cancel_unissued`: the mutants' deviations.
fn run(server: ThreadId, in_progress: bool, cancel_id: fn(i64) -> i64, cancel_unissued: bool) {
    let mut issued = false;
    let mut cancelled = false;
    let mut responded = false;
    let mut closed = false;
    let mut eof = false;
    loop {
        let mut acts = Vec::new();
        // nothing is sent on a closed connection
        if !issued && !closed {
            acts.push(Act::Request);
        }
        let over = in_progress && responded;
        if (issued || cancel_unissued) && !cancelled && !over && !closed {
            acts.push(Act::Cancel);
        }
        if !closed {
            acts.push(Act::CloseStdin);
        }
        if !eof {
            acts.push(Act::Read);
        }
        acts.push(Act::End);
        match acts[(0..acts.len()).nondet()] {
            Act::Request => {
                send_msg(server, ToServer::CallTool { id: ID });
                issued = true;
            }
            Act::Cancel => {
                send_msg(server, ToServer::Cancelled { request_id: cancel_id(ID) });
                cancelled = true;
            }
            Act::CloseStdin => {
                send_msg(server, ToServer::CloseStdin);
                closed = true;
            }
            Act::Read => match recv_msg_block::<ToClient>() {
                ToClient::Close => eof = true,
                ToClient::Result { id } | ToClient::Error { id } => {
                    if id == ID {
                        responded = true;
                    }
                }
            },
            Act::End => return,
        }
    }
}

/// The specification under the given reading.
pub fn client<const IN_PROGRESS: bool>(server: ThreadId) {
    run(server, IN_PROGRESS, |id| id, false)
}

/// mutant1: breaks stdio.mdx:78-79: its cancellation notification names id + 10, an id never issued.
pub fn client_mutant1<const IN_PROGRESS: bool>(server: ThreadId) {
    run(server, IN_PROGRESS, |id| id + 10, false)
}

/// mutant2: breaks cancellation.mdx:68-69: it may send `Cancelled{id}` before it has issued request `id`.
pub fn client_mutant2<const IN_PROGRESS: bool>(server: ThreadId) {
    run(server, IN_PROGRESS, |id| id, true)
}

/// mutant3: breaks the second clause only: it may send `Cancelled{id}` after it has read the response for
/// `id`. Under `issued` it is the specification itself.
pub fn client_mutant3<const IN_PROGRESS: bool>(server: ThreadId) {
    run(server, false, |id| id, false)
}
