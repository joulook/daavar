//! The environment both sides share: the MCP server of the connection (role `server`), and how main
//! starts the roles. The code under check is the role `client`.
//!
//! The server reads what the client sends, in order. It answers the request it read at most once, with a
//! success result or an error (nondet), now or after reading more (nondet), so the answer and a
//! `Cancelled` of the client may cross. Once it has read a `Cancelled` for the request it has not yet
//! answered, it sends nothing more for that request (stdio.mdx:81-82, MUST NOT). Any other `Cancelled`
//! is ignored (cancellation.mdx:113-117). On `CloseStdin` it sends `Close` and ends. It does not end by
//! itself.

use std::sync::Arc;

use traceforge::program::Entry;
use traceforge::thread::{self, ThreadId};
use traceforge::{nondet, recv_msg_block, send_msg};

use crate::msgs::{ToClient, ToServer};

/// The request id of the scenario (size: 1 request). It stands for whatever id the client gave the call.
pub const ID: i64 = 1;

#[derive(Clone, Copy, PartialEq)]
enum Req {
    Unread,
    Pending,
    Settled,
}

pub fn server(client: ThreadId) {
    let mut req = Req::Unread;
    loop {
        // With the answer pending, the server either answers now or reads first.
        if req == Req::Pending && nondet() {
            if nondet() {
                send_msg(client, ToClient::Result { id: ID });
            } else {
                send_msg(client, ToClient::Error { id: ID });
            }
            req = Req::Settled;
            continue;
        }
        match recv_msg_block::<ToServer>() {
            ToServer::CallTool { id } => {
                if id == ID && req == Req::Unread {
                    req = Req::Pending;
                }
            }
            ToServer::Cancelled { request_id } => {
                if request_id == ID && req == Req::Pending {
                    req = Req::Settled;
                }
            }
            ToServer::CloseStdin => {
                send_msg(client, ToClient::Close);
                return;
            }
        }
    }
}

/// main starts the server; the server starts the client role (it needs the client's identity to answer)
/// and then runs. main awaits the server. The client is not awaited: it may stay `blocked`.
pub fn entry(client: fn(ThreadId)) -> Entry {
    Arc::new(move || {
        let named = |n: &str| thread::Builder::new().name(n.to_string());
        let srv = named("server")
            .spawn(move || {
                let me = thread::current().id();
                let cl = named("client").spawn(move || client(me)).unwrap().thread().id();
                server(cl);
            })
            .unwrap();
        srv.join().unwrap();
    })
}
