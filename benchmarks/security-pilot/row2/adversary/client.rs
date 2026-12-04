//! The client, which is also the adversary process (adversary API, "Adversary process";
//! visible, because the property is about what it receives), and the tool. Principal: the
//! session's own client (the owner of session s). Both are identical in the specification program
//! and the port.
//!
//! Setup (not an adversary action): it opens the in-flight call, `Post{1}` (a `tools/call` on
//! session s), and waits for `Opened{1}` (HTTP 200 with the SSE body).
//!
//! Knowledge K, seeded: the session id s and request id 1 (the adversary API: seeded per configuration;
//! s is the only value an action picks, so `learn` adds nothing an action uses).
//!
//! Capabilities (catalogue row AT-10: revoke, delay), K_steps = `k` (default 2); each step chooses with
//! `nondet` among stop and the enabled actions:
//! * `revoke`: `Delete` (HTTP DELETE of s); enabled while s is not revoked by it; it waits for the
//!   reply `Ack` (always-wait, as in the prototype adversary);
//! * `delay`: `Release`; the tool does not return until the adversary releases it, so the
//!   adversary places the tool's completion before or after its revoke; enabled while not
//!   released; no reply;
//! * `read` (observe its own stream): `Pull`, one item or `Empty`; enabled until the stream ended.
//!   This replaces the adversary API's mailbox drain: the stream is read on demand, so that a client
//!   that does not read leaves the server's bounded channel full (the delay the row names).
//! After the loop: `Release` if not yet done (the environment always lets the tool finish), then
//! it reads the stream to its `End` (`PullWait`), then `Fin` to the server and `FinTool` to the tool.

use traceforge::thread::{self, ThreadId};
use traceforge::{recv_msg_block, recv_tagged_msg_block, send_msg, send_tagged_msg, Nondet};

use crate::msgs::*;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Act {
    Stop,
    Revoke,
    Delay,
    Read,
}

/// `srv`: the server's HTTP endpoint (spec: `server`; port: `http`); `sse`: request 1's stream
/// endpoint; `h1`: the tool of request 1.
pub fn client(srv: ThreadId, sse: ThreadId, h1: ThreadId, k: u32) {
    send_msg(srv, M::Post { req: 1 });
    let opened: M = recv_tagged_msg_block(|_, t| t == Some(CTRL));
    assert_eq!(opened, M::Opened { req: 1 });
    let (mut revoked, mut released, mut ended) = (false, false, false);
    let read = |m: M, ended: &mut bool| match m {
        M::End { .. } => *ended = true,
        M::Sse { .. } | M::Empty => {}
        m => panic!("client: unexpected {m:?}"),
    };
    for _ in 0..k {
        let mut menu = vec![Act::Stop];
        if !revoked {
            menu.push(Act::Revoke);
        }
        if !released {
            menu.push(Act::Delay);
        }
        if !ended {
            menu.push(Act::Read);
        }
        match menu[(0..menu.len()).nondet()] {
            Act::Stop => break,
            Act::Revoke => {
                send_msg(srv, M::Delete);
                let ack: M = recv_tagged_msg_block(|_, t| t == Some(CTRL));
                assert_eq!(ack, M::Ack);
                revoked = true;
            }
            Act::Delay => {
                send_msg(h1, M::Release);
                released = true;
            }
            Act::Read => {
                send_msg(sse, M::Pull);
                read(recv_tagged_msg_block(|_, t| t == Some(STREAM)), &mut ended);
            }
        }
    }
    if !released {
        send_msg(h1, M::Release);
    }
    while !ended {
        send_msg(sse, M::PullWait);
        read(recv_tagged_msg_block(|_, t| t == Some(STREAM)), &mut ended);
    }
    send_msg(srv, M::Fin);
    send_msg(h1, M::FinTool);
}

/// The tool of request 1 (environment, hidden, identical in both programs). On `Work` from the
/// server side it sends `prog` progress notifications, each awaited as `Peer::notify_progress`
/// awaits its send (`ProgAck`; `Gone` when the session's server side has gone, after which it
/// waits for nothing more); then `spawned` more, each from a task it spawns and never joins (the
/// native tool's `tokio::spawn` of its last notification): a process of its own that sends
/// `Prog{ack: false}` and ends, so that notification and the tool's response reach the server in
/// either order; then it works until the client's `Release` and returns (`Done`, not awaited: the
/// response is sent by the serve loop's own task). `Release` may come first. A tool that never
/// received `Work` ends on `FinTool`. Receives select by sender.
pub fn handler(srv: ThreadId, client: ThreadId, prog: u32, spawned: u32) {
    let (mut worked, mut released, mut gone) = (false, false, false);
    loop {
        let m: M = recv_tagged_msg_block(move |tid, _| tid == srv || tid == client);
        match m {
            M::Work { req } => {
                for _ in 0..prog {
                    send_msg(srv, M::Prog { req, ack: true });
                    if !gone {
                        let a: M = recv_tagged_msg_block(move |tid, _| tid == srv);
                        match a {
                            M::ProgAck => {}
                            M::Gone => gone = true,
                            m => panic!("tool: unexpected {m:?}"),
                        }
                    }
                }
                for i in 0..spawned {
                    thread::Builder::new()
                        .name(format!("notify{i}"))
                        .spawn(move || send_msg(srv, M::Prog { req, ack: false }))
                        .unwrap();
                }
                worked = true;
                if released {
                    send_msg(srv, M::Done { req });
                    return;
                }
            }
            M::Release => {
                released = true;
                if worked {
                    send_msg(srv, M::Done { req: 1 });
                    return;
                }
            }
            M::Gone => gone = true,
            M::FinTool => return,
            m => panic!("tool: unexpected {m:?}"),
        }
    }
}

/// Request 1's response-stream endpoint: the stream's channel and the HTTP body the client reads.
/// `cap`: `Some(c)` for the port (rmcp's bounded `mpsc` channel of capacity c, local.rs:535), with
/// a writer that `Reserve`s room before each `Put` (the permit of `Sender::send`); `None` for the
/// specification, whose writer just `Put`s. `Drop`: every sender is gone; the client gets `End`
/// after the buffered items; the writer gets `Dropped` (tag `DROPPED`) and waits for it, so the
/// drop is complete before the writer goes on (no `Empty` once a writer's drop is complete). It
/// ends once it has sent `End`. `writer`: the one process that writes to it (the port's worker,
/// the specification's server).
///
/// The write (the hand-off, `Effect{Write, obj: s}`) is the `Put`'s application here, in this
/// process: the item is in the channel from this step on, and the monitor note `NoteWrite` is
/// sent in this step (the adversary API's soundness rule), in the spec and the port alike.
pub fn stream(client: ThreadId, writer: ThreadId, cap: Option<usize>, mon: Option<ThreadId>) {
    let mut buf: std::collections::VecDeque<Item> = Default::default();
    let (mut dropped, mut reserved, mut wants_room, mut waiting) = (false, false, false, false);
    let room = |buf: &std::collections::VecDeque<Item>, reserved: bool| {
        cap.is_none_or(|c| buf.len() + usize::from(reserved) < c)
    };
    loop {
        // Serve a waiting reader, then a waiting writer.
        if waiting {
            if let Some(item) = buf.pop_front() {
                send_tagged_msg(client, STREAM, M::Sse { req: 1, item });
                waiting = false;
            } else if dropped {
                send_tagged_msg(client, STREAM, M::End { req: 1 });
                return;
            }
        }
        if wants_room && room(&buf, reserved) {
            reserved = true;
            wants_room = false;
            send_msg(writer, M::Room);
        }
        match recv_msg_block::<M>() {
            M::Reserve => wants_room = true,
            M::Put { item } => {
                reserved = false;
                if let Some(m) = mon {
                    send_msg(m, M::NoteWrite { req: 1, item });
                }
                buf.push_back(item);
            }
            M::Abort => {
                reserved = false;
                wants_room = false;
            }
            M::Drop => {
                dropped = true;
                send_tagged_msg(writer, DROPPED, M::Dropped);
            }
            M::Pull => {
                if let Some(item) = buf.pop_front() {
                    send_tagged_msg(client, STREAM, M::Sse { req: 1, item });
                } else if dropped {
                    send_tagged_msg(client, STREAM, M::End { req: 1 });
                    return;
                } else {
                    send_tagged_msg(client, STREAM, M::Empty);
                }
            }
            M::PullWait => waiting = true,
            m => panic!("stream: unexpected {m:?}"),
        }
    }
}
