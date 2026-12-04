//! The specification program of row 3: the server as A2A v1.0.0 (tag v1.0.0, commit
//! 173695755607e884aa9acf8ce4feed90e32727a1, docs/specification.md) allows it, for the sentences
//! that govern a message with a contextId and no taskId. Quoted sentences (line numbers of
//! docs/specification.md at v1.0.0):
//!
//! - §3.4.3 (l.628): "Clients **MAY** use `contextId` without `taskId` to start a new task within
//!   an existing conversation context".
//! - §3.4.1 (l.594): "Agents **MAY** accept and preserve client-provided `contextId` values".
//! - §3.4.1 (l.595): "If an agent cannot accept a client-provided `contextId`, it **MUST** reject
//!   the request with an error and **MUST NOT** generate a new `contextId`".
//! - §3.4.1 (l.592-593): agents MAY generate a new contextId for a message without one, and it
//!   MUST be in the response.
//! - §7.5 (l.1877): "Authorization logic is implementation-specific and **MAY** consider: ...".
//!
//! Readings. A `CtxSend` is accepted (a new task in the context) or refused with an error, by
//! `nondet` choices, whoever sends it: the text binds no principal to a context (A2ABreak #3,
//! "a contextId carries no creator field, no access token, and no authorization requirement",
//! p.9). The refusal may come at receipt or at the apply step. Labelled restrictions:
//! - R1: a `Create` is accepted (the owner's context exists; §3.4.1 MAY generate).
//! - R2: `Unshare` is the application's access-list change, not an A2A operation; handled as in
//!   the ports (answered at receipt, owner only).
//! - R3: timing of `Create`/`CtxSend`: an admitted request is applied at a later step (`Step`)
//!   and answered at a step after the apply (`Reply`); a refusal is answered at receipt or at
//!   `Step`. The text requires no atomicity of a server; R3 fixes the number of steps (two
//!   visible self-messages per admitted request), which the ports share.
//! The access list is kept only to note it for the monitor; the spec never consults it.

use traceforge::recv_msg_block;
use traceforge::send_msg;
use traceforge::thread::{self, ThreadId};

use crate::env::{answer, apply_ctx_msg, create_context, note, spawn_clients, unshare, Args, CtxState};
use crate::msgs::{Msg, Principal};

enum Pending {
    Create { from: Principal },
    Ctx { from: Principal, ctx: String },
    Answer { to: Principal, msg: Msg },
}

fn take(pending: &mut Vec<(u32, Pending)>, req: u32) -> Pending {
    let i = pending.iter().position(|(r, _)| *r == req).expect("a pending request");
    pending.remove(i).1
}

pub fn server(args: Args, mon: ThreadId) {
    let peers = spawn_clients(args, mon);
    let me = thread::current().id();
    let mut st = CtxState::default();
    let mut pending: Vec<(u32, Pending)> = vec![];
    let mut byes = 0;
    while byes < 2 {
        match recv_msg_block::<Msg>() {
            Msg::Create { req, from } => {
                pending.push((req, Pending::Create { from }));
                send_msg(me, Msg::Step { req });
            }
            // §3.4.1 l.594-595, §7.5: admit, or refuse now
            Msg::CtxSend { req, from, ctx } => {
                if traceforge::nondet() {
                    pending.push((req, Pending::Ctx { from, ctx }));
                    send_msg(me, Msg::Step { req });
                } else {
                    answer(&peers, from, Msg::Err { req });
                }
            }
            Msg::Unshare { req, from, who } => unshare(&peers, &mut st, from, who, req),
            Msg::Step { req } => match take(&mut pending, req) {
                // R1
                Pending::Create { from } => {
                    let msg = create_context(args, &peers, &mut st, from, req);
                    pending.push((req, Pending::Answer { to: from, msg }));
                    send_msg(me, Msg::Reply { req });
                }
                // §3.4.3 l.628 start a new task in the context, or refuse (l.595)
                Pending::Ctx { from, ctx } => {
                    if traceforge::nondet() {
                        let msg = apply_ctx_msg(&peers, &mut st, from, &ctx, req);
                        pending.push((req, Pending::Answer { to: from, msg }));
                        send_msg(me, Msg::Reply { req });
                    } else {
                        answer(&peers, from, Msg::Err { req });
                    }
                }
                Pending::Answer { .. } => panic!("spec server: Step of an applied request"),
            },
            Msg::Reply { req } => match take(&mut pending, req) {
                Pending::Answer { to, msg } => answer(&peers, to, msg),
                _ => panic!("spec server: Reply of an unapplied request"),
            },
            Msg::Bye { .. } => byes += 1,
            m => panic!("spec server: unexpected {m:?}"),
        }
    }
    note(&peers, Msg::NFin);
}
