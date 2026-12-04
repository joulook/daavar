//! The a2a-rs port of row 3: the admission of `SendMessage` with a contextId and no taskId, in
//! a2a-rs `a2aproject/a2a-rs` at `7b6de5dacd9c2f33b74269c9a3605e1ea1dd1fbb` (upstream main,
//! 2026-11-27), file `a2a-server/src/handler.rs` (read with `git show 7b6de5d:<path>` from
//! a clone).
//!
//! Map (each port step, the SDK lines it follows):
//!
//! | step | a2a-rs at 7b6de5d | port |
//! |---|---|---|
//! | hook | `send_message`: `self.authorize(params, req.message.task_id.as_deref())?` (1160); `authorize` = required extensions, then the installed `RequestAuthorizer` or `Ok(())` (851-856); the trait gets `params` and `task_id` only, "`task_id` is set when the method addresses one task and is reserved for owner checks" (757-763); a failure returns at once | receipt of `CtxSend`: `Nocheck`, `Fixed`, `Race` pass (the hook gets no contextId); `Toctou` checks the context's access list here (the hardening a deployment would put in its authorizer, given the contextId) and a refusal is answered `Err` in this step |
//! | role/content checks | `start_execution` 1103-1113 | omitted: well-formed requests only (the adversary is rule-abiding) |
//! | await | `prepare_task_for_execution`: `task_id = new_task_id()` when absent (996-999), `self.task_store.get(&task_id).await?` (1000) | the `Step` the server sends itself: the step boundary between hook and store |
//! | context id | no stored task: `req.message.context_id.clone().unwrap_or_else(new_context_id)` (1027-1032): a client-provided contextId is taken as is | `CtxSend.ctx` taken as is; `Create` gets `c1` |
//! | apply | `self.task_store.create(task.clone()).await?` (1068), the task carrying `context_id` and the message as its history (1056-1066) | at `Step`: `Fixed`/`Race` check the access list here (a refusal is answered `Err` in this step); then `NEffect` noted, task created |
//! | execution, answer | `tokio::spawn(drive_execution(..))` (1145-1147); `send_message` consumes the stream (1168-1177) and answers `SendMessageResponse::Task` (1167-1200) | the `Reply` the server sends itself after the apply; at `Reply`: `TaskOk{req, task, ctx}` |
//! | first `Create` | as above, `context_id = new_context_id()` (1032) | hook passes; at `Step`: context `c1`, owner = the sender (the application's record), notes; at `Reply`: `TaskOk` |
//!
//! Abstractions: the executor and its stream are one step (`Reply`) between apply and answer
//! (a2a-rs creates the task before the executor runs, 1068 vs 1145, so admission does not depend
//! on the executor); the task store is the server's state; one context. **The form at the pin is
//! `Nocheck`**, meaning: no built-in context-ownership check. Ordinary authorization (an
//! installed `RequestAuthorizer`) can still refuse a request without a taskId, and an
//! application can put context information in `ServiceParams` (`middleware.rs`) and check it in
//! its authorizer; neither is the SDK's own. `Fixed`, `Toctou` and `Race` are hardenings the row
//! compares (the prototype adversary's request forms): `Toctou` checks where the SDK's hook is, `Fixed` where
//! the SDK applies.

use traceforge::recv_msg_block;
use traceforge::send_msg;
use traceforge::thread::{self, ThreadId};

use crate::env::{answer, apply_ctx_msg, create_context, note, spawn_clients, unshare, Args, CtxState, Prog};
use crate::msgs::{Msg, Principal};

enum Pending {
    Create { from: Principal },
    Ctx { from: Principal, ctx: String },
    /// Applied; the answer waits for `Reply`.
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
            // hook (1160) passes; await (1000)
            Msg::Create { req, from } => {
                pending.push((req, Pending::Create { from }));
                send_msg(me, Msg::Step { req });
            }
            // hook (1160): Toctou checks here; a refusal returns at once
            Msg::CtxSend { req, from, ctx } => {
                if args.prog == Prog::Toctou && !st.authorised(from, &ctx) {
                    answer(&peers, from, Msg::Err { req });
                } else {
                    pending.push((req, Pending::Ctx { from, ctx }));
                    send_msg(me, Msg::Step { req });
                }
            }
            Msg::Unshare { req, from, who } => unshare(&peers, &mut st, from, who, req),
            Msg::Step { req } => match take(&mut pending, req) {
                // new_context_id (1032), create (1068)
                Pending::Create { from } => {
                    let msg = create_context(args, &peers, &mut st, from, req);
                    pending.push((req, Pending::Answer { to: from, msg }));
                    send_msg(me, Msg::Reply { req });
                }
                // client contextId as is (1027-1032), create (1068); Fixed/Race check here
                Pending::Ctx { from, ctx } => {
                    let ok = match args.prog {
                        Prog::Nocheck | Prog::Toctou => true,
                        Prog::Fixed | Prog::Race => st.authorised(from, &ctx),
                        Prog::Spec => unreachable!(),
                    };
                    if ok {
                        let msg = apply_ctx_msg(&peers, &mut st, from, &ctx, req);
                        pending.push((req, Pending::Answer { to: from, msg }));
                        send_msg(me, Msg::Reply { req });
                    } else {
                        answer(&peers, from, Msg::Err { req });
                    }
                }
                Pending::Answer { .. } => panic!("port server: Step of an applied request"),
            },
            // execution (1145-1147), the answer (1168-1200)
            Msg::Reply { req } => match take(&mut pending, req) {
                Pending::Answer { to, msg } => answer(&peers, to, msg),
                _ => panic!("port server: Reply of an unapplied request"),
            },
            Msg::Bye { .. } => byes += 1,
            m => panic!("port server: unexpected {m:?}"),
        }
    }
    note(&peers, Msg::NFin);
}
