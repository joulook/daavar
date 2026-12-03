//! The environment shared by the specification program and the rewrites: the scripted client,
//! the scripted executor, and the launcher that spawns them around a given server. Only the
//! server differs between programs; this file is the reference the Java twin mirrors event for
//! event (same messages, same order, same choice points).
//!
//! Observation: `client` and `server` are observed with every send and receive (no annotation),
//! `exec` is not observed. Termination (no daemons, no messages from the main thread): the client's
//! last send is `Shutdown` to the server; the server, once it has received `Shutdown` and every
//! cancel callback it sent has been answered by a `Canceled`, sends `Shutdown` to the executor and
//! ends; the executor ends on `Shutdown`. Fifo server -> executor puts every callback before that
//! `Shutdown`, and fifo executor -> server puts every executor report before the last `Canceled`
//! (with no callback, the stream closed only after `Completed` was read), so no message is left
//! unread. Thread ids: the server spawns the executor and the client and
//! knows both; each receives the server's id at its spawn (no setup messages).
//!
//! Delegation scenario ([`launch2`]): the same rules per server; the observed roles are `client`,
//! `serverA` and `serverB`; the delegating executor [`exec_a`] is not observed.
//!
//! Experiment 4 (columns A-D, `Args::column` other than `Old`; VOCAB-4 §3-§4): the server also
//! spawns a subscriber `sub` (observed), after the executor and before the client; the client
//! runs [`client4`] and knows `sub`'s id from its spawn; `sub` runs [`sub`]. The server ends once
//! it has received the client's `Shutdown` and `sub`'s `End` and every cancel callback is
//! answered. Requests 5 and 6 are `sub`'s, every other request is the client's. In column `Old`
//! nothing changes: no `sub`, the server is passed `sub = None`.
//!
//! Experiment 5 (auth scenarios, `Args::auth` other than `Off`, columns A and D only; the experiment-5 vocabulary §2-§4):
//! the executor runs [`exec_auth`] in place of [`exec`]/[`exec_fixed`]. As its first action it
//! spawns the unobserved `authority` ([`authority`]), passing its own id. Branch (c) replaces the
//! executor's choice "`Completed` or nothing more" after a `Working` report: it sends
//! `AuthRequired{task}` to the server and `NeedCred{task}` to `authority` and goes on with its
//! mailbox loop; `authority` answers exactly one `Cred` or `NoCred`; after its last spontaneous
//! report the executor sends `ExecDone{task}` (exactly once per `Exec`). Every `CancelCb` is still
//! answered by one `Canceled`, also after `ExecDone`. On the server's `Shutdown` the executor sends
//! `Shutdown` to `authority` and ends. The server is passed `auth = true` (its end condition then
//! also waits for `ExecDone`); in every other scenario `auth = false`, no `authority` is spawned and
//! the executor is the old one, so every earlier export is unchanged. The client's cancel trigger
//! is `Status{1,t1,AuthRequired,false}` with `cancel-auth`, `Status{1,t1,Working,false}` otherwise.
//!
//! Experiment 6 (the experiment-6 design; `sub-2` cells, auth scenarios in columns A and D only): the
//! server also spawns a second subscriber `sub6` (observed) after `sub` and before the client; it
//! runs [`sub6`] (stream 6, `sub`'s column A/D shape) and ends with `SubEnd{6}`. The client sends
//! `Go` to `sub` and then to `sub6` (or `NoGo` to both). The server is passed an [`E6`] with
//! `sub6`'s id; it ends only once it also has `SubEnd{6}`, and routes stream 6 to `sub6`.
//! `rep-0`: the interrupted path is `Submit, AuthRequired` (no `Working`). `cancel-between` (G6):
//! the client runs [`client_cb`]; the server runs a [`Gate`], which sends the client two hidden
//! latches (at `?ExecDone`, and once both `Subscribe`s were taken and no `Tap` is outstanding).
//! Without `sub-2` nothing changes: no `sub6`, `E6::default()`, the old client.

use std::sync::Arc;

use traceforge::program::Entry;
use traceforge::thread::{self, ThreadId};
use traceforge::{
    nondet, recv_msg_block, recv_tagged_msg_block, recv_tagged_msg_block_as, send_msg, send_tagged_msg_as,
    Nondet, Visibility,
};

use crate::msgs::*;

/// The client: streaming send, cancel while the stream is open, read, (re-cancel run) a second
/// cancel, then `Shutdown` to the server. It ends.
///
/// It reads the stream of request 1 until the stream closes. On the first
/// `Status{1,t1,Working,false}` while the stream is open it cancels (request 2) and then also
/// waits for the cancel's answer (any message for request 2). A stream that carried a Message
/// (no task) is followed by the read only; otherwise the read is followed, in the re-cancel run, by
/// a second cancel.
pub fn client(server: ThreadId, recancel: bool) {
    send_msg(server, ToServer::SendStream { req: 1 });
    let (mut canc, mut answered, mut closed, mut message) = (false, false, false, false);
    while !(closed && (!canc || answered)) {
        let m = recv_msg_block::<ToClient>();
        match m {
            ToClient::Status { req: 1, state: State::Working, fin: false, .. } if !canc && !closed => {
                send_msg(server, ToServer::Cancel { req: 2, task: t1() });
                canc = true;
            }
            ToClient::MessageItem { req: 1 } => message = true,
            ToClient::StreamClose { req: 1 } => closed = true,
            _ if m.req() == 2 => answered = true,
            _ => {}
        }
    }
    send_msg(server, ToServer::Get { req: 3, task: t1() });
    while recv_msg_block::<ToClient>().req() != 3 {}
    if recancel && !message {
        send_msg(server, ToServer::Cancel { req: 4, task: t1() });
        while recv_msg_block::<ToClient>().req() != 4 {}
    }
    send_msg(server, ToServer::Shutdown);
}

/// The client of columns A-D (experiment 4; no `recancel`). `!SendStream{1}`; its first response
/// (read by the same loop body as every later one) decides the message to `sub`: `TaskItem{1}` or
/// `Status{1}` -> `!Go{t1}`, anything else (`MessageItem{1}`, `Err{1}`, `StreamClose{1}`) ->
/// `!NoGo`; exactly one of the two, sent before the response is handled (so a first
/// `Status{1,t1,Working,false}` sends `Go` and then the cancel). Column D: neither.
/// Columns A, C, D: then the loop of [`client`], verbatim (one `Cancel{2}` on the first
/// `Status{1,t1,Working,false}` while the stream is open; it ends once the stream closed and a
/// sent cancel was answered). Column B: `!Disconnect{1}` right after `Go`/`NoGo`; no cancel, no
/// loop. Then `!Get{3}`, wait for any answer with request 3, discarding everything else read
/// meanwhile, and `!Shutdown`. Experiment 5: with `cancel_auth` the cancel's trigger is the first
/// `Status{1,t1,AuthRequired,false}` instead (otherwise the same rule).
///
/// Experiment 6 (`sub-2`, `sub6 = Some`): each `Go`/`NoGo` to `sub` is followed at once by the same
/// message to `sub6`. With `sub6 = None` nothing changes.
pub fn client4(server: ThreadId, sub: ThreadId, sub6: Option<ThreadId>, column: Column, cancel_auth: bool) {
    let trigger = if cancel_auth { State::AuthRequired } else { State::Working };
    send_msg(server, ToServer::SendStream { req: 1 });
    let (mut canc, mut answered, mut closed) = (false, false, false);
    let mut first = column != Column::D;
    while !(closed && (!canc || answered)) {
        let m = recv_msg_block::<ToClient>();
        if first {
            first = false;
            let go = matches!(m, ToClient::TaskItem { req: 1, .. } | ToClient::Status { req: 1, .. });
            for s in std::iter::once(sub).chain(sub6) {
                if go {
                    send_msg(s, ToClient::Go { task: t1() });
                } else {
                    send_msg(s, ToClient::NoGo);
                }
            }
        }
        if column == Column::B {
            send_msg(server, ToServer::Disconnect { req: 1 });
            break;
        }
        match m {
            ToClient::Status { req: 1, state, fin: false, .. } if state == trigger && !canc && !closed => {
                send_msg(server, ToServer::Cancel { req: 2, task: t1() });
                canc = true;
            }
            ToClient::StreamClose { req: 1 } => closed = true,
            _ if m.req() == 2 => answered = true,
            _ => {}
        }
    }
    send_msg(server, ToServer::Get { req: 3, task: t1() });
    while recv_msg_block::<ToClient>().req() != 3 {}
    send_msg(server, ToServer::Shutdown);
}

/// The subscriber of columns A-D (experiment 4). Columns A, B, C: read until `Go{task}` or `NoGo`
/// (on `NoGo` the task is `t1`: it subscribes anyway, Q7). Column D: no wait, the task is `t1`.
/// `!Subscribe{5,task}`; columns A, B, D: read until `StreamClose{5}` or `SubErr{5}` (an `Err{5}`
/// is an item: read on); `!End`. Column C: a first response `SubErr{5}` -> `!End`; any other first
/// response -> `!Disconnect{5}`, at once `!Subscribe{6,task}`, read until `StreamClose{6}` or
/// `SubErr{6}`, discarding stream-5 leftovers; `!End`.
pub fn sub(server: ThreadId, column: Column) {
    let task = if column == Column::D {
        t1()
    } else {
        loop {
            match recv_msg_block::<ToClient>() {
                ToClient::Go { task } => break task,
                ToClient::NoGo => break t1(),
                _ => {}
            }
        }
    };
    send_msg(server, ToServer::Subscribe { req: 5, task: task.clone() });
    let mut req = 5;
    if column == Column::C {
        match recv_msg_block::<ToClient>() {
            ToClient::SubErr { req: 5, .. } => {
                send_msg(server, ToServer::End);
                return;
            }
            _ => {
                send_msg(server, ToServer::Disconnect { req: 5 });
                send_msg(server, ToServer::Subscribe { req: 6, task });
                req = 6;
            }
        }
    }
    loop {
        match recv_msg_block::<ToClient>() {
            ToClient::StreamClose { req: r } | ToClient::SubErr { req: r, .. } if r == req => break,
            _ => {}
        }
    }
    send_msg(server, ToServer::End);
}

/// Experiment 6: the tag of the hidden latch (G6), the only tagged message of the benchmark.
pub const LATCH_TAG: u32 = 6;

/// Experiment 6: a visible receive of an untagged message (every message but the latch).
fn recv_visible() -> ToClient {
    recv_tagged_msg_block(|_, tag| tag.is_none())
}

/// Experiment 6: the hidden receive of the next latch; its `n`.
fn recv_latch() -> u32 {
    match recv_tagged_msg_block_as::<_, ToClient>(Visibility::Invisible, |_, tag| tag == Some(LATCH_TAG)) {
        ToClient::Latch { n } => n,
        m => panic!("client: a latch tag on {m:?}"),
    }
}

/// The client of experiment 6's `cancel-between` (G6; the experiment-6 design §1, §5). `!SendStream{1}`;
/// the first latch (the server took `ExecDone`) is taken by a hidden tagged receive, which passes
/// the untagged messages queued before it; then `!Go{t1}` to `sub` and to `sub6`. The second latch
/// (the server took both `Subscribe`s and no `Tap` is outstanding) likewise, then the single
/// `!Cancel{2,t1}`. Neither gate needs any visible receive: not the `Au` item, not stream 1's
/// close. Every other receive is visible and untagged, in the mailbox's fifo order; before each of
/// the three gated sends (`Go` to `sub`, `Go` to `sub6`, `Cancel`) the client receives a
/// nondeterministic number k of the messages the server had sent before the governing latch
/// (0 ≤ k ≤ those not yet received; `Latch{n}` gives their number, so these receives never block).
/// So each gated send is placed on its own among the visible receives of the messages queued
/// before its latch, in fifo order. Intended to give the visible client words of a client that
/// reads its mailbox in order and sends each `Go` at any time after `?ExecDone` and `Cancel` at any
/// time after both `?Tap`s, as far as the messages queued before each latch are concerned.
/// (Server steps can run between the `Go`s and the second latch, e.g. a subscriber attaching and
/// its `Tap`, and under `spec union` an early stream-1 close; a message the server sends to the
/// client then is counted in the second latch, and one sent after it is read after `Cancel`.)
/// Then it drains until stream 1 has closed
/// and the cancel is answered (any message for request 2), `!Get{3}`, waits for any answer with
/// request 3, discarding everything else, and `!Shutdown`.
pub fn client_cb(server: ThreadId, sub: ThreadId, sub6: ThreadId) {
    send_msg(server, ToServer::SendStream { req: 1 });
    let (mut got, mut closed, mut answered) = (0u32, false, false);
    fn take(got: &mut u32, closed: &mut bool, answered: &mut bool) {
        let m = recv_visible();
        *got += 1;
        match m {
            ToClient::StreamClose { req: 1 } => *closed = true,
            _ if m.req() == 2 => *answered = true,
            _ => {}
        }
    }
    // Before a gated send: k of the `n - got` messages queued before the latch (no choice point
    // when there is none).
    fn some_of(n: u32, got: &mut u32, closed: &mut bool, answered: &mut bool) {
        let left = (n - *got) as usize;
        let k = if left == 0 { 0 } else { (0..=left).nondet() };
        for _ in 0..k {
            take(got, closed, answered);
        }
    }
    let n = recv_latch();
    some_of(n, &mut got, &mut closed, &mut answered);
    send_msg(sub, ToClient::Go { task: t1() });
    some_of(n, &mut got, &mut closed, &mut answered);
    send_msg(sub6, ToClient::Go { task: t1() });
    let n = recv_latch();
    some_of(n, &mut got, &mut closed, &mut answered);
    send_msg(server, ToServer::Cancel { req: 2, task: t1() });
    while !(closed && answered) {
        take(&mut got, &mut closed, &mut answered);
    }
    send_msg(server, ToServer::Get { req: 3, task: t1() });
    while recv_visible().req() != 3 {}
    send_msg(server, ToServer::Shutdown);
}

/// Experiment 6's second subscriber (`sub-2`; columns A and D only): `sub`'s column A/D script on
/// stream 6. Column A: read until `Go{task}` or `NoGo` (on `NoGo` the task is `t1`); column D: no
/// wait, the task is `t1`. `!Subscribe{6,task}`; read until `StreamClose{6}` or `SubErr{6}`;
/// `!SubEnd{6}` (identifiable against `sub`'s `End`).
pub fn sub6(server: ThreadId, column: Column) {
    assert!(matches!(column, Column::A | Column::D), "sub6: columns A and D only");
    let task = if column == Column::D {
        t1()
    } else {
        loop {
            match recv_msg_block::<ToClient>() {
                ToClient::Go { task } => break task,
                ToClient::NoGo => break t1(),
                _ => {}
            }
        }
    };
    send_msg(server, ToServer::Subscribe { req: 6, task });
    loop {
        match recv_msg_block::<ToClient>() {
            ToClient::StreamClose { req: 6 } | ToClient::SubErr { req: 6, .. } => break,
            _ => {}
        }
    }
    send_msg(server, ToServer::SubEnd { req: 6 });
}

/// Experiment 6: what a server is passed beyond experiment 5's arguments; all off
/// (`E6::default()`) outside `sub-2` cells.
#[derive(Clone, Copy, Default)]
pub struct E6 {
    /// `sub6`'s id (`sub-2`): stream 6 goes to it, and the server also waits for its `SubEnd{6}`.
    pub sub6: Option<ThreadId>,
    /// `cancel-between`: run the [`Gate`]; `spec` also applies M22-E6.
    pub cb: bool,
    /// `union`: `spec` runs the labelled acceptance union (the experiment-6 design §6).
    pub union: bool,
    /// `fix668`: `implf` runs the fixed between-turns release.
    pub fix668: bool,
}

/// Experiment 6, G6's hidden scheduling latch, on the server's side (a harness device, the same in
/// every server; no SDK or specification counterpart). The server reports every message it sends
/// to the client ([`Gate::sent`]) and, after each step (after all of the step's sends),
/// [`Gate::after`]. Latch 1 goes out at the end of the step that took `ExecDone`; latch 2 at the end
/// of the first step after which both `Subscribe{5}` and `Subscribe{6}` were taken and no `Tap` is
/// outstanding (in the E6 cell: the step of the later of `?Tap5`, `?Tap6`). Each is
/// `Latch{n}`, n = the messages sent to the client before it, sent with an `Invisible` annotation
/// and the tag [`LATCH_TAG`]: in no exported word. Off (`cb` false): it sends nothing.
pub struct Gate {
    on: bool,
    client: ThreadId,
    sent: u32,
    xd: bool,
    subs: u32,
    stage: u8,
}

impl Gate {
    pub fn new(on: bool, client: ThreadId) -> Self {
        Gate { on, client, sent: 0, xd: false, subs: 0, stage: 0 }
    }

    /// One message sent by the server to the client.
    pub fn sent(&mut self) {
        self.sent += 1;
    }

    /// The end of a step that received `m` (`taps_out`: a `Tap` is still outstanding after it).
    pub fn after(&mut self, m: &ToServer, taps_out: bool) {
        if !self.on {
            return;
        }
        match m {
            ToServer::ExecDone { .. } => self.xd = true,
            ToServer::Subscribe { .. } => self.subs += 1,
            _ => {}
        }
        if self.stage == 0 && self.xd {
            self.stage = 1;
            send_tagged_msg_as(self.client, Visibility::Invisible, LATCH_TAG, ToClient::Latch { n: self.sent });
        }
        if self.stage == 1 && self.subs == 2 && !taps_out {
            self.stage = 2;
            send_tagged_msg_as(self.client, Visibility::Invisible, LATCH_TAG, ToClient::Latch { n: self.sent });
        }
    }
}

/// The agent's answer to `Exec`, as a nondeterministic procedure (`call_llm`): a plain Message
/// (`Reply`), or a task: first report `Submit` (the Task object first) or `Working` (a status
/// first); then `Completed` at once, or `Working` and then `Completed` or nothing more (it keeps
/// working).
pub fn call_llm(server: ThreadId, task: String) {
    call_llm_fixed(server, task, Fixed::default())
}

/// Choices of [`call_llm`] fixed in advance, used only to split an exploration into parts: the
/// Message (`Some(true)`) or a task (`Some(false)`); the first report `Submit` (`Some(true)`) or
/// `Working`; `Completed` at once (`Some(true)`) or `Working` first. Experiment 5: the credential
/// outcome of branch (c) (`None`: open, as `auth-all`; read only by [`exec_auth`] and [`authority`]).
#[derive(Clone, Copy, Default)]
pub struct Fixed {
    pub message: Option<bool>,
    pub submit: Option<bool>,
    pub complete: Option<bool>,
    pub auth: Option<Auth>,
    /// `rep-1`: [`call_llm_auth`]'s interrupted path after a first `Working` reports no second one.
    pub rep1: bool,
    /// Experiment 6, `rep-0` (with `part-tasks`): [`call_llm_auth`]'s interrupted path after
    /// `Submit` reports no `Working` (`Submit, AuthRequired`).
    pub rep0: bool,
}

/// [`call_llm`] with some choices fixed (see [`Fixed`]).
pub fn call_llm_fixed(server: ThreadId, task: String, fx: Fixed) {
    if fx.message.unwrap_or_else(nondet) {
        send_msg(server, ToServer::Reply { task });
        return;
    }
    if fx.submit.unwrap_or_else(nondet) {
        send_msg(server, ToServer::Submit { task: task.clone() });
    } else {
        send_msg(server, ToServer::Working { task: task.clone() });
    }
    if fx.complete.unwrap_or_else(nondet) {
        send_msg(server, ToServer::Completed { task });
    } else {
        send_msg(server, ToServer::Working { task: task.clone() });
        if nondet() {
            send_msg(server, ToServer::Completed { task });
        }
    }
}

/// The executor. With `llm`, on `Exec` it runs [`call_llm`]. Otherwise (the former fixed
/// scripts): in variant A report `Submit` first; report `Working`; then exec branch (a) finish at
/// once (`Completed`) or exec branch (b) keep working (an execution that has not returned). On
/// every `CancelCb`: exactly one `Canceled`, whatever it sent before (a `Completed` already sent
/// stays in flight). On `Shutdown`: it ends.
pub fn exec(server: ThreadId, task_first: bool, llm: bool) {
    exec_fixed(server, task_first, llm, Fixed::default())
}

/// [`exec`] with some choices of [`call_llm`] fixed (see [`Fixed`]).
pub fn exec_fixed(server: ThreadId, task_first: bool, llm: bool, fx: Fixed) {
    loop {
        match recv_msg_block::<ToExec>() {
            ToExec::Exec { task } if llm => call_llm_fixed(server, task, fx),
            ToExec::Exec { task } => {
                if task_first {
                    send_msg(server, ToServer::Submit { task: task.clone() });
                }
                send_msg(server, ToServer::Working { task: task.clone() });
                if nondet() {
                    send_msg(server, ToServer::Completed { task });
                }
            }
            ToExec::CancelCb { task } => send_msg(server, ToServer::Canceled { task }),
            ToExec::Shutdown => return,
            m => panic!("exec: unexpected {m:?}"),
        }
    }
}

/// Experiment 5: [`call_llm_fixed`] with branch (c) in place of the choice "`Completed` or nothing
/// more" after the second `Working` (env.rs:184 before experiment 5). The paths without the
/// interruption end with `ExecDone`; the interrupted path sends `AuthRequired` to the server and
/// `NeedCred` to `authority`, and returns `true` (the executor now waits for the credential).
fn call_llm_auth(server: ThreadId, authority: ThreadId, task: String, fx: Fixed) -> bool {
    if fx.message.unwrap_or_else(nondet) {
        send_msg(server, ToServer::Reply { task: task.clone() });
        send_msg(server, ToServer::ExecDone { task });
        return false;
    }
    let submit = fx.submit.unwrap_or_else(nondet);
    if submit {
        send_msg(server, ToServer::Submit { task: task.clone() });
    } else {
        send_msg(server, ToServer::Working { task: task.clone() });
    }
    if fx.complete.unwrap_or_else(nondet) {
        send_msg(server, ToServer::Completed { task: task.clone() });
        send_msg(server, ToServer::ExecDone { task });
        return false;
    }
    // `rep-1` (reduced cells): after a first `Working` no second one before the interruption; after
    // a first `Submit` the `Working` stays (it is the only one). Experiment 6, `rep-0` (only with
    // `part-tasks`, so after `Submit`): no `Working` at all (the experiment-6 design §1, Submitted ->
    // AuthRequired).
    if !(fx.rep1 && !submit) && !fx.rep0 {
        send_msg(server, ToServer::Working { task: task.clone() });
    }
    send_msg(server, ToServer::AuthRequired { task: task.clone() });
    send_msg(authority, ToClient::NeedCred { task });
    true
}

/// Experiment 5: the executor of the auth scenarios. First it spawns `authority` with its own id.
/// On `Exec`: with `llm` [`call_llm_auth`]; otherwise the former script (variant A `Submit`;
/// `Working`) with branch (c) in place of its choice "`Completed` or nothing more" (env.rs:209
/// before experiment 5): `AuthRequired` to the server, `NeedCred` to `authority`. On `Cred`: if no
/// cancel callback has been answered, `Completed` (c1) or `Working` then `Completed` (c2), as fixed
/// by `fx.auth` or open; after an answered callback, no report; then `ExecDone`. On `NoCred`:
/// `ExecDone`. On every `CancelCb`: one `Canceled`, at any time. On `Shutdown`: `Shutdown` to
/// `authority` and end; a `Shutdown` received while the credential is still awaited is remembered
/// and acted on once the answer is handled (a guard: the server sends `Shutdown` only after
/// `ExecDone`, which follows the answer).
pub fn exec_auth(server: ThreadId, task_first: bool, llm: bool, fx: Fixed) {
    let me = thread::current().id();
    let auth = fx.auth;
    let authority = thread::Builder::new()
        .name("authority".to_string())
        .spawn(move || authority(me, auth))
        .unwrap()
        .thread()
        .id();
    let (mut waiting, mut canceled, mut shutdown) = (false, false, false);
    loop {
        match recv_msg_block::<ToExec>() {
            ToExec::Exec { task } if llm => {
                assert!(!waiting, "exec: a second Exec while a credential is awaited");
                waiting = call_llm_auth(server, authority, task, fx);
            }
            ToExec::Exec { task } => {
                assert!(!waiting, "exec: a second Exec while a credential is awaited");
                if task_first {
                    send_msg(server, ToServer::Submit { task: task.clone() });
                }
                send_msg(server, ToServer::Working { task: task.clone() });
                send_msg(server, ToServer::AuthRequired { task: task.clone() });
                send_msg(authority, ToClient::NeedCred { task });
                waiting = true;
            }
            ToExec::CancelCb { task } => {
                send_msg(server, ToServer::Canceled { task });
                canceled = true;
            }
            ToExec::Cred { task } => {
                assert!(waiting, "exec: a credential nobody asked for");
                waiting = false;
                if !canceled {
                    let c2 = match fx.auth {
                        Some(Auth::C1) => false,
                        Some(Auth::C2) => true,
                        None => nondet(),
                        Some(Auth::C0) => panic!("exec: a credential under auth-c0"),
                    };
                    if c2 {
                        send_msg(server, ToServer::Working { task: task.clone() });
                    }
                    send_msg(server, ToServer::Completed { task: task.clone() });
                }
                send_msg(server, ToServer::ExecDone { task });
            }
            ToExec::NoCred { task } => {
                assert!(waiting, "exec: an answer nobody asked for");
                waiting = false;
                send_msg(server, ToServer::ExecDone { task });
            }
            ToExec::Shutdown => shutdown = true,
            m => panic!("exec: unexpected {m:?}"),
        }
        if shutdown && !waiting {
            send_msg(authority, ToClient::Shutdown);
            return;
        }
    }
}

/// Experiment 5: the credential authority (unobserved, not a daemon). On `NeedCred{task}` from the
/// executor: exactly one answer, `NoCred{task}` under c0, `Cred{task}` under c1/c2, either when the
/// outcome is open (`auth-all`). On `Shutdown` from the executor: it ends.
pub fn authority(exec: ThreadId, auth: Option<Auth>) {
    loop {
        match recv_msg_block::<ToClient>() {
            ToClient::NeedCred { task } => {
                let cred = match auth {
                    Some(Auth::C0) => false,
                    Some(Auth::C1 | Auth::C2) => true,
                    None => nondet(),
                };
                if cred {
                    send_msg(exec, ToClient::Cred { task });
                } else {
                    send_msg(exec, ToClient::NoCred { task });
                }
            }
            ToClient::Shutdown => return,
            m => panic!("authority: unexpected {m:?}"),
        }
    }
}

/// The executor's choices fixed by `Args::part` and `Args::done` (the experiment-4 vocabulary §2), and experiment 5's
/// `Args::auth`.
fn fixed_of(args: Args) -> Fixed {
    let (message, submit) = match args.part {
        Part::All => (None, None),
        Part::Msg => (Some(true), None),
        Part::TaskS => (Some(false), Some(true)),
        Part::TaskW => (Some(false), Some(false)),
    };
    let complete = match args.done {
        Done::Any => None,
        Done::Yes => Some(true),
        Done::No => Some(false),
    };
    Fixed { message, submit, complete, auth: args.auth.fixed(), rep1: args.rep1, rep0: args.rep0 }
}

/// Spawns `server`; the server's thread first spawns `exec`, then (columns A-D) `sub`, then
/// `client`, and runs `server(client, sub, exec, auth, e6)` (`sub = None` in column `Old`; `auth`
/// true only in an auth scenario), which must end as described above. The main thread waits for the
/// server. Experiment 5: in an auth scenario the executor is [`exec_auth`] with every choice of
/// `Args` (`part`, `done`, `auth`), whether or not `part` splits. Experiment 6 (`sub-2`): `sub6` is
/// spawned after `sub` and before the client; the client is [`client_cb`] under `cancel-between`,
/// [`client4`] otherwise; `e6` carries `sub6` and the switches. Elsewhere `e6 = E6::default()`.
pub fn launch(args: Args, server: fn(ThreadId, Option<ThreadId>, ThreadId, bool, E6)) {
    let named = |n: &str| thread::Builder::new().name(n.to_string());
    let srv = named("server")
        .spawn(move || {
            let me = thread::current().id();
            let named = |n: &str| thread::Builder::new().name(n.to_string());
            let ex = if args.auth.on() {
                let fx = fixed_of(args);
                named("exec").spawn(move || exec_auth(me, args.task_first, args.llm, fx)).unwrap().thread().id()
            } else if args.part == Part::All {
                named("exec").spawn(move || exec(me, args.task_first, args.llm)).unwrap().thread().id()
            } else {
                let fx = fixed_of(args);
                named("exec").spawn(move || exec_fixed(me, args.task_first, args.llm, fx)).unwrap().thread().id()
            };
            if args.column == Column::Old {
                let cl = named("client").spawn(move || client(me, args.recancel)).unwrap().thread().id();
                server(cl, None, ex, false, E6::default());
            } else {
                let col = args.column;
                let ca = args.cancel_auth;
                let sb = named("sub").spawn(move || sub(me, col)).unwrap().thread().id();
                let sb6 = if args.sub2 {
                    Some(named("sub6").spawn(move || sub6(me, col)).unwrap().thread().id())
                } else {
                    None
                };
                let cl = if args.cancel_between {
                    let s6 = sb6.expect("cancel-between runs with sub-2");
                    named("client").spawn(move || client_cb(me, sb, s6)).unwrap().thread().id()
                } else {
                    named("client").spawn(move || client4(me, sb, sb6, col, ca)).unwrap().thread().id()
                };
                let e6 = E6 { sub6: sb6, cb: args.cancel_between, union: args.union, fix668: args.fix668 };
                server(cl, Some(sb), ex, args.auth.on(), e6);
            }
        })
        .unwrap();
    srv.join().unwrap();
}

/// The delegating executor of server A (delegation scenario). It is A's executor and, towards
/// server B, a client with requests 1 (streaming send) and 2 (cancel). Event script:
/// * `Exec{t}` from A: with `llm`, first a choice: answer locally ([`call_llm`] towards A; then
///   every `CancelCb` from A is answered by one `Canceled` to A, and B is never asked), or delegate
///   as follows. Delegating: in variant A `Submit{t}` to A; `Working{t}` to A; `SendStream{1}` to B.
/// * from B, stream 1, `MessageItem{1}` (B answered without a task): remembered; at
///   `StreamClose{1}` it counts as B's completion.
/// * from B, stream 1: `TaskItem` and non-final `Status`: nothing. A final `Status{..,c,true}`:
///   `c` is remembered. `Err{1,..}`: nothing (not relayed). `StreamClose{1}`: if the remembered
///   final state is `Completed`, `Completed{t}` to A (once); then the cancel check below.
/// * `CancelCb{t}` from A (at most one): `Cancel{2,t1}` to B; then the cancel check. With `gated`,
///   the `Cancel{2,t1}` is sent only once B's `Status{1,t1,Working,false}` has arrived: a callback
///   received earlier is remembered and the cancel goes out when that status arrives; if B's stream
///   closes first (before or after the callback), no downstream cancel is sent and the callback
///   counts as answered.
/// * from B, the answer to request 2 (any message with req 2): remembered; then the cancel check.
/// * cancel check: once a callback was received, B's answer to request 2 has arrived and B's
///   stream has closed, exactly one `Canceled{t}` to A.
/// * `Shutdown` from A: `Shutdown` to B, and it ends.
pub fn exec_a(a: ThreadId, b: ThreadId, task_first: bool, gated: bool, llm: bool, split: u8) {
    let (mut b_final, mut b_closed) = (None::<State>, false);
    let (mut b_working, mut cancel_due, mut b_message, mut local) = (false, false, false, false);
    let (mut cb, mut answered, mut completed_sent, mut canceled_sent) = (false, false, false, false);
    loop {
        let m = recv_msg_block::<ToClient>();
        match m {
            ToClient::Exec { task } if llm && (split == 1 || (split == 0 && nondet())) => {
                // The agent answers by itself, without delegating; B is never asked.
                local = true;
                call_llm(a, task);
            }
            ToClient::Exec { task } => {
                if task_first {
                    send_msg(a, ToServer::Submit { task: task.clone() });
                }
                send_msg(a, ToServer::Working { task });
                send_msg(b, ToServer::SendStream { req: 1 });
            }
            ToClient::CancelCb { task } if local => send_msg(a, ToServer::Canceled { task }),
            ToClient::CancelCb { .. } => {
                assert!(!cb, "execA: one cancel callback");
                cb = true;
                if !gated || b_working {
                    send_msg(b, ToServer::Cancel { req: 2, task: t1() });
                } else if b_closed {
                    // Gated, and B's stream already closed without a working status: nothing is left
                    // to cancel downstream; the callback is settled without a downstream cancel.
                    answered = true;
                } else {
                    cancel_due = true;
                }
            }
            ToClient::Shutdown => {
                send_msg(b, ToServer::Shutdown);
                return;
            }
            ToClient::Status { req: 1, state, fin: true, .. } => b_final = Some(state),
            ToClient::Status { req: 1, state: State::Working, fin: false, .. } => {
                b_working = true;
                if cancel_due {
                    cancel_due = false;
                    send_msg(b, ToServer::Cancel { req: 2, task: t1() });
                }
            }
            ToClient::TaskItem { req: 1, .. } | ToClient::Status { req: 1, .. } | ToClient::Err { req: 1, .. } => {}
            ToClient::MessageItem { req: 1 } => b_message = true,
            ToClient::StreamClose { req: 1 } => {
                b_closed = true;
                if cancel_due {
                    // Gated: B's stream closed before any working status (B answered with a Message,
                    // or finished without publishing one), so there is nothing left to cancel
                    // downstream; the callback is settled without a downstream cancel.
                    cancel_due = false;
                    answered = true;
                }
                if (b_final == Some(State::Completed) || b_message) && !completed_sent {
                    completed_sent = true;
                    send_msg(a, ToServer::Completed { task: t1() });
                }
            }
            _ if m.req() == 2 => answered = true,
            m => panic!("execA: unexpected {m:?}"),
        }
        if cb && answered && b_closed && !canceled_sent {
            canceled_sent = true;
            send_msg(a, ToServer::Canceled { task: t1() });
        }
    }
}

/// The delegation scenario's launcher. Spawn tree (thread names in quotes): main spawns
/// "serverA"; serverA spawns "execA" and "client", then runs `server(client, None, execA)`; execA spawns
/// "serverB", then runs [`exec_a`]; serverB spawns "execB" (the one-server executor, [`exec`]), then runs
/// `server(execA, None, execB)`. Both servers run the same `server` function. The main thread waits for
/// serverA. Shutdown chain: client -> serverA -> execA -> serverB -> execB.
pub fn launch2(args: Args, server: fn(ThreadId, Option<ThreadId>, ThreadId, bool, E6)) {
    let named = |n: &str| thread::Builder::new().name(n.to_string());
    let srv_a = named("serverA")
        .spawn(move || {
            let a = thread::current().id();
            let named = |n: &str| thread::Builder::new().name(n.to_string());
            let ea = named("execA")
                .spawn(move || {
                    let ea = thread::current().id();
                    let named = |n: &str| thread::Builder::new().name(n.to_string());
                    let b = named("serverB")
                        .spawn(move || {
                            let b = thread::current().id();
                            let named = |n: &str| thread::Builder::new().name(n.to_string());
                            let opt = |v: u8| match v {
                                1 => Some(true),
                                2 => Some(false),
                                _ => None,
                            };
                            let fx = Fixed {
                                message: match args.split {
                                    3 => Some(true),
                                    4 => Some(false),
                                    _ => None,
                                },
                                submit: opt(args.b_kind),
                                complete: opt(args.b_cont),
                                auth: None,
                                rep1: false,
                                rep0: false,
                            };
                            let eb = named("execB").spawn(move || exec_fixed(b, args.task_first, args.llm, fx)).unwrap().thread().id();
                            server(ea, None, eb, false, E6::default());
                        })
                        .unwrap()
                        .thread()
                        .id();
                    exec_a(a, b, args.task_first, args.gated, args.llm, args.split);
                })
                .unwrap()
                .thread()
                .id();
            let cl = named("client").spawn(move || client(a, args.recancel)).unwrap().thread().id();
            server(cl, None, ea, false, E6::default());
        })
        .unwrap();
    srv_a.join().unwrap();
}

/// An entry point running `run(args)`.
pub fn entry(args: Args, run: fn(Args)) -> Entry {
    Arc::new(move || run(args))
}
