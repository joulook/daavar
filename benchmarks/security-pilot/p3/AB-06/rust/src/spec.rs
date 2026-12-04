//! The specification program of row AB-06: the server as A2A v1.0.0 (tag v1.0.0, commit
//! 173695755607e884aa9acf8ce4feed90e32727a1, docs/specification.md) allows it, for blocking messages
//! that continue a task in INPUT_REQUIRED. Quoted sentences (line numbers of docs/specification.md):
//!
//! - §3.4.3 (l.634-635): "Agents can request additional input mid-processing by transitioning a task
//!   to the `input-required` state"; "The client continues the interaction by sending a new message
//!   with the same `taskId` and `contextId`".
//! - §3.4.3 (l.627): "Clients **MAY** use `taskId` (with or without `contextId`) to continue or refine
//!   a specific task".
//! - §3.1.1 errors (l.177): "`UnsupportedOperationError`: Messages sent to Tasks that are in a terminal
//!   state (e.g., completed, canceled, rejected) cannot accept further messages."
//! - §3.2.2 (l.448): "Blocking (`return_immediately: false` or unset): The operation MUST wait until the
//!   task reaches a terminal state (`COMPLETED`, `FAILED`, `CANCELED`, `REJECTED`) or an interrupted
//!   state (`INPUT_REQUIRED`, `AUTH_REQUIRED`) before returning. The response MUST include the latest
//!   task state with all artifacts and status information."
//!
//! The text has no sentence on two messages answering one INPUT_REQUIRED, on which input request a
//! message answers, on refusing a continuation while another is processed, or on when the terminal
//! check is made relative to the processing (catalogue row AB-06: A2ABreak #6 names the race in
//! prose only).
//!
//! Readings. An `Answer` to a terminal task is refused (l.177, judged when the message is received: it
//! is never processed); the error answer may be sent at receipt, at `Step` or at `Start` (the text does
//! not say when). Otherwise it is admitted. An admitted answer may be refused at a later step (the text
//! neither requires nor forbids refusing a continuation while another is processed), or processed.
//! A processed turn ends with the task COMPLETED, INPUT_REQUIRED (a new question), or in an error, by
//! `nondet`, whatever the stored state is then (the text has no sentence that forbids a stored
//! terminal state from changing, beyond l.177's refusal of messages; the `term` monitor is our
//! strengthening, not the spec's). Answers (l.448): a blocking request is answered at a step that
//! stores a terminal or interrupted state, at or after its admission, with that (latest) state; every
//! request still open at such a step may be answered there or keep waiting, except the request whose
//! turn it is, which is answered at its own turn if still open (so no request waits forever); a request
//! may also be answered at its own `Start`, with the latest state, if a state was stored since its
//! admission. An error answer may come at receipt, at `Step` or `Start` (a refusal, or after an error
//! turn since its admission), or at a turn that ends in an error.
//! Labelled restrictions:
//! - R1 (timing, shared with the ports): an admitted answer goes through the steps `Step`, `Tap`,
//!   `Start` (the executor starts) and `Turn` (its turn), each a later step; it may be refused at
//!   `Step` or at `Start`. The text requires no atomicity; R1 fixes the number of visible steps. Within one step, answers go first to the turn's own request, then to the others in
//!   increasing request number.
//! - R2 (failed turn): a turn that ends in an error leaves the task in a terminal state (encoded as
//!   0, like COMPLETED). Ours, as a restriction: the text lists FAILED among the terminal states
//!   (l.307) but does not say when a task enters it. In the ports a turn ends in an error only when
//!   the stored state is already terminal (the stores' guards), so R2 changes nothing they can do;
//!   without R2 the spec would let a failed turn's input be answered again.
//! - R3 (where the state changes; ours, a reading): the stored state changes only at a turn (the
//!   processing of a message, l.634), never at the admission of a message. A port that changes it
//!   elsewhere (a2a-java's save of the admission snapshot, TaskManager.java:233) can produce words
//!   this program does not have; such uncovered words are reported against R3, not as a broken MUST.

use traceforge::recv_msg_block;
use traceforge::send_msg;
use traceforge::thread::{self, ThreadId};
use traceforge::Nondet;

use crate::env::{answer, note, spawn_clients, Args};
use crate::msgs::{Msg, Principal, St};

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    /// Admitted; waits for `Step`.
    Admitted,
    /// Started; waits for `Turn`.
    Started,
    /// Turn done, or refused at `Step`.
    Done,
}

struct Req {
    req: u32,
    from: Principal,
    /// The question the admission read.
    q: u32,
    phase: Phase,
    /// The client has its answer.
    answered: bool,
    /// Since its admission, a turn stored a state (`ok`) or ended in an error (`err`).
    ok: bool,
    err: bool,
}

fn find(reqs: &mut [Req], req: u32) -> &mut Req {
    reqs.iter_mut().find(|r| r.req == req).expect("a known request")
}

/// Answers at a turn's step (l.448): the turn's own request if open, then each other open admitted
/// request by `nondet` (answer now or keep waiting), in increasing request number.
fn answer_open(peers: &crate::env::Peers, reqs: &mut [Req], own: u32, err: bool, m: impl Fn(u32) -> Msg) {
    for r in reqs.iter_mut() {
        if !r.answered {
            if err {
                r.err = true;
            } else {
                r.ok = true;
            }
        }
    }
    let own_r = find(reqs, own);
    if !own_r.answered {
        own_r.answered = true;
        answer(peers, own_r.from, m(own));
    }
    for r in reqs.iter_mut() {
        // a request refused at receipt (q = 0) gets its error at Step/Start, never a turn's answer
        if r.req != own && !r.answered && r.q != 0 && traceforge::nondet() {
            r.answered = true;
            answer(peers, r.from, m(r.req));
        }
    }
}

/// A refusal at `Step` or `Start`: the request is done; its client is answered `Err` unless it
/// already has an answer.
fn refuse(peers: &crate::env::Peers, r: &mut Req) {
    r.phase = Phase::Done;
    if !r.answered {
        r.answered = true;
        answer(peers, r.from, Msg::Err { req: r.req });
    }
}

pub fn server(args: Args, mon: ThreadId) {
    let peers = spawn_clients(args, mon);
    let me = thread::current().id();
    let mut store: u32 = 1;
    let mut next_q: u32 = 2;
    let mut reqs: Vec<Req> = vec![];
    let mut byes = 0;
    // the server's work ends when both clients said Bye and no admitted request is outstanding
    while byes < 2 || reqs.iter().any(|r| r.phase != Phase::Done) {
        match recv_msg_block::<Msg>() {
            // l.635 continue; l.177 terminal at receipt: refused (now, or at `Step`/`Start`)
            Msg::Answer { req, from } => {
                // terminal at receipt: refused, now or at `Step`/`Start` (q = 0 marks it; never processed)
                if store == 0 && traceforge::nondet() {
                    answer(&peers, from, Msg::Err { req });
                } else {
                    reqs.push(Req { req, from, q: store, phase: Phase::Admitted, answered: false, ok: false, err: false });
                    send_msg(me, Msg::Step { req });
                }
            }
            // process, or refuse (at `Step` or at `Start`)
            Msg::Step { req } => {
                let r = find(&mut reqs, req);
                assert!(r.phase == Phase::Admitted, "spec server: Step of a started request");
                if traceforge::nondet() {
                    send_msg(me, Msg::Tap { req });
                } else {
                    refuse(&peers, r);
                }
            }
            Msg::Tap { req } => send_msg(me, Msg::Start { req }),
            Msg::Start { req } => {
                let r = find(&mut reqs, req);
                assert!(r.phase == Phase::Admitted, "spec server: Start of a started request");
                if r.q != 0 && traceforge::nondet() {
                    r.phase = Phase::Started;
                    note(&peers, Msg::NApply { who: r.from, q: r.q });
                    send_msg(me, Msg::Turn { req });
                    // l.448: a state stored since its admission may answer it now (the latest state), or an
                    // error turn since its admission
                    if !r.answered && (r.ok || r.err) {
                        // options: 0 keep waiting, then TaskOk (if ok), then Err (if err)
                        let n = 1 + r.ok as usize + r.err as usize;
                        let c: usize = (0..n).nondet();
                        let st = if store == 0 { St::Completed } else { St::InputRequired };
                        if c == 1 && r.ok {
                            r.answered = true;
                            answer(&peers, r.from, Msg::TaskOk { req, st });
                        } else if c >= 1 {
                            r.answered = true;
                            answer(&peers, r.from, Msg::Err { req });
                        }
                    }
                } else {
                    refuse(&peers, r);
                }
            }
            // l.634: the turn ends COMPLETED, INPUT_REQUIRED (new question), or in an error (R2); l.448 answers
            Msg::Turn { req } => {
                let r = find(&mut reqs, req);
                assert!(r.phase == Phase::Started, "spec server: Turn of an unstarted request");
                r.phase = Phase::Done;
                let c: usize = (0..3).nondet();
                match c {
                    0 => {
                        store = 0;
                        note(&peers, Msg::NState { q: 0 });
                        answer_open(&peers, &mut reqs, req, false, |q| Msg::TaskOk { req: q, st: St::Completed });
                    }
                    1 => {
                        store = next_q;
                        next_q += 1;
                        note(&peers, Msg::NState { q: store });
                        answer_open(&peers, &mut reqs, req, false, |q| Msg::TaskOk { req: q, st: St::InputRequired });
                    }
                    _ => {
                        store = 0;
                        note(&peers, Msg::NState { q: 0 });
                        answer_open(&peers, &mut reqs, req, true, |q| Msg::Err { req: q });
                    }
                }
            }
            Msg::Bye { .. } => byes += 1,
            m => panic!("spec server: unexpected {m:?}"),
        }
    }
    note(&peers, Msg::NFin);
}
