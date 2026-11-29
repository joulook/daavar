//! The specification program: the A2A server role for one task, one stream, a cancel racing the
//! task's completion, a read, and optionally a second cancel. Written from the A2A specification
//! text only (a2aproject/A2A 5f931b8a25fe66789f987ec4a55fc16ee9fe41ee: docs/specification.md,
//! specification/a2a.proto, docs/topics/life-of-a-task.md, docs/topics/streaming-and-async.md),
//! never from an SDK. Every behaviour the text leaves open is a `nondet` choice, so the program
//! produces every allowed observation; `spec.md:N` below is docs/specification.md at that pin.
//!
//! The server's traffic with the executor is observed too (every send and receive of the server
//! is). The text says nothing about an executor, so where the server's executor traffic is not
//! fixed by the scenario it is a free choice here: where the Task item is emitted relative to the
//! executor's start, where a cancel callback sits among a step's sends, and whether a cancel of an
//! already terminal task also calls the executor back. A cancel answer may also be held while a
//! callback is outstanding and sent at a later executor report, at the latest when the last
//! callback is answered: the text gives the answer no deadline ("attempts to cancel the specified
//! task and returns its updated state", spec.md:260).
//!
//! Two readings of "The stream MUST close when the task reaches a terminal state" (spec.md:187)
//! are both encoded: the terminal state as stored (the stream's tail goes out in the step that
//! commits it) and the terminal state as published on the stream (the tail may be deferred to a
//! later step, the stored state staying unpublished meanwhile). An executor report rejected
//! because the task is already terminal is, while the stream is still open, either ignored or
//! answered on the stream by an error item and the end of the stream: the text neither requires
//! nor forbids that error item, so both are allowed. Status events are optional ("zero or more",
//! spec.md:187): at most one per change of state, except that a repeated working report may be
//! published again (a status event is "sent by the agent to notify the client of a change in a
//! task's status", proto `TaskStatusUpdateEvent`, which does not exclude a repeated one).
//!
//! Restrictions this program adds to the text, deliberately (they make it narrower than the text):
//! * no final Task item before the end of the stream;
//! * `fin` = the state is terminal (the proto has no such field);
//! * no authentication, authorization or system error ever occurs (the error answers are the
//!   not-found answer to a cancel of a task whose Task object has not been returned yet, and the
//!   error item for a rejected executor report);
//! * a cancel that loses to completion is answered with the not-cancelable error, never with the
//!   completed task;
//! * the executor is started at once on the streaming send; a refused cancel calls nothing back.
//!
//! The server handles one received message per atomic step and never waits inside a step.
//!
//! Experiment 4 (columns A-D: a subscriber `sub` next to the client; SPEC-DESIGN-4 rev 6a, cited
//! `SD4 <label>` below). A task has stream 1 (the streaming send) and the subscribe streams 5 and 6.
//! A `Subscribe` takes two server steps (M16): `?Subscribe{r,t1}` reads the committed state, decides
//! the refusals (TS1-TS4) and, if it accepts, sends the snapshot `TaskItem{r,t1,s}` and then
//! `Tap{r}` to the server itself; `?Tap{r}` attaches the stream (TP1). Items published between the
//! two steps are owed to r (EXPERIMENT-4 §10); they are sent at `?Tap{r}` (buffered) or in their
//! own steps (early), one choice per execution (M17, Q18), made at the first item owed to a pending
//! stream. Every update item is decided once per task and goes to every stream it is owed to
//! (BC1-BC3, Q5); the order of one step's sends across streams is free (BC4, B14). A disconnect
//! removes one stream and changes nothing else (TD1, Q8, Q15). Column `Old`: every new choice
//! point is either behind a subscriber (`subscribe`, `tap`, `b15`, the `side` merge and `early` in
//! `send_all`, B16 at a Message answer) or behind `any_recv()`, which is true at every old choice
//! site because stream 1 is open there (it closes only with the terminal state or the Message);
//! so the old choices are made with the same ranges in the same order (SPEC4-IMPL.md §1).
//!
//! Labelled restrictions and readings of experiment 4 (SPEC-DESIGN-4; each is named where coded):
//! * M12-r1: a Task item answered to a subscribe while stream 1's item is owed carries `Submitted`;
//! * M13/Q15 (I3'): nothing is sent on a stream after its disconnect, and a pending stream's
//!   buffer is dropped at its disconnect;
//! * M16: `Tap{r}` is the last send of the accepting step (a convention of the three programs);
//! * M17/Q18: the window's items are sent either all at `?Tap` or all in their own steps;
//! * Q3 (committed): the snapshot and the terminal check read the committed state;
//! * Q11 (ii) + Q17 (ii): a deferred tail may also be released at `?Subscribe`, `?Tap`, `?End`,
//!   `?Get`, `?Shutdown` (not at `?Disconnect`, not at `?Tap` of a gone stream: TP2);
//! * Q12 (B16): a subscribe stream open at a Message answer closes bare or with an error item;
//! * Q13: B13 is chosen per request; Q14 (M12-r2): no executor traffic at the new steps;
//! * Q16 (i): a stream whose task ended in its window opens and closes at `?Tap` with the owed tail.

use traceforge::thread::{self, ThreadId};
use traceforge::{nondet, recv_msg_block, send_msg, Nondet};

use crate::env;
use crate::msgs::*;

const NOT_CANCELABLE: Code = Code::TaskNotCancelable;

/// A stream's state (SD4 §1.2 `st[r]`). Stream 1 is never `Pending`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum St {
    Unopened,
    /// Accepted at `?Subscribe{r}`, `?Tap{r}` not yet taken (M16).
    Pending,
    Active,
    Closed,
    /// `?Disconnect{r}` taken while `Active` or `Pending` (TD1).
    Gone,
}

/// One send of a step: to a client role (routed by request id, SD4 M14), to the executor, or the
/// server's `Tap` to itself.
enum Out {
    Client(ToClient),
    Exec(ToExec),
    Tap(u32),
}

/// An update item of the task's publication log (SD4 M15: status events and the rejected-report
/// error item; never a Task object).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Ev {
    S(State, bool),
    E,
}

/// A subscribe stream (r = 5 or 6).
struct SubStream {
    st: St,
    /// Items owed to it while `Pending` on the buffered branch (M17), in generation order.
    buf: Vec<ToClient>,
    /// A close was generated for it while `Pending` (SD4 §1.2 `cl[r]`): it no longer receives.
    cl: bool,
    /// Early branch: its close was already sent while `Pending`.
    close_sent: bool,
    /// Ghost: `|pub|` at the `?Subscribe` step that accepted it (I7).
    from: usize,
    /// Ghost: the update items sent on it (I7).
    got: Vec<Ev>,
    /// Ghost: a buffer dropped at a disconnect while `Pending` (I7's exemption, Q15).
    dropped: bool,
    /// Ghost: `|pub|` when its obligations ended (close generated, or disconnect) (I7).
    to: Option<usize>,
    /// Ghost: the snapshot state of its acceptance (I8, I10) and whether its first item was sent.
    snap: Option<State>,
    first_sent: bool,
}

impl SubStream {
    fn new() -> Self {
        SubStream {
            st: St::Unopened,
            buf: Vec::new(),
            cl: false,
            close_sent: false,
            from: 0,
            got: Vec::new(),
            dropped: false,
            to: None,
            snap: None,
            first_sent: false,
        }
    }
}

struct Server {
    client: ThreadId,
    exec: ThreadId,
    /// The subscriber (columns A-D); `None` in column `Old`.
    sub: Option<ThreadId>,
    me: ThreadId,
    /// The task's committed state (`None`: no streaming send yet). `Submitted` also covers a task
    /// whose creation is not yet visible: until its Task item is sent it may still be reported
    /// not found. Terminal states are never left (life-of-a-task.md:79-80, "it cannot restart").
    ts: Option<State>,
    /// Stream 1 (SD4: `st[1]`, which replaces `strm`).
    st1: St,
    /// The Task item is still owed: the stream "MUST begin with the Task object" (spec.md:187).
    item_owed: bool,
    /// The stream's status events in generation order (for the invariants only).
    evs: Vec<State>,
    /// A cancel accepted while the task is non-terminal and not yet answered.
    pc: Option<u32>,
    /// Cancel callbacks sent and not yet answered by the executor.
    cb_out: u32,
    /// A decided cancel answer not yet sent (held while a callback is outstanding).
    held: Option<ToClient>,
    /// A terminal state committed but not yet published on the stream (the stream is still open).
    unpublished: Option<State>,
    /// Requests answered so far (each request is answered at most once).
    answered: Vec<u32>,
    /// The streaming send was answered with a Message: no task exists (spec.md:185).
    msg_only: bool,
    // Experiment 4.
    /// Streams 5 and 6.
    subs: [SubStream; 2],
    /// `Tap{r}` sent and not yet received (SD4 `taps`).
    taps: Vec<u32>,
    /// `?End` taken.
    end: bool,
    /// Q18's branch (M17): `None` until the first item owed to a pending stream; then `Some(true)`
    /// early (sent in its own step) or `Some(false)` buffered (sent at `?Tap`), for the rest of the
    /// execution.
    early: Option<bool>,
    /// The step's items for the subscribe streams, in generation order; merged into the step's
    /// sends (B14) or buffered (M17) by [`Self::send_all`].
    side: Vec<ToClient>,
    /// Ghost (I7): the publication log and stream 1's received part of it.
    publog: Vec<Ev>,
    got1: Vec<Ev>,
    /// Ghost (I7): `|pub|` when stream 1's obligations ended (close or disconnect).
    to1: Option<usize>,
}

fn task_item() -> ToClient {
    ToClient::TaskItem { req: 1, task: t1(), state: State::Submitted }
}

fn ix(r: u32) -> usize {
    match r {
        5 => 0,
        6 => 1,
        _ => panic!("not a subscribe stream: {r}"),
    }
}

/// The publication-log entry of a stream item, if it is an update item (M15).
fn ev_of(m: &ToClient) -> Option<Ev> {
    match m {
        ToClient::Status { state, fin, .. } => Some(Ev::S(*state, *fin)),
        ToClient::Err { code, .. } if code.0 == "rejected report" => Some(Ev::E),
        _ => None,
    }
}

impl Server {
    fn term(&self) -> bool {
        self.ts.map_or(false, State::terminal)
    }

    /// Columns A-D (a subscriber exists): the new release points and steps apply.
    fn new_col(&self) -> bool {
        self.sub.is_some()
    }

    fn sub_mut(&mut self, r: u32) -> &mut SubStream {
        &mut self.subs[ix(r)]
    }

    /// The subscribe streams items are owed to (SD4 `recv()` without stream 1): active, or pending
    /// with no close generated yet (Opus rev 4 m3).
    fn recv_subs(&self) -> Vec<u32> {
        [5u32, 6]
            .into_iter()
            .filter(|r| {
                let s = &self.subs[ix(*r)];
                matches!(s.st, St::Active | St::Pending) && !s.cl
            })
            .collect()
    }

    /// Some stream is owed items (`recv() ≠ ∅`, BC3').
    fn any_recv(&self) -> bool {
        self.st1 == St::Active || !self.recv_subs().is_empty()
    }

    /// Publishes the update item `ev` (already decided once for the task, BC1): appended to the
    /// log, and its stream-1 item returned if stream 1 is active; the subscribe streams' copies go
    /// to `side` (BC2).
    fn publish(&mut self, ev: Ev) -> Option<Out> {
        self.publog.push(ev);
        for r in self.recv_subs() {
            self.side.push(match ev {
                Ev::S(state, fin) => ToClient::Status { req: r, task: t1(), state, fin },
                Ev::E => ToClient::Err { req: r, code: ErrCode("rejected report") },
            });
        }
        if self.st1 == St::Active {
            Some(Out::Client(match ev {
                Ev::S(state, fin) => ToClient::Status { req: 1, task: t1(), state, fin },
                Ev::E => ToClient::Err { req: 1, code: ErrCode("rejected report") },
            }))
        } else {
            None
        }
    }

    /// A close on every subscribe stream items are owed to (BC3).
    fn close_subs(&mut self) {
        for r in self.recv_subs() {
            self.side.push(ToClient::StreamClose { req: r });
        }
    }

    /// Inserts `x` at any position of `outs` (no choice point when `outs` is empty).
    fn insert_any(outs: &mut Vec<Out>, x: Out) {
        if outs.is_empty() {
            outs.push(x);
        } else {
            let k = (0..=outs.len()).nondet();
            outs.insert(k, x);
        }
    }

    /// Merges the stream items `seq` into `outs` keeping both orders: every interleaving once
    /// (BC4, B14).
    fn merge(outs: &mut Vec<Out>, seq: Vec<ToClient>) {
        let mut last = 0;
        for x in seq {
            let k = if last == outs.len() { last } else { (last..=outs.len()).nondet() };
            outs.insert(k, Out::Client(x));
            last = k + 1;
        }
    }

    /// Sends a step's outputs in order, checking that the stream is open for its items and that
    /// no request is answered twice. First the step's subscribe-stream items (`side`) are merged
    /// into the sends (active streams, and pending ones on the early branch) or buffered (pending
    /// ones on the buffered branch), M17.
    fn send_all(&mut self, mut outs: Vec<Out>) {
        let side = std::mem::take(&mut self.side);
        for r in [5u32, 6] {
            let seq: Vec<ToClient> = side.iter().filter(|m| m.req() == r).cloned().collect();
            if seq.is_empty() {
                continue;
            }
            if seq.iter().any(|m| matches!(m, ToClient::StreamClose { .. })) {
                // Ghost I7 endpoint. A close is generated for r once (r leaves `recv()` with it),
                // so `to` is set once here; `disconnect` sets it only if it is still unset.
                let n = self.publog.len();
                let s = self.sub_mut(r);
                s.cl = true;
                s.to = Some(n);
            }
            match self.subs[ix(r)].st {
                St::Active => Self::merge(&mut outs, seq),
                St::Pending => {
                    // Q18 (M17): chosen at the first item owed to a pending stream, then kept.
                    if self.early.is_none() {
                        self.early = Some(nondet());
                    }
                    if self.early == Some(true) {
                        Self::merge(&mut outs, seq);
                    } else {
                        self.sub_mut(r).buf.extend(seq);
                    }
                }
                s => panic!("items generated for stream {r} in state {s:?}"),
            }
        }
        let last = outs.len();
        for (i, o) in outs.into_iter().enumerate() {
            match o {
                Out::Exec(m) => {
                    if matches!(m, ToExec::CancelCb { .. }) {
                        self.cb_out += 1;
                    }
                    send_msg(self.exec, m);
                }
                Out::Tap(r) => {
                    // M16: the attach step, to the server itself (fifo); I11: only after an
                    // accepted subscribe's snapshot, as the step's last send, once.
                    let s = &self.subs[ix(r)];
                    assert!(i + 1 == last && s.st == St::Pending && s.first_sent && !self.taps.contains(&r), "I11 Tap{{{r}}}");
                    self.taps.push(r);
                    send_msg(self.me, ToServer::Tap { req: r });
                }
                Out::Client(m) => {
                    let r = m.req();
                    match &m {
                        ToClient::CancelOk { req, .. }
                        | ToClient::CancelErr { req, .. }
                        | ToClient::GetOk { req, .. }
                        | ToClient::SubErr { req, .. }
                        | ToClient::Err { req, .. } => {
                            if !matches!(m, ToClient::Err { .. }) || !matches!(r, 5 | 6) {
                                assert!(!self.answered.contains(req), "request {req} answered twice");
                                self.answered.push(*req);
                            }
                        }
                        _ => {}
                    }
                    let stream_item = !matches!(
                        m,
                        ToClient::CancelOk { .. } | ToClient::CancelErr { .. } | ToClient::GetOk { .. } | ToClient::SubErr { .. }
                    ) && !(matches!(m, ToClient::Err { .. }) && !matches!(r, 1 | 5 | 6));
                    let close = matches!(m, ToClient::StreamClose { .. });
                    if r == 1 && stream_item {
                        // I3' (an `Err{1}` is a stream item too).
                        assert!(self.st1 == St::Active, "stream item after the stream closed: {m:?}");
                        if let Some(e) = ev_of(&m) {
                            self.got1.push(e);
                        }
                    }
                    if matches!(r, 5 | 6) && stream_item {
                        let early = self.early == Some(true);
                        let s = &mut self.subs[ix(r)];
                        // I10: the first item is the snapshot `TaskItem{r,t1,s}` of the acceptance;
                        // no other Task item follows (M15).
                        let first = matches!(m, ToClient::TaskItem { .. });
                        if !s.first_sent {
                            assert!(
                                matches!(m, ToClient::TaskItem { state, .. } if Some(state) == s.snap),
                                "I10 stream {r}: first item {m:?}"
                            );
                            s.first_sent = true;
                        } else {
                            assert!(!first, "I10 stream {r}: a second Task item");
                        }
                        assert!(
                            s.st == St::Active || (s.st == St::Pending && (first || early) && !s.close_sent),
                            "item on stream {r} in state {:?}: {m:?}",
                            s.st
                        );
                        if let Some(e) = ev_of(&m) {
                            s.got.push(e);
                        }
                    }
                    let to = if matches!(r, 5 | 6) { self.sub.expect("a subscriber") } else { self.client };
                    send_msg(to, m);
                    if close {
                        if r == 1 {
                            self.st1 = St::Closed;
                            self.to1 = Some(self.publog.len());
                        } else {
                            let s = &mut self.subs[ix(r)];
                            if s.st == St::Active {
                                s.st = St::Closed;
                            } else {
                                s.close_sent = true;
                            }
                        }
                    }
                }
            }
        }
    }

    /// The stream's tail for the terminal state `c`: the owed Task item, if any (the stream
    /// "MUST begin with the Task object", spec.md:187), the terminal status event or none, and the
    /// end of the stream. Experiment 4 (BC1, BC3): the status is decided once for the task and the
    /// tail goes to every stream items are owed to; with no such stream nothing is decided or sent.
    fn tail(&mut self, c: State) -> Vec<Out> {
        let mut items = Vec::new();
        if self.item_owed {
            self.item_owed = false;
            if self.st1 == St::Active {
                items.push(Out::Client(task_item()));
            }
        }
        if self.any_recv() && nondet() {
            self.evs.push(c);
            if let Some(o) = self.publish(Ev::S(c, true)) {
                items.push(o);
            }
        }
        if self.st1 == St::Active {
            items.push(Out::Client(ToClient::StreamClose { req: 1 }));
        }
        self.close_subs();
        items
    }

    /// The task reached the terminal state `c`. The stream's tail goes out now (state as stored) or
    /// later (state as published; see [`Self::late`]). The cancel answer `ans`, if any, goes at any
    /// position among the step's stream items: the text orders the events of one stream
    /// (spec.md:660) but never a stream against another request's answer. With `may_hold` (a
    /// callback is outstanding after this step) the answer may instead be held. With no stream
    /// items are owed to, no defer is offered (SD4 BC3'-a).
    fn terminal_items(&mut self, ans: Option<ToClient>, c: State, may_hold: bool) -> Vec<Out> {
        assert!(c.terminal());
        let now = if self.any_recv() { nondet() } else { true };
        let mut items = if now {
            self.tail(c)
        } else {
            self.unpublished = Some(c);
            Vec::new()
        };
        if let Some(a) = ans {
            if may_hold && nondet() {
                self.hold(a);
            } else {
                let k = (0..=items.len()).nondet();
                items.insert(k, Out::Client(a));
            }
        }
        items
    }

    /// A later step of a task whose terminal state is not yet published: the tail goes out now or
    /// stays deferred; at an executor report the task rejects (`rejected`), the stream may instead
    /// end with an error item. Experiment 4: the release goes to every stream items are owed to
    /// (BC3); a release with no such stream publishes the state and sends nothing (BC3'-b).
    fn late(&mut self, rejected: bool) -> Vec<Out> {
        let c = match self.unpublished {
            Some(c) => c,
            None => return Vec::new(),
        };
        match (0..(if rejected { 3 } else { 2 })).nondet() {
            0 => Vec::new(),
            1 => {
                self.unpublished = None;
                self.tail(c)
            }
            _ => {
                self.unpublished = None;
                let mut items = Vec::new();
                if self.item_owed {
                    self.item_owed = false;
                    if self.st1 == St::Active {
                        items.push(Out::Client(task_item()));
                    }
                }
                if let Some(o) = self.publish(Ev::E) {
                    items.push(o);
                }
                if self.st1 == St::Active {
                    items.push(Out::Client(ToClient::StreamClose { req: 1 }));
                }
                self.close_subs();
                items
            }
        }
    }

    fn hold(&mut self, a: ToClient) {
        assert!(self.held.is_none(), "one held answer at a time");
        self.held = Some(a);
    }

    /// At an executor report: a held answer is sent now, at any position among the step's sends,
    /// or held further; it must go out once no callback is outstanding (`forced`).
    fn release(&mut self, mut outs: Vec<Out>, forced: bool) -> Vec<Out> {
        if self.held.is_some() && (forced || nondet()) {
            let a = self.held.take().unwrap();
            let k = (0..=outs.len()).nondet();
            outs.insert(k, Out::Client(a));
        }
        outs
    }

    /// Inserts a cancel callback at any position among a step's sends.
    fn with_callback(mut outs: Vec<Out>) -> Vec<Out> {
        let k = (0..=outs.len()).nondet();
        outs.insert(k, Out::Exec(ToExec::CancelCb { task: t1() }));
        outs
    }

    /// The answer to a cancel of a terminal task: not cancelable (spec.md:255, "already
    /// completed, failed, or canceled"; spec.md:477, "Servers MUST return appropriate errors").
    /// On a canceled task the answer may also be the task itself, unchanged: cancel operations
    /// "have the same effect" when repeated (spec.md:473), which constrains the state only.
    fn answer_terminal(&self, req: u32) -> ToClient {
        let s = self.ts.unwrap();
        if s == State::Canceled && nondet() {
            ToClient::CancelOk { req, task: t1(), state: s }
        } else {
            ToClient::CancelErr { req, code: NOT_CANCELABLE }
        }
    }

    /// Experiment 4, B15 (Q11 (ii), Q17 (ii)): at `?Subscribe` (refused at a terminal task),
    /// `?Tap`, `?End`, `?Get`, `?Shutdown` a deferred tail may be released (or kept). Columns A-D
    /// only, so column `Old` makes no new choice.
    fn b15(&mut self) -> Vec<Out> {
        if self.new_col() {
            self.late(false)
        } else {
            Vec::new()
        }
    }

    /// Invariants after every step.
    fn check(&self) {
        // The status events are some working statuses followed by at most the terminal state.
        let n = self.evs.len();
        let body = if n > 0 && self.evs[n - 1] != State::Working { &self.evs[..n - 1] } else { &self.evs[..] };
        assert!(body.iter().all(|e| *e == State::Working), "status events {:?}", self.evs);
        match self.ts {
            None | Some(State::Submitted) => assert!(self.evs.is_empty(), "status events {:?}", self.evs),
            Some(State::Working) => assert!(body.len() == n, "status events {:?}", self.evs),
            Some(c) => assert!(body.len() == n || self.evs[n - 1] == c, "status events {:?}", self.evs),
        }
        // I2' for stream 1 (a gone stream 1 is exempt, Q15).
        if self.ts.is_some() && !self.msg_only && self.st1 != St::Gone {
            assert_eq!(
                self.st1 == St::Closed,
                self.term() && self.unpublished.is_none(),
                "the stream is closed iff the terminal state is published"
            );
        }
        if self.unpublished.is_some() {
            assert!(self.term());
        }
        if self.ts == Some(State::Working) || self.st1 == St::Closed {
            assert!(!self.item_owed, "the Task item precedes every other stream item");
        }
        if self.pc.is_some() {
            assert!(self.cb_out > 0 && !self.term());
        }
        if self.held.is_some() {
            assert!(self.cb_out > 0 && self.term() && self.pc.is_none());
        }
        let published_terminal = self.term() && self.unpublished.is_none();
        // I7 for stream 1: all of the log while active; exactly the log up to its close or
        // disconnect afterwards.
        match self.to1 {
            None => assert_eq!(self.got1, self.publog, "I7 stream 1"),
            Some(t) => assert_eq!(&self.got1[..], &self.publog[..t], "I7 stream 1 closed or gone"),
        }
        for r in [5u32, 6] {
            let s = &self.subs[ix(r)];
            if s.st == St::Unopened {
                continue;
            }
            // I2' (subscribe streams; pending and gone ones exempt).
            if s.st == St::Closed {
                assert!(published_terminal || self.msg_only, "I2' stream {r} closed early");
            }
            if s.st == St::Active {
                assert!(!published_terminal, "I2' stream {r} active at a published terminal state");
            }
            // I11: a pending stream's Tap is outstanding.
            if s.st == St::Pending {
                assert!(self.taps.contains(&r), "I11 stream {r}");
            }
            // I8: accepted only with a task, no Message answer, a non-terminal snapshot.
            assert!(s.snap.map_or(false, |x| !x.terminal()), "I8 stream {r}: snapshot {:?}", s.snap);
            // I7: the window's items are owed (§10): from its `?Subscribe` the stream is owed the
            // log, up to the end of its obligations (`to`: a close generated, or a disconnect).
            // Pending: buffered branch, all in `buf` and nothing sent; early branch, all sent and
            // nothing buffered. Q15: a buffer dropped at a disconnect was never sent.
            let bufd: Vec<Ev> = s.buf.iter().filter_map(ev_of).collect();
            if s.dropped {
                assert!(s.got.is_empty() && s.buf.is_empty(), "I7 stream {r}: Q15 exemption");
                continue;
            }
            let end = s.to.unwrap_or(self.publog.len());
            let seg = &self.publog[s.from..end];
            if s.st == St::Pending {
                if self.early == Some(true) {
                    assert!(bufd.is_empty() && s.buf.is_empty(), "I7 stream {r}: early, nothing buffered");
                    assert_eq!(&s.got[..], seg, "I7 stream {r}: early");
                } else {
                    assert!(s.got.is_empty(), "I7 stream {r}: buffered, nothing sent");
                    assert_eq!(&bufd[..], seg, "I7 stream {r}: buffered");
                }
            } else {
                assert!(s.buf.is_empty(), "I7 stream {r}: buffer after Tap");
                assert_eq!(&s.got[..], seg, "I7 stream {r}");
            }
        }
    }

    /// `?Subscribe{r,t1}` (SD4 TS1-TS5).
    fn subscribe(&mut self, r: u32) {
        assert!(self.new_col(), "a subscribe needs a subscriber");
        assert!(self.subs[ix(r)].st == St::Unopened, "one subscribe per request");
        let refuse = |code| Out::Client(ToClient::SubErr { req: r, code });
        if self.ts.is_none() {
            // TS1: "TaskNotFoundError: The task ID does not exist" (spec.md:281); no `Tap`.
            self.send_all(vec![refuse(SubCode::TaskNotFound)]);
        } else if self.msg_only {
            // TS2: no task after a Message answer (spec.md:185, E3 M-a, Q7, Q10); no `Tap`.
            self.send_all(vec![refuse(SubCode::TaskNotFound)]);
        } else if self.term() {
            // TS3: the committed state is terminal (Q3), "UnsupportedOperationError" (spec.md:282);
            // no `Tap`; plus B15.
            let mut outs = self.b15();
            Self::insert_any(&mut outs, refuse(SubCode::UnsupportedOperation));
            self.send_all(outs);
        } else if self.item_owed && self.ts == Some(State::Submitted) && nondet() {
            // TS4 / B13 (Q10), NF: the task exists only from its Task object (spec.md:281 with
            // spec.md:157, as B12); no `Tap`.
            self.send_all(vec![refuse(SubCode::TaskNotFound)]);
        } else {
            // TS4-RQ (M12-r1: the state is `Submitted`) or TS5: the snapshot of the committed state
            // (spec.md:288, Q3, Q4), then `Tap{r}` (M16); the stream is pending (owed from here).
            let s = self.ts.unwrap();
            let from = self.publog.len();
            // I8: the acceptance conditions.
            assert!(!s.terminal() && !self.msg_only && (s == State::Submitted || !self.item_owed));
            let ss = self.sub_mut(r);
            ss.st = St::Pending;
            ss.from = from;
            ss.snap = Some(s);
            self.send_all(vec![Out::Client(ToClient::TaskItem { req: r, task: t1(), state: s }), Out::Tap(r)]);
        }
    }

    /// `?Tap{r}` (SD4 TP1/TP2).
    fn tap(&mut self, r: u32) {
        let k = self.taps.iter().position(|x| *x == r).expect("a Tap that was sent");
        self.taps.remove(k);
        match self.subs[ix(r)].st {
            St::Pending => {
                // TP1: the stream is active from here (§10); the buffered items first on r, then a
                // B15 release (Q17 (ii)) to every stream items are owed to, r included.
                let early = self.early == Some(true);
                let s = self.sub_mut(r);
                let buf = std::mem::take(&mut s.buf);
                if s.cl && (early || buf.is_empty()) {
                    // The close was already sent in the window (early branch): only the state.
                    s.st = St::Closed;
                    let outs = self.b15();
                    self.send_all(outs);
                } else {
                    s.st = St::Active;
                    let outs = self.b15();
                    let mut side = buf;
                    side.append(&mut self.side);
                    self.side = side;
                    self.send_all(outs);
                }
            }
            St::Gone => {
                // TP2: no output, no other change; not a release point (Opus rev 4 m2).
            }
            s => panic!("Tap of stream {r} in state {s:?}"),
        }
    }

    /// `?Disconnect{r}` (SD4 TD1/TD2): the stream is removed; nothing else changes, nothing is
    /// sent, no release (Q11, Q14, I9).
    fn disconnect(&mut self, r: u32) {
        let n = self.publog.len();
        if r == 1 {
            if self.st1 == St::Active {
                self.st1 = St::Gone;
                self.to1 = Some(n);
            }
            return;
        }
        let s = self.sub_mut(r);
        match s.st {
            St::Active => {
                s.st = St::Gone;
                s.to = Some(n);
            }
            St::Pending => {
                // Q15 / M13: the pending stream's buffer is dropped with it (I7 exemption).
                // Early branch: the window's items were already sent; the stream keeps a prefix.
                let early = self.early == Some(true);
                let s = self.sub_mut(r);
                s.st = St::Gone;
                s.dropped = !early;
                if s.to.is_none() {
                    s.to = Some(n);
                }
                s.buf.clear();
            }
            _ => {}
        }
    }

    fn step(&mut self, m: ToServer) {
        let before = self.ts;
        match m {
            ToServer::SendStream { req: 1 } => {
                // A task is created and returned as a stream, which "MUST begin with the Task
                // object" (spec.md:187); processing continues after the operation returns
                // (spec.md:544). The Task item goes out now (before or after the executor is
                // started) or is deferred to the executor's first report.
                assert!(self.ts.is_none(), "one streaming send only");
                self.ts = Some(State::Submitted);
                self.st1 = St::Active;
                let exec = Out::Exec(ToExec::Exec { task: t1() });
                let outs = match (0..3usize).nondet() {
                    0 => vec![Out::Client(task_item()), exec],
                    1 => vec![exec, Out::Client(task_item())],
                    _ => {
                        self.item_owed = true;
                        vec![exec]
                    }
                };
                self.send_all(outs);
            }
            ToServer::Submit { .. } => {
                // The executor's hand-over: the deferred Task item, if any, goes out now. (After a
                // cancel that took effect before it, the task is terminal and nothing is owed.)
                assert!(self.ts.is_some(), "the hand-over follows the streaming send");
                if self.term() {
                    // Rejected (the task is terminal): the deferred tail, an error item, or nothing;
                    // a held cancel answer may go out at any executor report.
                    let outs = self.late(true);
                    let outs = self.release(outs, false);
                    self.send_all(outs);
                } else if self.item_owed {
                    self.item_owed = false;
                    // The Task object is stream 1's only (M15): no other stream receives it.
                    let outs = if self.st1 == St::Active { vec![Out::Client(task_item())] } else { Vec::new() };
                    self.send_all(outs);
                }
            }
            ToServer::Working { .. } => {
                assert!(self.ts.is_some(), "the report follows the streaming send");
                if self.ts == Some(State::Working) {
                    // A second working report changes no state. The stream may carry "zero or more"
                    // status events (spec.md:187), so a repeated working status is allowed, not
                    // required (decided once for the task, BC1). BC3': with no stream owed items
                    // (`recv() = ∅`) no status is generated and no choice is made (a choice would
                    // only duplicate executions).
                    if self.any_recv() && nondet() {
                        self.evs.push(State::Working);
                        let outs = self.publish(Ev::S(State::Working, false)).into_iter().collect();
                        self.send_all(outs);
                    }
                    self.check();
                    return;
                }
                if self.term() {
                    // A cancel took effect before the executor reported: terminal states are
                    // absorbing; the report is rejected (see `late`); a held answer may go out.
                    let outs = self.late(true);
                    let outs = self.release(outs, false);
                    self.send_all(outs);
                    self.check();
                    return;
                }
                let mut outs = Vec::new();
                if self.item_owed {
                    // No hand-over came first: the stream still begins with the Task object.
                    self.item_owed = false;
                    if self.st1 == St::Active {
                        outs.push(Out::Client(task_item()));
                    }
                }
                self.ts = Some(State::Working);
                // BC1, BC3': the Working status is decided once for the task; with no stream owed
                // items (`recv() = ∅`) none is generated and no choice is made.
                if self.any_recv() && nondet() {
                    self.evs.push(State::Working);
                    if let Some(o) = self.publish(Ev::S(State::Working, false)) {
                        outs.push(o);
                    }
                }
                self.send_all(outs);
            }
            ToServer::Reply { .. } if !self.term() && self.ts == Some(State::Submitted) && self.item_owed
                && self.pc.is_none() && self.cb_out == 0 =>
            {
                // The agent answered with a Message: "the stream MUST contain exactly one Message
                // object and then close immediately" (spec.md:185); nothing is prepended and no task
                // exists afterwards. Experiment 4 (T1m, O5, O9): every subscribe stream items are
                // owed to closes in the same step, bare or after an error item (B16, Q12).
                // T1m's guard: stream 1 is open (its Task item is still owed). Already implied by
                // `send_all`'s I3' check on `MessageItem{1}`; stated here.
                assert!(self.st1 == St::Active, "a Message answer on an open stream 1");
                self.item_owed = false;
                self.msg_only = true;
                // B16 is chosen per stream (rev 6b note under Q12): the design names no
                // granularity; unobservable in round 1 (only stream 5 can meet a Message answer,
                // column (d) only).
                for r in self.recv_subs() {
                    if nondet() {
                        self.side.push(ToClient::Err { req: r, code: ErrCode("message answer") });
                    }
                    self.side.push(ToClient::StreamClose { req: r });
                }
                self.send_all(vec![
                    Out::Client(ToClient::MessageItem { req: 1 }),
                    Out::Client(ToClient::StreamClose { req: 1 }),
                ]);
            }
            ToServer::Completed { .. } | ToServer::Reply { .. } => {
                // A `Reply` here comes after the Task object was returned (or with a cancel in
                // progress): the stream is a task's stream, so the agent's answer is taken as the
                // task's completion (restriction: no other handling is modelled).
                assert!(self.ts.is_some(), "the report follows the streaming send");
                if self.term() {
                    // Terminal states are absorbing: the report is rejected (see `late`); a held
                    // answer may go out here.
                    let outs = self.late(true);
                    let outs = self.release(outs, false);
                    self.send_all(outs);
                } else if self.pc.is_none() {
                    self.ts = Some(State::Completed);
                    let outs = self.terminal_items(None, State::Completed, false);
                    self.send_all(outs);
                } else if nondet() {
                    // A cancel is pending: "success is not guaranteed" (spec.md:243). Here the
                    // completion takes effect and the pending cancel is refused.
                    let req = self.pc.take().unwrap();
                    self.ts = Some(State::Completed);
                    let outs = self.terminal_items(Some(ToClient::CancelErr { req, code: NOT_CANCELABLE }), State::Completed, true);
                    self.send_all(outs);
                } else {
                    // Here the pending cancel wins: the completion report is not committed and
                    // the executor's `Canceled` (always sent after a callback) commits the cancel.
                }
            }
            ToServer::Cancel { req, .. } if self.msg_only => {
                // No task exists: "The task ID does not exist or is not accessible" (spec.md:256).
                self.send_all(vec![Out::Client(ToClient::Err { req, code: ErrCode("TaskNotFound") })]);
            }
            ToServer::Get { req, .. } if self.msg_only => {
                self.send_all(vec![Out::Client(ToClient::Err { req, code: ErrCode("TaskNotFound") })]);
            }
            ToServer::Cancel { req, .. } => {
                assert!(self.ts.is_some(), "cancel of a task that exists");
                if self.term() {
                    // Nothing to cancel; whether the executor is still called back is not
                    // something the text speaks of.
                    // A deferred tail may go out in this step too.
                    let mut outs = self.late(false);
                    let a = self.answer_terminal(req);
                    let callback = nondet();
                    if callback && nondet() {
                        // With a callback the answer may be held until the callback returns.
                        self.hold(a);
                    } else {
                        let k = (0..=outs.len()).nondet();
                        outs.insert(k, Out::Client(a));
                    }
                    let outs = if callback { Self::with_callback(outs) } else { outs };
                    self.send_all(outs);
                } else {
                    // "The server will attempt to cancel the task, but success is not guaranteed
                    // (e.g., [...] cancellation might not be supported at its current stage)"
                    // (spec.md:243). The text names no point at which a cancel takes effect.
                    // While the Task object has not been returned the task id is not known to exist:
                    // "TaskNotFoundError: The task ID does not exist or is not accessible"
                    // (spec.md:256); the agent "MAY create a new Task" (spec.md:157) and nothing fixes
                    // the creation earlier than the Task object, so the task may not exist yet: the
                    // cancel may then be answered not-found, with no effect on the task.
                    let n = if self.item_owed && self.ts == Some(State::Submitted) { 4 } else { 3 };
                    match (0..n).nondet() {
                        3 => {
                            self.send_all(vec![Out::Client(ToClient::Err { req, code: ErrCode("TaskNotFound") })]);
                        }
                        0 => {
                            // The cancel takes effect now; the answer is the updated task
                            // (spec.md:260).
                            self.ts = Some(State::Canceled);
                            let outs = self.terminal_items(
                                Some(ToClient::CancelOk { req, task: t1(), state: State::Canceled }),
                                State::Canceled,
                                true,
                            );
                            let outs = Self::with_callback(outs);
                            self.send_all(outs);
                        }
                        1 => {
                            // The cancel is attempted: the outcome is decided by what the
                            // executor reports next.
                            self.pc = Some(req);
                            self.send_all(vec![Out::Exec(ToExec::CancelCb { task: t1() })]);
                        }
                        _ => {
                            // Cancellation not supported at this stage (spec.md:243); the error is
                            // the not-cancelable one (spec.md:255).
                            self.send_all(vec![Out::Client(ToClient::CancelErr { req, code: NOT_CANCELABLE })]);
                        }
                    }
                }
            }
            ToServer::Canceled { .. } => {
                assert!(self.cb_out > 0, "a callback outcome answers a callback");
                self.cb_out -= 1;
                if !self.term() {
                    let req = self.pc.take().expect("an unanswered accepted cancel");
                    self.ts = Some(State::Canceled);
                    let outs = self.terminal_items(
                        Some(ToClient::CancelOk { req, task: t1(), state: State::Canceled }),
                        State::Canceled,
                        false,
                    );
                    self.send_all(outs);
                } else {
                    let forced = self.cb_out == 0;
                    let outs = self.late(false);
                    let outs = self.release(outs, forced);
                    self.send_all(outs);
                }
            }
            ToServer::Get { req, .. } => {
                // The task's current state (spec.md:193); experiment 4: plus B15 (Q11).
                let s = self.ts.expect("read of a task that exists");
                let mut outs = self.b15();
                Self::insert_any(&mut outs, Out::Client(ToClient::GetOk { req, task: t1(), state: s }));
                self.send_all(outs);
            }
            // Experiment 4.
            ToServer::Subscribe { req, .. } => self.subscribe(req),
            ToServer::Tap { req } => self.tap(req),
            ToServer::Disconnect { req } => self.disconnect(req),
            ToServer::End => {
                // TE: `sub` has finished; plus B15 (Q11).
                assert!(self.new_col() && !self.end, "one End from a subscriber");
                self.end = true;
                let outs = self.b15();
                self.send_all(outs);
            }
            m => panic!("server: unexpected {m:?}"),
        }
        if let Some(b) = before {
            if b.terminal() {
                assert_eq!(self.ts, Some(b), "a terminal state is never left");
            }
        }
        self.check();
    }
}

/// The specification's server: a receive loop. After the client's `Shutdown` it keeps receiving
/// until every cancel callback has been answered (columns A-D: and `sub`'s `End` was received and
/// no `Tap` is outstanding, T7), then tells the executor to end and ends.
fn server(client: ThreadId, sub: Option<ThreadId>, exec: ThreadId) {
    let mut s = Server {
        client,
        exec,
        sub,
        me: thread::current().id(),
        ts: None,
        st1: St::Unopened,
        item_owed: false,
        evs: Vec::new(),
        pc: None,
        cb_out: 0,
        held: None,
        unpublished: None,
        answered: Vec::new(),
        msg_only: false,
        subs: [SubStream::new(), SubStream::new()],
        taps: Vec::new(),
        end: false,
        early: None,
        side: Vec::new(),
        publog: Vec::new(),
        got1: Vec::new(),
        to1: None,
    };
    let mut shutdown = false;
    loop {
        let m = recv_msg_block::<ToServer>();
        if m == ToServer::Shutdown {
            assert!(!shutdown, "one shutdown");
            shutdown = true;
            if s.new_col() {
                // T7 plus B15 (Q11).
                let outs = s.b15();
                s.send_all(outs);
                s.check();
            }
        } else {
            s.step(m);
        }
        if shutdown && s.cb_out == 0 && (s.sub.is_none() || s.end) && s.taps.is_empty() {
            send_msg(s.exec, ToExec::Shutdown);
            return;
        }
    }
}

/// The specification program: the shared client and executor around the specification's server;
/// in the delegation scenario, two instances of the same server.
pub fn run(args: Args) {
    if args.delegation {
        env::launch2(args, server);
    } else {
        env::launch(args, server);
    }
}
