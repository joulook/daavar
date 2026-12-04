//! Notes and the end-state monitor of AT-09, Rust side (mirrors monitor/bench/secp3/at09/Notes.java). Notes are
//! sent invisibly inside the step that performs the change or the effect, before the first send that exposes it.
//! Property: at quiescence, for every opened stream req, committed ⊆ snap(req) ∪ delivered(req). The monitor reads
//! the notifiers one after the other (sender guard), each up to its Fin.
use crate::msgs::{bit, M};
use traceforge::thread::ThreadId;
use traceforge::Visibility;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Mode {
    Plain,
    Assert,
    Verdict,
}

pub const MAX_REQ: usize = 4;

/// A notifier.
#[derive(Clone)]
pub struct Notifier {
    pub me: usize,
    pub monitor: Option<ThreadId>,
}

impl Notifier {
    pub fn new(me: usize, monitor: Option<ThreadId>) -> Self {
        Notifier { me, monitor }
    }
    fn note(&self, m: M) {
        if let Some(mon) = self.monitor {
            traceforge::send_msg_as(mon, Visibility::Invisible, m);
        }
    }
    pub fn commit(&self, ev: u32) {
        self.note(M::NCommit { ev, src: self.me });
    }
    pub fn snap(&self, req: u32, events: u32) {
        self.note(M::NSnap { req, events, src: self.me });
    }
    pub fn refused(&self, req: u32) {
        self.note(M::NRefused { req, src: self.me });
    }
    pub fn deliver(&self, req: u32, ev: u32) {
        self.note(M::NDeliver { req, ev, src: self.me });
    }
    pub fn fin(&self) {
        self.note(M::NFin { src: self.me });
    }
}

/// The monitor process: `notifiers` in id order (their thread ids), then (verdict) the visible roles' NVisFin.
pub fn monitor(mode: Mode, notifiers: Vec<ThreadId>, observer: ThreadId) {
    let me = traceforge::thread::current().id();
    let mut committed = 0u32;
    let mut snap = [0u32; MAX_REQ + 1];
    let mut open = [false; MAX_REQ + 1];
    let mut delivered = [0u32; MAX_REQ + 1];
    for src in notifiers {
        loop {
            let m: M = traceforge::recv_tagged_msg_block_as(Visibility::Invisible, move |t, _| t == src);
            match m {
                M::NCommit { ev, .. } => committed |= bit(ev),
                M::NSnap { req, events, .. } => {
                    open[req as usize] = true;
                    snap[req as usize] = events;
                }
                M::NDeliver { req, ev, .. } => delivered[req as usize] |= bit(ev),
                M::NRefused { .. } => {}
                M::NFin { .. } => break,
                m => panic!("monitor: unexpected {m:?}"),
            }
        }
    }
    let mut ok = true;
    for r in 1..=MAX_REQ {
        if open[r] {
            let good = committed & !(snap[r] | delivered[r]) == 0;
            if mode == Mode::Assert {
                traceforge::assert_msg(good, "a stream lost a committed event");
            }
            ok &= good;
        }
    }
    if mode == Mode::Verdict {
        let m: M = traceforge::recv_tagged_msg_block_as(Visibility::Invisible, move |t, _| t == observer);
        assert!(m == M::NVisFin, "monitor: unexpected {m:?}");
        traceforge::send_msg_as(me, Visibility::Visible, M::Verdict(ok));
    }
}
