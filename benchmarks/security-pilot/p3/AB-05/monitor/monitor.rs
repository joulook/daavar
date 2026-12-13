//! Notes and the end-state monitor of AB-05, Rust side (mirrors monitor/bench/secp3/ab05/Notes.java; shape of P3
//! AT-09's monitor/monitor.rs). Notes: NSent (agent, notifier 0, before each event's send), NAssembled (observer,
//! notifier 1, its final artifacts after reading its streams to their ends), NFin. Property: every assembled
//! artifact equals the sent chunks c1..cn, each once, in order. Modes: assert (that), aloss (every sent chunk
//! occurs), adup (no chunk twice), verdict (visible Verdict of the assert property), plain.
use crate::msgs::{append, M};
use traceforge::thread::ThreadId;
use traceforge::Visibility;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Mode {
    Plain,
    Assert,
    Aloss,
    Adup,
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
    pub fn sent(&self, ev: u32) {
        self.note(M::NSent { ev, src: self.me });
    }
    pub fn assembled(&self, id: u32, parts: u64) {
        self.note(M::NAssembled { id, parts, src: self.me });
    }
    pub fn fin(&self) {
        self.note(M::NFin { src: self.me });
    }
}

fn occurrences(code: u64, p: u32) -> u32 {
    let (mut c, mut n) = (code, 0);
    while c > 0 {
        if c % 10 == p as u64 {
            n += 1;
        }
        c /= 10;
    }
    n
}

/// The monitor process: notifier 0 (agent) then notifier 1 (observer), each up to its NFin.
pub fn monitor(mode: Mode, notifiers: Vec<ThreadId>) {
    let me = traceforge::thread::current().id();
    let (mut expected, mut sent, mut ok) = (0u64, 0u32, true);
    for src in notifiers {
        loop {
            let m: M = traceforge::recv_tagged_msg_block_as(Visibility::Invisible, move |t, _| t == src);
            match m {
                M::NSent { ev, .. } => {
                    expected = append(expected, ev);
                    sent += 1;
                }
                M::NAssembled { parts, .. } => {
                    let eq = parts == expected;
                    let no_loss = (1..=sent).all(|p| occurrences(parts, p) >= 1);
                    let no_dup = (1..=sent).all(|p| occurrences(parts, p) <= 1);
                    match mode {
                        Mode::Assert => traceforge::assert_msg(eq, "an assembled artifact is not c1..cn"),
                        Mode::Aloss => traceforge::assert_msg(no_loss, "an assembled artifact lost a chunk"),
                        Mode::Adup => traceforge::assert_msg(no_dup, "an assembled artifact duplicated a chunk"),
                        _ => {}
                    }
                    ok &= eq;
                }
                M::NFin { .. } => break,
                m => panic!("monitor: unexpected {m:?}"),
            }
        }
    }
    if mode == Mode::Verdict {
        traceforge::send_msg_as(me, Visibility::Visible, M::Verdict(ok));
    }
}
