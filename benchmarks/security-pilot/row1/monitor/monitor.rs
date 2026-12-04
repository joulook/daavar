//! Notes and the security monitor of row 1, Rust side (mirrors monitor/bench/secpilot/row1/Notes.java).
//! Notes are sent invisibly inside the step that performs the change or the effect, before the first send
//! that exposes it. The model is fifo (to match the Java exports), so causal delivery is user space: each
//! notifier keeps a vector clock (entry `src` incremented per note, carried on every hidden message); the
//! monitor buffers notes and delivers one from `src` with clock V only when V[src] = D[src] + 1 and V[k] <= D[k]
//! otherwise. Property: no Effect(Push to p) after Revoke(p) (catalogue AB-04 / AT-05).
use crate::msgs::{merge, principal_of, Vc, M};
use traceforge::thread::ThreadId;
use traceforge::Visibility;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Mode {
    Plain,
    Assert,
    Verdict,
}

/// A notifier's clock.
pub struct Clock {
    pub me: usize,
    pub monitor: Option<ThreadId>,
    pub vc: Vc,
}

impl Clock {
    pub fn new(me: usize, monitor: Option<ThreadId>) -> Self {
        Clock { me, monitor, vc: [0; 3] }
    }
    pub fn recv(&mut self, other: Vc) {
        self.vc = merge(self.vc, other);
    }
    fn note(&mut self, mk: impl FnOnce(usize, Vc) -> M) {
        if let Some(mon) = self.monitor {
            self.vc[self.me] += 1;
            traceforge::send_msg_as(mon, Visibility::Invisible, mk(self.me, self.vc));
        }
    }
    pub fn revoke(&mut self, config: &str) {
        let c = config.to_string();
        self.note(|src, vc| M::NRevoke { config: c, src, vc });
    }
    pub fn effect(&mut self, config: &str, ev: u32) {
        let c = config.to_string();
        self.note(|src, vc| M::NEffect { config: c, ev, src, vc });
    }
    pub fn fin(&mut self) {
        self.note(|src, vc| M::NFin { src, vc });
    }
}

fn note_of(m: &M) -> Option<(usize, Vc)> {
    match m {
        M::NRevoke { src, vc, .. } | M::NEffect { src, vc, .. } | M::NFin { src, vc } => Some((*src, *vc)),
        _ => None,
    }
}

fn deliverable(src: usize, v: Vc, d: Vc) -> bool {
    (0..3).all(|k| if k == src { v[k] == d[k] + 1 } else { v[k] <= d[k] })
}

/// The monitor process.
pub fn monitor(mode: Mode, notifiers: usize, visible_fins: usize) {
    let me = traceforge::thread::current().id();
    let mut buffer: Vec<M> = Vec::new();
    let mut vis_fins = 0;
    let mut d: Vc = [0; 3];
    let mut revoked: Vec<&'static str> = Vec::new();
    let mut ok = true;
    let mut fins = 0;
    while fins < notifiers {
        // deliver a deliverable buffered note, else receive one more message
        let pos = buffer.iter().position(|m| note_of(m).is_some_and(|(s, v)| deliverable(s, v, d)));
        let n = match pos {
            Some(i) => buffer.remove(i),
            None => {
                let m: M = traceforge::recv_msg_block_as(Visibility::Invisible);
                if m == M::NVisFin {
                    vis_fins += 1;
                } else {
                    buffer.push(m);
                }
                continue;
            }
        };
        let (src, _) = note_of(&n).unwrap();
        d[src] += 1;
        match n {
            M::NRevoke { config, .. } => revoked.push(principal_of(&config)),
            M::NEffect { config, .. } => {
                let good = !revoked.contains(&principal_of(&config));
                if mode == Mode::Assert {
                    traceforge::assert_msg(good, "push after its revocation");
                }
                ok &= good;
            }
            M::NFin { .. } => fins += 1,
            _ => unreachable!(),
        }
    }
    if mode == Mode::Verdict {
        while vis_fins < visible_fins {
            let m: M = traceforge::recv_msg_block_as(Visibility::Invisible);
            assert!(m == M::NVisFin, "monitor: unexpected {m:?}");
            vis_fins += 1;
        }
        traceforge::send_msg_as(me, Visibility::Visible, M::Verdict(ok));
    }
}
