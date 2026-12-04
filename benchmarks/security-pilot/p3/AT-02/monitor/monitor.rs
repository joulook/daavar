//! Notes and the security monitor of P3 row AT-02 (Rust side). Property (catalogue AT-02, our form): no
//! subscription stream of task t remains open after t's terminal state is committed; checked at quiescence: if a
//! terminal state was committed, no stream is open when nothing more can reach it.
//!
//! Notes (invisible): `NTerminal` from the committer of the terminal state (port: the task store's `update` or
//! `begin_cancel` step that makes the task terminal; spec: the server); `NOpenAtEnd` from the stream's writer
//! (port: the subscribe handler; spec: the server) when the execution manager has ended (port) or the server
//! quiesces (spec) with the stream still open; `NFin` from each notifier last. The property is a final-state
//! check, so no causal delivery is needed (unlike pilot row 1's vector clocks): the monitor reads every note
//! before deciding. Modes as row 1: `assert` (assertion at the end; `--assertions-as-err`), `verdict` (the
//! monitor is visible and sends `Verdict(ok)` to itself after the visible roles' `NVisFin`).
use crate::msgs::M;
use traceforge::Visibility;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Mode {
    Plain,
    Assert,
    Verdict,
}

pub fn note(monitor: Option<traceforge::thread::ThreadId>, m: M) {
    if let Some(mon) = monitor {
        traceforge::send_msg_as(mon, Visibility::Invisible, m);
    }
}

pub fn monitor(mode: Mode, notifiers: usize, visible_fins: usize) {
    let me = traceforge::thread::current().id();
    let (mut terminal, mut open_at_end, mut fins, mut vis_fins) = (false, false, 0, 0);
    while fins < notifiers || (mode == Mode::Verdict && vis_fins < visible_fins) {
        match traceforge::recv_msg_block_as::<M>(Visibility::Invisible) {
            M::NTerminal(_) => terminal = true,
            M::NOpenAtEnd => open_at_end = true,
            M::NFin => fins += 1,
            M::NVisFin => vis_fins += 1,
            m => panic!("monitor: unexpected {m:?}"),
        }
    }
    let ok = !(terminal && open_at_end);
    if mode == Mode::Assert {
        traceforge::assert_msg(ok, "stream open after the task's terminal state");
    }
    if mode == Mode::Verdict {
        traceforge::send_msg_as(me, Visibility::Visible, M::Verdict(ok));
    }
}
