//! The monitor of P3 row AT-10, A2A cancel form (adversary API "Security property"): a plain process receiving
//! semantic notes; monitor runs use `--model causal` (as pilot row 2's monitor/monitor.rs, which this copies in
//! shape). Property P (catalogue AT-10, our form for A2A; the default, strict): no event of task t is written to the
//! client (an item handed to its task stream, or a push notification sent to its webhook) after the client's
//! CancelTask(t) is acknowledged. Weaker property P' (option `excan`, reported alongside): the same,
//! except that the task's CANCELED status itself is exempt (P' isolates the other late writes).
//!
//! Notes (sent invisibly): `NRevoke` in the step that sends the acknowledgement `CancelOk`, before that send;
//! `NWrite(ev)` in the step that sends a push (the POST; a2a-java with `handoff`: the hand-off to the push chain), `NItem(ev)` / `NItemErr` in the
//! step that hands an item to the stream, each before the write. Per-event assertion on a write: no revoke noted before it. Under causal delivery a write that happens
//! before the acknowledgement is always received first; a write not causally before it is received after it in
//! some execution, which is then counted (as row 2: writes concurrent with the acknowledgement are included).
//! It ends after `fins` `NFin` notes (one per notifier).
use crate::msgs::{Ev, St, M};
use traceforge::thread::ThreadId;
use traceforge::Visibility;

pub fn note(mon: Option<ThreadId>, m: M) {
    if let Some(mon) = mon {
        traceforge::send_msg_as(mon, Visibility::Invisible, m);
    }
}

/// `chans` = (push, stream): the channels asserted on (an attribution aid; both in the reported runs); `excan`:
/// property P' (the CANCELED status exempt).
pub fn monitor(fins: u32, chans: (bool, bool), excan: bool) {
    let (mut revoked, mut seen) = (false, 0);
    while seen < fins {
        match traceforge::recv_msg_block::<M>() {
            M::NRevoke => revoked = true,
            // P' only: the CANCELED status is exempt
            M::NWrite(Ev::Status(St::Canceled)) | M::NItem(Ev::Status(St::Canceled)) if excan => {}
            M::NWrite(_) => {
                if chans.0 {
                    traceforge::assert_msg(!revoked, "AT-10: a push of the task sent after its cancel was acknowledged");
                }
            }
            M::NItem(_) | M::NItemErr => {
                if chans.1 {
                    traceforge::assert_msg(!revoked, "AT-10: a stream item of the task written after its cancel was acknowledged");
                }
            }
            M::NFin => seen += 1,
            m => panic!("monitor: unexpected {m:?}"),
        }
    }
}
