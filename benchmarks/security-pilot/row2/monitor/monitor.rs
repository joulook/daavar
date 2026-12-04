//! The monitor of row 2 (adversary API, "Security property"): a plain process (not
//! `spawn_monitor`) receiving semantic notes under causal delivery (`--model causal`).
//!
//! Authority mirror: session s is owned by the client and live (initial state).
//! Property AT-10 (session form), per-event assertion: on `NoteWrite{..}` for session s,
//! `!revokedAt(Client, s)`: no item of s is handed to a response stream after the session's
//! close is acknowledged: the close is noted in the step that sends its acknowledgement (the
//! HTTP 202), just before that send; a write is noted by the stream endpoint in the step that
//! applies the `Put` (the item enters the channel), before any later step of that endpoint. `assert_on = false` makes it a passive mirror (not used by the exports, which run
//! without notes).
//!
//! It ends after `fins` `NoteFin` notes (one per notifying process: spec 1, port 2).

use traceforge::recv_msg_block;

use crate::msgs::*;

pub fn monitor(fins: u32, assert_on: bool) {
    let (mut revoked, mut seen) = (false, 0);
    while seen < fins {
        match recv_msg_block::<M>() {
            M::NoteRevoke => revoked = true,
            M::NoteWrite { .. } => {
                if assert_on {
                    traceforge::assert_msg(!revoked, "AT-10: a write on session s after its close was acknowledged");
                }
            }
            M::NoteFin => seen += 1,
            m => panic!("monitor: unexpected {m:?}"),
        }
    }
}
