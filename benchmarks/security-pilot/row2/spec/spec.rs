//! The specification program of row 2: a server with one session s, from the MCP specification at
//! modelcontextprotocol/modelcontextprotocol d4b317231161ee96d3eefb2448bda4230c76f4c6, revision
//! 2026-07-28, as the catalogue row AT-10 maps it (cancellation, our mapping).
//!
//! Text it follows (quoted ≤15 words each):
//! * basic/transports/stdio.mdx, Cancellation: servers "MUST NOT send any further messages for it."
//! * basic/transports/index.mdx, Cancellation: "The protocol-level rules are the same everywhere".
//! * basic/patterns/cancellation.mdx, Transport-Specific Cancellation (Streamable HTTP): "The server
//!   MUST treat a client disconnect as cancellation of that request."
//! * basic/patterns/cancellation.mdx, Behavior Requirements: servers SHOULD "Not send a response
//!   for the cancelled request".
//! The mapping (not text of 2026-07-28, which removed sessions, changelog.mdx item 1): closing the
//! session (HTTP DELETE, a legacy-revision request, basic/versioning.mdx "Legacy") cancels every
//! request in flight on it; so once the close is processed and acknowledged, nothing more is sent
//! for those requests. The legacy revision's own session text (2025-11-25 transports) is not in
//! the pinned revision and is not used.
//!
//! The server is one process; each received message is handled in one atomic step. Its writes go
//! to request 1's stream endpoint (`client::stream`, unbounded: a buffer bound is the
//! implementation's), which the client reads on demand.
//! * `Post{r}` (session open): start the tool (`Work{r}`), reply `Opened{r}` (CTRL).
//! * `Prog{r}`: while the session and r's stream are open, write `Progress`; otherwise drop it.
//!   Either way an awaited notification is answered (`ProgAck`).
//! * `Done{r}`: while the session and r's stream are open, write `Result` and end the stream
//!   (`Drop`, then wait for `Dropped`: the stream ends with its response); otherwise drop it.
//! * `Delete`: the close and its acknowledgement are one step: the session closes, the open
//!   stream ends (`Drop`, then wait for `Dropped`), and the reply is `Ack` (CTRL). Nothing for
//!   the session is written after that step.
//! * `Fin`: the server shuts down and ends (`Gone` to the tool).
//! Monitor runs: `NoteRevoke` in the `Delete` step before the `Ack` send (the acknowledgement);
//! `NoteWrite` is sent by the stream endpoint where a `Put` is applied (client.rs `stream`).

use traceforge::thread::ThreadId;
use traceforge::{recv_msg_block, recv_tagged_msg_block, send_msg, send_tagged_msg};

use crate::msgs::*;

pub fn server(client: ThreadId, h1: ThreadId, sse: ThreadId, mon: Option<ThreadId>) {
    let note = |n: M| {
        if let Some(m) = mon {
            send_msg(m, n);
        }
    };
    let (mut open, mut stream) = (true, false);
    // End the stream: drop the sender and wait until the drop is applied.
    let drop_stream = || {
        send_msg(sse, M::Drop);
        let d: M = recv_tagged_msg_block(move |tid, t| tid == sse && t == Some(DROPPED));
        assert_eq!(d, M::Dropped);
    };
    loop {
        match recv_msg_block::<M>() {
            M::Post { req } => {
                assert!(open, "spec: the client posts only once, first");
                stream = true;
                send_msg(h1, M::Work { req });
                send_tagged_msg(client, CTRL, M::Opened { req });
            }
            M::Prog { ack, .. } => {
                if open && stream {
                    send_msg(sse, M::Put { item: Item::Progress });
                }
                if ack {
                    send_msg(h1, M::ProgAck);
                }
            }
            M::Done { .. } => {
                if open && stream {
                    send_msg(sse, M::Put { item: Item::Result });
                    drop_stream();
                    stream = false;
                }
            }
            M::Delete => {
                assert!(open, "spec: the client revokes at most once");
                open = false;
                if stream {
                    drop_stream();
                    stream = false;
                }
                note(M::NoteRevoke);
                send_tagged_msg(client, CTRL, M::Ack);
            }
            M::Fin => {
                assert!(!stream, "spec: the client ends after its stream ended");
                send_msg(h1, M::Gone);
                break;
            }
            m => panic!("spec server: unexpected {m:?}"),
        }
    }
    note(M::NoteFin);
}
