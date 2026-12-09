# rmcp-timeout-cancel: map from the source to `rust/src/imp.rs`

Source: modelcontextprotocol/rust-sdk main `3727335`, `crates/rmcp/src/service.rs`.

| rewrite | source | note |
|---|---|---|
| send `CallTool{1}` | `send_request_with_option` 1242, fresh id 1263 (in `send_request_with_option_and_subscription`); loop arm `PeerSinkMessage::Request` 1998-2026: pending entry 2015, `transport.send` 2021 | the model's id 1 stands for the id of the call |
| J1: `recv_msg` against its empty outcome | `await_response` 890, `tokio::time::timeout(timeout, &mut self.rx)` 899; loop read `transport.receive()` 1871 | empty outcome = the timer fired, no response read |
| empty outcome: send `Cancelled{1}` | `send_timeout_cancel_notification` 953-971 closes the receiver, removes the pending entry and queues the notification (`try_timeout_cancel_request` 1373, `try_send_cancellation` 1391); loop arm `PeerSinkMessage::Notification` 2031, `transport.send` 2092 | |
| J2: response read, then `Cancelled{1}` or not | unbiased `tokio::select!` 1863 over `transport.receive()` 1871 and `peer_rx.recv()` 1880; response to the responder 2280-2293 (result), 2294 on (error), dropped when the pending entry is gone; the notification is taken in a later iteration, 2031-2092 | no check between the two that no response to the request was read |
| J3: empty outcome, then `Cancelled{1}` or not | the caller has its `Timeout` and may call `RunningService::cancel` 1590 (`close` 1545, token cancelled 1549); `select!` arm `serve_loop_ct.cancelled()` 1916 against `peer_rx.recv()` 1880; the exit test of the drain 1849-1858 does not look at `peer_rx`; `drop(peer_rx)` 2327 | a cancellation still queued at shutdown is dropped |
| response for another id: dropped | `remove_pending_request` returns `None`, 2285-2286 | |
| tail: read and drop, then `CloseStdin` | `Event::Quit` 1932-1939; `transport.close()` 2333 | |

`FIXED = true` (the proposed fix): a cancellation the SDK creates for its own request is queued together with the
id of that request, as a field for the loop (the notification itself names the request already). On a timeout the
caller, under the lock on the pending entries, marks the request as unanswered if the cancellation was queued, the
handle still names its original request and the loop has not settled the request already. The response arms
remove the mark. In the `PeerSinkMessage::Notification` arm, before `transport.send`, the loop hands the
notification to the transport only if the request is marked or still has a pending entry; otherwise nothing is
sent (a response was read, or the request was never sent). In the model, where the request is always sent and the
cancellation always queued, this removes the `Cancelled` of J2 and nothing else.

Abstractions: the caller's task and the service task are one visible process; their interleavings are J1, J2 and
J3.
A send is the hand-off to the transport (`transport.send(..)` called), not the write of the bytes. Result payloads,
error codes and the reason string are dropped.

Not modelled, although the fix touches them: `RequestHandle::cancel` called by the user after the response (same
order, deterministic; covered by the native test); the idle and total timers of
`await_response_with_progress_timeout` (973 on); the cancellations sent when a request or a subscription is dropped
(`service/client.rs`); the cancellations the loop queues for a lagging and for a closed subscription; requests
still pending when the loop stops reading; a timer that fires while the request is still queued. Also not
modelled: the drop of a timeout cancellation on a full queue, progress notifications, a failed send of the
request, transport write failures, EOF not caused by `CloseStdin`, more than one request.
