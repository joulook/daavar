# rmcp-timeout-cancel: a request timeout racing the response

**Family:** case study (MCP, Model Context Protocol). **Sources (pins):** specification
modelcontextprotocol/modelcontextprotocol `8ac6f19d8ba53dde4860021ab9e7f3e1187f120f`, revision 2026-07-28
(docs/specification/2026-07-28/basic/patterns/cancellation.mdx, basic/transports/stdio.mdx); Rust client core
modelcontextprotocol/rust-sdk main `3727335ffed1092e971591468b8b0b7230d511f3` (rmcp, `crates/rmcp/src/service.rs`).
Fixed rewrite: the same core with the proposed fix applied (a cancellation the SDK creates for its own request is
queued together with the id of that request, and the service loop hands it to the transport only while no response
to the request has been read).

**Tools:** the TraceForge submodule of this repository. `rust/src/imp.rs` cites its source in its header and
`MAP.md` maps each step to source lines; `rust/src/spec.rs` cites the specification text it follows.

## What is checked

One client makes one `tools/call` with a request timeout. The server answers with a result or an error at any
time, or never. The question: can the client send `notifications/cancelled` for the request after it has read the
response for it?

Scope: this one call and its request timeout. The other places where rmcp creates a cancellation (the idle and
total timers, `RequestHandle::cancel`, dropped requests and subscriptions, a lagging subscription) are not in the
model; `MAP.md` lists them.

The text: "Cancellation notifications MUST only reference requests that: were previously issued by the client; are
believed to still be in-progress" (cancellation.mdx:68-70). "Believed" is not defined, so the specification program
is checked twice:

| | a `Cancelled{id}` is allowed |
|---|---|
| `issued`, the relaxed baseline | once request `id` has been issued (first clause only) |
| `in-progress`, the reading under check | once request `id` has been issued and until the client has read the response for `id` |

In support of the reading: "already completed requests" are among the invalid cancellation notifications
(cancellation.mdx:113-117).

In both, a cancellation sent before the response is read may cross the response on the wire
(cancellation.mdx:86-89).

## Programs

| Program | Where | Source |
|---|---|---|
| spec | `rust/src/spec.rs` | the MCP specification text only, under a reading |
| rust | `rust/src/imp.rs` with `FIXED = false` | rmcp client core at rust-sdk main `3727335` |
| fixed | `rust/src/imp.rs` with `FIXED = true` | the same core with the proposed fix |
| mutant1 | `rust/src/spec.rs` | spec that cancels an id never issued |
| mutant2 | `rust/src/spec.rs` | spec that may cancel before issuing the request |
| mutant3 | `rust/src/spec.rs` | spec without the second clause (the baseline `issued`) |

All programs share `rust/src/msgs.rs` (the vocabulary) and `rust/src/env.rs` (the server and the launcher).

## Roles and observation

- `client` (observed): the program under test.
- `server` (observed, environment): reads what the client sends. It answers the request at most once, with
  `Result` or `Error`, now or after reading more. Once it has read a `Cancelled` for the request it has not
  answered, it sends nothing more for it (stdio.mdx:81-82). On `CloseStdin` it sends `Close` and ends.

Model fifo. The client's timer is the non-blocking receive: its empty outcome is "the timer fired and no response
has been read". A send of `Cancelled` is the point where the service loop hands the notification to the transport;
a receive is the point where the transport returns a message to the loop.

## Vocabulary

client → server: `CallTool{id}`, `Cancelled{request_id}`, `CloseStdin`.
server → client: `Result{id}`, `Error{id}`, `Close`.

## Results

`bin/daavar check benchmarks/rmcp-timeout-cancel` (offline, fifo, both enumerations complete):

| reading | direction | uncovered / lines | verdict |
|---|---|---|---|
| issued | rust <= spec | 0 / 12 | conforms |
| issued | fixed <= spec | 0 / 10 | conforms |
| issued | mutant1, mutant2 <= spec | 44 / 68, 24 / 76 | rejected |
| in-progress | rust <= spec | 2 / 12 | violation |
| in-progress | fixed <= spec | 0 / 10 | conforms |
| in-progress | mutant1, mutant2, mutant3 <= spec | 36 / 60, 24 / 68, 8 / 52 | rejected |

The two uncovered words of `rust` under `in-progress`:

```
client: s CallTool{1}, r Result{1}, s Cancelled{1}, s CloseStdin
client: s CallTool{1}, r Error{1}, s Cancelled{1}, s CloseStdin
```

The client reads the response for request 1 and then sends the cancellation for request 1.

## Upstream

The finding was reported to the rmcp project on 2026-12-09, with the commands of this directory:

| Finding | Issue | Pull request |
|---|---|---|
| A client sends `notifications/cancelled` for a request whose response it has already read (rmcp) | [rust-sdk#1621](https://github.com/modelcontextprotocol/rust-sdk/issues/1621) | [rust-sdk#1622](https://github.com/modelcontextprotocol/rust-sdk/pull/1622) |

The pull request carries the change that `fixed` models.

## Limits

- The rewrite collapses the caller's task and the service task into one process; their interleavings are the
  nondeterministic points J1, J2 and J3 of `rust/src/imp.rs`.
- After a timeout the client may shut down before the service loop takes the queued cancellation, which is then
  dropped (J3). Both rewrites include this.
- A send is the hand-off to the transport, not the write of the bytes. The transport writes in a separate task.
- Payloads, error codes and the cancellation reason are dropped. One request; no progress notifications.
- rmcp drops a timeout cancellation when its outbound queue or its limit of timeout cancellations in flight is
  full. With one request neither is full, so the model always queues it.
- `fixed <= spec` is a result for this call and its request timeout, not for every cancellation rmcp can create.
- The specification program covers the rules on which requests a cancellation may reference. The timeout rule
  (cancellation.mdx:48-50, SHOULD) is not an obligation in it.
- The verdict under `in-progress` is a verdict under that reading. The text does not define "believed".
