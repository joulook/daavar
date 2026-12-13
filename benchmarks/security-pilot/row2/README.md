# security-pilot row 2: session close vs an in-flight tools/call (AT-10 session form, rmcp)

Security pilot, row 2. Catalogue row AT-10 (AgentThread p.8), session form. Hypothesis: on rmcp's Streamable HTTP server, a session's HTTP DELETE is acknowledged (202)
before the session worker has taken the close, so the server can still hand items of the session's in-flight
requests to their response streams after the acknowledgement.

**Verdict: violation of the row's mapped property (no write on s after the DELETE's 202), confirmed on the real
rmcp.** No literal MUST of the pinned MCP revision is broken (see Sources). The port violates the mapped property and
does not conform to our strengthened specification program; the patched port conforms to it; the native rmcp test
fails on the pin and passes with the patch.
Port faithfulness: the port was reviewed independently against the SDK source and corrected after review until
accepted.

## Sources (pins)

- SDK: modelcontextprotocol/rust-sdk `2d777864b4cf919d24e6cd4273c814ca5726e9b8` (main after #1558), crate `rmcp`:
  `transport/streamable_http_server/tower.rs` (handle_post, handle_delete), `.../session/local.rs` (close_session,
  LocalSessionHandle::close, the session worker), `transport/worker.rs`, `service.rs`. Every line citation was checked against a
  `git archive` of that commit.
- Specification: MCP 2026-07-28 (modelcontextprotocol `d4b31723`).
  **Our strengthened contract, not the pinned requirement.** The pin removed sessions (changelog.mdx:12); the session
  DELETE is the legacy 2025-11-25 path (versioning.mdx:172: "out of scope for this document"), whose text is not in
  the pinned revision. In the pin, closing the SSE response stream is the cancellation signal (cancellation.mdx:39-41); here
  the client keeps that stream open. The nearest clauses are stdio.mdx:82 ("MUST NOT send any further messages for
  it", stdio only) and cancellation.mdx:73-76 (SHOULD "Not send a response for the cancelled request"); they do not
  directly establish a violation for the legacy DELETE. Our modelling assumption (catalogue row AT-10's mapping): a DELETE
  cancels every request in flight on the session, and the spec program (spec.rs:75-84) also ends the open stream in
  the step that sends the 202, which is stronger than "no later messages".
- Tools: TraceForge `9296694` (Daavar's pin), its `conf-join`.

## Programs

| program | where | what |
|---|---|---|
| spec | `spec/spec.rs` | one server process, one atomic step per message; the close and its 202 are one step |
| port | `port-rust/src/port.rs` | rmcp at the pin: `http` (tower handlers + session map; the event queue's bound at capacity 1), `worker` (LocalSessionWorker::run), bounded `stream` (the request's mpsc channel + SSE body; a write is the `Put`'s application there, a drop completes with `Dropped`) |
| portfix | `port-rust/src/port.rs`, `fixed` | the patch `native/fix-close-waits-for-worker.patch` (initialized-session path) |
| client = adversary | `adversary/client.rs` | visible; principal = the session's client; K = 2 actions from {revoke = DELETE, delay = Release of the tool, read = Pull}; then reads its stream to the end |
| tool | `adversary/client.rs::handler` | environment, identical in both: P awaited progress notifications, then S more from spawned tasks (not awaited, racing the response), then waits for Release, then returns |
| monitor | `monitor/monitor.rs` | plain process, causal delivery; asserts: no `NoteWrite` (noted by the stream endpoint where an item of s enters the channel) after `NoteRevoke` (noted in the step that sends the 202) |

Every port step cites its SDK lines in `port.rs`; its header argues for every channel bound left out. Observation:
only `client`. Uncovered client words fall in three classes: (A) `Delete, Ack, …, Release, …, Sse{1,Result}` (the tool
returned only after the client released it, after the 202); (B) `Ack, Pull, Empty, …, Sse{..}` (an item entered the
stream after the 202: the client found it empty after the 202); (C) `Delete, Ack, Pull, Empty, …, End` with no item
after the 202 (the stream is still open after the 202; a non-conformance that comes from the spec's strength alone,
without a late write). (A) and (B) are new hand-offs into the response stream after the 202 and carry the verdict.

ARGS: `<spec|port|portfix>[,mon][,k<K>][,c<C>][,p<P>][,s<S>]` (K adversary bound, default 2; C the port's channel
capacity, default 16 = rmcp's default; P awaited progress notifications, default 1; S progress notifications from
spawned tasks, default 0; `mon` = monitor run). The native test's tool is `c2,p2,s1`.

## Commands

```
cd benchmarks/security-pilot/row2
(cd port-rust && cargo build --release --offline -j 2)
(cd ../../../traceforge && cargo build --release --offline -j 2 -p traceforge --bin conf-join)
for c in k2 k2,c1,p2 k2,c1,p1,s1 k2,c2,p3 k2,c2,p2,s1; do ./run.sh $c; done   # writes out/<opts>/
```
Exports: `export spec|impl --model fifo` (no notes); joins `conf-join --decide spec.jsonl port.jsonl`; monitor runs
`count impl --model causal --assertions-as-err -- <prog>,mon,<opts>` (the spec's monitor run is `spec,mon` on the impl
side). 1 thread each.

## Results

Exports (graphs / distinct client words; uncovered words against the spec, by class A/B/C) and monitor runs
(violating / total executions):

| cell | spec | port | portfix | monitor spec | monitor port | monitor portfix |
|---|---|---|---|---|---|---|
| k2 (C=16, P=1) | 268 / 18 | 1 093 / 25, **7 uncovered** (5/1/1) | 668 / 18, conforms | 0 / 141 | **141 / 1 273** | 0 / 1 265 |
| k2,c1,p2 | 755 / 24 | 3 772 / 32, **8** (5/2/1) | 2 038 / 19, conforms | 0 / 426 | **302 / 4 001** | 0 / 4 032 |
| k2,c1,p1,s1 | 1 218 / 33 | 5 416 / 46, **13** (10/2/1) | 3 032 / 27, conforms | 0 / 677 | **666 / 5 961** | 0 / 5 978 |
| k2,c2,p3 | 2 266 / 29 | 25 221 / 38, **9** (5/3/1) | 13 807 / 24, conforms | 0 / 1 318 | **1 320 / 27 573** | 0 / 27 594 |
| k2,c2,p2,s1 (native's tool) | 3 646 / 39 | 34 582 / 53, **14** (10/3/1) | 19 503 / 33, conforms | 0 / 2 103 | **3 011 / 38 931** | 0 / 38 932 |

Each join: no false alarm, no unresolved word. In k2 the portfix export is byte-identical to the spec's (md5
`ae1d691b`). Times: under 7 s per run, 1 thread. Outputs: `out/<cell>/`.
An independent replay of every cell gave the same counts and byte-identical exports.

## Native confirmation (real rmcp)

`native/test_session_close_inflight.rs` (a `[[test]]` entry with required features `server`,
`transport-streamable-http-server`): legacy session mode, `LocalSessionManager` with capacity 2 and no priming,
in-process tower calls. The tool sends three progress notifications (the client reads none, so the worker blocks
handing over the third), the client DELETEs the session and gets 202, only then is the tool released; the client
reads the stream to its end (a timeout fails). Asserts: no result after the 202, and at most 2 progress items.
20 trials per run, `cargo test --offline -p rmcp --features server,transport-streamable-http-server --test
test_session_close_inflight` (toolchain 1.96, offline lock md5 `b535d4d5`):

| tree | result after the 202 | 3rd progress handed over after the 202 |
|---|---|---|
| rmcp `2d777864` | 7, 4, 5, 5, 4, 4 of 20 (six earlier runs); 5, 1, 2 of 20 (three later runs) | 20 of 20 in every run |
| with the patch | 0 of 20 (nine runs) | 0 of 20 |

The test file is md5 `fc864062` (unchanged since its correction after review); `native-runs.sh` ran the three
later runs. An independent replay (three runs per tree) gave a result after the 202 in 4, 1, 3 of 20 trials and
the third progress after it in 20 of 20 on the pin, and 0 of 20 for both with the patch.

## The SDK path and the fix shape

`handle_delete` (tower.rs:2506-2537) → `close_session` (local.rs:96-109) removes the session from the map and calls
`LocalSessionHandle::close` (local.rs:893-899), which only queues `SessionEvent::Close`; the 202 follows. The worker
takes events in an unbiased `select!` (local.rs:1143-1180): a handler message ready together with the queued `Close`
is taken first in some schedules and handed to the request's stream (`handle_server_message`, local.rs:664-683); a
hand-off blocked on a full channel (local.rs:672) completes after the 202 whenever the client reads. Patch:
`close()` cancels a `closing` token and, once the session is initialized, waits until the worker has been dropped
(a drop guard declared last, so after every response-stream sender); the worker takes `closing` at the top of its
loop, in its `select!`, and around its blocked sends. Before initialization `close()` still only queues `Close`.
Session-related rmcp tests with the patch: lib `streamable_http_server` 36/36, session_store, stale_session,
sse_concurrent_streams, event_store, session_isolation, get_404_session_expired all pass. `idle_timeout_log`
passes alone and with `--test-threads=1`, but `test_keep_alive_timeout_does_not_emit_error_log` fails when the
file's two tests run in parallel (the pin passes). It is caused by the patch, per an independent replay
experiment: the patched `close()` waits for the worker, whose quit log (worker.rs:236) then fires on the other
test's thread, which has no subscriber; tracing-core 0.1.36 caches `Interest::never` for that shared callsite, so the
DEBUG event the test expects is lost. It is a test-harness artifact: with its own `set_default(registry())` the test
passed 5/5 in parallel. A second independent review holds the causation unproved from the test's structure alone. The upstream
pull request, modelcontextprotocol/rust-sdk#1602, adjusts the test to its own registry.

## Upstream

| Finding | Issue | Fix | State |
|---|---|---|---|
| A tool's result or progress reaches the response stream after the session's DELETE is acknowledged (rmcp) | [rust-sdk#1575](https://github.com/modelcontextprotocol/rust-sdk/issues/1575) | [rust-sdk#1602](https://github.com/modelcontextprotocol/rust-sdk/pull/1602) | merged 2026-12-13 as `1d97bdc6`; the issue is closed |

The merged change is the patch above on main `e569cfb4`, with three additions made in review: a close also
interrupts a stream disconnect blocked on a full stream (`close_sse_stream`); the worker's six close-interruptible
steps use `CancellationToken::run_until_cancelled` in place of a `select!` on the token; rmcp requires tokio-util
0.7.12. The port forms were not read again against the merged commit, and the native test was not run at the merged
commit itself; the pull request's test (`test_session_close_inflight`) passed in upstream CI at its final head
`fe71b267`.

## Limits

The spec program rests on the mapping above, not on a session clause of 2026-07-28. Only the initialized-session path
is modelled. The serve loop is not a process (port.rs header). Monitor counts are execution counts, not native
frequencies. The monitor counts executions with a write not causally before the 202, writes concurrent with it
included; that is not a count of A/B words. `Release` is environment scheduling (when the tool finishes), not a
power of the client. Class (C) words (the stream still open after the 202, no late item) are a faithful SDK
observation and non-conformance from the spec's strength alone; A and B carry the verdict.
