# security-pilot / P3 / AT-05, java-sdk form: closeGracefully vs an in-flight tools/call

**Catalogue AT-05** (AgentThread p.7), concurrent variant "MCP session close vs an in-flight call", here on
java-sdk's stdio server transport. Shape of pilot row 2 (rmcp, session DELETE vs in-flight call); Java API form of
pilot row 1.

**Our strengthened contract, not a requirement of the pinned MCP text** (the robustness framing of row 2). The pinned
revision has no clause on a server-side close (the catalogue row: "no session-close revocation clause located"). The
nearest clauses: basic/transports/stdio.mdx, Cancellation, "MUST NOT send any further messages for it" (a request the
client cancelled; none is cancelled here); basic/patterns/cancellation.mdx, SHOULD "Not send a response for the
cancelled request"; stdio.mdx:102 "Servers SHOULD exit promptly when their standard input is closed". The contract we
check is java-sdk's own Javadoc of `closeGracefully` (SMT 133-136: "Stop reading and cancel all in-flight requests
... without sending their pending output. Completes once the transport has shut down"), read as: once the returned
Mono has completed, no line of an in-flight request is written to stdout.

## Sources (pins)

- SDK: modelcontextprotocol/java-sdk `779893c0706b01ad565e8768b4a1dbe4367eb058` (the pin of Daavar's mcp-cancel Java
  cells, benchmarks/mcp-cancel/README.md), read with `git show 779893c0:<path>`. SMT =
  `mcp-core/src/main/java/io/modelcontextprotocol/modern/server/transport/StdioMcpTransport.java`; DAN =
  `.../modern/server/DefaultAsyncNotifier.java`; `.../modern/server/McpServer.java:225-238`. Upstream main
  `6c0a020b` (2026-11-26): SMT identical to the pin.
- Reactor: the pin's reactor-bom 2026.0.0-RC1 is not available offline; the scheduler behaviour ([R] in PortJava.java)
  was read from reactor-core 3.7.19 bytecode. Not verified at the pinned version.
- Specification: MCP 2026-07-28 (modelcontextprotocol `d4b31723`).
- Tools: JMC `20a59d2f` (Daavar's pin at 5c675c8; must, p2p), TraceForge `9296694` (conf-join).

The port was reviewed for faithfulness to the SDK source and corrected after review; so was its bounded fix form
`portfixb`.

## Mechanism

SMT 138-155: `closeGracefully` sets `closing` (140), then on boundedElastic disposes the in-flight subscriptions
(142-143), the reader (144), the writer worker (145) and its scheduler (146), and completes (149). The writer task
(296-304) checks only the request's `cancelled` flag (299), which the close does not set (only handleCancel, 227), and
then writes (303, 312-322). The worker's dispose cancels queued tasks but neither stops nor waits for a task already
running [R]. So a write task that started before the cleanup can write its line after the completion Mono has
completed.

## Programs (Java, package `bench.p3.at05`, one MpProgram `At05`)

| dir | file | what |
|---|---|---|
| `program/` | `At05.java`, `Msgs.java`, `Env.java` | wiring, ARGS, vocabulary; the tool and the stdout endpoint `out` (shared by all programs) |
| `spec/` | `SpecServer.java` | one `server`, one atomic step per message; the close and its acknowledgement are one step; nothing written after |
| `port-java/` | `PortJava.java` | the java-sdk port: `reader`, `state` (closing, the in-flight entry, the writer worker's queue), `sub` (the callback on the tool's thread), `writer`, `host`, `cleaner`; `portfix` = our unbounded fix (barrier on the writer before the completion; a task drops its line once closing), rejected; `portfixb` = our bounded fix (the same barrier, abandoned after `CLOSE_WRITER_DRAIN_TIMEOUT`; an untimed `timer` process) |
| `adversary/` | `Client.java`, `Adv.java` | the client = adversary (visible), principal Host; K actions from {close = closeGracefully().block(), delay = Release of the tool, read = Pull of stdout}; then EOF, reads stdout to its end. `Adv.java` copied from row 1 |
| `monitor/` | `Notes.java` | notes NRevoke (completion) / NWrite (line applied at stdout) / NFin, each acknowledged by the monitor; the monitor (assert or visible verdict) |
| `native/` | `StdioCloseInFlightTests.java`, `fix-close-waits-for-writer.patch`, `fix-close-waits-for-writer-bounded.patch` | the native test (real SDK) and the two fixes |

ARGS `<spec|port|portfix|portfixb>,<plain|assert|verdict>[,k<K>][,p<P>]` (K adversary bound, default 2; P progress
notifications the tool emits before it waits for the release, default 1).

## Commands (from the daavar root; JMCDIR, OUT, CORES as run-java.sh)

```
benchmarks/security-pilot/p3/AT-05/run-java.sh build
benchmarks/security-pilot/p3/AT-05/run-java.sh count  port,assert,k2,p1 <dir>    # monitor run (--assertions-as-err)
benchmarks/security-pilot/p3/AT-05/run-java.sh export port,plain,k2,p1  <dir>    # export (plain or verdict)
conf-join --decide spec.jsonl port.jsonl                                         # TraceForge 9296694
```

## Results

**Not independently replayed**, except where stated. K = 2, timeout 3600 s; port and portfix hit the timeout, the
spec exhausted. Monitor runs (`count ...,assert`), model executions violating the monitor:

| P | spec | port | portfix |
|---|---|---|---|
| 0 | 0 of 540 | 14,892 of 906,439 | 0 of 895,182 |
| 1 | 0 of 1,410 | 15,145 of 799,577 | 0 of 796,511 |

Joins at P = 1 (`conf-join --decide`; the spec exports are complete, the port exports aborted at the timeout): port
verdict export = violation (partial), 2 uncovered lines (late PROGRESS; late PROGRESS+RESULT), both decided
violations, 217,103 of 711,111 model executions uncovered; port plain = conforms (partial); portfix plain and verdict
= conform (partial), near-vacuously (each export has one word, with no Line). K = 3, P = 1, plain export: the spec has
80 words (exhausted); the port's export aborted at the timeout after 901,370 executions with 3 words, and its join
conforms (partial).

Native (native/, offline, JDK 21; `StdioCloseInFlightTests`, `@RepeatedTest(5)`): it fails 5 of 5 trials per run on
the pin and 0 of 5 per run on the unbounded fix (three runs each). The unbounded fix breaks the SDK's own
`StdioMcpTransportTests.closeCompletesWhenTheClientStopsReadingStdout` (690-703, "close must not wait for that
write"): the barrier waits forever behind a write to a client that stopped reading, and our model has no such client.
It is therefore rejected. SDK suite (`-pl mcp-test -am`, 1,668 tests per tree): pin 5 failures (StdioCloseInFlightTests)
+ 12 errors; unbounded fix 1 failure (closeCompletesWhenTheClientStopsReadingStdout) + the same 12 errors, identical by
name on both trees (environment: no Docker; the resiliency classes fail to initialise).

Bounded fix (the proposed one): `native/fix-close-waits-for-writer-bounded.patch` (sha256 21167954...; applies with
`patch -p1` to java-sdk 779893c0). `CLOSE_WRITER_DRAIN_TIMEOUT` = 500 ms: the close waits for a barrier task on the
writer, bounded by `.timeout(CLOSE_WRITER_DRAIN_TIMEOUT, Mono.empty())`, then disposes the writer and completes; a
writer task drops its line once `closing` is set. The SDK suite has 0 failures (closeCompletesWhenTheClientStopsReadingStdout
passes, alone and in the suite; independently replayed alone) and the same 12 environment errors as the pin. The native
test now has a reading client (release at the close's completion or after 100 ms): it fails 5 of 5 trials per run on
the pin and 0 of 5 per run on the bounded fix, over three runs each; the test is timing-dependent. Its port form is
`portfixb`: an untimed timer that may fire at any time, so its late writes are the bound's trade-off (a write slower
than 500 ms). **The `portfixb` model cells are running (K = 2, 1 h); their counts are partial and unreplayed and follow
in a later commit.** The unbounded `portfix` is kept as the rejected variant.

Limits: no non-vacuity probe; the port and portfix runs explore only part of the model in 1 h; Reactor at the pinned
version is unverified.
