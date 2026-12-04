# security-pilot / P3 / AT-01: every frame written to stdout is one whole message

**Catalogue AT-01** (AgentThread p.7, "RPC-L1 message / wire format"); concurrent variant: a close interleaved with a
multi-chunk write tears a frame. Clause: MCP 2026-07-28 (modelcontextprotocol `d4b31723`) basic/transports/stdio.mdx:18-19
"The server MUST NOT write anything to its stdout that is not a valid MCP message". The byte-level frame cell for
rust-sdk is in `benchmarks/mcp-cancel` ("Byte-level frame cell"; rust-sdk #1557/#1558). Here: java-sdk's stdio writer
and the A2A SSE writers.

## Mechanism per SDK (code reading at the pins)

| SDK, pin | write path | window? |
|---|---|---|
| java-sdk `779893c0`, modern stdio server (`modern/server/transport/StdioMcpTransport.java`, SMT) | one `out.write(line); out.flush()` per line on a daemon single-thread writer (SMT 72-76, 294-322); `closeGracefully` disposes the writer and completes without waiting for a running write (SMT 138-155); the documented host serves with `transport.start().block()` and the threads are daemons (docs/server-modern.md:246-252, SMT 68-72, 113-130) | **yes**: the completion lets `main` return and the JVM exits while the writer is blocked inside a line larger than the pipe's free space; the client reads a prefix, then EOF |
| java-sdk `779893c0`, legacy stdio server (`server/transport/StdioServerTransportProvider.java`) | outbound on one non-daemon thread (`Executors.newSingleThreadExecutor`, :170); `write(json); write("\n"); flush()` under `synchronized(outputStream)` (:295-299); the scheduler is disposed only after that flux completes or errors, on the same thread (:316-326) | no mechanism: no thread stops or abandons a running write, and the non-daemon thread keeps the JVM alive until it ends |
| java-sdk `779893c0`, modern stdio client (`modern/client/transport/StdioMcpClientTransport.java`) | single write per line on a daemon writer (:376-393); `close()` disposes the writer, then closes the server's stdin (:164-181) | no mechanism on a process pipe: the stream is `Process.getOutputStream()` (:500), a BufferedOutputStream whose `close()` flushes under the same monitor as a running `write`, so the close waits for it; a caller-supplied interruptible stream (builder :145-148) is outside this cell |
| java-sdk `779893c0`, legacy stdio client (`client/transport/StdioClientTransport.java`) | outbound thread writes `json`, `"\n"`, flush (:358-369); `closeGracefully` completes the sink, destroys the process, disposes (:400-443) | no mechanism for the peer: a cut is possible only toward a server process being terminated |
| a2a-java `369ee867`, SSE (`reference/common/.../SseResponseWriter.java`) | `onNext` (:96-122) submits each event as one complete Vert.x buffer (`response.write`, :116), called serially by the `Flow.Subscriber`; framing `data: <json>\nid: <n>\n\n` (`server-common/.../SseFormatter.java:66,87`); JSON compact (`spec-grpc/.../JSONRPCUtils.java:201-203`, `transport/rest/.../RestHandler.java:870-871`) | no analogous partial-write abandonment mechanism identified in these SDK paths (no write is dropped mid-buffer and resumed by a later one); HTTP delivery and client-side parsing on connection loss were not checked |
| a2a-rs `7b6de5d`, SSE (`a2a-server/src/sse.rs`) | axum 0.8.9 `Sse` yields each `Event` as one complete body frame (axum `response/sse.rs:122-129`, `:413`); events built at `sse.rs:29-86` | same as a2a-java: no analogous mechanism identified in these SDK paths; hyper's delivery not checked |

## The java-sdk frame cell (JMC, mp, p2p)

Copied from P3 AT-05 (`../AT-05/`) and refined to bytes; each file's header says what was copied and what changed.
The port was reviewed for faithfulness to the SDK source, with two qualifications: only lines larger than PIPE_BUF can
tear, and the Reactor behaviour was checked on reactor-core 3.7.19, not the pinned version.

| dir | file | what |
|---|---|---|
| `program/` | `At01.java`, `Msgs.java`, `Env.java` | wiring, ARGS, vocabulary; the tool (unchanged from AT-05) and the stdout endpoint `out`, now a pipe of chunks with `Exit` |
| `spec/` | `SpecServer.java` | a line is written whole (`PutLine`: both chunks in one step); stdio.mdx:13, :18-19 |
| `port-java/` | `PortJava.java` | AT-05's port with the write as `PutHead` then `PutTail` and the host exiting the JVM after the completion; `portfix` = AT-05's unbounded fix (barrier on the writer before the completion; tasks drop their line once closing; rejected: it breaks the SDK's `closeCompletesWhenTheClientStopsReadingStdout`); `portfixb` = the bounded fix (the same barrier, abandoned after `CLOSE_WRITER_DRAIN_TIMEOUT` = 500 ms; an untimed `timer` process, copied from AT-05's `portfixb`) |
| `adversary/` | `Client.java`, `Adv.java` | the MCP client = adversary; capabilities close (the application's `closeGracefully`) and delay (`Release` of the tool), K steps; then EOF; then reads every chunk to `End` |
| `monitor/` | `Notes.java` | notes `NChunk`/`NEnd` from the endpoint; violation = a head while a line is open, a tail without its head, the end inside a line |
| `native/` | `StdioExitTearsLineTests.java`, `run-native.sh`, `fix-close-waits-for-writer-bounded.patch` | the native test (real SDK, subprocess server, 1 MiB response, stdin closed mid-write) and the bounded fix (the same file as AT-05's) |

ARGS `<spec|port|portfix|portfixb>,<plain|assert|verdict>[,k<K>][,p<P>][,nc][,nd]`; `nc`/`nd` remove the close/delay
capabilities.

Assumptions (as the mcp-cancel frame cell): the pipe's capacity is the nondeterministic delay between a line's two
chunks; every write succeeds; only lines larger than PIPE_BUF can tear (smaller pipe writes are atomic). The bounded
fix (`portfixb`) is a mitigation, not a repair: the close waits at most 500 ms for the running write, so the line is
completed only for a client that keeps draining (the documented shutdown), and a client that stalls longer than the
bound still sees a torn line. `portfixb`'s timer is untimed, so its executions include that case. Under the assumption
that the client drains within the bound, the timer never wins against a running write and `portfixb` behaves as
`portfix` (the unbounded fix). This is the trade-off rust-sdk #1558 made upstream, and the one java-sdk's own test
`closeCompletesWhenTheClientStopsReadingStdout` (StdioMcpTransportTests.java:686-688 at the pin) asks for.

## Commands (from the daavar root; JMC at Daavar's pin `20a59d2f`)

```
R=benchmarks/security-pilot/p3/AT-01/run-java.sh          # JMCDIR=<built JMC with cp.txt> OUT=<classes> CORES=<list or empty>
$R build
$R export spec,plain,k2,p0,nc,nd <dir>                     # complete
$R online port,plain,k2,p0,nc,nd <dir> --spec <dir>/spec_plain_k2_p0_nc_nd.jsonl --stop-at-first --witness <wdir>/
$R export port,verdict,k2,p0,nc,nd <dir> --split 10        # exhaustive, parallel workers
$R count  port,assert,k2,p0,nc,nd <dir> --split 10         # monitor run
conf-join --decide spec.jsonl port.jsonl                   # TraceForge 9296694
N=<trees> native/run-native.sh js-pin pin-t1               # java-sdk 779893c0 + the test, offline Maven (M2_REPO)
N=<trees> native/run-native.sh js-fix fix-t1               # + AT-05's unbounded fix patch (rejected form)
N=<trees> native/run-native.sh js-fixb fixb-t1 -Dat01.pauseMs=700    # + the bounded patch (sha256 21167954...); pause = how long the client stops reading
```

## Results

Independently replayed with the same results: the spec export, the port's first uncovered word, the native pin and
bounded runs at 500, 700 and 1000 ms, `closeCompletesWhenTheClientStopsReadingStdout` on the bounded patch, and the
seed-1 random samples of port and portfixb with their joins (the replayed word files are byte-identical). **Not
independently replayed:** the unbounded fix's native runs, the 100 and 300 ms runs, the 1,252,476-execution portfix
online check (an independent, shorter run is stated) and the portfixb DFS online check.

| run | result |
|---|---|
| spec exports (complete) | k2,p0,nc,nd: 140 of 140 complete, 2 words; k2,p0: 1,720; k2,p1: 8,968; 0 blocked; monitor 0 failures (k2,p0: 1,720 model executions) |
| port, online vs spec, stop-at-first | k2,p0,nc,nd: uncovered at execution 51, `Head(RESULT)` then `End`; k2,p1: at 51, `Head(PROGRESS) Tail(PROGRESS) Head(RESULT) End` |
| port, monitor (k2,p0) | the assertion "stdout ended inside a line of RESULT" fires; run stopped, no total |
| portfix (unbounded), online vs spec (k2,p0,nc,nd) | 0 uncovered in 1,252,476 model executions in 3,600 s, **not exhausted**; independent run: 0 uncovered in 432,831 in 1,200 s, not exhausted |
| port/portfix exhaustive exports, `--split 10` | timeout at 1 h, enumeration aborted (AT-05's port cells also never exhausted); hence no conf-join of complete port exports |
| random sampling, `--strategy mp-random --seed 1`, 100,000 executions each, joined with conf-join 9296694 `--decide` against the complete spec export | torn line (`Head(RESULT)`, then `End`): port 11,160 (join: violation, sampled); portfix 0 (no verdict, sampled); portfixb 2 (join: violation, sampled: the residual) |
| portfixb, DFS online check, 1 h | 0 uncovered in 935,526 explored in 3,600 s, not exhausted. The search order did not reach the timer-first case within the hour; random sampling did. A partial DFS that finds nothing is no evidence for the fix |

Sampled counts depend on the seed and the scheduler; they are counts of a sample drawn with repetition, not
frequencies.

Native (`StdioExitTearsLineTests`, 3 runs × 5 trials per cell; torn of 15; `at01.pauseMs` = how long the client stops
reading after closing stdin; default 500 ms):

| pause | pin | unbounded fix | bounded fix |
|---|---|---|---|
| 100 ms | 0 | | 0 |
| 300 ms | 0 | | 0 |
| 500 ms | 15 | 0 | 0 |
| 700 ms | 15 | | 0 |
| 1000 ms | 15 | | 15 |

A torn line ends at byte 73,728 (the 64 KiB pipe plus the client's 8 KiB first read; server exit 0); a whole line is
1,048,768 bytes. At 100 and 300 ms the server has not exited yet in either tree (an inference: the pin's EOF-to-exit
time lies between 300 and 500 ms), so those pauses cannot tell the trees apart. At 500 ms the pause equals the bound,
so the bounded tree passes only by the server's EOF latency; 700 ms separates the trees. 1000 ms is the residual: a
client that stalls past the bound still gets a torn line. With the bounded patch,
`closeCompletesWhenTheClientStopsReadingStdout` passes (it passes at the pin too).

## Verdict

java-sdk: a conformance violation candidate. The server wrote a whole line and the exit cut it; we read this as
breaking stdio.mdx:18-19. It is reached on the documented host (`transport.start().block()`, docs/server-modern.md:248-252)
and the specified client shutdown (stdio.mdx:89-92, :102). The bounded fix of AT-05 is a best-effort mitigation within
500 ms. A2A SSE (a2a-java, a2a-rs): no partial-write abandonment mechanism identified; no cell was built.
