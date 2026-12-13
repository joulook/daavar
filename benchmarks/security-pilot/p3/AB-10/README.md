# AB-10: circular delegation deadlock (A2ABreak #10)

Attribution: A2ABreak, finding #10 "Circular Delegation Deadlock" (p.10). Clause: A2A v1.0.0 §7.6.2
(docs/specification.md l.1921): "If the client is itself an A2A agent actively processing a Task, the client may further
delegate ... This enables forming a chain of Tasks in `TASK_STATE_AUTH_REQUIRED`." The caller's wait is a MUST (l.448):
"Blocking (`return_immediately: false` or unset): The operation MUST wait until the task reaches a terminal state ... or an
interrupted state". The only timeout guidance is for webhooks: "Agents SHOULD include a reasonable timeout for webhook
requests" (l.888). No sentence of A2A v1.0.0 bounds executors, delegation depth or cycles, or requires progress.
Property (ours, a mapped availability property): no reachable state in which every executor slot waits on another, read as
"no blocked execution" (every process of the model is a protocol role; each terminates when there is no cyclic wait). A
violation is a security issue (availability, denial of service by crossing delegations) that no MUST forbids; no MUST is broken.

Copied (cited in the file headers): binary shape and scripts from `benchmarks/security-pilot/p3/AB-06` (Daavar main
e1c755e); the `Init` wiring from `benchmarks/security-pilot/p3/AT-09/port-rust/src/msgs.rs`.

## Step 0 (mechanism at the pins)

- a2a-java 369ee867 (upstream/main bc7f9d74 unchanged on these lines; DRH shifts to 1479/1522): the agent runs on
  `CompletableFuture.runAsync(.., executor)` (DefaultRequestHandler.java:1512, `execute` :1469). With server-common's default
  AsyncExecutorProducer (core 5, max 50, queue 100: AsyncExecutorProducer.java:89-96, META-INF/a2a-defaults.properties:19,
  22, 29) a turn waits in the queue while the 5 core threads are busy; the pool grows only when the queue is full. The Quarkus
  reference servers replace this producer (reference/common AsyncManagedExecutorProducer.java:29-54, `@Alternative
  @Priority(20)`) with the Quarkus managed executor; there the same condition would be stated in that pool's size, which we
  did not check, and we did not run that configuration. A delegating agent using the SDK client's non-streaming send
  (Client.java:315-316 → JSONRPCTransport.java:106-112 → JdkA2AHttpClient.java:582-585, synchronous, no timeout on request
  :257-267 or client :136-140) holds its pool thread for the whole call. The callee's blocking handler waits without a limit
  while its agent is queued (DRH:874; ResultAggregator.java:210-223; EventConsumer.java:131-193); once the callee's agent
  emits a first event, the handler returns and waits at most 30 s (ResultAggregator.java:150-171, DRH:927).
- a2a-rs 7b6de5d (upstream/main b874531 the same): no slot limit. Each execution is `tokio::spawn`ed (handler.rs:1145-1147);
  `ExecutionManager` (h:119-150) only refuses a second execution of the same task id; no semaphore or concurrency limit in
  a2a-server. The client's `send_message` is async (a2a-client/src/client.rs:114): an awaiting agent holds no thread.

## Programs

| file | what |
|---|---|
| `rust/src/model.rs` | TraceForge: `spec` (ours: a permitted realization with no executor bound and the l.448 wait, not a normative unlimited-capacity requirement), `rs` (a2a-rs: one executor per request), `sdk` (twin of the a2a-java port), `visited`, `depth`, `visited-exec` (ours) |
| `java/bench/secp3/ab10/Ab10.java` | JMC: a2a-java port, forms `sdk` and (ours) `visited`, `depth`, `visited-exec` |
| `scripts/run-tf.sh`, `run-jmc.sh`, `join-jmc.sh` | the runs; `results/` their tables, witnesses and source md5s |
| `native/` | the a2a-java native test and its runs |

Processes: per agent an admission process (handler + pool queue) and s executors; one visible client per chain. Chain i
starts at A (i odd) or B (i even); L = agents per chain (L2: X→Y, two crossing depth-1 chains when c = 2; L3: X→Y→X, one
chain closing a cycle). Mitigation, our renderings of the one attributed to A2ABreak #10 (depth counter, chain id or
visited set): `visited` and `depth` (hop > 1 refused, i.e. one nested call allowed) refuse at admission, before a slot (best
case); `visited-exec` refuses inside the agent, on a slot. No chain-id algorithm is implemented. Answer rule: a callee
answers at the end of its agent's turn. Domain 1 ≤ s ≤ 4, 1 ≤ c ≤ 8, L ≤ 3 (≤ 16 requests per agent, so the queue never
reaches 100). ARGS `<form>,s<k>,c<n>,L<l>,<seq|conc>`.

## Commands (TraceForge 9296694 fifo; JMC a5417bac must P2P)

```
cd rust && cargo build --release --offline -j 16 && bash ../scripts/run-tf.sh <tf out>
cd java && javac -proc:none -d out -cp $(cat ../../../../../jmc/cp.txt) bench/secp3/ab10/Ab10.java && bash ../scripts/run-jmc.sh <jmc out>
cd rust && bash ../scripts/join-jmc.sh <tf out> <jmc out>
```
Witnesses: `tf_secp3_ab10 export impl --only-blocked --graphs <g> ...` and JMC `export ... --graphs <g> --graphs-blocked-only`.

## Results

Each cell: N of M model executions blocked (TraceForge: execs + blocked; JMC: iterations, graphs_blocked; every JMC run
`stop_reason: exhausted`). "(both)": TraceForge and JMC gave the same pair (every a2a-java-form cell does). `results/*-src.md5`
are the sources as measured; the published sources differ from them in comments only. Tables: `results/tf.tsv`,
`results/jmc.tsv`, `results/join-java.tsv`.

| cell | sched | spec | rs (a2a-rs) | sdk (a2a-java) | visited | depth | visited-exec |
|---|---|---|---|---|---|---|---|
| s1,c2,L2 | seq | 0 of 9 | 0 of 9 | 0 of 4 (both) | 0 of 4 (both) | 0 of 4 (both) | 0 of 4 (both) |
| s1,c2,L2 | conc | 0 of 26 | 0 of 26 | **1** of 9 (both) | **1** of 9 (both) | **1** of 9 (both) | **1** of 9 (both) |
| s2,c2,L2 | seq | 0 of 9 | 0 of 9 | 0 of 9 (both) | 0 of 9 (both) | 0 of 9 (both) | 0 of 9 (both) |
| s2,c2,L2 | conc | 0 of 26 | 0 of 26 | 0 of 26 (both) | 0 of 26 (both) | 0 of 26 (both) | 0 of 26 (both) |
| s1,c3,L2 | seq | 0 of 225 | 0 of 225 | 0 of 16 (both) | 0 of 16 (both) | 0 of 16 (both) | 0 of 16 (both) |
| s1,c3,L2 | conc | 0 of 4050 | 0 of 4050 | **20** of 140 (both) | **20** of 140 (both) | **20** of 140 (both) | **20** of 140 (both) |
| s2,c3,L2 | seq | 0 of 225 | 0 of 225 | 0 of 169 (both) | 0 of 169 (both) | 0 of 169 (both) | 0 of 169 (both) |
| s2,c3,L2 | conc | 0 of 4050 | 0 of 4050 | 0 of 2574 (both) | 0 of 2574 (both) | 0 of 2574 (both) | 0 of 2574 (both) |
| s1,c1,L3 | seq | 0 of 2 | 0 of 2 | **1** of 1 (both) | 0 of 1 (both) | 0 of 1 (both) | **1** of 1 (both) |
| s1,c1,L3 | conc | 0 of 2 | 0 of 2 | **1** of 1 (both) | 0 of 1 (both) | 0 of 1 (both) | **1** of 1 (both) |
| s1,c2,L3 | seq | 0 of 120 | 0 of 120 | **1** of 1 (both) | 0 of 4 (both) | 0 of 4 (both) | **1** of 1 (both) |
| s1,c2,L3 | conc | 0 of 612 | 0 of 612 | **3** of 3 (both) | **1** of 9 (both) | **1** of 9 (both) | **3** of 3 (both) |
| s2,c2,L3 | seq | 0 of 120 | 0 of 120 | 0 of 60 (both) | 0 of 12 (both) | 0 of 12 (both) | 0 of 60 (both) |
| s2,c2,L3 | conc | 0 of 612 | 0 of 612 | **3** of 203 (both) | 0 of 66 (both) | 0 of 66 (both) | **3** of 203 (both) |

Extra cell (count only; the spec is not run at this size): s2,c4,L2 `sdk` seq 0 of 3,481 model executions (both);
conc: TraceForge 16 of 416,632 model executions for `sdk` and for `visited`; JMC not run to completion for conc (its 600 s
limit stopped the run part-way), so no JMC count is given.

Joins against the spec (TraceForge and JMC exports give the same uncovered words): `rs` has 0 uncovered words in all 14
cells; the a2a-java forms have uncovered words exactly in the cells with blocked executions (the blocked words), and the
mitigation forms also where they refuse (an answer `Resp{ok: false}` the spec program never gives).

Witness (`results/witness-{tf,jmc}-sdk-s1c2L2conc.graphs`, `--only-blocked` / `--graphs-blocked-only`): A.w1 runs chain 1 and
waits for B; B.w1 runs chain 2 and waits for A; each admission process holds the other's nested request in its queue.

Verdicts.
1. a2a-java with server-common's default AsyncExecutorProducer (core 5, max 50, queue 100): mapped availability property
   violated on L2, no MUST broken. Two crossing depth-1 chains block with one slot per agent (1 of 9 model executions), three
   with one slot (20 of 140); with two slots, 0 for two and three chains and 16 of 416,632 for four. Condition per side: at
   least s concurrent chains starting at each agent. Not run at core 5 in the model; the native test covers k = 5. Serial
   schedules on L2: 0.
2. L3 rows hold for the model's answer rule (a callee answers at the end of its turn). a2a-java's blocking handler returns
   on the callee's first event and then waits at most 30 s, so the L3 counts over-state the SDK when the callee emits an
   event before its nested call; the a2a-java claim rests on L2 only (there the awaited agents are queued and emit nothing).
3. Mitigation: `visited`, `depth` and `visited-exec` give the same counts as `sdk` in every L2 cell (no chain revisits an
   agent; the cycle is in the wait-for graph across chains). This holds for the visited check and our depth threshold (one
   nested call), not for arbitrary depth policies or a chain-id algorithm, which we did not implement. On L3 (model answer
   rule) the admission placements remove the single cycle (s1,c1: 1 of 1 → 0 of 1) but not when a crossing cycle remains
   (s1,c2 conc 1 of 9); the in-agent placement removes nothing (the refusal itself needs a slot).
4. a2a-rs: design absence of this capacity mechanism (no slot limit at 7b6de5d or b874531; 0 blocked, 0 uncovered words),
   model only; no native a2a-rs test. `spec`: 0 blocked.
5. Native (a2a-java, `native/CrossingDelegationPoolTest.java`; server-common from 369ee867 built offline, other modules from
   cached 1.5.2.Final-SNAPSHOT jars whose provenance we did not verify, Error Prone/NullAway removed from the build only):
   two `DefaultRequestHandler`s on server-common's default agent pool (AsyncExecutorProducer from a2a-defaults.properties),
   each agent delegating to the other with a blocking `onMessageSend` in process; a barrier forces the k outer turns of both
   agents to run before any nested call. k = 5 (core): 0 of 10 chains finish in 20 s, each pool 5 active and 5 queued;
   k = 4: 8 of 8 finish. The k = 5 test fails in 3 of 3 runs at the pin (`native/a2a-java-pin-runs.txt`). The in-process
   calls establish pool starvation, not an HTTP deployment's indefinite outage: transport thread pools and idle timeouts are
   outside the test. No fix: the wait is in agent code on a bounded pool, and the remedies (non-blocking delegation, a client
   timeout, a pool that does not queue below max) are design choices, not a patch of one path. Reported as a2aproject/a2a-java#1422.

Bounded models, not runs of the SDKs.
