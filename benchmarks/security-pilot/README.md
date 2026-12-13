# security-pilot: adversary and monitor cells for catalogued security properties

**Family:** case study (security). The pilot checks three security properties of agent-protocol SDKs (A2A, MCP) with
Daavar's two tools. Each property comes from a catalogue of published findings: `AB-nn` is finding #nn of A2ABreak
(Table 2), `AT-nn` a row of AgentThread. For each property a row builds

- a **specification program** from the protocol text (the clause it rests on is quoted in its header),
- one or more **ports** of the SDK code path (every port step cites its SDK lines), a fixed form of each port, and,
- around them, an **adversary** process and a **monitor** process (the "cells" of the row).

The ports are checked two ways: a **monitor run** (`count --assertions-as-err`; the monitor asserts the property on
semantic notes) and a **conformance join** (`conf-join --decide` of the port's export against the specification's).

## Rows

| row | property | SDKs (pins) | tools | verdict |
|---|---|---|---|---|
| [`row1/`](row1/README.md) | AB-04 / AT-05: no push notification to a webhook after its configuration is deleted (A2A 1.0.0 3.1.10) | a2a-java `3f321f1c`, a2a-rs `7b6de5d` | JMC `727e19d1` (must, p2p), TraceForge `9296694` (fifo, conf-join) | both ports violate (Java 1,010 of 13,226 executions, Rust 738 of 4,838, one event, commit reading); the per-task lock fix satisfies it in every cell |
| [`row2/`](row2/README.md) | AT-10, session form: no write on a session after its DELETE is acknowledged (202) | rmcp (modelcontextprotocol/rust-sdk) `2d777864` | TraceForge `9296694` (fifo, causal, conf-join) | the port violates (141 of 1,273 executions in `k2`) and does not conform; the patched port satisfies it and conforms; the native rmcp test fails on the pin and passes with the patch; upstream: modelcontextprotocol/rust-sdk#1575 (issue, closed) and modelcontextprotocol/rust-sdk#1602 (the patch as a pull request, merged 2026-12-13 as `1d97bdc6`) |
| [`row3/`](row3/README.md) | AB-03, P6: every context message applied to a context comes from its owner or a granted principal | a2a-rs `7b6de5d`, a2a-java `369ee867` | TraceForge `9296694`, JMC `727e19d1` (must, P2P) | the specification itself violates P6 (39 of 73); both SDK forms violate it sequentially (13 of 20) while conforming to the specification; check-then-apply violates it under concurrency (13 of 62); check-in-apply satisfies it |

Every row's results were independently replayed with the same counts; the row READMEs say which cells.

## Campaign rows

Further catalogue rows, built the same way, under `p3/`. The counts quoted here were independently replayed unless the
row says otherwise; each row README lists which of its cells were and which were not.

| row | property | SDKs (pins) | tools | verdict |
|---|---|---|---|---|
| [`p3/AT-09/`](p3/AT-09/README.md) | AT-09: at quiescence every committed task event is in each opened stream's first Task or delivered on the stream (the stated purpose of A2A 1.0.0 3.1.6) | a2a-java `3f321f1c` (fix: PR #1371, `32e658d4`), a2a-rs `7b6de5d` | JMC `20a59d2f` (must, p2p), TraceForge `9296694` (fifo, conf-join) | the a2a-java port loses an event (24 of 112 executions, one event), as in a2a-java #1370; the #1371 lock satisfies it (0 of 276); a2a-rs satisfies it (0 of 252) and its order-swapped mutant does not (42 of 252) |
| [`p3/AB-06/`](p3/AB-06/README.md) | AB-06, P4: each pending input is consumed at most once, and only while it is the stored current question (A2A 1.0.0 3.4.3) | a2a-rs `7b6de5d`, a2a-java `369ee867` | TraceForge `9296694` (fifo, conf-join), JMC `20a59d2f` (must, P2P) | the specification itself violates P4 under concurrency (54,249 of 65,206), a specification gap; both SDK forms violate it under concurrency (a2a-rs 691 of 876, a2a-java 1,202 of 1,326) and not sequentially; the patched forms satisfy it; the native tests fail 3 of 3 on the pins and pass 3 of 3 with the patches; upstream: a2aproject/a2a-rs#619 (issue), #620 (pull request, merged 2026-12-11 as `8b03e0c0`, in the `bounded` form), a2aproject/a2a-java#1389 (issue), #1390 (pull request); specification: a2aproject/A2A#2568 (issue) |
| [`p3/AT-02/`](p3/AT-02/README.md) | AT-02: at quiescence, if the task's terminal state is committed, no subscription stream of the task is open (A2A 1.0.0 3.1.6, "The stream MUST terminate when the task reaches a terminal state") | a2a-java `3f321f1c` (fix: PR #1371, `32e658d4`), a2a-rs `7b6de5d` | JMC `20a59d2f` (must, p2p), TraceForge `9296694` (fifo, conf-join) | the a2a-java port leaves a stream open (21 of 74 executions, one event), the window of a2a-java #1370; the #1371 lock satisfies it (0 of 204); a2a-rs satisfies it (0 of 8,103,230 in its largest replayed cell) and its probe, which reads before it registers, does not (120 of 1,197) |
| [`p3/AT-10/`](p3/AT-10/README.md) | AT-10, A2A cancel form: no task event is written to the client (a stream item or a webhook POST) after its CancelTask is acknowledged (our contract; no MUST of A2A 1.0.0 states it) | a2a-rs `7b6de5d`, a2a-java `369ee867` | TraceForge `9296694` (fifo, causal, conf-join; both ports) | both SDKs write to the push channel after the acknowledgement (a2a-rs 300 of 93,366 executions, a2a-java 252,334 of 1,956,628) and protect the stream if CANCELED itself is exempt; the a2a-rs admission gate removes late admissions (0 of 2,991,699) but not a push admitted just before (4,536 of 3,322,449); a2a-java fix (a) removes the late artifact at the hand-off (0 of 298,802); native tests: a2a-rs 20 of 20 trials per run on the pin and 0 with the gate, a2a-java 15 of 15 on the pin and 0 of 15 with (a); upstream: a2aproject/a2a-rs#622 (issue), #623 (pull request), a2aproject/a2a-java#1391 (issue), #1392 (pull request, merged 2026-12-10 as `0c49c3e6`, with an exemption for replicated artifacts) |
| [`p3/AT-05/`](p3/AT-05/README.md) | AT-05, java-sdk form: once `closeGracefully` has completed, no line of an in-flight request is written to stdout (our contract, from the SDK's Javadoc; no MCP MUST states it) | java-sdk `779893c0` | JMC `20a59d2f` (must, p2p), TraceForge `9296694` (conf-join) | **not independently replayed:** the port violates it (14,892 of 906,439 executions, partial); the unbounded fix satisfies it but breaks an SDK test; the bounded fix (500 ms) passes the SDK suite, and the native test fails 5 of 5 trials per run on the pin and 0 of 5 with it; its model cells are still running |
| [`p3/AT-01/`](p3/AT-01/README.md) | AT-01, java-sdk form: every line on stdout is one whole message (MCP 2026-07-28 stdio.mdx:18-19) | java-sdk `779893c0` (fix: AT-05's bounded patch); a2a-java `369ee867`, a2a-rs `7b6de5d` (SSE writers, code reading only) | JMC `20a59d2f` (must, p2p), TraceForge `9296694` (conf-join) | the port tears a line (first uncovered word at execution 51); natively the pin tears 15 of 15 lines, the bounded fix 0 of 15 at a 700 ms client pause and 15 of 15 at 1000 ms (the residual past the bound); the A2A SSE writers have no such mechanism |
| [`p3/AB-10/`](p3/AB-10/README.md) | AB-10: no state in which every executor slot waits on another, read as no blocked execution (our availability property; no MUST of A2A 1.0.0 bounds executors, delegation depth or cycles) | a2a-java `369ee867`, a2a-rs `7b6de5d` | TraceForge `9296694` (fifo, conf-join), JMC `a5417bac` (must, p2p) | the a2a-java model with one slot per agent blocks on two crossing depth-1 delegation chains (1 of 9 executions; three chains 20 of 140; two slots and four chains 16 of 416,632); serial schedules 0; the visited-set and depth mitigations give the same counts; a2a-rs has no slot limit (0 blocked); native a2a-java test on server-common's default pool: with 5 delegations in each direction 0 of 10 finish in 20 s, 3 of 3 runs |
| [`p3/AB-04/`](p3/AB-04/README.md) | AB-04, SSE form: no item of a task is written to a principal's stream after its revocation is committed (our contract; A2A 1.0.0 leaves the timing unspecified) | a2a-java `3f321f1c` (model), a2a-rs `7b6de5d` (source reading) | JMC `a5417bac` (must, p2p), TraceForge `9296694` (conf-join) | design absence: neither SDK revokes or re-checks an open stream; the a2a-java port writes after the revoke in 39 of 249 executions (one event, concurrent), 0 serial; the `close` reference gives 0 in every cell |
| [`p3/AB-05/`](p3/AB-05/README.md) | AB-05: every subscriber's assembled artifact equals the executor's chunks, each exactly once, in order (our end-state property; the append rule of A2A 1.0.0 is a "should") | a2a-java `3f321f1c` (fix: PR #1371), a2a-rs `7b6de5d` | JMC `a5417bac` (must, p2p), TraceForge `9296694` (fifo, conf-join) | the a2a-java port loses a chunk or holds one twice (the window of a2a-java #1370; the duplicate, 45 of 319 at n = 2, is new against AT-09); the #1371 lock gives 0; a2a-rs gives 0 in every live cell |
| [`p3/AB-03/`](p3/AB-03/README.md) | AB-03: every message applied to a task of a context comes from the context's owner (our property; A2A 1.0.0 prescribes no context-to-principal binding) | a2a-java `369ee867` | JMC `a5417bac` (must, p2p), TraceForge `9296694` (conf-join) | design absence, as in `row3`; in addition a2a-java records a new task's owner after it is persisted: under a provider that allows an unrecorded task the window is reachable (6 of 64 executions, concurrent), under a fail-closed provider it is not (0 of 55); recording first gives 0 |
| [`p3/AB-02/`](p3/AB-02/README.md) | AB-02: a signed Agent Card is accepted only under a trust-anchor key (ours), and under no revoked key (A2A 1.0.0 8.4.3, "Expired or revoked keys MUST NOT be used for verification") | none: neither a2a-java nor a2a-rs verifies signed cards at the pins (model only) | TraceForge `9296694` (fifo, conf-join) | design absence; the text's kid+jku branch itself violates the anchor property (4,384 of 18,192 executions), a specification gap; a hypothetical key cache violates the revocation MUST only concurrently (528 of 13,460, 0 serial) |
| [`p3/AB-11/`](p3/AB-11/README.md) | AB-11: an interrupted task does not stay interrupted when the counterparty never answers (our reaction postcondition; no A2A 1.0.0 text requires a timeout) | none: neither SDK expires interrupted tasks (model only) | JMC `a5417bac` (must, p2p), TraceForge `9296694` (conf-join) | design absence; a hypothetical timeout satisfies the postcondition and races with a late answer (12 of 18 executions, concurrent, 0 serial); compare-and-set on INPUT_REQUIRED gives 0 |

The smallest cell of each campaign row:

```
# AT-09, Java side (from the daavar root)
benchmarks/security-pilot/p3/AT-09/run-java.sh build
benchmarks/security-pilot/p3/AT-09/run-java.sh count spec,assert,1,open,2 <dir>
# AT-09, Rust side (from benchmarks/security-pilot/p3/AT-09/port-rust)
../run-rust.sh build
../run-rust.sh count spec spec,assert,1,open,2 <dir>
# AB-06 (from benchmarks/security-pilot/p3/AB-06/rust, after cargo build)
target/release/tf_secp3_ab06 count impl --assertions-as-err -- sdk,seq,mon
# AT-02, Java side (from the daavar root)
benchmarks/security-pilot/p3/AT-02/run-java.sh build
benchmarks/security-pilot/p3/AT-02/run-java.sh count spec,assert,1,final,2 <dir>
# AT-02, Rust side (from benchmarks/security-pilot/p3/AT-02/port-rust)
../run-rust.sh build
../run-rust.sh count spec port,assert,idle,cont0,1 <dir>
# AT-10 (from benchmarks/security-pilot/p3/AT-10, after cargo build in port-rust)
port-rust/target/release/tf_p3_at10 count impl --model causal --assertions-as-err -- spec,mon,k1
# AT-05 (from the daavar root; JMCDIR = a built JMC with cp.txt)
benchmarks/security-pilot/p3/AT-05/run-java.sh build
benchmarks/security-pilot/p3/AT-05/run-java.sh count spec,assert,k2,p0 <dir>
# AT-01 (from the daavar root; JMCDIR = a built JMC with cp.txt)
benchmarks/security-pilot/p3/AT-01/run-java.sh build
benchmarks/security-pilot/p3/AT-01/run-java.sh export spec,plain,k2,p0,nc,nd <dir>
# AB-10, Rust side (from benchmarks/security-pilot/p3/AB-10/rust, after cargo build --release)
bash ../scripts/run-tf.sh <fresh dir>
# AB-04, AB-03, AB-11 (from the row directory; JMCDIR = a built JMC with cp.txt, OUT = a classes directory)
./run-java.sh build
./run-java.sh cells <dir>
# AB-05, Java side (from the daavar root)
benchmarks/security-pilot/p3/AB-05/run-java.sh build
benchmarks/security-pilot/p3/AB-05/run-java.sh count port,assert,2,2,live <dir>
# AB-02 (from benchmarks/security-pilot/p3/AB-02/rust, after cargo build --release)
bash ../scripts/run-tf.sh <fresh dir>
```

## Adversary and monitor

Neither tool has a built-in adversary API (`traceforge::adv`, `org.mpi_sws.jmc.api.mp.adv`), so the rows carry a
user-space cut of it:

- **Adversary process:** a principal, a knowledge set K (seeded with K0, extended by `learn`), a set of actions
  (capabilities such as `revoke`, `delay`, `observe`, `inject`), and a step bound `K_steps`: at most `K_steps` times it
  chooses (nondeterministically) to stop or to perform one enabled action. Actions that call the server always wait
  for their reply.
- **Semantic notes:** the server roles send invisible notes (Revoke, Effect, Fin, access-list changes) from inside the
  step that performs the change or the effect, before the first send that exposes it (the soundness rule).
- **Monitor:** a plain process that receives the notes under causal delivery and asserts the property. Where the
  model has no causal delivery and there is more than one notifier, the notifiers keep user-space vector clocks; a
  single notifier needs none. In the *visible verdict* option the monitor is a visible role that sends `Verdict(ok)`
  to itself at the end, so the property appears in the exported words.

## How to run

Each row's README has its commands. TraceForge rows build with `cargo build --release --offline -j 2` and need
TraceForge's `conf-join` (`cd traceforge && cargo build --release --offline -j 2 -p traceforge --bin conf-join`);
JMC rows need JMC's classpath file `jmc/cp.txt`. The smallest cell of each row:

```
# row 1, Java side (from the daavar root)
benchmarks/security-pilot/row1/run-java.sh build
benchmarks/security-pilot/row1/run-java.sh count spec,assert,1,commit,2 <dir>
# row 1, Rust side (from benchmarks/security-pilot/row1/port-rust)
../run-rust.sh build
../run-rust.sh count spec spec,assert,1,commit,2 <dir>
# row 2 (from benchmarks/security-pilot/row2, after building port-rust and conf-join)
./run.sh k2
# row 3 (from benchmarks/security-pilot/row3/rust, after cargo build)
target/release/tf_sec_row3 count impl --assertions-as-err -- nocheck,obs,seq,mon
```

## Reading the counts

Model counts are execution counts of a bounded model (K_steps, events, channel bounds as stated per row), not shares
of SDK orderings. A row's "violating / total executions" says that the property fails in some interleaving and how
many of the model's executions show it; it is not a frequency of the failure in a running SDK. Where a monitor's
delivery orders are explored, the counts include them. Native frequencies are reported only where a native test was
run (row 2), and they are labelled as such.
