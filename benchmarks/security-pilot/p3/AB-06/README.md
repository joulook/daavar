# P3 row AB-06: two answers to one pending input (A2ABreak #6, concurrent access TOCTOU)

Catalogue row AB-06 (A2ABreak p.10, "Concurrent Access TOCTOU"). Clause: A2A v1.0.0 §3.4.3 (docs/specification.md
l.634-635): "The client continues the interaction by sending a new message with the same `taskId` and `contextId`".
Property P4 (ours; the prototype adversary's P4 with the catalogue's "against the current revision"): each pending
input (question) is consumed at most once, and only while it is the stored current question. Strengthening `term`
(ours): a stored terminal state is never followed by INPUT_REQUIRED. No literal MUST of A2A v1.0.0 states either (spec gap; robustness report).

Copied (cited in each file header): structure of `rust/src/{main,env,msgs}.rs`, `java/.../Ab06.java` and `scripts/*.sh`
from pilot row 3 (`benchmarks/security-pilot/row3`, Daavar main 9af88e0); adversary shape from the prototype
adversary's configuration D (a second principal with the answer delegation).

## Programs

| file | what |
|---|---|
| `rust/src/spec.rs` | specification program (quoted sentences, readings, restrictions R1-R3 in its header); forms `specfix`, `specfix-rcv` (the single-answer rule, below) |
| `rust/src/port.rs` | a2a-rs port, `7b6de5d` (`a2a-server/src/handler.rs`), forms `sdk` (pin), `fixed`, `nocheck` (probe) |
| `java/bench/secp3/ab06/Ab06.java` | a2a-java port, `369ee867` (DefaultRequestHandler, TaskManager, MainEventBusProcessor), forms `sdk` (pin), `fixed`; Java twin of env/msgs |
| `rust/src/env.rs` | owner, adversary (second authorised principal, K = 2, stop/answer), monitor (P4, `term`) |
| `rust/src/msgs.rs` | vocabulary (Java mirrors it) |
| `scripts/run-tf.sh`, `run-jmc.sh`, `join-jmc.sh`, `run-specfix.sh` | the runs; `results/` their tables and source md5s |

Server steps per admitted answer: receipt (admission read and terminal check) -> `Step` -> `Tap` -> `Start` (executor
starts; `NApply`) -> `Turn` (final status stored; `NState`; answers). a2a-rs: `Step`, `Tap` are scheduling points
(h:1116, h:134); `Start` = `execution_manager.start` with its in-progress guard (h:133-140). a2a-java: `Step` = the
unconditional save of the admission snapshot (TaskManager:233), `Tap` = createOrTap (DRH:836), `Start` = agent
submission with no running-agent check (DRH:858, 1512, 1526); the event of a turn reaches every open tap, a started
request returns at the first event of its tap. `fixed` models our patches (`native/`): a2a-rs a per-task admission
lock from before the read to after the registration, under which a registered execution refuses the message, then the
task is read and registered (port.rs `Fixed`: the read is at `Start`, so q is the fresh read there and part of the P4
zero holds by construction); a2a-java an atomic reservation (`ConcurrentMap.compute`) of the answered
INPUT_REQUIRED request, identified by its status timestamp, restricted to answers to INPUT_REQUIRED tasks, refused
before the snapshot save when not newer than the last answered one.

ARGS `<spec|specfix|specfix-rcv|sdk|fixed|nocheck>,<seq|conc>[,mon|term]` (Java `bench.secp3.ab06.Ab06:<sdk|fixed>,...`). `seq`: the owner
answers after the adversary is done. Visible role `server`; fifo / P2P; the server is the only notifier.

## Commands (TraceForge 9296694, fifo; JMC 20a59d2f, must, P2P)

```
cd rust && cargo build --release --offline -j 2 && bash ../scripts/run-tf.sh <out>
cd java && javac -proc:none -d out -cp $(cat ../../../../../jmc/cp.txt) bench/secp3/ab06/Ab06.java && bash ../scripts/run-jmc.sh <out>
cd rust && bash ../scripts/join-jmc.sh <tf out> <dir with java-*.jsonl>
```

## Results

Monitor runs: violating / total model executions (TraceForge: execs + blocked, violating = blocked; JMC: iterations).
Both ports were reviewed for faithfulness to the SDK source and corrected after review. Independently replayed with
the same counts: every monitor-run cell of the table below, the joins of both `fixed` forms and of a2a-java `sdk`
(conc, 60 uncovered), the native tests of both SDKs (fail 3 of 3 on the pin, pass 3 of 3 with the patch) and the
a2a-java server-common suite with the patch (661 tests, no failure). Not independently replayed against the current
specification: the a2a-rs `sdk` and `nocheck` joins, the a2a-java `sdk` seq join and the probes; not replayed: the
a2a-server suite and the a2a-java suite on the pin. `results/*.md5` are the sources as measured; the published sources
differ from them in comments only.

| program | P4 seq | P4 conc | term conc | join vs spec (seq / conc) |
|---|---|---|---|---|
| spec | 0 / 585 | 54249 / 65206 | 12310 / 65206 | - |
| a2a-rs `sdk` (pin) | 0 / 51 | **691 / 876** | 0 / 876 | conforms / conforms |
| a2a-rs `fixed` (our patch) | 0 / 60 | 0 / 763 | 0 / 763 | conforms / conforms |
| a2a-rs `nocheck` (probe) | **56 / 98** | 1544 / 1638 | 0 / 1638 | violation 56 / 924 |
| a2a-java `sdk` (pin) | 0 / 51 | **1202 / 1326** | **272 / 1326** | conforms / violation, 60 uncovered |
| a2a-java `fixed` (our patch) | 0 / 51 | 0 / 454 | 0 / 454 | conforms / conforms |

The 60 a2a-java words are exactly the stale snapshot save: with the save removed (`results/probe-stale-save.txt`, a
review's probe redone on the current spec) a2a-java `sdk` conc conforms, 0 uncovered of 1,248. They are uncovered under our
reading R3, not a broken MUST. Probes: spec checked against a2a-rs `fixed` (reverse) violation, 525 (seq) / 34845 (conc)
uncovered; `sdk` against `fixed` as reference: a2a-rs 9 / 406, a2a-java 0 / 898 uncovered.

Verdicts.
1. Spec gap: the spec program violates P4 under concurrency; the text has no single-consumption rule. The spec judges
   l.177 at receipt (a message to a terminal task is never processed; the error may come at receipt, Step or Start).
   P4's "while it is the current request" conjunct is the catalogue's strengthening (env.rs).
2. Both SDK forms at their pins violate P4 under concurrency, 0 sequentially: a2a-rs because the admission read
   (h:1000-1011) and the guarded start (h:1117) are separate; a2a-java because it has neither a running-agent check nor a
   reservation.
3. Our patches (fixed forms) satisfy P4 and `term` in every modelled execution and conform to the spec; limits in the
   port headers (refinement refusals, timestamp assumption, no rollback); the zeros say nothing about availability.
4. Native (`native/`, runs in `native/*-runs.txt`; wall-clock timestamps in the recorded outputs are redacted):
   a2a-rs test fails 3 of 3 at 7b6de5d (both answers executed, B on a stale INPUT_REQUIRED snapshot while the store is COMPLETED; history loses A), passes 3 of 3 with
   `native/a2a-rs-fix.diff` (per-task admission lock; A refused); a2a-server suite: the pin fails only the new test, the
   fix none. a2a-java (Maven offline, server-common from 369ee867, other modules from the cached
   1.5.2.Final-SNAPSHOT jars because spec-grpc does not build offline; build-only pom change
   `native/a2a-java-pom-build-only.diff`; three jars downloaded, `native/maven-downloads.txt`):
   fails 3 of 3 at the pin, passes 3 of 3 with `native/a2a-java-fix.diff` (reservation of the answered INPUT_REQUIRED
   status; B refused "already been answered"); server-common suite 661: the pin fails only the new test, the fix none.

Separate observation (not part of this row's verdict): a2a-java can turn a stored COMPLETED back into INPUT_REQUIRED
(DRH:1754 check before the unguarded save DRH:1670 → TM:233 → IMTS:122), by code reading and the model (272 of 1,326);
no native test.

## The single-answer rule (amended specification programs)

`rust/src/spec.rs` has two more forms: the specification with the rule proposed for §3.4.3 "Input Required State" in
a2aproject/A2A#2568 added. Rules S1-S4 are in its header.

- `specfix`: each transition to INPUT_REQUIRED is one input request, pending until the server accepts a message as its
  answer (S1); the server reads the task at most once for each message, always before it processes the message, and
  in the same step accepts the message for the pending request and records the request as answered (S2); a message whose read finds the request answered, or the
  task terminal, is refused and never processed (S3); a refused accepted message leaves the request answered or makes
  it pending again, and is itself never processed (S4). The read is at any step of the message (receipt, `Step`, `Tap` or `Start`).
- `specfix-rcv`: the same, with the read at the receipt of the message in every execution.

```
cd rust && bash ../scripts/run-specfix.sh <out> <dir with java-*.jsonl>
```

Monitor runs (violating / total model executions) and joins of every port form against each amended program
(`results/specfix.tsv`; uncovered words):

| | `specfix` seq | `specfix` conc | `specfix-rcv` seq | `specfix-rcv` conc |
|---|---|---|---|---|
| P4 | 0 / 30560 | 0 / 965578 | 0 / 835 | 0 / 7380 |
| `term` | 0 / 30560 | 0 / 965578 | 0 / 835 | 0 / 7380 |
| a2a-rs `sdk` (pin) | conforms | violation, 342 | conforms | violation, 691 |
| a2a-rs `fixed` (our patch) | conforms | conforms | conforms | violation, 400 |
| a2a-rs `nocheck` (probe) | violation, 56 | violation, 1240 | violation, 56 | violation, 1544 |
| a2a-java `sdk` (pin) | conforms | violation, 531 | conforms | violation, 898 |
| a2a-java `fixed` (our patch) | conforms | conforms | conforms | conforms |

The current specification program in the same run: P4 0 / 585 (seq), 54249 / 65206 (conc); `term` 12310 / 65206 (conc).
Between the three specification programs: every word of `specfix` is a word of `spec` and every word of `specfix-rcv`
is a word of `specfix` (joins conform, seq and conc); `spec` has 15125 words (conc) that `specfix` does not have, and
`specfix` has 15075 words (conc) that `specfix-rcv` does not have (0 in both directions for seq). So each amended
program only removes behaviour.

Readings.
1. With the rule, the specification program has no execution in which an answer is processed for an input request
   that is not pending or was already answered, where the current one has 54249 of 65206.
2. Both patched SDK models conform to `specfix`; both SDK models at their pins do not, under concurrency.
3. `specfix-rcv` separates the two patches. The a2a-java patch reserves the request right after the read at receipt
   and conforms. The a2a-rs patch reads the task under its admission lock, in the step that registers the execution;
   a witness of its 400 words: the adversary's second answer is received while the owner's answer is in its turn, the
   turn ends in a new input request, and the adversary's answer is then processed as the answer to the new request.
   With the read at receipt that answer is refused. All 400 words have this shape (a message is processed after the
   turn of another message ended that its receipt precedes), and they are exactly the words of the patched port with
   it, 400 of 763 (`scripts/waiting-answer.py`, `results/waiting-answer.txt`).

Limits. The specification program has no WORKING state (one final event per turn), so a message read while another
accepted answer is in progress finds the request answered. An input request is identified by the model's question
number; the rule adds no wire field. The error of a message refused for an answered request comes at `Step` or
`Start`, where the current program refuses a continuation, not at receipt. S4 is a choice (`nondet`) in every refusal of an accepted message. The a2a-java
joins use the exports of the recorded run (`results/jmc-src.md5`). `results/specfix-src.md5` are the sources as
measured. Not independently replayed.

Bounded models (one task, two clients, at most three answers, one-final-event executors), not runs of the SDKs.

Upstream re-check (`git fetch`): a2a-rs upstream/main 4842220: handler.rs and task_store unchanged since 7b6de5d. a2a-java upstream/main bc7f9d74: the admission path (authorizeTaskAccess, updateWithMessage, registerAndExecuteAgentAsync) unchanged in substance; #1326 adds a ROLE_USER check at the top of initMessageSend and #1314 changes the blocking drain wait; line numbers shift (DRH:1661, 1683, 1536).
