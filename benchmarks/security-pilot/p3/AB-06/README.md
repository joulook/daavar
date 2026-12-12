# P3 row AB-06: two answers to one pending input (A2ABreak #6, concurrent access TOCTOU)

Catalogue row AB-06 (A2ABreak p.10, "Concurrent Access TOCTOU"). Clause: A2A v1.0.0 §3.4.3 (docs/specification.md
l.634-635): "The client continues the interaction by sending a new message with the same `taskId` and `contextId`".
Property P4 (ours, with the catalogue's "against the current revision"): each pending
input (question) is consumed at most once, and only while it is the stored current question. Strengthening `term`
(ours): a stored terminal state is never followed by INPUT_REQUIRED. No literal MUST of A2A v1.0.0 states either (spec gap; robustness report).

Copied (cited in each file header): structure of `rust/src/{main,env,msgs}.rs`, `java/.../Ab06.java` and `scripts/*.sh`
from pilot row 3 (`benchmarks/security-pilot/row3`, Daavar main 9af88e0). Adversary shape: a second principal that
holds the answer delegation for the task. The source comments call this shape "configuration D" of "the prototype
adversary" and cite its "adversary note"; these name design notes of the pilot adversary that are not in this
repository. What this row takes from them is stated in full here and at the monitor in `rust/src/env.rs`: P4, the
adversary shape, and the rule that a note to the monitor is sent in the step that performs the change, before the
answer that exposes it.

## Programs

| file | what |
|---|---|
| `rust/src/spec.rs` | specification program (quoted sentences, readings, restrictions R1-R3 in its header); forms `specfix`, `specfix-rcv` (the single-answer rule, below) |
| `rust/src/port.rs` | a2a-rs port, `7b6de5d` (`a2a-server/src/handler.rs`), forms `sdk` (pin), `fixed`, `nocheck` (probe); `wait`, `bounded` (a2aproject/a2a-rs#620, below) |
| `java/bench/secp3/ab06/Ab06.java` | a2a-java port, `369ee867` (DefaultRequestHandler, TaskManager, MainEventBusProcessor), forms `sdk` (pin), `fixed`; Java twin of env/msgs |
| `rust/src/env.rs` | owner, adversary (second authorised principal, K = 2, stop/answer), monitor (P4, `term`) |
| `rust/src/msgs.rs` | vocabulary (Java mirrors it) |
| `scripts/run-tf.sh`, `run-jmc.sh`, `join-jmc.sh`, `run-specfix.sh`, `run-bound.sh` | the runs; `results/` their tables and source md5s |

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

ARGS `<spec|specfix|specfix-rcv|sdk|fixed|nocheck|wait|bounded>,<seq|conc>[,mon|term]` (Java `bench.secp3.ab06.Ab06:<sdk|fixed>,...`). `seq`: the owner
answers after the adversary is done. Visible role `server`; fifo / P2P; one notifier (the server; in `wait` and
`bounded` its invisible `driver`).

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
   fix none. Repeated on 2026-12-12 with the merged change of a2a-rs#620 applied to 7b6de5d
   (`native/a2a-rs-merged.diff`, the handler change of commit 8b03e0c0; records `native/a2a-rs-merged-run.txt`,
   `native/a2a-rs-merged-runs.txt`): the test fails 3 of 3 at the pin and passes 3 of 3 with the merged change (B
   executed, A refused "task execution is already in progress"); a2a-server suite: the pin fails only the new test,
   the merged change none, with its own 2 unit tests and 10 `continuation_admission` tests passing.
   a2a-java (Maven offline, server-common from 369ee867, other modules from the cached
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

## The bounded reply wait (a2aproject/a2a-rs#620)

The pull request a2aproject/a2a-rs#620 keeps the per-task admission lock of the `fixed` form, but a reply to a turn
that asked for input no longer is refused while that turn's execution is registered: it waits (`gave_way`) for the
turn to end its stream. Two more a2a-rs port forms (`rust/src/port.rs`, section "The reply wait", with the map of every
step to the handler lines and the abstractions):

- `wait`: the pull request at 5b1c23e; the reply waits while the turn is `Asked`, without bound;
- `bounded`: the pull request at 0601fe3, the form that was merged (Upstream, below), the bounded grace; the wait ends at the latest at a deadline counted from the publish of the
  question (`Published{until}`), and a reply still waiting then, or arriving after it, is refused as in progress.

An answer's turn that asks for input is split into the handler's steps, run by an invisible daemon `driver` (registry,
turn state, store; it sends every note): `follow` (`Asked`), the store, the publish at `Turn` (the requester's answer;
in `bounded` `Published` and the grace armed), and the executor's tail, chosen by `nondet`. The executors: a turn
emits COMPLETED, or INPUT_REQUIRED followed by one of three tails: the stream ends (`Over`); WORKING and later
COMPLETED (`Working`, then `Over`); nothing more (the stream stays open). The deadline comes from
an invisible daemon `timer`, before or after the tail. The server keeps the admission lock (it takes a client's
`Answer` only while the lock is free) and its visible word has the vocabulary of the other forms; a waiting reply's
`Step` is relayed by the driver when the wait ends. The clients tag their `Answer` for these two forms only, and the
new message variants (`Call`, `Ret`, `Outcome`, `Tick`) are used by these forms only: the Java twin is unchanged and
has no `wait`/`bounded` form. Every other form runs as before (below).

```
cd rust && bash ../scripts/run-bound.sh <out>          # J=<conf-join> overrides the join binary
```

The forms model selected executions of the handler, not every interleaving of it (port.rs lists the abstractions).
Among them: a waiting reply is resolved at the modelled transition that ends its wait (the handler's watch receiver
can miss an intermediate state, such as WORKING followed by `Over`); a WORKING status ends the wait with a refusal;
the error of a refused reply is sent at its next step, and a waiting reply's relayed `Step` is taken only after the
errors of replies refused before it, an order the handler does not impose; the requester's answer is INPUT_REQUIRED,
where the handler reloads the task for the response (b:1385) and can show a later WORKING or COMPLETED.

Derived before the runs. P4 and `term` hold in both forms: a reply reads the task only when no execution is
registered, under the admission lock, so it reads the current question and registers before anything else changes
the store. `wait` blocks exactly in the executions where a reply's admission finds a turn that asked (`Asked`) whose
executor never ends its stream: the reply waits forever, and so does the other client's `Answer` behind the lock.
`bounded` blocks in none: the deadline is always enabled in `Published`. This rests on two assumptions the model
builds in: the store and the push of the question complete (the handler bounds no wait in `Asked`, b:139; store
b:809, push b:814), and the grace is representable (if `Instant::checked_add` fails the turn stays `Asked` and the
wait has no bound, b:114). Line numbers b: are of `a2a-server/src/handler.rs` at 0601fe3.

Runs (`results/bound.tsv`; violating / total model executions, every count over all three tails of an asking turn,
not only the executions whose stream stays open; blocked: the run with the assertions off; words: distinct words of
the export; joins `--decide`, uncovered words; `spec` is the program of the current specification):

| form | sched | P4 | `term` | blocked (words) | vs `spec` | vs `specfix` | vs `specfix-rcv` |
|---|---|---|---|---|---|---|---|
| `wait` (5b1c23e) | seq | 0 / 13414 | 0 / 13414 | **63** (5 of 101) | violation, 5 | violation, 5 | violation, 5 |
| `wait` (5b1c23e) | conc | 0 / 78516 | 0 / 78516 | **529** (37 of 600) | violation, 37 | violation, 37 | violation, 183 |
| `bounded` | seq | 0 / 56881 | 0 / 56881 | 0 (0 of 110) | conforms | conforms | conforms |
| `bounded` | conc | 0 / 301119 | 0 / 301119 | 0 (0 of 633) | conforms | conforms | violation, 170 |

(P4 and `term` of `wait`: the totals count the blocked executions, none of which fails an assertion.)

Readings.
1. Every blocked word of `wait` is a reply waiting for a turn that asked and whose executor never ends its stream
   (`scripts/blocked-shape.py`: 5 of 5, 37 of 37): the reply is never answered. The uncovered words of `wait` against
   `spec` and `specfix` are exactly these blocked words (a request the specification program always answers, l.448).
   A witness (seq): the adversary's answer 11 asks for input and its executor keeps the stream open; the owner's
   answer 1 then waits and is never answered:
   `?Answer 11, !Step 11, ?Step 11, !Tap 11, ?Tap 11, !Start 11, ?Start 11, !Turn 11, ?Turn 11, !TaskOk(11, INPUT_REQUIRED), ?Answer 1, !Step 1, ?Bye adv` (blocked).
2. `bounded` answers every reply (no blocked execution, under the two assumptions above), keeps P4 and `term`, and
   conforms to the current specification program `spec`; it also conforms to `specfix`, and not to `specfix-rcv`
   under concurrency.
   The refusal at the deadline is a refusal at `Step` (or at `Start` when the read finds COMPLETED), which the
   specification program allows for any continuation (R1; "An admitted answer may be refused at a later step").
3. Against `specfix-rcv` (`scripts/delayed-error.py`, both shapes decided per word): 146 of the 170 words of
   `bounded` have the waiting-answer shape: a reply received while another turn runs waits and is then processed as
   the answer to the input request that turn created. The other 24 have the delayed-error shape, and none has
   neither: a reply X is refused, another reply Y received after X and before X's error is processed;
   `specfix-rcv` reads the task for X at its receipt, accepts X for the pending request, and refuses Y (S3) before
   X's refusal can make the request pending again (S4). `wait` has none of these 24 words (its 183: 146 waiting
   answer, 37 blocked), so they come with the deadline. A witness: `... ?Turn 11, !TaskOk(11, INPUT_REQUIRED),
   ?Answer 1, !Step 1, ?Answer 12, !Step 12, ?Step 1, !Err 1, ?Bye owner, ?Step 12, !Tap 12, ?Tap 12, !Start 12,
   ?Start 12, !Turn 12, ?Turn 12, !TaskOk(12, COMPLETED), ?Bye adv`.
4. Mutants of `bounded` (run from a patched copy, not in the sources; diffs in `results/bound-shapes.txt`): m1, the
   deadline never fires, gives the blocked executions of `wait` (63 seq, 529 conc, same totals); m2, the wait admits
   at the deadline instead of refusing, violates P4: 21000 / 396226 seq, 114904 / 2146104 conc (a reply admitted at
   the deadline registers on a question that is no longer the stored one; while the asking execution is still
   registered, the start guard refuses it, so no reply runs beside it).
5. Unchanged forms in the same run: `sdk,conc,mon` 691 / 876, `fixed,conc,mon` 0 / 763, `fixed,seq,mon` 0 / 60,
   `spec,conc,mon` 54249 / 65206 (as `results/tf.tsv`); exports `sdk` 51 / 876 words, `fixed` 60 / 763 (seq / conc),
   as before the new forms.

Limits: bounded models as above (one task, two clients, at most three answers); the executors are the four above;
a stored WORKING is not modelled; time has no effect but the order of the deadline and the tail. An executor that
panics (`Abandoned`), cancel, streaming requests and other event sequences are not modelled, so the results say
nothing about them. `results/bound-src.md5` are the sources
as measured.

## Upstream

The findings were reported on 2026-12-04, each with reproduction commands from this directory:

| Finding | Issue | Pull request |
|---|---|---|
| Two answers to one pending input are both executed, the second against a stale revision of the input (a2a-rs) | [a2a-rs#619](https://github.com/a2aproject/a2a-rs/issues/619) | [a2a-rs#620](https://github.com/a2aproject/a2a-rs/pull/620), merged 2026-12-11 (commit `8b03e0c0`) |
| Two answers to one pending input are both run (a2a-java) | [a2a-java#1389](https://github.com/a2aproject/a2a-java/issues/1389) | [a2a-java#1390](https://github.com/a2aproject/a2a-java/pull/1390) |
| Section 3.4.3 does not say that an input request is answered by at most one message (specification) | [A2A#2568](https://github.com/a2aproject/A2A/issues/2568) | |

The merged a2a-rs change is the `bounded` form, not the first form of the pull request (`fixed`,
`native/a2a-rs-fix.diff`). It keeps the per-task admission lock; a reply to a turn that asked for input is no longer
refused while that turn's execution is registered, it waits for the turn's stream to end, at the latest until the
deadline. The added and removed lines of the merged commit are those of the pull request at 0601fe3
(`a2a-server/src/handler.rs`, `a2a-server/tests/continuation_admission.rs`); the rest of the handler has changed on
upstream main since 7b6de5d, and the port forms were not read again against the handler at the merged commit. The
native test was repeated with the merged handler change applied to 7b6de5d (Results, item 4); it was not run at the
merged commit itself.
