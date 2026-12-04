# security-pilot / P3 / AT-02: no subscription stream open after the task's terminal state

**Catalogue AT-02** (AgentThread p.7, RPC-L2 session lifecycle). Clause: A2A 1.0.0 §3.1.6 (a2aproject/A2A `5f931b8a`
docs/specification.md) "The stream MUST terminate when the task reaches a terminal state". Property (our form,
end-state monitor): at quiescence, if the task's terminal state is committed, no subscription stream of the task is
open. Adversary: on the Rust side the task's owner (capability `cancel` = CancelTask, K0 = {t1}, always waits for the
reply) plus environment concurrency (the executor completing; a continuation message); on the Java side the observer
of AT-09 (it subscribes only and has no cancel).

Pins: a2a-rs `7b6de5d`, a2a-java `3f321f1c` (fix: PR #1371, `32e658d4`); TraceForge `9296694` (fifo; conf-join of the
same pin), JMC `20a59d2f` (Daavar main 5c675c8's pin; must, p2p). The Rust port was reviewed for faithfulness to the
SDK source; the Java side is the reviewed a2a-java port of `p3/AT-09` with a different monitor check.

## Programs

| dir | file | what |
|---|---|---|
| `port-rust/` | crate `tf_p3_at02` (`src/port.rs`, `src/main.rs`, `src/msgs.rs`) | a2a-rs: `store`, `mgr`, `drive`, `canceler`, `subh`, `hsend`; `probe` = the non-vacuity variant (not the SDK). Harness shape from pilot row 1 |
| `spec/` | `spec.rs` | Rust specification program: one `server`, hidden `exec`, `cont`. Our strengthening: a subscribe is one atomic step |
| `monitor/` | `monitor.rs` | end-state notes NTerminal / NOpenAtEnd; the monitor (assert or visible verdict) |
| `adversary/` | `adv.rs` | copied unchanged from pilot row 1 (`../../row1/adversary/`) |
| `program/`, `port-java/`, `spec/bench/`, `adversary/bench/`, `monitor/bench/` | package `bench.secp3.at02` | the a2a-java subscribe port, specification, adversary and monitor, copied from `p3/AT-09`; only the monitor's check (`Notes.java`) and the program name changed |

Rust ARGS `<port|probe>,<plain|assert|verdict>,<exec|idle>,<cont0|cont1>,<k>`: `exec` = t1 Working with a running
execution; `idle` = t1 InputRequired, no execution; `cont1` = an environment client sends one continuation. Java ARGS
as AT-09: `<spec|port|portfix>,<mode>,<events>,final,<k>` (the last event is the final status update; `End` at
quiescence means that the stream was left open).

Probe (not the SDK): the subscribe handler reads the store before registering with the execution manager (a2a-java's
order) and skips the first `attached()` check (h:1449). It must violate the property, and it does.

## Commands

```
# Rust, from port-rust/ (CORES = taskset CPU list, empty = no pinning)
../run-rust.sh build
../run-rust.sh count impl port,assert,exec,cont0,1 <dir>        # THREADS=8 for the large cells
./campaign-rust.sh <dir>                                         # LANES = one CPU list per lane
conf-join --decide spec.jsonl impl.jsonl --residual-out x.res
# Java, from the daavar root (OUT, CP_FILE as run-java.sh)
benchmarks/security-pilot/p3/AT-02/run-java.sh build
benchmarks/security-pilot/p3/AT-02/campaign-java.sh <dir>
```

## Results (N of M model executions; TraceForge M = execs + blocked, blocked = the `assertions:` line)

Independently replayed with the same counts: every Java cell and join; the Rust spec cells, the port's idle K1/K2 and
exec K0/K1 cells, the probe's idle K1/K2 and exec K0 cells, and the idle K2 joins. **Not independently replayed:** the
cells marked † and the idle cont1 cells (‡).

a2a-java (JMC `20a59d2f`, p2p, ending `final`):

| | 1 ev K2 | 2 ev K2 | 3 ev K2 | 1 ev K3 |
|---|---|---|---|---|
| spec | 0 of 9 | 0 of 19 | 0 of 34 | 0 of 14 |
| port | 21 of 74 | 60 of 257 | 123 of 668 | 48 of 140 |
| portfix | 0 of 204 | 0 of 516 | 0 of 1,176 | 0 of 392 |

Joins (1 ev K2): spec vs port verdict `violation`, 3 uncovered = 3 violations, = the 3 `Verdict(false)` lines; portfix
`conforms`.

a2a-rs (TraceForge `9296694`, fifo):

| | idle cont0 K1 / K2 | idle cont1 K1 | exec cont0 K0 / K1 / K2 |
|---|---|---|---|
| spec | 0 of 5 / 0 of 9 | 0 of 236 | - / 0 of 171 / 0 of 435 |
| port | 0 of 1,026 / 0 of 2,124 | running ‡ | 0 of 380 / 0 of 8,103,230 / 0 of 17,512,997 † |
| probe | 120 of 1,197 / 240 of 2,403 | running ‡ | 270 of 785 / 1,301,364 of 26,109,995 † / - |

‡ The port and probe idle cont1 K1 cells (8 threads each) had not finished when this row was recorded; they are not
reported here and are unreplayed.

Joins (idle cont0 K2): spec vs port verdict `violation`, 5 uncovered (Decide: 5 violations), all `Verdict(true)`, all
`SubscribeReq, Item(Canceled), End`. These words satisfy AT-02's property and are outside AT-02; they are
unattributed. They raise a question about §3.1.6 (:282, :288): a subscribe ordered before the cancel would open with
InputRequired, and one ordered after it must be refused under :282. Probe: 8 uncovered = 4 of that shape + 4 ending
in `Quit` (open at quiescence) = exactly its `Verdict(false)` words.

## Classification

- a2a-java: a conformance violation of A2A 1.0.0 §3.1.6 ("The stream MUST terminate when the task reaches a terminal
  state"). It is the window of a2a-java #1370 (point 1) on the queue-present branch (`createOrTap` DRH:1378-1383 is
  not modelled); the branch that report describes is the one where the queue was removed and replaced by a fresh
  queue that is never closed. The monitor infers "open" from a missing final event, which is sound only under the
  port's restricted closure (nothing closes the stream from outside). Known finding (#1370 point 1, PR #1371 open);
  the PR's lock removes it in the model.
- a2a-rs: the mechanism conforms (not "no mechanism"): the subscribe path the race needs exists at `7b6de5d` and the
  model exercises it; register-before-read and `release` close the window. What orders register-before-read
  (upstream 1515cb5, #444): h:1448 subscribes under the `executions` lock (h:161-181); `start` hands queued waiters to
  the new execution (h:142-148); `release` ends them on cancel (h:1435; ReleaseOnDrop h:1324, h:212-216); a second
  `attached()` runs after the store read (h:1460). The result is bounded: status-update executors, K ≤ 2, the
  completed cells. The probe violates the property in every scenario run. No a2a-rs violation was found.

Limits: no Message answers, no push configuration store, no executor or cancel errors, no aborted futures; the
a2a-rs exec-scenario joins were not run.

Raw outputs: `campaign-java.sh` and `port-rust/campaign-rust.sh` write the counts and exports (`count-*.out`,
`export-*.out`, `*.jsonl`); the joins are `conf-join --decide` runs on those exports.
