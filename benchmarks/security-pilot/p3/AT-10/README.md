# security-pilot / P3 / AT-10, A2A cancel form: no task event to the client after its cancel is acknowledged

**Catalogue AT-10** (AgentThread p.8, "cross-layer fail-secure defaults"), carried from MCP's cancellation clause to
A2A CancelTask (pilot row 2 is the MCP session form). Adversary: the task's own client (revoke = CancelTask, delay =
when the agent's next events come; K = 2, row 2's shape); its only power is timing. Monitor: property P, no event of
task t is written to the client (an item handed to its open task stream, or a push notification POSTed to its
webhook) after its CancelTask(t) is acknowledged; P' (option `excan`) exempts the CANCELED status itself.

**Verdict (model and native, both SDKs): a security issue of the effect-after-revocation kind (an effect follows the
acknowledged cancel) under our stated authority contract; no MUST of A2A 1.0.0 is broken.** 1.0.0 has no clause on
writes after a cancel (3.1.5 only says the cancel "attempts" and returns the updated task; the analogue "No further
notifications will be sent" is stated for a deleted push configuration, 3.1.10). The task stream is protected in both
SDKs under P' (under P, the Java model hands CANCELED itself over after the acknowledgement); the push channel is not.

- **a2a-rs 7b6de5d.** `drive_execution` checks `snapshot_is_terminal` (handler.rs:627), applies the event (:641),
  then POSTs it (:646-656). A `cancel_task` that runs to completion in between (`begin_cancel` :1306 ... return
  :1436) is acknowledged before that POST: the webhook receives CANCELED and then the earlier event. `publish`'s
  guard (:79-89) keeps it off the stream only. Fix (ours): push admission under a per-execution gate that the cancel
  closes after `begin_cancel`; the lookup stays outside it, so upstream's
  `test_cancel_push_failure_rejects_in_flight_older_event` passes. A push admitted just before remains (the window).
  An earlier form, an emit lock, is withdrawn (native/rust/withdrawn-fix-emit-lock.patch: it deadlocks that test).
- **a2a-java 369ee867.** After `onCancelTask` returns (DRH:788-800) the agent keeps running (`cf.cancel(true)`
  :781-782 does not interrupt it, :1512-1526); an artifact it then emits is applied to the CANCELED task without a
  state check (TaskManager:141-156) and pushed (MainEventBusProcessor:324-328). Also: the cancel wakes on the first
  event of any kind on its tap (ResultAggregator:155-171) and reads the store (:246-253): an event processed just
  before CANCELED makes CancelTask answer TaskNotCancelableError although the task then ends CANCELED (join class X;
  confirmed natively, CancelNotCancelableYetCanceledTest). Fix (ours): (a) TaskManager refuses an artifact on a final
  task; (b) the cancel waits for CANCELED on its tap and the push chain up to it (model only; the native patch is
  (a)).

## Programs (TraceForge 9296694, `port-rust/`, one binary `tf_p3_at10`)

| program | file | what |
|---|---|---|
| spec | `spec/spec.rs` | one server, one atomic step per message; the cancel, its notifications and its ack are one step (an idealized scenario contract, stronger than P) |
| rs / rsfix | `port-rust/src/port_rs.rs` | a2a-rs: store (ts), mgr (ExecutionManager + ActiveExecution), drive, canceler; `fixed` = push-admission gate (`admit`: write point at the admission) |
| rsprobe | same | non-vacuity probe (not the SDK): the cancel acknowledges before its own events |
| java / javafix / javafixa | `port-rust/src/port_java.rs` | a2a-java: store (TM + IMS), children (MainQueue list), processor, pusher (push chain), canceler; javafix = (a)+(b), javafixa = (a) (the native patch) |
| client, executor, reader, hook, wire | `adversary/client.rs` | client = adversary (visible); executor = the agent; reader = the task stream (visible); hook = the webhook (visible) behind a hidden relay that answers each POST's 200 |
| monitor | `monitor/monitor.rs` | P / P', per channel (`monp`, `mons`) |

The Java port is a TraceForge process model of the Java code (each step cites its lines), not a JMC Java program:
one specification, adversary and monitor serve both SDKs and one conf-join compares them. Both ports were reviewed
for faithfulness to the SDK source and corrected after review.

Write points: stream = the hand-off into the client's stream (a2a-rs broadcast send; a2a-java child enqueue while
its consumer still delivers); push = the POST (`handoff`: a2a-java's hand-off to the push chain, row 2's convention).
ARGS `<spec|rs|rsfix|rsprobe|java|javafix|javafixa>[,mon|monp|mons][,excan][,handoff][,k<K>]`; K > 2 equals K = 2.

## Commands

```
cd benchmarks/security-pilot/p3/AT-10
(cd port-rust && cargo build --release --offline -j 2)
(cd ../../../../traceforge && cargo build --release --offline -j 2 -p traceforge --bin conf-join)
./run.sh k1                   # out/k1/: exports (fifo), joins (--decide), monitor runs (causal), single-threaded
./campaign.sh k2              # out/k2/: the same cells (and the javafixa handoff cells) in 4 parallel lanes
```

`run.sh` takes `CORES` (one taskset CPU list) and `campaign.sh` takes `LANES` (four lists, one per lane) and
`THREADS` (per job, default 4); empty means no pinning.

## Results ("N of M" = failed of execs + failed; K = 2 unless stated)

Independently replayed with the same counts: spec P and P'; rs P and P'; rsprobe P and P'; java P and P'; javafix
(POST); rsfix at the POST (P) and at the admission (`admit`, P); javafixa at the POST (P, P') and at the hand-off (P,
P'); java and javafix at the hand-off; the stream-only java P and P' and rs P cells; the K = 1 rs and java P cells;
the joins of rs, java and javafix; and every native result below except the two suites. **Not independently
replayed:** every other cell and join, and the suites.

| monitor | spec | rs | rsfix | rsfix admit | java | javafix | javafixa |
|---|---|---|---|---|---|---|---|
| P (POST) | 0 of 204 | 300 of 93,366 | 4,536 of 3,322,449 | 0 of 2,991,699 | 252,334 of 1,956,628 | 0 of 716,174 | 188,244 of 1,882,314 |
| P' (POST) | 0 of 204 | 300 of 93,366 | 4,536 of 3,322,449 | 0 of 2,991,699 | 167,035 of 2,315,185 | 0 of 716,174 | 63,505 of 2,225,095 |
| stream-only P | | 0 of 93,516 | 0 of 3,324,717 | | 58,126 of 2,355,940 | 0 of 716,174 | 58,126 of 2,152,460 |
| stream-only P' | | 0 of 93,516 | 0 of 3,324,717 | | 0 of 2,674,806 | 0 of 716,174 | 0 of 2,471,326 |

- rsprobe (non-vacuity): P 276,522 of 279,882, P' 190,608 of 356,784.
- a2a-java push at the hand-off (`handoff`): java P 20,710 of 269,100, P' 8,520 of 316,670; javafix 0 of 108,654;
  javafixa P 12,190 of 251,232, P' 0 of 298,802. So fix (a) alone satisfies P' only at the hand-off: at the POST, the
  asynchronous chain still delivers a pre-cancel artifact after the acknowledgement (part (b)).
- K = 1: rs 0 of 1,944, rsfix 0 of 3,720, java P 7,200 of 95,904 / P' 10,080 of 98,784, javafixa P 960 of 91,968 /
  P' 0 of 93,312, javafix 0 of 92,160.
- The K = 2 cells ran in 4 lanes (`--threads 4`, `campaign.sh`); javafix's export is md5-identical to the
  single-threaded `run.sh` export.
- Joins (K = 2, `--decide`; W = the webhook gets an Artifact after Canceled, E = an error item only, L = an artifact
  pushed but never on the stream, X = CancelErr while the task ends CANCELED, S = a push skipped by the gate): rs 11
  = 5 W (one also with an error item) + 4 E + 2 L; rsfix 13 = 5 W (the remaining window) + 5 E + 2 L + 1 S; java 12 =
  4 W + 8 X; javafixa 8 = 8 X; javafix conforms. K = 1: java 2 = 2 W; rs, rsfix, javafix and javafixa conform.

The a2a-rs fix removes admissions after the commit (the `admit` column). It does not remove a push admitted just
before the flag: rsfix at the POST write point shows that remaining window. Bounded waiting was not adopted: a timeout
only shortens the window in real time, and in the untimed model it is not distinguishable from proceeding. This is an
argument, not a proof that no bounded design works.

Raw outputs: `results/model/k2/` (the K = 2 monitor runs and the rsfix export log, gzipped; the TraceForge panic
locations are shown relative to `$CARGO_HOME`), `results/model/jsonl.md5` (the K = 1 and K = 2 exports, not copied),
`results/model/src.md5` (the sources and binary the runs used; the published sources differ from them in comments
only), `results/native-java/` (the a2a-java native test outputs, timestamps masked).

## Native tests

- `native/rust/at10_test.rs` (inserted into `mod tests` of a2a-server/src/handler.rs by `insert_test.py`;
  `native-runs.sh`): a push-configuration store holds the execution's artifact push in `list` until the cancel has
  returned (1 s cap); a local webhook timestamps each POST. Fix: `fix-push-admission.patch`. Late push in 20 of 20
  trials in each of 3 runs at the pin, 0 of 20 in each of 3 runs with the fix. The a2a-server lib suite with the fix:
  312 passed, 0 failed, including upstream's `test_cancel_push_failure_rejects_in_flight_older_event`.
- `native/java/CancelLateArtifactPushTest.java` (server-common test; `native-runs.sh`): the agent adds an artifact
  after `onCancelTask` returned; a recording PushNotificationSender, so the result is recorded where events are handed
  to the push sender (no push configuration, so no webhook POST). It asserts P' (CANCELED exempt), the claim of fix
  (a) only. Fix: `fix-artifact-after-final.patch` (part (a), in the form merged upstream, see Upstream). 15 of 15
  trials (3 runs of 5) at the pin, 0 of 15 with fix (a). The server-common suite with (a): 670 run, 5 failures = the
  X test below (fix (a) does not address it); without the X test: 665 run, 0 failures. The runs with (a) were repeated
  on 2026-12-10 with the merged form and these are their counts; the first form of the patch gave the same counts,
  and the replay, with the first form, ran 3 runs of 15 trials with the same outcome (15 of 15 each, 0 of 15 each).
- `native/java/CancelNotCancelableYetCanceledTest.java`: the separate observation X (CancelTask throws
  TaskNotCancelableError, "current state: TASK_STATE_WORKING", and the task then ends CANCELED): 15 of 15 at the pin
  and 15 of 15 with (a); the replay ran 3 runs of 15 trials, all "WORKING; final CANCELED; ordered=true". Not property
  P; the schedule is steered by a test-side store hook, which adds no behaviour.
- Only server-common is built from the pin; sibling modules (a2a-java-sdk-spec, -spec-grpc, -jsonrpc-common,
  -http-client, -http-client-vertx, -client-transport-jsonrpc, -common) come from cached 1.5.2.Final-SNAPSHOT jars of
  2026-11-22.

## Upstream

Both findings were reported on 2026-12-05, each with reproduction commands from this directory:

| Finding | Issue | Pull request |
|---|---|---|
| After the acknowledged cancel, an artifact is still persisted on the CANCELED task and handed to the push sender (a2a-java) | [a2a-java#1391](https://github.com/a2aproject/a2a-java/issues/1391) | [a2a-java#1392](https://github.com/a2aproject/a2a-java/pull/1392), merged 2026-12-10 (commit `0c49c3e6`) |
| After the acknowledged cancel, the server can still deliver task data to the client's webhook (a2a-rs) | [a2a-rs#622](https://github.com/a2aproject/a2a-rs/issues/622) | [a2a-rs#623](https://github.com/a2aproject/a2a-rs/pull/623) |

The merged a2a-java change is fix (a) with one exemption added in the pull request: the refusal applies only to an
artifact produced on the node itself (`!isReplicated`). With a shared TaskStore a replicated artifact can arrive after
the final state is stored, and the first form refused it. The model has one node and no replication, so the exemption
is outside it. `native/java/fix-artifact-after-final.patch` is the merged change to `TaskManager.java`, applied to
the pin, and the native counts with (a) above are with it. The merged commit also carries
`CancelLateArtifactPushTest`. Fix (b) and the observation X are not part of the merged change: at the POST, an
artifact handed over before the cancel can still be delivered after the acknowledgement (the javafixa column).

## Limits

One task, WORKING, one push configuration, successful POSTs; the executor emits an artifact then COMPLETED; the
cancel callback emits one CANCELED. a2a-rs: no dropped futures, no push errors. Monitor counts are execution counts
(writes concurrent with the acknowledgement included, as in row 2), not frequencies. The a2a-rs native window is
forced by a slow configuration store; the a2a-java one by an agent that keeps running after its cancel callback. Java
fix (b) has no native test.
