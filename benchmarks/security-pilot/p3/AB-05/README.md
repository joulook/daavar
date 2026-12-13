# security-pilot / P3 / AB-05: artifact chunk integrity on the subscribe path (A2ABreak #5)

**Catalogue AB-05** (A2ABreak #5 "Artifact Chunk Integrity Gap"). Property (end-state monitor, ours): every
subscriber's assembled artifact equals the executor's chunks c1..cn, each exactly once, in order.

**Clause.** A2A v1.0.0 (a2aproject/A2A tag `v1.0.0` = `17369575`), §4.2.2 TaskArtifactUpdateEvent,
specification/a2a.proto:315-316: "If true, the content of this artifact should be appended to a previously sent
artifact with the same ID." This is a "should", not a MUST. The MUSTs on this path: docs/specification.md:313 (§3.1.6)
"The operation MUST return a `Task` object as the first event in the stream, representing the current state of the
task at the time of subscription. This prevents a potential loss of information between a call to `GetTask` and
calling `SubscribeToTask`."; :685 (§3.5.2) "All implementations MUST deliver events in the order they were
generated"; :693-694 "Events MUST be broadcast to all active streams for that task", "Each stream MUST receive the same
events in the same order". Every program here meets the literal MUSTs (Task first; per-stream order). "Exactly once,
in order" across the Task and the stream is the **mapped property** (ours).

## Step 0: the mechanism at the pins

- a2a-java `3f321f1c` (= upstream main `bc7f9d74` on these files; a2aproject/a2a-java#1371 not merged). Server:
  TaskManager.saveTaskEvent(TaskArtifactUpdateEvent) TM:141-156 applies `Utils.appendArtifactToTask` (TM:150;
  spec/.../util/Utils.java:116-182: append = false replaces or adds, :136-146; append = true appends parts, :148-170,
  or ignores the chunk when the artifact is missing, :171-177); the bus saves (MEBP:284) then distributes
  (MEBP:336). Subscribe: DRH.onSubscribeToTask get :1356, tap :1375, the Task prepended :1393-1396. Client:
  Client.subscribeToTask :608-626 (a new ClientTaskManager per subscription, :615), getClientEvent :679-694,
  ClientTaskManager :45-51 (Task), :89-106 (artifact update via the same Utils function, :104). No sequence number,
  no dedupe of a chunk that is both in the Task and on the stream.
- a2a-rs `7b6de5d` (= upstream main `b874531` on these paths). apply_event_to_task h:448-475 (append without the
  artifact: invalid_agent_response h:461); drive_execution h:611-681 applies to its current task and publishes the
  updated task (h:641-657); ActiveExecution.publish h:73-107 (snapshot + sequence + broadcast under the state write
  lock); resubscribe h:67-71 (receiver subscribed :68 before the state read :69-70); subscription_stream drops
  sequence <= the snapshot's (h:552). No client-side assembly in a2a-client.

## Programs (copied from P3 AT-09, `../AT-09/`, and changed as stated in each file header)

| dir | file | what |
|---|---|---|
| `program/` | `Ab05.java`, `Msgs.java` | wiring, ARGS, vocabulary, `appendArtifact` (Utils:116-182 for one artifact id); `agent` (chunks), `observer` (adversary + a2a-java client) |
| `port-java/` | `PortJava.java` | a2a-java subscribe path (AT-09's port, chunk payloads); `portfix` = a2aproject/a2a-java#1371's lock (`32e658d4`) |
| `port-rust/` | crate `tf_secp3_ab05` | a2a-rs subscribe path (AT-09's port, chunk payloads, drive applies and publishes the updated task); `portswap` = mutant (non-vacuity) |
| `spec/` | `SpecServer.java`, `spec.rs` | one atomic server; strengthening (ours): snapshot and activation in one step |
| `monitor/` | `Notes.java`, `monitor.rs` | notes NSent (agent), NAssembled (observer), NFin; modes `assert` (AB-05), `aloss`, `adup`, `verdict` |
| `adversary/` | `Adv.java`, `adv.rs` | AT-09's cut plus a declared type STREAM |
| `scripts/` | `counts.sh`, `joins.sh`, `classify.py` | count table; joins; uncovered words replayed with the client rule (ok/loss/dup/order) |

ARGS `<side>,<mode>,<chunks>,<k>,<client>`. Chunks: c1 append = false (creates a1), c2..cn append = true.
Adversary: principal Subscriber, K0 = {t1}, delay/reorder only (the scheduler; no inject, no disconnect in `live`).
Clients (all three are our harnesses, identical in both tools; they apply a2a-java's client rule, msgs.rs:16):
`live` (main; a tracker per stream, as a2a-java's Client.java:615); disconnect variant (kept apart; the catalogue
attributes a disconnect to A2ABreak #5): `resume` drains the arrived items, leaves the stream and resubscribes;
`discsnap` takes the resubscription's Task (as a2a-java's client); `disckeep` keeps its assembly and discards the
resubscription's Task (not an SDK client). K = 2 only (one disconnect). The server's handling of a disconnect is not
modelled. Why this is fair: a2a-java, with the injected TaskStateProvider (InMemoryQueueManager:45-50), keeps the
main queue open when its last child closes and the task is not final (EventQueue:797-802), so a disconnect only
removes a child (EventQueue:775); in a2a-rs a dropped receiver does not affect `publish` (handler.rs:97-99). Not
modelled: the legacy path without a TaskStateProvider, which closes the queue (EventQueue:805-808) so that the
resubscribe goes through `createOrTap` (DefaultRequestHandler:1378-1383).

## Commands

```
# Java, from the daavar root (OUT = classes dir; jmc/cp.txt from the JMC a5417bac build)
benchmarks/security-pilot/p3/AB-05/run-java.sh build
benchmarks/security-pilot/p3/AB-05/run-java.sh count port,assert,2,2,live <dir>
benchmarks/security-pilot/p3/AB-05/campaign-java.sh <dir>
# Rust, from port-rust/
../run-rust.sh build; ../run-rust.sh count impl port,assert,2,2,live <dir>; ./campaign-rust.sh <dir>
# joins (conf-join of TraceForge 9296694)
scripts/joins.sh <java exports> <rust exports> <conf-join> <out>
```

## Results (violating of model executions; JMC a5417bac must p2p; TraceForge 9296694 fifo, executions = execs + blocked)

Unreplayed (developer runs; out/counts-java.tsv, out/counts-rust.tsv, out/joins.tsv; raw in out/*.tgz).
Live client (AB-05; in parentheses: losses `aloss` / duplicates `adup`):

| program | n=1, K=2 | n=2, K=2 | n=3, K=2 | n=2, K=3 | n=3, K=3 |
|---|---|---|---|---|---|
| spec (both tools) | 0 of 9 | 0 of 19 | 0 of 34 | 0 of 34 | 0 of 69 |
| a2a-java port | 24 of 112 (24/0) | 147 of 319 (108/45) | 456 of 761 (327/165) | 501 of 906 (350/184) | 1,826 of 2,581 (1,275/800) |
| a2a-java portfix (a2aproject/a2a-java#1371) | 0 of 276 | 0 of 600 | 0 of 1,272 | 0 of 1,304 | 0 of 2,680 |
| a2a-rs port | 0 of 252 | 0 of 767 | 0 of 2,034 | 0 of 4,431 | 0 of 14,104 |
| a2a-rs portswap (mutant) | 42 of 252 | 249 of 767 | 903 of 2,034 | 1,578 of 4,431 | 6,786 of 14,104 |

Disconnect variant (K = 2):

| program | discsnap n=2 | discsnap n=3 | disckeep n=2 | disckeep n=3 |
|---|---|---|---|---|
| spec (both tools) | 0 of 24 | 0 of 49 | 5 of 24 | 15 of 49 |
| a2a-java port | 120 of 424 | 461 of 1,138 | 210 of 424 | 721 of 1,138 |
| a2a-java portfix | 0 of 744 | 0 of 1,692 | 144 of 744 | 420 of 1,692 |
| a2a-rs port | 0 of 1,277 | 0 of 3,810 | 561 of 1,277 | 2,139 of 3,810 |
| a2a-rs portswap | 96 of 1,277 | 465 of 3,810 | 783 of 1,277 | 2,799 of 3,810 |

(TraceForge spec cells are counted without `--assertions-as-err`: their violating executions are the blocked ones;
scripts/counts.sh prints them as the violation count.)

Joins (`conf-join --decide`, out/joins.tsv; counts are uncovered words): every uncovered word is Decide-confirmed (no false alarms). Java port vs
spec, live n = 2: 25 uncovered = 14 loss + 6 dup (all `Verdict(false)`) + 5 `ok` (`Verdict(true)`: a duplicated c1,
which has append = false and replaces, so the artifact is intact; excluded only by our strengthened spec); portfix
conforms. a2a-rs port vs spec: in the live and discsnap cells only `ok` words (`Verdict(true)`, artifacts
intact): harness End-ordering only, in the order and sender of End items (AT-09's (E): a subscribe after `finish` gets the stored Task and a
waiting stream whose End comes from `handler`; in discsnap, End of the first stream received in the drain); in the
disckeep cells also `loss` words (Verdict(false)) of the disckeep harness client, which loses on the spec too. Twins: the Java and Rust spec exports are equal
in both directions in all seven exported cells. Non-vacuity: portfix-as-spec vs port gives the port's loss and dup
words; portswap's losses are found by the monitor and the join.

## Verdicts

1. a2a-java `3f321f1c`: the subscriber's artifact loses a chunk (read < save, distribute < tap) or holds one twice
   (save < read < tap < distribute: in the Task and on the stream; a2a-java's own client appends it again,
   Utils:148-170). A lost c1 empties the artifact (later appends are ignored, Utils:171-177). Mapped-property
   violation; the literal MUSTs are met. Same defect as A9 (a2aproject/a2a-java#1370 point 2): the `aloss`
   counts equal AT-09's in the four cells AT-09 ran (no n = 3, K = 3 cell there).
   New against AT-09 and a2aproject/a2a-java#1370: the duplicate symptom (45 of 319 at n = 2), which AT-09 counted as permitted.
   a2aproject/a2a-java#1371's lock removes both (0 in every portfix cell of the live and discsnap clients, i.e. with
   a client that applies the Task). Model only; no native test of the duplicate.
2. a2a-rs `7b6de5d`: 0 in every live and discsnap cell (with a client that applies the Task); design absence confirmation (the mechanism conforms: subscribe before read,
   atomic publish, sequence filter). The A10 shape (a second Task object) is not reached here: the executor emits no
   Task object; unassessed.
3. Disconnect variant (K = 2: one disconnect): with a client that applies the resubscription's Task, the disconnect
   adds nothing beyond the live window (spec 0, portfix 0, a2a-rs 0). A client that discards the MUST-returned Task
   (specification.md:313; `disckeep`, Ab05.java:166) loses chunks against the spec too (5 of 24, 15 of 49; portfix
   144 of 744, a2a-rs 561 of 1,277 and 2,139 of 3,810): a property of that harness client, not a server or protocol
   gap; the same spec gives 0 under discsnap.
