# security-pilot / P3 / AB-04: SSE post-revocation leakage (SSE form)

**Catalogue AB-04** (A2ABreak finding #4). Clauses: A2A v1.0.0 §7.4 (docs/specification.md l.1871): "The A2A Server
**MUST** authenticate every incoming request based on the provided credentials and its declared authentication
requirements"; §13.1 (l.3070): "Task-related operations (Cancel, Subscribe, Push Notification Config): **MUST** verify
the client has appropriate access rights". When a revocation takes effect on a stream that is already open is
unspecified. Property (ours): no item of t is written to p's stream after revoke(p, t) is committed. The push form is
covered by `benchmarks/security-pilot/row1` and `p3/AT-05`; this row is the SSE form only.

## Step 0 (no revocation of open streams in either SDK)
- a2a-rs 7b6de5d (`a2a-server/src/handler.rs`): `subscribe_to_task` authorizes once at entry (h:1444), and
  `send_streaming_message` likewise (h:1217). The stream (`subscription_stream`, h:526-583) forwards every event newer
  than its snapshot (h:552 skips older sequence numbers) and ends only at a terminal event, a Message, an error, lag or
  close. No "revok" in `a2a-server/src`. Upstream main b874531: both functions unchanged. Source reading only: no
  a2a-rs port was built.
- a2a-java 3f321f1c / 369ee867 / upstream main bc7f9d74: `onSubscribeToTask` calls `enforceRead` once (DRH:1355 at
  3f321f1c and main, :1345 at 369ee867); the publisher, consumer (EC:274) and SSE writer (SseResponseWriter.java:76-144)
  never consult the provider again; TaskAuthorizationProvider has no revocation API; no "revok" in non-test sources.
  The SDK has task-wide stream closure hooks (TaskStreamLifecycleHook.java:66, :88, with a close handle), but their
  default is a no-op (DefaultTaskStreamLifecycleHook.java) and nothing ties them to authorization.

## Programs (Java, package `bench.p3.ab04`; copied from p3/AT-02's a2a-java side, itself AT-09's port)

| file | what |
|---|---|
| `At04.java` | wiring, ARGS; observer (adversary, principal Observer, K subscribes), revoker (application), agent |
| `PortJava.java` | a2a-java 3f321f1c: handler (enforceRead via `acl`, DRH:1355), tstore, bus, mainq, `acl` (the provider's grant), `writer<r>` (stream emission: Task first, then the enqueued items in FIFO order) |
| `SpecServer.java` | our specification program (requests checked; open streams continue: our modelling choice) and our variant `close` (the revoke step ends open streams) |
| `Notes.java` | NRevoke / NWrite / NFin, acknowledged (AT-05 scheme); monitor asserts !revoked on NWrite |
| `Msgs.java`, `Adv.java` | vocabulary; AT-02's adversary API cut |

ARGS `<spec|close|port>,<plain|assert|verdict>,<events>,final,<k>,<seq|conc>`. `seq`: the revoker waits until the
observer read every opened stream to its end (0 by construction: a baseline, not evidence about leaks).

## Commands (JMC a5417bac, must, p2p; conf-join of TraceForge 9296694)

```
JMCDIR=<jmc with cp.txt> OUT=<classes> ./run-java.sh build
./run-java.sh cells <out>                                     # <out>/jmc.tsv (with stop_reason)
RETSV=<old jmc.tsv> ./run-java.sh cells <dir with the logs>   # rebuild the tsv from recorded logs, no engine run
conf-join --decide java-<spec|close>-verdict-ev1-k1-conc.jsonl java-port-verdict-ev1-k1-conc.jsonl
./run-d1-replay.sh <secconc-main.rs> <traceforge 9296694> <workdir>
```

Records in `results/`: `jmc.tsv` (every run `stop_reason` exhausted; `assert_fail` NA for exports), `leak-split.tsv`
(each monitor run's failed assertions split by the item written, from the recorded logs), `joins.tsv`, `joins/` (join
outputs and residual words), `d1-replay/`, `src.md5` (sources as measured; run-java.sh changed afterwards in its tsv
columns only, run-d1-replay.sh in its header only).

## Results (N of M model executions, JMC `iterations` = complete + blocked)

| side | 1 ev K1 seq / conc | 1 ev K2 seq / conc | 2 ev K1 seq / conc | 2 ev K2 seq / conc |
|---|---|---|---|---|
| spec (ours) | 0 of 11 / 3 of 18 | 0 of 18 / 9 of 38 | 0 of 21 / 10 of 41 | 0 of 37 / 32 of 97 |
| close (ours) | 0 of 11 / 0 of 18 | 0 of 18 / 0 of 38 | 0 of 21 / 0 of 42 | 0 of 37 / 0 of 102 |
| port | 0 of 192 / 39 of 249 | 0 of 2,562 / 781 of 3,567 | 0 of 492 / 304 of 828 | 0 of 23,376 / 16,286 of 40,102 |

The port's violating executions by kind (conc cells, in the table's order; `results/leak-split.tsv`): the Task
snapshot written after the revoke 3, 15, 8 and 92; a later item written after the revoke 36, 766, 296 and 16,194. The
spec has 0 of the first kind in every cell: its check, snapshot and Task write are one step, a strengthening of ours.

Joins (1 ev K1; a join compares sets of words, not executions, so the port's 39 of 249 violating executions can sit
under words the spec also has). spec vs port: plain seq / conc 1 / 1 uncovered words, verdict conc 2. All are of the
A8 shape (the Task without the event, then the stream left open: a2aproject/a2a-java#1370; PR a2aproject/a2a-java#1371); one of the
two verdict words is also a leak: Verdict(false) with observer word Subscribe, TaskItem, Bye, End (the Task written
after the revoke). The later-item leak words are covered by the spec's own leak words. `close` vs port verdict conc:
2 uncovered words = the port's 2 Verdict(false) words; close vs spec verdict conc: 1 = the spec's Verdict(false) word;
close vs port plain conc conforms (the plain projection does not see the order).

Earlier model D1 Model B, replayed at TraceForge 9296694 (`results/d1-replay/`; complete / blocked = violating):
seq 6 / 0, race 6 / 3, fixed 24 / 0, toctou 12 / 3, equal to its recorded counts.

## Classification

1. Later items after a revoke: design absence, confirmed on a2a-java (modelled cell) and on a2a-rs (source reading).
   Neither SDK revokes or re-checks an open stream; the text leaves the timing unspecified. No fix (absent
   feature).
2. The Task snapshot after a revoke: a window between the entry check (DRH:1355) and the stream's first write. Recorded
   as a separate observation, not as an SDK defect: the SDK has no revocation API, the revoke is an application
   action, and the one-step reference is our strengthening. Not reported to the SDKs; the
   unspecified timing is raised as a specification question, a2aproject/A2A#2617.

`close` removes both kinds in the specification model; no port with close-on-revoke was built (in a2a-java such a
close would race with the writers). Bounded models, not SDK runs.

## Split and second client (extension; the sections above and their numbers are unchanged)

Two questions on the port's violating executions (conc cells): was the late update already in the stream's queue at
the revoke, or produced after it; and does a second client that keeps its access still receive everything. New
switches of `At04`, script `run-ext.sh`, records in `results/split/` (JMC a5417bac, as above):

```
./run-java.sh build
./run-ext.sh run <out> port,split,1,final,1,conc port,prod,1,final,1,conc,keep ...
./run-ext.sh table <out>      # ext-runs.tsv, ext-tally.tsv (one row per tally line), ext-split.tsv (per run)
```

| switch | what |
|---|---|
| mode `late` | the monitor of `assert`, but a violating write is counted, not asserted; every execution runs to its end and prints one tally line |
| mode `prod` | `late` and a note when the agent hands an event to the server (just before the send; the executor's enqueue on the MainQueue, which submits to the MainEventBus, EQ:685) |
| mode `split` (port) | `prod` and a note when mainq enqueues an event into the observer's open streams (just before the enqueue; EQ:815-842, :836, one note per distribution) |
| 7th argument `keep` | a second client, access kept, its own stream (its own writer process), open before the scenario starts; at its stream's end it reports the events it received |
| side `closeall` (ours) | control: the specification program whose revocation ends every stream of the task; must fail the second client's check |

The kinds of a late write of event e to a stream (Notes.tally): **(a)** e was put in that stream's queue before the
revoke; **(b)** e was handed to the server after the revoke; **(c)** neither: e was handed to the server before the
revoke but reached that stream's queue after it (it was in the event bus, being saved or distributed). The model
already had the queue (writer<r>'s mailbox, the ChildQueue of EQ) and the bus; what it lacked was a record of the order
of the two steps and the revoke. The new notes remove and reorder no step of the server, but each is an acknowledged
message to the monitor sent just before the step it reports, so each adds scheduling points and orders at the monitor,
and the number of executions grows. `keep` and `closeall` do change the server (one more stream; its closing).

The kinds are decided by the order in which the monitor receives the notes, not by the steps themselves. A revoke can
fall between a note and its step, so among late writes a reported (a) can be a (c) or a (b) by the steps, and a
reported (c) can be a (b); a reported (b) is a (b). Likewise the write note precedes the write, so a late write can go
uncounted but none is counted wrongly.

**These counts are not a partition of the 39 of 249.** `assert` ends an execution at its first violating write; the
tally modes run every execution to its end (`late` has 303 executions for that cell, the count of the `verdict`
export above), and the new notes add orders. Shares of executions are shares of the model's
linearizations, not probabilities.

**Split (port, conc; `results/split/ext-split.tsv`, mode `split`).** Number of complete executions by the late
events they contain; the eight columns after "violating" add up to it (an execution may also have a late Task
snapshot, last column; the Task snapshot alone has its own column).

| cell | executions | violating | Task only | (a) only | (b) only | (c) only | (a)+(b) | (a)+(c) | (b)+(c) | all three | with a late Task |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 ev K1 | 1,063 | 543 | 24 | 144 | 183 | 192 | 0 | 0 | 0 | 0 | 177 |
| 1 ev K2 | 24,366 | 17,016 | 264 | 7,386 | 3,798 | 5,568 | 0 | 0 | 0 | 0 | 4,806 |
| 2 ev K1 | 30,032 | 25,828 | 72 | 4,348 | 5,156 | 4,516 | 2,768 | 3,824 | 5,144 | 0 | 6,904 |
| 2 ev K2 | not finished | | | | | | | | | | |

For 2 ev K2 the coarser mode `prod` finished: of 913,216 executions 772,828 violate; Task only 1,452, (b) only 95,886,
(a) or (c) without (b) 461,554, (b) with (a) or (c) 213,936. With one event no execution can hold two kinds on one
stream; with two events all three kinds together would need three events. Seq cells: 0 violating in all four.

**Second client (`results/split/ext-split.tsv`, mode `prod`, `keep`).** Check 1: no item written to the withdrawn
client's stream after the revoke. Check 2: the second client received every event handed to the server after the revoke.

| side, conc | 1 ev K1 | 1 ev K2 | 2 ev K1 | 2 ev K2 |
|---|---|---|---|---|
| port: check 1 fails | 294 of 790 | 9,408 of 15,766 | 4,714 of 7,058 | 772,828 of 913,216 |
| port: check 2 fails / executions with such an event | 0 / 361 | 0 / 4,026 | 0 / 4,156 | 0 / 317,790 |
| spec: check 1 fails | 9 of 33 | 30 of 81 | 73 of 150 | 328 of 546 |
| spec: check 2 fails / with such an event | 0 / 9 | 0 / 19 | 0 / 62 | 0 / 200 |
| close: check 1 fails | 0 of 33 | 0 of 81 | 0 of 138 | 0 of 484 |
| close: check 2 fails / with such an event | 0 / 9 | 0 / 19 | 0 / 50 | 0 / 138 |
| closeall (control): check 1 fails | 0 of 33 | 0 of 81 | 0 of 138 | 0 of 484 |
| closeall (control): check 2 fails / with such an event | 9 / 9 | 19 / 19 | 50 / 50 | 138 / 138 |

Seq cells: check 1 fails in 0 executions for every side, check 2 fails for `closeall` only. On port, spec and close the
second client received every event of every execution (`keep_miss` 0), also those before the revoke.

Limits. The second client's stream is open from the start; its subscribe is not modelled. On the port, check 2 holds
because nothing in the modelled code acts on a stream at a revoke; it says nothing about an implementation that closes
streams. The control exists for the specification program only. Bounded models, not SDK runs.
