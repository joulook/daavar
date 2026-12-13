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
