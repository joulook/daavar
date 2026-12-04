# security-pilot / P3 / AT-09: an event lost between subscribe's snapshot and its tap (a2a-java #1370 shape)

**Catalogue AT-09** (AgentThread p.7, Agent-L5 audit completeness). Clause: A2A 1.0.0 §3.1.6 (a2aproject/A2A
`5f931b8a` docs/specification.md:288) "The operation MUST return a `Task` object as the first event in the stream,
representing the current state of the task at the time of subscription. This prevents a potential loss of information
between a call to `GetTask` and calling `SubscribeToTask`"; §3.5.2 :668-669 (broadcast to all active streams).
Property (our form, end-state monitor): at quiescence, for every opened stream r, committed ⊆ snapshot(r) ∪
delivered(r). This checks :288's stated purpose ("prevents a potential loss of information"), not its literal MUST
(Task first), which every program meets: a mapped-property check. Adversary: principal Observer, K = 2 (scale-up
K = 3), K0 = {t1}, one capability: a `call` action named "observe" = SubscribeToTask by an authorised reader, waiting
for the stream's first item. It is not the adversary API's `observe(C)` copy construct (no message copies; Adv.java
builds `call` only). Environment concurrency = the executor's events. Restrictions kept: successful delivery
(queue capacity, no cancel/lag) and cumulative, distinguishable event payloads (PortJava.java, port.rs headers).

Row verdict: AT-09 is a2a-java #1370 restated as an adversary+monitor cell; the fixed form is PR #1371's lock;
the native evidence is the earlier native test of that window
(`eventPublishedBetweenReadAndTap_reachesSnapshotOrStream`, failing at 3f321f1c), cited, not rerun. New here: the
a2a-rs negative result (0 losses) and its broken variant (`portswap`) as the non-vacuity check. Not
a new SDK finding and not a literal-MUST violation.

Pins: a2a-java `3f321f1c` (fix: PR #1371, `32e658d4`), a2a-rs `7b6de5d`; JMC `20a59d2f` (Daavar main 5c675c8's pin;
must, p2p), TraceForge `9296694` (fifo; conf-join of the same pin). Both ports were reviewed for faithfulness to the
SDK source and corrected after review. After the Java port's review the observer (harness, not the port) was
changed to read its streams in arrival order (twin comparability); the counts below are from after that change and
equal the pre-change counts.

## Programs

| dir | file | what |
|---|---|---|
| `program/` | `At09.java`, `Msgs.java` | wiring, ARGS, vocabulary; `agent`, `observer` (the adversary) |
| `spec/` | `SpecServer.java`, `spec.rs` | one atomic server: an event goes to every active stream in its step; a subscribe snapshots, activates and answers in its step (SpecServer.java:35). Our strengthening: stronger than the clause (one instant) and excludes the duplicates A2A permits |
| `port-java/` | `PortJava.java` | a2a-java: `handler` (DRH.onSubscribeToTask: get :1356, tap :1375), `tstore`, `bus` (MEBP: save :284, distribute :336), `mainq` (EQ children, distributeToChildren); `portfix` adds `lock` (PR #1371) |
| `port-rust/` | crate `tf_secp3_at09` (`port.rs`, `main.rs`, `msgs.rs`) | a2a-rs: `handler` (subscribe_to_task), `tstore`, `drive` (drive_execution), `active` (ActiveExecution + registry: publish atomic, resubscribe = sender.subscribe then state read, sequence filter); `portswap` = mutant (state read before subscribe; non-vacuity probe, not an SDK form) |
| `monitor/` | `Notes.java`, `monitor.rs` | notes NCommit/NSnap/NRefused/NDeliver/NFin; end-state check |
| `adversary/` | `Adv.java`, `adv.rs` | copied from pilot row 1 (`../../row1/adversary/`) |
| `scripts/` | `classify.py`, `other.py`, `join-all.sh`, `join-rust.sh` | residual classification (`loss`, `dup`, `other`); a2a-rs `other` words explained |

ARGS `<side>,<plain|assert|verdict>,<events 1..8>,<open|final>,<K>`; `final` = the last event is terminal (for AT-02).

## Commands

```
# Java (from the daavar root; OUT = classes dir, CP_FILE or jmc/cp.txt)
benchmarks/security-pilot/p3/AT-09/run-java.sh build
benchmarks/security-pilot/p3/AT-09/run-java.sh count port,assert,1,open,2 <dir>
benchmarks/security-pilot/p3/AT-09/campaign-java.sh <dir>
# Rust (from port-rust/)
../run-rust.sh build; ../run-rust.sh count impl port,assert,1,open,2 <dir>; ./campaign-rust.sh <dir>
# joins
scripts/join-all.sh <java dir> <conf-join>; scripts/join-rust.sh <rust dir> <java dir> <conf-join>
```

## Results (violating of executions; TraceForge executions = execs + blocked)

Independently replayed with the same counts: every 1-event/open/K=2 cell (spec both tools, a2a-java port and
portfix, a2a-rs port and portswap), the 3-event/K=2 a2a-java port, portfix and a2a-rs port, and the three 1-event
joins (Java spec vs port, vs portfix; Rust spec vs a2a-rs port). **Not independently replayed:** the 2-event,
`final` and K = 3 cells, the remaining 3-event cells, every other join, and the a2a-rs terminal-Task (T) observation.

| program | 1 ev open | 1 ev final | 2 ev open | 2 ev final | 3 ev, K=2 | 2 ev, K=3 |
|---|---|---|---|---|---|---|
| spec (JMC and TF alike) | 0 / 9 | 0 / 9 | 0 / 19 | 0 / 19 | 0 / 34 | 0 / 34 |
| a2a-java port | 24 / 112 | 21 / 74 | 108 / 319 | 95 / 257 | 327 / 761 | 350 / 906 |
| a2a-java portfix (PR #1371) | 0 / 276 | 0 / 204 | 0 / 600 | 0 / 516 | 0 / 1,272 | 0 / 1,304 |
| a2a-rs port | 0 / 252 | 0 / 180 | 0 / 767 | 0 / 527 | 0 / 2,034 | 0 / 4,431 |
| a2a-rs portswap (mutant) | 42 / 252 | 30 / 180 | 249 / 767 | 177 / 527 | 903 / 2,034 | 1,578 / 4,431 |

Joins (`conf-join --decide`; every uncovered word Decide-confirmed against our strengthened spec, no false alarms;
Decide-confirmed is not the same as an AT-09 violation, see below):

| join | 1o | 1f | 2o | 2f | 3o K2 | 2o K3 |
|---|---|---|---|---|---|---|
| spec vs a2a-java port: loss + dup | 3 + 4 | 3 + 0 | 14 + 11 | 13 + 5 | 39 + 21 | 40 + 36 |
| spec vs a2a-java portfix | conforms | conforms | conforms | conforms | conforms | conforms |
| spec vs a2a-rs port: `other` | 3 (E) | 4 (T) | 6 (E) | 5 (T) | 10 (E) | 46 (E) |
| spec vs a2a-rs portswap: loss + other | 4 + 3 | 4 + 4 | 16 + 6 | 15 + 5 | 41 + 10 | 73 + 46 |

- `loss` = some opened stream misses a committed event in the observer's word; in verdict exports exactly the
  `Verdict(false)` words (Java and Rust). The plain join sees the loss: the observer's word itself lacks the event.
- `dup` = an event both in the Task item and on the stream (Verdict(true)); not a loss; uncovered only because our
  strengthened spec excludes it (A2A permits it). Dup words are not counted as violations.
- conf-join's verdict on spec vs a2a-rs port is `violation` only because of the `other` words. (E) words are
  harness artefacts: the order in which two streams end differs because their End items come from two processes (in
  the three 1-event words, End(2) from `handler`, port.rs:239, a stream opened after `finish` that waits for a next
  execution; Item/End(1) from `active`, port.rs:175). Alternative (not done): emit every End from one process.
  (T) a2a-rs answers a subscribe whose registered
  execution already published the terminal event with the terminal Task as the stream's only item (h:543-548), where
  the spec (and :282) refuses with UnsupportedOperationError: an AT-02-side observation, not an AT-09 loss
  (not independently replayed).
- Twins: the Java and Rust spec exports are equal (both directions conform, all six cells); Rust spec vs Java port
  = Java spec vs Java port; Java spec vs Rust port = Rust spec vs Rust port.
- Non-vacuity: portfix-as-spec vs port (Java) gives the port's loss and dup words; the a2a-rs mutant's losses are
  found by the monitor and the join.
- Why a2a-rs loses nothing: `resubscribe` subscribes the receiver (h:68) before
  the state read (h:69-70); `publish` updates snapshot and sequence and sends under the state write lock
  (h:78-106); the stream drops sequence ≤ the snapshot's (h:552); the registry read lock (h:163-175) keeps `finish`
  out. The mutant reverses exactly the first order (port.rs `swap`). This is a bounded result for this scenario,
  not a universal zero-loss claim.

Raw outputs: `campaign-java.sh` and `campaign-rust.sh` write the counts and exports (`count-*.out`);
`scripts/join-all.sh` and `scripts/join-rust.sh` write the joins (`.out`, `--residual-out` `.res`) and their
classifications (`.cls`).
