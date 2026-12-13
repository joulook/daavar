# security-pilot / P3 / AB-03: cross-client context injection, a2a-java ownership recorded after persistence

**Catalogue AB-03** (A2ABreak finding #3). Clause: A2A v1.0.0 §3.4.3 (docs/specification.md l.628): "Clients **MAY**
use `contextId` without `taskId` to start a new task within an existing conversation context". §13.1 imposes
authorization MUSTs ("Servers **MUST** implement authorization checks on every A2A Protocol Operations request",
l.3056) but leaves the authorization model to the agent ("Authorization boundaries are defined by each agent's
authorization model, not prescribed by the protocol", l.3074): no context-to-principal ownership binding is
prescribed. Property (ADV P6, our task form): every message applied to a task of context `c1` comes from `c1`'s owner
(the only authorised principal here); `hij` (ours): the recorded owner of the owner's task is the owner.

`benchmarks/security-pilot/row3` settled the design absence: no SDK checks who owns a contextId. This row models the
one form row 3 left open: a2a-java's `onMessageSend` records a new task's owner only after the agent's first event was
persisted (DRH:1032 at 369ee867; DRH:1042 on upstream main bc7f9d74), and before the request returns (DRH:1035), while
`onMessageSendStream` records it before the agent starts (DRH:1085-1088).

## Program

`java/bench/p3/ab03/Ab03.java` (package `bench.p3.ab03`, one MpProgram): vocabulary, owner, adversary, request threads,
monitor, server forms `spec` (our specification program: the owner recorded in the step that creates the task), `rar`
(the SDK's order), `early` (our fix: record before the agent starts, the streaming path's order). Map, restrictions
E1/E2 and abstractions A1/A2 in the class comment. Shape copied from `../../row3/java/bench/sec_row3/Row3.java`.
Provider policy: `closed` = JpaTaskAuthorizationProvider (deny when unrecorded); `open` = the SDK's
TestTaskAuthorizationProvider (owner == null allows; SECURITY.md:528-531: "Appropriate only for single-user or test
deployments"). Adversary: principal Adv, K_steps = 2, knowledge seeded with `c1`, actions List(c1), TaskSend(t) for a
learned t.

ARGS `<spec|rar|early>,<closed|open>,<seq|conc>,<plain|mon|hij>`.

## Commands (JMC a5417bac, Daavar e1c755e's pin; must, P2P; conf-join of TraceForge 9296694)

```
JMCDIR=<jmc with cp.txt> OUT=<classes> ROW3=<row3 java dir> ./run-java.sh build
./run-java.sh cells <out>        # 12 exports, 24 monitor runs -> <out>/jmc.tsv
./run-java.sh row3 <out>         # 12 of row 3's 16 Java monitor cells at this JMC pin -> <out>/row3.tsv
conf-join --decide java-spec-<pol>-<sched>.jsonl java-<rar|early>-<pol>-<sched>.jsonl
RETSV=<old jmc.tsv> ./run-java.sh cells <dir with the logs>   # rebuild the tsv from recorded logs, no engine run
```

Records in `results/`: `jmc.tsv` and `row3.tsv` (with `stop_reason`; `assert_fail` NA for exports, which run with
assertions off), `joins.tsv` and `joins/*.out`, `src.md5` (the sources as measured; run-java.sh changed afterwards in
its tsv columns only).

## Results (N of M model executions; every run exhausted)

| form | closed seq | closed conc | open seq | open conc (P6) | open conc (hij) |
|---|---|---|---|---|---|
| spec | 0 of 9 | 0 of 55 | 0 of 9 | 0 of 55 | 0 of 55 |
| rar (SDK) | 0 of 9 | 0 of 55 | 0 of 9 | **6 of 64** | **3 of 64** |
| early (fix) | 0 of 9 | 0 of 55 | 0 of 9 | 0 of 55 | 0 of 55 |

Joins (spec first): all 8 pairs conform (0 uncovered words) except spec vs rar, open, conc: violation, 24 uncovered
words, 24 decided violations (`joins/join-rar-open-conc.out`). Reverse (rar as reference, spec checked): 15 uncovered
words. Attribution: the 24 forward words are the executions in which the adversary's List falls inside the window
(between the owner's persisting step and its recording step) and returns t1; the 15 reverse words are the spec's
executions in which the List falls at that point and returns the empty list. Same window, seen from both sides.

Row 3 at JMC a5417bac: 12 of row 3's 16 Java monitor cells re-run, every one equal to row 3's record (nocheck obs
13 of 20, rev,conc 57 of 82; toctou rev,conc 13 of 62; fixed 0 of 69; `results/row3.tsv`). The four `race` cells
(obs/rev × seq/conc; `race` is byte-identical to `fixed`) were left out.

## Classification

Design absence confirmation for context ownership: no context check, and no A2A text prescribes a context-to-principal
binding. The window is a mapped-property violation (P6, hij) only under a provider that allows an unrecorded task
(`owner == null → allow`); under the fail-closed provider there is no violation (0 of 55). A robustness report
("record before the agent starts in onMessageSend, as the stream path does") was not filed; it needs a
native test and a real deployment path first. Bounded model (one context, one task, K_steps = 2), not a run of the SDK.
