# security-pilot / P3 / AB-11: no timeout from interrupted states (model only)

**Catalogue AB-11** (A2ABreak finding #11). Clause: A2A v1.0.0 §4.1.3 (TaskState): INPUT_REQUIRED "Indicates that the
agent requires additional user input to proceed. This is an interrupted state." Our reading, kept apart from the cells:
the finding's premise quotes a sentence that we did not find in the 12 tags of the A2A repository inspected, and none
of them requires a timeout of an interrupted state.

Step 0 (by reading): neither SDK expires interrupted tasks.
- a2a-java 369ee867: EventConsumer.java:156-161, 168, 210-213 keep a stream open while the task is interrupted, with no
  bound; no scheduler in server-common or extras main sources; the JPA store's grace period
  (JpaDatabaseTaskStore.java:246-247) applies to finalized tasks.
- a2a-rs 7b6de5d: an SSE keep-alive (`a2a-server/src/sse.rs:15`) and a configurable push HTTP timeout
  (`a2a-server/src/push/sender.rs:21`, `:66`) exist, both also on upstream main b874531; neither expires an interrupted
  task. Other uses of time in `a2a-server/src` are in handler.rs's test module (from :1563).

So the cells are our hypothetical model of a proposed mitigation: a server timeout that reads INPUT_REQUIRED and writes
FAILED, against a late answer that reads INPUT_REQUIRED and writes WORKING.

## Program

`java/bench/p3/ab11/Ab11.java` (package `bench.p3.ab11`, our hypothetical model): store (the only notifier), client
(`never` answers, or one `answer`), answer handler (read INPUT_REQUIRED, write WORKING, then reply), timer (the bound),
timeout handler (read INPUT_REQUIRED, write FAILED), monitor. Forms: `none` (no timeout), `timeout` (the proposed
mitigation, read then write), `cas` (our fix: compare-and-set). Properties: `bound` = a reaction postcondition (once the
server finished its reaction to the bound, the task is not interrupted or an answer is pending; no deadline or liveness
claim: the model has no time), client `never`; `race` = the answer and the timeout do not both commit, client `answer`.
ARGS `<none|timeout|cas>,<never|answer>,<seq|conc>,<plain|bound|race>`.

## Commands (JMC a5417bac, must, P2P; conf-join of TraceForge 9296694)

```
JMCDIR=<jmc with cp.txt> OUT=<classes> ./run-java.sh build
./run-java.sh cells <out>                                     # <out>/jmc.tsv (with stop_reason)
RETSV=<old jmc.tsv> ./run-java.sh cells <dir with the logs>   # rebuild the tsv from recorded logs, no engine run
conf-join --decide java-cas-answer-<sched>.jsonl java-timeout-answer-<sched>.jsonl
```

Records in `results/`: `jmc.tsv` (every run `stop_reason` exhausted; `assert_fail` NA for exports), `race-split.tsv`,
`joins.tsv`, `src.md5` (sources as measured; run-java.sh changed afterwards in its tsv columns only).

## Results (N of M model executions)

| form | bound, never | race, answer, seq | race, answer, conc |
|---|---|---|---|
| none | **2 of 2** | 0 of 2 | 0 of 4 |
| timeout | 0 of 4 | 0 of 3 | **12 of 18** |
| cas | 0 of 3 | 0 of 3 | 0 of 6 |

The 12 violating timeout executions split 6 and 6 (`results/race-split.tsv`): in 6 the timeout's FAILED is written
last (the task fails after the answer committed); in 6 the answer's WORKING is written last (the answer is applied to
a task already FAILED). cas: 0 of 6.

Joins (client visible; cas as reference): timeout conforms in both schedules, 0 uncovered words. Both forms have the
client words Answer, Accepted and Answer, Rejected; the 12 violating executions carry Answer, Accepted. The reply to
the answer does not show the race, and the model's client does not read the task afterwards; a client that read the
task again would see it.

Reading: in form `none` the `bound` check fails by construction, since nothing writes the state: with a counterparty
that never answers, the task stays interrupted (a reaction postcondition, not a deadline or liveness result). The
proposed timeout satisfies the postcondition and opens the race above; compare-and-set on INPUT_REQUIRED removes it in
the model. No SDK has the timeout.
