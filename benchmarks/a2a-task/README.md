# a2a-task: one A2A task, one stream, a cancel racing completion

**Family:** case study (A2A, Agent2Agent protocol). **Sources (pins):** specification
a2aproject/A2A `5f931b8a25fe66789f987ec4a55fc16ee9fe41ee` (docs/specification.md, specification/a2a.proto,
docs/topics/life-of-a-task.md, docs/topics/streaming-and-async.md); Java core a2aproject/a2a-java
`f40664f85f61d232fc794dfe9b7cdc8557bcd7b8`; Rust core a2aproject/a2a-rs `700a6a28eb001f6fc32bc9446078ff87bdd18c6c`.
Fixed rewrites: the same cores with the patches proposed upstream applied: for a2a-rs, task-first stream and
message-stream close (built on `e9b00bc`, whose `handler.rs` equals `700a6a2`'s, and rebased onto `e7d507b` on 2026-11-24 without a change in the modelled behaviour); for a2a-java, task-first stream
(built on `586fdd5`, equivalent to `f40664f` under the model's abstraction). The results below were measured with
TraceForge `387e30d` (feat/conformance) and JMC `5ad3c7b4`. Each rewrite cites its source lines in its header and
comments.

## Programs

| Program | Where | Source |
|---|---|---|
| spec | `rust/src/spec.rs` | the A2A specification text only |
| impl (Rust) | `rust/src/imp.rs` | a2a-rs server core |
| implf (Rust) | `rust/src/imp_fixed.rs` | a2a-rs server core with both fixes |
| impl (Java) | `java/bench/a2a_task/A2ATask.java` | a2a-java server core |
| impl (Java, fixed) | `java/bench/a2a_task/A2ATaskFixed.java` | a2a-java server core with the fix |
| impl (Java, subscribe fix) | `java/bench/a2a_task/A2ATaskFixed2.java` | `A2ATaskFixed` with the subscribe-window fix (experiment 4) |
| mutant1-4 | `rust/src/mutants.rs` | deliberately wrong servers, run on the impl side |

Every program is one sequential Must process per node, handling each received message atomically; a step ends at
every external wait. All Rust programs share `rust/src/msgs.rs` (the vocabulary) and `rust/src/env.rs` (client,
executor, launcher); the Java twin mirrors `msgs.rs` field for field.

## Roles and observation

- `client` (observed): `SendStream{1}`; stream items of request 1 until `Status{1,t1,Working,false}` (a `TaskItem`
  before it is consumed); `Cancel{2,t1}`; receive until both an answer with req 2 and `StreamClose{1}`; `Get{3,t1}` and
  its answer; with `recancel`, `Cancel{4,t1}` and its answer; last, `Shutdown` to the server.
- `server` (observed): the program under test. It spawns `exec` and `client`. After the client's `Shutdown`, once
  every `CancelCb` is answered, it sends `Shutdown` to `exec` and ends.
- `exec` (unobserved, not a daemon): on `Exec`: variant A sends `Submit`, then `Working`; then exec branch (a)
  `Completed` at once, or branch (b) nothing more; on every `CancelCb` exactly one `Canceled`; on `Shutdown` it ends.

No visibility annotations: every send and receive of `client` and `server` is in the exported word, including the
server's traffic with `exec`, in both tools. `rust/src/env.rs` is the reference for the client and the executor, and
the Java twin is identical event for event. Model fifo on every link. No timeouts, push, reconnect, interrupted
states, transport faults or authorization errors.

## Vocabulary (exported spelling)

client → server: `SendStream{req}`, `Cancel{req,task}`, `Get{req,task}`. server → client: `TaskItem{req,task,state}`,
`Status{req,task,state,fin}`, `StreamClose{req}`, `CancelOk{req,task,state}`, `CancelErr{req,code}`,
`GetOk{req,task,state}`, `Err{req,code}`. Hidden: `Exec`, `Submit`, `Working`, `Completed`, `CancelCb`, `Canceled`
(each `{task}`); client → server `Shutdown` (last), server → exec `Shutdown`. `task = "t1"`. States `Submitted`, `Working`, `Completed`, `Canceled`; cancel
code `TaskNotCancelable` (unit variants); `fin` = the state is terminal; an `Err`'s code is exported as `"*"` (the
implementation's own name is kept, unobserved, in `ErrCode`).

## ARGS and variants

`<spec|impl|implf|mutant<n>>,<a|b|n>[,recancel]` (one server) and
`<spec2|impl2|impl2f|spec2g|impl2g|impl2gf>,<a|b|n>[,<split>]` (delegation, below):
- `a` = variant A (the executor's first report is `Submit`), `b` = variant B (`Working` first);
- `n` = the executor is the agent's model as a nondeterministic procedure (`env::call_llm`): a plain Message
  (`Reply`), or a task whose first report is `Submit` or `Working`, then `Completed` at once, or `Working` and then
  `Completed` or nothing more;
- `recancel` = the client also sends `Cancel{4,t1}` after the read (one server only);
- `implf`, `impl2f`, `impl2gf` run the fixed a2a-rs rewrite (`imp_fixed.rs`); the fixed Java rewrite is the class
  `A2ATaskFixed` with the same ARGS;
- `mutant<n>` (n = 1..4) runs a deliberately wrong server on the impl side, with `a` or `b` only.

The spec server emits the Task item itself, so its observations are the same in A and B; a server that relays only
the executor's reports lacks the first item in B.

Commands (`$R` = the release binary `tf_a2a_task`):

```
$R count  spec --model fifo -- spec,a
$R export spec --out <file> --program a2a-task --size a -- spec,a
```

Bad ARGS print the reason and a `usage:` line on stderr and exit 2.

## Completion and blocking

Completed: the client stopped after its answers and `StreamClose{1}`. Blocked: some thread waits forever (only the
spec's refused cancel under exec branch (b) does). Execution counts include hidden interleavings
(e.g. a late `Canceled`), so they are reported per program and not compared; observations are compared.

## Results

Spec, brain03, cores 80-127, TraceForge `387e30d`:

| ARGS | count | exported observations |
|---|---|---|
| `spec,a` | execs=444 blocked=3 | 447 (444 completed, 3 blocked: exec branch (b) with a refused cancel) |
| `spec,b` | execs=444 blocked=3 | 447 |
| `spec,a,recancel` | execs=7023 blocked=3 | 7026 |
| `spec,b,recancel` | execs=7023 blocked=3 | 7026 |

## Delegation (two servers)

ARGS `spec2,<a|b|n>` / `impl2,<a|b|n>`. Roles `client`, `serverA`, `serverB` (visible) and `execA`, `execB`. One
server function runs as two instances; execA is a client of serverB. Wiring and execA's contract are in
`rust/src/env.rs` (`launch2`, `exec_a`). `spec2g`/`impl2g`/`impl2gf` use the gated contract: execA sends its cancel
downstream only after serverB's stream has shown `Status{1,t1,Working,false}`. With `n`, a third field splits the
exploration into parts: `local` (A answers by itself), `deleg` (A delegates), `delegmsg` (A delegates and B answers
with a Message), `delegtask[-<k>[<c>]]` (A delegates and B opens a task; `k` = `s` for `Submit` first or `w` for
`Working` first; `c` = `c` for `Completed` at once or `w` for `Working`, then `Completed` or nothing more).
Spec, brain03, with variant A/B: `spec2,a` execs=363489 blocked=1017, 173400 observations; `spec2,b` execs=229821
blocked=729, 102138 observations.

## Experiment 4: one task, two streams, a cancel (columns A-D)

A third visible role `sub` (a second client; `exec` stays hidden) subscribes to the task of request 1, before, while or
after the first stream is open, and
the spec's sentences about several streams on one task are checked (events broadcast to all active streams in the same
order, closing one stream does not affect the others, the Task object first, the refusals for a missing or terminal
task). Subscribe is two steps in all three programs: `?Subscribe{req,task}` takes the snapshot and answers
`TaskItem{req,task,state}`, then sends `Tap{req}` to itself; a refusal answers `SubErr{req,code}` and sends no `Tap`.
The spec program snapshots the committed state and activates the stream at `?Tap`; the a2a-rs rewrite snapshots the
stored state and attaches at `?Subscribe`, so its `Tap` is inert and window items go out in their publication step;
the a2a-java rewrite loses the items published between its snapshot and its `?Tap`, as the source does. The
vocabulary is `rust/src/msgs.rs` and the harness `rust/src/env.rs`.

ARGS: `<spec|impl|implf>,<a|b|n>,col-<a|b|c|d>[,part-<msg|tasks|taskw>[,done-<yes|no>]]`. Columns: A the subscriber
subscribes after the client's `Go`; B the client disconnects right after `Go`/`NoGo`; C the subscriber disconnects and
re-subscribes (round 2); D the subscriber subscribes at once. `part` splits by the executor's first choice (Message,
Task first, status first), `done` by the completion signal; both are the existing `Fixed` mechanism. On `NoGo` the
subscriber still subscribes with the fixed id `t1`. Every legacy ARGS form keeps its meaning; the old exports are
byte-identical. Spawn: `server` spawns `exec`, `sub`, then `client`; requests
5 and 6 route to `sub`; the server ends after `Shutdown` from the client, `End` from `sub` and every `CancelCb`.

New messages (`msgs.rs`; Java mirrors field for field): `Subscribe{req,task}`, `Disconnect{req}`, `End`, `Tap{req}`
(server to itself; both its send and receive are in the server's word), `SubErr{req,code}` with `SubCode` a unit
variant (`TaskNotFound`, `UnsupportedOperation`, `Other`), `Go{task}`, `NoGo`.

Scripts (`scripts/`, run with `python3 -I`): `classify4.py` labels each uncovered word of a `conf-join --decide` output
with the class of SPEC-DESIGN-4 §1.7 it witnesses, replaying the server word through `sim4.py` (a port of the spec
program's server); `joinfmt4.py` reads the join output; `twin4.py` decomposes a twin join (Rust vs Java) by the spec's
verdict per word; `classify4_test.py` is the unit test.

Reproduce (experiment 4, one cell; from `rust`, `R` the Rust binary, `J` conf-join as in "Joins by hand"; the Java
launcher as in the Java section with the same ARGS string):

```
$R export spec --out spec.jsonl --program a2a-task --size n,col-a,part-tasks,done-no --threads 16 --model fifo -- spec,n,col-a,part-tasks,done-no
$R export impl --out rust.jsonl --program a2a-task --size n,col-a,part-tasks,done-no --threads 16 --model fifo -- implf,n,col-a,part-tasks,done-no
$J --decide spec.jsonl rust.jsonl                      # violation, 144 uncovered (all d-Q3-published)
$J --decide spec.jsonl rust.jsonl > join.out; python3 -I ../scripts/classify4.py join.out classes.json   # the §1.7 classes
```

The spec export of this cell has 1,731,323 observations (57 s on 16 threads, 6 GB); its join took 97 min and 38 GB
with TraceForge 191f521's conf-join and about 4 min with the index fix (TraceForge 7c6a4bb).
The 15 round-1 cells are the three columns a, b, d times the parts msg, tasks/done-yes, tasks/done-no, taskw/done-yes,
taskw/done-no; the Java cells use `A2ATaskFixed:impl,n,col-*,part-*[,done-*]` under `must` with `--split 16 --k 16`.

### The subscribe-window fix (`A2ATaskFixed2`)

`A2ATaskFixed2` is `A2ATaskFixed` with the a2a-java fix for the window above: the server reads the task and taps its
queue while the event bus is paused, so every event is either in the snapshot or reaches the new stream. In the
rewrite, `?Subscribe` attaches the subscriber's stream in the same step as the snapshot, still answers `TaskItem`
and sends `Tap` last, and `?Tap` only ends the pending subscribe (the shape of the a2a-rs rewrite). Only the
subscribe path changes: ARGS forms without a subscriber do not reach it, and the nine of them exported are
byte-identical to `A2ATaskFixed`'s.
Against the spec, all 15 round-1 cells have 0 uncovered words (the window losses and the late taps are gone, no new
class); for example `A2ATaskFixed2:impl,n,col-a,part-tasks,done-no` exports 3,465 lines and its join takes about
4 min and 20 GiB.

## Experiment 5: in-task authorisation (AuthRequired)

ARGS `<spec|implf>,n,<col-a|col-d>,<auth-c0|auth-c1|auth-all>[,cancel-auth],part-taskw,done-no[,rep-1]`: the executor
reports `AuthRequired` and asks a hidden authority for a credential (`c0`: none, `c1`/`c2`: granted); `cancel-auth`
lets the client cancel while the task waits for it; `rep-1` reports one spontaneous `Working` before `AuthRequired`
instead of two (reduced coverage; the full cells are too large to export). The Java rewrites `A2ATaskFixed` and
`A2ATaskFixed2` take the same fields (`impl,…`).

Results (the rep-1 cells `c0`, `c1`, `ca` and `col-d`; `conf-join --merge --decide`, each uncovered word classified by
`scripts/classify5.py`):
- `A2ATaskFixed2` conforms in all four cells;
- `A2ATaskFixed` violates in all four, every uncovered word its subscribe-window loss (`e4:v-window`);
- `implf` (a2a-rs): every uncovered word is excused (the auth predicates, or the experiment-4 `Err` ending), except
  54 words each in `c0` and `col-d`, labelled `l-R4-final-task` (a stream closed right after its final Task item).

### Experiment 5: classification (`scripts/classify5.py`)

Words: `ws` is an uncovered rewrite observation's server word, `wc` its client word.

**Switches** of the specification program, all on: O1, the executor's `AuthRequired` status item is optional; O2,
`ExecDone` is a release point for deferred tails; O4, a cancel may be refused also at `AuthRequired`.

**Transitions** (`scripts/sim5.py` replays them): T2A/T2A′, the executor's `AuthRequired` report from Submitted or
Working; TX, `ExecDone` (once, auth scenarios only, no output of its own); T2W, `Working` again from `AuthRequired`;
T3b/T3c, `Completed`/`Reply` from `AuthRequired`; T4b, the cancel options (including the refusal at `AuthRequired`);
T7, the server also waits for `ExecDone` before it ends.

**Definitions.**
- An *AuthRequired item on r* is a send `Status{r,t1,AuthRequired,false}`, or, for r in 5/6, the snapshot
  `TaskItem{r,t1,AuthRequired}` sent in the `?Subscribe{r}` step.
- An *early close of r at (i, j)* is an AuthRequired item on r at position i of `ws` and a send `StreamClose{r}` at j > i
  such that:
  1. no send on r lies strictly between i and j;
  2. j is in i's step or a later one, and the state committed after the receive of j's step is `AuthRequired` (so a
     close inside a `?W3`, committing `?C` or cancel-commit step is not one);
  3. no send on r follows j.
- *spec⁺* is the specification program with one extra transition: after a step whose committed state is `AuthRequired`,
  if stream 1 has carried an AuthRequired item and nothing after it, the server may close stream 1, which is then owed
  nothing. *spec⁺⁺* allows the same on every stream (for 5 and 6 also right after the snapshot in `?Subscribe{r}`).
- A *covered prefix* is a prefix of the server word of an execution of the spec export.

**Predicates.**
- (b) holds iff:
  1. `ws` has an early close of stream 1 at (i, j), i the first AuthRequired item on stream 1;
  2. `ws[..i]` is a covered prefix;
  3. no send on stream 1 follows j;
  4. `ws` is a word of spec⁺ whose extra transition is taken at j only;
  5. `wc` is consistent: `?Status{1,…,AuthRequired,false}` then `?StreamClose{1}`, then `!Get{3}`, `?GetOk{3}` and
     `!Shutdown`.
- (b′) holds iff `ws` has an early close, `ws[..i]` is covered for the first one, and `ws` is a word of spec⁺⁺ in which
  every extra close is an early close of its own stream.

**Notes (never an excuse).** The experiment-4 *TT placement*: a snapshot first sent in the `?Tap{r}` step and then
closed (`d-TT-placement` or `d-TT-snapshot-instant`, with `n-early-close-after-TT`).

**Verdict rule.** Every residual gets exactly one verdict:
- `verdict-excused-auth`: (b) or (b′) holds (labels `R2-b`, `R2-bp`);
- `verdict-excused-e4`: otherwise every experiment-4 label (classify4.py's classes, prefixed `e4:`) is a `d-…`
  difference or a named blocked kind (K1, K2, or `Ma` with `d-Ma`);
- `verdict-finding`: anything else.

**Label `l-R4-final-task`** (a hit of the specification's labelled restriction R4, not a verdict): a stream r gets a
`TaskItem{r,…}` that is not its first item, then `StreamClose{r}`, with no send on r between (a final Task snapshot
before the close). The protocol text is ambiguous here (it allows "a final Task snapshot before closing" for HTTP+JSON,
against the closed list of stream contents), so the label marks the residual and leaves its verdict as it is.

**Blocked kinds.** K1: with credential branch c0 and no effective cancel, stream 1 stays open (client, sub, server,
executor and authority wait). K2: a terminal state's deferred tail that every later release point keeps. No other
blocked kind occurs in the auth cells.

**Limits.** The predicates excuse a close; they never demand one, and they apply to rewrite ⊆ spec only.

**Hand counts** (exact, on two slices): R1 (cell `c0`, server words with no `Status{_,t1,Working,false}`): 79 blocked
server words at rep-1 (127 at full size), 2 client and 5 sub words; R2 (cell `ca`, no `Working` and no `AuthRequired`
published, `StreamClose{1}` sent in the `?Completed` step): 5 940 completed server words at rep-1 (8 616 at full size),
2 client and 7 sub words.


## Experiment 6: a cancel between turns with two parked subscriptions (S:668)

One cell, ARGS `<spec|implf>,n,col-a,auth-c0,part-tasks,done-no,rep-0,cancel-between,sub-2[,fix668|,union]`:
- **Roles:** visible `client`, `server`, `sub` (stream 5) and `sub6` (stream 6); `exec` stays hidden.
- **Run:** both subscriptions attach at `AuthRequired`. G6, a hidden latch built from invisible messages, lets the
  client's single `Cancel` go only after the server has consumed both `Tap`s. `sub` ends with `End`, `sub6` with
  `SubEnd{6}`, and the server shuts down after both.
- **Refusals:** `cancel-between` (and so M22-E6, the supplied-cancel-event debt) is refused outside this exact cell.

Variants:
- `implf`: the a2a-rs port.
- `fix668`: the port with the D3a fix (the cancel reaches every parked subscription).
- `union`: the spec's labelled acceptance union (the experiment-5 spec⁺ early close of stream 1, R4 final snapshots; never
  the core program).

Conformance tests and their expected verdicts (`conf-join --merge --decide SPEC IMPL`):

| spec | impl | expected |
|---|---|---|
| `spec,…,sub-2` | `implf,…,sub-2` | violation: every uncovered word classified `s668-r` (a parked stream gets `TaskItem(Canceled)` and its close without `Status{r,t1,Canceled,true}`; `scripts/classify6.py`) |
| `spec,…,sub-2,union` | `implf,…,sub-2,fix668` | conforms (not run: the union export exceeds 400 M executions) |
| `spec,…,sub-2` | the a2a-java export of the same ARGS (`impl,…`) | conforms (Java routes the cancel through the task's queue and bus) |

The R6-1 slices of the spec export (distinct words per role):
- core: 30 240 server / 3 client / 1 sub / 1 sub6 (measured on the core spec export);
- the fixed path: 1 440 / 1 / 1 / 1 (the design's prediction; not measured on the spec, whose union export exceeds
  400 M executions).

The `fix668` implf export alone gives 1 440 / 1 / 1 / 1, all done (`scripts/slice6.py EXPORT fixed`).

### Experiment 6: classification (`scripts/classify6.py`)

The cell: both subscriptions attach while the task is `AuthRequired`; G6 lets the client's `Cancel` go only after the
server has consumed both `Tap`s. `?X` is the server's receive of the executor's `Canceled` report.

**Debt (M22-E6).** Every stream active at `?X` (opened and not yet closed before the step's first send), stream 1
included, owes `Xr = Status{r,t1,Canceled,true}`; only that status discharges the debt, a snapshot does not.

**Labels.**
- `s668-r`: stream r owed `Xr`, got `TaskItem{r,t1,Canceled}` and `StreamClose{r}` without it, while another stream
  was active at `?X` (the protocol's broadcast rule, S:668);
- `sd5b-early-close-1`: stream 1 closed directly after its AuthRequired status while the task is still `AuthRequired`
  (the experiment-5 (b) reading);
- `r4-final-task-r`: R4's optional final snapshot on r, only after `Xr` or where r owed none;
- `owed-snapshot-only-r`: r owed `Xr` and closed with a snapshot only, no other stream active.

**Verdict** (one): `finding-s668` if any `s668-r`; else `reading` for `sd5b-early-close-1` or an R4 label; else
`unclassified` (also whenever `owed-snapshot-only-r` is present).


## Joins by hand

From `benchmarks/a2a-task/rust`, after `cargo build --release` there and
`(cd ../../../traceforge && cargo build --release -p traceforge --bin conf-join)`:

```
B=target/release/tf_a2a_task; J=../../../traceforge/target/release/conf-join
$B export spec --out spec.jsonl --model fifo -- spec,n
$B export impl --out rust.jsonl --model fifo -- impl,n
$J --decide spec.jsonl rust.jsonl
```

The Java rewrites export with JMC's `MpLauncher` (class `bench.a2a_task.A2ATask:impl,n` or
`bench.a2a_task.A2ATaskFixed:impl,n`, mode `must`). The join's `uncovered` line counts the words of the second file
that the first does not contain (`count` reports executions, which can exceed the number of distinct words).
Uncovered / all words of the implementation, against the spec:

| Cell | Java | Java fixed | Rust | Rust fixed |
|---|---|---|---|---|
| one server `n` | 11/18 | 0/18 | 10/16 | 1/16 |
| one server `n,recancel` | 11/18 | 0/18 | 10/16 | 1/16 |
| delegation `n,delegmsg` | 0/3 | 0/3 | 4/5 | 2/3 |

`daavar.toml` lists every cell and direction for `bin/daavar check` (scenarios `one`, `deleg`, `gated`).

## Upstream

The findings of this benchmark were reported to the A2A projects on 2026-11-22 (experiment 6 on 2026-12-04), each
with the reproduction commands above:

| Finding | Issue | Pull request |
|---|---|---|
| Streaming send begins with a status event instead of the Task (a2a-java) | [a2a-java#1352](https://github.com/a2aproject/a2a-java/issues/1352) | [a2a-java#1353](https://github.com/a2aproject/a2a-java/pull/1353), merged 2026-11-24 (commit `369ee867`) |
| Streaming send begins with a status event instead of the Task (a2a-rs) | [a2a-rs#585](https://github.com/a2aproject/a2a-rs/issues/585) | [a2a-rs#587](https://github.com/a2aproject/a2a-rs/pull/587), merged 2026-11-27 (commit `80dce6d7`) |
| A Message answer is followed by a Canceled status and the task is retained (a2a-rs) | [a2a-rs#586](https://github.com/a2aproject/a2a-rs/issues/586) | [a2a-rs#588](https://github.com/a2aproject/a2a-rs/pull/588), merged 2026-11-25 (commit `74ebd92c`) |
| Neither server core begins the stream with the Task; who carries that requirement | [A2A#2494](https://github.com/a2aproject/A2A/issues/2494) | [A2A#2503](https://github.com/a2aproject/A2A/pull/2503) (test) |
| When a cancellation takes effect | [A2A#2495](https://github.com/a2aproject/A2A/issues/2495) | [A2A#2501](https://github.com/a2aproject/A2A/pull/2501) |
| Ending a task stream with an error after an accepted cancel | [A2A#2496](https://github.com/a2aproject/A2A/issues/2496) | awaiting the maintainers' choice |
| From when a task id is valid | [A2A#2497](https://github.com/a2aproject/A2A/issues/2497) | [A2A#2502](https://github.com/a2aproject/A2A/pull/2502) |
| A task kept after a Message answer ("no task tracking") | [A2A#2498](https://github.com/a2aproject/A2A/issues/2498) | awaiting the maintainers' choice |
| A cancel between turns does not broadcast the Canceled status to the open subscriptions (a2a-rs, experiment 6) | [a2a-rs#617](https://github.com/a2aproject/a2a-rs/issues/617) | [a2a-rs#618](https://github.com/a2aproject/a2a-rs/pull/618), merged 2026-12-06 (commit `45cee033`) |

The two a2a-rs pull requests, #587 and #588, were rebased onto upstream main `e7d507b`. The `fork tf:N` citations
in `rust/src/imp_fixed.rs` are lines of the rebased task-first patch; a re-check of both Rust rewrites against
`e7d507b` and the rebased patches found no modelled word changed.
