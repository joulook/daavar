# mcp-cancel: two MCP tool calls over stdio, a cancel racing completion

**Family:** case study (MCP, Model Context Protocol). **Sources (pins):** specification
modelcontextprotocol/modelcontextprotocol `d4b317231161ee96d3eefb2448bda4230c76f4c6`, revision 2026-07-28
(docs/specification/2026-07-28/basic/transports/stdio.mdx, basic/patterns/cancellation.mdx,
basic/patterns/progress.mdx, basic/index.mdx, schema/2026-07-28/schema.ts); Rust core modelcontextprotocol/rust-sdk
`165f8fd514afb8f6d1be3e86260ee9abfce58541` (rmcp); Java core modelcontextprotocol/java-sdk
`779893c0706b01ad565e8768b4a1dbe4367eb058` (modern stack). Fixed rewrites: the same cores with the patches proposed
upstream applied: for rmcp, the fix as merged upstream: modelcontextprotocol/rust-sdk main
`50fc08ad8bc3f15744431720cd959efc6a08390e` (PR #1549, issue #1548; the squash of the pull request's head `bb35e30`,
same tree), whose progress gates are per request; the fix was first rewritten from the fork commit
`7d6c30ed332fd99953ebccdb7469e41d6ecd9cf8` (github.com/joulook/rust-sdk, on upstream main `86c65108`); for java-sdk,
the fix commit
`69e6cd1e8fa3031b7c478782ed30afc051372a58` in github.com/joulook/java-sdk (on upstream main `779893c0`, the pin).

**Tools:** TraceForge `387e30d` (feat/conformance), JMC `5ad3c7b4`. Each rewrite cites its source lines in its
header and comments; `rust/src/spec.rs` cites the specification text it follows.

## Programs

| Program | Where | Source |
|---|---|---|
| spec | `rust/src/spec.rs` | the MCP specification text only |
| spec-nom10 | `rust/src/spec.rs` with `nom10` | spec with its flush restriction SD-M10 lifted (Vocabulary); the reference for the threaded models |
| impl (Rust) | `rust/src/imp.rs` | rmcp server core |
| implf (Rust) | `rust/src/imp_fixed.rs` | rmcp server core with the merged fix (rust-sdk main `50fc08a`): one progress gate per request |
| implf0 (Rust) | `rust/src/imp_fixed.rs` | the same core with one progress gate per token, as in the pull request before its review (`a1f35db`) |
| implfo (Rust) | `rust/src/imp_fixed.rs` | `implf` with the stdio write path of rust-sdk main `50fc08a` at byte level (frame cell) |
| implff (Rust) | `rust/src/imp_fixed.rs` | the same with the follow-up fix `15435aa` (`close()` flushes an abandoned frame) |
| implso (Rust) | `rust/src/imp_fixed.rs` | `implf` with rmcp's `SinkStreamTransport` (rust-sdk main `2d77786`) over a `FramedWrite` sink, at byte level (frame cell) |
| implsf (Rust) | `rust/src/imp_fixed.rs` | the same with the follow-up fix `0b48ab7` (`close()` flushes the sink) |
| impl (Java) | `java/bench/mcp_cancel/McpCancel.java` | java-sdk server core |
| impl (Java, fixed) | `java/bench/mcp_cancel/McpCancelFixed.java` | java-sdk server core at the fix commit `69e6cd1e` (github.com/joulook/java-sdk) |
| mutant1-3 | `rust/src/spec.rs` with `mutant > 0`, run on the impl side | deliberately wrong variants of spec |

Every program is one sequential Must process per node, handling each received message atomically. All Rust programs
share `rust/src/msgs.rs` (the vocabulary) and `rust/src/env.rs` (client, both handlers, launcher). The Java twin
mirrors both field for field and event for event.

A cancel is received at its identification: the receive of `Cancelled{r}` is the point where the server has the parsed
notification and starts handling it (rmcp: the serve loop's `select!` arm taking it; java-sdk: the entry into
`handleCancel`, `StdioMcpTransport.java:219` at the baseline pin), not the read of its line. In the Java baseline the
validation and remove that follow the entry, and the flag, are later steps; in the fixed rewrite the receive step also
publishes the cancelled id (the SDK's first shared action); in the first design of the fix (68abe8da) the removal
and flag then followed under a lock, in the final fix (69e6cd1e, the one `McpCancelFixed.java` models) each request is
settled ANSWERED or CANCELLED by one compare-and-set, with no lock. The Java baseline was first measured with the receipt at
the read of the line (`readLine`); those numbers are kept in the study record. The revised baseline has the same
words in every measured pair; only its execution counts differ.

## Roles and observation

- `client` (observed):
  - sends `Call{1,"t1"}` and `Call{2,"t2"}`;
  - on the first `Progress{"t1",_}`, sends `Cancelled{1}` if request 1 has no response yet;
  - receives until request 2 has a response and request 1 has a response or the cancel;
  - then sends `Shutdown` to the server. Nothing for request 1 is awaited after the cancel.
- `server` (observed): the program under test. It spawns `handler1`, `handler2` and `client`. On `Shutdown` it sends
  `Shutdown` to both handlers, writes nothing else, and ends.
- `handler1` (r1) and `handler2` (r2), unobserved, not daemons. On `Work{r,t}` a handler sends `Prog{r,t,1}`, then one
  of:
  - (a) `Done{r}`;
  - (b) `Prog{r,t,2}` and `Done{r}`;
  - (c), handler1 only: nothing more.

  `Stop` does nothing. A handler ends on `Shutdown`.

No visibility annotations: every send and receive of `client` and `server` is in the exported word, including the
server's traffic with the handlers. No non-blocking receives. Model fifo on every link. Messages may be left unread
at the end. "Sent" means written to the client; the spec server queues per request and flushes nondeterministically
after each step (`rust/src/spec.rs`, header).

The flush has one restriction. An item may stay queued across a step only when another message to the server is
certain to arrive; nothing waits past an uncertain receive. Without a non-blocking receive, this is what makes every
execution terminate.

## Vocabulary (exported spelling `{"t":tag,"f":[fields in order]}`)

client → server: `Call{req,token}`, `Cancelled{req}`, `Shutdown`.
server → client: `Progress{token,value}`, `Result{req}`, `Error{req,code}`. An `Error`'s code is exported as `"*"`;
no path produces an `Error`.
handler → server: `Prog{req,token,value}`, `Done{req}`.
server → handler: `Work{req,token}`, `Stop{req}`, `Shutdown`.

Values: `req` ∈ {1,2}, `token` ∈ {"t1","t2"}, `value` ∈ {1,2}.

SD-M10 is the spec program's flush restriction (Roles and observation; `spec.rs` header, `Server::certain`): an item
may stay queued across a receive only when that receive is certain to come. It is a property of the program, needed
so that every spec execution terminates, not of the specification text. `spec-nom10` is the same program with
SD-M10 lifted (`certain()` always true; nothing else changes): a flush may stop with items queued before any
receive, so a spec execution may also block with an item never written. Lifting it only adds spec observations
(aa: 12 040 → 138 910 under S0; study log `thr-nom10.out`). The hand joins keep the committed spec, the smaller and stricter reference: the Rust hand rewrites flush under the
same restriction (`imp.rs:42-44`, `imp_fixed.rs:69-71`), and every hand result in this README was measured against it. The threaded models
have a writer that runs independently of the serve loop's receives, so an item may stay queued across any receive;
against the committed spec most of their uncovered observations are rejected by SD-M10 alone (for `impltf` aa under
S1, all 1 517), which is not a defect of the SDK. Their joins therefore use `spec-nom10`, with the size label
`spec_<pair>_nom10`.

## ARGS

`<spec|spec-nom10|impl|implf|implf0|implt|impltf|impltp|impltfp|mutant1|mutant2|mutant3>[,<h1><h2>]`:
- `<h1>` ∈ `a b c x` is handler1's branch; `<h2>` ∈ `a b x` is handler2's;
- `x` = nondeterministic; the default is `xx`.
- an optional third field selects the spec's reading of the cancellation rule: `s0` strict (the default), `s1`
  (sent = handed to the writer), `s2` (a request completed before the cancel is exempt), `s3` (both);
- an optional fourth field `c2` lets the client also cancel request 2 (Rust only; `implf` was not measured with it),
  or `ru` selects the token-reuse client (`spec`, `implf`, `implf0` only; see "Token reuse"), or `frA`, `frC`, `frD`,
  `frE` the byte-level frame cell (`spec`, `implfo`, `implff`, `implso`, `implsf` only; see "Byte-level frame cell");
- `spec-nom10` takes the spec's fields (pair, reading, `c2`) and is refused on the impl side (exit 2);
- `implf` runs the fixed rmcp rewrite (`imp_fixed.rs`); the fixed Java rewrite is the class `McpCancelFixed` with
  McpCancel's ARGS (`impl[,<h1><h2>]`).

The mutants:
- 1: a `Result{1}` after the cancel was received;
- 2: decreasing progress (value 1 held and written after value 2);
- 3: `Result{2}` dropped when request 1 was cancelled.

```
$R count  spec --model fifo -- spec,xx
$R export spec --out <file> --program mcp-cancel --size spec_xx --model fifo -- spec,xx
$R export impl --out <file> --program mcp-cancel --size mutant1_xx --model fifo -- mutant1,xx
```

## Completion and blocking

An execution is completed when the client has sent `Shutdown` and all four threads have ended. It is blocked when the
client waits forever. In the spec program that happens only with handler1 in (c) and its first progress dropped: the
client never cancels, and no response for request 1 comes.

`daavar.toml` lists every cell and direction for `bin/daavar check` (scenarios `pairs`, `pairs-c2`).

## Joins by hand

From `benchmarks/mcp-cancel/rust`, after `cargo build --release` there and
`(cd ../../../traceforge && cargo build --release -p traceforge --bin conf-join)`:

```
B=target/release/tf_mcp_cancel; J=../../../traceforge/target/release/conf-join
$B export spec --out spec.jsonl --model fifo -- spec,aa,s2
$B export impl --out rust.jsonl --model fifo -- impl,aa
$B export impl --out rustf.jsonl --model fifo -- implf,aa
$J --decide spec.jsonl rust.jsonl
$J --decide spec.jsonl rustf.jsonl
```

The Java rewrites export with JMC's `MpLauncher` (class `bench.mcp_cancel.McpCancel:impl,aa` or
`bench.mcp_cancel.McpCancelFixed:impl,aa`, mode `must`). The join's `uncovered` line counts the words of the second
file that the first does not contain. The tables give, per handler-branch pair, the implementation's words and its
uncovered words against the spec under each reading, before (baseline rewrite) → after (fixed rewrite). Under S0 the
uncovered words are split as T1/T2/T3 by the late write of request 1 they contain (the strongest tier counts):

- T1, the item was produced after the cancel (its `?Prog{1,…}` or `?Done{1}` follows `?Cancelled{1}`);
- T2, it was produced before the cancel and written after it, with request 1 still in progress;
- T3, `?Done{1}` came before `?Cancelled{1}`.

Rust (rmcp):

| Pair | words | S0 (T1/T2/T3) | S1 | S2 | S3 |
|---|---|---|---|---|---|
| aa | 850 → 693 | 302 = 123/78/101 → 101 = 0/0/101 | 123 → 0 | 201 → 0 | 123 → 0 |
| ab | 2 840 → 2 287 | 1 138 = 389/286/463 → 463 = 0/0/463 | 389 → 0 | 675 → 0 | 389 → 0 |
| ba | 3 363 → 2 328 | 1 613 = 944/420/249 → 249 = 0/0/249 | 944 → 0 | 1 364 → 0 | 944 → 0 |
| bb | 13 638 → 9 177 | 6 977 = 3 715/1 884/1 378 → 1 378 = 0/0/1 378 | not run | not run | not run |
| ca | 241 → 152 | 85 = 55/30/0 → 0 | 55 → 0 | 85 → 0 | 55 → 0 |
| cb | 641 → 362 | 265 = 161/104/0 → 0 | 161 → 0 | 265 → 0 | 161 → 0 |
| xx | 19 872 → 14 038 | 9 671 = 4 946/2 534/2 191 → 2 191 = 0/0/2 191 | not run | not run | not run |

Java (java-sdk; before = the revised baseline, whose words equal the first baseline's; after = the rewrite of the
**first design** of the fix, 68abe8da, rev 11 of the rewrite; the final fix 69e6cd1e is re-checked below):

| Pair | words | S0 (T1/T2/T3) | S1 | S2 | S3 |
|---|---|---|---|---|---|
| aa | 7 934 → 4 267 | 4 844 = 3 411/710/723 → 1 219 = 0/656/563 | 3 411 → 0 | 4 121 → 656 | 3 411 → 0 |
| ab | 66 467 → 31 134 | 42 887 = 30 311/5 534/7 042 → 8 412 = 0/4 680/3 732 | 30 311 → 0 | 35 845 → 4 680 | 30 311 → 0 |
| ba | 64 200 → 30 314 | 47 453 = 32 663/9 903/4 887 → 12 402 = 0/8 194/4 208 | 32 663 → 0 | 42 566 → 8 194 | 32 663 → 0 |
| ca | 942 → 780 | 323 = 190/133/0 → 122 = 0/122/0 | 190 → 0 | 323 → 122 | 190 → 0 |
| cb | 5 906 → 4 909 | 2 043 = 1 167/876/0 → 728 = 0/728/0 | 1 167 → 0 | 2 043 → 728 | 1 167 → 0 |

The Java pairs bb and xx were not exported for the revised baseline or the fixed rewrite. Every join of a fixed
rewrite, and every Java join, reports no false alarm and no unresolved word; no uncovered word in the tables is
blocked.

With the final Java fix (69e6cd1e; `McpCancelFixed.java` as committed, with its three labelled reductions) only pair
ca has been re-checked: 323 = 190/133/0 → 122 = 0/122/0 under S0 and S2, 190 → 0 under S1 and S3, no false alarm, the
18 client words unchanged; its export equals the first design's apart from execution counts. aa stopped at a 24-hour
cap, ab and ba on a split-mode defect of our Java checker (a 2 GB array limit), cb was still running when this was
written; none of the four is claimed for the final fix.

The readings, by the tiers they reject:
- S0 (strict) rejects T1, T2 and T3: nothing of request 1 may be written after `?Cancelled{1}`.
- S1 (sent = handed to the writer) rejects T1 only: an item handed to the writer before the cancel counts as sent.
- S2 (a request completed before the cancel is exempt) rejects T1 and T2.
- S3 (both relaxations) rejects T1 only.

Residual after the fix: one accepted item of request 1 per cancel, with one Java exception (last sentence). Rust has none under S1-S3 and only T3 words under
S0, each a response completed before the cancel. Java (first design, the table above) has none under S1 and S3; under
S0 and S2 it has T2 words (aa 656, ab 4 680, ba 8 194, ca 122, cb 728), each with the one item of request 1 that the
writer checked before the cancel's publish and wrote after it; under S0 it also has T3 words. Of those Java T3 words,
aa 78, ab 486 and ba 1 170 carry two late items of request 1: request 1 was answered before the cancel, so the cancel
flags nothing and every item of request 1 still queued is written after it. With the final design, pair ca has the
same 122 T2 words and no T3.

## Threaded models

`java/bench/mcp_cancel/McpCancelThreaded.java` (java-sdk at the pin) and `McpCancelThreadedFixed.java` (at
`68abe8da`, the first design of the fix; the final fix is `McpCancelThreadedFixed2.java`, below) model the SDK's threads and shared objects by message passing, under sequential consistency:
- every SDK thread that touches shared state is a Must process: the reader, the single writer, and one callback
  process per handler invocation;
- every shared object is a hidden process that serialises requests and replies: the in-flight map, the per-request
  cancelled flag, the outgoing queue, and in the fixed SDK the lock and the `cancelling` field;
- an operation the SDK performs atomically is one request; every other access is one request, in program order;
- the visible `server` process is the stdio transport: it relays client lines to the reader and the writer's writes
  to the client.

Selectors `implt` and `impltf` (`bench.mcp_cancel.McpCancelThreaded:implt[,<h1><h2>]`,
`bench.mcp_cancel.McpCancelThreadedFixed:impltf[,<h1><h2>]`). `java/scripts/project_threaded.py` removes the relay
events of `server` from such an export so that it can be joined against the spec. The Rust twins are
`rust/src/imp_threaded.rs` (`implt`) and `imp_threaded_fixed.rs` (`impltf`); TraceForge hides the relay events at the
source, so their exports join as they are. `imp_threaded_pred.rs` (`impltp`) and `imp_threaded_fixed_pred.rs`
(`impltfp`) are the same models with the request pool on `traceforge::sync` atomics, the writer mutex of `impltp` on
`traceforge::sync::Mutex` and that of `impltfp` kept hand-written with a state-dependent receive predicate: the same
observations on every pair run (impltp aa, ba; impltfp aa, ba, bb, xx), about 4-5x fewer graphs for `implt` and about
1.7x for `impltf` on those pairs. The four Rust models take the client's `Shutdown` only while no spawned or gated
write is pending (a labelled restriction standing in for the SDK's drain, which is not modelled); the Java models have
no such rule. None of them is in `daavar.toml`'s scenarios.

Results (Rust, all pairs for `impltf`, aa ab ba ca cb for `implt`; bb and xx of `implt` exceed a one-hour cap): every
observation of a hand rewrite without an end-of-input cut is an observation of its threaded model; the verdicts are
unchanged (the fixed model has no T1 or T2 word under any reading; the baseline keeps T1 under every reading); the
observations only the threaded models produce are absent from the hand exports because of the hand rewrites' flush
restriction; against the specification the uncovered ones are of three kinds (the rest conform: for `impltf` aa 105 of the 706 server
words only in its threaded export): rejected by the specification program's flush
restriction SD-M10 only (all of them covered once SD-M10 is lifted: against `spec-nom10` no uncovered observation is
M10-only, in any pair or reading run), T3 words that
the strict reading rejects, and, for the baseline, T1 and T2 words at interleavings the hand rewrite does not reach.
Java: the baseline threaded model of pair aa exported 763,017 observations (59,661 after the
projection) within a 12-hour cap; the fixed one did not finish within it.


Reproduce (thread level, against `spec-nom10`; from `rust`, `B` and `J` as in "Joins by hand"):

```
$B export spec --out spec-s2.jsonl --program mcp-cancel --size spec_aa_nom10 --model fifo -- spec-nom10,aa,s2
$B export impl --out base.jsonl --threads 16 --model fifo -- impltp,aa
$J --decide spec-s2.jsonl base.jsonl     # violation: 634 uncovered, T1 154, T2 480
$B export spec --out spec-s1.jsonl --program mcp-cancel --size spec_aa_nom10 --model fifo -- spec-nom10,aa,s1
$B export impl --out fixed.jsonl --threads 16 --model fifo -- impltfp,aa
$J --decide spec-s1.jsonl fixed.jsonl    # conforms (S2 too; S0: 736 uncovered, all T3)
```

About 35 s per spec export, 14 s and 3 s for the two impl exports on 16 threads, 15 s and 3.4 GB per join. Java
baseline, pair aa, from `benchmarks/mcp-cancel` with `rust/spec-s2.jsonl` from above: `mkdir rep`, `MpLauncher
bench.mcp_cancel.McpCancelThreaded:implt,aa must 0 1 rep export.jsonl 43200 --split 16 --k 16` (10.8 h, 21 GB), then
`python3 java/scripts/project_threaded.py export.jsonl projected.jsonl` and
`../../traceforge/target/release/conf-join --decide rust/spec-s2.jsonl projected.jsonl`: violation, 19 068
uncovered, T1 14 765, T2 8 853, no T3. Numbers: study log `nom10-runs.out` (brain03, 16 cores).

### More Java thread-level models

The models below are variants of `McpCancelThreaded.java` and `McpCancelThreadedFixed.java`; every visible event and
every relay tag is the same as in the model they vary. Java setup for their commands, from `benchmarks/mcp-cancel`
(with `rust/spec-s1.jsonl` and `rust/spec-s2.jsonl` exported as above):

```
(cd ../../jmc && ./gradlew -q --no-daemon --init-script ../scripts/print-classpath.gradle :core:printTestClasspath)
CP=$(cat ../../jmc/cp.txt); mkdir -p classes rep && javac -d classes -cp "$CP" java/bench/mcp_cancel/*.java
J=../../traceforge/target/release/conf-join
M="java -Xss4m -Xmx100g -cp classes:$CP org.mpi_sws.jmc.mp.cli.MpLauncher"
```

Each pair below runs with 16 worker JVMs (`--split 16`); the times are on 16 cores.

#### The final fix: `McpCancelThreadedFixed2` (`impltf2`)

The thread level of the java-sdk fix commit `69e6cd1e` (the final design, the one `McpCancelFixed.java` models): the
reader publishes the cancelled id in the volatile field `cancelling`, and each request has a state that leaves
IN_PROGRESS once, by compare-and-set, to ANSWERED or CANCELLED. No lock. Daemons: those of `McpCancelThreaded`, with
the per-request state (`state1`, `state2`) for the flag and the `cancelling` field. It is the thread-level check of
the fix the java-sdk pull request proposes. Pair aa did not finish within 12 hours (32 of 45 split items).

```
$M bench.mcp_cancel.McpCancelThreadedFixed2:impltf2,aa must 0 1 "$PWD/rep" "$PWD/tf2.jsonl" 2592000 --split 16 --k 16
python3 java/scripts/project_threaded.py tf2.jsonl tf2-projected.jsonl
$J --decide rust/spec-s1.jsonl tf2-projected.jsonl
```

#### Predicated variants: `McpCancelThreadedPred` (`impltp`), `McpCancelThreadedFixedPred` (`impltfp`), `McpCancelThreadedFixed2Pred` (`impltf2p`)

`McpCancelThreaded`, `McpCancelThreadedFixed` and `McpCancelThreadedFixed2` with their shared objects taken from
JMC's `org.mpi_sws.jmc.api.mp.sync` library instead of hand-written daemons: the map entries and flags are
`AtomicBoolean`, the subscriber states, request states and `cancelling` are `AtomicInteger`, and the lock of
`impltfp` is a `Mutex` (any grant order). One library call stands for each request of the original, with the same
reply; the writer's queue stays a daemon. They test whether the library's state-dependent receives shrink the search,
as the Rust twins' did (`impltp`, `impltfp` above). They do not: `impltp` aa explores exactly what `implt` aa does
(8,673,615 graphs, 763,017 observations, the same export, md5 `30914633`; 42,745 s against 42,505 s, JMC `5a8dd343`).
The Java models have no request that waits on another's state: the atomics answer every request at once, and the
queue's empty poll and the fixed model's lock were state-dependent receives from the start. `impltfp` and
`impltf2p` were not run to the end.

```
$M bench.mcp_cancel.McpCancelThreadedPred:impltp,aa must 0 1 "$PWD/rep" "$PWD/tp.jsonl" 2592000 --split 16 --k 16
```

For the other two, replace both the class and the selector: `McpCancelThreadedFixedPred:impltfp,aa`,
`McpCancelThreadedFixed2Pred:impltf2p,aa`.

#### Hidden relay: `McpCancelThreadedRing` (`impltr`)

`McpCancelThreaded` with the ring step of the Rust model (`rust/src/imp_threaded.rs`): the `server` process's
messages with the daemons (the Java-only tags beginning with `J`) are sent and received invisible, so they are not in
its exported word and no projection is needed. It checks JMC's per-event hiding against the projection: its export
equals the projected export of `implt` on pairs ca and aa. On aa: 8,673,615 graphs, 59,662 lines, md5 `f3f63324`, the
same file as `project_threaded.py` makes from `implt` aa's export; 44,225 s and 11 GB.

```
$M bench.mcp_cancel.McpCancelThreadedRing:impltr,aa must 0 1 "$PWD/rep" "$PWD/tr.jsonl" 2592000 --split 16 --k 16
$J --decide rust/spec-s2.jsonl tr.jsonl   # as the projected implt aa above
```

#### `java/scripts/compare_words.py`

Compares two exports of one pair by their words (statuses and the client and server words; counts ignored), for
example a hand rewrite's against its threaded model's after the projection. It prints the words only in each file,
tagged with the patterns the threaded models were expected to add (`reorder`, `done-reorder`, `late-publish`,
`no-stop`; a tag says only that the pattern occurs), with the shortest witnesses:

```
python3 java/scripts/compare_words.py hand.jsonl projected.jsonl --witnesses 3
```

## Token reuse and the coverage check

The cell `ru` (`env::client_reuse`): the client sends `Call{1,"t1"}`, cancels request 1, then sends `Call{2,"t1"}`,
naming request 1's progress token again (valid: a token must be unique only among active requests). With handler1 in
(c), request 1's handler keeps running after the cancel. A per-token gate (`implf0`) closes the token's gate at the
cancel, and request 2 joins the closed gate: its progress is dropped and its handler told `Cancelled`. The per-request
gate (`implf`) keeps request 2's progress.

The inclusion join cannot tell the two apart: the specification lets a server drop any progress, and the handlers are
not observed. `implf0 ⊆ spec` and `implf ⊆ spec` (`--decide`, reading `s0`) conform, 0 uncovered, in the cells `cx`,
`xx`, `ca`, `cb` with `ru`. Without `ru` the two rewrites export the same words (checked in `xx,s0`, `xx,s0,c2`,
`xx,s2`, `cx,s0`, `xb,s1`).

The coverage check: `scripts/reuse_slice.py` splits the spec words of a reuse cell with handler1 in (c) into W
(request 2's progress is written) and D (it is not); the reverse join of each part against an implementation counts
the slice words it produces (`conf-join IMPL W.jsonl`). A required behaviour: some W word must be produced.

| cell | W words | produced by implf0 | produced by implf | D words | produced by implf0 | produced by implf |
|---|---|---|---|---|---|---|
| `cx` | 1 354 | **0** | 18 | 156 | 15 | 0 |
| `ca` | 174 | **0** | 8 | 69 | 7 | 0 |
| `cb` | 1 180 | **0** | 10 | 87 | 8 | 0 |

`implf0` never writes request 2's progress while request 1's handler runs; every word `implf` exports in these cells
is in W (18, 8 and 10 words). One implementation covers a small part of the specification's words (the flush choices
of the spec program), so the check is that W is reached at all.

## Byte-level frame cell (stdio transport)

The first fix abandons a cancelled request's pending progress write. On the stdio transport a write is a frame (one JSON
line) that can be abandoned half written, a refinement below the message-level model above. In the frame cell:
- **Observation:** only the client is observed. The server's output reaches it as chunks, each line as `Head{frame}`
  then `Tail{frame}`, and the end of the output as `Eof`.
- **Specification:** the spec program writes both chunks of a line together, and `Eof` at `Shutdown`. So in every spec
  word each frame the client reads is whole, a head followed by its tail before `Eof`, or absent; a client word with a
  head and no tail before `Eof` is not a spec word.
- **Write path** (`implfo`, `implff`): a gated progress write writes its head at one flush point and its tail at a later
  one (where the loop polls gated writes), holding the writer in between. If its gate closes first, the poll that ends it
  (now, or after later receives: the loop may take other input, EOF included, first) leaves the tail in the transport's
  buffer; the next write writes that tail first. At `Shutdown` the drain completes a held write or drops it at its
  deadline. Then `close()`: `implfo` (main `50fc08a`) drops the buffer, `implff` (`15435aa`) writes it first.
- **Assumptions:** the pipe's capacity is modelled as the nondeterministic delay between a frame's two chunks. A peer
  that keeps reading drains within the close bound (500 ms) and no write fails, so the fixed `close()` completes the
  frame; the fix states that a peer not reading within the bound, or a write error, can still leave the frame partial.
  Non-progress frames (responses) are written whole. The claims hold for this cell: handler1 in (c), progress from
  request 1 only (and request 2's in `frE`), the drain only for a write already holding the writer.
- **Client variants** (`env::client_frame`): `frA` sends `Call{1}`, `Cancelled{1}` and `Shutdown`, then reads every
  chunk to `Eof`; the server's interleavings include the cancel between the two chunks and the end of input together
  with the cancel. `frC` sends no cancel (the drain's deadline drops the held write after EOF). `frD` reads nothing: an
  observational exemption, since what it could observe does not depend on the transport (the fix's bounded shutdown
  is a timing property, checked by its own test, not by this cell). `frE` cancels request 1, calls request 2 and reads to
  its response before `Shutdown`: a later write after an abandoned one, which writes the buffered tail first on both
  transports.

`implfo/implff ⊆ spec` (`--decide`, reading `s0`), all interleavings of each cell (no blocked execution):

| cell | spec words (md5) | `implfo` (main `50fc08a`) | `implff` (`15435aa`) |
|---|---|---|---|
| `ca,s0,frA` | 2 (`665a0064`) | **violation**, 1 uncovered of 3 (`293ae271`): `Head(progress)`, then `Eof` | conforms, 2 words (`b5d2017d`) |
| `ca,s0,frC` | 2 (`841ebae6`) | **violation**, 1 uncovered of 3 (`bf64cea8`) | conforms, 2 (`3e1b71a4`) |
| `ca,s0,frD` | 1 (`51e2dbf6`) | conforms, 1 (`28c869c5`) | conforms, 1 (`9d246b34`) |
| `ca,s0,frE` | 4 (`02b0b80c`) | conforms, 2 (`8a9d9d39`) | conforms, 2 (`3139a7c7`) |
| `cb,s0,frE` | 8 (`d7dfc8f7`) | conforms, 2 (`b286f6c5`) | conforms, 2 (`3945717f`) |

Without a frame field nothing changes: the exports of `spec,xx,s0`, `spec-nom10,aa`, `spec,cx,s0,ru`, `impl,xx`,
`implf,xx,s0,c2`, `implf0,cx,s0,ru`, `implt,aa`, `impltfp,aa` and `mutant1,xx` are byte-identical to those of the code
before the cell.

### The frame cell on the sink-stream transport (`implso`, `implsf`)

rmcp's `SinkStreamTransport` (`crates/rmcp/src/transport/sink_stream.rs`) is the transport for any `(Sink, Stream)`
pair, such as a websocket stream. Over a `FramedWrite` sink of rmcp's `JsonRpcMessageCodec` on the pipe to the client,
its write path is the stdio one step for step (the ports cite each line):
- `send` (`sink_stream.rs:31-41` at `2d77786`) takes the sink's lock and runs `SinkExt::send`: `poll_ready` and
  `start_send` (futures-util 0.3.34 `sink/feed.rs:38-40`), then `poll_flush` (`sink/send.rs:37`). The `FramedWrite`
  encodes the line into its buffer and writes the buffer to the pipe as the pipe takes it (tokio-util 0.7.20
  `codec/framed_write.rs:182-191`, `codec/framed_impl.rs:271-276`, `:279-301`). A send future dropped between a line's
  two chunks leaves the tail in the buffer; the next send writes it before its own line (in `poll_ready` past the
  backpressure boundary, `:263-268`, or in `poll_flush`).
- `close()`: at `2d77786` it returns `Ok(())` (`sink_stream.rs:48-50`) and the sink is dropped with the transport after
  the serve loop's `close()` (`service.rs:2166`), so the tail is lost: `implso`, the model of `implfo`. With `0b48ab7`
  it flushes the sink first, bounded by 500 ms (`sink_stream.rs:48-59`, `transport.rs:80-94`): `implsf`, the model of
  `implff`, with the same assumptions. The bound covers the flush, not the sink's lock; no send holds it then, since the
  serve loop drops the pending progress futures and aborts and joins its spawned sends before `close()`
  (`service.rs:2153-2166`). `service.rs` and `server.rs` are unchanged from `50fc08a` to `2d77786`.

`implso/implsf ⊆ spec` (`--decide`, reading `s0`); each export's words are byte-identical to the stdio port's
(`implso` = `implfo`, `implsf` = `implff`; the file md5s differ in the header, which names the selector):

| cell | spec words (md5) | `implso` (main `2d77786`) | `implsf` (`0b48ab7`) |
|---|---|---|---|
| `ca,s0,frA` | 2 (`665a0064`) | **violation**, 1 uncovered of 3 (`2f5cfb57`): `Head(progress)`, then `Eof` | conforms, 2 words (`4edb911a`) |
| `ca,s0,frC` | 2 (`841ebae6`) | **violation**, 1 uncovered of 3 (`1687bf9b`) | conforms, 2 (`e1293719`) |
| `ca,s0,frD` | 1 (`51e2dbf6`) | conforms, 1 (`c83d487c`) | conforms, 1 (`03ee9d50`) |
| `ca,s0,frE` | 4 (`02b0b80c`) | conforms, 2 (`a4794b06`) | conforms, 2 (`84c72b9d`) |
| `cb,s0,frE` | 8 (`d7dfc8f7`) | conforms, 2 (`34ad872c`) | conforms, 2 (`31070f2f`) |

Not covered: a sink that holds an accepted message whole until it is flushed and then writes it in one piece. There
the abandoned progress notification is lost whole, not cut, and a notification after a cancel may be dropped, so the
cell's framing rule does not flag it; rmcp's own test (`tests/test_sink_stream_flush.rs`) covers that sink.

From `benchmarks/mcp-cancel/rust`, with `B` and `J` as in "Joins by hand":
```
$B export spec --out spec.jsonl  --model fifo -- spec,ca,s0,frA
$B export impl --out so.jsonl    --model fifo -- implso,ca,s0,frA; $J --decide spec.jsonl so.jsonl   # violation: 1 uncovered of 3
$B export impl --out sf.jsonl    --model fifo -- implsf,ca,s0,frA; $J --decide spec.jsonl sf.jsonl   # conforms, 0 uncovered
```

## Conformance tests for the rmcp fix

Upstream pins: the violating rewrite `impl` follows rust-sdk `165f8fd`; the fix's own tests fail on the pre-fix main
`181cb98`. The fixed rewrite `implf` follows the merged fix, rust-sdk main `50fc08a` (#1549, the squash of its head
`bb35e30`, same tree).

- **Violating (before the fix):** `impl` (`imp.rs`, rust-sdk `165f8fd`) against `spec`: the "before" column of the
  Rust table above (uncovered words in every measured pair and reading, e.g. `aa`: S0 302, S1 123, S2 201, S3 123).
- **Fixed:** `implf` against `spec`: the "after" column; S1, S2 and S3 0 uncovered, S0 only T3 (a request completed
  before its cancel).
- **The hand-rewrite check used as the pull request's test:** `implf ⊆ spec` with `--decide` for the pairs `aa`, `ab`,
  `ba`, `ca`, `cb` under `s0`-`s3` and `bb`, `xx` under `s0`. Re-run with `implf` as merged (rust-sdk main `50fc08a`):
  every pair gives the "after" column's words and uncovered counts.

## Upstream

| Finding | Issue | Pull request |
|---|---|---|
| Progress written after `notifications/cancelled` was read (rmcp) | modelcontextprotocol/rust-sdk#1548 (closed) | #1549, merged 2026-12-02 (main `50fc08a`) |
| A progress frame left partial when its send is abandoned mid-flush (rmcp stdio; introduced by #1549; the frame cell) | modelcontextprotocol/rust-sdk#1557 | #1558, merged 2026-12-03 (`2d777864`); #1557 closed as completed |
| A message left in the sink when `SinkStreamTransport` closes (rmcp; the review note on #1558; the sink-stream frame cell) | — (pull request only) | modelcontextprotocol/rust-sdk#1574, merged 2026-12-08 (main `e569cfb4`); the commits added in review change `close` only after a write to the sink has failed; `implsf` assumes that no write fails |
| A request's output written after `notifications/cancelled` was read (java-sdk, modern stdio transport) | to be filed | to be filed |
