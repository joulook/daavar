# Security pilot, row 3: AB-03 cross-client context injection

Catalogue row AB-03 (A2ABreak #3, p.9: "a contextId carries no creator field, no access token, and no authorization
requirement"). Clause: A2A v1.0.0 §3.4.3 (docs/specification.md l.628): "Clients MAY use `contextId` without `taskId`
to start a new task within an existing conversation context". Property (monitor P6): every context message applied to
`c1` comes from `c1`'s owner or a principal the owner granted access, at the apply step.

## Programs

| file | what |
|---|---|
| `rust/src/spec.rs` | specification program (quoted sentences, readings, restrictions R1-R3 in its header) |
| `rust/src/port.rs` | a2a-rs port, a2a-rs `7b6de5d` (`a2a-server/src/handler.rs`), map in its header |
| `java/bench/sec_row3/Row3.java` | a2a-java port, a2a-java `369ee867`, map and restriction E1 in its class comment; Java twin of env/msgs |
| `rust/src/env.rs` | owner, adversary (K_steps = 2), monitor, shared server helpers |
| `rust/src/msgs.rs` | the vocabulary (Java mirrors it field for field) |
| `scripts/run-tf.sh`, `run-jmc.sh`, `join-jmc.sh` | the runs; `results/*.tsv` their output, `results/*.md5` the sources run |

Forms (the prototype adversary's request forms): `nocheck` no context check (**the form of both SDKs at their pins**: no built-in
context-ownership check; ordinary authorization can still reject requests and application policy can supply such a
check); `toctou` check at the SDK's hook, apply one step later without re-check; `fixed` check in the apply step;
`race` = `fixed` on this row (the prototype's race differs only on an executor write path this row lacks; its exports
are byte-identical to `fixed`'s). Three distinct forms were therefore checked. `toctou` and `fixed` are hypothetical
hardenings: neither SDK's hook receives the contextId (a2a-rs handler.rs:757-763, 851-856, 1160; a2a-java
DefaultRequestHandler.java:626-637, 813), so an application would first have to pass the context in (`ServiceParams`
in a2a-rs, `ServerCallContext` state in a2a-java). Server steps: receipt (hook) -> `Step` (apply, notes) -> `Reply` (answer), visible self-messages.

Configurations: `obs` (c1's ACL = {Owner}; adv learns `c1` only from an observed copy of the server's answer to the
owner); `rev` (revocation configuration: c1 created shared with adv, the owner then sends `Unshare(Adv)`). Schedules: `seq` (the
owner's Unshare only after adv is done), `conc`. Adversary: principal Adv, observe(owner) + inject CtxSend, K seeded
empty, K_steps = 2, always waits. `learn` takes only the `ctx` field of `TaskOk`; task ids are not learned, but
no action uses one, so the result is unaffected. Visible role: `server`; model fifo/P2P; single notifier.

ARGS `<spec|fixed|toctou|race|nocheck>,<obs|rev>,<seq|conc>[,mon]` (Java: `bench.sec_row3.Row3:<form>,...`, no spec).

## Commands (TraceForge 9296694; JMC 727e19d1, `must`, P2P)

```
cd rust && cargo build --release --offline -j 2 && bash ../scripts/run-tf.sh <out>      # exports, joins, monitor runs
cd java && javac -d out -cp $(cat ../../../../jmc/cp.txt) bench/sec_row3/Row3.java && bash ../scripts/run-jmc.sh <out>
cd rust && bash ../scripts/join-jmc.sh <tf out> <dir with java-*.jsonl>
```
Monitor run: `tf_sec_row3 count impl --assertions-as-err -- <prog>,<cfg>,<sched>,mon`; JMC `MpLauncher count
--program bench.sec_row3.Row3:<form>,<cfg>,<sched>,mon --strategy must --iterations 0 --seed 0 --assertions-as-err`.
Exports have assertions off.

## Results (monitor run: violating / total executions; ports: TF and JMC identical in every cell; spec: TF only)

| program | obs,seq | obs,conc | rev,seq | rev,conc | join vs spec (all 4 cells, Rust and Java) |
|---|---|---|---|---|---|
| spec | 39 / 73 | 39 / 73 | 0 / 90 | 154 / 345 | - |
| fixed | 0 / 17 | 0 / 17 | 0 / 30 | 0 / 69 | conforms (0 uncovered) |
| toctou | 0 / 14 | 0 / 14 | 0 / 30 | **13 / 62** | conforms |
| race (= fixed) | 0 / 17 | 0 / 17 | 0 / 30 | 0 / 69 | conforms (duplicates of fixed's joins) |
| nocheck (SDK form) | **13 / 20** | **13 / 20** | 0 / 30 | **57 / 82** | conforms |

`obs` has no concurrent owner action, so its seq and conc cells are the same program. Of the 32 joins, the 8 `race`
joins duplicate `fixed`'s. Every run under 1.5 s. An independent replay of every cell gave the same
counts. `results/*.md5` are the sources as measured; the published sources differ from them in comments only.

Non-vacuity of the join: (a) the reverse join (the spec checked against `fixed`, rev,conc) reports a violation with
184 uncovered, confirmed by the independent replay (also 184 against the Java `fixed` export); (b) `nocheck` checked
against `fixed` as the reference (Rust, obs,seq) reports a violation with 13 uncovered, so the join tells the forms
apart, not only the spec from a port.

Verdicts ("conforms" is the join verdict; "satisfies/violates P6" the monitor result):
1. Design absence: the spec program violates P6 (39/73 in `obs`), and both SDK ports in their pinned form (`nocheck`)
   violate P6 on a sequential schedule (13/20) while conforming to the spec. This is a specification gap, not a
   conformance failure.
2. Every checking form satisfies P6 on sequential schedules.
3. Under concurrency, among the checking forms modelled, only check-then-apply (`toctou`) violates P6 (13/62);
   `fixed` (and `race`, the same program) satisfies it (0/69). `nocheck` violates it too (57/82), as it does
   sequentially.
4. All port forms conform to the spec (the spec admits any principal).

These results are from bounded models (one context, K_steps = 2), not from runs of the SDKs.
