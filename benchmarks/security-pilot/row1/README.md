# security-pilot / row 1: push notification after the configuration's deletion (AB-04 / AT-05)

**Family:** case study (security pilot, row 1). **Sources (pins):** a2a-java `3f321f1c` (push path; the cited
files are unchanged at `369ee867` except `DefaultRequestHandler`, changed only at :916-960); A2A specification
`5f931b8a` docs/specification.md (= v1.0.0 text: 3.1.10 at :379, 4.3.3 at :821-863). Tools: JMC `727e19d1` (must,
p2p), TraceForge `9296694` (conf-join).
The Java port was reviewed for faithfulness to the SDK source and corrected after review.

## Programs (Java, package `bench.secpilot.row1`, one MpProgram `Row1`)

| dir | file | what |
|---|---|---|
| `program/` | `Row1.java`, `Msgs.java` | wiring, ARGS, vocabulary; the `agent`, `owner`, `hook1`, `hook2` processes |
| `spec/` | `SpecServer.java` | the specification program: one `server`; an update POSTs to every present config in its step; a deletion removes and confirms in its step (3.1.10 :379) |
| `port-java/` | `PortJava.java` | the a2a-java port: `store` (IMS), `handler` (DRH delete), `pusher` (BPNS.sendNotification on the push executor), `disp1`/`disp2` (dispatchNotification); `fixed` = the proposed fix (per-task lock from before getInfo until every dispatch returns; the removal waits) |
| `adversary/` | `Adv.java` | user-space cut of the Java adversary API (`../README.md`): Principal, Knowledge, Action, Adversary.of(p, K, K0, alwaysWait) |
| `monitor/` | `Notes.java` | notes NRevoke / NEffect / NFin, user-space vector clocks (JMC must has no causal delivery), the monitor (assert or visible verdict) |

ARGS `<spec|port|portfix>,<plain|assert|verdict>,<events>,<commit|ack>,<K>`. Roles: `agent` (events), `owner`
(the adversary: principal Owner, capability `del` = DeleteTaskPushNotificationConfig of a config id in K, K0 = {t1, c1,
c2}, K steps, always waits), `hook1`/`hook2` (webhooks of principals P1/P2), the server roles, `monitor`. Visible:
`owner`, `hook1`, `hook2` (+ `monitor` in verdict mode). Property: no Effect(Push to p) after Revoke(p); reading
`commit` = Revoke at the store's removal (IMS:132-136), `ack` = at the handler's confirmation (after DRH:1430).

## Commands (from the daavar root)

```
benchmarks/security-pilot/row1/run-java.sh build
benchmarks/security-pilot/row1/run-java.sh count  port,assert,1,commit,2 <dir>   # monitor run (--assertions-as-err)
benchmarks/security-pilot/row1/run-java.sh export port,plain,1,commit,2  <dir>   # export
conf-join --decide spec.jsonl port.jsonl                                         # TraceForge 9296694
benchmarks/security-pilot/row1/campaign-java.sh <dir>                            # every cell below
```

## Results (JMC 727e19d1, must, p2p, K = 2; joins with conf-join 9296694 `--decide`)

Monitor runs (`count --assertions-as-err`; executions = distinct complete graphs; violating = executions with a failed
monitor assertion; the monitor stops at its first failure, so a violating execution is counted once):

| program | events | reading | executions | violating | wall s |
|---|---|---|---|---|---|
| spec | 1 | commit / ack | 140 / 140 | 0 / 0 | 1.4 / 1.4 |
| spec | 2 | commit | 2,844 | 0 | 8.4 |
| port | 1 | commit | 13,226 | 1,010 | 53 |
| port | 1 | ack | 34,704 | 1,320 | 135 |
| port | 2 | commit | 78,840 | 7,388 | 352 |
| port | 2 | ack | 270,196 | 9,144 | 1,133 |
| portfix | 1 | commit / ack | 11,184 / 17,888 | 0 / 0 | 46 / 71 |
| portfix | 2 | commit | 62,848 | 0 | 285 |
| portfix | 2 | ack | 116,144 | 0 | 506 |

Joins (one event; spec export first):

| join | spec lines | impl lines | uncovered | Decide: violations / false alarms | Verdict(false) lines in impl |
|---|---|---|---|---|---|
| plain: spec vs port | 101 | 82 | 18 | 0 / 18 | - |
| plain: spec vs portfix | 101 | 32 | 0 (conforms) | - | - |
| verdict, commit: spec vs port | 101 | 102 | 70 | 56 / 14 | 56 (127,584 of 200,880 executions) |
| verdict, commit: spec vs portfix | 101 | 32 | 0 (conforms) | - | 0 |
| verdict, ack: spec vs portfix | 101 | 32 | 0 (conforms) | - | 0 |
| verdict, ack: spec vs port | 101 | 106 | 58 | 40 / 18 | 40 (190,272 of 390,576 executions) |

Reading. The plain join (visible owner, hook1, hook2) does not see the property.
Its 18 uncovered words are all false alarms of the summary abstraction (Decide). The reason is narrower than "counts
only require `≤`": the property orders two hidden points, the deletion's Revoke (store removal or handler
confirmation) and the POST's invocation (pusher/dispatcher), in real time, and no causal summary records the real-time
order of concurrent events. A POST that is causally after the Revoke exists only in the Java commit reading (via
GetVersions after DelInfos, PortJava.java:108-111, 175-176); in Rust (one store contact, port.rs:128-135) and in every ack
case the late POST is causally concurrent with the Revoke, so even equal counts would not separate it. The monitor
recovers the order through its note delivery orders, so Verdict(false) means "some linearization of the execution puts
the Revoke before the Effect". With the monitor as a visible role (the adversary API's visible verdict), the join's
confirmed violations are exactly the port's Verdict(false) words (56 = 56 commit, 40 = 40 ack), and the fixed form
conforms; the remaining 14 (18) uncovered words are false alarms with Verdict(true). This is a statement about this
projection (these visible roles, words and causal counts), not about every possible encoding of cross-role order. The
verdict export explores more executions than the assertion run (the verdict monitor reads every note; the assertion
monitor stops at its first failure). Concurrent notes have no global chronological order (Notes.java:137); the counts
include the monitor's delivery orders, so they are shares of bounded model executions, not of SDK orderings.

Readings. `commit`: "after revocation" = after the store removed the configuration (IMS:132-136; st:125-131), whether
or not the client has been answered. `ack`: after the handler sent the confirmation (the response of DRH:1430;
h:1538); sent, not received by the client.

Spec strengthening (ours, not required by the clause). The spec server performs each update's whole
fan-out in one step and removal plus confirmation in one step (SpecServer.java:32-35,
spec.rs:18). A2A 3.1.10 (:379) forbids notifications after deletion; it does not require these steps to be atomic. Under
`ack` the merged step also forbids a POST between removal and confirmation. The strengthening is invisible in the
compared words (the server is hidden) and, by independent replays, changes no result here; a spec with separate steps was
not run. (The 2xx citation is specification.md:854 at 5f931b8a; the spec files' comments were corrected from :857.)

Deviations from the adversary API (harmless): the owner is a visible role (its DeleteOk defines `ack`); delay/reorder
comes from the scheduler only (the adversary always waits; no relay).

Harness note: the spec server closes the webhooks once every update is pushed and answered, independently of the owner's
Bye (as the port's dispatchers do); the first spec export, which closed them after Bye, gave 25 uncovered words against
the fixed port, all from that termination difference.

## Rust side (a2a-rs 7b6de5d, TraceForge 9296694, fifo)

`port-rust/` (crate `tf_secpilot_row1`): `src/port.rs` (store = InMemoryPushConfigStore st:42-138, handler =
delete_push_config h:1530-1539, drive = drive_execution h:611-681 → send_push_notifications h:373-392, sequential
awaited send_push se:82-159; `portfix` = the same per-task lock fix), `src/main.rs`, `src/msgs.rs`; it includes
`spec/spec.rs`, `adversary/adv.rs`, `monitor/monitor.rs`. Same ARGS as the Java side (the side field is ignored by
`spec`). The Rust port was reviewed for faithfulness in the same way. Commands (from `port-rust/`): `../run-rust.sh build`,
`../run-rust.sh count impl port,assert,1,commit,2 <dir>`, `../run-rust.sh export spec port,plain,1,commit,2 <dir>`,
`./campaign-rust.sh <dir>`.

Monitor runs (`count`, impl with `--assertions-as-err`; violating = executions whose monitor failed, TraceForge's
`blocked`, equal to its `assertions:` line). TraceForge prints complete and blocked executions apart (port, one event, commit: `execs=4100
blocked=738`); the table's executions are their sum (4,100 + 738 = 4,838):

| program | events | reading | executions | violating |
|---|---|---|---|---|
| spec | 1 | commit / ack | 140 / 140 | 0 / 0 |
| spec | 2 | commit | 2,844 | 0 |
| port | 1 | commit / ack | 4,838 / 6,316 | 738 / 912 |
| port | 2 | commit / ack | 71,140 / 100,468 | 21,284 / 28,196 |
| portfix | 1 | commit / ack | 10,040 / 13,360 | 0 / 0 |
| portfix | 2 | commit / ack | 230,240 / 336,512 | 0 / 0 |

Joins (one event): plain spec vs port 24 uncovered, all false alarms; spec vs portfix conforms. Visible verdict (commit and ack alike): spec vs port 46 uncovered = 22 violations (exactly the 22 Verdict(false) words) + 24 false alarms; spec vs portfix conforms (commit and ack). Twins: the Rust and
Java spec exports are equal (both directions conform); the Rust port's words are a subset of the Java port's (Java
port vs Rust port: 48 Java words uncovered; a2a-java dispatches the two POSTs concurrently, a2a-rs sends them in turn).

Stream form. The row's SSE shape (a stream item to a subscriber after its revocation) has no
race in a2a-rs 7b6de5d: a subscription is authorised once, when it is opened (h:1444), and the SDK has no operation that
revokes an open stream, so AB-04's SSE shape is present structurally (an open stream keeps receiving whatever is
published), not through an interleaving. `ActiveExecution::publish`'s check under the state lock (h:78-88) guards
against cancellation (a terminal snapshot), not revocation, and the window between `begin_cancel` (h:1306) and the
Canceled publish is a cancel property. The push path (h:373-392, h:1530-1539) is therefore the row's racing
form on this SDK: the same clause (A2A 3.1.10) and spec as the Java port.

Raw outputs: `campaign-java.sh` and `campaign-rust.sh` write the counts and exports (`count-*.out` with the `graphs:`
and `assertions:` lines); the joins above are `conf-join --decide` of those exports (`--residual-out` writes the
residual words). An independent replay of the one-event cells (both readings, both sides), the two-event commit
cell of each port, the plain and commit-verdict joins and the twin spec joins gave the same numbers.
