# Summary format: history

`SPEC.md` is the normative specification of the summary format, the join, the witness files, the measurements
and the exit codes. This file keeps the decision record from which it was written, verbatim; where the two differ,
`SPEC.md` holds.

## Decision record

# The compact summary interchange format, version 1, minor 1 (draft 2026-10-26; P5 2026-11-16)

One file per enumeration of one program, JSON Lines. Both tools write it; `conf-join` reads two.

## Header (first line)

```
{"format":1,"minor":1,"tool":"jmc"|"traceforge","program":"<name>","size":"<params>",
 "visible":["c0","c1","coord"],            // sorted ASCII role names, identical on both sides
 "roles":["c0","c1","coord","sched"],      // sorted declared names (minor 1), identical on both sides
 "model":"p2p"|"asyn"|"cd",
 "enumeration":"complete"|"sampled"|"bounded"|"aborted",
 "seed":<int>, "iterations":<int>,       // sampled files only
 "encoding":1}
```

An `online --out` file's header also carries `first_miss_iteration`, `first_miss_wall_ms` and
`uncovered_total`, after the enumeration fields, in both tools (TraceForge `online.rs`, JMC
`SummaryExporter.OnlineFields`). Readers ignore all three. `first_miss_iteration` is 1-based and 0
means none. TraceForge's `online --threads N` with N > 1 (from the PAR-ONLINE commit) measures no
iteration and always writes 0, even when a miss occurred; `uncovered_total` above 0 shows the miss
(ruling Q29, 2026-11-01).

`roles` (minor 1, P5 rulings 7c, 11.4 and 12.1, 2026-11-16): the visible names and the declared names of
the invisible processes whose identity can appear in a visible payload, sorted by their bytes; main
and daemons are never listed. Both tools declare such invisible processes in an optional list, empty
by default (TraceForge: a `Program` field; JMC: an `MpProgram` method), so a program that puts no
identity in a payload has `roles` equal to `visible`. A header without `minor` is minor 0 and has no
`roles`; it is read as before, with a warning that the roles were not compared.

`conf-join` requires the two files' `visible` lists to be equal, refuses two minor-1 files whose
`roles` lists differ (P5 ruling 11.5: an online check against an exported reference compares
the header's `roles`; one whose two programs run in one process compares their declared roles),
and prints both files' `program` and `size` without requiring them to agree
(ruling of 2026-10-27; P5 ruling 2: no canonical spelling, the pairing of two programs is recorded
in daavar's rows). `conf-join` (plain and merge) and the online checks (TraceForge `online`,
sequential and partitioned; JMC's online check) refuse a mismatch of `model` (P5 N1): a join
compares its two files' headers, an online check compares the specification's header with the
running implementation's model.

A file whose enumeration is not `complete` is never accepted as a specification. A `sampled`
file (JMC under `mp-random`, L0) is accepted as the implementation side only: an uncovered
summary in it is a real violation of a complete specification; coverage of all its lines is no
verdict. `bounded` and `aborted` files yield verdicts labelled partial.

## One line per distinct (signature, counts)

```
{"statuses":{"c0":"done","c1":"blocked","coord":"done"},
 "words":{"c0":[{"s":V},{"r":V}],"c1":[{"r":null}],"coord":[]},
 "counts":[0,1,0,1, ...],
 "n":3}
```

- `words`: per visible thread, in program order; `{"s":V}` a send observed with its value, no
  destination; `{"r":V}` a receive observed with the value read; `{"r":null}` a non-blocking
  receive that read nothing (⊥). A word holds at most 2^32-1 events (TraceForge's 32-bit counts;
  P5 ruling 11.1); `--decide` refuses a line whose counts it uses exceed 65535. JMC's practical
  limit is 2^31-1 observations per word (a Java list; P5 ruling 12.2).
- `statuses`: `done`, `blocked` or `err`, read from the graph's last event of the thread, never
  from the runtime's task state. In JMC a receive still parked when the strategy blocks it is
  recorded as a Block label (not as an unread receive) and gives `blocked`.
- `counts`: a flat integer array, event-major: threads in sorted-name order, each thread's
  visible events in program order, and for each event the other threads in sorted-name order
  skipping the event's own thread; the entry is the number of that other thread's visible events
  causally before the event (porf, transitive, through invisible events; spawn and join edges
  count in porf on both sides, as TraceForge's `in_porf` and JMC's recorder do). TraceForge's
  `OrdCounts::of` exactly, without the byte-width distinction. JMC computes it with
  `ExecutionGraph.porfBefore` over the visible events, not from its clocks.
- `n`: optional; the number of complete graphs of the enumeration with this summary (information
  only). JMC writes it; TraceForge omits it (its Set index keeps no counts); readers accept both
  and never compare it (ruling of 2026-10-27).
  JOIN-TOTAL (JT-0.4, 2026-11-16): on a successful `conf-join`, `uncovered_total` is Σ `n` over the
  uncovered implementation lines when each carries a JSON integer `n` in 1 ..= `u64::MAX`; otherwise
  it is empty, and with no uncovered line it is 0. A refused join leaves it empty. Current JMC
  exports supply `n`; current TraceForge exports omit it, so they give 0 when no line is uncovered
  and empty otherwise. For a `sampled` or partial file the total counts the represented enumeration
  only; 0 does not establish conformance.
- The order of lines is not significant; a reader compares the lines as a set.

Event positions are per visible thread, counting message-passing events only (sends and
receives, in program order), on both sides: TraceForge's index 0 (Begin) and its Choice labels
do not count, JMC's send index does not serve, and a one-option nondet (no event in JMC, a Choice
in TraceForge) does not count either.

Nothing else: no native hashes, no thread identifiers, no insertion order, no spawn/join edges. The reader recomputes
the bucket from the decoded words and statuses and compares signatures by the decoded values.

## Values

Canonical, compared by the bytes of this encoding on both sides:
- integers as JSON integers within signed 64 bits; booleans; strings;
- records, tuples and every enum variant as `{"t":"<declared tag>","f":[v1,v2,...]}`, the tag
  declared identically in both programs (not the Java class name, not the Rust type name); a
  unit variant is `{"t":"<variant>","f":[]}` (ruling of 2026-10-27), a Java `enum` constant
  included, with the constant's name as its tag (P5 V1). A tag is any string, the same in both
  programs; the Rust identifier is a convention, not a check (P5 ruling 4);
- lists in order; sets as lists sorted by the encoded bytes of their elements; maps are not in
  version 1 (the encoders refuse them; ruling of 2026-10-26); a map encoding (format version 2)
  comes when a visible payload needs one (P5 ruling 6). Known gap until then (P5 ruling 11.2): an
  empty Rust map prints like an empty set, and TraceForge exports it as `[]`; JMC refuses every map;
- a thread identity inside a visible payload as the name of that process, main as `"main"`; an
  identity of a daemon, of an unnamed process, or of a process other than main that is neither
  visible nor declared as payload-nameable is refused by both exporters (P5 V5, rulings 7a-7b, 11.4).
  Invisible messages are not encoded and may carry any identity, daemons included (P5 ruling 11.8);
- refused: floating-point values, arrays compared by identity, `null` other than ⊥.

## What both programs must satisfy

- The same visible role names: non-empty ASCII, not `main`, not starting with `~`, each declared
  once in the role list and once in the visible list; both exporters refuse otherwise (P5 R1).
- A daemon is never a visible name; both exporters refuse one (R-d; TraceForge from P5).
- JMC's export shapes (JMC runtime constraints, not format rules; P5 ruling 11.3, replacing the
  rulings of 2026-10-26 on shape): main is invisible and performs no message-passing event (R-a); it
  starts every non-daemon process before its first completed await (R-b) and awaits all of them,
  unless it ends blocked at an await of a blocked process or at a failed assume (R-e); no process
  other than main awaits (R-c) or starts a non-daemon process (R-f); a process other than main may
  start daemons, also after main's first completed await (P5 ruling 10; needed by `bk-sol` and
  `bk-413`). TraceForge does not adopt these: it computes each thread's status whether main awaits
  it or not, so a Rust program need not follow them as long as its Java twin uses a JMC-legal one.
  TraceForge's own rule stays: no send or receive may be causally before the creation of a declared
  visible thread (it panics otherwise).
- Per-thread visibility only. A daemon process (TraceForge `spawn_daemon`, JMC
  `MpProcess.spawnDaemon`) is never a visible role (ruling of 2026-10-27).
- The specification side raises no assertion. Neither tool exports an implementation execution
  with a failed assertion: the run fails and no line is written (TraceForge `export impl`,
  sequential and parallel, and `online --out`, sequential and partitioned; JMC). The status `err` is reserved for that case; exporting it, the
  errored status, is the known gap K1 and the first follow-up after P5 (P5 ruling 8). JMC's
  truncated graph after an error is not exported.
- Non-blocking receives may read ⊥ whether or not a message is pending, on both sides.
- Guards are type tests (the Rust side's tag matching); no value guards.
- JMC exports no iteration with a fault, a recorded error or an abandoned process.
- Communication models `p2p` or `asyn`; `cd` later; no mailbox.

## Witness files (WITNESS, 2026-11-05)

An uncovered execution of the online check is written as text by `--witness <file | dir/>` (JMC: `WitnessWriter`,
MpLauncher; TraceForge the same format): line 1 `uncovered summary (iteration <i>): <summary line>`, then per thread in
creation order (main first, `t` = position, main 0) `thread "<name>"[tid=<t>]:` and one tab-indented line per event in
program order, `k` from 0: `(<t>, <k>): BEGIN | TCREATE(<child t>:"<name>") | SEND(<destination name>, <value as in
the summaries>) | RECV() [(<sender t>, <k>)] | RECV() [TIMEOUT] (reads ⊥) | NONDET <choice> | END | BLK`; joins are not
lines. JMC also writes `ERROR(<message>)` for a last event that is an error. Names are printed verbatim; JMC refuses to
write a witness whose names hold a control character or a line separator (the format defines no escaping).

From P5 (W1-W5, ruling 11, 2026-11-16) this replaces the event list above, in both tools: a daemon's thread line is `thread "<name>"[tid=<t>, daemon]:`;
the events are `BEGIN`, `TCREATE(<child t>:"<name>")`, `SEND(<destination name>, <value>)`,
`RECV() [(<sender t>, <k>) <sender name>]`, `RECV() [TIMEOUT]`, `NONDET <option index>` (a one-option choice is not
printed), `TJOIN(<t>)` for a completed join, `BLK`, `END` for every thread that ends normally, main included;
`ERROR(<message>)` only with K1. A name or message with a control character or U+2028/U+2029 is refused. `k` is a
position within the witness: every RECV's `(<sender t>, <k>)` names a SEND line of the same file; positions are not the
other tool's event indices. `--witness <file>` writes the first uncovered execution, `--witness <dir/>` one
`witness-<n>.txt` per distinct uncovered summary in order of first occurrence; refused under JMC `--split` and
TraceForge `--threads N>1`. TraceForge writes witnesses from `online` and `conf --engine stateful`. The `--decide`
witness of `conf-join` is a different output and keeps its form.

## Measurements and run ends (P5, rulings 12-14, 2026-11-16)

Both tools print `--- measurements` and `key: value` lines; the 23 shared keys keep their names and order, tool-specific
keys follow, readers ignore unknown keys, and a value a tool cannot measure under the definition is empty. From the P5
pins (rows before and after are never mixed in one table):
- `graphs_complete`, `graphs_blocked`: distinct canonical graphs of the enumeration that end complete or blocked.
- `max_graph_events`, `mean_graph_events`: per summarised execution, the number of witness event lines it would have
  (BEGIN, TCREATE, SEND, RECV, NONDET with two or more options, TJOIN, BLK, ERROR, END) over all threads; maximum and
  mean over summarised executions.
- `max_message_events`: per summarised execution, its sends and receives over all threads; maximum.
- `max_visible_events`, `mean_visible_events`: per summarised execution, the events of its visible words; maximum and
  mean over summarised executions (not over distinct lines).
- An execution refused at summarisation counts in none of these.
- `uncovered_total` in `conf-join`: JOIN-TOTAL above.
- `stop_reason`: `exhausted`, `budget`, `first-miss`, `error`, `timeout` for a tool's own wall-clock limit, or
  `threshold` (TraceForge) when a thread passes `--threshold N` events; `export` refuses a threshold run. A run
  whose budget equals the state space stops with `exhausted` and exports `complete` (P5 M3); in
  TraceForge only when no revisit or saved state is left at the stop (a queue of infeasible or
  pruned entries still gives `budget`).
- Exit codes: a checker that reached a verdict exits 0, a failed run 1, a refusal or bad arguments 2; documented
  exceptions: `conf-join` exits 1 on a violation, `conf` exits 1 when it reports and 2 when inconclusive (P5 M4).

## Phase 4 (2026-11-22)

Pins: JMC `eb58ec75` (merge of `feat/replay-source-files`; the tree of `fa90c0e0`), TraceForge `c2a2b69`
(`feat/conformance`, on 0.3.0 `6bcd5cf`). The JMC launcher is in main sources (`org.mpi_sws.jmc.mp.cli`) since 0.3.0.
`SPEC.md` revision 5; 5.1 the same day after review (exceptions to the pairing check, JMC named-form exit codes).

- Pairing check (TraceForge P4-1, JMC J4-3). `conf-join --check-pairing spec impl`, also run before every join
  unless `--no-pairing-check`; JMC runs it before the online check (`--spec`), against the program. Rows of the
  release-1 comparison contract: C2 (names and roles), C3 (model, `p2p` or `asyn`), C4 (complete specification),
  C6 (distinct lines; byte order under `--merge`), C10 (counts and words ≤ 2^31−1), C13 (tag arities: TraceForge equal
  sets across the two files, JMC the specification's a subset of the program's), C18 (`ThreadId`/`Tid` tag, warning
  only). Failure: exit 2. TraceForge's C10 sees only counts that fit in 64 bits. `--check-pairing` alone does not
  validate the files. With `--no-pairing-check` the readers still refuse most C2, C3, C4, C6 and C10 cases;
  TraceForge's join then accepts an unsorted `visible` list both files share, two equal models outside
  `p2p`/`asyn`, and words of up to 2^32−1 events with their counts. TraceForge `online --spec` runs no pairing
  check. Not checked by the pairing check: per-thread projection, guards, ⊥, maps/arrays/tuples, shapes.
- Reader strictness (TraceForge P4-3, JMC J4-2). Both readers accept only the writers' form and refuse, naming the
  line, rows R1-R10: repeated line, blank line, unknown line key, line not in normal form, unknown header key,
  header not in writer form, missing `program`/`size`/`tool`, `roles` without `minor` or the reverse, `seed` or
  `iterations` outside a `sampled` file or not an integer, some but not all three online fields, bare CR. Explicit `"minor":0`, `{"f","t"}` and duplicate keys outside
  `n` are refused by both. Each reader accepts the other writer's canonical output (C21).
- Replay source identity (JMC J4-1, contract C22). JMC compares only the `files` maps, ignoring `root`, as
  TraceForge does; `"unknown"` stays refused unless `--allow-source-change`, in both JMC forms.
- Empty maps (TraceForge P4-2, C16). TraceForge refuses every map; a `{}` is an empty set only where the message
  type's declared shape (`SummaryShape`, `declare`) has a set.
- Per-tool differences pending phase 4b: (1) C6 wording without `--merge`, TraceForge `line N repeats an earlier
  line`, JMC `line N repeats line M`; (2) `n`: TraceForge accepts a non-integer, an integer outside signed 64 bits
  and a duplicate-key object, JMC refuses them.
- Exit codes (5.1): JMC's named commands (`count`, `export`, `online`, `replay`) use 0 ok/conforms, 1 a failure of
  the program or `reports`, 2 a refusal, 3 partial or incomplete; the positional form keeps its codes.

## Phase 4b (2026-11-23)

Pins: JMC `bf742b28` (main, merge of `feat/refusal-messages`), TraceForge `f9784da` (`feat/conformance`). `SPEC.md`
revision 5.2.

- C6: `line N repeats line M` in every pairing check and in JMC's reader. TraceForge's reader keeps `line N: the line
  repeats line M (each line is one distinct summary)` (per tool, pending 4c).
- `n`: both readers refuse a non-integer number (a non-numeric value such as `"3"` is still accepted and adds nothing to the total), an integer outside signed 64 bits, `-0` and a repeated key, with the same
  messages except an exponent (`1e3`: JMC `number ending in "e"`, TraceForge names the number; pending 4c).
  TraceForge's join total sums `n` in 1 ..= 2^63−1.
- A refused header stops the pairing check: one refusal, no C13 warnings, in both tools.
- No usage text after a pairing or reader refusal in JMC, nor after a pairing refusal in TraceForge `online`;
  TraceForge `online` still prints it after a reader refusal (pending 4c).
- TraceForge `online --spec` runs the pairing check (`--no-pairing-check` skips it): C3 as model equality only, C13
  not checked (JMC checks it), C18 a warning in both.
- Exit of an online check on `reports`: TraceForge 0, JMC (named form) 1; TraceForge aligns to 1 in 4c.

## Phase 4c (2026-11-23)

Pins: JMC `1d248213` (main, merge of `fix/split-item-memory`; no phase-4c change yet), TraceForge `30587e9`
(`feat/conformance`). `SPEC.md` revision 5.3.

- C6: TraceForge's readers (plain and `--merge`) refuse a repeated line as `line N repeats line M`, as the pairing
  checks and JMC's reader do.
- TraceForge `online`: no usage text after any refusal of the specification or the program's names; exit 1 on
  `reports` (0 `conforms`/`partial`, 1 a failed run, 2 refused). The per-tool difference on `reports` is gone;
  on `partial` TraceForge exits 0, JMC's named form 3.
- Still per tool, pending JMC 4c: the reader's message for an exponent (`1e3`).
- JMC `--split`: a worker streams each item's outcomes to a file; an item whose worker runs out of memory is retried
  once on another worker JVM; a second failure aborts, naming the item and (when an item fail marker records it) how many items were committed.
- Unchanged: the `n` domain and the join total.

## Phase 4d (2026-11-23)

Pins: JMC `5a8dd343` (main, merge of `fix/reader-exponent-number`, JMC's phase-4c item), TraceForge `191f521`
(`feat/conformance`). `SPEC.md` revision 5.4.

- Exponent form: both readers refuse `1e3` as `number 1e3 is not an integer literal (the format refuses
  floating-point values)`, also `3e0` and `-2.5E+3`; that per-tool difference is gone. Another letter after a
  digit (`1x`) is refused by both in different text: TraceForge `not JSON: …` (serde), JMC `number ending in "x"
  is not an integer literal (…)`.
- TraceForge `online` exits 0 `conforms`, 1 `reports` or a failed run, 2 refused, 3 `partial`, as JMC's named
  `online`; the per-tool difference on `partial` is gone. A TraceForge run ended at `--threshold` is `partial` even
  after an uncovered summary (JMC has no threshold; a JMC timeout after an uncovered summary stays `reports`).

## Phase 5 text, ahead of the pins (2026-11-29)

Pins unchanged: JMC `5a8dd343`, TraceForge `191f521`. `SPEC.md` revision 5.5 states three rules the pinned tools do
not implement yet; the pins catch up with the next bump (JMC `feat/mp-hiding` + `fix/split-partial-export`,
TraceForge `feat/hiding-tf` + `feat/cj-dechash`), after their merge gates.

- Per-event visibility (§6.3, §3, §8.2, §8.5; design plan/framework/HIDING-DESIGN.md §5): a send or receive may be
  marked invisible; it leaves the word and counts pass through it; a non-blocking receive that read ⊥ is not in the
  word (readers still accept `{"r":null}`); graph files mark hidden events `"hidden":true`; replay reports a
  `visibility` deviation. Both tools implemented and pair-checked (0 uncovered both ways, bottom variant included).
- Partial export of a capped `--split` run (§6.5, §2, §7.4, §10; design plan/retro-1114/PARTIAL-EXPORT-DESIGN.md
  rev 3): the root plus the committed items, `"enumeration":"aborted"`, `stop_reason: timeout`, "N of M items
  committed"; completeness is read from `enumeration`, not from the exit status (split timeout exit 1, sequential
  positional timeout exit 0, both unchanged); the uncovered count of a partial file is a lower bound.
- Unit-tag rule and warning C13u (§7.2; design plan/framework/FORMAT-UNIT-TAG.md): a name written without fields is
  not also the name of an element with fields; a warning, since existing A2A exports break it (Working, Completed,
  Canceled); no tool implements the warning yet.

## Phase 5a pin: conf-join index fix (2026-11-29)

Pins: JMC `5a8dd343` (unchanged), TraceForge `7c6a4bb` (`feat/conformance`, merge of `feat/cj-mem` on `191f521`:
commits `5412631` the value hash in the index key, `94874b8` the pairing check's parse reused, the reader streaming,
signatures moved into the index). `SPEC.md` text unchanged by the pin (revision 5.5 above is ahead of both pins).

- Join outputs byte-identical apart from measurements on six regression cells (four A2A experiment-4 cells, two MCP
  cells); the 1.73 M-observation cell 5 810 s / 38 GB → 228 s / 20.6 GB, the 7.43 M cell 39 695 s / 166 GB → 1 022 s /
  89.7 GB (plan/case-studies/a2a/log/e4/cjprof/CJ-PERF.md §3, §5).
- Measurement change: with the pairing check on, `index_ms` and `join_ms` no longer include the file reads; `wall_ms`
  still does.
- Hiding (`feat/hiding-tf` `ba403866`, rebased on this pin) is pushed, not merged: it lands with JMC's `feat/mp-hiding`.

## Phase 5b pins: per-event hiding, sync, partial export (2026-11-30)

Pins: JMC `59e939cf` (main: perf/mp-process-mapping, feat/mp-sync, fix/split-partial-export, feat/mp-hiding), TraceForge
`ce104227` (`feat/conformance`: feat/hiding-tf on the C13u merge `8710299d`). `SPEC.md` revision 5.6: the three rules of
5.5 are implemented by both pins; C13u's "after the reader and before the two-sided rows" is the evaluation order
(failures print before warnings).

- Per-event visibility in both tools; pair check `plan/framework/log/hiding/pair/` (JMC and TraceForge export the same
  summaries on the pair and bottom variants, 0 uncovered both ways); JMC's 81 port rows: 70 equal, 11 differ only
  in iteration counts with both versions timing out (`plan/framework/log/hiding/merge-gate/`); hidden-ring variant of the Java MCP model byte-identical to the projected
  export (`plan/framework/log/o6-ring-aa.md`).
- JMC: a capped `--split` run exports its committed items (`"enumeration":"aborted"`, exit 1 unchanged); failing
  workers log their stack trace; the current process by a thread-local mapping (virtual threads optional, off by
  default); `api.mp.sync` (Mutex, atomics, Notify as hidden guarded daemons).
- TraceForge: C13u warning; `scripts/witness-render.py` leaves hidden events out of the words.
- Not yet pinned: TraceForge `feat/pairing-oneparse` (the pairing check off the join's parse, 220 s -> 154 s in the same
  session on the 1.73 M cell), accepted, waiting for the commit word.
