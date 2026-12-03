# assert-race

**Family:** synthetic (twin test fixture)  **Source:** written for the test of `--assertions-as-err`, the option that
summarises a failed assertion in a process other than main as that process's status `err`.
**Expected verdict:** not a conformance pair (`spec` and `impl` are the same program); the fixture checks that both
tools export the same summaries for a failed assertion.

## 1. The protocol

Model p2p. Roles `r`, `s1`, `s2`, all visible. `s1` sends `Msg(1)` to `r`, `s2` sends `Msg(2)` to `r`; `r` receives two
messages and asserts, with the message `first message was not from s1`, that the first is `Msg(1)`.
Main spawns the three and awaits them. Two executions, one per order of `r`'s receives:

| receive order | statuses (`r`, `s1`, `s2`) | word of `r` |
|---|---|---|
| 1, 2 | `done`, `done`, `done` | `?Msg(1) ?Msg(2)` |
| 2, 1 | `err`, `done`, `done` | `?Msg(2) ?Msg(1)` (the assertion is not a word element) |

With `--assertions-as-err` both summaries are exported; the run exits 1 and its assertion count is 1.

## 2. Variants

- `invisible`: `r` is invisible and forwards the first message to the visible observer `o` (spawned first) before
  asserting; visible roles `o`, `s1`, `s2`. No `err` in any summary; assertion count 1.
- `main`: the assertion is in main (after awaiting `r`), so the option does not apply: the run fails with exit 1 and
  its export header says `aborted`. Java hands the first message to main in memory (JMC's main performs no
  message-passing event) where Rust sends it, so this variant is never compared across tools.

The planned twin test, once the TraceForge side is added, compares the plain and `invisible` variants as decoded
(statuses, words, counts) sets.

## 3. Files

- `java/`: `bench.assert_race.AssertRace` (variants as the single argument: none, `invisible`, `main`). Needs JMC with
  `--assertions-as-err` (JMC 727e19d1 or later). Run:
  `scripts/jmc-run.sh assert-race 'bench.assert_race.AssertRace' must 0 1 x.jsonl 100 --assertions-as-err`.
- `rust/`: not included yet. The TraceForge side is deferred until the pinned TraceForge has `--assertions-as-err`;
  until then this fixture is Java only.

## 4. Results (JMC 727e19d1, must, `--assertions-as-err`)

| variant | exit | header `enumeration` | summaries |
|---|---|---|---|
| plain | 1 | `complete` | 2: all `done`; `r` = `err` with word `?Msg(2) ?Msg(1)` |
| `invisible` | 1 | `complete` | 2: `o` receives `Msg(1)` or `Msg(2)`, all `done` |
| `main` | 1 | `aborted` | 1 (`first message was not from s1` in iteration 1) |
