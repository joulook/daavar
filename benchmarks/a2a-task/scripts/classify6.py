#!/usr/bin/env python3
"""Classify the uncovered lines of an E6 join (A2A experiment 6, README, Experiment 6): the cell
spec,n,col-a,auth-c0,part-tasks,done-no,rep-0,cancel-between,sub-2 (roles client, server, sub, sub6), rev 1d (1d: owed-snapshot-only after a failing test; rev 1a/1b after failing tests; 1c after review: R4 eligibility, the early close while AuthRequired, the owed-status shape, missing decides).

usage: classify6.py JOIN.out [OUT.json]

Reads `conf-join [--merge] --decide` output: every residual line `<class> <word JSON>` (class no-bucket, no-slot or
not-found) is classified from its server word; the rest of the output is ignored.

Labels per residual (a set):
- `s668-r` (r in 5, 6): stream r gets `TaskItem{r,t1,Canceled}` and then `StreamClose{r}` with no
  `Status{r,t1,Canceled,true}` sent on r, and at the `?Canceled` step another stream is still active (some stream
  other than r has been opened and not yet closed before that step's first send) — the design's verdict rule (README, Experiment 6):
  a missing owed cancel status with another stream active at generation, S:668, class SM, impl-fail; a snapshot cannot
  discharge the debt.
- `sd5b-early-close-1`: `StreamClose{1}` is sent before the `?Canceled` step (stream 1 closed at the end of the turn):
  the experiment-5 (b) reading difference (README, Experiment 6, "the early stream-1 close is separately experiment-5 (b)").
- `r4-final-task-r` (r in 1, 5, 6): a `TaskItem{r,…}` that is not r's first item followed by `StreamClose{r}` with no
  send on r between (R4's optional final snapshot, labelled, S:2979), only after the owed status `Xr` or where r owed
  none (not active at `?Canceled`) (README, Experiment 6). A stream that owed `Xr` and closes with a snapshot only is not R4; with no other
  stream active it is not S:668 either: label `owed-snapshot-only-r`, verdict `unclassified` (no acceptance member covers
  it, whatever other labels the word has).
`s668-r` is checked for r in 1, 5, 6 (M22-E6: debt for every then-active stream, stream 1 included), and requires r
itself active at the `?Canceled` step; only `Status{r,t1,Canceled,true}` discharges the debt. `sd5b-early-close-1`:
stream 1 closed directly after its AuthRequired status item (no stream-1 send between; README, Experiment 5, "no Au, no excuse"),
while the task is still AuthRequired (before the `?Cancel` step, `?Canceled` and any terminal status), with no
stream-1 send after it. A residual with no following decide line is counted as `decided missing-decide`.
Verdict (exactly one): `finding-s668` if any `s668-r`; else `reading` if `sd5b-early-close-1` or an R4 label; else
`unclassified` (also whenever an `owed-snapshot-only-r` label is present). Only residuals decided `violation` are classified (as classify5); others are counted as `decided …`.
Output: the count per key, `any <label> <n>`, `total <n>`; OUT.json {key: {n, example}}.
"""
import collections, json, sys

CLASSES = ('no-bucket', 'no-slot', 'not-found')
STREAM_TAGS = ('TaskItem', 'Status', 'StreamClose', 'MessageItem', 'Err', 'SubErr')


def events(word):
    out = []
    for e in word:
        d = 's' if 's' in e else 'r'
        m = e[d]
        out.append((d, m['t'], m['f']))
    return out


def stream_of(d, t, f):
    if d == 's' and t in STREAM_TAGS and f and isinstance(f[0], int) and f[0] in (1, 5, 6):
        return f[0]
    return None


def state(f):
    return f[2]['t'] if len(f) > 2 and isinstance(f[2], dict) else None


def classify(server):
    ev = events(server)
    labels = set()
    # the ?Canceled step: index of its receive, and the streams open just before its first send
    kc = next((i for i, (d, t, f) in enumerate(ev) if d == 'r' and t == 'Canceled'), None)
    opened, closed = set(), set()
    open_at_x = None
    for i, (d, t, f) in enumerate(ev):
        if kc is not None and i == kc + 1 and open_at_x is None:
            open_at_x = opened - closed
        r = stream_of(d, t, f)
        if r is None:
            continue
        opened.add(r)
        if t == 'StreamClose':
            closed.add(r)
    if kc is not None and open_at_x is None:
        open_at_x = opened - closed
    # early close of stream 1: closed before any terminal status on it, and before ?Canceled (or with none)
    k_cl1 = next((i for i, (d, t, f) in enumerate(ev) if d == 's' and t == 'StreamClose' and f[0] == 1), None)
    k_term1 = next((i for i, (d, t, f) in enumerate(ev)
                    if d == 's' and t == 'Status' and f[0] == 1 and len(f) > 3 and f[3] is True), None)
    # README, Experiment 5: the close follows an AuthRequired item on stream 1 with no stream-1 send between ("no Au, no excuse")
    prev1 = None
    if k_cl1 is not None:
        prev1 = next((ev[i] for i in range(k_cl1 - 1, -1, -1) if stream_of(*ev[i]) == 1), None)
    au_before = (prev1 is not None and prev1[1] == 'Status' and state(prev1[2]) == 'AuthRequired'
                 and len(prev1[2]) > 3 and prev1[2][3] is False)
    # ... and the task is still AuthRequired: before the ?Cancel step (a cancel commit there makes it terminal, README, Experiment 6
    # B3-A), before ?Canceled and any terminal status; and no stream-1 send after the close (README, Experiment 5)
    kcn = next((i for i, (d, t, f) in enumerate(ev) if d == 'r' and t == 'Cancel'), None)
    after1 = k_cl1 is not None and any(stream_of(*ev[i]) == 1 for i in range(k_cl1 + 1, len(ev)))
    if (k_cl1 is not None and au_before and not after1 and (kcn is None or k_cl1 < kcn)
            and (kc is None or k_cl1 < kc) and (k_term1 is None or k_cl1 < k_term1)):
        labels.add('sd5b-early-close-1')
    for r in (1, 5, 6):
        items = [(i, t, f) for i, (d, t, f) in enumerate(ev) if stream_of(d, t, f) == r]
        if not items:
            continue
        # the owed status Xr = Status{r,t1,Canceled,true}
        x_at = [i for i, t, f in items if t == 'Status' and state(f) == 'Canceled' and len(f) > 3 and f[3] is True]
        has_x = bool(x_at)
        ti_c = [i for i, t, f in items if t == 'TaskItem' and state(f) == 'Canceled']
        cl = [i for i, t, f in items if t == 'StreamClose']
        owed = open_at_x is not None and r in open_at_x          # M22-E6: debt for every then-active stream (README, Experiment 6)
        s668 = bool(ti_c and cl and ti_c[0] < cl[0] and not has_x and owed and (open_at_x - {r}))
        if s668:
            labels.add(f's668-{r}')
        elif ti_c and cl and ti_c[0] < cl[0] and not has_x and owed:
            # owed Xr, closed with a snapshot only, no other stream active: neither S:668 nor R4 (no member covers it)
            labels.add(f'owed-snapshot-only-{r}')
        # R4: a non-first TaskItem directly before the close on r, allowed only after the mandatory status, or where
        # no status was owed (README, Experiment 6); an owed stream that closes with a snapshot only is neither R4 nor (alone) S:668
        for j in range(1, len(items)):
            if items[j][1] == 'StreamClose' and items[j - 1][1] == 'TaskItem' and j - 1 > 0:
                snap = items[j - 1][0]
                if not owed or any(x < snap for x in x_at):
                    labels.add(f'r4-final-task-{r}')
    if any(l.startswith('s668-') for l in labels):
        verdict = 'finding-s668'
    elif any(l.startswith('owed-snapshot-only-') for l in labels):
        verdict = 'unclassified'
    elif 'sd5b-early-close-1' in labels or any(l.startswith('r4-') for l in labels):
        verdict = 'reading'
    else:
        verdict = 'unclassified'
    labels.add('verdict-' + verdict)
    return labels


def main(argv):
    C = collections.Counter(); A = collections.Counter(); ex = {}; other = collections.Counter()
    with open(argv[0]) as fh:
        lines = fh.read().split('\n')
    for i, line in enumerate(lines):
            cls, sp, text = line.partition(' ')
            if cls not in CLASSES or not sp:
                continue
            nxt = lines[i + 1].strip() if i + 1 < len(lines) else ''
            outcome = nxt.split()[1] if nxt.startswith('decide:') and len(nxt.split()) > 1 else 'missing-decide'
            if outcome != 'violation':
                other[outcome] += 1
                continue
            o = json.loads(text)
            k = '+'.join(sorted(classify(o['words']['server'])))
            C[k] += 1
            for l in k.split('+'):
                A[l] += 1
            if k not in ex or len(text) < len(ex[k]):
                ex[k] = text
    for o, c in sorted(other.items()):
        print('decided', o, c)
    for k, c in sorted(C.items()):
        print(k, c)
    for l, c in sorted(A.items()):
        print('any', l, c)
    print('total', sum(C.values()))
    if len(argv) > 1:
        with open(argv[1], 'w') as fh:
            json.dump({k: {'n': C[k], 'example': ex[k]} for k in C}, fh, indent=1)


if __name__ == '__main__':
    main(sys.argv[1:])
