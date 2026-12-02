#!/usr/bin/env python3
"""Classify the uncovered observations of a join of an experiment-5 rewrite against the a2a-task specification
program (reading (a)) by the predicates (b) and (b′) (README, Experiment 5, Classification), rev 2b (2026-12-01; rev 2a,
rev 1b 2026-11-30). Shape of classify4.py (experiment 4): a strict reader (joinfmt5), a replay of
the spec program (sim5, a port of spec.rs with the experiment-5 transitions), every residual decided `violation` classified, one
key per residual, an example per key.

Definitions (README, Experiment 5, Classification; ws the server word, wc the client word):
- an AuthRequired item on r: a send `Status{r,t1,AuthRequired,false}`, or for r in 5/6 the snapshot
  `TaskItem{r,t1,AuthRequired}` sent in the `?Subscribe{r}` step;
- an early close of r at (i, j): an AuthRequired item on r at position i, a send `StreamClose{r}` at j > i, no send on
  r strictly between i and j and none after j, and the state committed after the receive of j's step is
  `AuthRequired` (some state of the spec⁺⁺ replay after j's step; the replay is word-driven, so after a divergence its
  states over-approximate, as classify4's);
- a covered prefix: ws[..i] (up to and including the AuthRequired item) equals the same prefix of the server word of
  an observation of the spec export (completed or blocked). The spec export is read once into a set of digests of
  exactly these prefixes (every prefix of a spec server word that ends with an AuthRequired item send).
(b): an early close of stream 1 at (i, j), i the first AuthRequired item on stream 1 (condition 1; condition 3, no
send on stream 1 after j, is part of the early close); ws[..i] covered (2); ws a word of spec⁺ (sim5 plus='b') with
the extra close taken at j's step on stream 1 and nowhere else (4, the exact condition); wc consistent (5): its first
`?Status{1,t1,AuthRequired,false}` is followed by `?StreamClose{1}` with no stream-1 item between, then `!Get{3}`,
`?GetOk{3}`, `!Shutdown` in this order, and a req-2 answer received if wc sends `Cancel{2}`.
(b′): ws has an early close; with i the AuthRequired item of the first one (smallest j), ws[..i] covered; ws a word of
spec⁺⁺ (sim5 plus='bp') on a path with at least one extra close, every extra close of that path being an early close
of the word (same stream, same step; rev 1b).
Notes (never an excuse): the experiment-4 TT placement, a `TaskItem{r,t1,AuthRequired}` first sent in the `?Tap{r}` step
and followed by `StreamClose{r}`: `d-TT-placement` if AuthRequired was a possible committed state before
`?Subscribe{r}`, else `d-TT-snapshot-instant`, each with `n-early-close-after-TT`.

Labels: `R2-b`, `R2-bp` (reading-allowed, never a violation and never a pass); otherwise `n-early-close`
when ws has an early close (noted beside the word), and for diagnosis the first failed condition
of each predicate: `x-b-1` (no early close of stream 1 at its first AuthRequired item), `x-b-2`/`x-bp-2` (prefix not
covered), `x-b-4`/`x-bp-4` (not a word of spec⁺/spec⁺⁺ as required), `x-b-5` (client word inconsistent); `x-bp-0`
(no early close at all). A residual with neither R2 label is `unexcused`.
Rev 2 (the verdict rule: residuals are excused by the experiment-4 list plus the authorisation excuses; anything
else is a finding): every residual also gets the experiment-4 labels of classify4.py, computed by
classify4.classify unchanged over the replay of the E5 spec (sim5, plus=None, in place of sim4), each prefixed `e4:`;
and `k-K1` beside `e4:blocked-keep-working` when the replay's end states include AuthRequired (K1, c0's
open stream), `k-K2` beside `e4:blocked-deferred-tail` (K2). Then exactly one verdict:
  `verdict-excused-auth`  R2-b or R2-bp;
  `verdict-excused-e4`    otherwise, at least one `e4:d-…` label and every `e4:` label a `d-…` difference or a
                          named blocked kind: `blocked-keep-working` with `k-K1`, `blocked-deferred-tail` (`k-K2`),
                          `blocked-Ma` with `e4:d-Ma` (no `v-`, `r-`, `u-`, `err`, no other blocked kind; rev 2a);
  `verdict-finding`       otherwise (an `e4:v-…`/`r-…`/`u-…`/`err` label, or no E4 difference at all).
Rev 2b: `l-R4-final-task`, a label class `l-` (a hit of the specification's labelled restriction R4), not a
verdict: some stream r gets a `TaskItem{r,…}` that is not its first item and then `StreamClose{r}` with no send on r
between (a final Task snapshot before the close), which the labelled restriction R4 (no final Task item before a close)
excludes; the text is ambiguous (S:2979, HTTP+JSON, "MAY optionally resend a final Task snapshot before closing",
against S:187's closed list). The verdict is unchanged.
Limits: one direction only (rewrite ⊆ spec); the spec-only group "(a)-only after an early close" of the
other direction is not computed here.

usage: classify5.py JOIN.out OUT.json --spec SPEC.jsonl
       classify5.py --check-spec SPEC.jsonl
--check-spec: every observation of a spec export must replay under the spec (sim5, plus=None) and have no early
close; prints the counts and exits 1 otherwise.
Output (stdout): `decided …`; `<key> <n>` per key; `any <label> <n>`; `total <n>`. OUT.json: {key: {n, example}}.
"""
import collections, hashlib, json, os, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import joinfmt5, sim5, classify4

AU = 'AuthRequired'
SUBS = (5, 6)
STREAMS = (1, 5, 6)
STREAM_TAGS = ('TaskItem', 'Status', 'StreamClose', 'MessageItem')


def stream_of(d, t, f):
    """The stream a server send belongs to, or None (answers, executor messages, Tap)."""
    if d != 's':
        return None
    if t in STREAM_TAGS or (t == 'Err' and f[0] in STREAMS):
        return f[0]
    return None


def r4_final_task(sw):
    """Rev 2b: the streams r on which a `TaskItem{r,…}` that is not r's first item is
    followed by `StreamClose{r}` with no send on r between them: a final Task snapshot before the close. The design's
    labelled restriction R4 (no final Task item before a close) excludes it; the text is ambiguous
    (S:2979, HTTP+JSON, "MAY optionally resend a final Task snapshot before closing", against S:187's closed list)."""
    hits, seen, pend = set(), collections.Counter(), {}
    for d, t, f in sw:
        r = stream_of(d, t, f)
        if r is None:
            continue
        if t == 'StreamClose' and pend.get(r):
            hits.add(r)
        pend[r] = t == 'TaskItem' and seen[r] > 0
        seen[r] += 1
    return hits


def steps(sw):
    """[(receive, [sends]), …] and, per flat position of sw, its step index (sends before any receive: none)."""
    out, idx = [], []
    for d, t, f in sw:
        if d == 'r':
            out.append(((t, f), []))
        elif out:
            out[-1][1].append((t, f))
        idx.append(len(out) - 1)
    return out, idx


def replay(S, plus):
    """sim5 replay over the steps: (states after each step, index of the first unexplained step or None). When the
    whole word replays, the states after each step are only those on a path that explains the whole word (a backward
    pass over the forward replay's parent links; rev 1a, test agent's DISAGREES 1): a branch that dies later is not a
    committed state. After a divergence the states advance by every branch (an over-approximation, as classify4's)."""
    cur = sim5.initial(auth=True, plus=plus); after, dead = [], None
    parents = []        # per step: {successor key: set of predecessor keys}
    for k, (recv, sends) in enumerate(S):
        if dead is None:
            sig = sim5.signature(sends); nxt = {}; par = {}
            for st in cur:
                for s2, out in sim5.successors(st, recv):
                    if sim5.signature(out) == sig:
                        nxt[s2.key()] = s2; par.setdefault(s2.key(), set()).add(st.key())
            nxt = list(nxt.values())
            parents.append(par)
        else:
            nxt = []
        if not nxt:
            if dead is None:
                dead = k
            nxt = sim5.advance_all(cur, recv) or cur
        cur = nxt
        after.append(cur)
    if dead is None and S:
        alive = {s.key() for s in after[-1]}
        for k in range(len(S) - 1, -1, -1):
            after[k] = [s for s in after[k] if s.key() in alive]
            alive = set().union(*(parents[k].get(x, set()) for x in alive)) if alive else set()
    return after, dead


def au_items(sw, idx, S):
    """Positions of the AuthRequired items: {r: [i, …]}."""
    out = collections.defaultdict(list)
    for i, (d, t, f) in enumerate(sw):
        r = stream_of(d, t, f)
        if r is None:
            continue
        if t == 'Status' and f[2] == AU and f[3] is False:
            out[r].append(i)
        elif t == 'TaskItem' and f[2] == AU and r in SUBS and idx[i] >= 0 and S[idx[i]][0] == ('Subscribe', (r, 't1')):
            out[r].append(i)
    return out


def early_closes(sw, idx, S, after):
    """Every early close (r, i, j) of ws, by j. `after`: the replay's states after each step."""
    res = []
    aus = au_items(sw, idx, S)
    for r, items in aus.items():
        pos = [k for k, (d, t, f) in enumerate(sw) if stream_of(d, t, f) == r]
        for i in items:
            later = [k for k in pos if k > i]
            if not later:
                continue
            j = later[0]
            if sw[j][1] != 'StreamClose' or len(later) != 1:
                continue
            # README, Experiment 5: a snapshot's close in the ?Subscribe{r} step comes before the step's !Tap{r} (rev 1a, test
            # agent's DISAGREES 2; sim5 compares a step's sends without their cross-stream order).
            if sw[i][1] == 'TaskItem' and idx[j] == idx[i] and any(
                    sw[k][0] == 's' and sw[k][1] == 'Tap' and sw[k][2] == (r,) for k in range(i + 1, j)):
                continue
            if any(s.ts == AU for s in after[idx[j]]):
                res.append((r, i, j))
    return sorted(res, key=lambda x: x[2])


def digest(prefix):
    return hashlib.blake2b(repr(tuple(prefix)).encode(), digest_size=16).digest()


def spec_prefixes(server_words):
    """The covered-prefix set: digests of every prefix of a spec server word ending with an AuthRequired item send."""
    out = set()
    for sw in server_words:
        S, idx = steps(sw)
        for r, items in au_items(sw, idx, S).items():
            for i in items:
                out.add(digest(sw[:i + 1]))
    return out


def spec_prefixes_file(path):
    words = []
    out = set()
    with open(path) as fh:
        hdr = json.loads(fh.readline())
        if hdr.get('enumeration') != 'complete':
            sys.exit(f'{path}: header {hdr}')
        for line in fh:
            o = json.loads(line)
            text = json.dumps({k: o[k] for k in ('statuses', 'words', 'counts')}, separators=(',', ':'), ensure_ascii=False)
            st, ev = joinfmt5.word(text)
            out |= spec_prefixes([ev['server']])
    return out


def client_consistent(wc):
    """README, Experiment 5 (b) condition 5 on the client word."""
    a = next((k for k, (d, t, f) in enumerate(wc) if d == 'r' and t == 'Status' and f[0] == 1 and f[2] == AU
              and f[3] is False), None)
    if a is None:
        return False
    nxt = next((k for k in range(a + 1, len(wc)) if wc[k][0] == 'r' and wc[k][2] and wc[k][2][0] == 1), None)
    if nxt is None or wc[nxt][1] != 'StreamClose':
        return False
    want = [('s', 'Get'), ('r', 'GetOk'), ('s', 'Shutdown')]
    it = iter((d, t) for d, t, f in wc[nxt + 1:])
    if not all(x in it for x in want):
        return False
    if any(d == 's' and t == 'Cancel' for d, t, f in wc):
        if not any(d == 'r' and f and f[0] == 2 for d, t, f in wc):
            return False
    return True


def tt_notes(sw, idx, S, after_pp):
    """README, Experiment 5: the TT placement (TaskItem{r,AuthRequired} first in the ?Tap{r} step, then StreamClose{r})."""
    hits = set()
    for r in SUBS:
        pos = [k for k, (d, t, f) in enumerate(sw) if stream_of(d, t, f) == r]
        if not pos:
            continue
        first = pos[0]; d, t, f = sw[first]
        if not (t == 'TaskItem' and f[2] == AU and S[idx[first]][0] == ('Tap', (r,))):
            continue
        if not any(sw[k][1] == 'StreamClose' for k in pos[1:]):
            continue
        ksub = next((k for k, (recv, _) in enumerate(S) if recv == ('Subscribe', (r, 't1'))), None)
        before = after_pp[ksub - 1] if ksub else []
        hits.add('d-TT-placement' if any(s.ts == AU for s in before) else 'd-TT-snapshot-instant')
        hits.add('n-early-close-after-TT')
    return hits


def classify(ev, prefixes):
    """Labels of one residual (a set)."""
    sw = ev['server']; wc = ev.get('client', [])
    S, idx = steps(sw)
    after_b, dead_b = replay(S, 'b')
    after_pp, dead_pp = replay(S, 'bp')
    hits = set()
    ecs = early_closes(sw, idx, S, after_pp)
    # (b)
    aus1 = au_items(sw, idx, S).get(1, [])
    ec1 = [e for e in ecs if e[0] == 1 and aus1 and e[1] == aus1[0]]
    if not ec1:
        hits.add('x-b-1')
    else:
        _, i, j = ec1[0]
        if digest(sw[:i + 1]) not in prefixes:
            hits.add('x-b-2')
        elif dead_b is not None or not any(s.ext == ((1, idx[j]),) for s in after_b[-1]):
            hits.add('x-b-4')
        elif not client_consistent(wc):
            hits.add('x-b-5')
        else:
            hits.add('R2-b')
    # (b′)
    if not ecs:
        hits.add('x-bp-0')
    else:
        _, i, j = ecs[0]
        valid = {(r, idx[jj]) for r, _, jj in ecs}
        if digest(sw[:i + 1]) not in prefixes:
            hits.add('x-bp-2')
        elif dead_pp is not None or not any(
                s.ext and all((r, k) in valid for r, k in s.ext) for s in after_pp[-1]):
            # rev 1b: every extra close on the accepting path must itself be an early close of the
            # word (by its stream and its step); a close sim5 admits but the word's order rules out does not count.
            hits.add('x-bp-4')
        else:
            hits.add('R2-bp')
    if not hits & {'R2-b', 'R2-bp'}:
        hits.add('unexcused')
        if ecs:
            hits.add('n-early-close')
    hits |= tt_notes(sw, idx, S, after_pp)
    if r4_final_task(sw):
        hits.add('l-R4-final-task')
    return hits


def e4_labels(st, ev):
    """classify4.py's labels of one residual over the E5 spec's replay: classify4.classify with sim5 in place of sim4
    (sim5.initial(q3) is the spec, plus=None), prefixed `e4:`; with README, Experiment 5's K1/K2 names beside the blocked kinds."""
    saved = classify4.sim4
    classify4.sim4 = sim5
    try:
        hits, _ = classify4.classify(st, ev)
        end = None
        if 'blocked-keep-working' in hits:
            S4 = classify4.steps(ev['server'])
            _, A, _ = classify4.replay(S4)
            end = A[-1] if A else sim5.initial()
    finally:
        classify4.sim4 = saved
    out = {'e4:' + h for h in hits}
    if end is not None and any(s.ts == AU for s in end):
        out.add('k-K1')
    if 'blocked-deferred-tail' in hits:
        out.add('k-K2')
    return out


def verdict(hits):
    if hits & {'R2-b', 'R2-bp'}:
        return 'verdict-excused-auth'
    e4 = [h[3:] for h in hits if h.startswith('e4:')]
    # The named blocked kinds only (rev 2a): the experiment-5 blocked kinds K1 and K2 (README, Experiment 5), and E4's Ma (with d-Ma);
    # any other blocked kind is a difference neither list names.
    named = {'blocked-keep-working': 'k-K1' in hits, 'blocked-deferred-tail': 'k-K2' in hits,
             'blocked-Ma': 'd-Ma' in e4}
    if any(h.startswith('d-') for h in e4) and all(h.startswith('d-') or named.get(h, False) for h in e4):
        return 'verdict-excused-e4'
    return 'verdict-finding'


def key(hits):
    return '+'.join(sorted(hits)) if hits else 'unclassified'


def check_spec(path):
    n = 0; bad = collections.Counter(); ex = {}
    with open(path) as fh:
        hdr = json.loads(fh.readline())
        if hdr.get('enumeration') != 'complete':
            sys.exit(f'{path}: header {hdr}')
        for line in fh:
            o = json.loads(line); n += 1
            text = json.dumps({k: o[k] for k in ('statuses', 'words', 'counts')}, separators=(',', ':'), ensure_ascii=False)
            st, ev = joinfmt5.word(text)
            sw = ev['server']; S, idx = steps(sw)
            after, dead = replay(S, None)
            labels = set()
            if dead is not None:
                labels.add('x-not-replayed')
            if early_closes(sw, idx, S, after):
                labels.add('x-early-close')
            if labels:
                k = key(labels); bad[k] += 1; ex.setdefault(k, text)
    print(f'check-spec {path}: {n} observations, {sum(bad.values())} not replayed or with an early close')
    for k, c in bad.items():
        print(' ', k, c, ex[k][:600])
    sys.exit(1 if bad else 0)


def main(argv):
    if len(argv) == 2 and argv[0] == '--check-spec':
        check_spec(argv[1])
    if len(argv) != 4 or argv[2] != '--spec':
        sys.exit('usage: classify5.py JOIN.out OUT.json --spec SPEC.jsonl | --check-spec SPEC.jsonl')
    prefixes = spec_prefixes_file(argv[3])
    with open(argv[0]) as fh:
        L = fh.readlines()
    res = joinfmt5.read(L, argv[0])
    for o in ('false-alarm', 'unresolved'):
        c = sum(1 for r in res if r[3] == o)
        if c:
            print('decided', o, c)
    C = collections.Counter(); A = collections.Counter(); ex = {}
    for text, st, ev, o in res:
        if o != 'violation':
            continue
        hits = classify(ev, prefixes)
        hits |= e4_labels(st, ev)
        hits.add(verdict(hits)); k = key(hits)
        C[k] += 1
        for h in hits:
            A[h] += 1
        if k not in ex or len(text) < len(ex[k]):
            ex[k] = text
    for k, c in sorted(C.items()):
        print(k, c)
    for h, c in sorted(A.items()):
        print('any', h, c)
    print('total', sum(C.values()))
    with open(argv[1], 'w') as fh:
        fh.write(json.dumps({k: {'n': C[k], 'example': ex[k]} for k in C}, indent=1))


if __name__ == '__main__':
    main(sys.argv[1:])
