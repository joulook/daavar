#!/usr/bin/env python3
"""Classify the uncovered observations of a join against the a2a-task specification program of experiment 4
(columns A-D), rev 2 (2026-11-28). The rules are the rows of SPEC-DESIGN-4.md rev 6b §1.7 (plan/case-studies/a2a/),
written as predicates over the server's word (and `sub`'s word for S:288's first item); every rule is checked and
every hit reported (output shape of plan/case-studies/mcp/fix/scripts/classify.py rev 4).

Rev 2 (log/e4-classify-01-astra.md, 8 MAJOR, 1 MINOR): the committed states come from a replay of the spec program
itself (sim4.py, a port of spec.rs), so alternatives contradicted by a step's sends are eliminated; the Tap step's new
publications are compared under S:668/S:669; the window and Q18 count tail components; TT's three cases and Q16's
terminal-window condition are literal; the S:288 replay is checked independently; I11 across steps; Q3's S:282
exception needs the last published state; (b4)/(b5) are per item and per publication step; (b6) needs the rewrite's
column (a) export; (b3)/(c3) are M9-r4 restrictions; the blocked kinds use the replay's states and the blocked roles.

usage: classify4.py JOIN.out OUT.json [--impl-a IMPL_A.jsonl]
       classify4.py --check-spec SPEC.jsonl
Input: a `conf-join --decide` output read with joinfmt4.read (refused on any deviation). Only residuals decided
`violation` are classified; the others are counted (`decided <outcome> <n>`). IMPL_A: the same rewrite's export of
column (a), used only for (b6)'s attribution.
Output (stdout): `decided …`; `<key> <n>` per key (the '+'-joined sorted labels, `unclassified` when none); `any
<label> <n>`; `total <n>`; `server-word-replayed <n>` (residuals whose server word the spec replay accepts: their
difference lies outside the server word or in the order the replay ignores). OUT.json: {key: {n, replayed, example}}.
--check-spec: every observation of a spec export must replay and get no label other than blocked-*.

Labels (v- violation witness of a §1.7 row; d- difference the design names, not a violation; r- rejected only by a
labelled restriction; u- needs evidence this input lacks; blocked-<kind>; err = a role ended in an error):
  v-S668         streams 1 and r both active (for r's ?Tap step: r's items after its owed buffer), a step sends an
                 update item on one and none on the other
  v-S669         over those steps the update items of 1 and r differ in content or order; also a mixture that
                 breaks r's publication order
  v-window       r accepted, not gone before its close, ?Tap{r} in the word, stream 1 active over the window: the
                 update items stream 1 got strictly between ?Subscribe{r} and ?Tap{r} are not a subsequence, in order,
                 of r's update items before its close
  d-Q18-mixture  owed window components (update items and the close) sent early for some and held for others,
                 within one stream or across streams (one `early` per execution), with r's order intact
  d-TT-placement / d-TT-snapshot-instant / v-S288-replay: TaskItem{r,s} first in the ?Tap{r} step (TT): s committed
                 at ?Subscribe and the window's items after it / s the state at ?Tap only, the window's items all
                 omitted / s the state at ?Tap only, the window's items also sent
  v-S288-first   r's first item (sub's word) is neither TaskItem{r} nor SubErr{r}
  v-S288-snapshot  TaskItem{r,s}, s not a possible committed state before ?Subscribe{r} (TT: nor before ?Tap{r})
  d-Q3-published s is the last state published on stream 1 (S:288 exception); or a stream opened at a committed,
                 unpublished terminal state with s the last published state (S:282 under the published reading);
                 or (rev 2c) the server word replays under Q3's published alternative (sim4 q3=True) and not under the
                 committed reading
  v-S288-replay  r's update items begin with update items stream 1 got before ?Subscribe{r} (Q4)
  v-S286         sub blocked on its last accepted r, no close sent on r, stream 1 got its terminal status or close
                 after ?Subscribe{r}, no Message answer (BC1: no deferral covers it); v-S286-late-tap: before ?Tap{r}
  v-S281         ?Subscribe{r} with no task (no ?SendStream before): an answer other than SubErr{r,TaskNotFound}
  v-I11          a Tap{r} sent with no accepting ?Subscribe{r} at or before its step (a refusal, or none)
  v-S282         ?Subscribe{r} with every possible committed state terminal: a stream opened (not the Q3 case), or a
                 SubErr other than UnsupportedOperation
  d-Q16          ?Tap{r} sends SubErr{r} after an accepted subscribe, the task terminal at ?Tap and not at ?Subscribe
  d-Ma           after the Message answer (MessageItem{1}): GetOk/CancelOk/CancelErr, an accepted subscribe, a status on
                 a subscribe stream, or a subscribe stream left open (§1.5: class Ma, not a violation; it replaces the
                 S:281/S:282/S:286 labels those words would get)
  d-M15-task-rebroadcast  (rev 2e) stream 1's owed Task item is published in a step that also sends a Task item on a
                 subscribe stream that already got its own at ?Subscribe: a labelled difference against M15/Q4 (the
                 Task object is not a broadcast event; SPEC-DESIGN-4 rev 6c §13), not a violation
  d-B16-timing   a subscribe stream open at the Message answer closed later than that step and its ?Tap step (a
                 model-timing rejection; Q12 names only the bare and the error close)
  (b) a ?Disconnect{1} while stream 1 is open; b1-b5 need stream 5 active or pending then:
  v-S670-b1 the disconnect step sends anything; r-M13-b2 a stream-1 item after it; r-M9r4-b3 StreamClose{5} after a
  step leaving every possible state non-terminal (M9-r4); v-S670-b4 a terminal status on one stream and not the other
  in one step (before the disconnect; for a pending r its delivery); v-S670-b5 a status on 5 whose state is not
  committed at its publication step (direct: its step; buffered: the matching window step) or out of order;
  v-S671-b6 / d-b6-shutdown / u-b6-unattributed a CancelCb in the word, attributed by IMPL_A (no CancelCb there without
  a preceding ?Cancel) / not / no IMPL_A; v-S671-b7 GetOk{3,s} with s not a possible state after its step
  (c) v-S670-c1 a ?Disconnect{5} step sends anything (TD2 included); with stream 1 open at the disconnect: r-M13-c2 a
  stream-5 item after it; r-M9r4-c3 StreamClose{1} after a step leaving every possible state non-terminal
  blocked-deferred-tail / blocked-keep-working / blocked-Ma / blocked-other (by the replay's states and roles)
"""
import json, sys, collections, os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import joinfmt4, sim4

TERM = ('Completed', 'Canceled')
SUBS = (5, 6)
STREAM_TAGS = ('TaskItem', 'Status', 'StreamClose', 'MessageItem')

def steps(sw):
    out = []
    for d, t, f in sw:
        if d == 'r':
            out.append(((t, f), []))
        elif out:
            out[-1][1].append((t, f))
    return out

def has(sends, t, r=None):
    return any(tt == t and (r is None or ff[0] == r) for tt, ff in sends)

def is_stream(t, f):
    return t in STREAM_TAGS or (t == 'Err' and f[0] in (1, 5, 6))

def replay(S, q3=False):
    """Spec replay over the steps: (states before each step, states after, index of the first unexplained step or
    None). After a divergence the states advance by every branch (an over-approximation). q3: replay under Q3's
    published alternative (SPEC-DESIGN-4 §2)."""
    cur = sim4.initial(q3); before, after, dead = [], [], None
    for k, (recv, sends) in enumerate(S):
        before.append(cur)
        nxt = sim4.step_all(cur, recv, sends) if dead is None else []
        if not nxt:
            if dead is None:
                dead = k
            nxt = sim4.advance_all(cur, recv) or cur      # a receive no state takes: keep the states
        cur = nxt
        after.append(cur)
    return before, after, dead

def subseq(a, b):
    it = iter(b)
    return all(x in it for x in a)

def classify(st_roles, ev, impl_a_ok=None):
    """Labels of one residual, and whether the spec replay explains its server word."""
    sw = ev['server']; subw = ev.get('sub', [])
    S = steps(sw); n = len(S)
    B, A, dead = replay(S)
    hits = set()
    # Q3 (SPEC-DESIGN-4 §2): a server word the committed reading rejects and the published alternative accepts is a
    # Q3 reading difference ("A rewrite word in region (1) or (2) that the committed reading rejects is a Q3 reading
    # difference").
    if dead is not None and replay(S, q3=True)[2] is None:
        hits.add('d-Q3-published')
    ts = lambda states: {s.ts for s in states}
    allterm = lambda states: bool(states) and all(s.ts in TERM for s in states)
    allnonterm = lambda states: bool(states) and all(s.ts not in TERM and not s.msg for s in states)
    def items(k, r):
        msgstep = has(S[k][1], 'MessageItem', 1)
        out = []
        for t, f in S[k][1]:
            if not (f and type(f[0]) is int and f[0] == r and is_stream(t, f)):
                continue
            if t == 'Status':
                out.append(('S', f[2], f[3]))
            elif t == 'Err' and not msgstep:
                out.append(('E',))
        return out
    def first(t, r=None, frm=0):
        return next((k for k in range(frm, n) if S[k][0][0] == t and (r is None or S[k][0][1][0] == r)), None)
    st1 = []; cur1 = 'U'
    for (t, f), sends in S:
        st1.append(cur1)
        if t == 'SendStream' and cur1 == 'U':
            cur1 = 'A'
        if t == 'Disconnect' and f[0] == 1 and cur1 == 'A':
            cur1 = 'G'
        if has(sends, 'StreamClose', 1) and cur1 == 'A':
            cur1 = 'C'
    msgk = next((k for k in range(n) if has(S[k][1], 'MessageItem', 1)), None)
    disc1 = next((k for k in range(n) if S[k][0] == ('Disconnect', (1,)) and st1[k] == 'A'), None)
    disc5any = next((k for k in range(n) if S[k][0] == ('Disconnect', (5,))), None)       # (c1), TD2
    disc5 = next((k for k in range(n) if S[k][0] == ('Disconnect', (5,)) and st1[k] == 'A'), None)

    info = {}
    for r in SUBS:
        ks = first('Subscribe', r)
        if ks is None:
            continue
        refused = has(S[ks][1], 'SubErr', r)
        kt = first('Tap', r, ks) if not refused else None
        kc = next((k for k in range(ks, n) if has(S[k][1], 'StreamClose', r)), None)
        kd = first('Disconnect', r, ks)
        gone = kd is not None and (kc is None or kd < kc)
        gone_pending = gone and kt is not None and kd < kt
        win = range(ks + 1, kt) if kt is not None else range(0)
        # Stream 1 open at the subscribe: its items in the window are the obligations (a close of stream 1 in the
        # window ends them; a disconnect of stream 1 leaves them partial, still a necessary condition).
        w1_known = kt is not None and st1[ks] == 'A'
        W = [u for k in win for u in items(k, 1)]
        Wclose = any(has(S[k][1], 'StreamClose', 1) for k in win)
        early_upd = [u for k in win for u in items(k, r)]
        early_close = any(has(S[k][1], 'StreamClose', r) for k in win)
        Rr = [u for k in range(ks, (kc + 1) if kc is not None else n) for u in items(k, r)]
        owed_left = max(0, len(W) - len(early_upd)) if w1_known else 0
        tap_items = items(kt, r) if kt is not None else []
        info[r] = dict(ks=ks, refused=refused, kt=kt, kc=kc, kd=kd, gone=gone, gone_pending=gone_pending, win=win,
                       w1_known=w1_known, W=W, Wclose=Wclose, early_upd=early_upd, early_close=early_close, Rr=Rr,
                       tap_new=tap_items[owed_left:], tap_held=tap_items[:owed_left])

    # (b)'s prerequisite: stream 5 accepted, not closed and not gone before ?Disconnect{1} (active or pending then).
    s5 = info.get(5)
    pre5 = disc1 is not None and s5 is not None and not s5['refused'] and s5['ks'] < disc1 \
        and (s5['kc'] is None or s5['kc'] >= disc1) and (s5['kd'] is None or s5['kd'] > disc1)

    # S:668, S:669, (b4): the steps where 1 and r are both active; r's Tap step with its new publications.
    for r, d in info.items():
        if d['refused'] or d['kt'] is None:
            continue
        seq1, seqr = [], []
        end = d['kc'] if d['kc'] is not None else n - 1
        if d['kd'] is not None:
            end = min(end, d['kd'] - 1)
        for k in range(d['kt'], end + 1):
            if st1[k] != 'A' or (disc1 is not None and k >= disc1):
                continue
            u1 = items(k, 1); ur = d['tap_new'] if k == d['kt'] else items(k, r)
            if bool(u1) != bool(ur):
                hits.add('v-S668')
            if pre5 and r == 5 and {u for u in u1 if u[0] == 'S' and u[2]} != {u for u in ur if u[0] == 'S' and u[2]}:
                hits.add('v-S670-b4')
            seq1 += u1; seqr += ur
        if seq1 != seqr:
            hits.add('v-S669')
        # (b4) for a pending stream 5: a terminal status stream 1 got in the window, missing from 5's delivery.
        if pre5 and r == 5 and d['w1_known']:
            if {u for u in d['W'] if u[0] == 'S' and u[2]} - set(d['Rr']):
                hits.add('v-S670-b4')

    # The window, Q18, TT, Q16, S:288.
    any_early, any_held = False, False
    readings = {}                                   # r -> 'C' committed / 'P' published snapshot (where they differ)
    for r, d in info.items():
        if d['refused']:
            continue
        ks, kt, W, Rr = d['ks'], d['kt'], d['W'], d['Rr']
        win_ok = not (kt is not None and d['w1_known'] and not d['gone'] and not subseq(W, Rr))
        r_sends = [(k, t, f) for k in range(ks, n) for t, f in S[k][1]
                   if f and type(f[0]) is int and f[0] == r and is_stream(t, f)]
        tt_case = bool(r_sends) and r_sends[0][1] == 'TaskItem' and kt is not None and r_sends[0][0] == kt \
            and not has(S[ks][1], 'TaskItem', r)
        if tt_case:
            s = r_sends[0][2][2]
            after_ti = [u for k in range(kt, (d['kc'] + 1) if d['kc'] is not None else n) for u in items(k, r)]
            at_sub, at_tap = s in ts(B[ks]), s in ts(B[kt])
            got_all = subseq(W, after_ti); got_none = not any(u in after_ti for u in W)
            if at_sub and got_all:
                hits.add('d-TT-placement')
            elif at_tap and not at_sub and W and got_none:
                hits.add('d-TT-snapshot-instant'); win_ok = True
            elif at_tap and not at_sub and W and got_all:
                hits.add('v-S288-replay')
            elif not (at_sub or at_tap):
                hits.add('v-S288-snapshot')
        if not win_ok:
            hits.add('v-window')
        if kt is not None and d['w1_known'] and (W or d['Wclose']):
            early = len(d['early_upd']) + (1 if d['early_close'] else 0)
            held = 0 if d['gone_pending'] else len(d['tap_held']) + \
                (1 if d['Wclose'] and not d['early_close'] and has(S[kt][1], 'StreamClose', r) else 0)
            if early and held:
                hits.add('d-Q18-mixture' if win_ok else 'v-S669')
            any_early |= early > 0 and not held
            any_held |= held > 0 and not early
        if kt is not None and has(S[kt][1], 'SubErr', r) and allterm(B[kt]) and not allterm(B[ks]):
            hits.add('d-Q16')
        js = next((j for j, (dd, t, f) in enumerate(subw) if dd == 's' and t == 'Subscribe' and f[0] == r), None)
        fi = next(((t, f) for dd, t, f in subw[js + 1:] if dd == 'r' and f and type(f[0]) is int and f[0] == r), None) \
            if js is not None else None
        if fi is not None and fi[0] not in ('TaskItem', 'SubErr'):
            hits.add('d-Ma' if msgk is not None and msgk < ks else 'v-S288-first')
        if not tt_case and has(S[ks][1], 'TaskItem', r):
            s = next(ff[2] for tt, ff in S[ks][1] if tt == 'TaskItem' and ff[0] == r)
            last1 = 'Submitted'
            for k in range(ks):
                for tt, ff in S[k][1]:
                    if tt == 'Status' and ff[0] == 1:
                        last1 = ff[2]
            pub_term = any((tt == 'Status' and ff[3]) or tt == 'StreamClose' for k in range(ks) for tt, ff in S[k][1])
            if msgk is not None and msgk < ks:
                hits.add('d-Ma')
            elif allterm(B[ks]):
                if not pub_term and s == last1:
                    readings[r] = 'P'
                else:
                    hits.add('v-S282')
            elif s not in ts(B[ks]):
                if s == last1:
                    readings[r] = 'P'
                else:
                    hits.add('v-S288-snapshot')
            elif s != last1:
                readings[r] = 'C'
        P1b = [u for k in range(ks) for u in items(k, 1)]
        for j in range(len(P1b)):
            suf = P1b[j:]
            if Rr[:len(suf)] == suf and W[:len(suf)] != suf:
                hits.add('v-S288-replay'); break
    if any_early and any_held:
        hits.add('d-Q18-mixture')
    # Q3 is one reading per execution: a published snapshot is the Q3 difference only if no stream of the same word
    # took the committed one where the two differ; a mixture is an S:288 snapshot violation (Astra e4-classify-04).
    if 'P' in readings.values():
        hits.add('v-S288-snapshot' if 'C' in readings.values() else 'd-Q3-published')

    # M15 / Q4 (coordinator ruling 2026-11-28; SPEC-DESIGN-4 rev 6c §13): stream 1's owed Task item published in a
    # step that also sends a Task item on a subscribe stream r that already got its own at ?Subscribe{r}.
    for r, d in info.items():
        if d['refused'] or not has(S[d['ks']][1], 'TaskItem', r):
            continue
        # stream 1's Task item still owed at ?Subscribe{r} (none sent before it); k = the step that publishes it
        k1 = next((k for k in range(n) if has(S[k][1], 'TaskItem', 1)), None)
        if k1 is not None and k1 > d['ks'] and has(S[k1][1], 'TaskItem', r):
            hits.add('d-M15-task-rebroadcast')

    # S:281, S:282 (refusals), I11.
    accepted = set()
    for k in range(n):
        (t, f), sends = S[k]
        if t == 'Subscribe' and not has(sends, 'SubErr', f[0]):
            accepted.add(f[0])
        for tt, ff in sends:
            if tt == 'Tap' and ff[0] not in accepted:
                hits.add('v-I11')
        if t != 'Subscribe':
            continue
        r = f[0]
        refused = has(sends, 'SubErr', r)
        if refused and has(sends, 'Tap', r):
            hits.add('v-I11')
        code = next((ff[1] for tt, ff in sends if tt == 'SubErr' and ff[0] == r), None)
        if msgk is not None and msgk < k:
            if code != 'TaskNotFound':
                hits.add('d-Ma')
        elif all(s.ts is None for s in B[k]):
            if code != 'TaskNotFound':
                hits.add('v-S281')
        elif allterm(B[k]) and refused and code != 'UnsupportedOperation':
            hits.add('v-S282')

    # The Message answer: Ma and B16.
    if msgk is not None:
        for k in range(msgk + 1, n):
            for tt, ff in S[k][1]:
                if tt in ('GetOk', 'CancelOk', 'CancelErr') or (tt == 'Status' and ff[0] in SUBS):
                    hits.add('d-Ma')
        for r, d in info.items():
            if d['refused'] or d['ks'] > msgk:
                continue
            if d['kc'] is None:
                if not d['gone']:
                    hits.add('d-Ma')
            elif d['kc'] != msgk and d['kc'] != d['kt']:
                hits.add('d-B16-timing')

    # Column (b).
    if disc1 is not None:
        if pre5:
            if S[disc1][1]:
                hits.add('v-S670-b1')
            for k in range(n):
                if has(S[k][1], 'StreamClose', 5) and allnonterm(A[k]):
                    hits.add('r-M9r4-b3')
            kt5 = s5['kt']; wsteps = list(s5['win']); seq5 = []
            for k in range(s5['ks'], n):
                for tt, ff in S[k][1]:
                    if tt != 'Status' or ff[0] != 5:
                        continue
                    seq5.append(ff[2])
                    if kt5 is not None and k == kt5:
                        # buffered: publication step = a window step that could have published it, in order
                        pk = next((j for j in wsteps if ff[2] in ts(A[j]) and (ff[2] not in ts(B[j]) or S[j][0][0] in
                                   ('Working', 'Completed', 'Reply', 'Canceled', 'Cancel', 'Submit', 'Get', 'End',
                                    'Shutdown', 'Subscribe', 'Tap'))), None)
                        if ff[2] == 'Submitted' or pk is None:
                            hits.add('v-S670-b5')
                        else:
                            wsteps = [j for j in wsteps if j > pk]
                    elif ff[2] == 'Submitted' or ff[2] not in ts(A[k]):
                        hits.add('v-S670-b5')
            tpos = [i for i, x in enumerate(seq5) if x in TERM]
            if len(tpos) > 1 or (tpos and tpos[0] != len(seq5) - 1):
                hits.add('v-S670-b5')
        if any(ff and ff[0] == 1 and is_stream(tt, ff) for k in range(disc1 + 1, n) for tt, ff in S[k][1]):
            hits.add('r-M13-b2')
        if any(tt == 'CancelCb' for _, sends in S for tt, ff in sends):
            hits.add({None: 'u-b6-unattributed', True: 'v-S671-b6', False: 'd-b6-shutdown'}[impl_a_ok])
        for k in range(n):
            for tt, ff in S[k][1]:
                if tt == 'GetOk' and ff[0] == 3 and ff[2] not in ts(A[k]):
                    hits.add('v-S671-b7')

    # Column (c): (c1) at any ?Disconnect{5} (TD2 included); (c2), (c3) with stream 1 open at it.
    if disc5any is not None and any(S[k][1] for k in range(n) if S[k][0] == ('Disconnect', (5,))):
        hits.add('v-S670-c1')
    if disc5 is not None:
        if any(ff and ff[0] == 5 and is_stream(tt, ff) for k in range(disc5 + 1, n) for tt, ff in S[k][1]):
            hits.add('r-M13-c2')
        for k in range(n):
            if has(S[k][1], 'StreamClose', 1) and allnonterm(A[k]):
                hits.add('r-M9r4-c3')

    # err, blocked kinds, S:286.
    if any(v == 'err' for v in st_roles.values()):
        hits.add('err')
    blocked = [r for r, v in st_roles.items() if v == 'blocked']
    if blocked:
        end = A[-1] if A else sim4.initial()
        last = max((r for r, d in info.items() if not d['refused']), default=None)
        open_last = last is not None and info[last]['kc'] is None and not info[last]['gone']
        kind = None
        if 'sub' in blocked and open_last:
            if msgk is not None:
                kind = 'blocked-Ma'; hits.add('d-Ma')
            else:
                ks, kt = info[last]['ks'], info[last]['kt']
                pub1 = [k for k in range(ks + 1, n) for tt, ff in S[k][1]
                        if (tt == 'Status' and ff[0] == 1 and ff[3]) or (tt == 'StreamClose' and ff[0] == 1)]
                if pub1:
                    hits.add('v-S286')
                    if kt is not None and pub1[0] < kt:
                        hits.add('v-S286-late-tap')
        if kind is None:
            published = any((tt == 'Status' and ff[3]) or tt == 'StreamClose' for _, sends in S for tt, ff in sends
                            if msgk is None)
            if any(s.unpub is not None for s in end) and not published:
                kind = 'blocked-deferred-tail'
            elif any(s.ts is not None and s.ts not in TERM and not s.msg for s in end):
                kind = 'blocked-keep-working'
            else:
                kind = 'blocked-other'
        hits.add(kind)
    return hits, dead is None

def key(hits):
    return '+'.join(sorted(hits)) if hits else 'unclassified'

def impl_a_attribution(path):
    """True iff no server word of the column-(a) export has a CancelCb without a ?Cancel before it."""
    with open(path) as fh:
        json.loads(fh.readline())
        for line in fh:
            o = json.loads(line); seen_cancel = False
            for e in o['words']['server']:
                d = 'r' if 'r' in e else 's'; m = e[d]
                if d == 'r' and m['t'] == 'Cancel':
                    seen_cancel = True
                if d == 's' and m['t'] == 'CancelCb' and not seen_cancel:
                    return False
    return True

def check_spec(path):
    n = 0; bad = collections.Counter(); ex = {}; blk = collections.Counter(); unrep = 0
    with open(path) as fh:
        hdr = json.loads(fh.readline())
        if hdr.get('enumeration') != 'complete':
            sys.exit(f'{path}: header {hdr}')
        for line in fh:
            o = json.loads(line); n += 1
            text = json.dumps({k: o[k] for k in ('statuses', 'words', 'counts')}, separators=(',', ':'), ensure_ascii=False)
            st, ev = joinfmt4.word(text)
            hits, replayed = classify(st, ev)
            for h in hits:
                if h.startswith('blocked-'):
                    blk[h] += 1
            rest = {h for h in hits if not h.startswith('blocked-')}
            if not replayed:
                rest.add('x-not-replayed'); unrep += 1
            if rest:
                k = key(rest); bad[k] += 1; ex.setdefault(k, text)
    print(f'check-spec {path}: {n} observations, {sum(bad.values())} with a label or not replayed '
          f'({unrep} not replayed); blocked kinds {dict(blk)}')
    for k, c in bad.items():
        print(' ', k, c, ex[k][:600])
    sys.exit(1 if bad else 0)

def main(argv):
    if len(argv) == 2 and argv[0] == '--check-spec':
        check_spec(argv[1])
    impl_a = None
    if len(argv) == 4 and argv[2] == '--impl-a':
        impl_a = impl_a_attribution(argv[3]); argv = argv[:2]
    if len(argv) != 2:
        sys.exit('usage: classify4.py JOIN.out OUT.json [--impl-a IMPL_A.jsonl] | --check-spec SPEC.jsonl')
    with open(argv[0]) as fh:
        L = fh.readlines()
    res = joinfmt4.read(L, argv[0])
    for o in ('false-alarm', 'unresolved'):
        c = sum(1 for r in res if r[3] == o)
        if c:
            print('decided', o, c)
    C = collections.Counter(); A = collections.Counter(); R = collections.Counter(); ex = {}
    for text, st, ev, o in res:
        if o != 'violation':
            continue
        hits, replayed = classify(st, ev, impl_a); k = key(hits)
        C[k] += 1; R[k] += replayed
        for h in hits or {'unclassified'}:
            A[h] += 1
        if k not in ex or len(text) < len(ex[k]):
            ex[k] = text
    for k, c in sorted(C.items()):
        print(k, c)
    for h, c in sorted(A.items()):
        print('any', h, c)
    print('total', sum(C.values()))
    print('server-word-replayed', sum(R.values()))
    data = json.dumps({k: {'n': C[k], 'replayed': R[k], 'example': ex[k]} for k in C}, indent=1)
    with open(argv[1], 'w') as fh:
        fh.write(data)

if __name__ == '__main__':
    main(sys.argv[1:])
