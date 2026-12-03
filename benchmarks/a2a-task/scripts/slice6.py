#!/usr/bin/env python3
"""R6-1 slice counts of A2A experiment 6 (README, Experiment 6) on an export of the cell
<spec|implf>,n,col-a,auth-c0,part-tasks,done-no,rep-0,cancel-between,sub-2[,fix668|,union].

usage: slice6.py EXPORT.jsonl[.gz] core|fixed [--show N]

Selects observations whose words satisfy the slice predicates jointly, then counts distinct words per role
(server, client, sub, sub6) by status. Expected: core 30 240 / 3 / 1 / 1 on the core spec export; fixed 1 440 / 1 / 1 / 1
on the union spec export (the design's count) and on the `fix668` implf export (the fixed path the fix takes); zero
blocked. The unfixed `implf` export has no line in the core slice.

Shared predicates (server word):
- prefix (B8=2): ?SendStream !Exec ?Submit !TaskItem{1,t1,Submitted} ?AuthRequired !Status{1,t1,AuthRequired,false}
  ?ExecDone ;
- each subscription r in 5,6 is accepted with !TaskItem{r,t1,AuthRequired} then !Tap{r} in its ?Subscribe{r} step;
- both ?Tap{5} and ?Tap{6} are received before the single ?Cancel{2};
- the ?Cancel step sends exactly !CancelCb{t1} (B3-D: the cancel is taken);
- the ?Canceled step sends the whole tail and the answer (listed per slice below), each Status{r,..,Canceled,true}
  before its StreamClose{r}, and nothing else;
- no TaskItem on any stream other than the three initial ones (no final snapshots), no StreamClose before the
  ?Canceled step except Cl1 in the fixed slice's ?ExecDone step;
- after ?Canceled: ?End, ?SubEnd{6}, ?Get{3} (answered at once by !GetOk{3,t1,Canceled}) and ?Shutdown in any order with
  Get before Shutdown; the word ends with !Shutdown (to the executor), sent in the step that completes the end
  condition (the last of ?End, ?SubEnd{6}, ?Shutdown).
Core: no send in the ?ExecDone step; the ?Canceled step sends X1 Cl1 X5 Cl5 X6 Cl6 CancelOk; client prefix
  !SendStream ?TaskItem{1} ?Status{1,AuthRequired} !Go !Go.
Fixed: the ?ExecDone step sends exactly !StreamClose{1}; no later stream-1 item; the ?Canceled step sends X5 Cl5 X6 Cl6
  CancelOk; client prefix !SendStream ?TaskItem{1} ?Status{1,AuthRequired} ?StreamClose{1} !Go !Go.
"""
import collections, gzip, json, sys


def opener(path):
    with open(path, 'rb') as f:
        magic = f.read(2)
    return gzip.open(path, 'rt') if magic == b'\x1f\x8b' else open(path)


def ev(e):
    d = 's' if 's' in e else 'r'
    m = e[d]
    if m is None:  # a receive of nothing (⊥)
        return d, None, ()
    return d, m['t'], tuple(json.dumps(x, sort_keys=True) for x in m['f'])


def arg0(r):
    """The first field of an event, decoded (None when it has none)."""
    return json.loads(r[2][0]) if r[2] else None


def st(name):
    return json.dumps({'f': [], 't': name}, sort_keys=True)


T1 = json.dumps('t1')


def is_(e, d, t, *f):
    return e[0] == d and e[1] == t and (not f or e[2][:len(f)] == tuple(json.dumps(x, sort_keys=True) if not isinstance(x, str) or not x.startswith('{') else x for x in f))


def steps(w):
    out = []
    for e in w:
        if e[0] == 'r':
            out.append((e, []))
        elif out:
            out[-1][1].append(e)
        else:
            out.append((None, [e]))
    return out


def status(r, state, fin):
    return ('s', 'Status', (json.dumps(r), T1, st(state), json.dumps(fin)))


def close(r):
    return ('s', 'StreamClose', (json.dumps(r),))


def taskitem(r, state):
    return ('s', 'TaskItem', (json.dumps(r), T1, st(state)))


def server_ok(w, kind):
    S = steps(w)
    if not S or S[0][0] is None:
        return False
    recv = [s[0] for s in S]
    names = [r[1] for r in recv]
    # prefix
    if names[:4] != ['SendStream', 'Submit', 'AuthRequired', 'ExecDone']:
        return False
    if S[0][1] != [('s', 'Exec', (T1,))]:
        return False
    if S[1][1] != [taskitem(1, 'Submitted')]:
        return False
    if S[2][1] != [status(1, 'AuthRequired', False)]:
        return False
    if kind == 'core' and S[3][1] != []:
        return False
    if kind == 'fixed' and S[3][1] != [close(1)]:
        return False
    # subscriptions, taps, cancel
    seen = {}
    for i, (r, sends) in enumerate(S):
        if r[1] == 'Subscribe':
            rq = json.loads(r[2][0])
            if sends != [taskitem(rq, 'AuthRequired'), ('s', 'Tap', (json.dumps(rq),))]:
                return False
            seen.setdefault(('sub', rq), i)
        if r[1] == 'Tap':
            seen.setdefault(('tap', json.loads(r[2][0])), i)
        if r[1] == 'Cancel':
            seen.setdefault('cancel', i)
        if r[1] == 'Canceled':
            seen.setdefault('canceled', i)
    for k in [('sub', 5), ('sub', 6), ('tap', 5), ('tap', 6), 'cancel', 'canceled']:
        if k not in seen:
            return False
    if not (seen[('tap', 5)] < seen['cancel'] and seen[('tap', 6)] < seen['cancel'] and seen['cancel'] < seen['canceled']):
        return False
    if names.count('Cancel') != 1 or names.count('Subscribe') != 2 or names.count('Tap') != 2:
        return False
    if arg0(S[seen['cancel']][0]) != 2 or S[seen['cancel']][1] != [('s', 'CancelCb', (T1,))]:
        return False
    # nothing else sent between ?ExecDone and ?Canceled except the subscribe steps' sends
    for i in range(4, seen['canceled']):
        r, sends = S[i]
        if r[1] not in ('Subscribe', 'Tap', 'Cancel'):
            return False
        if r[1] == 'Tap' and sends:
            return False
    # the ?Canceled step: the tail and the answer, each status before its close
    tail = S[seen['canceled']][1]
    streams = (1, 5, 6) if kind == 'core' else (5, 6)
    want = {status(r, 'Canceled', True) for r in streams} | {close(r) for r in streams} | {('s', 'CancelOk', (json.dumps(2), T1, st('Canceled')))}
    if len(tail) != len(want) or set(tail) != want:
        return False
    for r in streams:
        if tail.index(status(r, 'Canceled', True)) > tail.index(close(r)):
            return False
    # after: End, SubEnd{6}, Get{3} (+GetOk), Shutdown, then !Shutdown last
    rest = S[seen['canceled'] + 1:]
    rn = [r[1] for r, _ in rest]
    if sorted(rn) != sorted(['End', 'SubEnd', 'Get', 'Shutdown']):
        return False
    if any((r[1] == 'SubEnd' and arg0(r) != 6) or (r[1] == 'Get' and arg0(r) != 3) for r, _ in rest):
        return False
    if rn.index('Get') > rn.index('Shutdown'):
        return False
    # the executor's !Shutdown ends the word, in the step that completes the end condition (the last of
    # ?End, ?SubEnd{6}, ?Shutdown); every other step after ?Canceled sends nothing but Get's answer
    for j, (r, sends) in enumerate(rest):
        last = j == len(rest) - 1
        if r[1] == 'Get':
            if sends != [('s', 'GetOk', (json.dumps(3), T1, st('Canceled')))]:
                return False
            if last:
                return False
        elif last:
            if sends != [('s', 'Shutdown', ())]:
                return False
        elif sends:
            return False
    return True


def client_ok(w, kind):
    want = [('s', 'SendStream', (json.dumps(1),)), ('r', 'TaskItem', (json.dumps(1), T1, st('Submitted'))),
            ('r', 'Status', (json.dumps(1), T1, st('AuthRequired'), json.dumps(False)))]
    if kind == 'fixed':
        want.append(('r', 'StreamClose', (json.dumps(1),)))
    want += [('s', 'Go', (T1,)), ('s', 'Go', (T1,))]
    return w[:len(want)] == want


def main(argv):
    path, kind = argv[0], argv[1]
    show = int(argv[3]) if len(argv) > 3 and argv[2] == '--show' else 0
    words = {r: {} for r in ('server', 'client', 'sub', 'sub6')}
    n = sel = 0
    roles = None
    with opener(path) as f:
        hdr = json.loads(f.readline())
        for line in f:
            o = json.loads(line); n += 1
            W = {r: [ev(e) for e in o['words'][r]] for r in o['words']}
            roles = roles or list(W)
            if not (server_ok(W['server'], kind) and client_ok(W['client'], kind)):
                continue
            sel += 1
            for r in words:
                if r in W:
                    words[r].setdefault(json.dumps(o['words'][r], sort_keys=True), set()).add(o['statuses'][r])
    tally = lambda d: dict(collections.Counter('/'.join(sorted(v)) for v in d.values()))
    print('header size:', hdr.get('size'), 'enumeration:', hdr.get('enumeration'), 'roles:', roles,
          'observations:', n, 'in slice:', sel)
    for r in words:
        print(f'{kind} {r} words: {len(words[r])} {tally(words[r])}')
    if show:
        for r in ('client', 'sub', 'sub6'):
            for k in list(words[r])[:show]:
                print(r + ':', k[:400])


if __name__ == '__main__':
    main(sys.argv[1:])
