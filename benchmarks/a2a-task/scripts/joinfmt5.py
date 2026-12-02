#!/usr/bin/env python3
"""Strict reader of `conf-join --decide` outputs of the a2a-task benchmark, experiment 5 (in-task authorisation;
columns A/D: roles `client`, `server`, `sub`). A copy of joinfmt4.py (experiment 4) with the vocabulary of rust/src/msgs.rs
added and nothing else changed: the state `AuthRequired`, and the server's receives `AuthRequired{task}` and
`ExecDone{task}`. The exec <-> authority messages are never exported (rust/src/msgs.rs). The rest of this docstring is
joinfmt4's.

Input: the lines of one output of `conf-join --decide SPEC IMPL`, in this order and nothing else:
  1  `spec: tool=T program=… size=… model=M enumeration=complete`
  2  `impl: tool=T' program=… size=… model=M enumeration=complete`   (T, T' traceforge|jmc; M p2p|asyn|cd, equal)
  3  `verdict: violation` iff N > 0, else `verdict: conforms`
  4  `uncovered: N`
  5  `decide: uncovered=N violations=V false_alarms=F unresolved=U max_group=… states=… budget=… decide_ms=…`
     (V + F + U = N; ASCII unsigned decimals without leading zero)
  then N residual blocks: `<class> <word>` (class no-bucket|no-slot|not-found, no word repeated);
     `  decide: D k=K k_min=K' states=S`; and, exactly when D is `violation`, `  witness: …; statuses: …`, a
     linearization of the residual's words (each role's events in word order, byte-equal) with its statuses;
  then `--- measurements` and `key: value` lines (each key once); `uncovered_distinct`, if present, equals N.
A word: the JSON normal form (json.dumps separators (',', ':')), keys `statuses`, `words`, `counts`; roles exactly
ROLES (or ROLES2 for two-role words); a status done|blocked|err; an event exactly one of `s`/`r` with
`{"t":TAG,"f":[…]}` where (role, direction, TAG) is in VOCAB with those field kinds (msgs.rs: req u32 in 1..6,
task "t1", states and codes unit variants, fin a boolean, an `Err` code the string "*"); counts a list of
(R-1)·(number of events) non-negative integers.
Output: read(lines, name) -> list of (text, statuses, events), events {role: [(dir, TAG, fields tuple)]}.
Raises Refused (file name, line) on anything else.
"""
import json, re

class Refused(Exception):
    pass

REQ, TASK, STATE, FIN, CODE, SUBCODE, ERR = 'req', 'task', 'state', 'fin', 'code', 'subcode', 'err'
STATES = ('Submitted', 'Working', 'Completed', 'Canceled', 'AuthRequired')
TO_SERVER = {'Shutdown': (), 'SendStream': (REQ,), 'Cancel': (REQ, TASK), 'Get': (REQ, TASK), 'Submit': (TASK,),
             'Working': (TASK,), 'Completed': (TASK,), 'Canceled': (TASK,), 'Reply': (TASK,),
             'Subscribe': (REQ, TASK), 'Disconnect': (REQ,), 'End': (), 'Tap': (REQ,),
             'AuthRequired': (TASK,), 'ExecDone': (TASK,)}
TO_CLIENT = {'TaskItem': (REQ, TASK, STATE), 'Status': (REQ, TASK, STATE, FIN), 'StreamClose': (REQ,),
             'MessageItem': (REQ,), 'CancelOk': (REQ, TASK, STATE), 'CancelErr': (REQ, CODE),
             'GetOk': (REQ, TASK, STATE), 'Err': (REQ, ERR), 'SubErr': (REQ, SUBCODE), 'Go': (TASK,), 'NoGo': (),
             'Exec': (TASK,), 'CancelCb': (TASK,), 'Shutdown': ()}
ITEMS = ('TaskItem', 'Status', 'StreamClose', 'MessageItem', 'CancelOk', 'CancelErr', 'GetOk', 'Err', 'SubErr')
VOCAB = {}
for t, k in TO_SERVER.items():
    VOCAB[('server', 'r', t)] = k
for t, k in TO_CLIENT.items():
    VOCAB[('server', 's', t)] = k
VOCAB[('server', 's', 'Tap')] = (REQ,)          # the self-message (M16); its receive is a ToServer Tap
for t in ('SendStream', 'Cancel', 'Get', 'Shutdown', 'Disconnect'):
    VOCAB[('client', 's', t)] = TO_SERVER[t]
for t in ('Go', 'NoGo'):
    VOCAB[('client', 's', t)] = TO_CLIENT[t]
for t in ITEMS:
    VOCAB[('client', 'r', t)] = TO_CLIENT[t]
    VOCAB[('sub', 'r', t)] = TO_CLIENT[t]
for t in ('Go', 'NoGo'):
    VOCAB[('sub', 'r', t)] = TO_CLIENT[t]
for t in ('Subscribe', 'Disconnect', 'End'):
    VOCAB[('sub', 's', t)] = TO_SERVER[t]

ROLES = ['client', 'server', 'sub']
ROLES2 = ['client', 'server']
STATUSES = ('done', 'blocked', 'err')
CLASSES = ('no-bucket', 'no-slot', 'not-found')
UINT = r'(?:0|[1-9][0-9]*)'
HDR = [re.compile(p) for p in (
    r'spec: tool=(traceforge|jmc) program=\S+ size=\S+ model=(p2p|asyn|cd) enumeration=complete',
    r'impl: tool=(traceforge|jmc) program=\S+ size=\S+ model=(p2p|asyn|cd) enumeration=complete',
    r'verdict: (conforms|violation)',
    r'uncovered: (0|[1-9][0-9]*)',
    rf'decide: uncovered=({UINT}) violations=({UINT}) false_alarms=({UINT}) unresolved=({UINT}) max_group={UINT}'
    rf' states={UINT} budget={UINT} decide_ms={UINT}')]
DEC = re.compile(rf'  decide: (violation|false-alarm|unresolved) k={UINT} k_min={UINT} states={UINT}')
# `conf-join --merge` (sorted streams) adds this line after `verdict:`; the rest of its output is the same.
MERGE = re.compile(rf'merge: spec_groups={UINT} impl_lines={UINT} max_group_lines={UINT}')
WIT_PREFIX = '  witness: '
KV = re.compile(r'([a-z][a-z0-9_]*):(?: (.*))?')

def _unit(x, names):
    return isinstance(x, dict) and list(x) == ['t', 'f'] and x['t'] in names and x['f'] == []

def _field_ok(kind, x):
    if kind == REQ:
        return type(x) is int and 1 <= x <= 6
    if kind == TASK:
        return x == 't1'
    if kind == STATE:
        return _unit(x, STATES)
    if kind == FIN:
        return type(x) is bool
    if kind == CODE:
        return _unit(x, ('TaskNotCancelable',))
    if kind == SUBCODE:
        return _unit(x, ('TaskNotFound', 'UnsupportedOperation', 'Other'))
    return x == '*'

def _no_dup(pairs):
    keys = [k for k, _ in pairs]
    if len(set(keys)) != len(keys):
        raise Refused(f'duplicate key in {keys}')
    return dict(pairs)

def _freeze(x):
    """Fields as hashable values: a unit variant becomes its name."""
    return x['t'] if isinstance(x, dict) else x

def word(text):
    """Validate one word; return (statuses, events) or raise Refused."""
    try:
        o = json.loads(text, object_pairs_hook=_no_dup)
    except json.JSONDecodeError as e:
        raise Refused(f'not JSON: {e}')
    if json.dumps(o, separators=(',', ':'), ensure_ascii=False) != text:
        raise Refused('not in normal form')
    if not isinstance(o, dict) or list(o) != ['statuses', 'words', 'counts']:
        raise Refused('keys are not statuses, words, counts')
    st, ws, cs = o['statuses'], o['words'], o['counts']
    roles = list(st) if isinstance(st, dict) else None
    if roles not in (ROLES, ROLES2) or any(v not in STATUSES for v in st.values()):
        raise Refused(f'bad statuses {st!r}')
    if not isinstance(ws, dict) or list(ws) != roles or any(not isinstance(w, list) for w in ws.values()):
        raise Refused('bad words object')
    ev = {}
    for role in roles:
        out = []
        for e in ws[role]:
            if not isinstance(e, dict) or list(e) not in (['s'], ['r']):
                raise Refused(f'{role}: event {json.dumps(e)} is not exactly one of s, r')
            d = next(iter(e)); m = e[d]
            if not isinstance(m, dict) or list(m) != ['t', 'f'] or type(m['t']) is not str or not isinstance(m['f'], list):
                raise Refused(f'{role}: event {json.dumps(e)} is not {{"t":TAG,"f":[...]}}')
            kinds = VOCAB.get((role, d, m['t']))
            if kinds is None:
                raise Refused(f'{role}: {d} {m["t"]} is outside the vocabulary')
            f = m['f']
            if len(f) != len(kinds) or not all(_field_ok(k, x) for k, x in zip(kinds, f)):
                raise Refused(f'{role}: event {json.dumps(e)} has bad arity or field types')
            out.append((d, m['t'], tuple(_freeze(x) for x in f)))
        ev[role] = out
    n = sum(len(v) for v in ev.values())
    if not isinstance(cs, list) or len(cs) != (len(roles) - 1) * n or not all(type(c) is int and c >= 0 for c in cs):
        raise Refused('bad counts')
    return st, ev

def witness_ok(line, text, st):
    if not line.startswith(WIT_PREFIX):
        return False
    suffix = ' ; statuses: ' + ' '.join(f'{r}={st[r]}' for r in st)
    body = line[len(WIT_PREFIX):]
    if not body.endswith(suffix):
        return False
    evs = body[:-len(suffix)]
    toks = evs.split(' ') if evs else []
    o = json.loads(text)
    want = {r: [json.dumps(e, separators=(',', ':'), ensure_ascii=False) for e in o['words'][r]] for r in st}
    seq = {r: [] for r in st}
    for t in toks:
        r, sep, j = t.partition(':')
        if not sep or r not in seq:
            return False
        seq[r].append(j)
    return seq == want

def read(lines, name):
    L = [l[:-1] if l.endswith('\n') else l for l in lines]
    # `--merge` output: drop its `merge:` line (4th line) and report file line numbers as written.
    merged = len(L) > 3 and MERGE.fullmatch(L[3]) is not None
    if merged:
        L = L[:3] + L[4:]
    def at(i, msg):
        return Refused(f'{name}:{i + 1 + (1 if merged and i >= 3 else 0)}: {msg}')
    if len(L) < 6:
        raise at(len(L), 'file too short')
    m = []
    for k, rx in enumerate(HDR):
        mk = rx.fullmatch(L[k])
        if not mk:
            raise at(k, f'expected header line {k + 1}, got {L[k][:120]!r}')
        m.append(mk)
    if m[0].group(2) != m[1].group(2):
        raise at(1, 'models differ')
    n = int(m[3].group(1))
    if (m[2].group(1) == 'violation') != (n > 0):
        raise at(2, 'verdict against uncovered')
    du, dv, df, dn = (int(x) for x in m[4].groups())
    if du != n or dv + df + dn != n:
        raise at(4, 'decide counts against uncovered')
    res, seen, dc, i = [], set(), {'violation': 0, 'false-alarm': 0, 'unresolved': 0}, 5
    while i < len(L) and L[i] != '--- measurements':
        sp = L[i].find(' ')
        cls, text = (L[i][:sp], L[i][sp + 1:]) if sp > 0 else (L[i], '')
        if cls not in CLASSES:
            raise at(i, f'unexpected line {L[i][:120]!r}')
        if text in seen:
            raise at(i, 'repeated residual word')
        seen.add(text)
        try:
            st, ev = word(text)
        except Refused as e:
            raise at(i, str(e))
        i += 1
        md = DEC.fullmatch(L[i]) if i < len(L) else None
        if not md:
            raise at(i, 'residual line without its decide line')
        dc[md.group(1)] += 1; i += 1
        if md.group(1) == 'violation':
            if not (i < len(L) and witness_ok(L[i], text, st)):
                raise at(i, 'violation without the printer\'s witness line')
            i += 1
        res.append((text, st, ev, md.group(1)))
    if i >= len(L):
        raise at(i, 'no measurements block')
    kv = {}
    for j in range(i + 1, len(L)):
        if L[j] == '' and j == len(L) - 1:
            continue
        mk = KV.fullmatch(L[j])
        # `merge:` belongs to the header of a `--merge` output only, never to the measurements.
        if not mk or mk.group(1) in kv or mk.group(1) == 'merge':
            raise at(j, f'unexpected measurement line {L[j][:120]!r}')
        kv[mk.group(1)] = mk.group(2) or ''
    if len(res) != n:
        raise at(3, f'uncovered {n}, residual lines {len(res)}')
    if (dc['violation'], dc['false-alarm'], dc['unresolved']) != (dv, df, dn):
        raise at(4, 'decide header against per-line outcomes')
    if 'uncovered_distinct' in kv and kv['uncovered_distinct'] != str(n):
        raise at(i, 'uncovered_distinct against uncovered')
    return res
