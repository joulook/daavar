#!/usr/bin/env python3
"""Unit test of classify4.py: a hand-made `conf-join --decide` output with one residual word per class of
SPEC-DESIGN-4 rev 6b §1.7 (plus spec words that must get no label, and a false-alarm block that must not be
classified). Run: python3 -I classify4_test.py   (exit 0 iff every vector gives exactly its expected labels)."""
import json, os, re, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import joinfmt4, classify4

UNITS = set(joinfmt4.STATES) | {'TaskNotCancelable', 'TaskNotFound', 'UnsupportedOperation', 'Other'}

def events(s):
    """`?Subscribe{5,t1} !Status{5,t1,Working,false}` -> JSON events (states and codes as unit variants)."""
    out = []
    for d, t, fs in re.findall(r'([?!])(\w+)\{([^}]*)\}', s):
        f = []
        for x in (fs.split(',') if fs else []):
            if x.isdigit():
                f.append(int(x))
            elif x in ('true', 'false'):
                f.append(x == 'true')
            elif x in UNITS:
                f.append({'t': x, 'f': []})
            else:
                f.append(x)
        out.append({'s' if d == '!' else 'r': {'t': t, 'f': f}})
    return out

def word_text(server, sub='', client='!SendStream{1}', statuses=('done', 'done', 'done')):
    ws = {'client': events(client), 'server': events(server), 'sub': events(sub)}
    n = sum(len(v) for v in ws.values())
    o = {'statuses': dict(zip(joinfmt4.ROLES, statuses)), 'words': ws, 'counts': [0] * (2 * n)}
    return json.dumps(o, separators=(',', ':'))

def witness(text):
    o = json.loads(text)
    evs = [f'{r}:{json.dumps(e, separators=(",", ":"))}' for r in joinfmt4.ROLES for e in o['words'][r]]
    return joinfmt4.WIT_PREFIX + ' '.join(evs) + ' ; statuses: ' + ' '.join(f'{r}={o["statuses"][r]}' for r in joinfmt4.ROLES)

def join_lines(viol, fa=()):
    n = len(viol) + len(fa)
    out = ['spec: tool=traceforge program=a2a-task size=n,col-a model=p2p enumeration=complete',
           'impl: tool=traceforge program=a2a-task size=n,col-a model=p2p enumeration=complete',
           f'verdict: {"violation" if n else "conforms"}', f'uncovered: {n}',
           f'decide: uncovered={n} violations={len(viol)} false_alarms={len(fa)} unresolved=0 max_group=0 states=0 budget=1 decide_ms=0']
    for t in viol:
        out += [f'no-bucket {t}', '  decide: violation k=0 k_min=0 states=0', witness(t)]
    for t in fa:
        out += [f'no-bucket {t}', '  decide: false-alarm k=0 k_min=0 states=0']
    return out + ['--- measurements', 'wall_ms: 1', f'uncovered_distinct: {n}']

SS = '?SendStream{1} !TaskItem{1,t1,Submitted} !Exec{t1}'
SUB5 = '?Subscribe{5,t1} !TaskItem{5,t1,Submitted} !Tap{5}'
SUBW = '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Submitted}'
W1, W5 = '!Status{1,t1,Working,false}', '!Status{5,t1,Working,false}'
C1, C5 = '!Status{1,t1,Completed,true}', '!Status{5,t1,Completed,true}'
CL = '!StreamClose{1} !StreamClose{5}'
BLK = ('blocked', 'blocked', 'blocked')
CBLK = ('blocked', 'blocked', 'done')
VECTORS = [
    # (name, server, sub, statuses, expected labels)
    ('S668+S669', f'{SS} {SUB5} ?Tap{{5}} ?Working{{t1}} {W1} ?Completed{{t1}} {C1} {C5} {CL}', SUBW, None,
     {'v-S668', 'v-S669'}),
    ('S669 only', f'{SS} {SUB5} ?Tap{{5}} ?Working{{t1}} {W1} !Err{{5,*}} ?Completed{{t1}} {C1} {C5} {CL}', SUBW, None,
     {'v-S669'}),
    ('window', f'{SS} {SUB5} ?Working{{t1}} {W1} ?Tap{{5}} ?Completed{{t1}} {C1} {C5} {CL}', SUBW, None, {'v-window'}),
    ('spec buffered (none)', f'{SS} {SUB5} ?Working{{t1}} {W1} ?Tap{{5}} {W5} ?Completed{{t1}} {C1} {C5} {CL}', SUBW, None, set()),
    ('spec early (none)', f'{SS} {SUB5} ?Working{{t1}} {W1} {W5} ?Tap{{5}} ?Completed{{t1}} {C1} {C5} {CL}', SUBW, None, set()),
    ('Q18 mixture', f'{SS} {SUB5} ?Working{{t1}} {W1} {W5} ?Working{{t1}} {W1} ?Tap{{5}} {W5} ?Completed{{t1}} {C1} {C5} {CL}',
     SUBW, None, {'d-Q18-mixture'}),
    ('TT placement', f'{SS} ?Subscribe{{5,t1}} !Tap{{5}} ?Tap{{5}} !TaskItem{{5,t1,Submitted}} ?Completed{{t1}} {C1} {C5} {CL}',
     SUBW, None, {'d-TT-placement'}),
    ('TT snapshot-instant', f'{SS} ?Subscribe{{5,t1}} !Tap{{5}} ?Working{{t1}} {W1} ?Tap{{5}} !TaskItem{{5,t1,Working}} '
     f'?Completed{{t1}} {C1} {C5} {CL}', '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Working}', None, {'d-TT-snapshot-instant'}),
    ('S288 first item', f'{SS} ?Subscribe{{5,t1}} !Status{{5,t1,Submitted,false}} !Tap{{5}} ?Tap{{5}}',
     '?Go{t1} !Subscribe{5,t1} ?Status{5,t1,Submitted,false}', None, {'v-S288-first'}),
    ('S288 snapshot', f'{SS} ?Working{{t1}} {W1} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Completed}} !Tap{{5}} ?Tap{{5}} '
     f'?Completed{{t1}} {C1} {C5} {CL}', '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Completed}', None, {'v-S288-snapshot'}),
    ('Q3 published (snapshot)', f'{SS} ?Working{{t1}} {SUB5} ?Tap{{5}} ?Completed{{t1}} {C1} {C5} {CL}', SUBW, None,
     {'d-Q3-published'}),
    ('S288 replay', f'{SS} ?Working{{t1}} {W1} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Working}} !Tap{{5}} ?Tap{{5}} {W5} '
     f'?Completed{{t1}} {C1} {C5} {CL}', '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Working}', None,
     {'v-S288-replay', 'v-S668', 'v-S669'}),
    ('late tap', f'{SS} ?Working{{t1}} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Working}} !Tap{{5}} ?Completed{{t1}} {C1} '
     f'!StreamClose{{1}} ?Tap{{5}}', '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Working}', ('done', 'blocked', 'blocked'),
     {'v-window', 'v-S286', 'v-S286-late-tap', 'blocked-other'}),
    ('S286 (after the attach)', f'{SS} {SUB5} ?Tap{{5}} ?Completed{{t1}} {C1} !StreamClose{{1}}', SUBW, ('done', 'blocked', 'blocked'),
     {'v-S668', 'v-S669', 'v-S286', 'blocked-other'}),
    ('S281', '?Subscribe{5,t1} !SubErr{5,UnsupportedOperation} ?SendStream{1} !TaskItem{1,t1,Submitted} !Exec{t1}',
     '!Subscribe{5,t1} ?SubErr{5,UnsupportedOperation}', None, {'v-S281'}),
    ('I11', '?Subscribe{5,t1} !SubErr{5,TaskNotFound} !Tap{5} ?Tap{5}', '!Subscribe{5,t1} ?SubErr{5,TaskNotFound}', None,
     {'v-I11'}),
    ('S282', f'{SS} ?Completed{{t1}} {C1} !StreamClose{{1}} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Completed}} !Tap{{5}} ?Tap{{5}} !StreamClose{{5}}',
     '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Completed}', None, {'v-S282'}),
    ('Q3 published (S282)', f'{SS} ?Working{{t1}} {W1} ?Completed{{t1}} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Working}} !Tap{{5}} ?Tap{{5}}',
     '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Working}', ('blocked', 'blocked', 'blocked'),
     {'d-Q3-published', 'blocked-deferred-tail'}),
    ('Q16', f'{SS} {SUB5} ?Completed{{t1}} {C1} !StreamClose{{1}} ?Tap{{5}} !SubErr{{5,UnsupportedOperation}}', SUBW, None,
     {'d-Q16', 'v-window'}),
    ('Tap SubErr, no terminal (no Q16)', f'{SS} {SUB5} ?Tap{{5}} !SubErr{{5,UnsupportedOperation}}', SUBW, None, set()),
    ('Ma (GetOk)', '?SendStream{1} !Exec{t1} ?Reply{t1} !MessageItem{1} !StreamClose{1} ?Get{3,t1} !GetOk{3,t1,Submitted}',
     '', None, {'d-Ma'}),
    ('B16 late', '?SendStream{1} !Exec{t1} ?Subscribe{5,t1} !TaskItem{5,t1,Submitted} !Tap{5} ?Tap{5} ?Reply{t1} '
     '!MessageItem{1} !StreamClose{1} ?Get{3,t1} !Err{3,*} !StreamClose{5}', '!Subscribe{5,t1} ?TaskItem{5,t1,Submitted}',
     None, {'d-B16-timing'}),
    ('spec B16 (none)', '?SendStream{1} !Exec{t1} ?Subscribe{5,t1} !TaskItem{5,t1,Submitted} !Tap{5} ?Tap{5} ?Reply{t1} '
     '!MessageItem{1} !StreamClose{1} !Err{5,*} !StreamClose{5}', '!Subscribe{5,t1} ?TaskItem{5,t1,Submitted}', None, set()),
    ('b1 b2 b6 b7', f'{SS} {SUB5} ?Tap{{5}} ?Disconnect{{1}} !CancelCb{{t1}} ?Working{{t1}} {W1} ?Get{{3,t1}} !GetOk{{3,t1,Completed}}',
     SUBW, None, {'v-S670-b1', 'r-M13-b2', 'u-b6-unattributed', 'v-S671-b7'}),
    ('b3 b5', f'{SS} {SUB5} ?Tap{{5}} ?Disconnect{{1}} ?Working{{t1}} {C5} !StreamClose{{5}}', SUBW, None,
     {'r-M9r4-b3', 'v-S670-b5'}),
    ('b4', f'{SS} {SUB5} ?Tap{{5}} ?Completed{{t1}} {C1} ?Disconnect{{1}}', SUBW, None, {'v-S668', 'v-S669', 'v-S670-b4'}),
    ('c1 c2 c3', f'{SS} {SUB5} ?Tap{{5}} ?Disconnect{{5}} !StreamClose{{1}} ?Working{{t1}} {W5}', SUBW, None,
     {'v-S670-c1', 'r-M13-c2', 'r-M9r4-c3'}),
    # Astra e4-classify-01 counterexamples and the missing cases (finding 9).
    ('A1: Tap-step publication missing on r', f'{SS} {SUB5} ?Completed{{t1}} ?Tap{{5}} {C1} !StreamClose{{1}} !StreamClose{{5}}',
     SUBW, None, {'v-S668', 'v-S669'}),
    ('A1 spec: Tap-step release on both (none)', f'{SS} {SUB5} ?Completed{{t1}} ?Tap{{5}} {C1} {C5} {CL}', SUBW, None, set()),
    ('A2: tail-only mixture', f'{SS} {SUB5} ?Working{{t1}} {W1} {W5} ?Completed{{t1}} !StreamClose{{1}} ?Tap{{5}} !StreamClose{{5}}',
     SUBW, None, {'d-Q18-mixture'}),
    ('cross-stream mixture (c)', f'{SS} {SUB5} ?Working{{t1}} {W1} {W5} ?Disconnect{{5}} ?Tap{{5}} ?Subscribe{{6,t1}} '
     '!TaskItem{6,t1,Working} !Tap{6} ?Working{t1} !Status{1,t1,Working,false} ?Tap{6} !Status{6,t1,Working,false} '
     '?Completed{t1} !Status{1,t1,Completed,true} !Status{6,t1,Completed,true} !StreamClose{1} !StreamClose{6}',
     '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Submitted} !Disconnect{5} !Subscribe{6,t1} ?Status{5,t1,Working,false} '
     '?TaskItem{6,t1,Working}', None, {'d-Q18-mixture'}),
    ('A4: eliminated branch, snapshot Canceled', f'{SS} ?Working{{t1}} {W1} ?Cancel{{2,t1}} !CancelCb{{t1}} ?Working{{t1}} {W1} '
     '?Subscribe{5,t1} !TaskItem{5,t1,Canceled} !Tap{5}', '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Canceled}', None,
     {'v-S288-snapshot'}),
    ('A6: buffered Status5(Submitted) after disconnect', f'{SS} {SUB5} ?Disconnect{{1}} ?Working{{t1}} ?Tap{{5}} '
     '!Status{5,t1,Submitted,false}', SUBW, None, {'v-S670-b5'}),
    ('b5 spec buffered after disconnect (none)', f'{SS} {SUB5} ?Disconnect{{1}} ?Working{{t1}} ?Tap{{5}} {W5}', SUBW, None, set()),
    ('pending b4', f'{SS} {SUB5} ?Completed{{t1}} {C1} ?Disconnect{{1}} ?Tap{{5}} !StreamClose{{5}}', SUBW, None,
     {'v-window', 'v-S670-b4'}),
    ('b4 prerequisite: 5 closed before the disconnect', f'{SS} {SUB5} ?Tap{{5}} ?Completed{{t1}} {C1} !StreamClose{{5}} '
     '?Disconnect{1}', SUBW, None, {'v-S668', 'v-S669'}),
    ('A2-1: obligation kept after stream 1 closes', f'{SS} {SUB5} ?Completed{{t1}} {C1} !StreamClose{{1}} ?Get{{3,t1}} '
     '!GetOk{3,t1,Completed} ?Tap{5} !StreamClose{5}', SUBW, None, {'v-window'}),
    ('A2-2: mixture after stream 1 closes', f'{SS} {SUB5} ?Working{{t1}} {W1} {W5} ?Completed{{t1}} !StreamClose{{1}} '
     '?Get{3,t1} !GetOk{3,t1,Completed} ?Tap{5} !StreamClose{5}', SUBW, None, {'d-Q18-mixture'}),
    ('TT replay', f'{SS} ?Subscribe{{5,t1}} !Tap{{5}} ?Working{{t1}} {W1} ?Tap{{5}} !TaskItem{{5,t1,Working}} {W5} '
     f'?Completed{{t1}} {C1} {C5} {CL}', '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Working}', None, {'v-S288-replay'}),
    ('TT invalid snapshot', f'{SS} ?Subscribe{{5,t1}} !Tap{{5}} ?Tap{{5}} !TaskItem{{5,t1,Canceled}} ?Completed{{t1}} {C1} {C5} {CL}',
     '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Canceled}', None, {'v-S288-snapshot'}),
    ('(c4) stream 6 misses an item', f'{SS} {SUB5} ?Tap{{5}} ?Disconnect{{5}} ?Subscribe{{6,t1}} !TaskItem{{6,t1,Submitted}} '
     f'!Tap{{6}} ?Tap{{6}} ?Working{{t1}} {W1} ?Completed{{t1}} {C1} !Status{{6,t1,Completed,true}} !StreamClose{{1}} '
     '!StreamClose{6}', '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Submitted} !Disconnect{5} !Subscribe{6,t1} '
     '?TaskItem{6,t1,Submitted}', None, {'v-S668', 'v-S669'}),
    ('TD2 send', f'{SS} {SUB5} ?Tap{{5}} ?Completed{{t1}} {C1} {C5} {CL} ?Disconnect{{5}} !Status{{1,t1,Completed,true}}',
     SUBW, None, {'v-S670-c1'}),
    ('delayed I11', '?Subscribe{5,t1} !SubErr{5,TaskNotFound} ?SendStream{1} !TaskItem{1,t1,Submitted} !Exec{t1} !Tap{5}',
     '!Subscribe{5,t1} ?SubErr{5,TaskNotFound}', None, {'v-I11'}),
    ('Q3 published, region (2) by replay', f'{SS} ?Working{{t1}} {W1} ?Cancel{{2,t1}} !CancelCb{{t1}} ?Subscribe{{5,t1}} '
     '!TaskItem{5,t1,Working} !Tap{5} ?Tap{5} ?Completed{t1} !Err{1,*} !Err{5,*} !StreamClose{1} !StreamClose{5}',
     '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Working}', None, {'d-Q3-published'}),
    ('mixed Q3 readings (committed on 5, published on 6)', f'{SS} ?Working{{t1}} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Working}} '
     '!Tap{5} ?Tap{5} ?Disconnect{5} ?Subscribe{6,t1} !TaskItem{6,t1,Submitted} !Tap{6} ?Tap{6}',
     '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Working} !Disconnect{5} !Subscribe{6,t1} ?TaskItem{6,t1,Submitted}', None,
     {'v-S288-snapshot'}),
    ('M15 Task-object rebroadcast (Rust col-d)', '?SendStream{1} !Exec{t1} ?Subscribe{5,t1} !TaskItem{5,t1,Submitted} !Tap{5} '
     '?Submit{t1} !TaskItem{1,t1,Submitted} !TaskItem{5,t1,Submitted} ?Completed{t1} !Status{1,t1,Completed,true} '
     '!Status{5,t1,Completed,true} !StreamClose{1} !StreamClose{5} ?Tap{5}', '!Subscribe{5,t1} ?TaskItem{5,t1,Submitted} '
     '?TaskItem{5,t1,Submitted}', None, {'d-M15-task-rebroadcast'}),
    ('Task items repeated, stream 1 not owed (no M15 label)', f'{SS} {SUB5} ?Tap{{5}} ?Submit{{t1}} !TaskItem{{1,t1,Submitted}} '
     '!TaskItem{5,t1,Submitted}', SUBW, None, set()),
    ('spec RQ, Task item on stream 1 only (none)', '?SendStream{1} !Exec{t1} ?Subscribe{5,t1} !TaskItem{5,t1,Submitted} !Tap{5} '
     '?Submit{t1} !TaskItem{1,t1,Submitted} ?Completed{t1} !Status{1,t1,Completed,true} !Status{5,t1,Completed,true} '
     '!StreamClose{1} !StreamClose{5} ?Tap{5}', '!Subscribe{5,t1} ?TaskItem{5,t1,Submitted}', None, set()),
    ('blocked deferred tail', f'{SS} ?Completed{{t1}}', '', CBLK, {'blocked-deferred-tail'}),
    ('blocked keep working', f'{SS} ?Working{{t1}} {W1}', '', CBLK, {'blocked-keep-working'}),
    ('blocked Ma', '?SendStream{1} !Exec{t1} ?Reply{t1} !MessageItem{1} !StreamClose{1} ?Subscribe{5,t1} '
     '!TaskItem{5,t1,Submitted} !Tap{5} ?Tap{5}', '?NoGo{} !Subscribe{5,t1} ?TaskItem{5,t1,Submitted}',
     ('done', 'blocked', 'blocked'), {'d-Ma', 'blocked-Ma'}),
]

def main():
    texts = [word_text(s, sub, statuses=st or ('done', 'done', 'done')) for _, s, sub, st, _ in VECTORS]
    fa = [word_text(f'{SS} ?Working{{t1}}', statuses=CBLK)]
    lines = join_lines(texts, fa)
    res = joinfmt4.read(lines, 'test')
    bad = []
    for (name, _, _, _, want), (text, st, ev, o) in zip(VECTORS, res):
        got, _ = classify4.classify(st, ev)
        if got != want:
            bad.append(f'{name}: got {sorted(got)}, want {sorted(want)}')
    # (b6) with the rewrite's column (a) evidence.
    t = word_text(f'{SS} {SUB5} ?Tap{{5}} ?Disconnect{{1}} ?Working{{t1}} !CancelCb{{t1}}', SUBW)
    st, ev = joinfmt4.word(t)
    for ok, lab in ((True, 'v-S671-b6'), (False, 'd-b6-shutdown')):
        got, _ = classify4.classify(st, ev, ok)
        if lab not in got:
            bad.append(f'b6 with impl_a={ok}: got {sorted(got)}')
    # Aggregation: main() over a file with a violation, an unclassified word, a false alarm and an unresolved one.
    import tempfile, io, contextlib
    spec_word = word_text(f'{SS} {SUB5} ?Working{{t1}} {W1} ?Tap{{5}} {W5} ?Completed{{t1}} {C1} {C5} {CL}', SUBW)
    viol = word_text(f'{SS} {SUB5} ?Working{{t1}} {W1} ?Tap{{5}} ?Completed{{t1}} {C1} {C5} {CL}', SUBW)
    lines = join_lines([viol, spec_word], [fa[0]])
    lines = lines[:4] + [lines[4].replace('false_alarms=1 unresolved=0', 'false_alarms=0 unresolved=1')] + lines[5:]
    lines = [l.replace('  decide: false-alarm', '  decide: unresolved') for l in lines]
    with tempfile.TemporaryDirectory() as d:
        jp, op = os.path.join(d, 'j.out'), os.path.join(d, 'o.json')
        with open(jp, 'w') as fh:
            fh.write('\n'.join(lines) + '\n')
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            classify4.main([jp, op])
        got = out.getvalue().split('\n')
        js = json.load(open(op))
    for want in ('decided unresolved 1', 'unclassified 1', 'v-window 1', 'total 2', 'server-word-replayed 1'):
        if want not in got:
            bad.append(f'aggregation: missing line {want!r} in {got}')
    if set(js) != {'unclassified', 'v-window'}:
        bad.append(f'aggregation json keys {sorted(js)}')
    if res[-1][3] != 'false-alarm':
        bad.append('the false-alarm block was not read as such')
    # The parser refuses a word outside the vocabulary.
    try:
        joinfmt4.read(join_lines([word_text('?Bogus{1}')]), 'bogus')
        bad.append('a word outside the vocabulary was accepted')
    except joinfmt4.Refused:
        pass
    print('\n'.join(bad) if bad else f'classify4 test: {len(VECTORS)} vectors pass, false-alarm and parser checks pass')
    sys.exit(1 if bad else 0)

if __name__ == '__main__':
    main()
