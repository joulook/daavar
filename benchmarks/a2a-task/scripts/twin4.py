#!/usr/bin/env python3
"""Decompose the twin differences of experiment 4 by the spec verdict of each word (as the MCP comparison did).

usage: twin4.py TWIN.out SPECJOIN.out|- OUT.json
  TWIN.out     `conf-join --decide X Y` with X, Y the two rewrites' exports of one cell: its residuals are the Y-only
               words (observations of Y that X does not cover).
  SPECJOIN.out `conf-join --decide SPEC Y` of the same cell and the same Y export (`-`: not available yet).
Each Y-only word is `spec-conforming` (not among SPECJOIN's residuals, i.e. covered by the spec program) or gets the
classify4 key of its spec residual (the §1.7 classes). For the spec-conforming ones a descriptive shape is added:
the delivery of the window items (early: sent between ?Subscribe and ?Tap; held: sent in the ?Tap step; none), the
first cancel answer (CancelOk at the ?Cancel step / CancelCb only / CancelErr / no cancel), and the Task item's
placement on stream 1 (in the ?SendStream step / at the first executor report). These shapes are descriptions, not
§1.7 labels. Output: counts on stdout, OUT.json {key: {n, example}}.
"""
import json, sys, os, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import joinfmt4, classify4

def shape(ev):
    S = classify4.steps(ev['server'])
    out = []
    ks = next((k for k, ((t, f), _) in enumerate(S) if t == 'Subscribe' and not classify4.has(S[k][1], 'SubErr', f[0])), None)
    kt = next((k for k, ((t, f), _) in enumerate(S) if t == 'Tap'), None)
    if ks is None:
        out.append('no-stream-5')
    else:
        r = S[ks][0][1][0]
        early = any(ff and ff[0] == r and tt in ('Status', 'StreamClose', 'Err') for k in range(ks + 1, kt if kt is not None else len(S))
                    for tt, ff in S[k][1])
        held = kt is not None and any(ff and ff[0] == r and tt in ('Status', 'StreamClose', 'Err') for tt, ff in S[kt][1])
        out.append('window-early' if early else 'window-held' if held else 'window-empty')
    kc = next((k for k, ((t, f), _) in enumerate(S) if t == 'Cancel'), None)
    if kc is None:
        out.append('no-cancel')
    else:
        sends = S[kc][1]
        out.append('cancel-ok-at-arrival' if classify4.has(sends, 'CancelOk') else 'cancel-err' if
                   classify4.has(sends, 'CancelErr') or classify4.has(sends, 'Err', 2) else 'cancel-callback-only')
    k1 = next((k for k, (_, sends) in enumerate(S) if classify4.has(sends, 'TaskItem', 1)), None)
    out.append('task1-at-send' if k1 is not None and S[k1][0][0] == 'SendStream' else 'task1-at-report' if k1 is not None else 'no-task1')
    return '/'.join(out)

def main(tw, sj, op):
    res = joinfmt4.read(open(tw).readlines(), tw)
    spec_res = None
    if sj != '-':
        spec_res = {t: (st, ev) for t, st, ev, o in joinfmt4.read(open(sj).readlines(), sj)}
    C = collections.Counter(); ex = {}
    for text, st, ev, o in res:
        if spec_res is None:
            k = 'spec-verdict-pending'
        elif text in spec_res:
            hits, _ = classify4.classify(*spec_res[text]); k = 'spec:' + classify4.key(hits)
        else:
            k = 'spec-conforming:' + shape(ev)
        C[k] += 1
        if k not in ex or len(text) < len(ex[k]):
            ex[k] = text
    for k, c in sorted(C.items()):
        print(k, c)
    print('total', sum(C.values()))
    data = json.dumps({k: {'n': C[k], 'example': ex[k]} for k in C}, indent=1)
    with open(op, 'w') as fh:
        fh.write(data)

if __name__ == '__main__':
    if len(sys.argv) != 4:
        sys.exit('usage: twin4.py TWIN.out SPECJOIN.out|- OUT.json')
    main(*sys.argv[1:])
