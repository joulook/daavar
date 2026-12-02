#!/usr/bin/env python3
"""Unit test of classify5.py rev 2b's `l-R4-final-task` on hand-written server words. Expectation from the definition
(the specification's labelled restriction R4, "close right after the terminal Status, no final Task item"): some
stream r in {1,5,6} gets a `TaskItem{r,…}` that is not r's first item on r, then `StreamClose{r}` with no send on r
between them. The label is a labelled restriction hit (`l-`), never a verdict change: every word's labels minus
`l-R4-final-task` equal rev 2a's (the rev 2a classifier named by CLASSIFY5_REV2A), verdict included.
Run: python3 classify5_r4_test.py"""
import importlib.util, os, sys, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import classify5, joinfmt5
import classify5_test as T
from classify5_rev2_test import labels as main_labels, SUBW_AU, CLI_AU

# The rev 2a classifier, for the comparison test (skipped when unset): CLASSIFY5_REV2A=<path to classify5 rev 2a>.
REV2A = os.environ.get('CLASSIFY5_REV2A', '')
L = 'l-R4-final-task'
VERDICTS = {'verdict-excused-auth', 'verdict-excused-e4', 'verdict-finding'}

BASE = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU}'
SUB5AU = '?Subscribe{5,t1} !TaskItem{5,t1,AuthRequired} !Tap{5} ?Tap{5}'
# The c0 finding shape: stream 5's snapshot at AuthRequired, a cancel commits Canceled, then a second Task item on 5
# (the final snapshot) and the close of 5.
C0_FINDING = f'{BASE} {SUB5AU} {T.CN2} !CancelOk{{2,t1,Canceled}} !TaskItem{{5,t1,Canceled}} {T.CL5} {T.D}'

POSITIVE = {
    'c0 finding shape (5)': (C0_FINDING, {5}),
    'stream 1, directly before the close':
        (f'{BASE} {T.D} !TaskItem{{1,t1,AuthRequired}} {T.CL}', {1}),
    'stream 1, terminal status then final Task':
        (f'{T.PRE} {T.W1} {T.C} !Status{{1,t1,Completed,true}} !TaskItem{{1,t1,Completed}} {T.CL}', {1}),
    'stream 1, close in a later step':
        (f'{BASE} !TaskItem{{1,t1,AuthRequired}} {T.D} {T.CL}', {1}),
    'stream 6':
        (f'{T.PRE} ?Subscribe{{6,t1}} !TaskItem{{6,t1,Submitted}} !Tap{{6}} ?Tap{{6}} {T.C} !Status{{1,t1,Completed,true}} '
         f'!Status{{6,t1,Completed,true}} !TaskItem{{6,t1,Completed}} !StreamClose{{6}}', {6}),
    'non-stream sends and other streams between (answer, stream 1)':
        (f'{BASE} {SUB5AU} {T.CN2} !TaskItem{{5,t1,Canceled}} !CancelOk{{2,t1,Canceled}} !Status{{1,t1,Canceled,true}} '
         f'{T.CL5}', {5}),
    '!Tap{5} between the final Task item and its close (Tap is a self-message, not a stream item)':
        (f'{BASE} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} !TaskItem{{5,t1,AuthRequired}} !Tap{{5}} {T.CL5} '
         f'?Tap{{5}} {T.D}', {5}),
    'two Task items in a row, then close':
        (f'{BASE} {SUB5AU} !TaskItem{{5,t1,AuthRequired}} !TaskItem{{5,t1,AuthRequired}} {T.CL5}', {5}),
    'streams 1 and 5 both':
        (f'{BASE} {SUB5AU} {T.CN2} !CancelOk{{2,t1,Canceled}} !TaskItem{{1,t1,Canceled}} {T.CL} '
         f'!TaskItem{{5,t1,Canceled}} {T.CL5}', {1, 5}),
}
NEGATIVE = {
    'snapshot followed directly by its close (first item)':
        f'{BASE} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} {T.CL5} !Tap{{5}} ?Tap{{5}} {T.D}',
    'TT snapshot first at ?Tap, then close (first item)':
        f'{BASE} ?Subscribe{{5,t1}} !Tap{{5}} ?Tap{{5}} !TaskItem{{5,t1,AuthRequired}} {T.CL5} {T.D}',
    'stream 1: only its first Task item, then close':
        f'?SendStream{{1}} !TaskItem{{1,t1,Submitted}} {T.CL} !Exec{{t1}}',
    'second Task item, then a Status, then close':
        f'{BASE} {SUB5AU} {T.CN2} !CancelOk{{2,t1,Canceled}} !TaskItem{{5,t1,Canceled}} !Status{{5,t1,Canceled,true}} {T.CL5}',
    'second Task item, then Err, then close':
        f'{BASE} {SUB5AU} !TaskItem{{5,t1,AuthRequired}} !Err{{5,*}} {T.CL5}',
    'second Task item on 5, close on 1':
        f'{BASE} {SUB5AU} !TaskItem{{5,t1,AuthRequired}} {T.D} {T.CL}',
    'second Task item on 1, close on 5':
        f'{BASE} {SUB5AU} !TaskItem{{1,t1,AuthRequired}} {T.CL5}',
    'close with nothing before on that stream':
        f'{BASE} {T.CL5} {T.D}',
    'close right after the terminal Status (R4 itself)':
        f'{T.PRE} {T.W1} {T.C} !Status{{1,t1,Completed,true}} {T.CL}',
    'final Task item with no close':
        f'{BASE} {SUB5AU} !TaskItem{{5,t1,AuthRequired}} {T.D}',
}


def load_rev2a():
    if not os.path.exists(REV2A):
        return None
    spec = importlib.util.spec_from_file_location('classify5_rev2a', REV2A)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def full(mod, server, client=T.CLI0, sub='', statuses=('blocked', 'blocked', 'blocked')):
    """main()'s per-residual labels (classify + e4 + verdict) of `mod` for one word."""
    st, ev = joinfmt5.word(T.word_text(server, client, sub, statuses))
    hits = mod.classify(ev, T.PREFIXES) | mod.e4_labels(st, ev)
    hits.add(mod.verdict(hits))
    return hits


class R4Function(unittest.TestCase):

    def test_positive(self):
        for name, (s, want) in POSITIVE.items():
            with self.subTest(name):
                self.assertEqual(classify5.r4_final_task(T.w(s)), want)
                self.assertIn(L, classify5.classify({'server': T.w(s), 'client': []}, T.PREFIXES))

    def test_negative(self):
        for name, s in NEGATIVE.items():
            with self.subTest(name):
                self.assertEqual(classify5.r4_final_task(T.w(s)), set())
                self.assertNotIn(L, classify5.classify({'server': T.w(s), 'client': []}, T.PREFIXES))

    def test_through_main(self):
        # The real output key of the c0 finding shape carries the label.
        got = main_labels(C0_FINDING, CLI_AU,
                          f'{SUBW_AU} ?TaskItem{{5,t1,Canceled}} ?StreamClose{{5}}', ('blocked', 'blocked', 'done'))
        self.assertIn(L, got)
        self.assertEqual(len(got & VERDICTS), 1)


class VerdictUnchanged(unittest.TestCase):

    def test_verdict_ignores_label(self):
        samples = [set(), {'R2-b'}, {'R2-bp', 'e4:v-S286'}, {'e4:d-TT-placement'},
                   {'e4:d-TT-placement', 'e4:blocked-keep-working', 'k-K1'}, {'e4:d-Q3-published', 'e4:v-I11'},
                   {'e4:blocked-other', 'e4:d-TT-placement'}, {'unexcused', 'x-b-1', 'x-bp-0'}]
        for h in samples:
            with self.subTest(sorted(h)):
                self.assertEqual(classify5.verdict(set(h) | {L}), classify5.verdict(set(h)))

    def test_same_as_rev2a_minus_label(self):
        old = load_rev2a()
        if old is None:
            self.skipTest(f'{REV2A} missing')
        words = [(s, T.CLI0, '', ('blocked', 'blocked', 'blocked')) for s, _ in POSITIVE.values()]
        words += [(s, T.CLI0, '', ('blocked', 'blocked', 'blocked')) for s in NEGATIVE.values()]
        words += [
            (C0_FINDING, CLI_AU, f'{SUBW_AU} ?TaskItem{{5,t1,Canceled}} ?StreamClose{{5}}', ('blocked', 'blocked', 'done')),
            (f'{BASE} {T.D} !TaskItem{{1,t1,AuthRequired}} {T.POST}', T.CLIB, '', ('done', 'blocked', 'done')),
            (f'{T.R1_SPEC["g3g3"]} {T.POST}', T.CLIB, SUBW_AU, ('done', 'blocked', 'blocked')),          # R2-b
            (f'{T.R1_SPEC["g3g3"]} {T.CL5}', CLI_AU, f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'blocked', 'done')),
            (f'{BASE} ?Subscribe{{5,t1}} !Tap{{5}} ?Tap{{5}} !TaskItem{{5,t1,AuthRequired}} {T.CL5} {T.D}', CLI_AU,
             f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'blocked', 'done')),                           # excused-e4
        ]
        n_label = 0
        for s, c, sub, st in words:
            with self.subTest(s[-80:]):
                new = full(classify5, s, c, sub, st)
                was = full(old, s, c, sub, st)
                n_label += L in new
                self.assertNotIn(L, was)
                self.assertEqual(new - {L}, was)
        self.assertGreaterEqual(n_label, len(POSITIVE))


if __name__ == '__main__':
    unittest.main(verbosity=2)
