#!/usr/bin/env python3
"""Unit test of classify6.py (experiment 6, cell n,col-a,auth-c0,part-tasks,done-no,rep-0,cancel-between,sub-2) on
hand-written words. Expectations come from the experiment-6 design (README, Experiment 6): the cell and G6, M22-E6 (
debt at ?X for every then-active stream, stream 1 included in BC2/BC3), E6 (verdict rule; predicted a2a-rs word), E6
(fixed join: core (a), the experiment-5 spec⁺ stream-1 early close, R4 optional final snapshot per stream after the
status), and the experiment-5 early close (README, Experiment 5); classify6 rev 1a's docstring for label names and the decide filter. Not from the
code. A test whose expectation the code does not meet carries a `# DISAGREES:` comment and is left failing; the four
DISAGREEs of rev 1 were fixed in classify6 rev 1a, the no-Au one in rev 1c (marked `was DISAGREES`). The
experiment-6 rules govern this cell; the experiment-5 verdict sentence does not.
Run: python3 classify6_test.py"""
import contextlib, io, json, os, re, sys, tempfile, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import classify6

UNITS = {'Submitted', 'Working', 'Completed', 'Canceled', 'AuthRequired', 'TaskNotCancelable', 'TaskNotFound',
         'UnsupportedOperation', 'Other'}
ROLES = ('client', 'server', 'sub', 'sub6')


def events(s):
    """`?Canceled{t1} !Status{5,t1,Canceled,true}` -> export JSON events (states and codes as unit variants)."""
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


def word_text(server, statuses=('done', 'done', 'done', 'done')):
    ws = {'client': [], 'server': events(server), 'sub': [], 'sub6': []}
    n = sum(len(v) for v in ws.values())
    o = {'statuses': dict(zip(ROLES, statuses)), 'words': ws, 'counts': [0] * (3 * n)}
    return json.dumps(o, separators=(',', ':'), ensure_ascii=False)


def labels(server):
    return classify6.classify(events(server))


# Notation (README, Experiment 6). Prefix: B8 TI in the ?SS step; executor ?Sb ?A ?D; both subscriptions after ?A ?D (G6), at AuthRequired.
PRE = '?SendStream{1} !TaskItem{1,t1,Submitted} !Exec{t1} ?Submit{t1} ?AuthRequired{t1} !Status{1,t1,AuthRequired,false}'
D = '?ExecDone{t1}'
CL1 = '!StreamClose{1}'
SUBS = '?Subscribe{5,t1} !TaskItem{5,t1,AuthRequired} !Tap{5} ?Subscribe{6,t1} !TaskItem{6,t1,AuthRequired} !Tap{6} ' \
       '?Tap{5} ?Tap{6}'
CANCEL = '?Cancel{2,t1} !CancelCb{t1} ?Canceled{t1}'            # B3-D: ?Cn2 !Cb ?X
OK = '!CancelOk{2,t1,Canceled}'
TAIL = '?End{} ?End{} ?Get{3,t1} !GetOk{3,t1,Canceled} ?Shutdown{} !Shutdown{}'


def X(r):
    return f'!Status{{{r},t1,Canceled,true}}'


def TIC(r):
    return f'!TaskItem{{{r},t1,Canceled}}'


def CL(r):
    return f'!StreamClose{{{r}}}'


# (1) E6: D2's predicted a2a-rs port word.
PORT = f'{PRE} {D} {CL1} {SUBS} {CANCEL} {TIC(5)} {CL(5)} {TIC(6)} {CL(6)} {OK} {TAIL}'
# (2) E6 companion fixed-path slice: Cl1 at ?D; each r: TIr(AuthRequired) Xr Clr.
FIXED = f'{PRE} {D} {CL1} {SUBS} {CANCEL} {X(5)} {CL(5)} {X(6)} {CL(6)} {OK} {TAIL}'
# (3) E6 R6-1 core (a) word: X1 Cl1 X5 Cl5 X6 Cl6 at ?X.
CORE = f'{PRE} {D} {SUBS} {CANCEL} {X(1)} {CL1} {X(5)} {CL(5)} {X(6)} {CL(6)} {OK} {TAIL}'

VERD = {'verdict-finding-s668', 'verdict-reading', 'verdict-unclassified'}


class Verdicts(unittest.TestCase):

    def one(self, got):
        v = got & VERD
        self.assertEqual(len(v), 1, sorted(got))
        return next(iter(v))

    def test_port_word(self):
        # E6: both subscribers miss Xr with the other subscriber active at ?X: S:668 on 5 and 6; Cl1 at ?D is experiment-5 (b).
        # E6: the final snapshot is R4 only after the mandatory status; snapshot-only D paths are not R4 (no r4 labels).
        self.assertEqual(labels(PORT), {'s668-5', 's668-6', 'sd5b-early-close-1', 'verdict-finding-s668'})

    def test_fixed_port_word(self):
        self.assertEqual(labels(FIXED), {'sd5b-early-close-1', 'verdict-reading'})

    def test_core_word(self):
        self.assertEqual(labels(CORE), {'verdict-unclassified'})

    def test_core_orders(self):
        # B14: other interleavings of the three Xr<Clr pairs and Ok at ?X stay core words.
        for tail in (f'{X(5)} {OK} {X(6)} {X(1)} {CL(6)} {CL(5)} {CL1}', f'{OK} {X(6)} {CL(6)} {X(1)} {X(5)} {CL1} {CL(5)}'):
            with self.subTest(tail):
                self.assertEqual(labels(f'{PRE} {D} {SUBS} {CANCEL} {tail} {TAIL}'), {'verdict-unclassified'})

    def test_only_stream5_active(self):
        # The experiment-6 rules: stream 5 is active at ?X, so it owes X5 (M22-E6) even when alone; closing with a
        # snapshot only is not R4 (R4 only after the owed status, or with none owed) and not S:668 (no other stream
        # active). The word stays uncovered: unclassified, keeping the independently valid local label (stream 1's
        # close at ?D is experiment-5 (b)). Stream 6 never subscribed, so only 5 is active at ?X.
        # was DISAGREES (fixed in rev 1d: label `owed-snapshot-only-r`, verdict unclassified whenever present).
        s = f'{PRE} {D} {CL1} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} !Tap{{5}} ?Tap{{5}} {CANCEL} {TIC(5)} ' \
            f'{CL(5)} {OK} ?End{{}} ?Get{{3,t1}} !GetOk{{3,t1,Canceled}} ?Shutdown{{}} !Shutdown{{}}'
        self.assertEqual(labels(s), {'owed-snapshot-only-5', 'sd5b-early-close-1', 'verdict-unclassified'})

    def test_owed_snapshot_only_reproducer(self):
        # The rev-1c DISAGREE reproducer, verbatim as reported (rev 1d docstring: owed-snapshot-only-r outranks the
        # reading verdict; finding-s668 > owed snapshot > reading > unclassified).
        s = '?SendStream{1} !TaskItem{1,t1,Submitted} !Exec{t1} ?Submit{t1} ?AuthRequired{t1} ' \
            '!Status{1,t1,AuthRequired,false} ?ExecDone{t1} !StreamClose{1} ?Subscribe{5,t1} ' \
            '!TaskItem{5,t1,AuthRequired} !Tap{5} ?Tap{5} ?Cancel{2,t1} !CancelCb{t1} ?Canceled{t1} ' \
            '!TaskItem{5,t1,Canceled} !StreamClose{5} !CancelOk{2,t1,Canceled} ?End{} ?Get{3,t1} ' \
            '!GetOk{3,t1,Canceled} ?Shutdown{} !Shutdown{}'
        self.assertEqual(labels(s), {'owed-snapshot-only-5', 'sd5b-early-close-1', 'verdict-unclassified'})

    def test_owed_snapshot_only_stream1(self):
        # The same shape on stream 1 (M22-E6 includes stream 1): no subscription, stream 1 alone active at ?X, closed
        # with TI1(Canceled) Cl1 and no X1: neither R4 nor S:668; no sd5b (Cl1 after ?X).
        s = f'{PRE} {D} {CANCEL} {TIC(1)} {CL1} {OK}'
        self.assertEqual(labels(s), {'owed-snapshot-only-1', 'verdict-unclassified'})

    def test_owed_snapshot_with_status_is_r4(self):
        # Control: stream 5 alone active but X5 sent before the final snapshot: R4 after the owed status, no
        # owed-snapshot label; with stream 1's experiment-5 (b) close the verdict is reading.
        s = f'{PRE} {D} {CL1} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} !Tap{{5}} ?Tap{{5}} {CANCEL} {X(5)} ' \
            f'{TIC(5)} {CL(5)} {OK}'
        self.assertEqual(labels(s), {'r4-final-task-5', 'sd5b-early-close-1', 'verdict-reading'})

    def test_stream1_counts_as_the_other_active_stream(self):
        # Rev 2 item 4: "another stream active at generation, including stream 1". Stream 1 open at ?X (gets X1 Cl1),
        # sub6 never subscribed, stream 5 snapshot-only: S:668 on 5.
        s = f'{PRE} {D} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} !Tap{{5}} ?Tap{{5}} {CANCEL} {X(1)} {CL1} ' \
            f'{TIC(5)} {CL(5)} {OK}'
        self.assertEqual(labels(s), {'s668-5', 'verdict-finding-s668'})

    def test_one_stream_snapshot_only(self):
        # Mixed: 5 gets X5, 6 snapshot-only, both active at ?X: S:668 on 6 only.
        s = f'{PRE} {D} {CL1} {SUBS} {CANCEL} {X(5)} {CL(5)} {TIC(6)} {CL(6)} {OK}'
        self.assertEqual(labels(s), {'s668-6', 'sd5b-early-close-1', 'verdict-finding-s668'})

    def test_r_not_active_at_x(self):
        # rev 1a: s668-r needs r itself active at ?X (M22-E6 records debt for then-active streams only). Stream 5
        # first opened after ?X with a Canceled snapshot and closed: no debt on 5, no S:668 (stream 1 active at ?X is
        # irrelevant); its TaskItem is its first item, so no R4 either.
        s = f'{PRE} {D} {CANCEL} {X(1)} {CL1} ?Subscribe{{5,t1}} {TIC(5)} {CL(5)} !Tap{{5}} ?Tap{{5}}'
        self.assertEqual(labels(s), {'verdict-unclassified'})


class OwedStatusShape(unittest.TestCase):

    def test_nonfinal_canceled_status_does_not_discharge(self):
        # README, Experiment 6 notation: Xr = Status{r,t1,Canceled,true}. A nonfinal Status{5,t1,Canceled,false} before
        # TI5(Canceled) Cl5, stream 6 active at ?X: the debt on 5 is unpaid, S:668 on 5; no R4 (no owed status first).
        s = f'{PRE} {D} {CL1} {SUBS} {CANCEL} !Status{{5,t1,Canceled,false}} {TIC(5)} {CL(5)} {X(6)} {CL(6)} {OK}'
        self.assertEqual(labels(s), {'s668-5', 'sd5b-early-close-1', 'verdict-finding-s668'})


class R4(unittest.TestCase):

    def test_final_snapshot_after_status_fixed(self):
        # E6: fixed subscribers TIr(AuthRequired) Xr [TIr(Canceled)] Clr: R4 labels, not S:668.
        s = f'{PRE} {D} {CL1} {SUBS} {CANCEL} {X(5)} {TIC(5)} {CL(5)} {X(6)} {TIC(6)} {CL(6)} {OK} {TAIL}'
        self.assertEqual(labels(s), {'sd5b-early-close-1', 'r4-final-task-5', 'r4-final-task-6', 'verdict-reading'})

    def test_final_snapshot_after_status_core_stream5(self):
        s = f'{PRE} {D} {SUBS} {CANCEL} {X(1)} {CL1} {X(5)} {TIC(5)} {CL(5)} {X(6)} {CL(6)} {OK} {TAIL}'
        got = labels(s)
        self.assertIn('r4-final-task-5', got)
        self.assertFalse({'s668-5', 's668-6', 'r4-final-task-6'} & got, sorted(got))

    def test_snapshot_then_status_then_close_not_r4(self):
        # The final snapshot must be directly before the close (no send on r between).
        s = f'{PRE} {D} {CL1} {SUBS} {CANCEL} {TIC(5)} {X(5)} {CL(5)} {X(6)} {CL(6)} {OK}'
        got = labels(s)
        self.assertNotIn('r4-final-task-5', got)
        self.assertNotIn('s668-5', got)          # X5 was sent: the debt is discharged

    def test_r4_only_core_word_verdict(self):
        # E6: R4's final snapshot is a member of the labelled acceptance union ("Report the covering member"); a core
        # word with only an R4 snapshot is covered by that member: the reading verdict.
        # was DISAGREES (fixed in rev 1a: `verdict-reading` for experiment-5 (b) and/or R4).
        s = f'{PRE} {D} {SUBS} {CANCEL} {X(1)} {CL1} {X(5)} {TIC(5)} {CL(5)} {X(6)} {CL(6)} {OK} {TAIL}'
        self.assertEqual(labels(s), {'r4-final-task-5', 'verdict-reading'})

    def test_r4_stream1(self):
        # E6 "R4 optional final snapshot per stream" (rev 2 item 5); stream 1 is a stream: X1 TI1(Canceled) Cl1.
        # was DISAGREES (fixed in rev 1a: R4 on every stream). Cl1 follows X1 and ?X: not an early close.
        s = f'{PRE} {D} {SUBS} {CANCEL} {X(1)} {TIC(1)} {CL1} {X(5)} {CL(5)} {X(6)} {CL(6)} {OK} {TAIL}'
        self.assertEqual(labels(s), {'r4-final-task-1', 'verdict-reading'})


class Stream1Debt(unittest.TestCase):

    def test_stream1_snapshot_only_is_s668(self):
        # E6: debt at ?X for every then-active stream, "BC2/BC3 include active stream 1"; E6: TIr(Canceled) Clr without
        # Xr, another stream active at generation, is S:668. Stream 1 snapshot-only at ?X with 5 and 6 active.
        # was DISAGREES (fixed in rev 1a: s668-r for r in 1, 5, 6). Stream 1 owed X1, so its TI1(Canceled) is not R4.
        s = f'{PRE} {D} {SUBS} {CANCEL} {TIC(1)} {CL1} {X(5)} {CL(5)} {X(6)} {CL(6)} {OK} {TAIL}'
        self.assertEqual(labels(s), {'s668-1', 'verdict-finding-s668'})


class EarlyClose(unittest.TestCase):

    def test_early_close_without_cancel_event(self):
        # B3-R (E6: "no callback, no ?X"): the cancel refused at AuthRequired, stream 1 closed at ?D (c0): by README, Experiment 5
        # this is an early close of stream 1 (the close in the ?ExecDone step while AuthRequired), the experiment-5 (b) reading.
        # was DISAGREES (fixed in rev 1a: also labelled with no ?Canceled).
        s = f'{PRE} {D} {CL1} {SUBS} ?Cancel{{2,t1}} !CancelErr{{2,TaskNotCancelable}}'
        self.assertEqual(labels(s), {'sd5b-early-close-1', 'verdict-reading'})

    def test_close_without_au_item_not_sd5b(self):
        # README, Experiment 5: an early close needs an AuthRequired item on stream 1 (and the close follows it with no stream-1 send
        # between, the task still AuthRequired); Limits: "No Au, no excuse ... never excused". Two closes of stream 1
        # with no Au item before them: at ?D with B17 = no (no Au status published), and right after TI1(Submitted)
        # before ?A (task Submitted). Neither is experiment-5 (b); nothing else names them: unclassified.
        # was DISAGREES (fixed in rev 1c: the close must follow the Au status item directly).
        cases = {
            'Cl1 at ?D, no Au published': '?SendStream{1} !TaskItem{1,t1,Submitted} !Exec{t1} ?Submit{t1} '
                                          f'?AuthRequired{{t1}} {D} {CL1} {SUBS}',
            'Cl1 before ?A (Submitted)': '?SendStream{1} !TaskItem{1,t1,Submitted} !StreamClose{1} !Exec{t1} ?Submit{t1} '
                                         f'?AuthRequired{{t1}} {D} {SUBS}',
        }
        for name, s in cases.items():
            with self.subTest(name):
                self.assertEqual(labels(s), {'verdict-unclassified'})

    def test_cancel_commit_close_not_early(self):
        # README, Experiment 6 B3-A: a cancel committed at ?Cancel makes the task terminal; a bare Cl1 in or after that
        # step (no status, before ?X) is not a close while AuthRequired, so not experiment-5 (b).
        cases = {
            'Cl1 in the ?Cancel step': f'{PRE} {D} {SUBS} ?Cancel{{2,t1}} {OK} {CL1} {X(5)} {CL(5)} {X(6)} {CL(6)}',
            'Cl1 after the ?Cancel step, before ?X': f'{PRE} {D} {SUBS} ?Cancel{{2,t1}} {OK} ?Get{{3,t1}} '
                                                     f'!GetOk{{3,t1,Canceled}} {CL1} ?Canceled{{t1}} {X(5)} {CL(5)} '
                                                     f'{X(6)} {CL(6)}',
        }
        for name, s in cases.items():
            with self.subTest(name):
                self.assertNotIn('sd5b-early-close-1', labels(s))

    def test_send_after_close_not_early(self):
        # README, Experiment 5 early close: "no send on r follows j". X1 after a Cl1 at ?D: not experiment-5 (b), nothing else explains it.
        s = f'{PRE} {D} {CL1} {SUBS} {CANCEL} {X(1)} {X(5)} {CL(5)} {X(6)} {CL(6)} {OK}'
        self.assertEqual(labels(s), {'verdict-unclassified'})

    def test_close_after_x_not_early(self):
        self.assertNotIn('sd5b-early-close-1', labels(CORE))


class Reader(unittest.TestCase):
    """Usage: residual lines `<class> <word>` are read; header, merge, decide, witness and measurement lines ignored."""

    def test_main(self):
        words = {'no-bucket': word_text(PORT), 'no-slot': word_text(FIXED), 'not-found': word_text(CORE)}
        lines = ['spec: tool=traceforge program=tf_a2a_task:spec size=x model=p2p enumeration=complete',
                 'impl: tool=traceforge program=x size=x model=p2p enumeration=complete',
                 'verdict: violation', 'merge: spec_groups=1 impl_lines=3 max_group_lines=1', 'uncovered: 3',
                 'decide: uncovered=3 violations=3 false_alarms=0 unresolved=0 max_group=0 states=0 budget=1 decide_ms=0']
        for cls, t in words.items():
            lines += [f'{cls} {t}', '  decide: violation k=0 k_min=0 states=0',
                      f'  witness: server:{{"s":{{"t":"Shutdown","f":[]}}}} ; statuses: client=done']
        lines += ['--- measurements', 'wall_ms: 1', 'uncovered_distinct: 3', 'no-bucket', 'no-bucketx {}',
                  f'violation {word_text(PORT)}']
        with tempfile.TemporaryDirectory() as d:
            jp, op = os.path.join(d, 'j.out'), os.path.join(d, 'o.json')
            with open(jp, 'w') as fh:
                fh.write('\n'.join(lines) + '\n')
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                classify6.main([jp, op])
            with open(op) as fh:
                js = json.load(fh)
        got = out.getvalue().split('\n')
        self.assertIn('total 3', got)
        self.assertIn('any verdict-finding-s668 1', got)
        self.assertIn('any verdict-reading 1', got)
        self.assertIn('any verdict-unclassified 1', got)
        self.assertEqual(sum(v['n'] for v in js.values()), 3)
        self.assertEqual(js['sd5b-early-close-1+verdict-reading']['example'], words['no-slot'])
        self.assertEqual(js['verdict-unclassified']['example'], words['not-found'])


    def test_decide_filter(self):
        # rev 1a: only residuals decided `violation` are classified; the others are counted `decided <outcome> <n>`.
        lines = ['spec: x', 'impl: x', 'verdict: violation', 'uncovered: 4', 'decide: uncovered=4 violations=1 '
                 'false_alarms=2 unresolved=1 max_group=0 states=0 budget=1 decide_ms=0',
                 f'no-bucket {word_text(PORT)}', '  decide: violation k=0 k_min=0 states=0', '  witness: x ; statuses: x',
                 f'no-slot {word_text(FIXED)}', '  decide: false-alarm k=1 k_min=1 states=3',
                 f'not-found {word_text(CORE)}', '  decide: unresolved k=2 k_min=1 states=9',
                 f'no-bucket {word_text(FIXED + " ?End{}")}', '  decide: false-alarm k=1 k_min=1 states=3',
                 '--- measurements', 'wall_ms: 1']
        with tempfile.TemporaryDirectory() as d:
            jp, op = os.path.join(d, 'j.out'), os.path.join(d, 'o.json')
            with open(jp, 'w') as fh:
                fh.write('\n'.join(lines) + '\n')
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                classify6.main([jp, op])
            with open(op) as fh:
                js = json.load(fh)
        got = out.getvalue().split('\n')
        self.assertIn('decided false-alarm 2', got)
        self.assertIn('decided unresolved 1', got)
        self.assertIn('total 1', got)
        self.assertEqual(set(js), {'s668-5+s668-6+sd5b-early-close-1+verdict-finding-s668'})
        self.assertFalse(any(l.startswith('any verdict-reading') or l.startswith('any verdict-unclassified')
                             for l in got), got)


    def test_missing_decide(self):
        # rev 1c: a residual not followed by a decide line (truncated output, or the next residual) is
        # counted `decided missing-decide`, not classified.
        lines = ['spec: x', 'impl: x', 'verdict: violation', 'uncovered: 3', 'decide: x',
                 f'no-bucket {word_text(PORT)}',
                 f'no-slot {word_text(FIXED)}', '  decide: violation k=0 k_min=0 states=0', '  witness: x',
                 f'not-found {word_text(CORE)}']                               # last line of a truncated file
        with tempfile.TemporaryDirectory() as d:
            jp = os.path.join(d, 'j.out')
            with open(jp, 'w') as fh:
                fh.write('\n'.join(lines))
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                classify6.main([jp])
        got = out.getvalue().split('\n')
        self.assertIn('decided missing-decide 2', got)
        self.assertIn('total 1', got)
        self.assertIn('sd5b-early-close-1+verdict-reading 1', got)


if __name__ == '__main__':
    unittest.main(verbosity=2)
