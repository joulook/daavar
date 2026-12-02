#!/usr/bin/env python3
"""Unit test of classify5.py rev 2 (the `e4:` labels, `k-K1`/`k-K2` and the one verdict per residual) on hand-written
words. Expectations are derived from the experiment-5 design (README, Experiment 5: Classification, predicates and verdicts;
blocked kinds K1/K2), the experiment-4 classes of classify4.py, and the verdict rule (residuals are excused by the
experiment-4 list plus the authorisation excuses; anything else is a new finding), not from the code.
Every word goes through classify5.main (a `conf-join --decide` file read by joinfmt5, a spec export for the covered
prefixes), so the labels are those of the real output key. A test whose expectation the code did not meet carries a
`was DISAGREES` comment; the one such test (blocked kinds) was fixed in classify5 rev 2a and now passes.
Run: python3 classify5_rev2_test.py   (or python3 -m unittest classify5_rev2_test -v)"""
import contextlib, io, json, os, sys, tempfile, unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import classify5, classify4, sim4, sim5, joinfmt4, joinfmt5
import classify5_test as T          # hand-written word helpers and spec words of the rev-1 test (README, Experiment 5)

VERDICTS = {'verdict-excused-auth', 'verdict-excused-e4', 'verdict-finding'}
SUBW_AU = '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,AuthRequired}'
CLI_AU = f'{T.CLI0} ?Status{{1,t1,AuthRequired,false}}'
TT5 = '?Subscribe{5,t1} !Tap{5} ?Tap{5} !TaskItem{5,t1,AuthRequired}'     # experiment-4 TT: snapshot first at ?Tap{5}


def witness(text):
    o = json.loads(text)
    evs = [f'{r}:{json.dumps(e, separators=(",", ":"), ensure_ascii=False)}' for r in joinfmt5.ROLES
           for e in o['words'][r]]
    return joinfmt5.WIT_PREFIX + ' '.join(evs) + ' ; statuses: ' + \
        ' '.join(f'{r}={o["statuses"][r]}' for r in joinfmt5.ROLES)


def join_lines(viol):
    n = len(viol)
    out = ['spec: tool=traceforge program=a2a-task size=n,col-a model=p2p enumeration=complete',
           'impl: tool=traceforge program=a2a-task size=n,col-a model=p2p enumeration=complete',
           f'verdict: {"violation" if n else "conforms"}', f'uncovered: {n}',
           f'decide: uncovered={n} violations={n} false_alarms=0 unresolved=0 max_group=0 states=0 budget=1 decide_ms=0']
    for t in viol:
        out += [f'no-bucket {t}', '  decide: violation k=0 k_min=0 states=0', witness(t)]
    return out + ['--- measurements', 'wall_ms: 1', f'uncovered_distinct: {n}']


def run_main(texts, spec=T.ALL_SPEC):
    """classify5.main over a join of `texts` (all decided violation) and a spec export of `spec`: (stdout, OUT.json)."""
    with tempfile.TemporaryDirectory() as d:
        jp, op, sp = (os.path.join(d, x) for x in ('j.out', 'o.json', 'spec.jsonl'))
        with open(jp, 'w') as fh:
            fh.write('\n'.join(join_lines(texts)) + '\n')
        with open(sp, 'w') as fh:
            fh.write(json.dumps({'enumeration': 'complete'}) + '\n')
            for s in spec:
                fh.write(T.word_text(s) + '\n')
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            classify5.main([jp, op, '--spec', sp])
        with open(op) as fh:
            return out.getvalue(), json.load(fh)


def labels(server, client=T.CLI0, sub='', statuses=('blocked', 'blocked', 'blocked')):
    """The labels of the one output key of a single-residual join."""
    _, js = run_main([T.word_text(server, client, sub, statuses)])
    assert len(js) == 1, js
    (k,) = js
    return set(k.split('+'))


class Base(unittest.TestCase):
    def verdict_of(self, got):
        v = got & VERDICTS
        self.assertEqual(len(v), 1, f'exactly one verdict expected: {sorted(got)}')
        return next(iter(v))


class ExcusedAuth(Base):
    """1. R2-b / R2-bp: `verdict-excused-auth` whatever the e4 labels (README, Experiment 5, verdict rule)."""

    def test_r2_b_with_an_e4_violation_label(self):
        # R1 g3g3 with stream 1 closed early at ?D, client finishing (README, Experiment 5 (b) 1-5); sub stays blocked on stream 5
        # (README, Experiment 5 Limits: "under (b) K1 loses the client but keeps sub in column (a)"). By classify4.py S:286 (sub
        # blocked with stream 5 accepted, stream 1 got StreamClose{1} after ?Subscribe{5}) the E4 rules call it
        # v-S286; the auth excuse wins. Replay ends at AuthRequired (c0): blocked-keep-working + K1.
        got = labels(f'{T.R1_SPEC["g3g3"]} {T.POST}', T.CLIB, SUBW_AU, ('done', 'blocked', 'blocked'))
        self.assertTrue({'R2-b', 'R2-bp', 'e4:v-S286', 'e4:blocked-keep-working', 'k-K1'} <= got, sorted(got))
        self.assertEqual(self.verdict_of(got), 'verdict-excused-auth')

    def test_r2_bp_only(self):
        # Stream 5's snapshot closed early at ?D (README, Experiment 5 (b′); (b) 1 fails, stream 1 stays open).
        got = labels(f'{T.R1_SPEC["g3g3"]} {T.CL5}', CLI_AU, f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'blocked', 'done'))
        self.assertTrue({'x-b-1', 'R2-bp'} <= got, sorted(got))
        self.assertEqual(self.verdict_of(got), 'verdict-excused-auth')

    def test_r2_bp_with_e4_err(self):
        # Same word, the server role ended in an error: `e4:err` (classify4.py label set) does not undo an auth excuse.
        got = labels(f'{T.R1_SPEC["g3g3"]} {T.CL5}', CLI_AU, f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'err', 'done'))
        self.assertTrue({'R2-bp', 'e4:err'} <= got, sorted(got))
        self.assertEqual(self.verdict_of(got), 'verdict-excused-auth')


class ExcusedE4(Base):
    """2. Only E4 `d-` differences (and a predicted blocked kind): `verdict-excused-e4`."""

    def test_tt_placement(self):
        # classify4.py TT row (s committed at ?Subscribe{5}, window empty): d-TT-placement; README, Experiment 5: the close after it is
        # only noted. c0, no cancel, task AuthRequired at the end: K1 (README, Experiment 5, blocked kinds).
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {TT5} {T.CL5} {T.D}'
        got = labels(s, CLI_AU, f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'blocked', 'done'))
        self.assertEqual(got, {'x-b-1', 'x-bp-0', 'unexcused', 'd-TT-placement', 'n-early-close-after-TT',
                               'e4:d-TT-placement', 'e4:blocked-keep-working', 'k-K1', 'verdict-excused-e4'})

    def test_q3_published_snapshot(self):
        # No Working and no AuthRequired status published (O1, B17 = no); ?Sub5 at the committed AuthRequired answered
        # with the last published state Submitted: classify4.py S:288 exception = d-Q3-published. Blocked K1.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Submitted}} !Tap{{5}} {T.TAP5} {T.D}'
        got = labels(s, T.CLI0, '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Submitted}')
        self.assertEqual(got, {'x-b-1', 'x-bp-0', 'unexcused', 'e4:d-Q3-published', 'e4:blocked-keep-working', 'k-K1',
                               'verdict-excused-e4'})


class Finding(Base):
    """3./4. An E4 violation label, or no difference the E4 list or the experiment-5 rules names: `verdict-finding`."""

    def test_v_i11(self):
        # classify4.py S:281 / I11: a Tap{5} after a refusal.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} ?Subscribe{{5,t1}} !SubErr{{5,UnsupportedOperation}} !Tap{{5}} {T.D}'
        got = labels(s, CLI_AU, '?Go{t1} !Subscribe{5,t1} ?SubErr{5,UnsupportedOperation}', ('blocked', 'blocked', 'done'))
        self.assertIn('e4:v-I11', got)
        self.assertEqual(self.verdict_of(got), 'verdict-finding')

    def test_v_s288_snapshot(self):
        # classify4.py S:288: TaskItem{5,t1,Completed} at a task committed AuthRequired whose last published state is
        # AuthRequired (no Q3 exception).
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Completed}} !Tap{{5}} {T.TAP5} {T.D}'
        got = labels(s, CLI_AU, '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Completed}')
        self.assertIn('e4:v-S288-snapshot', got)
        self.assertEqual(self.verdict_of(got), 'verdict-finding')

    def test_violation_beside_a_d_label(self):
        # TT placement on stream 5 (d-) and a refused ?Subscribe{6} followed by !Tap{6} (v-I11): a violation is not
        # excused by a difference beside it.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {TT5} {T.CL5} ?Subscribe{{6,t1}} !SubErr{{6,UnsupportedOperation}} ' \
            f'!Tap{{6}} {T.D}'
        got = labels(s, CLI_AU, f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'blocked', 'done'))
        self.assertTrue({'e4:d-TT-placement', 'e4:v-I11'} <= got, sorted(got))
        self.assertEqual(self.verdict_of(got), 'verdict-finding')

    def test_err_beside_a_d_label(self):
        # TT placement, server ended in an error: `err` is not on the E4 list of differences.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {TT5} {T.CL5} {T.D}'
        got = labels(s, CLI_AU, f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'err', 'done'))
        self.assertTrue({'e4:d-TT-placement', 'e4:err'} <= got, sorted(got))
        self.assertEqual(self.verdict_of(got), 'verdict-finding')

    def test_no_label_at_all(self):
        # Two AuthRequired statuses on stream 1 (not a spec word, T2A publishes at most one); no R2 label (README, Experiment 5), no
        # E4 row applies; all roles done so no blocked kind either: a new finding.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {T.AU} {T.D}'
        got = labels(s, T.CLI0, '', ('done', 'done', 'done'))
        self.assertEqual(got, T.NONE | {'verdict-finding'})

    def test_no_au_no_excuse(self):
        # README, Experiment 5 Limits: stream 1 closed at ?D without having carried an AuthRequired item is never excused; no E4
        # difference names it either (it may get v-S286 for the blocked sub).
        s = f'{T.R1_SPEC["g3g3 no Au"]} {T.POST}'
        c = f'{T.CLI0} ?StreamClose{{1}} !Get{{3,t1}} ?GetOk{{3,t1,AuthRequired}} !Shutdown{{}}'
        got = labels(s, c, SUBW_AU, ('done', 'blocked', 'blocked'))
        self.assertFalse(got & {'R2-b', 'R2-bp'})
        self.assertFalse(any(h.startswith('e4:d-') for h in got), sorted(got))
        self.assertEqual(self.verdict_of(got), 'verdict-finding')


class BlockedKinds(Base):
    """5. K1 / K2 (README, Experiment 5, blocked kinds) and their verdicts."""

    def test_k1_alone_is_a_finding(self):
        # c0, replay ends at AuthRequired, roles blocked: e4:blocked-keep-working and k-K1. The blocked kind is the
        # predicted end of the execution, not an excuse of the difference (two Au statuses): a new finding. Agrees
        # with the verdict rule as read here.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {T.AU} {T.D}'
        got = labels(s, f'{CLI_AU} ?Status{{1,t1,AuthRequired,false}}', '', ('blocked', 'blocked', 'done'))
        self.assertEqual(got, T.NONE | {'e4:blocked-keep-working', 'k-K1', 'verdict-finding'})

    def test_k1_with_d_label(self):
        # = ExcusedE4.test_tt_placement: K1 beside a d- difference does not prevent the E4 excuse.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {TT5} {T.CL5} {T.D}'
        got = labels(s, CLI_AU, f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'blocked', 'done'))
        self.assertTrue({'e4:blocked-keep-working', 'k-K1'} <= got)
        self.assertNotIn('k-K2', got)
        self.assertEqual(self.verdict_of(got), 'verdict-excused-e4')

    def test_k2_deferred_tail_with_d_label(self):
        # c1 path ?A ?C ?D with Completed's tail deferred and never released (rev-11 published reading, kept at ?D
        # under O2): K2. The Q3 published snapshot (Submitted at a committed AuthRequired) is the residual's d-.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} ?Subscribe{{5,t1}} !TaskItem{{5,t1,Submitted}} !Tap{{5}} {T.TAP5} {T.C} {T.D}'
        got = labels(s, T.CLI0, '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Submitted}')
        self.assertTrue({'e4:d-Q3-published', 'e4:blocked-deferred-tail', 'k-K2'} <= got, sorted(got))
        self.assertNotIn('k-K1', got)
        self.assertEqual(self.verdict_of(got), 'verdict-excused-e4')

    def test_k2_alone_is_a_finding(self):
        # The same K2 execution whose only difference is a second AuthRequired status: no d-, a finding.
        s = f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {T.AU} {T.C} {T.D}'
        got = labels(s, f'{CLI_AU} ?Status{{1,t1,AuthRequired,false}}', '', ('blocked', 'blocked', 'done'))
        self.assertTrue({'e4:blocked-deferred-tail', 'k-K2'} <= got, sorted(got))
        self.assertEqual(self.verdict_of(got), 'verdict-finding')

    def test_unpredicted_blocked_kind_is_not_excused(self):
        # README, Experiment 5, blocked kinds: K1 and K2 are the only blocked kinds in auth cells ("No other kind: the E1/E4 'keep working'
        # kind (E3 (ii)) is replaced by c0"; "?D always arrives"). A residual blocked at Working before ?A (keep-working
        # without AuthRequired, no k-K1), or blocked with every state terminal and the tails sent (blocked-other), has
        # a difference beyond its TT placement that neither the E4 list nor the experiment-5 auth excuses name: by the verdict rule
        # a new finding.
        # was DISAGREES (fixed in classify5 rev 2a): verdict() accepted every `blocked-…` kind beside a d- label, so
        # both words got verdict-excused-e4 (reproducers: the two words below, statuses client=blocked server=blocked
        # sub=done).
        cases = {
            'keep-working at Working, no K1': (
                f'{T.PRE} {T.W1} ?Subscribe{{5,t1}} !Tap{{5}} ?Tap{{5}} !TaskItem{{5,t1,Working}}',
                T.CLI0, '?Go{t1} !Subscribe{5,t1} ?TaskItem{5,t1,Working}', 'e4:blocked-keep-working'),
            'blocked-other': (
                f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {TT5} {T.C} !Status{{1,t1,Completed,true}} {T.CL} '
                f'!Status{{5,t1,Completed,true}} {T.CL5} {T.D}',
                CLI_AU, f'{SUBW_AU} ?Status{{5,t1,Completed,true}} ?StreamClose{{5}}', 'e4:blocked-other'),
        }
        for name, (s, cli, sub, kind) in cases.items():
            with self.subTest(name):
                got = labels(s, cli, sub, ('blocked', 'blocked', 'done'))
                self.assertTrue({'e4:d-TT-placement', kind} <= got, sorted(got))
                self.assertFalse(got & {'k-K1', 'k-K2'}, sorted(got))
                self.assertEqual(self.verdict_of(got), 'verdict-finding')


class Classify4Untouched(unittest.TestCase):
    """6. classify5 swaps classify4.sim4 for sim5 only for its own call; classify4 on E4 words is unchanged after."""

    import classify4_test as C4

    def e4_vectors(self):
        out = []
        for name, s, sub, st, want in self.C4.VECTORS:
            st2, ev = joinfmt4.word(self.C4.word_text(s, sub, statuses=st or ('done', 'done', 'done')))
            out.append((name, st2, ev, want))
        return out

    def check_e4(self):
        self.assertIs(classify4.sim4, sim4)
        for name, st, ev, want in self.e4_vectors():
            with self.subTest(name):
                self.assertEqual(classify4.classify(st, ev)[0], want)

    def test_restored_after_main(self):
        self.check_e4()
        run_main([T.word_text(f'{T.R1_SPEC["g3g3"]} {T.POST}', T.CLIB, SUBW_AU, ('done', 'blocked', 'blocked'))])
        self.check_e4()

    def test_restored_after_exception_in_classify4(self):
        # a real exception inside classify4.classify (no server word) ...
        with self.assertRaises(KeyError):
            classify5.e4_labels({'client': 'done', 'server': 'done', 'sub': 'done'}, {'client': []})
        self.check_e4()
        # ... and an injected one.
        with mock.patch.object(classify4, 'classify', side_effect=RuntimeError('boom')):
            with self.assertRaises(RuntimeError):
                classify5.e4_labels({}, {'server': []})
        self.check_e4()

    def test_sim5_used_inside(self):
        # Inside e4_labels classify4 sees sim5 (the E5 spec: an ?AuthRequired step replays), outside sim4.
        seen = []
        real = classify4.classify

        def spy(st, ev, *a):
            seen.append(classify4.sim4)
            return real(st, ev, *a)
        with mock.patch.object(classify4, 'classify', side_effect=spy):
            classify5.e4_labels({'client': 'done', 'server': 'done', 'sub': 'done'}, {'server': T.w(T.R1_SPEC['g3g3'])})
        self.assertEqual(seen, [sim5])
        self.assertIs(classify4.sim4, sim4)


class Aggregate(unittest.TestCase):
    """Every residual of a join gets exactly one verdict; `any verdict-…` counts sum to `total`."""

    def test_one_verdict_each(self):
        texts = [
            T.word_text(f'{T.R1_SPEC["g3g3"]} {T.POST}', T.CLIB, SUBW_AU, ('done', 'blocked', 'blocked')),
            T.word_text(f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {TT5} {T.CL5} {T.D}', CLI_AU,
                        f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'blocked', 'done')),
            T.word_text(f'{T.PRE} {T.W1} {T.W2} {T.A} {T.AU} {T.AU} {T.D}', T.CLI0, '', ('done', 'done', 'done')),
        ]
        out, js = run_main(texts)
        for k in js:
            self.assertEqual(len(set(k.split('+')) & VERDICTS), 1, k)
        lines = out.split('\n')
        for v in VERDICTS:
            self.assertIn(f'any {v} 1', lines)
        self.assertIn('total 3', lines)


if __name__ == '__main__':
    unittest.main(verbosity=2)
