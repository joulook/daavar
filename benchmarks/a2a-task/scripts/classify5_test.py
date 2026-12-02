#!/usr/bin/env python3
"""Unit test of classify5.py (and the spec⁺/spec⁺⁺ replay of sim5.py) on hand-written words. Expected labels are
derived from the experiment-5 design (README, Experiment 5, Classification: predicates (b), (b′), TT note, verdicts, limits),
the hand-count slices R1, R2 and the transitions T2A, TX, T2W, T3b/c, T4b, T7 (README, Experiment 5), not from the code. A test whose expectation the code
does not meet, where the design text is the basis, carries a `# DISAGREES:` comment.
Run: python3 -m unittest classify5_test -v"""
import contextlib, io, json, os, re, sys, tempfile, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import classify5, sim5, joinfmt5

UNITS = set(joinfmt5.STATES) | {'TaskNotCancelable', 'TaskNotFound', 'UnsupportedOperation', 'Other'}


def _fields(fs):
    out = []
    for x in (fs.split(',') if fs else []):
        if x.isdigit():
            out.append(int(x))
        elif x in ('true', 'false'):
            out.append(x == 'true')
        else:
            out.append(x)
    return out


def w(s):
    """`?Subscribe{5,t1} !Status{5,t1,Working,false}` -> [(dir, TAG, fields tuple)] as joinfmt5.word returns them."""
    return [('s' if d == '!' else 'r', t, tuple(_fields(fs))) for d, t, fs in re.findall(r'([?!])(\w+)\{([^}]*)\}', s)]


def json_events(s):
    out = []
    for d, t, fs in re.findall(r'([?!])(\w+)\{([^}]*)\}', s):
        f = [{'t': x, 'f': []} if isinstance(x, str) and x in UNITS else x for x in _fields(fs)]
        out.append({'s' if d == '!' else 'r': {'t': t, 'f': f}})
    return out


def word_text(server, client='', sub='', statuses=('blocked', 'blocked', 'blocked')):
    ws = {'client': json_events(client), 'server': json_events(server), 'sub': json_events(sub)}
    n = sum(len(v) for v in ws.values())
    o = {'statuses': dict(zip(joinfmt5.ROLES, statuses)), 'words': ws, 'counts': [0] * (2 * n)}
    return json.dumps(o, separators=(',', ':'), ensure_ascii=False)


# Abbreviations (README, Experiment 5).
PRE = '?SendStream{1} !TaskItem{1,t1,Submitted} !Exec{t1}'           # ?SS with B8 0/1: TI in the ?SS step
PRE2 = '?SendStream{1} !Exec{t1}'                                      # B8 = 2: TI goes out at ?W1
W1 = W2 = '?Working{t1}'
A = '?AuthRequired{t1}'
D = '?ExecDone{t1}'
C = '?Completed{t1}'
X = '?Canceled{t1}'
AU, AU5 = '!Status{1,t1,AuthRequired,false}', '!Status{5,t1,AuthRequired,false}'
CL, CL5 = '!StreamClose{1}', '!StreamClose{5}'
TAP5 = '?Tap{5}'
CN2 = '?Cancel{2,t1}'
CB = '!CancelCb{t1}'
G3 = '?Get{3,t1}'
SH = '?Shutdown{}'
SHE = '!Shutdown{}'


def SUB5(s):
    return f'?Subscribe{{5,t1}} !TaskItem{{5,t1,{s}}} !Tap{{5}}'


def GOK(s):
    return f'!GetOk{{3,t1,{s}}}'


# The client tail after an early close of stream 1 (README, Experiment 5 (b) 5, limits: "the client finishes with G(AuthRequired)").
POST = f'{CL} {G3} {GOK("AuthRequired")} {SH}'
CLI0 = '!SendStream{1} ?TaskItem{1,t1,Submitted} !Go{t1}'
CLIB = f'{CLI0} ?Status{{1,t1,AuthRequired,false}} ?StreamClose{{1}} !Get{{3,t1}} ?GetOk{{3,t1,AuthRequired}} !Shutdown{{}}'

# R1 slice (col-a, cw, c0, part-taskw, done-no, no Working status): spec server words, all blocked (K1).
R1_SPEC = {
    # stream 5 active at ?A (j <= 2): Au, Au5 in both orders
    'g1g1 Au Au5': f'{PRE} {W1} {SUB5("Working")} {TAP5} {W2} {A} {AU} {AU5} {D}',
    'g1g1 Au5 Au': f'{PRE} {W1} {SUB5("Working")} {TAP5} {W2} {A} {AU5} {AU} {D}',
    'g0g0': f'{PRE} {SUB5("Submitted")} {TAP5} {W1} {W2} {A} {AU} {AU5} {D}',
    # i <= 2 < j: early (sent in the ?A step) or buffered (sent at ?Tap5)
    'g1g3 early': f'{PRE} {W1} {SUB5("Working")} {W2} {A} {AU} {AU5} {TAP5} {D}',
    'g1g3 buffered': f'{PRE} {W1} {SUB5("Working")} {W2} {A} {AU} {TAP5} {AU5} {D}',
    # i >= 3: snapshot TI5(AuthRequired), Au on stream 1 only
    'g3g3': f'{PRE} {W1} {W2} {A} {AU} {SUB5("AuthRequired")} {TAP5} {D}',
    'g4g4': f'{PRE} {W1} {W2} {A} {AU} {D} {SUB5("AuthRequired")} {TAP5}',
    # B17 = no
    'g3g3 no Au': f'{PRE} {W1} {W2} {A} {SUB5("AuthRequired")} {TAP5} {D}',
    'g4g4 no Au': f'{PRE} {W1} {W2} {A} {D} {SUB5("AuthRequired")} {TAP5}',
    # B8 = 2: TI at ?W1
    'B8=2 g3g3': f'{PRE2} {W1} !TaskItem{{1,t1,Submitted}} {W2} {A} {AU} {SUB5("AuthRequired")} {TAP5} {D}',
}
# R2 slice (col-a, ca, c1, part-taskw, done-no; no W, no Au; Cl in the ?C step): spec server words, completed.
R2_SPEC = {
    'A, both tails': f'{PRE} {W1} {SUB5("Working")} {TAP5} {W2} {A} {C} {CL} {CL5} {D} ?End{{}} {G3} {GOK("Completed")} '
                     f'{SH} {SHE}',
    'A, with C': f'{PRE} {W1} {SUB5("Working")} {TAP5} {W2} {A} {C} !Status{{1,t1,Completed,true}} {CL} '
                 f'!Status{{5,t1,Completed,true}} {CL5} {D} {G3} {GOK("Completed")} {SH} ?End{{}} {SHE}',
    'C, SEu': f'{PRE} {W1} {W2} {A} {C} {CL} ?Subscribe{{5,t1}} !SubErr{{5,UnsupportedOperation}} {D} ?End{{}} {G3} '
              f'{GOK("Completed")} {SH} {SHE}',
}
# Spec words of other cells used as covered prefixes (ca / c1 / c2 with Au published).
OTHER_SPEC = {
    'c1 Au': f'{PRE} {W1} {W2} {A} {AU} {C} {CL} {D} {G3} {GOK("Completed")} {SH}',
}
ALL_SPEC = list(R1_SPEC.values()) + list(R2_SPEC.values()) + list(OTHER_SPEC.values())
PREFIXES = classify5.spec_prefixes([w(s) for s in ALL_SPEC])

NONE = {'x-b-1', 'x-bp-0', 'unexcused'}        # no early close at all: no R2 label, no note
BOTH = {'R2-b', 'R2-bp'}


def labels(server, client=CLIB, prefixes=PREFIXES):
    return classify5.classify({'server': w(server), 'client': w(client)}, prefixes)


class SpecWords(unittest.TestCase):
    """The hand-written spec words are spec words: they replay under sim5 with plus=None and have no early close."""

    def test_spec_words_replay(self):
        for name, s in list(R1_SPEC.items()) + list(R2_SPEC.items()) + list(OTHER_SPEC.items()):
            with self.subTest(name):
                sw = w(s); S, idx = classify5.steps(sw)
                after, dead = classify5.replay(S, None)
                self.assertIsNone(dead, f'{name}: dead step {dead}')
                self.assertEqual(classify5.early_closes(sw, idx, S, after), [], name)

    def test_spec_words_are_spec_plus_words(self):
        # spec⁺ and spec⁺⁺ only add optional transitions: every spec word is a word of both, with no extra close.
        for name, s in list(R1_SPEC.items()) + list(R2_SPEC.items()):
            for plus in ('b', 'bp'):
                with self.subTest(name=name, plus=plus):
                    S, _ = classify5.steps(w(s))
                    after, dead = classify5.replay(S, plus)
                    self.assertIsNone(dead)
                    self.assertTrue(any(st.ext == () for st in after[-1]))

    def test_spec_words_get_no_r2_label(self):
        for name, s in list(R1_SPEC.items()) + list(R2_SPEC.items()):
            with self.subTest(name):
                self.assertEqual(labels(s, CLI0), NONE)

    def test_r1_blocked_r2_ends(self):
        # E5 hand counts: R1 executions block (no !Shutdown to exec); R2 ones end with !ShE (T7: Shutdown, End, ExecDone).
        for name, s in R1_SPEC.items():
            S, _ = classify5.steps(w(s)); after, _ = classify5.replay(S, None)
            self.assertFalse(any(st.ended for st in after[-1]), name)
        for name, s in R2_SPEC.items():
            S, _ = classify5.steps(w(s)); after, _ = classify5.replay(S, None)
            self.assertTrue(all(st.ended for st in after[-1]), name)

    def test_t7_waits_for_execdone(self):
        # T7: the end condition includes (¬auth ∨ xd): Shutdown before ExecDone does not end the server.
        s = f'{PRE} {W1} {W2} {A} {C} {CL} ?Subscribe{{5,t1}} !SubErr{{5,UnsupportedOperation}} ?End{{}} {G3} ' \
            f'{GOK("Completed")} {SH} {SHE} {D}'
        S, _ = classify5.steps(w(s)); _, dead = classify5.replay(S, None)
        self.assertIsNotNone(dead)

    def test_prefix_set(self):
        # Covered prefixes end with an AuthRequired item: an Au status, or a snapshot sent in the ?Subscribe step.
        sw = w(R1_SPEC['g3g3'])
        k_au = next(k for k, e in enumerate(sw) if e == ('s', 'Status', (1, 't1', 'AuthRequired', False)))
        k_ti = next(k for k, e in enumerate(sw) if e == ('s', 'TaskItem', (5, 't1', 'AuthRequired')))
        self.assertIn(classify5.digest(sw[:k_au + 1]), PREFIXES)
        self.assertIn(classify5.digest(sw[:k_ti + 1]), PREFIXES)
        # A TaskItem{5,t1,AuthRequired} sent in the ?Tap{5} step (TT placement) is not an AuthRequired item.
        tt = w(f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !Tap{{5}} {TAP5} !TaskItem{{5,t1,AuthRequired}} {D}')
        k = next(k for k, e in enumerate(tt) if e[1] == 'TaskItem' and e[2][0] == 5)
        self.assertNotIn(classify5.digest(tt[:k + 1]), classify5.spec_prefixes([tt]))


class R1EarlyCloseStream1(unittest.TestCase):
    """R1-slice words with stream 1 closed early at ?ExecDone (the a2a-rs behaviour) and the client finishing."""

    def test_b_and_bp(self):
        cases = {
            'g1g1 Au Au5': f'{R1_SPEC["g1g1 Au Au5"]} {POST}',
            'g1g1 Au5 Au': f'{R1_SPEC["g1g1 Au5 Au"]} {POST}',
            'g0g0': f'{R1_SPEC["g0g0"]} {POST}',
            'g1g3 early': f'{R1_SPEC["g1g3 early"]} {POST}',
            'g1g3 buffered': f'{R1_SPEC["g1g3 buffered"]} {POST}',
            'g3g3': f'{R1_SPEC["g3g3"]} {POST}',
            'B8=2 g3g3': f'{R1_SPEC["B8=2 g3g3"]} {POST}',
            # sub after the close (g4): ?Sub5 at AuthRequired still answered TI5(AuthRequired)
            'g4 after the close': f'{PRE} {W1} {W2} {A} {AU} {D} {POST} {SUB5("AuthRequired")} {TAP5}',
        }
        for name, s in cases.items():
            with self.subTest(name):
                self.assertEqual(labels(s), BOTH)

    def test_close_in_the_au_step(self):
        # O3 default: same step as the Au item.
        self.assertEqual(labels(f'{PRE} {W1} {W2} {A} {AU} {POST} {D}'), BOTH)

    def test_close_in_a_later_non_executor_step(self):
        # O3 default: any later step with no stream-1 item in between while still AuthRequired (here the ?Tap5 step).
        s = f'{PRE} {W1} {W2} {A} {AU} {SUB5("AuthRequired")} {TAP5} {POST} {D}'
        self.assertEqual(labels(s), BOTH)

    def test_spec_plus_extra_close_recorded_at_j(self):
        s = f'{R1_SPEC["g3g3"]} {POST}'
        sw = w(s); S, idx = classify5.steps(sw)
        j = sw.index(('s', 'StreamClose', (1,)))
        after, dead = classify5.replay(S, 'b')
        self.assertIsNone(dead)
        self.assertTrue(any(st.ext == ((1, idx[j]),) for st in after[-1]))
        # and the plain spec does not replay it
        self.assertIsNotNone(classify5.replay(S, None)[1])

    def test_no_au_no_excuse(self):
        # E5 classification Limits: a stream closing without having carried an AuthRequired item is never excused.
        for name, base in (('g3g3 no Au', R1_SPEC['g3g3 no Au']), ('g4g4 no Au', None)):
            with self.subTest(name):
                s = f'{base} {POST}' if base else f'{PRE} {W1} {W2} {A} {D} {POST} {SUB5("AuthRequired")} {TAP5}'
                self.assertEqual(labels(s, f'{CLI0} ?StreamClose{{1}} !Get{{3,t1}} ?GetOk{{3,t1,AuthRequired}} !Shutdown{{}}'),
                                 NONE)

    def test_no_au_stream5_buffered(self):
        # Stream 5 pending at ?A with Au5 buffered (never sent), stream 1 closed early, stream 5 closed before ?Tap5:
        # the stream-5 close follows no AuthRequired item on 5 (its last item is TI5(Working)): not excused under (b′);
        # (b) fails condition 4 (spec⁺ closes stream 1 only).
        s = f'{PRE} {W1} {SUB5("Working")} {W2} {A} {AU} {D} {CL} {CL5} {TAP5} {G3} {GOK("AuthRequired")} {SH}'
        self.assertEqual(labels(s), {'x-b-4', 'x-bp-4', 'unexcused', 'n-early-close'})


class R1Negative(unittest.TestCase):

    def test_stream1_send_between_au_and_close(self):
        # A Task item on stream 1 between Au and the close: no early close (E5 classification "no send on stream r strictly between").
        s = f'{PRE} {W1} {W2} {A} {AU} {D} !TaskItem{{1,t1,AuthRequired}} {POST}'
        # rev 2b: TaskItem{1,t1,AuthRequired} is not stream 1's first item and StreamClose{1} follows it directly: a
        # final Task snapshot before the close, labelled l-R4-final-task (R4; not an excuse, not a verdict).
        self.assertEqual(labels(s), NONE | {'l-R4-final-task'})

    def test_second_au_between(self):
        # Two Au statuses: the close is an early close at the second Au only, so (b) 1 fails (i must be the first Au);
        # (b′): the first early close's prefix (with two Au) is not covered.
        s = f'{PRE} {W1} {W2} {A} {AU} {AU} {D} {POST}'
        self.assertEqual(labels(s), {'x-b-1', 'x-bp-2', 'unexcused', 'n-early-close'})

    def test_send_after_close(self):
        # E5 classification (b) 3: no send on stream 1 after j (second StreamClose{1}, or an item after it).
        for name, s in (
                ('second close', f'{PRE} {W1} {W2} {A} {AU} {D} {CL} {CL} {G3} {GOK("AuthRequired")} {SH}'),
                ('Err after close', f'{PRE} {W1} {W2} {A} {AU} {D} {CL} {G3} {GOK("AuthRequired")} !Err{{1,*}} {SH}'),
                ('Au after close', f'{PRE} {W1} {W2} {A} {AU} {D} {CL} {G3} {GOK("AuthRequired")} {AU} {SH}')):
            with self.subTest(name):
                self.assertEqual(labels(s), NONE)

    def test_prefix_not_covered(self):
        s = f'{R1_SPEC["g3g3"]} {POST}'
        self.assertEqual(labels(s, prefixes=classify5.spec_prefixes([])),
                         {'x-b-2', 'x-bp-2', 'unexcused', 'n-early-close'})
        # covered only in the other B14 order of the ?A step's two sends
        only = classify5.spec_prefixes([w(R1_SPEC['g1g1 Au Au5'])])
        self.assertEqual(labels(f'{R1_SPEC["g1g1 Au5 Au"]} {POST}', prefixes=only),
                         {'x-b-2', 'x-bp-2', 'unexcused', 'n-early-close'})
        self.assertEqual(labels(f'{R1_SPEC["g1g1 Au Au5"]} {POST}', prefixes=only), BOTH)

    def test_not_spec_plus_wrong_get(self):
        # After the close, GetOk must carry the committed state (AuthRequired); Working is not a spec⁺/spec⁺⁺ word.
        s = f'{R1_SPEC["g3g3"]} {CL} {G3} {GOK("Working")} {SH}'
        self.assertEqual(labels(s), {'x-b-4', 'x-bp-4', 'unexcused', 'n-early-close'})

    def test_second_extra_close_on_stream5(self):
        # Both streams closed early at ?D: spec⁺ has the extra close on stream 1 only (x-b-4); spec⁺⁺ allows both.
        for name, base in (('active 5 (Au5)', R1_SPEC['g1g1 Au Au5']), ('snapshot 5', R1_SPEC['g3g3'])):
            with self.subTest(name):
                s = f'{base} {CL} {CL5} {G3} {GOK("AuthRequired")} {SH}'
                self.assertEqual(labels(s), {'x-b-4', 'R2-bp'})

    def test_client_inconsistent(self):
        # (b) 5 fails, (b′) has no client condition.
        s = f'{R1_SPEC["g3g3"]} {POST}'
        bad = {
            'no ?Cl': f'{CLI0} ?Status{{1,t1,AuthRequired,false}} !Get{{3,t1}} ?GetOk{{3,t1,AuthRequired}} !Shutdown{{}}',
            'no ?Au': f'{CLI0} ?StreamClose{{1}} !Get{{3,t1}} ?GetOk{{3,t1,AuthRequired}} !Shutdown{{}}',
            'item between': f'{CLI0} ?Status{{1,t1,AuthRequired,false}} ?TaskItem{{1,t1,AuthRequired}} ?StreamClose{{1}} '
                            '!Get{3,t1} ?GetOk{3,t1,AuthRequired} !Shutdown{}',
            'no Shutdown': f'{CLI0} ?Status{{1,t1,AuthRequired,false}} ?StreamClose{{1}} !Get{{3,t1}} '
                           '?GetOk{3,t1,AuthRequired}',
            'Get before ?Cl': f'{CLI0} ?Status{{1,t1,AuthRequired,false}} !Get{{3,t1}} ?StreamClose{{1}} '
                              '?GetOk{3,t1,AuthRequired} !Shutdown{}',
            'cancel unanswered': f'{CLI0} ?Status{{1,t1,AuthRequired,false}} !Cancel{{2,t1}} ?StreamClose{{1}} '
                                 '!Get{3,t1} ?GetOk{3,t1,AuthRequired} !Shutdown{}',
        }
        for name, c in bad.items():
            with self.subTest(name):
                self.assertEqual(labels(s, c), {'x-b-5', 'R2-bp'})


class R2AndCancel(unittest.TestCase):
    """R2-like words (c1, cancel-auth) and the cancel paths at AuthRequired."""

    def test_r2_slice_no_early_close(self):
        for name, s in R2_SPEC.items():
            with self.subTest(name):
                self.assertEqual(labels(s), NONE)

    def test_close_in_committing_completed_step(self):
        # E5 classification: "a close inside a ?W3, committing ?C or cancel-commit step is not excused".
        cases = {
            '?C commits, tail without status': f'{PRE} {W1} {W2} {A} {AU} {C} {CL} {D} {G3} {GOK("Completed")} {SH}',
            '?C commits, Cl before the status': f'{PRE} {W1} {W2} {A} {AU} {C} {CL} !Status{{1,t1,Completed,true}} {D}',
            '?W3 (c2) then close': f'{PRE} {W1} {W2} {A} {AU} {W1} {CL} {C} {D}',
            'cancel commit (A)': f'{PRE} {W1} {W2} {A} {AU} {CN2} !CancelOk{{2,t1,Canceled}} {CL} {CB} {X} {D}',
            'cancel commit, Cl then Status': f'{PRE} {W1} {W2} {A} {AU} {CN2} !CancelOk{{2,t1,Canceled}} {CL} '
                                             f'!Status{{1,t1,Canceled,true}} {CB} {X} {D}',
        }
        for name, s in cases.items():
            with self.subTest(name):
                got = labels(s)
                self.assertFalse(got & BOTH, f'{name}: {sorted(got)}')
                self.assertEqual(got, NONE)

    def test_cancel_refused_at_auth_then_early_close(self):
        # ca, c0, B3-R at AuthRequired (O4 default), then the early close at ?D; client cancelled and got its answer.
        s = f'{PRE} {W1} {W2} {A} {AU} {CN2} !CancelErr{{2,TaskNotCancelable}} {D} {POST}'
        c = f'{CLI0} ?Status{{1,t1,AuthRequired,false}} !Cancel{{2,t1}} ?CancelErr{{2,TaskNotCancelable}} ' \
            '?StreamClose{1} !Get{3,t1} ?GetOk{3,t1,AuthRequired} !Shutdown{}'
        self.assertEqual(labels(s, c), BOTH)

    def test_cancel_deferred_close_then_canceled(self):
        # ca, c0, B3-D at AuthRequired (pc := 2, Cb), early close at ?D while still AuthRequired, then ?X commits
        # Canceled (T5b) with Ok; the client cancelled between ?Au and ?Cl ("!Cn2 may lie between").
        s = f'{PRE} {W1} {W2} {A} {AU} {CN2} {CB} {D} {CL} {X} !CancelOk{{2,t1,Canceled}} {G3} {GOK("Canceled")} {SH}'
        c = f'{CLI0} ?Status{{1,t1,AuthRequired,false}} !Cancel{{2,t1}} ?StreamClose{{1}} ?CancelOk{{2,t1,Canceled}} ' \
            '!Get{3,t1} ?GetOk{3,t1,Canceled} !Shutdown{}'
        self.assertEqual(labels(s, c), BOTH)

    def test_suppressed_completed_then_close(self):
        # ca, c1, B3-D, race row D/Cred<Cb: ?C Suppressed (T3c(ii), ts stays AuthRequired) and stream 1 closed in that
        # step; ?X commits Canceled (T5b, Ok). The ?C step commits nothing, so the close is an early close and the
        # word is a spec⁺ word with the extra close there: (b) holds.
        s = f'{PRE} {W1} {W2} {A} {AU} {CN2} {CB} {C} {CL} {D} {X} !CancelOk{{2,t1,Canceled}} {G3} {GOK("Canceled")} {SH}'
        c = f'{CLI0} ?Status{{1,t1,AuthRequired,false}} !Cancel{{2,t1}} ?StreamClose{{1}} !Get{{3,t1}} ' \
            '?CancelOk{2,t1,Canceled} ?GetOk{3,t1,Canceled} !Shutdown{}'
        self.assertEqual(labels(s, c), BOTH)

    def test_completed_after_suppress_option_is_not_an_early_close(self):
        # Same prefix, but ?X releases the held CancelErr (T5a): only T3c(i) Complete explains the word, so the ?C
        # step committed Completed and the close is the terminal tail (a spec word, in fact). By E5 classification ("the state
        # committed after the receive of j's step is AuthRequired", "a close inside a committing ?C step is not
        # excused") there is no early close: no R2 label and no early-close note.
        # was DISAGREES (fixed in rev 1a): classify5.early_closes tests "some state of the spec⁺⁺ replay after j's step" is AuthRequired;
        # the T3c(ii)+extra-close branch (dead two steps later at ?X) makes it AuthRequired, so the code reports an
        # early close (n-early-close, x-b-4, x-bp-4). README, Experiment 5 early-close bullet 2 (rev 2a item 13).
        s = f'{PRE} {W1} {W2} {A} {AU} {CN2} {CB} {C} {CL} {D} {X} !CancelErr{{2,TaskNotCancelable}} {G3} ' \
            f'{GOK("Completed")} {SH}'
        got = labels(s)
        self.assertFalse(got & BOTH)
        self.assertEqual(got, NONE)


class Stream5(unittest.TestCase):

    def test_snapshot_close_in_subscribe_step(self):
        # TI5(AuthRequired) in the ?Subscribe{5} step, StreamClose{5} before !Tap{5}; ?Tap5 later drained (TP2).
        for name, s in (
                ('Au on 1', f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} {CL5} !Tap{{5}} '
                            f'{TAP5} {D}'),
                ('no Au on 1', f'{PRE} {W1} {W2} {A} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} {CL5} !Tap{{5}} '
                               f'{TAP5} {D}'),
                ('Tap after ?D', f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} {CL5} '
                                 f'!Tap{{5}} {D} {TAP5} ?End{{}}')):
            with self.subTest(name):
                self.assertEqual(labels(s, CLI0), {'x-b-1', 'R2-bp'})

    def test_snapshot_close_in_later_step(self):
        for name, s in (
                ('at ?D', f'{R1_SPEC["g3g3"]} {CL5}'),
                ('at ?Tap5', f'{PRE} {W1} {W2} {A} {AU} {SUB5("AuthRequired")} {TAP5} {CL5} {D}')):
            with self.subTest(name):
                self.assertEqual(labels(s, CLI0), {'x-b-1', 'R2-bp'})

    def test_au5_status_close(self):
        # Stream 5 active at ?A with Au5, closed at ?D; stream 1 stays open: (b′) only.
        self.assertEqual(labels(f'{R1_SPEC["g1g1 Au Au5"]} {CL5}', CLI0), {'x-b-1', 'R2-bp'})

    def test_snapshot_close_after_tap_same_step(self):
        # E5 classification: for a snapshot, the close follows TI5(AuthRequired) "in the ?Subscribe{r} step, before the step's last
        # send !Tap{r}, or comes in a later step"; a close after !Tap{5} in the same step is neither.
        # was DISAGREES (fixed in rev 1a): the code gives {'R2-bp', 'x-b-1'}: early_closes ignores !Tap{5}, and sim5 compares a step's sends
        # by per-stream signature (Tap in the unordered multiset), so the order of !Tap{5} and !StreamClose{5} inside
        # the step is not seen. README, Experiment 5 early-close bullet 1, parenthesis ("before the step's last send !Tap{r}").
        s = f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} !Tap{{5}} {CL5} {TAP5} {D}'
        got = labels(s, CLI0)
        self.assertFalse(got & BOTH, sorted(got))

    def test_mixed_extra_closes_one_invalid(self):
        # Rev 1b: stream 5's close after !Tap{5} in the ?Subscribe{5} step is not an early close (E5 classification bullet 1,
        # parenthesis); stream 1's close at ?D is one. (b): the word is not a spec⁺ word (spec⁺ closes stream 1 only,
        # and the spec has no close at AuthRequired), so condition 4 fails. (b′): the first early close is stream 1's
        # (covered prefix), but the additional non-terminal close of stream 5 is not an early close of its own stream,
        # so ws is not a word of spec⁺⁺ as (b′) requires. Not excused; the stream-1 early close is noted.
        s = f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} !Tap{{5}} {CL5} {TAP5} {D} {POST}'
        self.assertEqual(labels(s), {'x-b-4', 'x-bp-4', 'unexcused', 'n-early-close'})

    def test_mixed_extra_closes_both_valid(self):
        # The same with !Cl5 before !Tap{5}: both closes are early closes. (b) still fails condition 4 (spec⁺ has
        # no extra close on stream 5); (b′) holds.
        s = f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} {CL5} !Tap{{5}} {TAP5} {D} {POST}'
        self.assertEqual(labels(s), {'x-b-4', 'R2-bp'})

    def test_tt_placement(self):
        # TI5(AuthRequired) first in the ?Tap{5} step, then Cl5; AuthRequired committed at ?Subscribe{5}: TT row and
        # the TT close note, never an R2 label.
        s = f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !Tap{{5}} {TAP5} !TaskItem{{5,t1,AuthRequired}} {CL5} {D}'
        got = labels(s, CLI0)
        self.assertFalse(got & BOTH)
        self.assertEqual(got, NONE | {'d-TT-placement', 'n-early-close-after-TT'})

    def test_tt_snapshot_instant(self):
        # ?Sub5 at Working, ?A in the window, ?Tap5 !TI5(AuthRequired) !Cl5: snapshot-instant difference.
        s = f'{PRE} {W1} {W2} ?Subscribe{{5,t1}} !Tap{{5}} {A} {AU} {TAP5} !TaskItem{{5,t1,AuthRequired}} {CL5} {D}'
        got = labels(s, CLI0)
        self.assertFalse(got & BOTH)
        self.assertEqual(got, NONE | {'d-TT-snapshot-instant', 'n-early-close-after-TT'})

    def test_tt_with_stream1_early_close(self):
        # A TT word whose stream 1 also closes early: the word is not a spec⁺ / spec⁺⁺ word (the ?Subscribe step
        # lacks its snapshot), so neither predicate holds; the stream-1 early close is noted.
        s = f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !Tap{{5}} {TAP5} !TaskItem{{5,t1,AuthRequired}} {CL5} {D} {POST}'
        got = labels(s)
        self.assertEqual(got, {'x-b-4', 'x-bp-4', 'unexcused', 'n-early-close', 'd-TT-placement',
                               'n-early-close-after-TT'})

    def test_tt_item_then_status_no_note(self):
        # A TT snapshot not followed by a close: no TT close note (and no early close).
        s = f'{PRE} {W1} {W2} {A} {AU} ?Subscribe{{5,t1}} !Tap{{5}} {TAP5} !TaskItem{{5,t1,AuthRequired}} {D}'
        self.assertEqual(labels(s, CLI0), NONE)


class CheckSpec(unittest.TestCase):
    """--check-spec: every spec observation replays (plus=None) and has no early close; exit 1 otherwise."""

    def run_check(self, servers):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, 'spec.jsonl')
            with open(p, 'w') as fh:
                fh.write(json.dumps({'enumeration': 'complete'}) + '\n')
                for s in servers:
                    fh.write(word_text(s) + '\n')
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                with self.assertRaises(SystemExit) as cm:
                    classify5.check_spec(p)
        return cm.exception.code, out.getvalue()

    def test_spec_words_pass(self):
        code, out = self.run_check(ALL_SPEC)
        self.assertEqual(code, 0, out)
        self.assertIn(f'{len(ALL_SPEC)} observations, 0 not replayed', out)

    def test_early_close_flagged(self):
        code, out = self.run_check(ALL_SPEC + [f'{R1_SPEC["g3g3"]} {POST}', f'{R1_SPEC["g3g3"]} {CL5}'])
        self.assertEqual(code, 1, out)
        self.assertIn('2 not replayed or with an early close', out)
        self.assertIn('x-early-close', out)

    def test_not_replayed_flagged(self):
        code, out = self.run_check([f'{PRE} {W1} {W2} {A} {AU} {AU} {D}'])
        self.assertEqual(code, 1, out)
        self.assertIn('x-not-replayed', out)


if __name__ == '__main__':
    unittest.main()
