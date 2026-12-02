#!/usr/bin/env python3
"""Unit test of joinfmt5.read on `conf-join --merge` outputs: the extra 4th line
`merge: spec_groups=N impl_lines=N max_group_lines=N` (N unsigned decimal, no leading zero) is accepted only there,
dropped before the header checks, and refusals keep the file's own line numbers.
Run: python3 joinfmt5_merge_test.py"""
import os, re, sys, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import joinfmt5
import classify5_test as T
from classify5_rev2_test import join_lines, SUBW_AU

MERGE = 'merge: spec_groups=6824702 impl_lines=15324 max_group_lines=1'
WORDS = [
    T.word_text(f'{T.R1_SPEC["g3g3"]} {T.POST}', T.CLIB, SUBW_AU, ('done', 'blocked', 'blocked')),
    T.word_text(f'{T.R1_SPEC["g3g3"]} {T.CL5}', T.CLI0, f'{SUBW_AU} ?StreamClose{{5}}', ('blocked', 'blocked', 'done')),
]


def plain():
    return join_lines(WORDS)


def merged(line=MERGE, at=3):
    L = plain()
    return L[:at] + [line] + L[at:]


def refused_line(lines):
    """The file line number of the Refused message (`name:LINE: …`)."""
    try:
        joinfmt5.read(lines, 'f')
    except joinfmt5.Refused as e:
        m = re.match(r'f:(\d+): ', str(e))
        assert m, str(e)
        return int(m.group(1)), str(e)
    raise AssertionError('accepted')


class Merge(unittest.TestCase):

    def test_same_result(self):
        a = joinfmt5.read(plain(), 'p')
        b = joinfmt5.read(merged(), 'm')
        self.assertEqual(len(a), 2)
        self.assertEqual(a, b)
        # with trailing newlines, as main() passes readlines()
        self.assertEqual(joinfmt5.read([l + '\n' for l in merged()], 'm'), a)

    def test_zero_counts(self):
        self.assertEqual(joinfmt5.read(merged('merge: spec_groups=0 impl_lines=0 max_group_lines=0'), 'm'),
                         joinfmt5.read(plain(), 'p'))

    def test_malformed_refused(self):
        for bad in ('merge: spec_groups=-1 impl_lines=15324 max_group_lines=1',
                    'merge: spec_groups=x impl_lines=15324 max_group_lines=1',
                    'merge: spec_groups=01 impl_lines=15324 max_group_lines=1',
                    'merge: spec_groups=6824702 impl_lines=15324 max_group_lines=1 extra',
                    'merge: spec_groups=6824702 impl_lines=15324 max_group_lines=1 ',
                    ' merge: spec_groups=6824702 impl_lines=15324 max_group_lines=1',
                    'merge: spec_groups=6824702 max_group_lines=1 impl_lines=15324',
                    'merge: spec_groups=6824702 impl_lines=15324',
                    'merge:'):
            with self.subTest(bad):
                n, msg = refused_line(merged(bad))
                self.assertEqual(n, 4, msg)

    def test_twice_refused(self):
        n, msg = refused_line(merged(at=3)[:4] + [MERGE] + plain()[3:])
        self.assertEqual(n, 5, msg)

    def test_other_header_positions_refused(self):
        for at in (0, 1, 2, 4, 5):
            with self.subTest(at=at):
                refused_line(merged(at=at))

    def test_in_residual_blocks_refused(self):
        for at in (6, 8, 9):               # before a residual line, between decide and witness, after a witness
            with self.subTest(at=at):
                refused_line(merged(at=at))

    def test_in_measurements_refused(self):
        # "the merge line in any other position is refused": also after `--- measurements`.
        # DISAGREES: KV accepts `merge: …` as an ordinary measurement key (key `merge`), so this file is read.
        L = plain()
        k = L.index('--- measurements')
        refused_line(L[:k + 1] + [MERGE] + L[k + 1:])

    def test_line_numbers_shift_by_one_after_the_header(self):
        def broken(L):
            # drop the decide line of the first residual (file line 7 without merge, 8 with)
            k = next(i for i, l in enumerate(L) if l.startswith('no-bucket '))
            return L[:k + 1] + L[k + 2:]
        n0, m0 = refused_line(broken(plain()))
        n1, m1 = refused_line(broken(merged()))
        self.assertEqual((n0, n1), (7, 8), (m0, m1))
        # an error reported at the `uncovered:` line (residual count) and at the `decide:` header
        def short(L):
            k = max(i for i, l in enumerate(L) if l.startswith('no-bucket '))
            return L[:k] + L[k + 3:]
        self.assertEqual((refused_line(short(plain()))[0], refused_line(short(merged()))[0]), (4, 5))
        def deccount(L):
            return [l.replace('violations=2', 'violations=1 ').replace('violations=1 ', 'violations=1')
                    .replace('false_alarms=0', 'false_alarms=1') if l.startswith('decide: ') else l for l in L]
        n0, m0 = refused_line(deccount(plain()))
        n1, m1 = refused_line(deccount(merged()))
        self.assertEqual((n0, n1), (5, 6), (m0, m1))
        # a measurement error, far below the header
        bad_m = lambda L: L + ['Bad line']
        self.assertEqual(refused_line(bad_m(merged()))[0], refused_line(bad_m(plain()))[0] + 1)

    def test_header_error_before_the_merge_line_not_shifted(self):
        # the verdict line (file line 3) contradicts uncovered: reported at line 3 in both forms
        f = lambda L: [l.replace('verdict: violation', 'verdict: conforms') for l in L]
        self.assertEqual(refused_line(f(plain()))[0], 3)
        self.assertEqual(refused_line(f(merged()))[0], 3)


if __name__ == '__main__':
    unittest.main(verbosity=2)
