#!/usr/bin/env python3
"""Unit test of slice6.py (experiment 6, R6-1 slice counts) on hand-written export lines. Expectations come from
slice6.py's docstring (the slice predicates, shared and per slice), not from the code. A test whose expectation the
code does not meet carries a `# DISAGREES:` comment and is left failing.
Run: python3 slice6_test.py"""
import contextlib, gzip, io, json, os, re, sys, tempfile, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import slice6

UNITS = {'Submitted', 'Working', 'Completed', 'Canceled', 'AuthRequired'}
ROLES = ('client', 'server', 'sub', 'sub6')


def events(s):
    """`?Canceled{t1} !Status{5,t1,Canceled,true}` -> export JSON events (states as unit variants)."""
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


def W(s):
    """A word as slice6 reads it."""
    return [slice6.ev(e) for e in events(s)]


# The server word, by the docstring. Prefix (B8=2): the stream-1 TaskItem in the ?Submit step.
PRE = '?SendStream{1} !Exec{t1} ?Submit{t1} !TaskItem{1,t1,Submitted} ?AuthRequired{t1} !Status{1,t1,AuthRequired,false}'
D = '?ExecDone{t1}'
CL1 = '!StreamClose{1}'
SUB5 = '?Subscribe{5,t1} !TaskItem{5,t1,AuthRequired} !Tap{5}'
SUB6 = '?Subscribe{6,t1} !TaskItem{6,t1,AuthRequired} !Tap{6}'
TAPS = '?Tap{5} ?Tap{6}'
CANCEL = '?Cancel{2,t1} !CancelCb{t1}'
XR = '?Canceled{t1}'
OK = '!CancelOk{2,t1,Canceled}'
END = '?End{} ?SubEnd{6} ?Get{3,t1} !GetOk{3,t1,Canceled} ?Shutdown{} !Shutdown{}'


def X(r):
    return f'!Status{{{r},t1,Canceled,true}}'


def CL(r):
    return f'!StreamClose{{{r}}}'


CORE_TAIL = f'{X(1)} {CL1} {X(5)} {CL(5)} {X(6)} {CL(6)} {OK}'
FIXED_TAIL = f'{X(5)} {CL(5)} {X(6)} {CL(6)} {OK}'


def core(pre=PRE, d=D, subs=f'{SUB5} {SUB6}', taps=TAPS, cancel=CANCEL, x=XR, tail=CORE_TAIL, end=END):
    return f'{pre} {d} {subs} {taps} {cancel} {x} {tail} {end}'


def fixed(pre=PRE, d=f'{D} {CL1}', subs=f'{SUB5} {SUB6}', taps=TAPS, cancel=CANCEL, x=XR, tail=FIXED_TAIL, end=END):
    return f'{pre} {d} {subs} {taps} {cancel} {x} {tail} {end}'


CORE = core()
FIXED = fixed()
CLIENT_CORE = '!SendStream{1} ?TaskItem{1,t1,Submitted} ?Status{1,t1,AuthRequired,false} !Go{t1} !Go{t1}'
CLIENT_FIXED = '!SendStream{1} ?TaskItem{1,t1,Submitted} ?Status{1,t1,AuthRequired,false} ?StreamClose{1} !Go{t1} !Go{t1}'


def line(server, client, sub='?TaskItem{5,t1,AuthRequired}', sub6='?TaskItem{6,t1,AuthRequired}',
         statuses=('done', 'done', 'done', 'done')):
    ws = {'client': events(client), 'server': events(server), 'sub': events(sub), 'sub6': events(sub6)}
    n = sum(len(v) for v in ws.values())
    o = {'statuses': dict(zip(ROLES, statuses)), 'words': ws, 'counts': [0] * (3 * n)}
    return json.dumps(o, separators=(',', ':'))


HEADER = json.dumps({'format': 1, 'minor': 1, 'tool': 'traceforge', 'program': 'tf_a2a_task:spec', 'size': 'x',
                     'visible': list(ROLES), 'roles': list(ROLES), 'model': 'p2p', 'enumeration': 'complete',
                     'encoding': 1}, separators=(',', ':'))


def run(lines, kind, gz=False):
    """slice6.main on a file holding HEADER and `lines`: the printed lines."""
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, 'e.jsonl' + ('.gz' if gz else ''))
        text = HEADER + '\n' + ''.join(l + '\n' for l in lines)
        if gz:
            with gzip.open(p, 'wt') as fh:
                fh.write(text)
        else:
            with open(p, 'w') as fh:
                fh.write(text)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            slice6.main([p, kind])
    return out.getvalue().split('\n')


def counts(got, kind):
    """{role: (distinct words, {statuses: n})} from the printed `<kind> <role> words: N {...}` lines."""
    out = {}
    for l in got:
        m = re.match(rf'{kind} (\w+) words: (\d+) (.*)$', l)
        if m:
            out[m.group(1)] = (int(m.group(2)), eval(m.group(3)))
    return out


class Accepted(unittest.TestCase):
    """(a), (b): the slices' own words; each slice rejects the other's."""

    def test_core(self):
        self.assertTrue(slice6.server_ok(W(CORE), 'core'))
        self.assertTrue(slice6.client_ok(W(CLIENT_CORE), 'core'))
        self.assertFalse(slice6.server_ok(W(CORE), 'fixed'))
        self.assertFalse(slice6.client_ok(W(CLIENT_CORE), 'fixed'))

    def test_fixed(self):
        self.assertTrue(slice6.server_ok(W(FIXED), 'fixed'))
        self.assertTrue(slice6.client_ok(W(CLIENT_FIXED), 'fixed'))
        self.assertFalse(slice6.server_ok(W(FIXED), 'core'))
        self.assertFalse(slice6.client_ok(W(CLIENT_FIXED), 'core'))

    def test_orders_the_predicates_allow(self):
        # Subscriptions in either order, taps in either order, the tail in any order keeping each status before its
        # close, the end receives in any order with Get before Shutdown (the last receive sends !Shutdown).
        for w in [
            core(subs=f'{SUB6} {SUB5}'),
            core(taps='?Tap{6} ?Tap{5}'),
            core(subs=SUB5, taps=f'?Tap{{5}} {SUB6} ?Tap{{6}}'),
            core(tail=f'{OK} {X(6)} {X(5)} {CL(6)} {X(1)} {CL(5)} {CL1}'),
            core(end='?Get{3,t1} !GetOk{3,t1,Canceled} ?Shutdown{} ?SubEnd{6} ?End{} !Shutdown{}'),
            core(end='?SubEnd{6} ?Get{3,t1} !GetOk{3,t1,Canceled} ?Shutdown{} ?End{} !Shutdown{}'),
        ]:
            self.assertTrue(slice6.server_ok(W(w), 'core'), w)
        self.assertTrue(slice6.server_ok(W(fixed(tail=f'{X(6)} {X(5)} {CL(5)} {OK} {CL(6)}')), 'fixed'))
        # the client prefix: anything after it
        self.assertTrue(slice6.client_ok(W(CLIENT_CORE + ' ?CancelOk{2,t1,Canceled}'), 'core'))


class OnePredicateViolated(unittest.TestCase):
    """(c): each word breaks exactly one predicate of the docstring and is out of the slice."""

    def out(self, w, kind='core'):
        self.assertFalse(slice6.server_ok(W(w), kind), w)

    def test_prefix(self):
        self.out(core(pre='?SendStream{1} !TaskItem{1,t1,Submitted} !Exec{t1} ?Submit{t1} ?AuthRequired{t1} '
                          '!Status{1,t1,AuthRequired,false}'))                        # B8=1: TI in the ?SS step
        self.out(core(pre='?SendStream{1} ?Submit{t1} !TaskItem{1,t1,Submitted} ?AuthRequired{t1} '
                          '!Status{1,t1,AuthRequired,false}'))                        # no !Exec
        self.out(core(pre=PRE.replace('AuthRequired,false', 'AuthRequired,true')))    # the status final
        self.out(core(d=''))                                                          # no ?ExecDone
        self.out(core(pre='?SendStream{1} !Exec{t1} ?AuthRequired{t1} !Status{1,t1,AuthRequired,false} ?Submit{t1} '
                          '!TaskItem{1,t1,Submitted}'))                               # ?Submit after ?AuthRequired

    def test_subscription_acceptance(self):
        self.out(core(subs=f'?Subscribe{{5,t1}} !TaskItem{{5,t1,AuthRequired}} {SUB6}'))      # no !Tap{5}
        self.out(core(subs=f'?Subscribe{{5,t1}} !Tap{{5}} !TaskItem{{5,t1,AuthRequired}} {SUB6}'))  # Tap first
        self.out(core(subs=f'?Subscribe{{5,t1}} !TaskItem{{5,t1,Submitted}} !Tap{{5}} {SUB6}'))     # other state
        self.out(core(subs=SUB5))                                                     # stream 6 never subscribes

    def test_both_taps_before_cancel(self):
        self.out(core(taps='?Tap{5}', cancel=f'{CANCEL} ?Tap{{6}}'))
        self.out(core(taps='?Tap{5}'))                                                # ?Tap{6} never received

    def test_cancel_step(self):
        self.out(core(cancel='?Cancel{2,t1}'))                                        # nothing sent
        self.out(core(cancel=f'{CANCEL} !CancelOk{{2,t1,Canceled}}'))                 # more than !CancelCb
        self.out(core(cancel=f'{CANCEL} ?Cancel{{2,t1}}'))                            # a second ?Cancel

    def test_canceled_step_tail_and_order(self):
        self.out(core(tail=f'{CL1} {X(1)} {X(5)} {CL(5)} {X(6)} {CL(6)} {OK}'))      # Cl1 before X1
        self.out(core(tail=f'{X(1)} {CL1} {X(5)} {CL(5)} {CL(6)} {OK}'))             # no X6
        self.out(core(tail=f'{X(1)} {CL1} {X(5)} {CL(5)} {X(6)} {CL(6)}'))           # no CancelOk
        self.out(core(tail=CORE_TAIL + ' !TaskItem{5,t1,Canceled}'))                 # something else
        self.out(fixed(tail=FIXED_TAIL + f' {X(1)}'), 'fixed')                       # a later stream-1 item

    def test_no_extra_taskitem_or_streamclose(self):
        self.out(core(taps='?Tap{5} !TaskItem{5,t1,AuthRequired} ?Tap{6}'))          # a snapshot in a ?Tap step
        self.out(core(taps=f'?Tap{{5}} {CL(5)} ?Tap{{6}}'))                          # a close before ?Canceled
        self.out(core(d=f'{D} {CL1}'))                                                # core: Cl1 at ?ExecDone
        self.out(fixed(d=D, tail=f'{CL1} {FIXED_TAIL}'), 'fixed')                    # fixed: Cl1 not at ?ExecDone
        self.out(core(end=END + ' !TaskItem{1,t1,Canceled}'))                       # a final snapshot at the end

    def test_end_condition_and_shutdown(self):
        # Get after Shutdown (the end condition still completes at ?End, which sends !Shutdown)
        self.out(core(end='?SubEnd{6} ?Shutdown{} ?Get{3,t1} !GetOk{3,t1,Canceled} ?End{} !Shutdown{}'))
        # !Shutdown in a step that does not complete the end condition
        self.out(core(end='?End{} !Shutdown{} ?SubEnd{6} ?Get{3,t1} !GetOk{3,t1,Canceled} ?Shutdown{}'))
        self.out(core(end='?End{} ?Get{3,t1} !GetOk{3,t1,Canceled} ?Shutdown{} !Shutdown{}'))   # no ?SubEnd
        self.out(core(end='?End{} ?SubEnd{6} ?Get{3,t1} ?Shutdown{} !Shutdown{}'))          # Get unanswered
        self.out(core(end='?End{} ?SubEnd{6} ?Get{3,t1} !GetOk{3,t1,Completed} ?Shutdown{} !Shutdown{}'))
        self.out(core(end=END + ' !Exec{t1}'))                                       # the word does not end
        self.out(core(end='?End{} ?SubEnd{6} ?Get{3,t1} !GetOk{3,t1,Canceled} ?Shutdown{}'))   # no !Shutdown

    def test_client_prefix(self):
        self.assertFalse(slice6.client_ok(W('!SendStream{1} ?TaskItem{1,t1,Submitted} !Go{t1} !Go{t1}'), 'core'))
        self.assertFalse(slice6.client_ok(W(CLIENT_CORE.replace(' !Go{t1} !Go{t1}', ' !Go{t1}')), 'core'))

    # Predicates the docstring states with an argument the code does not read.

    def test_cancel_request_id(self):
        # DISAGREES: the docstring's single ?Cancel{2}; the code checks the receive's name and the step's sends only,
        # so a ?Cancel{9,t1} (with the answer still CancelOk{2}) is in the slice.
        self.out(core(cancel='?Cancel{9,t1} !CancelCb{t1}'))

    def test_subend_stream(self):
        # DISAGREES: the docstring's ?SubEnd{6}; the code checks the receive's name only.
        self.out(core(end='?End{} ?SubEnd{5} ?Get{3,t1} !GetOk{3,t1,Canceled} ?Shutdown{} !Shutdown{}'))

    def test_get_request_id(self):
        # DISAGREES: the docstring's ?Get{3}; the code checks the receive's name and the answer GetOk{3,..} only.
        self.out(core(end='?End{} ?SubEnd{6} ?Get{4,t1} !GetOk{3,t1,Canceled} ?Shutdown{} !Shutdown{}'))


class Counts(unittest.TestCase):
    """(d), (e): distinct words per role and their statuses, over a file (plain and gzip)."""

    LINES = [
        # in the core slice: two distinct sub words, one sub6 word
        line(CORE, CLIENT_CORE),
        line(CORE, CLIENT_CORE + ' ?CancelOk{2,t1,Canceled}', sub='?TaskItem{5,t1,AuthRequired} ?Tap{5}'),
        # the same server word again, sub blocked: the server word is counted once, done; the sub word blocked
        line(CORE, CLIENT_CORE, sub='?TaskItem{5,t1,AuthRequired} ?Status{5,t1,Canceled,true}',
             statuses=('done', 'done', 'blocked', 'done')),
        # a server word blocked and done in two lines: one word, statuses blocked/done
        line(core(taps='?Tap{6} ?Tap{5}'), CLIENT_CORE, statuses=('done', 'blocked', 'done', 'done')),
        line(core(taps='?Tap{6} ?Tap{5}'), CLIENT_CORE + ' ?Get{3}'),
        # out of the core slice
        line(FIXED, CLIENT_FIXED),
        line(core(cancel='?Cancel{2,t1}'), CLIENT_CORE),
        line(CORE, CLIENT_FIXED),
    ]

    def check(self, gz):
        got = run(self.LINES, 'core', gz)
        self.assertIn("header size: x enumeration: complete roles: ['client', 'server', 'sub', 'sub6'] "
                      'observations: 8 in slice: 5', got)
        c = counts(got, 'core')
        self.assertEqual(c['server'], (2, {'done': 1, 'blocked/done': 1}))
        self.assertEqual(c['client'], (3, {'done': 3}))
        self.assertEqual(c['sub'], (3, {'done': 2, 'blocked': 1}))
        self.assertEqual(c['sub6'], (1, {'done': 1}))
        got = run(self.LINES, 'fixed', gz)
        self.assertTrue(any(l.endswith('observations: 8 in slice: 1') for l in got), got)
        c = counts(got, 'fixed')
        self.assertEqual(c['server'], (1, {'done': 1}))
        self.assertEqual(c['client'], (1, {'done': 1}))
        self.assertEqual(c['sub'], (1, {'done': 1}))
        self.assertEqual(c['sub6'], (1, {'done': 1}))

    def test_plain(self):
        self.check(False)

    def test_gzip(self):
        self.check(True)

    def test_gzip_equals_plain(self):
        self.assertEqual(run(self.LINES, 'core', True), run(self.LINES, 'core', False))
        self.assertEqual(run(self.LINES, 'fixed', True), run(self.LINES, 'fixed', False))


if __name__ == '__main__':
    unittest.main(verbosity=2)
