#!/usr/bin/env python3
"""A word-driven replay of the experiment-5 specification server (daavar/benchmarks/a2a-task/rust/src/spec.rs with
the experiment-5 transitions (README, Experiment 5), switches O1_AU_OPTIONAL = O2_EXECDONE_RELEASE = O4_REFUSE_AT_AUTH = true), for
classify5.py. A copy of sim4.py (experiment 4) with only these additions, each marked `E5`:
- the executor's `AuthRequired` report (transitions T2A/T2A'): from Submitted/Working to `AuthRequired`, the AuthRequired status
  optional (O1, BC1/BC3'), no close; rejected at a terminal task as T2';
- `ExecDone` (TX/TX'): one, auth scenarios only, no output of its own, under O2 a B15 release point;
- I12: no spontaneous executor report (Submit, Working, Reply, Completed, AuthRequired) after `ExecDone`;
- the cancel option list of T4b (O4: the refusal also at `AuthRequired`; the same options and order as E4 elsewhere);
- T7: the server also waits for `ExecDone` in an auth scenario;
- `Working` from `AuthRequired` (T2W) and `Completed`/`Reply` from `AuthRequired` (T3b/T3c) take sim4's generic
  non-terminal arms unchanged, as spec.rs does;
- the extended programs of README, Experiment 5 (`plus`): spec⁺ ('b', stream 1 only) and spec⁺⁺ ('bp', streams 1, 5, 6): after any
  step whose committed state is `AuthRequired`, a stream that is open, owed nothing buffered, and whose last sent item
  is an AuthRequired item (`Status{r,t1,AuthRequired,false}`, or for r in 5/6 the snapshot `TaskItem{r,t1,AuthRequired}`)
  may be closed (`StreamClose{r}`, appended to the step's sends) and becomes Gone (nothing more owed; a later `?Tap{r}` is
  TP2). Each extra close taken is recorded in the state as (r, step index) (`ext`).
The rest of this docstring is sim4's (experiment 4).

A word-driven replay of the experiment-4 specification server (daavar/benchmarks/a2a-task/rust/src/spec.rs,
the experiment-4 spec program), for classify4.py. Python port of `Server::step`, `tail`, `terminal_items`, `late`,
`release`, `send_all` and the subscribe/tap/disconnect/end/shutdown transitions, columns A-D (a subscriber exists).

Every `nondet` of spec.rs is a branch here, EXCEPT the order of one step's sends (B8's TaskItem/Exec order, the
insert positions of answers and callbacks, B14's cross-stream merge): a step's sends are compared as a SIGNATURE,
the per-stream item sequences (streams 1, 5, 6, in order) plus the multiset of every other send (answers, executor
messages, `Tap`). So the replay accepts a superset of the spec's server words (it ignores order across streams and
answers); nothing it rejects is a spec word.

step_all(states, recv, sends) -> the successor states consistent with the observed sends (an empty set: no spec
state explains this step). advance_all(states, recv) -> every successor whatever the sends (used after a divergence).
A state is an immutable tuple (see `State`); `ts(state)` etc. read it.
"""
import collections

TERM = ('Completed', 'Canceled')
SUBS = (5, 6)
AU = 'AuthRequired'
# E5: the spec.rs switches O1, O2, O4 (README, Experiment 5), kept at true.
O1_AU_OPTIONAL = True
O2_EXECDONE_RELEASE = True
O4_REFUSE_AT_AUTH = True

class State:
    __slots__ = ('ts', 'st1', 'owed', 'pc', 'cb', 'held', 'unpub', 'msg', 'subs', 'early', 'taps', 'end', 'shut', 'ended',
                 'lastpub', 'q3', 'auth', 'xd', 'last', 'plus', 'ext', 'k')
    def __init__(self):
        self.ts = None; self.st1 = 'U'; self.owed = False; self.pc = None; self.cb = 0; self.held = None
        self.unpub = None; self.msg = False
        self.subs = {5: ('U', (), False), 6: ('U', (), False)}     # r -> (st, buf, cl)
        self.early = None; self.taps = (); self.end = False; self.shut = False; self.ended = False
        self.lastpub = 'Submitted'; self.q3 = False     # the state last published on stream 1; Q3's published reading
        # E5: an auth scenario; ExecDone received; the last item sent on streams 1, 5, 6 (tag, state or None); the
        # extended program (None, 'b' = spec⁺, 'bp' = spec⁺⁺); the extra closes taken ((r, step index), ...); steps done.
        self.auth = False; self.xd = False; self.last = (None, None, None); self.plus = None; self.ext = (); self.k = 0
    def copy(self):
        s = State.__new__(State)
        for a in State.__slots__:
            setattr(s, a, getattr(self, a))
        s.subs = dict(self.subs)
        return s
    def key(self):
        return tuple(getattr(self, a) if a != 'subs' else tuple(sorted(self.subs.items())) for a in State.__slots__)

class Stop(Exception):
    pass

class Chooser:
    """Replays one choice vector; records the arities met so the driver can enumerate all vectors."""
    def __init__(self, vec):
        self.vec = vec; self.i = 0; self.arities = []
    def int(self, n):
        if self.i < len(self.vec):
            c = self.vec[self.i]
        else:
            c = 0; self.vec.append(0)
        self.arities.append(n); self.i += 1
        return c
    def bool(self):
        return self.int(2) == 1

def T1(state='Submitted'):
    return ('TaskItem', (1, 't1', state))

class Run:
    """One execution of one step from one state under one choice vector."""
    def __init__(self, s, ch):
        self.s = s; self.ch = ch; self.side = []      # side: items for subscribe streams, in generation order

    def recv_subs(self):
        return [r for r in SUBS if self.s.subs[r][0] in ('A', 'P') and not self.s.subs[r][2]]

    def any_recv(self):
        return self.s.st1 == 'A' or bool(self.recv_subs())

    def term(self):
        return self.s.ts in TERM

    def publish(self, ev):
        for r in self.recv_subs():
            self.side.append(('Status', (r, 't1', ev[1], ev[2])) if ev[0] == 'S' else ('Err', (r, '*')))
        if self.s.st1 == 'A':
            if ev[0] == 'S':
                self.s.lastpub = ev[1]
            return [('Status', (1, 't1', ev[1], ev[2])) if ev[0] == 'S' else ('Err', (1, '*'))]
        return []

    def close_subs(self):
        for r in self.recv_subs():
            self.side.append(('StreamClose', (r,)))

    def tail(self, c):
        items = []
        if self.s.owed:
            self.s.owed = False
            if self.s.st1 == 'A':
                items.append(T1())
        if self.any_recv() and self.ch.bool():
            items += self.publish(('S', c, True))
        if self.s.st1 == 'A':
            items.append(('StreamClose', (1,)))
        self.close_subs()
        return items

    def terminal_items(self, ans, c, may_hold):
        now = self.ch.bool() if self.any_recv() else True
        if now:
            items = self.tail(c)
        else:
            self.s.unpub = c; items = []
        if ans is not None:
            if may_hold and self.ch.bool():
                self.s.held = ans
            else:
                items.append(ans)
        return items

    def late(self, rejected):
        c = self.s.unpub
        if c is None:
            return []
        k = self.ch.int(3 if rejected else 2)
        if k == 0:
            return []
        self.s.unpub = None
        if k == 1:
            return self.tail(c)
        items = []
        if self.s.owed:
            self.s.owed = False
            if self.s.st1 == 'A':
                items.append(T1())
        items += self.publish(('E',))
        if self.s.st1 == 'A':
            items.append(('StreamClose', (1,)))
        self.close_subs()
        return items

    def release(self, outs, forced):
        if self.s.held is not None and (forced or self.ch.bool()):
            outs.append(self.s.held); self.s.held = None
        return outs

    def answer_terminal(self, req):
        if self.s.ts == 'Canceled' and self.ch.bool():
            return ('CancelOk', (req, 't1', 'Canceled'))
        return ('CancelErr', (req, 'TaskNotCancelable'))

    def send_all(self, outs):
        """Route the side items (active: sent; pending: early or buffered, M17); return the step's sends."""
        sends = list(outs)
        side, self.side = self.side, []
        for r in SUBS:
            seq = [m for m in side if m[1][0] == r]
            if not seq:
                continue
            st, buf, cl = self.s.subs[r]
            if any(m[0] == 'StreamClose' for m in seq):
                cl = True
            if st == 'A':
                sends += seq
                if any(m[0] == 'StreamClose' for m in seq):
                    st = 'C'
            elif st == 'P':
                if self.s.early is None:
                    self.s.early = self.ch.bool()
                if self.s.early:
                    sends += seq
                else:
                    buf = buf + tuple(seq)
            else:
                raise Stop()
            self.s.subs[r] = (st, buf, cl)
        last = list(self.s.last)
        for m in sends:
            if m[0] in ('TaskItem', 'Status', 'StreamClose', 'MessageItem') or (m[0] == 'Err' and m[1][0] in (1, 5, 6)):
                last[(1, 5, 6).index(m[1][0])] = (m[0], m[1][2] if m[0] in ('TaskItem', 'Status') else None)
            if m[0] == 'StreamClose' and m[1][0] == 1:
                self.s.st1 = 'C'
            if m[0] == 'CancelCb':
                self.s.cb += 1
        self.s.last = tuple(last)
        return sends

    def extra_closes(self):
        """E5 README, Experiment 5 spec⁺ / spec⁺⁺: the optional extra closes after the step (see the module docstring)."""
        s = self.s
        if s.plus is None or s.ts != AU:
            return []
        out = []
        for i, r in enumerate((1, 5, 6)):
            if r != 1 and s.plus != 'bp':
                continue
            if s.last[i] not in (('Status', AU), ('TaskItem', AU) if r != 1 else None):
                continue
            if r == 1:
                if s.st1 != 'A':
                    continue
            else:
                st, buf, cl = s.subs[r]
                if st not in ('A', 'P') or buf or cl:
                    continue
            if not self.ch.bool():
                continue
            out.append(('StreamClose', (r,)))
            l = list(s.last); l[i] = ('StreamClose', None); s.last = tuple(l)
            if r == 1:
                s.st1 = 'G'
            else:
                st, buf, cl = s.subs[r]
                s.subs[r] = ('G', (), True)
            s.ext = s.ext + ((r, s.k),)
        return out

    def b15(self):
        return self.late(False)

    def step(self, recv):
        t, f = recv
        s = self.s
        if t == 'SendStream':
            if s.ts is not None:
                raise Stop()
            s.ts = 'Submitted'; s.st1 = 'A'
            k = self.ch.int(3)
            if k < 2:
                return self.send_all([T1(), ('Exec', ('t1',))])
            s.owed = True
            return self.send_all([('Exec', ('t1',))])
        if t in ('Submit', 'Working', 'Reply', 'Completed', AU) and s.xd:
            raise Stop()            # E5 I12: no spontaneous executor report after ExecDone
        if t == AU:
            # E5 T2A / T2A' (spec.rs `ToServer::AuthRequired`).
            if s.ts is None or not s.auth:
                raise Stop()
            if self.term():
                return self.send_all(self.release(self.late(True), False))
            if s.ts not in ('Submitted', 'Working'):
                raise Stop()        # T2A'': unreachable (spec.rs asserts)
            outs = []
            if s.owed:
                s.owed = False
                if s.st1 == 'A':
                    outs.append(T1())
            s.ts = AU
            if self.any_recv() and (not O1_AU_OPTIONAL or self.ch.bool()):
                outs += self.publish(('S', AU, False))
            return self.send_all(outs)
        if t == 'ExecDone':
            # E5 TX / TX'.
            if not s.auth or s.xd:
                raise Stop()
            s.xd = True
            return self.send_all(self.b15() if O2_EXECDONE_RELEASE else [])
        if t == 'Submit':
            if s.ts is None:
                raise Stop()
            if self.term():
                return self.send_all(self.release(self.late(True), False))
            if s.owed:
                s.owed = False
                return self.send_all([T1()] if s.st1 == 'A' else [])
            return []
        if t == 'Working':
            if s.ts is None:
                raise Stop()
            if s.ts == 'Working':
                if self.any_recv() and self.ch.bool():
                    return self.send_all(self.publish(('S', 'Working', False)))
                return []
            if self.term():
                return self.send_all(self.release(self.late(True), False))
            outs = []
            if s.owed:
                s.owed = False
                if s.st1 == 'A':
                    outs.append(T1())
            s.ts = 'Working'
            if self.any_recv() and self.ch.bool():
                outs += self.publish(('S', 'Working', False))
            return self.send_all(outs)
        if t == 'Reply' and not self.term() and s.ts == 'Submitted' and s.owed and s.pc is None and s.cb == 0:
            if s.st1 != 'A':
                raise Stop()
            s.owed = False; s.msg = True
            for r in self.recv_subs():
                if self.ch.bool():
                    self.side.append(('Err', (r, '*')))
                self.side.append(('StreamClose', (r,)))
            return self.send_all([('MessageItem', (1,)), ('StreamClose', (1,))])
        if t in ('Completed', 'Reply'):
            if s.ts is None:
                raise Stop()
            if self.term():
                return self.send_all(self.release(self.late(True), False))
            if s.pc is None:
                s.ts = 'Completed'
                return self.send_all(self.terminal_items(None, 'Completed', False))
            if self.ch.bool():
                req = s.pc; s.pc = None; s.ts = 'Completed'
                return self.send_all(self.terminal_items(('CancelErr', (req, 'TaskNotCancelable')), 'Completed', True))
            return []
        if t in ('Cancel', 'Get') and s.msg:
            return self.send_all([('Err', (f[0], '*'))])
        if t == 'Cancel':
            req = f[0]
            if s.ts is None:
                raise Stop()
            if self.term():
                outs = self.late(False)
                a = self.answer_terminal(req)
                callback = self.ch.bool()
                if callback and self.ch.bool():
                    if s.held is not None:
                        raise Stop()
                    s.held = a
                else:
                    outs.append(a)
                if callback:
                    outs.append(('CancelCb', ('t1',)))
                return self.send_all(outs)
            # E5 T4b: the option list of spec.rs (the same options and order as E4 unless the task is AuthRequired).
            opts = [0, 1]
            if s.ts != AU or O4_REFUSE_AT_AUTH:
                opts.append(2)
            if s.owed and s.ts == 'Submitted':
                opts.append(3)
            k = opts[self.ch.int(len(opts))]
            if k == 3:
                return self.send_all([('Err', (req, '*'))])
            if k == 0:
                s.ts = 'Canceled'
                outs = self.terminal_items(('CancelOk', (req, 't1', 'Canceled')), 'Canceled', True)
                return self.send_all(outs + [('CancelCb', ('t1',))])
            if k == 1:
                s.pc = req
                return self.send_all([('CancelCb', ('t1',))])
            return self.send_all([('CancelErr', (req, 'TaskNotCancelable'))])
        if t == 'Canceled':
            if s.cb <= 0:
                raise Stop()
            s.cb -= 1
            if not self.term():
                if s.pc is None:
                    raise Stop()
                req = s.pc; s.pc = None; s.ts = 'Canceled'
                return self.send_all(self.terminal_items(('CancelOk', (req, 't1', 'Canceled')), 'Canceled', False))
            return self.send_all(self.release(self.late(False), s.cb == 0))
        if t == 'Get':
            if s.ts is None:
                raise Stop()
            return self.send_all(self.b15() + [('GetOk', (f[0], 't1', s.ts))])
        if t == 'Subscribe':
            r = f[0]
            if s.subs[r][0] != 'U':
                raise Stop()
            if s.ts is None or s.msg:
                return self.send_all([('SubErr', (r, 'TaskNotFound'))])
            if self.term() and not (s.q3 and s.unpub is not None):
                return self.send_all(self.b15() + [('SubErr', (r, 'UnsupportedOperation'))])
            if self.term():
                # Q3's published alternative (experiment 4, region (2)): in a deferred-tail window the snapshot
                # and the terminal check read the last published state; the stream opens; a tail released by B15
                # here goes to r after its snapshot.
                s.subs[r] = ('P', (), False); s.taps = s.taps + (r,)
                return self.send_all([('TaskItem', (r, 't1', s.lastpub))] + self.b15() + [('Tap', (r,))])
            if s.owed and s.ts == 'Submitted' and self.ch.bool():
                return self.send_all([('SubErr', (r, 'TaskNotFound'))])
            s.subs[r] = ('P', (), False)
            s.taps = s.taps + (r,)
            snap = s.lastpub if s.q3 else s.ts       # Q3's published alternative, region (1): one reading per run
            return self.send_all([('TaskItem', (r, 't1', snap)), ('Tap', (r,))])
        if t == 'Tap':
            r = f[0]
            if r not in s.taps:
                raise Stop()
            taps = list(s.taps); taps.remove(r); s.taps = tuple(taps)
            st, buf, cl = s.subs[r]
            if st == 'G':
                return []
            if st != 'P':
                raise Stop()
            if cl and (s.early or not buf):
                s.subs[r] = ('C', (), cl)
                return self.send_all(self.b15())
            s.subs[r] = ('A', (), cl)
            outs = self.b15()
            self.side = list(buf) + self.side
            sends = self.send_all(outs)
            # buffered items were routed through `side` as an active stream's items
            return sends
        if t == 'Disconnect':
            r = f[0]
            if r == 1:
                if s.st1 == 'A':
                    s.st1 = 'G'
                return []
            st, buf, cl = s.subs[r]
            if st in ('A', 'P'):
                s.subs[r] = ('G', (), cl)
            return []
        if t == 'End':
            if s.end:
                raise Stop()
            s.end = True
            return self.send_all(self.b15())
        if t == 'Shutdown':
            if s.shut:
                raise Stop()
            s.shut = True
            return self.send_all(self.b15())
        raise Stop()

def signature(sends):
    """Per-stream item sequences (streams 1, 5, 6) and the multiset of the other sends."""
    per = {1: [], 5: [], 6: []}; other = collections.Counter()
    for t, f in sends:
        if t in ('TaskItem', 'Status', 'StreamClose', 'MessageItem') or (t == 'Err' and f[0] in (1, 5, 6)):
            per[f[0]].append((t, f))
        else:
            other[(t, f)] += 1
    return (tuple(per[1]), tuple(per[5]), tuple(per[6]), tuple(sorted(other.items())))

def successors(state, recv):
    """All (successor, sends) pairs of one state for one receive (every choice vector)."""
    out = []
    stack = [[]]
    while stack:
        vec = stack.pop()
        s = state.copy(); ch = Chooser(list(vec))
        try:
            if s.ended:
                raise Stop()
            run = Run(s, ch)
            sends = run.step(recv)
            sends = sends + run.extra_closes()      # E5 spec⁺ / spec⁺⁺ (none unless s.plus)
            s.k += 1
            # T7: the server ends at the first step after which Shutdown and End were received, no callback is
            # outstanding and no Tap is in flight (E5: and ExecDone received in an auth scenario); it then tells the
            # executor to end (a send of this step).
            if s.shut and s.end and s.cb == 0 and not s.taps and (not s.auth or s.xd):
                s.ended = True
                sends = sends + [('Shutdown', ())]
            ok = True
        except Stop:
            ok = False
        # enumerate the siblings of every choice made beyond the given prefix
        for j in range(len(vec), len(ch.arities)):
            for c in range(1, ch.arities[j]):
                stack.append(ch.vec[:j] + [c])
        if ok:
            out.append((s, sends))
    return out

def step_all(states, recv, sends):
    sig = signature(sends)
    nxt = {}
    for st in states:
        for s2, out in successors(st, recv):
            if signature(out) == sig:
                nxt[s2.key()] = s2
    return list(nxt.values())

def advance_all(states, recv):
    nxt = {}
    for st in states:
        for s2, _ in successors(st, recv):
            nxt[s2.key()] = s2
    return list(nxt.values())

def initial(q3=False, auth=True, plus=None):
    """The initial states; q3=True replays under Q3's published alternative (labelled, not encoded in spec.rs).
    E5: auth = an auth scenario (README, Experiment 5); plus = None (the spec), 'b' (spec⁺) or 'bp' (spec⁺⁺)."""
    s = State(); s.q3 = q3; s.auth = auth; s.plus = plus
    return [s]
