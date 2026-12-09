#!/usr/bin/env python3
"""AB-06, forms `wait`/`bounded`: classify the uncovered words of a join against `specfix-rcv` by two shapes.
- waiting answer (as waiting-answer.py): some message X is processed (`!Turn X`) after the turn of another
  message Y ended (`?Turn Y`), and X's receipt precedes that `?Turn Y`;
- delayed error: some message X is refused (`!Err X`, no `!Turn X`) and another message Y is processed
  (`!Turn Y`), where X's receipt precedes Y's receipt and Y's receipt precedes X's error. (`specfix-rcv` reads
  the task for X at its receipt and accepts X for the pending request; Y's read at its receipt then finds the
  request answered and Y is never processed, S3, unless X's refusal made it pending again first, S4.)
Blocked words (status `blocked`: a request never answered) are counted apart. Prints the counts (a word may
have both shapes) and every other word with neither.
Usage: delayed-error.py <join output (.out)>"""
import json
import re
import sys


def events(word):
    out = []
    for e in word:
        d = e.get("r") or e.get("s")
        f = d["f"]
        out.append((("?" if "r" in e else "!") + d["t"], f[0] if f and not isinstance(f[0], dict) else None))
    return out


def first(w, ev):
    return w.index(ev) if ev in w else None


def waiting(w):
    for i, (t, x) in enumerate(w):
        if t != "!Turn":
            continue
        rx = first(w, ("?Answer", x))
        for j, (u, y) in enumerate(w[:i]):
            if u == "?Turn" and y != x and rx is not None and rx < j:
                return True
    return False


def delayed(w):
    for (t, x) in w:
        if t != "!Err" or ("!Turn", x) in w:
            continue
        rx, ex = first(w, ("?Answer", x)), first(w, ("!Err", x))
        for (u, y) in w:
            if u == "!Turn" and y != x:
                ry = first(w, ("?Answer", y))
                if rx is not None and ry is not None and rx < ry < ex:
                    return True
    return False


n = a = b = both = blocked = 0
neither = []
with open(sys.argv[1]) as fh:
    for line in fh:
        m = re.match(r"no-[a-z]+ ", line)
        if not m:
            continue
        o = json.loads(line[m.end():])
        n += 1
        if o["statuses"]["server"] == "blocked":
            blocked += 1
            continue
        word = o["words"]["server"]
        w = events(word)
        wa, de = waiting(w), delayed(w)
        a += wa
        b += de
        both += wa and de
        if not (wa or de):
            neither.append(word)
print(f"uncovered words: {n}, blocked: {blocked}, waiting answer: {a}, delayed error: {b}, both: {both}, "
      f"neither: {len(neither)}")
for word in neither:
    print(json.dumps(word))
