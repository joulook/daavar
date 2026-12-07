#!/usr/bin/env python3
"""AB-06: the waiting-answer shape. A word has it when some message X is processed (`Turn` of X sent)
after the turn of another message ended (`Turn` of Y received) that X's receipt precedes: X waited, and
is processed as the answer to an input request that is newer than X.
Usage: waiting-answer.py <join output (.out)> <export (.jsonl)>
Prints, for the uncovered words of the join output and for all words of the export, how many have it."""
import json
import sys


def event(e):
    d = e.get("r") or e.get("s")
    f = d["f"]
    return ("?" if "r" in e else "!") + d["t"], f[0] if f and not isinstance(f[0], dict) else None


def has_shape(word):
    pos = {}
    for i, e in enumerate(word):
        pos.setdefault(event(e), i)
    for (t, x) in pos:
        if t != "!Turn":
            continue
        for (u, y) in pos:
            if u == "?Turn" and y != x and pos.get(("?Answer", x), len(word)) < pos[(u, y)] < pos[(t, x)]:
                return True
    return False


def words(path, prefix):
    with open(path) as fh:
        for line in fh:
            if prefix:
                if not line.startswith(prefix):
                    continue
                line = line[len(prefix):]
            try:
                o = json.loads(line)
            except ValueError:
                continue
            if isinstance(o, dict) and "server" in o.get("words", {}):
                yield o["words"]["server"]


for path, prefix, what in [(sys.argv[1], "no-slot ", "uncovered words"), (sys.argv[2], "", "words")]:
    n = y = 0
    for w in words(path, prefix):
        n += 1
        y += has_shape(w)
    print(f"{what}: {n}, with the shape: {y}")
