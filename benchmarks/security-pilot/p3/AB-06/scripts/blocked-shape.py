#!/usr/bin/env python3
"""AB-06, forms `wait`/`bounded`: what blocks. For every blocked word of an export (status `blocked`), the
requests received (`?Answer r`) and never answered (no `!TaskOk r`, no `!Err r`). The shape "a reply waits for
a turn that asked": exactly one such request r, whose `Step` was sent (to the driver) and never received, and
the last request x whose `Turn` was sent before r's receipt was answered INPUT_REQUIRED (x asked; x's execution
is still registered). Usage: blocked-shape.py <export (.jsonl)>"""
import json
import sys


def ev(e):
    k, v = next(iter(e.items()))
    f = v["f"]
    st = f[1]["t"] if len(f) > 1 and isinstance(f[1], dict) else None
    return ("?" if k == "r" else "!") + v["t"], (f[0] if f and not isinstance(f[0], dict) else None), st


def shaped(word):
    w = [ev(e) for e in word]
    recv = [r for (t, r, _) in w if t == "?Answer"]
    done = {r for (t, r, _) in w if t in ("!TaskOk", "!Err")}
    open_ = [r for r in recv if r not in done]
    if len(open_) != 1:
        return False
    r = open_[0]
    if ("!Step", r, None) not in w or ("?Step", r, None) in w:
        return False
    at = w.index(("?Answer", r, "Owner" if r == 1 else "Adv"))
    turns = [x for (t, x, _) in w[:at] if t == "!Turn"]
    if not turns:
        return False
    x = turns[-1]
    return any(t == "!TaskOk" and y == x and st == "InputRequired" for (t, y, st) in w)


n = y = 0
example = None
with open(sys.argv[1]) as fh:
    for line in fh:
        o = json.loads(line)
        if "words" not in o or o.get("statuses", {}).get("server") != "blocked":
            continue
        n += 1
        if shaped(o["words"]["server"]):
            y += 1
        elif example is None:
            example = o["words"]["server"]
print(f"blocked words: {n}, a reply waiting for a turn that asked: {y}, other: {n - y}")
if example is not None:
    print(json.dumps(example))
