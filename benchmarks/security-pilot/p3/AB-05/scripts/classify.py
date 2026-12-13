#!/usr/bin/env python3
"""Classify the uncovered lines of a conf-join residual (--residual-out) of AB-05 by the observer's word.

usage: python3 -I classify.py <residual.jsonl> <chunks> <live|discsnap|disckeep>
Adapted from P3 AT-09's scripts/classify.py. The observer's word is replayed with the client rule of the programs
(Msgs.appendArtifact / msgs::client_apply): live = one tracker per stream (TaskItem sets it, Items apply);
discsnap = one client, each TaskItem replaces, Items apply only on the latest stream; disckeep = one client, only the
first TaskItem sets it, Items apply only on the latest stream. Each assembled artifact is compared with 1..n:
`ok`, `loss` (a chunk missing), `dup` (no chunk missing, one twice), `order` (neither, but not 1..n). A line's class
is the worst of its artifacts (loss > dup > order > ok). With a Verdict in the word (verdict exports), it is printed.
Prints one line per uncovered line, then totals.
"""
import json
import sys


def apply(code, ev, append):
    if not append:
        return [ev]
    return [] if not code else code + [ev]


def kind(code, n):
    if code == list(range(1, n + 1)):
        return "ok"
    if any(code.count(p) == 0 for p in range(1, n + 1)):
        return "loss"
    if any(code.count(p) > 1 for p in range(1, n + 1)):
        return "dup"
    return "order"


def digits(parts):
    return [int(c) for c in str(parts)] if parts else []


def classify(word, n, client):
    arts, mine, current, first, verdict = {}, None, None, True, None
    for ev in word:
        if "r" in ev:
            m = ev["r"]
            if m["t"] == "TaskItem":
                req, parts = m["f"][0], digits(m["f"][2])
                if client == "live":
                    arts[req] = parts
                elif client == "discsnap" or first:
                    mine = parts
                first = False
                current = req
            elif m["t"] == "Item":
                req, e, app = m["f"][0], m["f"][1], m["f"][2]
                if client == "live":
                    arts[req] = apply(arts[req], e, app)
                elif req == current:
                    mine = apply(mine, e, app)
        if "s" in ev and ev["s"]["t"] == "Verdict":
            verdict = ev["s"]["f"][0]
    finals = list(arts.values()) if client == "live" else ([] if mine is None else [mine])
    order = ["ok", "order", "dup", "loss"]
    cls = max((kind(a, n) for a in finals), key=order.index, default="ok")
    return cls, verdict


def main():
    path, n, client = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    totals = {}
    with open(path) as f:
        f.readline()
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            if "line" not in rec:
                continue
            words = rec["line"]["words"]
            cls, verdict = classify(words.get("observer", []) + words.get("monitor", []), n, client)
            key = (cls, verdict, rec.get("decide"))
            totals[key] = totals.get(key, 0) + 1
            print(cls, "verdict=%s" % verdict, "decide=%s" % rec.get("decide"))
    for (cls, verdict, dec), k in sorted(totals.items(), key=str):
        print("total", cls, "verdict=%s" % verdict, "decide=%s" % dec, k)


if __name__ == "__main__":
    main()
