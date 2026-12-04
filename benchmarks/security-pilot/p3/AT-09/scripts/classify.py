#!/usr/bin/env python3
"""Classify the uncovered lines of a conf-join residual (--residual-out) of AT-09 by the observer's word.

usage: python3 -I classify.py <residual.jsonl> [<events>]
A line is `loss` when some opened stream (a TaskItem{req,..} received) misses an event: an event in 1..events that is
neither in the TaskItem's mask nor received as Item{req,ev,..}; otherwise `dup` when some event is both in the snapshot
and received on that stream; otherwise `other` (in a2a-rs: only the order of the End items of different streams differs). With a Verdict in the word (verdict exports), the verdict is printed too.
`events` defaults to the `evN` field of the residual header's impl size. Prints one line per uncovered line, then totals.
"""
import json
import sys


def classify(word, events):
    snap, items, opened, verdict = {}, {}, [], None
    for ev in word:
        if "r" in ev:
            m = ev["r"]
            if m["t"] == "TaskItem":
                req = m["f"][0]
                snap[req] = m["f"][2]
                opened.append(req)
            elif m["t"] == "Item":
                req, e = m["f"][0], m["f"][1]
                items[req] = items.get(req, 0) | (1 << (e - 1))
        if "s" in ev and ev["s"]["t"] == "Verdict":
            verdict = ev["s"]["f"][0]
    full = (1 << events) - 1
    loss = any((snap[r] | items.get(r, 0)) & full != full for r in opened)
    dup = any(snap[r] & items.get(r, 0) for r in opened)
    return ("loss" if loss else "dup" if dup else "other"), verdict


def main():
    path = sys.argv[1]
    with open(path) as f:
        header = json.loads(f.readline())
        if len(sys.argv) > 2:
            events = int(sys.argv[2])
        else:
            fs = header["impl"]["size"].split(",")
            ev = [x for x in fs if x.startswith("ev")]
            events = int(ev[0][2:]) if ev else int(fs[1])   # JMC size "mode,evN,..."; TraceForge "mode,N,..."

        totals = {}
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            if "line" not in rec:
                continue                      # a trailer record
            words = rec["line"]["words"]
            cls, verdict = classify(words.get("observer", []) + words.get("monitor", []), events)
            key = (cls, verdict, rec.get("decide"))
            totals[key] = totals.get(key, 0) + 1
            print(cls, "verdict=%s" % verdict, "decide=%s" % rec.get("decide"))
    for (cls, verdict, dec), n in sorted(totals.items(), key=str):
        print("total", cls, "verdict=%s" % verdict, "decide=%s" % dec, n)


if __name__ == "__main__":
    main()
