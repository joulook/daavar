#!/usr/bin/env python3
"""Explain the a2a-rs port's `other` uncovered words (no loss, no duplicate) against a spec export.

usage: python3 -I other.py <residual.jsonl> <spec.jsonl>
Normalisations, each tried alone and then together: (E) the End items of different streams in request order, after
every Item (the order in which different streams end); (T) a TaskItem{req,..,fin=true} (a2a-rs: a terminal snapshot
ends the stream at its Task item, h:543-548) read as SubErr{req} (the spec's refusal). Prints per line which
normalisation makes it a spec word, then totals.
"""
import json
import sys


def norm_end(word):
    ends = sorted([e for e in word if "r" in e and e["r"]["t"] == "End"], key=lambda e: e["r"]["f"][0])
    rest = [e for e in word if not ("r" in e and e["r"]["t"] == "End")]
    return rest + ends


def norm_term(word):
    out = []
    for e in word:
        if "r" in e and e["r"]["t"] == "TaskItem" and e["r"]["f"][3]:
            out.append({"r": {"t": "SubErr", "f": [e["r"]["f"][0]]}})
        else:
            out.append(e)
    return out


def key(word):
    return json.dumps(norm_end(word), sort_keys=True)


def main():
    spec_raw, spec_e = set(), set()
    with open(sys.argv[2]) as f:
        f.readline()
        for line in f:
            w = json.loads(line)["words"]["observer"]
            spec_raw.add(json.dumps(w, sort_keys=True))
            spec_e.add(key(w))
    tot = {}
    with open(sys.argv[1]) as f:
        f.readline()
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            if "line" not in rec:
                continue
            w = rec["line"]["words"]["observer"]
            if key(w) in spec_e:
                c = "E"
            elif json.dumps(norm_term(w), sort_keys=True) in spec_raw:
                c = "T"
            elif key(norm_term(w)) in spec_e:
                c = "E+T"
            else:
                c = "unexplained"
            tot[c] = tot.get(c, 0) + 1
            print(c)
    for c, n in sorted(tot.items()):
        print("total", c, n)


if __name__ == "__main__":
    main()
