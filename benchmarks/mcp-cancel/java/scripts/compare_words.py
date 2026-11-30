#!/usr/bin/env python3
"""Compare two MCP-cancel exports by their words (statuses and the client and server words; counts ignored).

    compare_words.py A B [--json REPORT] [--witnesses K]

A and B are JMC export files (header line, then one summary per line). A key is (statuses, client word, server
word); the counts and n are ignored. The script reports the keys only in A and only in B, and tags each one with the
predicates below (a key may have several tags, or none: "unexplained"). Per tag set it prints the number of keys and
the K shortest witnesses (by server-word length, then bytes).

Predicates on a server word (an event is "?Tag{fields}" for a receive, "!Tag{fields}" for a send):
  reorder      two signals of different requests are answered in the reverse order of their receives: receives
               ?Prog{r,t,v} -> !Progress{t,v} and ?Done{r} -> !Result{r}; i < j receives of different requests
               whose answers are both sent and in the order answer(j) before answer(i);
  done-reorder the same with both receives ?Done (?Done{a} ... ?Done{b} ... !Result{b} ... !Result{a});
  late-publish an answer of request r is sent for a signal received after ?Cancelled{r};
  no-stop      ?Cancelled{r} is received and no !Stop{r} is sent.
These are the threaded models' predicted differences from the hand rewrites, as patterns; a tag says only that the
pattern occurs, not that it is the cause.

Exit 0 when both files were read (whatever the difference), 2 on a malformed file.
"""
import json
import sys


def ev(e):
    d, x = ("?", e["r"]) if "r" in e else ("!", e["s"])
    return d + x["t"] + "{" + ",".join(str(f) for f in x["f"]) + "}"


def load(path):
    keys = {}
    with open(path, encoding="utf-8") as fh:
        head = fh.readline()
        if not head.strip():
            raise ValueError(f"{path}: empty")
        for ln, line in enumerate(fh, 2):
            line = line.rstrip("\r\n")
            if not line:
                continue
            o = json.loads(line)
            st = o["statuses"]
            w = o["words"]
            key = (st["client"], st["server"], tuple(ev(e) for e in w["client"]), tuple(ev(e) for e in w["server"]))
            keys.setdefault(key, w)
    return keys


def answers(sw):
    """For each signal receive index, the index of its answer send (or None); and the request of each."""
    out = []
    for i, e in enumerate(sw):
        if "r" in e and e["r"]["t"] in ("Prog", "Done"):
            f = e["r"]["f"]
            if e["r"]["t"] == "Prog":
                want = ("Progress", [f[1], f[2]])
            else:
                want = ("Result", [f[0]])
            j = None
            for k in range(i + 1, len(sw)):
                s = sw[k].get("s")
                if s and s["t"] == want[0] and s["f"] == want[1] and k not in [a for (_, a, _, _) in out]:
                    j = k
                    break
            out.append((i, j, f[0], e["r"]["t"]))
    return out


def tags(w):
    sw = w["server"]
    t = set()
    a = answers(sw)
    for x in range(len(a)):
        for y in range(x + 1, len(a)):
            i1, j1, r1, k1 = a[x]
            i2, j2, r2, k2 = a[y]
            if r1 != r2 and j1 is not None and j2 is not None and j2 < j1:
                t.add("reorder")
                if k1 == "Done" and k2 == "Done":
                    t.add("done-reorder")
    cancelled = {}
    for i, e in enumerate(sw):
        if "r" in e and e["r"]["t"] == "Cancelled":
            cancelled.setdefault(e["r"]["f"][0], i)
    for (i, j, r, _) in a:
        if j is not None and r in cancelled and i > cancelled[r]:
            t.add("late-publish")
    for r in cancelled:
        if not any("s" in e and e["s"]["t"] == "Stop" and e["s"]["f"] == [r] for e in sw):
            t.add("no-stop")
    return tuple(sorted(t)) or ("unexplained",)


def side(keys, k):
    groups = {}
    for key, w in keys.items():
        groups.setdefault(tags(w), []).append(key)
    rep = {}
    for tg, ks in sorted(groups.items()):
        ks.sort(key=lambda q: (len(q[3]), " ".join(q[3])))
        rep["+".join(tg)] = {
            "keys": len(ks),
            "witnesses": [{"statuses": [q[0], q[1]], "client": " ".join(q[2]), "server": " ".join(q[3])} for q in ks[:k]],
        }
    return rep


def main(argv):
    args = list(argv)
    rpt, k = None, 3
    if "--json" in args:
        i = args.index("--json"); rpt = args[i + 1]; del args[i:i + 2]
    if "--witnesses" in args:
        i = args.index("--witnesses"); k = int(args[i + 1]); del args[i:i + 2]
    if len(args) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        A, B = load(args[0]), load(args[1])
    except (ValueError, KeyError, json.JSONDecodeError) as e:
        print(f"malformed: {e}", file=sys.stderr)
        return 2
    onlyA = {q: A[q] for q in A.keys() - B.keys()}
    onlyB = {q: B[q] for q in B.keys() - A.keys()}
    rep = {"a": args[0], "b": args[1], "a_keys": len(A), "b_keys": len(B), "common": len(A.keys() & B.keys()),
           "only_a": len(onlyA), "only_b": len(onlyB), "only_a_tags": side(onlyA, k), "only_b_tags": side(onlyB, k)}
    print(f"a={rep['a_keys']} b={rep['b_keys']} common={rep['common']} only_a={rep['only_a']} only_b={rep['only_b']}")
    for s in ("only_a", "only_b"):
        for tg, g in rep[s + "_tags"].items():
            print(f"  {s} {tg}: {g['keys']}")
            for wt in g["witnesses"]:
                print(f"    [{','.join(wt['statuses'])}] server: {wt['server']}")
                print(f"        client: {wt['client']}")
    if rpt:
        with open(rpt, "w", encoding="utf-8") as fh:
            json.dump(rep, fh, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
