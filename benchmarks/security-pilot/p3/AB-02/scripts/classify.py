# Classify the uncovered words of a conf-join .out of row AB-02: per word, the monitor's Verdict
# (anc, rev) when visible, and the accepted cards (kid, jku) from the user's Results.
# Usage: python3 -I classify.py <join .out>
import sys, json, re, collections
cls = collections.Counter()
for line in open(sys.argv[1]):
    m = re.match(r"no-[a-z]+ ", line)
    if not m:
        continue
    w = json.loads(line[m.end():])["words"]
    ver = "-"
    for e in w.get("monitor", []):
        k, v = next(iter(e.items()))
        if k == "s" and v["t"] == "Verdict":
            ver = "anc=%s,rev=%s" % tuple(v["f"])
    acc = []
    for e in w.get("user", []):
        k, v = next(iter(e.items()))
        if k == "r" and v["t"] == "Result" and v["f"][3]:
            acc.append("%s/%s" % (v["f"][1]["t"], v["f"][2]["t"]))
    cls[(ver, " ".join(acc) or "none")] += 1
print("uncovered=%d" % sum(cls.values()))
for (ver, acc), n in sorted(cls.items()):
    print("%5d  verdict %-20s accepted %s" % (n, ver, acc))
