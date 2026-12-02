#!/usr/bin/env python3
"""The coverage slices of the token-reuse cell (`spec,<c?>,<reading>,ru`, handler1 in (c)).

Request 1 is cancelled while its handler keeps running; request 2 names request 1's progress token. A spec word is
in the slice when its server receives `Prog{2,..}` (request 2's handler reported progress). The slice splits into
  W: the server writes a `Progress` after that receive (request 2's progress reaches the client; request 1's queue
     was emptied at its cancel, which the client sends before `Call{2}`),
  D: it does not.
Writes OUT-W.jsonl and OUT-D.jsonl (each with the input's header line) and prints the counts. The coverage check is
the reverse join of each part against an implementation's export: `conf-join IMPL OUT-W.jsonl` reports the slice
words the implementation does not produce.

usage: reuse_slice.py SPEC.jsonl OUT
"""
import json
import sys


def main(src, out):
    with open(src) as f:
        lines = f.read().split("\n")
    head, body = lines[0], [line for line in lines[1:] if line]
    w_part, d_part = [], []
    for line in body:
        word = json.loads(line)["words"]["server"]
        k = next((i for i, e in enumerate(word) if e.get("r", {}).get("t") == "Prog" and e["r"]["f"][0] == 2), None)
        if k is None:
            continue
        c1 = next(i for i, e in enumerate(word) if e.get("r", {}).get("t") == "Cancelled")
        c2 = next(i for i, e in enumerate(word) if e.get("r", {}).get("t") == "Call" and e["r"]["f"][0] == 2)
        assert c1 < c2 < k, "the cancel of request 1 precedes Call{2}, which precedes Prog{2}"
        (w_part if any(e.get("s", {}).get("t") == "Progress" for e in word[k:]) else d_part).append(line)
    for name, part in (("W", w_part), ("D", d_part)):
        with open(f"{out}-{name}.jsonl", "w") as f:
            f.write("\n".join([head] + part) + "\n")
    print(f"{src}: words {len(body)} slice {len(w_part) + len(d_part)} W {len(w_part)} D {len(d_part)}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
