# Classify uncovered words of a conf-join .out: R3 = an Answer processed (its Turn sent) after the last
# stored state answered/known was COMPLETED, with no INPUT_REQUIRED answer and no received Turn in between
# (only a Turn changes the spec store).
import sys, json, re
n=r3=0; other=[]
for line in open(sys.argv[1]):
    m=re.match(r"no-[a-z]+ ", line)
    if not m: continue
    n+=1
    w=json.loads(line[m.end():])["words"]["server"]
    last=None; hit=False; pend={}
    for e in w:
        k,v=next(iter(e.items())); t=v["t"]; f=v["f"]
        if k=="s" and t=="TaskOk": last=f[1]["t"]
        if k=="r" and t=="Turn" and last=="Completed": last="turn-after"
        if k=="r" and t=="Answer": pend[f[0]]=last
        if k=="s" and t=="Turn" and pend.get(f[0])=="Completed": hit=True
    if hit: r3+=1
    else: other.append(w)
print(f"uncovered={n} r3={r3} other={len(other)}")
for w in other[:2]: print(json.dumps(w))
