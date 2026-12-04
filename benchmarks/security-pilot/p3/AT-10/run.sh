#!/usr/bin/env bash
# P3 row AT-10 (A2A cancel form) runs, from benchmarks/security-pilot/p3/AT-10, after
#   (cd port-rust && cargo build --release --offline -j 2)
#   conf-join of TraceForge 9296694 at $J (default ../../../../traceforge/target/release/conf-join)
# Usage: ./run.sh [OPTS]   OPTS = options after the program selector, e.g. k2 (default) or k1.
# Writes out/<OPTS>/: exports (fifo, no notes), joins (--decide spec ⊇ impl), monitor runs (causal, assertions on).
# Shape copied from pilot row 2 run.sh.
set -u
OPTS=${1:-k2}
B=port-rust/target/release/tf_p3_at10
J=${J:-../../../../traceforge/target/release/conf-join}
CORES=${CORES:-}   # taskset CPU list; empty = no pinning
PIN=(); [ -n "$CORES" ] && PIN=(taskset -c "$CORES")
O=out/$OPTS; mkdir -p "$O"
t() { /usr/bin/time -f "%e s %M KB" nice "${PIN[@]}" "$@"; }
echo "== exports (fifo, no notes), $OPTS"
t $B export spec --out "$O/spec.jsonl" --program p3-at10 --size "$OPTS" --model fifo -- "spec,$OPTS" > "$O/spec.export.log" 2>&1
echo "spec: $(grep -E '^(execs|graphs)' "$O/spec.export.log" | tr '\n' ' ') $(tail -1 "$O/spec.export.log")"
for p in rs rsfix rsprobe java javafix javafixa; do
  t $B export impl --out "$O/$p.jsonl" --program p3-at10 --size "$OPTS" --model fifo -- "$p,$OPTS" > "$O/$p.export.log" 2>&1
  echo "$p: $(grep -E '^(execs|graphs)' "$O/$p.export.log" | tr '\n' ' ') $(tail -1 "$O/$p.export.log")"
done
echo "== joins (--decide spec ⊇ impl)"
for p in rs rsfix rsprobe java javafix javafixa; do
  t $J --decide "$O/spec.jsonl" "$O/$p.jsonl" > "$O/join-$p.out" 2>&1
  echo "join $p: exit $? $(grep -E '^(verdict|decide|uncovered)' "$O/join-$p.out" | tr '\n' ' ')"
done
echo "== monitor runs (causal, assertions on): P (strict) and P' (excan: CANCELED exempt); java also with handoff"
for p in spec rs rsfix rsprobe java javafix javafixa java,handoff javafix,handoff; do
  for v in "" ",excan"; do
    f="$O/mon-${p/,/-}${v/,/-}.out"
    t $B count impl --model causal --assertions-as-err -- "$p,mon$v,$OPTS" > "$f" 2>&1
    echo "mon $p$v: exit $? $(grep -E '^(execs|assertions)' "$f" | tr '\n' ' ') $(tail -1 "$f")"
  done
done
echo "== rsfix with the write point at the admission (admit), P and P'"
for v in "" ",excan"; do
  f="$O/mon-rsfix-admit${v/,/-}.out"
  t $B count impl --model causal --assertions-as-err -- "rsfix,mon,admit$v,$OPTS" > "$f" 2>&1
  echo "mon rsfix,admit$v: exit $? $(grep -E '^(execs|assertions)' "$f" | tr '\n' ' ') $(tail -1 "$f")"
done
echo "== stream-only monitor runs (mons), P and P'"
for p in rs rsfix java javafix javafixa; do
  for v in "" ",excan"; do
    f="$O/mons-$p${v/,/-}.out"
    t $B count impl --model causal --assertions-as-err -- "$p,mons$v,$OPTS" > "$f" 2>&1
    echo "mons $p$v: exit $? $(grep -E '^(execs|assertions)' "$f" | tr '\n' ' ') $(tail -1 "$f")"
  done
done
md5sum "$O"/*.jsonl
