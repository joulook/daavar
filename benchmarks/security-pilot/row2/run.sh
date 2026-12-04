#!/usr/bin/env bash
# Row 2 runs (security pilot), from benchmarks/security-pilot/row2, after
#   (cd port-rust && cargo build --release --offline -j 2)
#   (cd ../../../traceforge && cargo build --release --offline -j 2 -p traceforge --bin conf-join)
# Usage: ./run.sh [OPTS]   OPTS = the program options after the selector, e.g. k2 or k2,c1,p2
# Writes out/<OPTS>/: the exports, the joins and the monitor counts; prints a summary.
set -u
OPTS=${1:-k2}
B=port-rust/target/release/security_pilot_row2
J=../../../traceforge/target/release/conf-join
O=out/$OPTS; mkdir -p "$O"
t() { /usr/bin/time -f "%e s %M KB" "$@"; }
echo "== exports (fifo, no notes), $OPTS"
t nice $B export spec --out "$O/spec.jsonl" --program security-pilot-row2 --size "$OPTS" --model fifo -- "spec,$OPTS" > "$O/spec.export.log" 2>&1
echo "spec: $(grep -E '^graphs_complete|^graphs_blocked' "$O/spec.export.log" | tr '\n' ' ') $(tail -1 "$O/spec.export.log")"
for p in port portfix; do
  t nice $B export impl --out "$O/$p.jsonl" --program security-pilot-row2 --size "$OPTS" --model fifo -- "$p,$OPTS" > "$O/$p.export.log" 2>&1
  echo "$p: $(grep -E '^graphs_complete|^graphs_blocked' "$O/$p.export.log" | tr '\n' ' ') $(tail -1 "$O/$p.export.log")"
done
echo "== joins (--decide spec ⊇ impl)"
for p in port portfix; do
  t nice $J --decide "$O/spec.jsonl" "$O/$p.jsonl" > "$O/join-$p.out" 2>&1; echo "join $p: exit $? $(grep -E '^(verdict|decide):' "$O/join-$p.out" | tr '\n' ' ') $(grep -E '^(spec|impl)_summaries' "$O/join-$p.out" | tr '\n' ' ')"
done
echo "== monitor runs (causal, assertions on)"
for p in spec port portfix; do
  t nice $B count impl --model causal --assertions-as-err -- "$p,mon,$OPTS" > "$O/mon-$p.out" 2>&1
  echo "mon $p: exit $? $(grep -E '^execs=' "$O/mon-$p.out") $(grep -E '^assertions:' "$O/mon-$p.out") $(tail -1 "$O/mon-$p.out")"
done
md5sum "$O"/*.jsonl
