#!/usr/bin/env bash
# P3 AT-09 joins (conf-join of TraceForge 9296694, --decide). usage: join-all.sh <dir with the exports> <conf-join>
# Writes <dir>/joins/<name>.out and .res, and <name>.cls (scripts/classify.py). Pairs: spec vs port / portfix (plain and
# verdict); non-vacuity: portfix (as spec) vs port, plain.
set -uo pipefail
D=${1:?dir}; J=${2:?conf-join}; C="$(cd "$(dirname "$0")" && pwd)/classify.py"
mkdir -p "$D/joins"
for ev in 1 2; do for end in open final; do
  for mode in plain verdict; do for impl in port portfix; do
    n="spec-$impl-$mode-$ev-$end"; s="$D/spec_${mode}_${ev}_${end}_2.jsonl"; i="$D/${impl}_${mode}_${ev}_${end}_2.jsonl"
    "$J" --decide --residual-out "$D/joins/$n.res" "$s" "$i" > "$D/joins/$n.out" 2>&1
    python3 -I "$C" "$D/joins/$n.res" > "$D/joins/$n.cls"
    printf '%s\t%s\t%s\t%s\n' "$n" "$(grep -m1 '^verdict:' "$D/joins/$n.out")" "$(grep -m1 '^decide:' "$D/joins/$n.out" | cut -d' ' -f2-5)" "$(grep '^total' "$D/joins/$n.cls" | cut -d' ' -f2- | tr '\n' ';')"
  done; done
  n="nonvac-portfix-port-$ev-$end"
  "$J" --decide --residual-out "$D/joins/$n.res" "$D/portfix_plain_${ev}_${end}_2.jsonl" "$D/port_plain_${ev}_${end}_2.jsonl" > "$D/joins/$n.out" 2>&1
  python3 -I "$C" "$D/joins/$n.res" > "$D/joins/$n.cls"
  printf '%s\t%s\t%s\t%s\n' "$n" "$(grep -m1 '^verdict:' "$D/joins/$n.out")" "$(grep -m1 '^decide:' "$D/joins/$n.out" | cut -d' ' -f2-5)" "$(grep '^total' "$D/joins/$n.cls" | cut -d' ' -f2- | tr '\n' ';')"
done; done
