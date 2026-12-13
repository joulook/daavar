#!/usr/bin/env bash
# P3 AB-05 joins (conf-join of TraceForge 9296694, --decide), Java and Rust exports and the twin specs.
# usage: joins.sh <java export dir> <rust export dir> <conf-join> <out dir>
# Shape of P3 AT-09's join-all.sh / join-rust.sh. Writes <out>/<name>.{out,res,cls}; one summary line per join.
set -uo pipefail
JV=${1:?java}; R=${2:?rust}; J=${3:?conf-join}; O=${4:?out}; C="$(cd "$(dirname "$0")" && pwd)/classify.py"
mkdir -p "$O"
one() {  # <name> <spec file> <impl file> <chunks> <client>
  "$J" --decide --residual-out "$O/$1.res" "$2" "$3" > "$O/$1.out" 2>&1
  python3 -I "$C" "$O/$1.res" "$4" "$5" > "$O/$1.cls" 2>&1
  printf '%s\t%s\t%s\t%s\n' "$1" "$(grep -m1 '^verdict:' "$O/$1.out")" "$(grep -m1 '^decide:' "$O/$1.out" | cut -d' ' -f2-5)" "$(grep '^total' "$O/$1.cls" | cut -d' ' -f2- | tr '\n' ';')"
}
for cell in 1_2_live 2_2_live 3_2_live 2_2_discsnap 3_2_discsnap 2_2_disckeep 3_2_disckeep; do
  n=${cell%%_*}; cl=${cell##*_}
  for mode in plain verdict; do
    [ -f "$JV/spec_${mode}_$cell.jsonl" ] || continue
    for impl in port portfix; do one "j-$impl-$mode-$cell" "$JV/spec_${mode}_$cell.jsonl" "$JV/${impl}_${mode}_$cell.jsonl" "$n" "$cl"; done
    for impl in port portswap; do one "r-$impl-$mode-$cell" "$R/spec_port_${mode}_$cell.jsonl" "$R/impl_${impl}_${mode}_$cell.jsonl" "$n" "$cl"; done
  done
  one "twin-jspec-rspec-$cell" "$JV/spec_plain_$cell.jsonl" "$R/spec_port_plain_$cell.jsonl" "$n" "$cl"
  one "twin-rspec-jspec-$cell" "$R/spec_port_plain_$cell.jsonl" "$JV/spec_plain_$cell.jsonl" "$n" "$cl"
  one "nonvac-j-portfix-port-$cell" "$JV/portfix_plain_$cell.jsonl" "$JV/port_plain_$cell.jsonl" "$n" "$cl"
done
