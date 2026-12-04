#!/usr/bin/env bash
# P3 AT-09 Rust joins and twins (conf-join of TraceForge 9296694, --decide).
# usage: join-rust.sh <rust export dir> <java export dir> <conf-join>
set -uo pipefail
R=${1:?rust}; JV=${2:?java}; J=${3:?conf-join}; C="$(cd "$(dirname "$0")" && pwd)/classify.py"
mkdir -p "$R/joins"
one() {  # <name> <spec file> <impl file>
  "$J" --decide --residual-out "$R/joins/$1.res" "$2" "$3" > "$R/joins/$1.out" 2>&1
  python3 -I "$C" "$R/joins/$1.res" > "$R/joins/$1.cls" 2>&1
  printf '%s\t%s\t%s\t%s\n' "$1" "$(grep -m1 '^verdict:' "$R/joins/$1.out")" "$(grep -m1 '^decide:' "$R/joins/$1.out" | cut -d' ' -f2-5)" "$(grep '^total' "$R/joins/$1.cls" | cut -d' ' -f2- | tr '\n' ';')"
}
for cell in 1_open_2 1_final_2 2_open_2 2_final_2 3_open_2 2_open_3; do
  for mode in plain verdict; do
    for impl in port portswap; do
      one "rs-spec-$impl-$mode-$cell" "$R/spec_port_${mode}_$cell.jsonl" "$R/impl_${impl}_${mode}_$cell.jsonl"
    done
  done
  # twins: the two spec programs (both directions); cross: Rust spec vs the Java port and Java spec vs the Rust port
  one "twin-jspec-rspec-$cell" "$JV/spec_plain_$cell.jsonl" "$R/spec_port_plain_$cell.jsonl"
  one "twin-rspec-jspec-$cell" "$R/spec_port_plain_$cell.jsonl" "$JV/spec_plain_$cell.jsonl"
  one "cross-jspec-rport-$cell" "$JV/spec_plain_$cell.jsonl" "$R/impl_port_plain_$cell.jsonl"
  one "cross-rspec-jport-$cell" "$R/spec_port_plain_$cell.jsonl" "$JV/port_plain_$cell.jsonl"
  # Java scale-up cells (plain only in the Java campaign)
  case $cell in 3_open_2|2_open_3)
    one "j-spec-port-plain-$cell" "$JV/spec_plain_$cell.jsonl" "$JV/port_plain_$cell.jsonl"
    one "j-spec-portfix-plain-$cell" "$JV/spec_plain_$cell.jsonl" "$JV/portfix_plain_$cell.jsonl" ;;
  esac
done
