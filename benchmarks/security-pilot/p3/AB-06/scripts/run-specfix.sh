#!/usr/bin/env bash
# AB-06, the amended specification programs (`specfix`: the single-answer rule; `specfix-rcv`: the same
# with the read of the task at the receipt of each message): monitor runs (P4 with `mon`, the strengthening
# with `term`), exports, and the joins of the current specification program and of every port form
# against each amended program, and the shape of the words of the patched a2a-rs port that `specfix-rcv`
# lacks (waiting-answer.py). Same shape as run-tf.sh and join-jmc.sh.
# Usage: run-specfix.sh <outdir> <dir with java-*.jsonl>   (from benchmarks/security-pilot/p3/AB-06/rust,
# after `cargo build --release --offline -j 2`; the java-*.jsonl are the exports of run-jmc.sh)
set -uo pipefail
out=${1:?outdir}; jd=${2:?java dir}
mkdir -p "$out"
B=$(pwd)/target/release/tf_secp3_ab06
J=$(cd ../../../../../traceforge && pwd)/target/release/conf-join
tsv=$out/specfix.tsv
printf 'kind\targs\texecs\tblocked\tassert_fail\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
mon() { # args
  local t=$(ms); nice "$B" count impl --assertions-as-err -- "$1" > "$out/mon-$1.log" 2>&1; local rc=$?
  local ex=$(grep -m1 -o 'execs=[0-9]*' "$out/mon-$1.log" | cut -d= -f2)
  local bl=$(grep -m1 -o 'blocked=[0-9]*' "$out/mon-$1.log" | cut -d= -f2)
  local af=$(grep -m1 -o 'assertions: [0-9]*' "$out/mon-$1.log" | awk '{print $2}')
  printf 'monitor\t%s\t%s\t%s\t%s\t\t\t%s\t%s\n' "$1" "$ex" "$bl" "${af:-0}" $(( $(ms) - t )) $rc >> "$tsv"
}
exp() { # side args file
  local t=$(ms); nice "$B" export "$1" --out "$out/$3" --program secp3-ab06 --size "${2#*,}" -- "$2" \
    > "$out/$3.export.log" 2>&1; local rc=$?
  printf 'export-%s\t%s\t\t\t\t\t\t%s\t%s\n' "$1" "$2" $(( $(ms) - t )) $rc >> "$tsv"
}
join1() { # reference impl tag
  local t=$(ms); nice "$J" --decide "$1" "$2" > "$out/$3.out" 2>&1; local rc=$?
  local unc=$(grep -m1 -E '^uncovered: ' "$out/$3.out" | awk '{print $2}')
  local ver=$(grep -m1 -E '^verdict: ' "$out/$3.out" | cut -d' ' -f2-)
  printf 'join\t%s\t\t\t\t%s\t%s\t%s\t%s\n' "$3" "$unc" "$ver" $(( $(ms) - t )) $rc >> "$tsv"
}
for sched in seq conc; do
  for prog in spec specfix specfix-rcv; do
    for flag in mon term; do mon "$prog,$sched,$flag"; done
    exp spec "$prog,$sched" "$prog-$sched.jsonl"
    exp impl "$prog,$sched" "$prog-as-impl-$sched.jsonl"
  done
  for form in sdk fixed nocheck; do exp impl "$form,$sched" "rs-$form-$sched.jsonl"; done
  # the three specification programs against each other (every word of the left one in the right one?)
  join1 "$out/spec-$sched.jsonl" "$out/specfix-as-impl-$sched.jsonl" "specfix-vs-spec-$sched"
  join1 "$out/specfix-$sched.jsonl" "$out/spec-as-impl-$sched.jsonl" "spec-vs-specfix-$sched"
  join1 "$out/specfix-$sched.jsonl" "$out/specfix-rcv-as-impl-$sched.jsonl" "specfix-rcv-vs-specfix-$sched"
  join1 "$out/specfix-rcv-$sched.jsonl" "$out/specfix-as-impl-$sched.jsonl" "specfix-vs-specfix-rcv-$sched"
  # every port form against each amended program
  for ref in specfix specfix-rcv; do
    for form in sdk fixed nocheck; do
      join1 "$out/$ref-$sched.jsonl" "$out/rs-$form-$sched.jsonl" "rs-$form-vs-$ref-$sched"
    done
    for form in sdk fixed; do
      join1 "$out/$ref-$sched.jsonl" "$jd/java-$form-$sched.jsonl" "java-$form-vs-$ref-$sched"
    done
  done
done
python3 ../scripts/waiting-answer.py "$out/rs-fixed-vs-specfix-rcv-conc.out" "$out/rs-fixed-conc.jsonl" \
  > "$out/waiting-answer.txt" 2>&1
