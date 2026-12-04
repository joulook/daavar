#!/usr/bin/env bash
# AB-06, TraceForge side: spec + a2a-rs port exports (assertions off), joins against the spec, and the
# monitor runs (assertions on, --assertions-as-err; flag mon = P4, term = the strengthening) of the spec and
# every port form. Adapted from pilot row 3's run-tf.sh (Daavar main 9af88e0): forms, sizes and names.
# Usage: run-tf.sh <outdir>; run from benchmarks/security-pilot/p3/AB-06/rust after
# `cargo build --release --offline -j 2`; conf-join from ../../../../../traceforge/target/release/conf-join.
set -uo pipefail
out=${1:?outdir}
mkdir -p "$out"
B=$(pwd)/target/release/tf_secp3_ab06
J=$(cd ../../../../../traceforge && pwd)/target/release/conf-join
tsv=$out/tf.tsv
[ -f "$tsv" ] || printf 'kind\targs\texecs\tblocked\tassert_fail\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
join1() { # kind spec impl tag
  local t=$(ms); nice "$J" --decide "$2" "$3" > "$out/$4.out" 2>&1; local rc=$?
  local unc=$(grep -m1 -E '^uncovered: ' "$out/$4.out" | awk '{print $2}')
  local ver=$(grep -m1 -E '^verdict: ' "$out/$4.out" | cut -d' ' -f2-)
  printf '%s\t%s\t\t\t\t%s\t%s\t%s\t%s\n' "$1" "$4" "$unc" "$ver" $(( $(ms) - t )) $rc >> "$tsv"
}
for sched in seq conc; do
  t=$(ms); nice "$B" export spec --out "$out/spec-$sched.jsonl" --program secp3-ab06 --size "$sched" -- "spec,$sched" \
    > "$out/spec-$sched.export.log" 2>&1; rc=$?
  printf 'export-spec\tspec,%s\t\t\t\t\t\t%s\t%s\n' "$sched" $(( $(ms) - t )) $rc >> "$tsv"
  for form in sdk fixed nocheck; do
    a=$form,$sched
    t=$(ms); nice "$B" export impl --out "$out/rs-$form-$sched.jsonl" --program secp3-ab06 --size "$sched" -- "$a" \
      > "$out/rs-$form-$sched.export.log" 2>&1; rc=$?
    printf 'export-rs\t%s\t\t\t\t\t\t%s\t%s\n' "$a" $(( $(ms) - t )) $rc >> "$tsv"
    join1 join-rs "$out/spec-$sched.jsonl" "$out/rs-$form-$sched.jsonl" "join-rs-$form-$sched"
  done
  # non-vacuity of the join: the spec against the fixed port, and the sdk form against the fixed one
  join1 probe-rev "$out/rs-fixed-$sched.jsonl" "$out/spec-$sched.jsonl" "probe-spec-vs-fixed-$sched"
  join1 probe-forms "$out/rs-fixed-$sched.jsonl" "$out/rs-sdk-$sched.jsonl" "probe-sdk-vs-fixed-$sched"
  for prog in spec sdk fixed nocheck; do
    for flag in mon term; do
      a=$prog,$sched,$flag
      t=$(ms); nice "$B" count impl --assertions-as-err -- "$a" > "$out/mon-rs-$prog-$sched-$flag.log" 2>&1; rc=$?
      ex=$(grep -m1 -o 'execs=[0-9]*' "$out/mon-rs-$prog-$sched-$flag.log" | cut -d= -f2)
      bl=$(grep -m1 -o 'blocked=[0-9]*' "$out/mon-rs-$prog-$sched-$flag.log" | cut -d= -f2)
      af=$(grep -m1 -o 'assertions: [0-9]*' "$out/mon-rs-$prog-$sched-$flag.log" | awk '{print $2}')
      printf 'monitor-rs\t%s\t%s\t%s\t%s\t\t\t%s\t%s\n' "$a" "$ex" "$bl" "${af:-0}" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
