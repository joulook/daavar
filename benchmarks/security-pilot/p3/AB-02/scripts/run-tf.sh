#!/usr/bin/env bash
# AB-02, TraceForge side (model only): exports of the two spec programs and the four client forms in
# `plain` (visible: user) and `verdict` (visible: user, monitor) mode, assertions off; joins of every
# client form against both spec programs; monitor runs (assertions on, --assertions-as-err; flag anc =
# P-anchor, rev = P-rev) of every program. Adapted from P3 row AB-06's run-tf.sh (Daavar main e1c755e):
# forms, flags, names.
# Usage: run-tf.sh <outdir>; run from benchmarks/security-pilot/p3/AB-02/rust after
# `cargo build --release --offline -j 2`; conf-join from ../../../../../traceforge/target/release/conf-join.
# A fresh outdir is required; a join runs only on exports that exited 0 in this invocation; a count
# field the log does not contain is written NA (never 0). Controls: every program with assertions off
# (`plain`) must show blocked=0, so that blocked = failed assertions in the monitor runs. Every monitor
# run and control is repeated with `,nowait` (the adversary never waits for the client's `Done`).
set -uo pipefail
out=${1:?outdir}
[ -e "$out" ] && { echo "run-tf.sh: $out exists; use a fresh outdir" >&2; exit 2; }
mkdir -p "$out"
declare -A ok
B=$(pwd)/target/release/tf_secp3_ab02
J=$(cd ../../../../../traceforge && pwd)/target/release/conf-join
tsv=$out/tf.tsv
[ -f "$tsv" ] || printf 'kind\targs\texecs\tblocked\tassert_fail\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
join1() { # kind spec impl tag
  if [ "${ok[$2]:-}" != 1 ] || [ "${ok[$3]:-}" != 1 ]; then
    printf '%s\t%s\t\t\t\tNA\tskipped-export-failed\t0\t-1\n' "$1" "$4" >> "$tsv"; return; fi
  local t=$(ms); nice "$J" --decide "$2" "$3" > "$out/$4.out" 2>&1; local rc=$?
  local unc=$(grep -m1 -E '^uncovered: ' "$out/$4.out" | awk '{print $2}')
  local ver=$(grep -m1 -E '^verdict: ' "$out/$4.out" | cut -d' ' -f2-)
  printf '%s\t%s\t\t\t\t%s\t%s\t%s\t%s\n' "$1" "$4" "${unc:-NA}" "${ver:-NA}" $(( $(ms) - t )) $rc >> "$tsv"
}
for sched in seq conc; do
  for mode in plain verdict; do
    for sp in spec spec-anchor; do
      t=$(ms); nice "$B" export spec --out "$out/$sp-$sched-$mode.jsonl" --program secp3-ab02 --size "$sched-$mode" \
        -- "$sp,$sched,$mode" > "$out/$sp-$sched-$mode.export.log" 2>&1; rc=$?
      [ $rc = 0 ] && [ -s "$out/$sp-$sched-$mode.jsonl" ] && ok[$out/$sp-$sched-$mode.jsonl]=1
      printf 'export-spec\t%s,%s,%s\t\t\t\t\t\t%s\t%s\n' "$sp" "$sched" "$mode" $(( $(ms) - t )) $rc >> "$tsv"
    done
    for form in anchor jku cache probe; do
      a=$form,$sched,$mode
      t=$(ms); nice "$B" export impl --out "$out/$form-$sched-$mode.jsonl" --program secp3-ab02 --size "$sched-$mode" \
        -- "$a" > "$out/$form-$sched-$mode.export.log" 2>&1; rc=$?
      [ $rc = 0 ] && [ -s "$out/$form-$sched-$mode.jsonl" ] && ok[$out/$form-$sched-$mode.jsonl]=1
      printf 'export-impl\t%s\t\t\t\t\t\t%s\t%s\n' "$a" $(( $(ms) - t )) $rc >> "$tsv"
      for sp in spec spec-anchor; do
        join1 join "$out/$sp-$sched-$mode.jsonl" "$out/$form-$sched-$mode.jsonl" "join-$sp-$form-$sched-$mode"
      done
    done
    # the strengthening against the text: does `spec` have words `spec-anchor` lacks?
    join1 probe-spec "$out/spec-anchor-$sched-$mode.jsonl" "$out/spec-$sched-$mode.jsonl" "join-spec-anchor-spec-$sched-$mode"
  done
  for prog in spec spec-anchor anchor jku cache probe; do
    for flag in plain anc rev plain,nowait anc,nowait rev,nowait; do
      a=$prog,$sched,$flag
      kind=monitor; [ "${flag%,nowait}" = plain ] && kind=control
      t=$(ms); nice "$B" count impl --assertions-as-err -- "$a" > "$out/mon-$prog-$sched-${flag/,/-}.log" 2>&1; rc=$?
      ex=$(grep -m1 -o 'execs=[0-9]*' "$out/mon-$prog-$sched-${flag/,/-}.log" | cut -d= -f2)
      bl=$(grep -m1 -o 'blocked=[0-9]*' "$out/mon-$prog-$sched-${flag/,/-}.log" | cut -d= -f2)
      af=$(grep -m1 -o 'assertions: [0-9]*' "$out/mon-$prog-$sched-${flag/,/-}.log" | awk '{print $2}')
      printf '%s\t%s\t%s\t%s\t%s\t\t\t%s\t%s\n' $kind "$a" "${ex:-NA}" "${bl:-NA}" "${af:-NA}" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
