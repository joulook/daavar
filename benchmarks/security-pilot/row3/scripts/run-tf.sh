#!/usr/bin/env bash
# Row 3, TraceForge side: spec + a2a-rs port exports (assertions off), joins against the spec, and the
# monitor runs (assertions on, --assertions-as-err) of the spec and every port form. Usage: run-tf.sh <outdir>
# Run from benchmarks/security-pilot/row3/rust after `cargo build --release --offline -j 2`; conf-join from
# ../../../../traceforge/target/release/conf-join. Writes <outdir>/tf.tsv (one line per run) and the files.
set -uo pipefail
out=${1:?outdir}
mkdir -p "$out"
B=$(pwd)/target/release/tf_sec_row3
J=$(cd ../../../../traceforge && pwd)/target/release/conf-join
tsv=$out/tf.tsv
[ -f "$tsv" ] || printf 'kind\targs\texecs\tblocked\tassert_fail\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
for cfg in obs rev; do
  for sched in seq conc; do
    size=$cfg,$sched
    t=$(ms); nice "$B" export spec --out "$out/spec-$cfg-$sched.jsonl" --program sec-row3 --size "$size" -- "spec,$size" \
      > "$out/spec-$cfg-$sched.export.log" 2>&1; rc=$?
    printf 'export-spec\tspec,%s\t\t\t\t\t\t%s\t%s\n' "$size" $(( $(ms) - t )) $rc >> "$tsv"
    for form in fixed toctou race nocheck; do
      a=$form,$size
      t=$(ms); nice "$B" export impl --out "$out/rs-$form-$cfg-$sched.jsonl" --program sec-row3 --size "$size" -- "$a" \
        > "$out/rs-$form-$cfg-$sched.export.log" 2>&1; rc=$?
      printf 'export-rs\t%s\t\t\t\t\t\t%s\t%s\n' "$a" $(( $(ms) - t )) $rc >> "$tsv"
      t=$(ms); nice "$J" --decide "$out/spec-$cfg-$sched.jsonl" "$out/rs-$form-$cfg-$sched.jsonl" \
        > "$out/join-rs-$form-$cfg-$sched.out" 2>&1; rc=$?
      unc=$(grep -m1 -E '^uncovered: ' "$out/join-rs-$form-$cfg-$sched.out" | awk '{print $2}')
      ver=$(grep -m1 -E '^verdict: ' "$out/join-rs-$form-$cfg-$sched.out" | cut -d' ' -f2-)
      printf 'join-rs\t%s\t\t\t\t%s\t%s\t%s\t%s\n' "$a" "$unc" "$ver" $(( $(ms) - t )) $rc >> "$tsv"
    done
    for prog in spec fixed toctou race nocheck; do
      a=$prog,$size,mon
      t=$(ms); nice "$B" count impl --assertions-as-err -- "$a" > "$out/mon-rs-$prog-$cfg-$sched.log" 2>&1; rc=$?
      ex=$(grep -m1 -o 'execs=[0-9]*' "$out/mon-rs-$prog-$cfg-$sched.log" | cut -d= -f2)
      bl=$(grep -m1 -o 'blocked=[0-9]*' "$out/mon-rs-$prog-$cfg-$sched.log" | cut -d= -f2)
      af=$(grep -m1 -o 'assertions: [0-9]*' "$out/mon-rs-$prog-$cfg-$sched.log" | awk '{print $2}')
      printf 'monitor-rs\t%s\t%s\t%s\t%s\t\t\t%s\t%s\n' "$a" "$ex" "$bl" "${af:-0}" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
