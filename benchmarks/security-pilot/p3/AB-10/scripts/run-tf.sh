#!/usr/bin/env bash
# AB-10, TraceForge side: per cell, the exports of the spec and of every Rust form (no assertions in this row:
# the property is "no blocked execution"), the joins of each form against the spec, and the counts.
# Adapted from benchmarks/security-pilot/p3/AB-06/scripts/run-tf.sh (Daavar main e1c755e): forms, cells and names.
# Usage: run-tf.sh <outdir> [cells...]; run from benchmarks/security-pilot/p3/AB-10/rust after
# `cargo build --release --offline -j 16`; conf-join from ../../../../../traceforge/target/release/conf-join.
set -uo pipefail
out=${1:?outdir}; shift
mkdir -p "$out"
B=$(pwd)/target/release/tf_secp3_ab10
J=$(cd ../../../../../traceforge && pwd)/target/release/conf-join
CELLS=${*:-"s1,c2,L2 s2,c2,L2 s1,c3,L2 s2,c3,L2 s1,c1,L3 s1,c2,L3 s2,c2,L3"}
tsv=$out/tf.tsv
[ -f "$tsv" ] || printf 'kind\targs\texecs\tblocked\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
for cell in $CELLS; do
  for sched in seq conc; do
    size=$cell,$sched
    t=$(ms); nice timeout 3600 "$B" export spec --out "$out/spec-$size.jsonl" --program secp3-ab10 --size "$size" \
      -- "spec,$size" > "$out/spec-$size.export.log" 2>&1; rc=$?
    printf 'export-spec\tspec,%s\t\t\t\t\t%s\t%s\n' "$size" $(( $(ms) - t )) $rc >> "$tsv"
    for form in spec rs sdk visited depth visited-exec; do
      a=$form,$size
      t=$(ms); nice timeout 3600 "$B" count impl -- "$a" > "$out/count-$a.log" 2>&1; rc=$?
      ex=$(grep -m1 -o '^execs=[0-9]*' "$out/count-$a.log" | cut -d= -f2)
      bl=$(grep -m1 -o 'blocked=[0-9]*' "$out/count-$a.log" | cut -d= -f2)
      printf 'count\t%s\t%s\t%s\t\t\t%s\t%s\n' "$a" "$ex" "$bl" $(( $(ms) - t )) $rc >> "$tsv"
      [ "$form" = spec ] && continue
      t=$(ms); nice timeout 3600 "$B" export impl --out "$out/rs-$a.jsonl" --program secp3-ab10 --size "$size" \
        -- "$a" > "$out/rs-$a.export.log" 2>&1; rc=$?
      printf 'export-impl\t%s\t\t\t\t\t%s\t%s\n' "$a" $(( $(ms) - t )) $rc >> "$tsv"
      t=$(ms); nice "$J" --decide "$out/spec-$size.jsonl" "$out/rs-$a.jsonl" > "$out/join-rs-$a.out" 2>&1; rc=$?
      unc=$(grep -m1 -E '^uncovered: ' "$out/join-rs-$a.out" | awk '{print $2}')
      ver=$(grep -m1 -E '^verdict: ' "$out/join-rs-$a.out" | cut -d' ' -f2-)
      printf 'join\t%s\t\t\t%s\t%s\t%s\t%s\n' "$a" "$unc" "$ver" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
