#!/usr/bin/env bash
# AB-10: joins of the a2a-java exports (run-jmc.sh) against the Rust spec exports (run-tf.sh).
# Adapted from benchmarks/security-pilot/p3/AB-06/scripts/join-jmc.sh (Daavar main e1c755e). Usage (from .../p3/AB-10/rust):
# join-jmc.sh <tf outdir with spec-*.jsonl> <dir with java-*.jsonl> [cells...]
set -uo pipefail
tf=${1:?tf outdir}; jd=${2:?java dir}; shift 2
J=$(cd ../../../../../traceforge && pwd)/target/release/conf-join
CELLS=${*:-"s1,c2,L2 s2,c2,L2 s1,c3,L2 s2,c3,L2 s1,c1,L3 s1,c2,L3 s2,c2,L3"}
tsv=$tf/join-java.tsv
printf 'kind\targs\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
for cell in $CELLS; do
  for sched in seq conc; do
    for form in sdk visited depth visited-exec; do
      a=$form,$cell,$sched
      t=$(ms); nice "$J" --decide "$tf/spec-$cell,$sched.jsonl" "$jd/java-$a.jsonl" > "$tf/join-java-$a.out" 2>&1; rc=$?
      unc=$(grep -m1 -E '^uncovered: ' "$tf/join-java-$a.out" | awk '{print $2}')
      ver=$(grep -m1 -E '^verdict: ' "$tf/join-java-$a.out" | cut -d' ' -f2-)
      printf 'join-java\t%s\t%s\t%s\t%s\t%s\n' "$a" "$unc" "$ver" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
