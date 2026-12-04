#!/usr/bin/env bash
# Row 3: joins of the a2a-java exports (from run-jmc.sh) against the Rust spec exports (from run-tf.sh).
# Usage: join-jmc.sh <tf outdir with spec-*.jsonl> <dir with java-*.jsonl>   (from benchmarks/security-pilot/row3/rust)
set -uo pipefail
tf=${1:?tf outdir}; jd=${2:?java dir}
J=$(cd ../../../../traceforge && pwd)/target/release/conf-join
tsv=$tf/join-java.tsv
printf 'kind\targs\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
for cfg in obs rev; do
  for sched in seq conc; do
    for form in fixed toctou race nocheck; do
      a=$form,$cfg,$sched
      t=$(ms); nice "$J" --decide "$tf/spec-$cfg-$sched.jsonl" "$jd/java-$form-$cfg-$sched.jsonl" \
        > "$tf/join-java-$form-$cfg-$sched.out" 2>&1; rc=$?
      unc=$(grep -m1 -E '^uncovered: ' "$tf/join-java-$form-$cfg-$sched.out" | awk '{print $2}')
      ver=$(grep -m1 -E '^verdict: ' "$tf/join-java-$form-$cfg-$sched.out" | cut -d' ' -f2-)
      printf 'join-java\t%s\t%s\t%s\t%s\t%s\n' "$a" "$unc" "$ver" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
