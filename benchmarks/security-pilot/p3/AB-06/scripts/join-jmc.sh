#!/usr/bin/env bash
# AB-06: joins of the a2a-java exports (run-jmc.sh) against the Rust spec exports (run-tf.sh), plus the
# forms probe (java sdk against java fixed). Adapted from pilot row 3's join-jmc.sh (Daavar main 9af88e0).
# Usage: join-jmc.sh <tf outdir with spec-*.jsonl> <dir with java-*.jsonl>   (from .../p3/AB-06/rust)
set -uo pipefail
tf=${1:?tf outdir}; jd=${2:?java dir}
J=$(cd ../../../../../traceforge && pwd)/target/release/conf-join
tsv=$tf/join-java.tsv
printf 'kind\targs\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
j() { # kind ref impl tag
  local t=$(ms); nice "$J" --decide "$2" "$3" > "$tf/$4.out" 2>&1; local rc=$?
  local unc=$(grep -m1 -E '^uncovered: ' "$tf/$4.out" | awk '{print $2}')
  local ver=$(grep -m1 -E '^verdict: ' "$tf/$4.out" | cut -d' ' -f2-)
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$1" "$4" "$unc" "$ver" $(( $(ms) - t )) $rc >> "$tsv"
}
for sched in seq conc; do
  for form in sdk fixed; do
    j join-java "$tf/spec-$sched.jsonl" "$jd/java-$form-$sched.jsonl" "join-java-$form-$sched"
  done
  j probe-forms "$jd/java-fixed-$sched.jsonl" "$jd/java-sdk-$sched.jsonl" "probe-java-sdk-vs-fixed-$sched"
done
