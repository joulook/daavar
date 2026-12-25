#!/usr/bin/env bash
# AB-10, delegation executor forms (ours): per cell and form, `count impl` (the engine's own execs /
# blocked) and `tally` (the same exploration with a per-execution observer; checks that its counts agree
# with the engine's); then, for every `sdk-dlg-bnd` row with blocked executions, a witness: the first
# blocked execution graph (`export impl --only-blocked --graphs`). No spec, no joins.
# Usage: run-dlg.sh <outdir> <parallel jobs> <cpu list> [form:cell ...]; run from
# benchmarks/security-pilot/p3/AB-10/rust after `cargo build --release --offline`.
# A cell is `s<k>,c<n>,L<l>,<seq|conc>`; each run is capped at 7200 s (exit 124 = not finished).
# THREADS=<n> (default 1): n > 1 runs `count` and `tally` with the engine's partitioned search.
# SUBS (default "count tally"): which of the two explorations to run per job ("tally" alone prints the
# engine's execs / blocked too; used for cells too large to explore twice). WIT=0 skips the witnesses.
set -uo pipefail
out=${1:?outdir}; par=${2:?jobs}; cpus=${3:?cpu list}; shift 3
mkdir -p "$out"
B=$(pwd)/target/release/tf_secp3_ab10
THREADS=${THREADS:-1}
SUBS=${SUBS:-count tally}
WIT=${WIT:-1}
JOBS=${*:-}
[ -n "$JOBS" ] || { echo "no jobs" >&2; exit 2; }
one() { # <sub> <form,cell>
  local sub=$1 a=$2 t rc thr=()
  [ "$THREADS" -gt 1 ] && thr=(--threads "$THREADS")
  t=$(date +%s%3N)
  case $sub in
    count) nice taskset -c "$cpus" timeout 7200 "$B" count impl "${thr[@]}" -- "$a" > "$out/count-$a.log" 2>&1; rc=$? ;;
    tally) nice taskset -c "$cpus" timeout 7200 "$B" tally "${thr[@]}" -- "$a" > "$out/tally-$a.log" 2>&1; rc=$? ;;
    wit) local size=${a#*,}
      nice taskset -c "$cpus" timeout 7200 "$B" export impl --only-blocked --graphs "$out/witness-$a.graphs" \
        --out "$out/witness-$a.jsonl" --program secp3-ab10 --size "$size" -- "$a" > "$out/witness-$a.log" 2>&1; rc=$? ;;
  esac
  printf '%s\t%s\t%s\t%s\n' "$sub" "$a" $(( $(date +%s%3N) - t )) $rc >> "$out/runs.tsv"
}
export -f one; export B out cpus THREADS
for j in $JOBS; do f=${j%%:*}; c=${j#*:}; for s in $SUBS; do printf '%s %s,%s\n' "$s" "$f" "$c"; done; done \
  | xargs -P "$par" -L 1 bash -c 'one "$0" "$1"'
# Witnesses: the bounded form's rows with blocked executions.
for j in $JOBS; do
  a=${j%%:*},${j#*:}
  [ "$WIT" = 1 ] || continue
  case $a in sdk-dlg-bnd,*) ;; *) continue ;; esac
  bl=$(grep -m1 -o ' blocked=[0-9]*' "$out/tally-$a.log" 2>/dev/null | cut -d= -f2)
  [ -n "$bl" ] && [ "$bl" -gt 0 ] && printf 'wit %s\n' "$a"
done | xargs -r -P "$par" -L 1 bash -c 'one "$0" "$1"'
# The table: one line per form,cell.
tsv=$out/dlg.tsv
printf 'args\tcount_execs\tcount_blocked\texecs\tblocked\tconsistent\tcount_exit\ttally_exit\tcount_ms\ttally_ms\n' > "$tsv"
for j in $JOBS; do
  a=${j%%:*},${j#*:}
  cl=$out/count-$a.log; tl=$out/tally-$a.log
  r() { awk -F'\t' -v s="$1" -v a="$a" -v k="$2" '$1==s && $2==a {print $k}' "$out/runs.tsv" | tail -1; }
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$a" \
    "$(grep -m1 -o '^execs=[0-9]*' "$cl" | cut -d= -f2)" "$(grep -m1 -o 'blocked=[0-9]*' "$cl" | cut -d= -f2)" \
    "$(grep -m1 -o '^execs=[0-9]*' "$tl" | cut -d= -f2)" "$(grep -m1 -o ' blocked=[0-9]*' "$tl" | cut -d= -f2)" \
    "$(grep -m1 -o 'consistent=[a-z]*' "$tl" | cut -d= -f2)" "$(r count 4)" "$(r tally 4)" "$(r count 3)" "$(r tally 3)" >> "$tsv"
done
