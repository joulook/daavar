#!/usr/bin/env bash
# AB-10, start-wait timeout forms (ours): per cell and form, `count impl` (the engine's own execs /
# blocked, as run-tf.sh) and `tally` (the same exploration with a per-execution observer: timeouts,
# abandoned turns run, dropped turns). No spec, no joins.
# Usage: run-tmo.sh <outdir> <parallel jobs> <cpu list> [form:cell ...]; run from
# benchmarks/security-pilot/p3/AB-10/rust after `cargo build --release --offline`.
# A cell is `s<k>,c<n>,L<l>,<seq|conc>`; each run is capped at 7200 s (exit 124 = not finished).
set -uo pipefail
out=${1:?outdir}; par=${2:?jobs}; cpus=${3:?cpu list}; shift 3
mkdir -p "$out"
B=$(pwd)/target/release/tf_secp3_ab10
JOBS=${*:-}
[ -n "$JOBS" ] || { echo "no jobs" >&2; exit 2; }
one() { # <sub> <form,cell>
  local sub=$1 a=$2 t rc
  t=$(date +%s%3N)
  if [ "$sub" = count ]; then
    nice taskset -c "$cpus" timeout 7200 "$B" count impl -- "$a" > "$out/count-$a.log" 2>&1; rc=$?
  else
    nice taskset -c "$cpus" timeout 7200 "$B" tally -- "$a" > "$out/tally-$a.log" 2>&1; rc=$?
  fi
  printf '%s\t%s\t%s\t%s\n' "$sub" "$a" $(( $(date +%s%3N) - t )) $rc >> "$out/runs.tsv"
}
export -f one; export B out cpus
for j in $JOBS; do f=${j%%:*}; c=${j#*:}; printf 'count %s,%s\ntally %s,%s\n' "$f" "$c" "$f" "$c"; done \
  | xargs -P "$par" -L 1 bash -c 'one "$0" "$1"'
# The table: one line per form,cell.
tsv=$out/tmo.tsv
printf 'args\tcount_execs\tcount_blocked\texecs\tblocked\tclient_err\ttimed_out\tabandoned_ran\tdropped\tcancel_ignored\tconsistent\tcount_exit\ttally_exit\n' > "$tsv"
for j in $JOBS; do
  a=${j%%:*},${j#*:}
  g() { grep -m1 -o "$1=[a-z0-9]*" "$2" 2>/dev/null | cut -d= -f2; }
  cl=$out/count-$a.log; tl=$out/tally-$a.log
  ce=$(awk -F'\t' -v a="$a" '$1=="count" && $2==a {print $4}' "$out/runs.tsv" | tail -1)
  te=$(awk -F'\t' -v a="$a" '$1=="tally" && $2==a {print $4}' "$out/runs.tsv" | tail -1)
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$a" \
    "$(grep -m1 -o '^execs=[0-9]*' "$cl" | cut -d= -f2)" "$(grep -m1 -o 'blocked=[0-9]*' "$cl" | cut -d= -f2)" \
    "$(grep -m1 -o '^execs=[0-9]*' "$tl" | cut -d= -f2)" "$(grep -m1 -o ' blocked=[0-9]*' "$tl" | cut -d= -f2)" \
    "$(g client_err "$tl")" "$(g timed_out "$tl")" "$(g abandoned_ran "$tl")" "$(g dropped "$tl")" \
    "$(g cancel_ignored "$tl")" "$(g consistent "$tl")" "$ce" "$te" >> "$tsv"
done
