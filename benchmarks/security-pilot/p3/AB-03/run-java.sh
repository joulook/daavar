#!/usr/bin/env bash
# P3 AB-03 (a2a-java, ownership recorded after persistence), JMC at Daavar's pin a5417bac, must, P2P. Shape: row3 run-jmc.sh.
# usage: run-java.sh build
#        run-java.sh cells <outdir>          # every cell: exports (plain) and monitor runs (mon, hij); writes jmc.tsv
#        run-java.sh row3  <outdir>          # 12 of row 3's 16 Java monitor cells (no race: = fixed) at this pin
# RETSV=<old tsv>: no engine run; rebuild each row from the recorded log (wall_ms, exit from the old tsv).
# Environment: JMCDIR (built JMC with cp.txt, default $ROOT/jmc), OUT (classes dir), ROW3 (row 3's java dir).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../../.." && pwd)"
JMCDIR="${JMCDIR:-$ROOT/jmc}"
OUT="${OUT:-$ROOT/../classes-ab03}"
ROW3="${ROW3:-$ROOT/benchmarks/security-pilot/row3/java}"
CP="$(cat "$JMCDIR/cp.txt")"
ms() { date +%s%3N; }
if [ -n "${RETSV:-}" ]; then   # read the old rows from a private copy: the output tsv may be the same file
  [ -s "$RETSV" ] || { echo "RETSV: $RETSV missing or empty" >&2; exit 3; }
  RETSV_COPY=$(mktemp) || { echo "RETSV: mktemp failed" >&2; exit 3; }
  trap 'rm -f "$RETSV_COPY"' EXIT
  cp "$RETSV" "$RETSV_COPY" || { echo "RETSV: copy of $RETSV failed" >&2; exit 3; }
  RETSV=$RETSV_COPY
fi
run() { # run <count|export> <class:args> <outdir> <name> <tsv>
  local cmd=$1 prog=$2 d=$3 name=$4 tsv=$5 extra=() t rc it bl af sr wall
  [ "$cmd" = export ] && extra=(--out "$d/$name.jsonl")
  [ "$cmd" = count ] && extra=(--assertions-as-err)
  if [ -n "${RETSV:-}" ]; then   # rebuild the row from the recorded log; wall_ms and exit from the old tsv
    local row
    row=$(awk -F'\t' -v k="$cmd" -v p="$prog" 'NR==1 {for (i = 1; i <= NF; i++) {if ($i == "wall_ms") w = i; if ($i == "exit") e = i}; next}
      $1 == k && $2 == p {print $w, $e; f = 1; exit} END {if (!f || !w || !e) exit 1}' "$RETSV") \
      || { echo "RETSV: no row (or no wall_ms/exit column) for $cmd $prog" >&2; exit 3; }
    read -r wall rc <<< "$row"
  else
    t=$(ms)
    nice java -Xss4m -Xmx8g -cp "$OUT:$CP" org.mpi_sws.jmc.mp.cli.MpLauncher "$cmd" --program "$prog" --model p2p \
      --strategy must --iterations 0 --seed 0 --report-dir "$d/rep-$name" --wipe-report-dir "${extra[@]}" </dev/null \
      > "$d/$name.log" 2>&1; rc=$?
    wall=$(( $(ms) - t ))
  fi
  it=$(grep -m1 -E '^iterations: [0-9]+$' "$d/$name.log" | awk '{print $2}')
  bl=$(grep -m1 -E '^graphs_blocked: ' "$d/$name.log" | awk '{print $2}')
  af=$(grep -m1 -o 'assertions: [0-9]*' "$d/$name.log" | awk '{print $2}')
  sr=$(grep -m1 -E '^stop_reason: ' "$d/$name.log" | awk '{print $2}')
  # JMC prints no 'assertions:' line when no execution failed. 0 only for a count run that completed (stop_reason
  # exhausted and a graphs summary); otherwise (exports: assertions off; missing or partial logs) NA.
  if [ -z "$af" ]; then
    if [ "$cmd" = count ] && [ "$sr" = exhausted ] && grep -q -E '^graphs: ' "$d/$name.log"; then af=0; else af=NA; fi
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$cmd" "$prog" "${it:-NA}" "${bl:-NA}" "$af" "${sr:-NA}" "$wall" "$rc" >> "$tsv"
}
cmd="$1"; shift
case "$cmd" in
  build)
    rm -rf "$OUT"; mkdir -p "$OUT"
    javac -proc:none -d "$OUT" -cp "$CP" "$HERE/java/bench/p3/ab03/Ab03.java" "$ROW3/bench/sec_row3/Row3.java" ;;
  cells)
    d=$1; mkdir -p "$d"; tsv=$d/jmc.tsv
    printf 'kind\tprogram\titerations\tblocked\tassert_fail\tstop_reason\twall_ms\texit\n' > "$tsv"
    for pol in closed open; do for sched in seq conc; do for form in spec rar early; do
      a=$form,$pol,$sched
      run export "bench.p3.ab03.Ab03:$a,plain" "$d" "java-$form-$pol-$sched" "$tsv"
      run count "bench.p3.ab03.Ab03:$a,mon" "$d" "mon-$form-$pol-$sched" "$tsv"
      run count "bench.p3.ab03.Ab03:$a,hij" "$d" "hij-$form-$pol-$sched" "$tsv"
    done; done; done ;;
  row3)
    d=$1; mkdir -p "$d"; tsv=$d/row3.tsv
    printf 'kind\tprogram\titerations\tblocked\tassert_fail\tstop_reason\twall_ms\texit\n' > "$tsv"
    for cfg in obs rev; do for sched in seq conc; do for form in fixed toctou nocheck; do
      run count "bench.sec_row3.Row3:$form,$cfg,$sched,mon" "$d" "row3-$form-$cfg-$sched" "$tsv"
    done; done; done ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
