#!/usr/bin/env bash
# Pilot row 1, Java side (JMC 727e19d1, must, p2p). Run from the daavar root.
# usage: run-java.sh build
#        run-java.sh count  <ARGS> <outdir>          # assertion monitor: ARGS mode = assert
#        run-java.sh export <ARGS> <outdir>          # ARGS mode = plain or verdict
# Environment: OUT (classes dir, default $PWD/../classes), CORES (taskset list, default 240-255), JAVA (default java).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
OUT="${OUT:-$ROOT/../classes}"
CORES="${CORES:-240-255}"
JAVA="${JAVA:-java}"
CP="$(cat "$ROOT/jmc/cp.txt")"
cmd="$1"; shift
case "$cmd" in
  build)
    rm -rf "$OUT"; mkdir -p "$OUT"
    javac -d "$OUT" -cp "$CP" $(find "$ROOT/benchmarks/security-pilot/row1" -name '*.java') ;;
  count|export)
    ARGS="$1"; D="$2"; mkdir -p "$D"; tag="${ARGS//,/_}"
    extra=(); [ "$cmd" = export ] && extra=(--out "$D/$tag.jsonl")
    [ "$cmd" = count ] && extra=(--assertions-as-err)
    /usr/bin/time -v nice taskset -c "$CORES" "$JAVA" -Xss4m -Xmx16g -cp "$OUT:$CP" org.mpi_sws.jmc.mp.cli.MpLauncher \
      "$cmd" --program "bench.secpilot.row1.Row1:$ARGS" --model p2p --report-dir "$D/report-$cmd-$tag" \
      --wipe-report-dir --timeout 3600 "${extra[@]}" </dev/null > "$D/$cmd-$tag.out" 2> "$D/$cmd-$tag.err"
    echo "exit=$? $cmd $ARGS" | tee -a "$D/$cmd-$tag.out" ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
