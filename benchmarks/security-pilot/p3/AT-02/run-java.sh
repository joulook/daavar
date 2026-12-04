#!/usr/bin/env bash
# P3 AT-02, Java side (copied from p3/AT-09 run-java.sh, paths changed) (JMC at Daavar's pin, must, p2p). Run from the daavar root.
# Adapted from pilot row 1's run-java.sh: the program path and class changed.
# usage: run-java.sh build
#        run-java.sh count  <ARGS> <outdir>          # assertion monitor: ARGS mode = assert
#        run-java.sh export <ARGS> <outdir>          # ARGS mode = plain or verdict
# Environment: OUT (classes dir, default $PWD/../classes), CORES (taskset CPU list; empty = no pinning), JAVA (default java),
# CP_FILE (JMC classpath file, default $ROOT/jmc/cp.txt).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../../../.." && pwd)"
OUT="${OUT:-$ROOT/../classes}"
CORES="${CORES:-}"
JAVA="${JAVA:-java}"
CP="$(cat "${CP_FILE:-$ROOT/jmc/cp.txt}")"
cmd="$1"; shift
case "$cmd" in
  build)
    rm -rf "$OUT"; mkdir -p "$OUT"
    javac -d "$OUT" -cp "$CP" $(find "$ROOT/benchmarks/security-pilot/p3/AT-02" -name '*.java') ;;
  count|export)
    ARGS="$1"; D="$2"; mkdir -p "$D"; tag="${ARGS//,/_}"
    extra=(); [ "$cmd" = export ] && extra=(--out "$D/$tag.jsonl")
    [ "$cmd" = count ] && extra=(--assertions-as-err)
    PIN=(); [ -n "$CORES" ] && PIN=(taskset -c "$CORES")
    /usr/bin/time -v nice "${PIN[@]}" "$JAVA" -Xss4m -Xmx16g -cp "$OUT:$CP" org.mpi_sws.jmc.mp.cli.MpLauncher \
      "$cmd" --program "bench.secp3.at02.At02:$ARGS" --model p2p --report-dir "$D/report-$cmd-$tag" \
      --wipe-report-dir --timeout 3600 "${extra[@]}" </dev/null > "$D/$cmd-$tag.out" 2> "$D/$cmd-$tag.err"
    echo "exit=$? $cmd $ARGS" | tee -a "$D/$cmd-$tag.out" ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
