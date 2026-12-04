#!/usr/bin/env bash
# P3 AT-01, java-sdk form (JMC at Daavar's pin 20a59d2f, must, p2p). Copied from P3 AT-05 run-java.sh.
# usage: run-java.sh build
#        run-java.sh count  <ARGS> <outdir>          # assertion monitor: ARGS mode = assert
#        run-java.sh export <ARGS> <outdir>          # ARGS mode = plain or verdict
#        run-java.sh online <ARGS> <outdir> --spec <spec.jsonl> [--stop-at-first --witness <f>]   # online check
#        extra options after <outdir> are passed to MpLauncher (e.g. --split 12, TIMEOUT=<s> in the environment)
# Environment: JMCDIR (built JMC with cp.txt, default $ROOT/jmc), OUT (classes dir), CORES (taskset CPU list; empty = no pinning), JAVA.
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../../.." && pwd)"
JMCDIR="${JMCDIR:-$ROOT/jmc}"
OUT="${OUT:-$ROOT/../classes-at01}"
CORES="${CORES:-}"   # taskset CPU list; empty = no pinning
JAVA="${JAVA:-java}"
CP="$(cat "$JMCDIR/cp.txt")"
cmd="$1"; shift
case "$cmd" in
  build)
    rm -rf "$OUT"; mkdir -p "$OUT"
    javac -d "$OUT" -cp "$CP" $(find "$HERE" -name '*.java' -not -path '*/native/*') ;;
  count|export|online)
    ARGS="$1"; D="$2"; shift 2; mkdir -p "$D"; tag="${ARGS//,/_}${TAG:+_$TAG}"
    extra=(); [ "$cmd" = export ] && extra=(--out "$D/$tag.jsonl")
    [ "$cmd" = count ] && extra=(--assertions-as-err)
    extra+=("$@")
    PIN=(); [ -n "$CORES" ] && PIN=(taskset -c "$CORES")
    /usr/bin/time -v nice "${PIN[@]}" "$JAVA" -Xss4m -Xmx16g -cp "$OUT:$CP" org.mpi_sws.jmc.mp.cli.MpLauncher \
      "$cmd" --program "bench.p3.at01.At01:$ARGS" --model p2p --report-dir "$D/report-$cmd-$tag" \
      --wipe-report-dir --timeout "${TIMEOUT:-3600}" "${extra[@]}" </dev/null > "$D/$cmd-$tag.out" 2> "$D/$cmd-$tag.err"
    echo "exit=$? $cmd $ARGS" | tee -a "$D/$cmd-$tag.out" ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
