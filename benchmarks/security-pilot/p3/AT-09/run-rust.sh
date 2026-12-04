#!/usr/bin/env bash
# P3 AT-09, Rust side (TraceForge 9296694, fifo). From benchmarks/security-pilot/p3/AT-09/port-rust.
# Adapted from pilot row 1 run-rust.sh: names only.
# usage: run-rust.sh build | count <spec|impl> <ARGS> <dir> | export <spec|impl> <ARGS> <dir>
set -uo pipefail
T=target/release/tf_secp3_at09; CORES="${CORES:-240-243}"
cmd="$1"; shift
case "$cmd" in
  build) cargo build --release --offline -j 2 ;;
  count|export)
    side="$1"; ARGS="$2"; D="$3"; mkdir -p "$D"; tag="${side}_${ARGS//,/_}"
    extra=(); [ "$cmd" = export ] && extra=(--out "$D/$tag.jsonl" --program secp3-at09 --size "${ARGS#*,}")
    [ "$side" = impl ] && extra+=(--assertions-as-err)
    /usr/bin/time -v nice taskset -c "$CORES" "$T" "$cmd" "$side" "${extra[@]}" -- "$ARGS" </dev/null 2>"$D/$cmd-$tag.err" \
      | grep -v '^monitor$' > "$D/$cmd-$tag.out"
    echo "exit=${PIPESTATUS[0]} $cmd $side $ARGS" | tee -a "$D/$cmd-$tag.out" ;;
  *) echo "unknown $cmd" >&2; exit 2 ;;
esac
