#!/usr/bin/env bash
# P3 row AT-02, Rust side (TraceForge 9296694, fifo). From benchmarks/security-pilot/p3/AT-02/port-rust. Copied from pilot row 1 run-rust.sh, names changed.
# Environment: CORES (taskset CPU list; empty = no pinning), THREADS (TraceForge --threads).
# usage: run-rust.sh build | count <spec|impl> <ARGS> <dir> | export <spec|impl> <ARGS> <dir>
set -uo pipefail
T=target/release/tf_p3_at02; CORES="${CORES:-}"
cmd="$1"; shift
case "$cmd" in
  build) cargo build --release --offline -j 2 ;;
  count|export)
    side="$1"; ARGS="$2"; D="$3"; mkdir -p "$D"; tag="${side}_${ARGS//,/_}"
    extra=(); [ "$cmd" = export ] && extra=(--out "$D/$tag.jsonl" --program p3-at02 --size "${ARGS#*,}")
    [ "$side" = impl ] && extra+=(--assertions-as-err)
    [ -n "${THREADS:-}" ] && extra+=(--threads "$THREADS")
    PIN=(); [ -n "$CORES" ] && PIN=(taskset -c "$CORES")
    /usr/bin/time -v nice "${PIN[@]}" "$T" "$cmd" "$side" "${extra[@]}" -- "$ARGS" </dev/null 2>"$D/$cmd-$tag.err" \
      | grep -v '^monitor$' > "$D/$cmd-$tag.out"
    echo "exit=${PIPESTATUS[0]} $cmd $side $ARGS" | tee -a "$D/$cmd-$tag.out" ;;
  *) echo "unknown $cmd" >&2; exit 2 ;;
esac
