#!/usr/bin/env bash
# P3 AT-09 Rust cells (TraceForge 9296694, fifo, K = 2; scale-ups). From port-rust/: campaign-rust.sh <dir>
set -uo pipefail
B="$(dirname "$0")/../run-rust.sh"; D="${1:?dir}"; mkdir -p "$D"
lane() { local cores=$1; shift; for c in "$@"; do IFS=: read -r cmd side args <<<"$c"; CORES=$cores "$B" "$cmd" "$side" "$args" "$D"; done; }
cells() {  # <events> <ending> <k>
  echo count:spec:port,assert,$1,$2,$3 count:impl:port,assert,$1,$2,$3 count:impl:portswap,assert,$1,$2,$3 \
       export:spec:port,plain,$1,$2,$3 export:impl:port,plain,$1,$2,$3 export:impl:portswap,plain,$1,$2,$3 \
       export:spec:port,verdict,$1,$2,$3 export:impl:port,verdict,$1,$2,$3 export:impl:portswap,verdict,$1,$2,$3
}
lane 240-243 $(cells 1 open 2) $(cells 1 final 2) &
lane 244-247 $(cells 2 open 2) $(cells 2 final 2) &
lane 248-251 $(cells 3 open 2) &
lane 252-255 $(cells 2 open 3) &
wait; echo CAMPAIGN-DONE
