#!/usr/bin/env bash
# The counted Rust runs of pilot row 1. From port-rust/.
set -uo pipefail
B="$(dirname "$0")/../run-rust.sh"; D="${1:-../../runs}"; mkdir -p "$D"
lane() { local cores=$1; shift; for c in "$@"; do IFS=: read -r cmd side args <<<"$c"; CORES=$cores "$B" "$cmd" "$side" "$args" "$D"; done; }
lane 240-243 count:spec:port,assert,1,commit,2 count:spec:port,assert,1,ack,2 count:spec:port,assert,2,commit,2 \
     count:impl:portfix,assert,1,commit,2 count:impl:portfix,assert,1,ack,2 count:impl:portfix,assert,2,commit,2 count:impl:portfix,assert,2,ack,2 &
lane 244-247 count:impl:port,assert,1,commit,2 count:impl:port,assert,1,ack,2 count:impl:port,assert,2,commit,2 count:impl:port,assert,2,ack,2 &
lane 248-251 export:spec:port,plain,1,commit,2 export:impl:port,plain,1,commit,2 export:impl:portfix,plain,1,commit,2 \
     export:spec:port,verdict,1,commit,2 export:spec:port,verdict,1,ack,2 export:impl:portfix,verdict,1,commit,2 export:impl:portfix,verdict,1,ack,2 &
lane 252-255 export:impl:port,verdict,1,commit,2 export:impl:port,verdict,1,ack,2 &
wait; echo CAMPAIGN-DONE
