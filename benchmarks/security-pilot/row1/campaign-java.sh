#!/usr/bin/env bash
# The counted Java runs of pilot row 1. From the daavar root.
# Four lanes of 4 cores each (16 cores total); results in $1 (default ../runs).
set -uo pipefail
B="$(dirname "$0")/run-java.sh"; D="${1:-$(pwd)/../runs}"; mkdir -p "$D"
lane() { local cores=$1; shift; for c in "$@"; do CORES=$cores "$B" ${c%%:*} ${c#*:} "$D"; done; }
lane 240-243 count:spec,assert,1,commit,2 count:spec,assert,1,ack,2 count:portfix,assert,1,commit,2 count:portfix,assert,1,ack,2 \
     count:spec,assert,2,commit,2 count:portfix,assert,2,commit,2 count:portfix,assert,2,ack,2 &
lane 244-247 count:port,assert,1,commit,2 count:port,assert,1,ack,2 count:port,assert,2,commit,2 &
lane 248-251 export:spec,plain,1,commit,2 export:port,plain,1,commit,2 export:portfix,plain,1,commit,2 \
     export:spec,verdict,1,commit,2 export:portfix,verdict,1,commit,2 export:spec,verdict,1,ack,2 export:portfix,verdict,1,ack,2 &
lane 252-255 export:port,verdict,1,commit,2 export:port,verdict,1,ack,2 count:port,assert,2,ack,2 &
wait; echo CAMPAIGN-DONE
