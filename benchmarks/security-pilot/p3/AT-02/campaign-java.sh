#!/usr/bin/env bash
# The counted Java runs of P3 AT-02 (the a2a-java port is copied from p3/AT-09; AT-02 changes only the monitor's
# check). From the daavar root; OUT and CP_FILE as run-java.sh.
# Four lanes run in parallel. LANES: four space-separated taskset CPU lists, one per lane (empty = no pinning).
set -uo pipefail
B="$(dirname "$0")/run-java.sh"; D="${1:?outdir}"; mkdir -p "$D"
read -r -a LN <<<"${LANES:-}"
lane() { local cores=$1; shift; for c in "$@"; do IFS=: read -r cmd args <<<"$c"; CORES=$cores "$B" "$cmd" "$args" "$D" >/dev/null; done; }
lane "${LN[0]:-}" count:spec,assert,1,final,2 count:spec,assert,2,final,2 count:portfix,assert,1,final,2 count:portfix,assert,2,final,2 &
lane "${LN[1]:-}" count:port,assert,1,final,2 count:port,assert,2,final,2 &
lane "${LN[2]:-}" export:spec,plain,1,final,2 export:port,plain,1,final,2 export:portfix,plain,1,final,2 &
lane "${LN[3]:-}" export:spec,verdict,1,final,2 export:port,verdict,1,final,2 export:portfix,verdict,1,final,2 &
wait; echo CAMPAIGN-DONE
