#!/usr/bin/env bash
# The counted Rust runs of P3 AT-02. From port-rust/: campaign-rust.sh <dir>
# Three lanes run in parallel (the second and third with THREADS=8). LANES: three space-separated taskset CPU lists,
# one per lane (empty = no pinning).
set -uo pipefail
B="$(dirname "$0")/../run-rust.sh"; D="${1:?outdir}"; mkdir -p "$D"
read -r -a LN <<<"${LANES:-}"
lane() { local cores=$1; shift; for c in "$@"; do IFS=: read -r cmd side args <<<"$c"; CORES=$cores "$B" "$cmd" "$side" "$args" "$D" >/dev/null; done; }
small() { lane "${LN[0]:-}" \
  count:spec:port,assert,idle,cont0,1 count:spec:port,assert,idle,cont0,2 count:spec:port,assert,idle,cont1,1 count:spec:port,assert,idle,cont1,2 \
  count:spec:port,assert,exec,cont0,1 count:spec:port,assert,exec,cont0,2 count:spec:port,assert,exec,cont1,1 count:spec:port,assert,exec,cont1,2 \
  count:impl:port,assert,idle,cont0,1 count:impl:port,assert,idle,cont0,2 count:impl:probe,assert,idle,cont0,1 count:impl:probe,assert,idle,cont0,2 \
  count:impl:port,assert,exec,cont0,0 count:impl:probe,assert,exec,cont0,0 \
  export:spec:port,plain,idle,cont0,2 export:impl:port,plain,idle,cont0,2 export:impl:probe,plain,idle,cont0,2 \
  export:spec:port,verdict,idle,cont0,2 export:impl:port,verdict,idle,cont0,2 export:impl:probe,verdict,idle,cont0,2; }
small &
THREADS=8 lane "${LN[1]:-}" count:impl:port,assert,idle,cont1,1 count:impl:probe,assert,idle,cont1,1 &
THREADS=8 lane "${LN[2]:-}" count:impl:port,assert,exec,cont0,1 count:impl:probe,assert,exec,cont0,1 &
wait; echo CAMPAIGN-DONE
