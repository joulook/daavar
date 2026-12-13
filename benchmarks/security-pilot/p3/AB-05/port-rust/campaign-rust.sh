#!/usr/bin/env bash
# P3 AB-05 Rust cells (TraceForge 9296694, fifo). From port-rust/: campaign-rust.sh <dir>
# Four lanes of four cores (176-191). Shape of P3 AT-09's campaign-rust.sh.
set -uo pipefail
B="$(dirname "$0")/../run-rust.sh"; D="${1:?dir}"; mkdir -p "$D"
lane() { local cores=$1; shift; for c in "$@"; do IFS=: read -r cmd side args <<<"$c"; CORES=$cores "$B" "$cmd" "$side" "$args" "$D"; done; }
cells() {  # <chunks> <k> <client> [x = exports too]
  local s="count:spec:port,assert,$1,$2,$3"
  for side in port portswap; do for m in assert aloss adup; do s="$s count:impl:$side,$m,$1,$2,$3"; done; done
  if [ "${4:-}" = x ]; then
    for m in plain verdict; do s="$s export:spec:port,$m,$1,$2,$3 export:impl:port,$m,$1,$2,$3 export:impl:portswap,$m,$1,$2,$3"; done
  fi
  echo $s
}
lane 176-179 $(cells 1 2 live x) $(cells 2 2 live x) &
lane 180-183 $(cells 3 2 live x) &
lane 184-187 $(cells 2 3 live) $(cells 3 3 live) &
lane 188-191 $(cells 2 2 discsnap x) $(cells 3 2 discsnap x) $(cells 2 2 disckeep x) $(cells 3 2 disckeep x) &
wait; echo CAMPAIGN-DONE
