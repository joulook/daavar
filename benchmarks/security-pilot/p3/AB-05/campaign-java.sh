#!/usr/bin/env bash
# P3 AB-05 Java cells (JMC a5417bac must, p2p). Run from the daavar root: campaign-java.sh <outdir>
# Four lanes of four cores (192-207). Monitor runs (count --assertions-as-err: assert = AB-05, aloss, adup) and
# exports (plain, verdict) of spec, port, portfix; live client (main) and the disconnect clients (second variant).
set -uo pipefail
D=${1:?outdir}; S="$(dirname "$0")/run-java.sh"
cell() {  # <chunks> <k> <client> [exports]
  for side in spec port portfix; do
    for m in assert aloss adup; do "$S" count "$side,$m,$1,$2,$3" "$D"; done
    if [ "${4:-}" = x ]; then
      "$S" export "$side,plain,$1,$2,$3" "$D"; "$S" export "$side,verdict,$1,$2,$3" "$D"
    fi
  done
}
( export CORES=192-195; cell 1 2 live x; cell 2 2 live x ) &
( export CORES=196-199; cell 3 2 live x ) &
( export CORES=200-203; cell 2 3 live; cell 3 3 live ) &
( export CORES=204-207; for c in discsnap disckeep; do cell 2 2 $c x; cell 3 2 $c x; done ) &
wait; echo CAMPAIGN-DONE
