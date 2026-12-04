#!/usr/bin/env bash
# P3 AT-09 Java cells (JMC must, p2p, K = 2). Run from the daavar root: campaign-java.sh <outdir>
# Monitor runs (count --assertions-as-err) and exports (plain, verdict) of spec, port, portfix.
set -uo pipefail
D=${1:?outdir}; S="$(dirname "$0")/run-java.sh"
for ev in 1 2; do
  for end in open final; do
    for side in spec port portfix; do
      "$S" count  "$side,assert,$ev,$end,2"  "$D"
      "$S" export "$side,plain,$ev,$end,2"   "$D"
      "$S" export "$side,verdict,$ev,$end,2" "$D"
    done
  done
done
# Scale-ups (monitor runs and plain exports): three events with K = 2, two events with K = 3.
for cell in 3,open,2 2,open,3; do
  ev=${cell%%,*}; rest=${cell#*,}
  for side in spec port portfix; do
    "$S" count  "$side,assert,$ev,$rest"  "$D"
    "$S" export "$side,plain,$ev,$rest"   "$D"
  done
done
