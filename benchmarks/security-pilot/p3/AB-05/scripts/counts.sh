#!/usr/bin/env bash
# P3 AB-05: one line per monitor run in <dir>: tag, violating, executions, blocked, exit (JMC count-*.out or
# TraceForge count-*.out). TraceForge executions = execs + blocked (as AT-09); TraceForge spec rows: violating =
# blocked (assertion failures; no --assertions-as-err on the spec side).
D=${1:?dir}
for f in "$D"/count-*.out; do
  t=$(basename "$f" .out); t=${t#count-}
  if grep -q '^ran:' "$f"; then
    n=$(awk '/^ran:/{print $2}' "$f"); b=$(awk '/^blocked:/{print $2}' "$f")
    v=$(awk '/^assertions:/{print $2}' "$f"); v=${v:-0}
  else
    e=$(grep -oE 'execs[^0-9]*[0-9]+' "$f" | grep -oE '[0-9]+$' | head -1); b=$(grep -oE 'block[a-z]*[^0-9]*[0-9]+' "$f" | grep -oE '[0-9]+$' | head -1)
    v=$(awk '/^assertions:/{print $2}' "$f"); n=$(( ${e:-0} + ${b:-0} ))
    # spec rows run without --assertions-as-err: a failed assertion blocks the execution, so the blocked count is
    # the violation count (and no assertions: line is printed)
    if [ -z "$v" ]; then case "$t" in spec_*) v=${b:-0} ;; *) v=0 ;; esac; fi
  fi
  x=$(grep -oE '^exit=[0-9]+' "$f" | tail -1)
  printf '%s\t%s of %s\tblocked %s\t%s\n' "$t" "$v" "$n" "${b:-?}" "$x"
done
