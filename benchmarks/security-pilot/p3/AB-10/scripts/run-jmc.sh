#!/usr/bin/env bash
# AB-10, JMC side: per cell, the a2a-java port's exports (must, P2P) and counts, every form.
# Adapted from benchmarks/security-pilot/p3/AB-06/scripts/run-jmc.sh (Daavar main e1c755e). Usage: run-jmc.sh <outdir> [cells...]; run from
# benchmarks/security-pilot/p3/AB-10/java after `javac -proc:none -d out -cp $(cat ../../../../../jmc/cp.txt) bench/secp3/ab10/Ab10.java`.
set -uo pipefail
out=${1:?outdir}; shift
mkdir -p "$out"
CP=$(pwd)/out:$(cat ../../../../../jmc/cp.txt)
L="java -Xss4m -cp $CP org.mpi_sws.jmc.mp.cli.MpLauncher"
CELLS=${*:-"s1,c2,L2 s2,c2,L2 s1,c3,L2 s2,c3,L2 s1,c1,L3 s1,c2,L3 s2,c2,L3"}
tsv=$out/jmc.tsv
[ -f "$tsv" ] || printf 'kind\targs\titerations\tblocked\tstop_reason\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
for cell in $CELLS; do
  for sched in seq conc; do
    for form in sdk visited depth visited-exec; do
      a=$form,$cell,$sched
      t=$(ms); nice timeout 3600 $L export --program "bench.secp3.ab10.Ab10:$a" --strategy must --iterations 0 --seed 0 \
        --report-dir "$out/rep-$a" --out "$out/java-$a.jsonl" </dev/null > "$out/java-$a.export.log" 2>&1; rc=$?
      it=$(grep -m1 -E '^iterations: [0-9]+$' "$out/java-$a.export.log" | awk '{print $2}')
      bl=$(grep -m1 -E '^graphs_blocked: ' "$out/java-$a.export.log" | awk '{print $2}')
      # JMC's built-in time limit ends a run with exit 0 and a partial count: only `exhausted` is complete
      sr=$(grep -m1 -E '^stop_reason: ' "$out/java-$a.export.log" | awk '{print $2}')
      printf 'export-java\t%s\t%s\t%s\t%s\t%s\t%s\n' "$a" "$it" "$bl" "$sr" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
