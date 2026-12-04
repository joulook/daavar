#!/usr/bin/env bash
# AB-06, JMC side: a2a-java port exports (assertions off) and monitor runs (assertions on,
# --assertions-as-err; mon = P4, term = the strengthening) under `must`, model P2P. Usage: run-jmc.sh <outdir>
# Run from benchmarks/security-pilot/p3/AB-06/java after
# `javac -d out -cp $(cat ../../../../../jmc/cp.txt) bench/secp3/ab06/Ab06.java`.
# Adapted from pilot row 3's run-jmc.sh (Daavar main 9af88e0): forms, sizes and names.
set -uo pipefail
out=${1:?outdir}
mkdir -p "$out"
CP=$(pwd)/out:$(cat ../../../../../jmc/cp.txt)
L="java -Xss4m -cp $CP org.mpi_sws.jmc.mp.cli.MpLauncher"
tsv=$out/jmc.tsv
[ -f "$tsv" ] || printf 'kind\targs\titerations\tblocked\tassert_fail\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
for sched in seq conc; do
  for form in sdk fixed; do
    a=$form,$sched
    t=$(ms); nice $L export --program "bench.secp3.ab06.Ab06:$a" --strategy must --iterations 0 --seed 0 \
      --report-dir "$out/rep-exp-$form-$sched" --out "$out/java-$form-$sched.jsonl" </dev/null \
      > "$out/java-$form-$sched.export.log" 2>&1; rc=$?
    it=$(grep -m1 -E '^iterations: [0-9]+$' "$out/java-$form-$sched.export.log" | awk '{print $2}')
    bl=$(grep -m1 -E '^graphs_blocked: ' "$out/java-$form-$sched.export.log" | awk '{print $2}')
    printf 'export-java\t%s\t%s\t%s\t\t%s\t%s\n' "$a" "$it" "$bl" $(( $(ms) - t )) $rc >> "$tsv"
    for flag in mon term; do
      a=$form,$sched,$flag
      t=$(ms); nice $L count --program "bench.secp3.ab06.Ab06:$a" --strategy must --iterations 0 --seed 0 \
        --report-dir "$out/rep-$flag-$form-$sched" --assertions-as-err </dev/null \
        > "$out/mon-java-$form-$sched-$flag.log" 2>&1; rc=$?
      it=$(grep -m1 -E '^iterations: [0-9]+$' "$out/mon-java-$form-$sched-$flag.log" | awk '{print $2}')
      bl=$(grep -m1 -E '^graphs_blocked: ' "$out/mon-java-$form-$sched-$flag.log" | awk '{print $2}')
      af=$(grep -m1 -o 'assertions: [0-9]*' "$out/mon-java-$form-$sched-$flag.log" | awk '{print $2}')
      printf 'monitor-java\t%s\t%s\t%s\t%s\t%s\t%s\n' "$a" "$it" "$bl" "${af:-0}" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
