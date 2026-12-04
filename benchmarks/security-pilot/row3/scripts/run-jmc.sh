#!/usr/bin/env bash
# Row 3, JMC side: a2a-java port exports (assertions off) and monitor runs (assertions on,
# --assertions-as-err) under `must`, model P2P. Usage: run-jmc.sh <outdir>
# Run from benchmarks/security-pilot/row3/java after `javac -d out -cp $(cat ../../../../jmc/cp.txt) bench/sec_row3/Row3.java`.
# Writes <outdir>/jmc.tsv and the files; the joins against the Rust spec run with TraceForge's conf-join (join-jmc.sh).
set -uo pipefail
out=${1:?outdir}
mkdir -p "$out"
CP=$(pwd)/out:$(cat ../../../../jmc/cp.txt)
L="java -Xss4m -cp $CP org.mpi_sws.jmc.mp.cli.MpLauncher"
tsv=$out/jmc.tsv
[ -f "$tsv" ] || printf 'kind\targs\titerations\tblocked\tassert_fail\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
for cfg in obs rev; do
  for sched in seq conc; do
    for form in fixed toctou race nocheck; do
      a=$form,$cfg,$sched
      t=$(ms); nice $L export --program "bench.sec_row3.Row3:$a" --strategy must --iterations 0 --seed 0 \
        --report-dir "$out/rep-exp-$form-$cfg-$sched" --out "$out/java-$form-$cfg-$sched.jsonl" </dev/null \
        > "$out/java-$form-$cfg-$sched.export.log" 2>&1; rc=$?
      it=$(grep -m1 -E '^iterations: [0-9]+$' "$out/java-$form-$cfg-$sched.export.log" | awk '{print $2}')
      bl=$(grep -m1 -E '^graphs_blocked: ' "$out/java-$form-$cfg-$sched.export.log" | awk '{print $2}')
      printf 'export-java\t%s\t%s\t%s\t\t%s\t%s\n' "$a" "$it" "$bl" $(( $(ms) - t )) $rc >> "$tsv"
      a=$form,$cfg,$sched,mon
      t=$(ms); nice $L count --program "bench.sec_row3.Row3:$a" --strategy must --iterations 0 --seed 0 \
        --report-dir "$out/rep-mon-$form-$cfg-$sched" --assertions-as-err </dev/null \
        > "$out/mon-java-$form-$cfg-$sched.log" 2>&1; rc=$?
      it=$(grep -m1 -E '^iterations: [0-9]+$' "$out/mon-java-$form-$cfg-$sched.log" | awk '{print $2}')
      bl=$(grep -m1 -E '^graphs_blocked: ' "$out/mon-java-$form-$cfg-$sched.log" | awk '{print $2}')
      af=$(grep -m1 -o 'assertions: [0-9]*' "$out/mon-java-$form-$cfg-$sched.log" | awk '{print $2}')
      printf 'monitor-java\t%s\t%s\t%s\t%s\t%s\t%s\n' "$a" "$it" "$bl" "${af:-0}" $(( $(ms) - t )) $rc >> "$tsv"
    done
  done
done
