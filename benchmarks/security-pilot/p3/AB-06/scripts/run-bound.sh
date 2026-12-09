#!/usr/bin/env bash
# AB-06, the reply wait of a2aproject/a2a-rs#620 (port forms `wait`: 5b1c23e, the wait without bound; `bounded`: the
# wait bounded by the grace): monitor runs (P4 with `mon`, the strengthening with `term`), the runs with the
# assertions off (blocked executions) and the shape of their blocked words (blocked-shape.py), exports, the joins
# of both forms against `spec`, `specfix` and `specfix-rcv`, the waiting-answer shape of the `bounded` words that
# `specfix-rcv` lacks (waiting-answer.py) and the classification of all of them (delayed-error.py), the two
# mutants of `bounded` (m1: the deadline never fires; m2: the wait
# admits at the deadline instead of refusing), built from a patched copy under <outdir>/mutants, and the check that
# the other forms are unchanged. Same shape as run-specfix.sh.
# Usage: run-bound.sh <outdir>   (from benchmarks/security-pilot/p3/AB-06/rust, after
# `cargo build --release --offline -j 2`; `J` overrides the path of conf-join)
set -uo pipefail
out=${1:?outdir}
mkdir -p "$out"
B=$(pwd)/target/release/tf_secp3_ab06
TF=$(cd ../../../../../traceforge && pwd)
J=${J:-$TF/target/release/conf-join}
tsv=$out/bound.tsv
printf 'kind\targs\texecs\tblocked\tassert_fail\twords\tuncovered\tverdict\twall_ms\texit\n' > "$tsv"
ms() { date +%s%3N; }
cnt() { # kind bin args [--assertions-as-err]
  local log=$out/$1-$3.log t=$(ms)
  nice "$2" count impl ${4:-} -- "$3" > "$log" 2>&1; local rc=$?
  local ex=$(grep -m1 -o 'execs=[0-9]*' "$log" | cut -d= -f2)
  local bl=$(grep -m1 -o 'blocked=[0-9]*' "$log" | cut -d= -f2)
  local af=$(grep -m1 -o 'assertions: [0-9]*' "$log" | awk '{print $2}')
  printf '%s\t%s\t%s\t%s\t%s\t\t\t\t%s\t%s\n' "$1" "$3" "$ex" "$bl" "${af:-0}" $(( $(ms) - t )) $rc >> "$tsv"
}
exp() { # side args file
  local t=$(ms); nice "$B" export "$1" --out "$out/$3" --program secp3-ab06 --size "${2#*,}" -- "$2" \
    > "$out/$3.export.log" 2>&1; local rc=$?
  local wd=$(grep -m1 -o 'exported: [0-9]*' "$out/$3.export.log" | awk '{print $2}')
  printf 'export-%s\t%s\t\t\t\t%s\t\t\t%s\t%s\n' "$1" "$2" "$wd" $(( $(ms) - t )) $rc >> "$tsv"
}
join1() { # reference impl tag
  local t=$(ms); nice "$J" --decide "$1" "$2" > "$out/$3.out" 2>&1; local rc=$?
  local unc=$(grep -m1 -E '^uncovered: ' "$out/$3.out" | awk '{print $2}')
  local ver=$(grep -m1 -E '^verdict: ' "$out/$3.out" | cut -d' ' -f2-)
  printf 'join\t%s\t\t\t\t\t%s\t%s\t%s\t%s\n' "$3" "$unc" "$ver" $(( $(ms) - t )) $rc >> "$tsv"
}
shapes=$out/bound-shapes.txt
: > "$shapes"
for sched in seq conc; do
  for form in wait bounded; do
    for flag in mon term; do cnt monitor "$B" "$form,$sched,$flag" --assertions-as-err; done
    cnt plain "$B" "$form,$sched"
    exp impl "$form,$sched" "rs-$form-$sched.jsonl"
    { echo "== $form,$sched"; python3 ../scripts/blocked-shape.py "$out/rs-$form-$sched.jsonl"; } >> "$shapes" 2>&1
  done
  for ref in spec specfix specfix-rcv; do
    exp spec "$ref,$sched" "$ref-$sched.jsonl"
    for form in wait bounded; do
      join1 "$out/$ref-$sched.jsonl" "$out/rs-$form-$sched.jsonl" "rs-$form-vs-$ref-$sched"
    done
  done
  # the other forms: same number of words as before the new forms
  for form in sdk fixed; do exp impl "$form,$sched" "rs-$form-$sched.jsonl"; done
done
for a in sdk,conc,mon fixed,conc,mon fixed,seq,mon spec,conc,mon; do cnt monitor "$B" "$a" --assertions-as-err; done
{ echo "== waiting-answer: bounded,conc vs specfix-rcv"
  python3 ../scripts/waiting-answer.py "$out/rs-bounded-vs-specfix-rcv-conc.out" "$out/rs-bounded-conc.jsonl"; } >> "$shapes" 2>&1
for sched in seq conc; do
  for form in wait bounded; do
    { echo "== delayed-error: $form,$sched vs specfix-rcv"
      python3 ../scripts/delayed-error.py "$out/rs-$form-vs-specfix-rcv-$sched.out"; } >> "$shapes" 2>&1
  done
done
# the mutants of `bounded`: a patched copy of the sources, built under $out/mutants (never in the tree)
mutant() { # name sed-args...
  local name=$1; shift
  local d=$out/mutants/$name
  rm -rf "$d"; mkdir -p "$d"
  cp -r Cargo.toml src "$d/"
  if [ -f Cargo.lock ]; then cp Cargo.lock "$d/"; else cp "$TF/Cargo.lock" "$d/"; fi
  sed -i "s#path = \"[^\"]*traceforge/traceforge\"#path = \"$TF/traceforge\"#" "$d/Cargo.toml"
  sed -i "$@" "$d/src/port.rs"
  { echo "== mutant $name"; diff -u src/port.rs "$d/src/port.rs"; } >> "$shapes"
  (cd "$d" && CARGO_TARGET_DIR=$out/mutants/target nice cargo build --release --offline -j 2 > "$d/build.log" 2>&1) \
    || { echo "mutant $name: build failed" >> "$shapes"; return; }
  cp "$out/mutants/target/release/tf_secp3_ab06" "$d/bin"
  for sched in seq conc; do
    cnt "mutant-$name" "$d/bin" "bounded,$sched,mon" --assertions-as-err
    cnt "mutant-$name" "$d/bin" "bounded,$sched"
  done
}
mutant m1 -e '/e.deadline_sent = true;/d' -e '/arm(req);/d'
mutant m2 -e 's/WTurn::Published if e.expired => Ret::Refuse,/WTurn::Published if e.expired => Ret::Pass,/' \
  -e '/Tk::Deadline => {/,/release(/ s/release(&mut waiter, false);/release(\&mut waiter, true);/'
