#!/usr/bin/env bash
# P3 AT-10: the run.sh cells of one OPTS, as independent jobs in 4 lanes (THREADS per job, default 4).
# LANES: four space-separated taskset CPU lists, one per lane (empty = no pinning).
# Usage: ./campaign.sh [OPTS]  -> out/<OPTS>/ (same file names as run.sh). From benchmarks/security-pilot/p3/AT-10.
set -u
OPTS=${1:-k2}; B=port-rust/target/release/tf_p3_at10; J=${J:-../../../../traceforge/target/release/conf-join}
O=out/$OPTS; mkdir -p "$O"; TH=${THREADS:-4}
jobs=()
jobs+=("export spec spec $O/spec.jsonl")
for p in rs rsfix rsprobe java javafix javafixa; do jobs+=("export impl $p $O/$p.jsonl"); done
for p in spec rs rsfix rsprobe java javafix javafixa java,handoff javafix,handoff javafixa,handoff; do
  for v in "" ",excan"; do jobs+=("count mon $p$v $O/mon-${p/,/-}${v/,/-}.out"); done
done
for v in "" ",excan"; do jobs+=("count monadmit rsfix$v $O/mon-rsfix-admit${v/,/-}.out"); done
for p in rs rsfix java javafix javafixa; do for v in "" ",excan"; do jobs+=("count mons $p$v $O/mons-$p${v/,/-}.out"); done; done
run() {  # lane cores job...
  local cores=$1; shift; local pin=(); [ -n "$cores" ] && pin=(taskset -c "$cores")
  for j in "$@"; do
    set -- $j
    case $1 in
      export) side=$2; p=$3; f=$4
        /usr/bin/time -f "%e s %M KB" nice "${pin[@]}" $B export $side --threads $TH --out $f --program p3-at10 --size "$OPTS" --model fifo -- "$p,$OPTS" > ${f%.jsonl}.export.log 2>&1 ;;
      count) kind=$2; pv=$3; f=$4; p=${pv%%,*}; rest=${pv#$p}
        case $kind in mon) a="$p,mon$rest";; monadmit) a="$p,mon,admit$rest";; mons) a="$p,mons$rest";; esac
        /usr/bin/time -f "%e s %M KB" nice "${pin[@]}" $B count impl --threads $TH --model causal --assertions-as-err -- "$a,$OPTS" > $f 2>&1 ;;
    esac
  done
}
n=${#jobs[@]}; read -r -a lanes <<<"${LANES:-}"
for l in 0 1 2 3; do
  sel=(); for ((i=l; i<n; i+=4)); do sel+=("${jobs[$i]}"); done
  run "${lanes[$l]:-}" "${sel[@]}" &
done
wait
for p in rs rsfix rsprobe java javafix javafixa; do nice $J --decide $O/spec.jsonl $O/$p.jsonl > $O/join-$p.out 2>&1; done
for f in $O/*.out; do echo "$(basename $f): $(grep -E '^(execs|assertions|verdict|uncovered):' $f | tr '\n' ' ')"; done
md5sum $O/*.jsonl
