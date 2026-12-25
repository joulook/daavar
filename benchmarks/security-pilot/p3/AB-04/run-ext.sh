#!/usr/bin/env bash
# Split of the violation count and second client (README, "Split and second client"). JMC as run-java.sh (a5417bac,
# must, p2p); build with ./run-java.sh build.
# usage: run-ext.sh run <outdir> <args>...   # one run per argument string, one after another
#        run-ext.sh table <outdir>           # <outdir>/ext-runs.tsv, ext-tally.tsv, ext-split.tsv from the logs
# Environment: JMCDIR, OUT (as run-java.sh), HEAP (default 32g), LIMIT (seconds per run, default 3600).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../../.." && pwd)"
JMCDIR="${JMCDIR:-$ROOT/jmc}"
OUT="${OUT:-$ROOT/../classes-ab04}"
cmd=$1; d=$2; shift 2
case "$cmd" in
  run)
    mkdir -p "$d"; CP="$(cat "$JMCDIR/cp.txt")"
    for a in "$@"; do
      n=ext-${a//,/-}
      nice java -Xss4m -Xmx"${HEAP:-32g}" -cp "$OUT:$CP" org.mpi_sws.jmc.mp.cli.MpLauncher count \
        --program "bench.p3.ab04.At04:$a" --model p2p --strategy must --iterations 0 --seed 0 \
        --timeout "${LIMIT:-3600}" --report-dir "$d/rep-$n" --wipe-report-dir --assertions-as-err \
        </dev/null > "$d/$n.log" 2>&1
      echo "exit=$?" >> "$d/$n.log"
    done ;;
  table)
    runs=$d/ext-runs.tsv; tl=$d/ext-tally.tsv; sp=$d/ext-split.tsv
    printf 'args\titerations\tblocked\ttally_lines\tstop_reason\twall_ms\texit\n' > "$runs"
    printf 'args\tstop_reason\texecutions\ttally\n' > "$tl"
    # Executions by the kinds of violating writes they contain. later: LATE mode's undivided kind (any event).
    printf 'args\tstop_reason\texecutions\tviolating\ttask\ttask_only\tevent\ta_only\tb_only\tc_only\ta_b\ta_c\tb_c\ta_b_c\tac_only\tac_b\tlater\tkeep_checked_after\tkeep_miss_after\tkeep_miss\n' > "$sp"
    for f in "$d"/ext-*.log; do
      a=$(basename "$f" .log); a=${a#ext-}; a=${a//-/,}
      g() { grep -m1 -E "^$1" "$f" | awk '{print $2}'; }
      sr=$(g 'stop_reason: '); lines=$(grep -c '^AB04-TALLY ' "$f")
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$a" "$(g 'iterations: [0-9]+$')" "$(g 'graphs_blocked: ')" "$lines" \
        "${sr:-none}" "$(g 'wall_ms: ')" "$(grep -m1 '^exit=' "$f" | cut -d= -f2)" >> "$runs"
      [ "$sr" = exhausted ] || continue   # not finished: listed in ext-runs.tsv only, no partial counts
      grep '^AB04-TALLY ' "$f" | cut -d' ' -f2- | sort | uniq -c \
        | awk -v a="$a" -v s="${sr:-none}" '{n = $1; $1 = ""; sub(/^ /, ""); print a "\t" s "\t" n "\t" $0}' >> "$tl"
    done
    awk -F'\t' -v OFS='\t' 'function out() {if (p != "") print p, sr, N, V+0, T+0, TO+0, E+0, K["a"]+0, K["b"]+0, K["c"]+0,
          K["ab"]+0, K["ac"]+0, K["bc"]+0, K["abc"]+0, K["x"]+0, K["xb"]+0, L+0, KA, KM, KX}
      FNR == 1 {next}
      $1 != p {out(); p = $1; sr = $2; N = V = T = TO = E = L = 0; KA = KM = KX = "NA"; split("", K)}
      {split("", v); m = split($4, kv, " "); for (i = 1; i <= m; i++) {split(kv[i], q, "="); v[q[1]] = q[2]}
       ev = (v["a"] > 0 ? "a" : "") (v["ac"] > 0 ? "x" : "") (v["b"] > 0 ? "b" : "") (v["c"] > 0 ? "c" : "")
       e = (ev != "" || v["later"] > 0); N += $3; if (e || v["task"] > 0) V += $3; if (v["task"] > 0) T += $3
       if (v["task"] > 0 && !e) TO += $3; if (e) E += $3; if (ev != "") K[ev] += $3; if (v["later"] > 0) L += $3
       if ("keep_miss" in v) {KX += 0; if (v["keep_miss"] > 0) KX += $3}
       if ("keep_after" in v) {KA += 0; KM += 0; if (v["keep_after"] > 0) KA += $3; if (v["keep_miss_after"] > 0) KM += $3}}
      END {out()}' "$tl" >> "$sp" ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
