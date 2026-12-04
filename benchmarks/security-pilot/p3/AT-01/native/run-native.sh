#!/usr/bin/env bash
# P3 AT-01 native test (shape copied from P3 AT-05's native runs).
# usage: run-native.sh <js-pin|js-fix|js-fixb> <label> [maven args]
# js-pin = git archive of java-sdk 779893c0 (StdioMcpTransport.java md5 630be412...);
# js-fix = js-pin + ../../AT-05/native/fix-close-waits-for-writer.patch, the UNBOUNDED barrier, rejected (StdioMcpTransport.java md5 aff2993f...);
# js-fixb = js-pin + fix-close-waits-for-writer-bounded.patch, the proposed fix (patch sha256 21167954..., StdioMcpTransport.java md5 a7763fd3...).
# Extra args go to Maven, e.g. -Dat01.pauseMs=700 (how long the test's client stops reading after closing stdin).
# Each tree has native/StdioExitTearsLineTests.java under mcp-test/src/test/java/io/modelcontextprotocol/modern/client/.
# Environment: N (directory holding the trees; the log goes to $N/<label>.log), M2_REPO (a Maven repository with
# java-sdk's dependencies, for offline builds), MAVEN_USER_HOME (the Maven wrapper's distribution), CORES (taskset CPU
# list; empty = no pinning).
d=$1; label=$2; shift 2
N=${N:?directory holding js-pin, js-fix, js-fixb}
cd "$N/$d" || exit 2
[ -n "${MAVEN_USER_HOME:-}" ] && export MAVEN_USER_HOME
REPO=(); [ -n "${M2_REPO:-}" ] && REPO=(-Dmaven.repo.local="$M2_REPO")
PIN=(); [ -n "${CORES:-}" ] && PIN=(taskset -c "$CORES")
nice "${PIN[@]}" ./mvnw -o -B "${REPO[@]}" -pl mcp-test -am \
  -Dspring-javaformat.skip=true -Dsurefire.failIfNoSpecifiedTests=false -Dtest=StdioExitTearsLineTests "$@" test \
  > "$N/$label.log" 2>&1 </dev/null
echo "EXIT $?" >> "$N/$label.log"
