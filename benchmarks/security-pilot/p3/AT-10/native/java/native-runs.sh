#!/usr/bin/env bash
# P3 AT-10 a2a-java native runs. Usage: native-runs.sh <dir with the pin tarball, test, patch> <pin|fix> <tag>
# -Pold_jdk_support: the JDK used was 21.0.13, outside the profile's (17, 21] activation; its error-prone 2.42.0 and
# NullAway 0.12.10 are the cached ones (compile-time checkers only).
# Only server-common is built from the pin (it holds every class on the cancel and event path: DRH, MEBP, TM, EQ,
# EC, AE, RA); its sibling modules come from locally cached 1.5.2.Final-SNAPSHOT jars (2026-11-22), because their
# own test dependencies and spec-grpc's protobuf plugin are not available offline.
# Unpacks a2a-java 369ee867 (git archive) into <dir>/<pin|fix>, adds the test (and for fix the patch), runs it offline.
set -uo pipefail
D=$1; V=$2; T=$3
W=$D/$V
if [ ! -d "$W" ]; then
  mkdir -p "$W" && tar -xzf "$D/at10-a2a-java-369ee867.tgz" -C "$W" --strip-components=1
  cp "$D/CancelLateArtifactPushTest.java" "$D/CancelNotCancelableYetCanceledTest.java" "$W/server-common/src/test/java/org/a2aproject/sdk/server/requesthandlers/"
  [ "$V" = fix ] && (cd "$W" && patch -p1 < "$D/fix-artifact-after-final.patch")
fi
PIN=(); [ -n "${CORES:-}" ] && PIN=(taskset -c "$CORES")   # CORES: taskset CPU list; empty = no pinning
cd "$W" && nice "${PIN[@]}" mvn -o -B -Pold_jdk_support -pl server-common -Dtest='CancelLateArtifactPushTest,CancelNotCancelableYetCanceledTest' \
  -Dsurefire.failIfNoSpecifiedTests=false -Dspotless.check.skip=true -Dcheckstyle.skip -DskipITs test > "$D/$V-$T.log" 2>&1
echo "exit=$? $V $T"; grep -E "AT10 pushes|AT10X|Tests run:|BUILD|ERROR\]" "$D/$V-$T.log" | head -20
