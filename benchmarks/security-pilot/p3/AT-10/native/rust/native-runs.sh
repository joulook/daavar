#!/usr/bin/env bash
# P3 AT-10 a2a-rs native runs. Usage: native-runs.sh <dir with the pin tarball, test, patch> <pin|fix> <tag>
# Unpacks a2a-rs 7b6de5d (git archive) into <dir>/<pin|fix>, inserts the test into handler.rs's `mod tests` (and for
# fix applies the patch), runs it offline (20 trials inside the test).
set -uo pipefail
export PATH=$HOME/.cargo/bin:$PATH
D=$1; V=$2; T=$3
W=$D/$V
if [ ! -d "$W" ]; then
  mkdir -p "$W" && tar -xzf "$D/at10-a2a-rs-7b6de5d.tgz" -C "$W" --strip-components=1
  [ "$V" = fix ] && (cd "$W" && patch -p1 < "$D/fix-push-admission.patch")
  python3 "$D/insert_test.py" "$W" "$D/at10_test.rs"
fi
PIN=(); [ -n "${CORES:-}" ] && PIN=(taskset -c "$CORES")   # CORES: taskset CPU list; empty = no pinning
cd "$W" && CARGO_TARGET_DIR=$D/target-$V nice "${PIN[@]}" cargo test --offline -j 4 -p a2a-server-lf --lib at10_ \
  -- --nocapture --test-threads=1 > "$D/$V-$T.log" 2>&1
echo "exit=$? $V $T"; grep -E "AT10 trials|test result|error(\[|:)" "$D/$V-$T.log" | head -20
