#!/usr/bin/env bash
# Native confirmation: 3 runs of test_session_close_inflight on each tree (pin, patched).
# Usage: native-runs.sh <dir>   where <dir> holds two rust-sdk checkouts at 2d777864: rust-sdk-2d777864 (as is)
# and rust-sdk-2d777864-fix (with fix-close-waits-for-worker.patch applied), each with
# test_session_close_inflight.rs added as a [[test]] of crates/rmcp.
D=${1:?dir holding the two rust-sdk trees}
export PATH=$HOME/.cargo/bin:$PATH
for t in rust-sdk-2d777864 rust-sdk-2d777864-fix; do
  for i in 1 2 3; do
    echo "== $t run $i $(date +%T)"
    (cd "$D/$t" && nice cargo test --offline -j 4 -p rmcp --features server,transport-streamable-http-server --test test_session_close_inflight -- --nocapture 2>&1 | grep -E "trials=|test result|panicked|of 20 trials|error" )
  done
done
echo DONE
