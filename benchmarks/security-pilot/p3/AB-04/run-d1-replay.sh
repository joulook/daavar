#!/usr/bin/env bash
# Replay of the earlier A2A stream-revocation model "D1 Model B" (one Rust file, secconc-main.rs, md5 6a18b7c3...) at
# TraceForge 9296694 (Daavar e1c755e's pin). usage: run-d1-replay.sh <secconc-main.rs> <traceforge checkout> <workdir>
# Outputs (tails) in results/d1-replay/.
set -euo pipefail
src=$1; tf=$2; w=$3
mkdir -p "$w/src" "$w/out"; cp "$src" "$w/src/main.rs"; cp "$tf/Cargo.lock" "$w/"
cat > "$w/Cargo.toml" <<TOML
[package]
name = "secconc"
version = "0.1.0"
edition = "2021"

[dependencies]
traceforge = { path = "$tf/traceforge" }

[workspace]
TOML
(cd "$w" && cargo build --release --offline -j 2)
for d in seq race fixed toctou; do
  (cd "$w" && nice ./target/release/secconc b "$d" count > "out/count-b-$d.out" 2>&1; echo "exit=$?" >> "out/count-b-$d.out")
done
