#!/usr/bin/env bash
# Builds a PGO-optimized ferricstore2 release binary for a native target:
# 1. Build an instrumented binary (-Cprofile-generate) in a separate target dir.
# 2. Run scripts/pgo-train.py to collect .profraw profiles.
# 3. Merge with rustc's matching llvm-profdata and build the final binary
#    (-Cprofile-use) into the standard target/<target>/release/ferricstore2 path.
# 4. Run the same work against the final binary: it is the one released.
#
# Usage: bash scripts/build-release-pgo.sh <target-triple> [profdata-out]
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: bash scripts/build-release-pgo.sh <target-triple> [profdata-out]" >&2
  exit 2
fi

target=$1
profdata_out=${2:-}
repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

host="$(rustc -vV | sed -n 's/^host: //p')"
sysroot="$(rustc --print sysroot)"
profdata_bin="$sysroot/lib/rustlib/$host/bin/llvm-profdata"
if [[ ! -x "$profdata_bin" ]]; then
  echo "missing $profdata_bin; install with: rustup component add llvm-tools" >&2
  exit 1
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
profraw_dir="$work/profraw"
merged="$work/merged.profdata"
gen_target="$work/target-pgo-gen"

echo "== PGO step 1/4: building instrumented binary ($target) =="
CARGO_TARGET_DIR="$gen_target" \
RUSTFLAGS="-Cprofile-generate=$profraw_dir" \
  cargo build --release --locked --bin ferricstore2 --target "$target"

echo "== PGO step 2/4: training instrumented binary =="
python3 -B scripts/pgo-train.py \
  "$gen_target/$target/release/ferricstore2" \
  "$profraw_dir"

"$profdata_bin" merge -o "$merged" "$profraw_dir"/*.profraw
if [[ -n "$profdata_out" ]]; then
  mkdir -p "$(dirname -- "$profdata_out")"
  cp "$merged" "$profdata_out"
fi

echo "== PGO step 3/4: building PGO-optimized binary ($target) =="
RUSTFLAGS="-Cprofile-use=$merged" \
  cargo build --release --locked --bin ferricstore2 --target "$target"

echo "== PGO step 4/4: checking the PGO-optimized binary =="
python3 -B scripts/pgo-train.py "target/$target/release/ferricstore2"
