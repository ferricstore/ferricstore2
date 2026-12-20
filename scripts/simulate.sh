#!/usr/bin/env bash
# Runs the simulation of replicated groups (ADR-041) on a seeded Tokio.
#
# A Tokio watch channel parks each task that waits on it in a slot drawn at
# random, so only a runtime whose random choices are seeded wakes tasks in
# an order a seed repeats. Tokio takes a seed only when built with
# `--cfg tokio_unstable`; this builds the simulation's test target so, in
# its own target directory, and changes no other build. Arguments go to
# the test binary's filter, e.g. `bash scripts/simulate.sh the_same_seed`.
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

# Cargo's encoded form takes precedence over RUSTFLAGS and would drop the
# flag; the simulation's guard test fails a run whose build lost it.
unset CARGO_ENCODED_RUSTFLAGS
RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }--cfg tokio_unstable" \
    WF_SIMULATION_SCRIPT=1 \
    CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$repo_root/target}/simulation" \
    cargo test --locked -p wf-consensus --test simulation -- "$@"
