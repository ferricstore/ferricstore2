#!/usr/bin/env bash
# Runs long histories of real groups (ADR-045) on a release build: each run
# starts three members of the node, runs its clients and faults for
# WF_HISTORY_SECONDS (300 unless set) and checks the history; there are
# WF_HISTORY_RUNS runs (1 unless set), each on the seed after the last,
# from WF_HISTORY_SEED (the clock unless set). A failed run keeps its
# directory, which the failure names: each member's log and history.txt.
# Arguments go to the test binary.
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

cargo test --locked --release -p wf-node --test histories -- \
    --ignored --nocapture histories_hold_over_long_runs "$@"
