#!/usr/bin/env bash
# A long run of the simulation of replicated groups (ADR-041, step 4): both
# scenarios on many more seeds than the gate tries, a seed at a time on
# each of the host's CPUs (WF_SIMULATION_THREADS sets how many). A run that
# breaks prints its seed, what broke, whether a second run of the seed ran
# the same history, and the command that runs that seed alone, which also
# prints its history:
#
#   bash scripts/simulate-seeds.sh 1000..3000   # seeds 1000 to 2999
#   bash scripts/simulate-seeds.sh 1234         # seed 1234, with its history
set -euo pipefail

seeds="${1:-}"
if [[ ! "$seeds" =~ ^[0-9]+(\.\.[0-9]+)?$ ]]; then
    echo "usage: bash scripts/simulate-seeds.sh FIRST..END | SEED" >&2
    exit 2
fi

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
WF_SIMULATION_SEEDS="$seeds" exec bash "$repo_root/scripts/simulate.sh" \
    --ignored --exact --nocapture \
    scenarios::long_runs::the_scenarios_hold_over_every_seed_of_a_long_run
