#!/usr/bin/env bash
# A long run of the simulation of replicated groups (ADR-041, step 4): its
# scenarios on many more seeds than the gate tries, a seed at a time on
# each of the host's CPUs (WF_SIMULATION_THREADS sets how many). A run that
# breaks prints its seed, what broke, whether a second run of the seed ran
# the same history, and the command that runs that seed alone, which also
# prints its history:
#
#   bash scripts/simulate-seeds.sh 1000..3000   # seeds 1000 to 2999
#   bash scripts/simulate-seeds.sh 1234         # seed 1234, with its history
#
# Several jobs can share the seeds out (ADR-070): SHARE/OF names this one's
# share, and the shares together are all the seeds, each once:
#
#   bash scripts/simulate-seeds.sh 1000..3000 2/4   # seeds 1500 to 1999
set -euo pipefail

seeds="${1:-}"
share="${2:-1/1}"
if [[ ! "$seeds" =~ ^[0-9]{1,15}(\.\.[0-9]{1,15})?$ ||
    ! "$share" =~ ^([1-9][0-9]{0,2})/([1-9][0-9]{0,2})$ ]] ||
    (( ${share%/*} > ${share#*/} )); then
    echo "usage: bash scripts/simulate-seeds.sh FIRST..END | SEED [SHARE/OF]" >&2
    exit 2
fi
first=$(( 10#${seeds%..*} ))
end=$(( first + 1 ))
if [[ "$seeds" == *..* ]]; then
    end=$(( 10#${seeds#*..} ))
fi
if (( first >= end )); then
    echo "no seed is in $seeds: the second number is the one after the last" >&2
    exit 2
fi
if [[ "$share" != 1/1 && "$seeds" == *..* ]]; then
    low=$(( first + (end - first) * (${share%/*} - 1) / ${share#*/} ))
    high=$(( first + (end - first) * ${share%/*} / ${share#*/} ))
    seeds="$low..$high"
    (( low < high )) || seeds=''
elif (( ${share%/*} > 1 )); then
    seeds=''
fi
if [[ -z "$seeds" ]]; then
    echo "no seed is left for share $share"
    exit 0
fi

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
WF_SIMULATION_SEEDS="$seeds" exec bash "$repo_root/scripts/simulate.sh" \
    --ignored --exact --nocapture \
    scenarios::long_runs::the_scenarios_hold_over_every_seed_of_a_long_run
