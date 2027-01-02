#!/usr/bin/env bash
# The tests of some packages, their test programs side by side (ADR-070):
#
#   bash scripts/run-tests.sh -p wf-node
#   bash scripts/run-tests.sh --workspace --exclude wf-node
#
# `cargo test` runs one program after the other, and most of them wait more
# than they work. Here they are built once, as `cargo test --all-targets`
# builds them, and each then is a job of its own, and the doctests are one
# more. It fails when one that cargo built did not run, or when cargo named
# none. WF_TEST_PROGRAMS sets how many run at once (4) and WF_TEST_THREADS how
# many tests each of them does (8).
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

if [[ $# -eq 0 ]]; then
    printf 'Usage: bash scripts/run-tests.sh PACKAGES (as cargo test names them)\n' >&2
    exit 2
fi

export RUSTUP_TOOLCHAIN=1.99.0
# What cargo says is read below, so it says it plainly, whatever its caller set.
export CARGO_TERM_COLOR=never CARGO_TERM_QUIET=false CARGO_TERM_VERBOSE=false
readonly programs="${WF_TEST_PROGRAMS:-4}"
export WF_RUN_THREADS="${WF_TEST_THREADS:-8}"
WF_RUN_LOGS="$(mktemp -d "${TMPDIR:-/tmp}/wf-run-tests.XXXXXX")"
export WF_RUN_LOGS
readonly logs="$WF_RUN_LOGS"
trap 'rm -rf -- "$logs"' EXIT
trap 'exit 130' INT TERM

printf 'Building the tests\n'
if ! cargo test "$@" --all-targets --locked --no-run --message-format=json-render-diagnostics \
    >"$logs/artifacts" 2>"$logs/build"; then
    cat -- "$logs/build" >&2
    exit 1
fi

# The test programs among what cargo built, a line for each: its job and its
# file. The unit tests are one job, since cargo runs them by package and not
# by name. A program that tests only use, such as the node itself, is none.
python3 -B -I - "$logs/artifacts" >"$logs/built" <<'PYTHON'
import json
import os
import sys

with open(sys.argv[1], encoding="utf-8") as lines:
    for line in lines:
        artifact = json.loads(line)
        if artifact.get("reason") != "compiler-artifact" or not artifact.get("executable"):
            continue
        target = artifact["target"]
        kind = target["kind"][0]
        if kind in ("test", "bench"):
            job = f"{kind}:{target['name']}"
        elif not artifact["profile"]["test"]:
            continue
        else:
            job = f"example:{target['name']}" if kind == "example" else "units"
        print(job, os.path.basename(artifact["executable"]), sep="\t")
PYTHON
if [[ ! -s "$logs/built" ]]; then
    printf 'cargo named no test program for: %s\n' "$*" >&2
    exit 1
fi

# Each job once; those that take longest start first.
jobs_in_order() {
    { cut -f1 "$logs/built"; printf 'doctests\n'; } | sort -u |
        awk 'BEGIN { split("test:queue_node units test:histories test:state_store " \
                "test:registration_v2 test:process test:snapshot_recovery doctests", long, " ")
                for (at in long) rank[long[at]] = at }
            { print ($0 in rank ? rank[$0] : 99) "\t" $0 }' | sort -n | cut -f2
}

# One job, for xargs below: its packages are the script's own arguments. It
# prints how long it took, and of a failed one what failed.
run_job() {
    local job="$1" began="$SECONDS" log="$WF_RUN_LOGS/run-$1" arguments
    shift
    case "$job" in
        units) arguments=(--lib --bins -- --test-threads "$WF_RUN_THREADS") ;;
        doctests) arguments=(--doc) ;;
        # A bench takes no option of the test harness.
        bench:*) arguments=(--bench "${job#*:}") ;;
        *) arguments=("--${job%%:*}" "${job#*:}" -- --test-threads "$WF_RUN_THREADS") ;;
    esac
    if cargo test "$@" --locked --no-fail-fast "${arguments[@]}" >"$log" 2>&1; then
        printf 'ok: %s, %s tests in %ss\n' "$job" \
            "$(awk '/^test result: ok/ {sum += $4} END {print sum + 0}' "$log")" "$((SECONDS - began))"
        return
    fi
    # What the test harness says of the failures comes last; a program that
    # broke off says nothing of them.
    printf 'FAILED: %s\n%s\n' "$job" \
        "$(if grep -q '^failures:' "$log"; then sed -n '/^failures:/,$p' "$log"; else tail -n 60 "$log"; fi)"
    return 1
}
export -f run_job

failed=0
jobs_in_order |
    xargs -P "$programs" -I '{}' bash -c 'run_job "$@"' run_job '{}' "$@" || failed=1

# Each that was built, by its file, must be among those cargo says it ran.
cat -- "$logs"/run-* | sed -n 's/^ *Running .*[/(]\([^/()]*\))$/\1/p' | sort -u >"$logs/ran"
missing="$(cut -f2 "$logs/built" | sort -u | comm -23 - "$logs/ran")"
if [[ -n "$missing" ]]; then
    printf 'Built and not run:\n%s\n' "$missing" >&2
    failed=1
fi
if ((failed)); then
    exit 1
fi
printf 'Passed: %s tests in %s programs and the doctests\n' \
    "$(cat -- "$logs"/run-* | awk '/^test result: ok/ {sum += $4} END {print sum + 0}')" \
    "$(cut -f2 "$logs/built" | sort -u | wc -l | tr -d ' ')"
