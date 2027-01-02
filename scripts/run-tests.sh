#!/usr/bin/env bash
# The tests of some packages, their test programs side by side (ADR-070):
#
#   bash scripts/run-tests.sh -p wf-node
#   bash scripts/run-tests.sh --workspace --exclude wf-node
#
# `cargo test` runs one program after the other, and most of them wait more
# than they work. Here cargo builds them, as `cargo test --all-targets` does,
# and writes down how it would start each. Then they run side by side, as cargo
# would have started them, and the doctests are one job more. No cargo that
# builds runs beside them: on a Mac each takes the node's own program away and
# puts it back, and a test that starts it then finds none. It fails when a
# program that cargo built was not started, or when cargo named none.
# WF_TEST_PROGRAMS sets how many run at once (4) and WF_TEST_THREADS how many
# tests each of them does (8).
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

# What cargo starts in place of each program: it writes a script that starts the
# program with the directory and the variables it was given.
mkdir -- "$logs/starts"
cat >"$logs/record" <<'RECORD'
{
    export -p
    printf 'cd -- %q || exit\nexec' "$PWD"
    printf ' %q' "$@"
    printf ' "$@"\n'
} >"$WF_RUN_LOGS/starts/${1##*/}"
RECORD

printf 'Building the tests\n'
if ! cargo test "$@" --all-targets --locked --message-format=json-render-diagnostics \
    --config "target.'cfg(all())'.runner = ['bash', '$logs/record']" \
    >"$logs/artifacts" 2>"$logs/build"; then
    cat -- "$logs/build" >&2
    exit 1
fi

# The test programs among what cargo built, a line for each: what it is called
# and its file. A program that tests only use, such as the node itself, is none.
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
        if kind not in ("test", "bench"):
            if not artifact["profile"]["test"]:
                continue
            kind = "example" if kind == "example" else "unit"
        print(f"{kind}:{target['name']}", os.path.basename(artifact["executable"]), sep="\t")
PYTHON
if [[ ! -s "$logs/built" ]]; then
    printf 'cargo named no test program for: %s\n' "$*" >&2
    exit 1
fi
missing="$(cut -f2 "$logs/built" | while read -r file; do [[ -s "$logs/starts/$file" ]] || printf '%s\n' "$file"; done)"
if [[ -n "$missing" ]]; then
    printf 'Built and not started:\n%s\n' "$missing" >&2
    exit 1
fi

# Each program and the doctests, its name and its file with a space between;
# those that take longest start first.
jobs_in_order() {
    { cat -- "$logs/built"; printf 'doctests\tdoctests\n'; } |
        awk -F '\t' 'BEGIN { split("test:queue_node unit:wf_node test:histories test:state_store " \
                "test:registration_v2 test:process test:snapshot_recovery doctests", long, " ")
                for (at in long) rank[long[at]] = at }
            { print ($1 in rank ? rank[$1] : 99) "\t" $0 }' | sort -n | cut -f2- | tr '\t' ' '
}

# One job, for xargs below: a line of jobs_in_order, then the script's own
# arguments. It prints how long it took, and of a failed one what failed.
run_job() {
    local name="${1%% *}" file="${1##* }" began="$SECONDS" run
    local log="$WF_RUN_LOGS/run-$file"
    shift
    case "$name" in
        doctests) run=(cargo test "$@" --locked --doc) ;;
        # A bench takes no option of the test harness.
        bench:*) run=(bash "$WF_RUN_LOGS/starts/$file") ;;
        *) run=(bash "$WF_RUN_LOGS/starts/$file" --test-threads "$WF_RUN_THREADS") ;;
    esac
    if "${run[@]}" >"$log" 2>&1; then
        printf 'ok: %s, %s tests in %ss\n' "$name" \
            "$(awk '/^test result: ok/ {sum += $4} END {print sum + 0}' "$log")" "$((SECONDS - began))"
        return
    fi
    # What the test harness says of the failures comes last; a program that
    # broke off says nothing of them.
    printf 'FAILED: %s\n%s\n' "$name" \
        "$(if grep -q '^failures:' "$log"; then sed -n '/^failures:/,$p' "$log"; else tail -n 60 "$log"; fi)"
    return 1
}
export -f run_job

if ! jobs_in_order | xargs -P "$programs" -I '{}' bash -c 'run_job "$@"' run_job '{}' "$@"; then
    exit 1
fi
printf 'Passed: %s tests in %s programs and the doctests\n' \
    "$(cat -- "$logs"/run-* | awk '/^test result: ok/ {sum += $4} END {print sum + 0}')" \
    "$(wc -l <"$logs/built" | tr -d ' ')"
