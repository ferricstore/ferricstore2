#!/usr/bin/env bash
# The tests of some packages, their test programs side by side (ADR-070):
#
#   bash scripts/run-tests.sh -p wf-node
#   bash scripts/run-tests.sh --workspace --exclude wf-node
#
# `cargo test` runs one program after the other, and most of them wait more
# than they work. Here they are built once, as `cargo test --all-targets`
# builds them, and each then is a job of its own, and the doctests are one
# more. It fails when a program that was built did not run. WF_TEST_PROGRAMS
# sets how many run at once (4) and WF_TEST_THREADS how many tests each of
# them does (8).
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

if [[ $# -eq 0 ]]; then
    printf 'Usage: bash scripts/run-tests.sh PACKAGES (as cargo test names them)\n' >&2
    exit 2
fi

export RUSTUP_TOOLCHAIN=1.99.0
readonly programs="${WF_TEST_PROGRAMS:-4}"
export threads="${WF_TEST_THREADS:-8}"
logs="$(mktemp -d "${TMPDIR:-/tmp}/wf-run-tests.XXXXXX")"
trap 'rm -rf -- "$logs"' EXIT
trap 'exit 130' INT TERM

printf 'Building the tests\n'
if ! cargo test "$@" --all-targets --locked --no-run 2>"$logs/build"; then
    cat -- "$logs/build" >&2
    exit 1
fi

# A job for each program cargo says it built: the unit tests are one, since
# cargo names them by package and not by target.
built_jobs() {
    awk '/^ +Executable / {
        if ($2 == "unittests") { print "units"; next }
        name = $NF
        gsub(/^.*\/|-[0-9a-f]+\)$/, "", name)
        print ($2 ~ /benches\// ? "bench:" : "test:") name
    }' "$logs/build" | sort -u
    printf 'doctests\n'
}

# Those that take longest start first.
longest_first() {
    awk 'BEGIN { split("test:queue_node units test:histories test:state_store " \
            "test:registration_v2 test:process test:snapshot_recovery doctests", long, " ")
            for (at in long) rank[long[at]] = at }
        { print ($0 in rank ? rank[$0] : 99) "\t" $0 }' | sort -n | cut -f2
}

# One job, for xargs below: its packages are the script's own arguments. It
# prints how long it took, and of a failed one what failed.
run_job() {
    local job="$1" began="$SECONDS" log="$logs/run-$1" arguments
    shift
    case "$job" in
        units) arguments=(--lib --bins -- --test-threads "$threads") ;;
        doctests) arguments=(--doc) ;;
        # A bench takes no option of the test harness.
        bench:*) arguments=(--bench "${job#bench:}") ;;
        *) arguments=(--test "${job#test:}" -- --test-threads "$threads") ;;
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
export logs

failed=0
built_jobs | longest_first |
    xargs -P "$programs" -I '{}' bash -c 'run_job "$@"' run_job '{}' "$@" || failed=1

ran="$(cat -- "$logs"/run-* | grep -cE '^ +Running ' || true)"
built="$(grep -cE '^ +Executable ' "$logs/build" || true)"
if [[ "$ran" != "$built" ]]; then
    printf 'Built %s test programs and ran %s\n' "$built" "$ran" >&2
    failed=1
fi
if ((failed)); then
    exit 1
fi
printf 'Passed: %s tests in %s programs and the doctests\n' \
    "$(cat -- "$logs"/run-* | awk '/^test result: ok/ {sum += $4} END {print sum + 0}')" "$ran"
