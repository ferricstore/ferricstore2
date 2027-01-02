#!/usr/bin/env bash
# Every test of the workspace on one's own machine, in about the time of its
# slowest program (ADR-070):
#
#   bash scripts/test-local.sh                # the whole workspace
#   bash scripts/test-local.sh -p wf-node     # these packages
#
# As scripts/run-tests.sh runs them, but what the tests write goes to a disk
# in memory: on a Mac a forced write takes milliseconds, and some tests make
# thousands. So it says nothing about a real disk, and it is not the gate: CI
# runs the same tests on real ones. Nothing of it is left on the real disk.
# WF_TEST_MEMORY_GIB sets the size of the disk on a Mac (4); on Linux it is
# /dev/shm.
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
readonly gib="${WF_TEST_MEMORY_GIB:-4}"

device=''
disk=''
clean_up() {
    if [[ -n "$device" ]]; then
        hdiutil detach -quiet "$device" || hdiutil detach -quiet -force "$device" || true
    elif [[ -n "$disk" ]]; then
        rm -rf -- "$disk"
    fi
}
trap clean_up EXIT
trap 'exit 130' INT TERM

case "$(uname -s)" in
    Darwin)
        device="$(hdiutil attach -nomount "ram://$((gib * 2097152))" | awk '{print $1}')"
        volume="wf-tests-$$"
        diskutil quiet eraseVolume APFS "$volume" "$device"
        disk="/Volumes/$volume"
        ;;
    *)
        disk="$(mktemp -d /dev/shm/wf-tests.XXXXXX)"
        ;;
esac
mkdir "$disk/tmp"

export CARGO_BUILD_WARNINGS=deny
export TMPDIR="$disk/tmp"
if [[ $# -eq 0 ]]; then
    set -- --workspace
fi
nice bash "$repo_root/scripts/run-tests.sh" "$@"
