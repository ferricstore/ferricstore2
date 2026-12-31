#!/usr/bin/env bash
# Histories of real groups whose members run in containers (ADR-045, step
# 2), where a fault can also cut a member off from its peers, or two together
# (step 5), while their clients still reach them, cut two members off from
# each other only or a member one way (step 9), shift the wall clock its
# node reads (step 4), or cut its power, which loses what it had written and
# not synced (step 10).
# First tests that a cut holds both ways while clients still get through,
# that a partial one drops what it names and no more, that a fault on a
# member that stopped by itself just before notes its stop (step 3), that a
# shifted clock moves the leases its member gives, and that a power cut loses
# what was not synced and no more; then WF_HISTORY_RUNS runs (1 unless set),
# each with faults for WF_HISTORY_SECONDS (30 unless set), from
# WF_HISTORY_SEED (the clock unless set). The members' image, with
# libfaketime and nftables, is built on first use. One more run upgrades a
# group of the last release's members to this one, one at a time (ADR-047):
# the script downloads that release's node into target/releases/ and refuses
# an archive whose SHA-256 is not pinned here; WF_HISTORY_OLD_NODE_BIN names
# another build instead.
#
# It needs Docker, and loop devices and ext4 in its kernel for the members'
# disks. On Linux the containers run the node that cargo builds
# for the tests. Elsewhere this script first builds a Linux one into
# target/linux/, in a container capped at 12 GB; WF_HISTORY_NODE_BIN names
# another build instead. A failed run keeps its directory, which the
# failure names, with each member's disk in m<id>/disk.tar.gz;
# WF_HISTORY_KEEP keeps every run's, without the disks. Arguments go to the
# test binary.
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

# rust:1.99.0-slim-bookworm, pinned: its C library is older than the one in
# the members' Ubuntu 24.04 image, so what it builds runs there.
builder=rust@sha256:2c3a22f0a5533ea2dd5a16627bc841228151faa2d4de2644ac9987e4a2f1f2fa

if [[ "$(uname -s)" != Linux && -z "${WF_HISTORY_NODE_BIN:-}" ]]; then
    mkdir -p target/linux
    # Every checkout builds as /src in one volume, and cargo tells a changed
    # file by its time: another checkout's older file would pass for built.
    # So the workspace's own crates are built anew when the checkout changes.
    docker run --rm --memory 12g --memory-swap 12g \
        --volume "$repo_root:/src:ro" \
        --volume "$repo_root/target/linux:/out" \
        --volume wf-histories-cargo:/usr/local/cargo/registry \
        --volume wf-histories-target:/target \
        --workdir /src --env CARGO_TARGET_DIR=/target --env RUSTUP_TOOLCHAIN=1.99.0 \
        --env "CHECKOUT=$repo_root" "$builder" \
        sh -c 'if [ "$(cat /target/checkout 2>/dev/null)" != "$CHECKOUT" ]; then
                rm -rf /target/debug/.fingerprint/wf-* &&
                    printf %s "$CHECKOUT" >/target/checkout
            fi &&
            cargo build --locked -p wf-node --bin ferricstore2 &&
            cp /target/debug/ferricstore2 /out/ferricstore2'
    export WF_HISTORY_NODE_BIN="$repo_root/target/linux/ferricstore2"
fi

if [[ -z "${WF_HISTORY_OLD_NODE_BIN:-}" ]]; then
    # The last release; the format level it reads is `OLD` in
    # tests/histories/upgrade.rs. Its containers are of the host's
    # architecture, as this release's are.
    old=0.2.18
    case "$(uname -m)" in
        arm64 | aarch64)
            platform=linux-arm64
            digest=086a38b4b6a617616622cc5a0e29df852d7de63277d9c4199b7637f6b612b4f6
            ;;
        x86_64)
            platform=linux-x64
            digest=1f449163c59319009c25c954e3423054a566e8f7dda78babc8de8909a4e04c8f
            ;;
        *)
            printf 'No release of the node for %s\n' "$(uname -m)" >&2
            exit 1
            ;;
    esac
    name="ferricstore2-v$old-$platform"
    releases="$repo_root/target/releases"
    if [[ ! -x "$releases/$name/ferricstore2" ]]; then
        mkdir -p "$releases"
        work="$(mktemp -d)"
        trap 'rm -rf -- "$work"' EXIT
        curl --proto '=https' --tlsv1.2 --fail --silent --show-error --location --retry 3 \
            --output "$work/node.tar.gz" \
            "https://github.com/ferricstore/ferricstore2/releases/download/v$old/$name.tar.gz"
        if command -v sha256sum >/dev/null 2>&1; then
            actual="$(sha256sum "$work/node.tar.gz" | cut -d ' ' -f 1)"
        else
            actual="$(shasum -a 256 "$work/node.tar.gz" | cut -d ' ' -f 1)"
        fi
        if [[ "$actual" != "$digest" ]]; then
            printf '%s has SHA-256 %s, not the pinned %s\n' "$name" "$actual" "$digest" >&2
            exit 1
        fi
        tar -xzf "$work/node.tar.gz" -C "$releases"
    fi
    export WF_HISTORY_OLD_NODE_BIN="$releases/$name/ferricstore2"
fi

cargo test --locked -p wf-node --test histories -- \
    --ignored --nocapture --test-threads 1 containers "$@"
