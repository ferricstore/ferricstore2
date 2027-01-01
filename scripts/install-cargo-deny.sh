#!/usr/bin/env bash
# Installs the pinned cargo-deny release into .tools/bin (ADR-070): the audit
# of the dependencies that scripts/check.sh and the daily advisory job run.
# Downloads that one release for this host, refuses an archive whose SHA-256
# differs from the digest pinned here, then unpacks the program alone.
# Compiling it instead took one to three minutes of every job.
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

if [[ $# -ne 0 ]]; then
    printf 'Usage: bash scripts/install-cargo-deny.sh\n' >&2
    exit 2
fi

# The digests are those GitHub lists for the release's assets.
readonly version='0.20.2'
case "$(uname -s)-$(uname -m)" in
    Darwin-arm64)
        platform='aarch64-apple-darwin'
        digest='fe67d82a10d8597a3549364cb733a3f9cc1bfff9031b7ae46384a9f2a72090c3'
        ;;
    Darwin-x86_64)
        platform='x86_64-apple-darwin'
        digest='248da7f581724e470071990c088ffc55c811981715f4cbdb258621fb79f8b7a6'
        ;;
    Linux-x86_64)
        platform='x86_64-unknown-linux-musl'
        digest='9f12ed4c49936e09b48bf862b595cde2fe64fcbd9d74dfacac6131ca824c8d5f'
        ;;
    Linux-aarch64)
        platform='aarch64-unknown-linux-musl'
        digest='995c82be0defc7a025cae49a2aa2644ce8245c9a3318fc4103907c6a285e8c7d'
        ;;
    *)
        printf 'No pinned cargo-deny release for %s %s; see docs/development.md.\n' "$(uname -s)" "$(uname -m)" >&2
        exit 1
        ;;
esac

readonly name="cargo-deny-$version-$platform"
readonly url="https://github.com/EmbarkStudios/cargo-deny/releases/download/$version/$name.tar.gz"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT

curl --proto '=https' --tlsv1.2 --fail --silent --show-error --location --retry 3 \
    --output "$work/$name.tar.gz" "$url"
if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$work/$name.tar.gz" | cut -d ' ' -f 1)"
else
    actual="$(shasum -a 256 "$work/$name.tar.gz" | cut -d ' ' -f 1)"
fi
if [[ "$actual" != "$digest" ]]; then
    printf '%s has SHA-256 %s, not the pinned %s\n' "$name" "$actual" "$digest" >&2
    exit 1
fi
tar -xzf "$work/$name.tar.gz" -C "$work" "$name/cargo-deny"
mkdir -p .tools/bin
install -m 0755 "$work/$name/cargo-deny" .tools/bin/cargo-deny
.tools/bin/cargo-deny --version
