#!/usr/bin/env bash
# Installs the pinned Verus release into .tools/verus (ADR-040): the
# verifier scripts/check.sh runs on crates/wf-proofs, a crate for tests
# only. Downloads that one release for this host, refuses an archive whose
# SHA-256 differs from the digest pinned here, then unpacks it.
#
# Verus runs on its own Rust toolchain, installed separately:
#   rustup toolchain install 1.100.1 --profile minimal
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

if [[ $# -ne 0 ]]; then
    printf 'Usage: bash scripts/install-verus.sh\n' >&2
    exit 2
fi

# The release's date matches vstd's version in Cargo.toml; the digests are
# those GitHub lists for the release's assets.
readonly version='0.2026.12.13.c2ee748'
case "$(uname -s)-$(uname -m)" in
    Darwin-arm64)
        platform='arm64-macos'
        digest='cd4dadc450ecead8bc9b52a7e14f8da43d9d38d4fc57f157a23fc06a08afa6e3'
        ;;
    Darwin-x86_64)
        platform='x86-macos'
        digest='70042d176161d91590d1fc5ba785dcc510ae02ffeec040948108c99a96d2c4ef'
        ;;
    Linux-x86_64)
        platform='x86-linux'
        digest='89abcab3d7c28414c3f6b8a438e67a5d1f45d4432e67a6f565130be60d76e865'
        ;;
    Linux-aarch64)
        platform='arm64-linux'
        digest='5911851bd2a2083bf4072359f14d06c57f92c31ab17237f6e75506f3d4dfc5ac'
        ;;
    *)
        printf 'No pinned Verus release for %s %s; see docs/development.md.\n' "$(uname -s)" "$(uname -m)" >&2
        exit 1
        ;;
esac

readonly archive="verus-$version-$platform.zip"
readonly url="https://github.com/verus-lang/verus/releases/download/release/$version/$archive"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT

curl --proto '=https' --tlsv1.2 --fail --silent --show-error --location \
    --output "$work/$archive" "$url"
if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$work/$archive" | cut -d ' ' -f 1)"
else
    actual="$(shasum -a 256 "$work/$archive" | cut -d ' ' -f 1)"
fi
if [[ "$actual" != "$digest" ]]; then
    printf 'Verus archive %s has SHA-256 %s, not the pinned %s\n' "$archive" "$actual" "$digest" >&2
    exit 1
fi

unzip -q "$work/$archive" -d "$work/unpacked"
mkdir -p .tools
rm -rf -- .tools/verus
mv -- "$work/unpacked/verus-$platform" .tools/verus
printf 'Installed Verus %s (%s) in .tools/verus\n' "$version" "$platform"
