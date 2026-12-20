#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$repo_root"

readonly rust_version='1.99.0'
readonly deny_version='0.20.2'
readonly deny_bin="$repo_root/.tools/bin/cargo-deny"
readonly elixir_version='1.19.5'
readonly otp_release='28'
readonly node_major='22'
# ADR-040: the verifier for crates/wf-proofs (tests only) and the Rust
# toolchain it runs on.
readonly verus_version='0.2026.12.13.c2ee748'
readonly verus_rust='1.100.1'
readonly verus_dir="$repo_root/.tools/verus"

if [[ $# -ne 0 ]]; then
    printf 'Usage: bash scripts/check.sh (no check may be skipped)\n' >&2
    exit 2
fi

if [[ ! -x "$deny_bin" ]]; then
    printf 'Missing repository-local cargo-deny %s. Install with:\n' "$deny_version" >&2
    printf 'cargo +%s install cargo-deny --version %s --locked --root .tools\n' "$rust_version" "$deny_version" >&2
    exit 1
fi
if [[ "$("$deny_bin" --version)" != "cargo-deny $deny_version" ]]; then
    printf 'Expected cargo-deny %s at %s\n' "$deny_version" "$deny_bin" >&2
    exit 1
fi

if ! command -v elixir >/dev/null 2>&1; then
    printf 'Missing Elixir %s / Erlang OTP %s compiler-control tooling. See docs/development.md.\n' "$elixir_version" "$otp_release" >&2
    exit 1
fi
# Match the trusted verifier's startup/code-path environment restrictions.
tooling_profile="$(env -u ERL_FLAGS -u ERL_AFLAGS -u ERL_ZFLAGS -u ERL_LIBS \
    -u ELIXIR_ERL_OPTIONS -u ERL_INETRC -u ELIXIR_CLI_DRY_RUN \
    -u BASH_ENV -u ENV -u ZDOTDIR \
    elixir -e 'IO.write(System.version() <> "/" <> System.otp_release())')"
if [[ "$tooling_profile" != "$elixir_version/$otp_release" ]]; then
    printf 'Expected Elixir %s / Erlang OTP release %s; observed %s. See docs/development.md.\n' "$elixir_version" "$otp_release" "$tooling_profile" >&2
    exit 1
fi

if ! command -v node >/dev/null 2>&1; then
    printf 'Missing Node.js %s or newer for the console tests. See docs/development.md.\n' "$node_major" >&2
    exit 1
fi
node_observed="$(node -p 'process.versions.node')"
if [[ ! "${node_observed%%.*}" =~ ^[0-9]+$ ]] || (( ${node_observed%%.*} < node_major )); then
    printf 'Expected Node.js %s or newer for the console tests; observed %s. See docs/development.md.\n' "$node_major" "$node_observed" >&2
    exit 1
fi

verus_observed=''
if [[ -f "$verus_dir/version.json" ]]; then
    verus_observed="$(python3 -B -c 'import json, sys; print(json.load(open(sys.argv[1]))["verus"]["version"])' "$verus_dir/version.json")"
fi
if [[ ! -x "$verus_dir/verus" || "$verus_observed" != "$verus_version" ]]; then
    printf 'Missing repository-local Verus %s (found: %s). Install with:\n' "$verus_version" "${verus_observed:-none}" >&2
    printf 'rustup toolchain install %s --profile minimal\nbash scripts/install-verus.sh\n' "$verus_rust" >&2
    exit 1
fi

export RUSTUP_TOOLCHAIN="$rust_version"
export CARGO_BUILD_WARNINGS=deny
export CLIPPY_CONF_DIR="$repo_root"
export RUSTDOCFLAGS="${RUSTDOCFLAGS:-} -D warnings"
# Cargo's encoded form takes precedence over RUSTDOCFLAGS; use the checked form.
unset CARGO_ENCODED_RUSTDOCFLAGS

printf 'Checking Rust %s, Elixir %s / OTP release %s, Node.js %s, Verus %s, default features, all workspace targets\n' "$rust_version" "$elixir_version" "$otp_release" "$node_observed" "$verus_version"
cargo fmt --all -- --check
python3 -B -m unittest discover -s tests/parity -p 'test_*.py'
python3 -B -m unittest discover -s tests/lint -p 'test_*.py'
# The console's pages (ADR-038): its scripts, run without a browser.
node --test crates/wf-api-http/tests/console/*.test.mjs
cargo check --workspace --all-targets --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
python3 -B tests/lint/panic-ratchet.py
cargo test --workspace --all-targets --locked
# ADR-041: the simulation's scenarios, on a Tokio seeded so a seed replays.
bash scripts/simulate.sh
cargo test --workspace --doc --locked
cargo doc --workspace --no-deps --locked
cargo arch
# ADR-040: Verus proves the twins the consensus tests hold two rules to.
RUSTUP_TOOLCHAIN="$verus_rust" "$verus_dir/verus" crates/wf-proofs/src/lib.rs \
    --crate-type=lib --crate-name wf_proofs --edition=2024
cargo reference
cargo progress
"$deny_bin" --locked --workspace check --deny unmatched-skip advisories bans licenses sources
cargo build --release --locked --bin ferricstore2

printf 'Infrastructure checks passed; workflow parity remains incomplete.\n'
