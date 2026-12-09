#!/usr/bin/env bash
# Starts a node binary in an empty data directory on a free port, waits for
# its READY line, then stops it: a release archive holds a binary that runs.
# Given a version too, the binary must name it (`--version`).
set -euo pipefail
binary=$1
if [[ $# -ge 2 ]]; then
  named=$("$binary" --version)
  if [[ $named != "ferricstore2 $2" ]]; then
    echo "the binary names itself \"$named\", not ferricstore2 $2" >&2
    exit 1
  fi
  echo "$named"
fi
data=$(mktemp -d)
log=$(mktemp)
"$binary" --data-dir "$data" --port 0 >"$log" 2>&1 &
pid=$!
for _ in $(seq 300); do
  if grep -q '^READY port=' "$log"; then
    grep '^READY' "$log"
    kill "$pid"
    wait "$pid" 2>/dev/null || true
    exit 0
  fi
  if ! kill -0 "$pid" 2>/dev/null; then
    cat "$log"
    echo "the binary exited before READY" >&2
    exit 1
  fi
  sleep 0.1
done
cat "$log"
kill "$pid" || true
echo "no READY within 30 s" >&2
exit 1
