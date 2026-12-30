#!/usr/bin/env sh
# Build the Go scheduler (fixed built-in primes/hash/sleep; no C++ worker).
set -eu
root="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
mkdir -p "$root/bin"
( cd "$root/go_scheduler" && go build -o "$root/bin/go_scheduler" . )
echo "built: $root/bin/go_scheduler"
