#!/usr/bin/env sh
# Build hybrid components: Go scheduler (required) + C++ CPU worker (optional, needs g++).
set -eu
root="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
mkdir -p "$root/bin"
if command -v g++ >/dev/null 2>&1; then
    g++ -O3 -std=c++17 -o "$root/bin/cpu_worker" "$root/cpp/cpu_worker.cpp"
    echo "built: $root/bin/cpu_worker"
else
    echo "skip cpu_worker: g++ not found (Go scheduler still built; register any native worker via register_job_kind)"
fi
( cd "$root/go_scheduler" && go build -o "$root/bin/go_scheduler" . )
echo "built: $root/bin/go_scheduler"
