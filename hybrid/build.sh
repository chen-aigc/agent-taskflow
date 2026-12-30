#!/usr/bin/env sh
# 构建混血组件：C++ CPU worker + Go 并发执行池（Linux / macOS / MSYS）
set -eu
root="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
mkdir -p "$root/bin"
g++ -O3 -std=c++17 -o "$root/bin/cpu_worker" "$root/cpp/cpu_worker.cpp"
( cd "$root/go_scheduler" && go build -o "$root/bin/go_scheduler" . )
echo "built: $root/bin/cpu_worker"
echo "built: $root/bin/go_scheduler"
