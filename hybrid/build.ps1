# Build hybrid components: Go scheduler (required) + C++ CPU worker (optional, needs g++).
# Usage: powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
# Note: uses relative paths inside the hybrid directory so non-ASCII repo paths
# are not passed as command-line arguments (Windows PowerShell 5 issue).
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
Push-Location $root
try {
    New-Item -ItemType Directory -Force -Path "bin" | Out-Null
    $exe = ""
    if ($env:OS -eq "Windows_NT") { $exe = ".exe" }

    # Reference native worker (C++, argv in + one-line JSON out); optional: skip when g++ is missing
    $gxx = Get-Command g++ -ErrorAction SilentlyContinue
    if ($gxx) {
        & g++ -O3 -std=c++17 -o "bin/cpu_worker$exe" "cpp/cpu_worker.cpp"
        if ($LASTEXITCODE -ne 0) { throw "g++ build failed" }
        Write-Host "built: $root/bin/cpu_worker$exe"
    } else {
        Write-Host "skip cpu_worker: g++ not found (Go scheduler still built; register any native worker via register_job_kind)"
    }

    & go build -C "go_scheduler" -o "../bin/go_scheduler$exe" .
    if ($LASTEXITCODE -ne 0) { throw "go build failed" }
    Write-Host "built: $root/bin/go_scheduler$exe"
} finally {
    Pop-Location
}
