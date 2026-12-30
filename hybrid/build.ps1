# Build the Go scheduler (fixed built-in primes/hash/sleep; no C++ worker).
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
    & go build -C "go_scheduler" -o "../bin/go_scheduler$exe" .
    if ($LASTEXITCODE -ne 0) { throw "go build failed" }
    Write-Host "built: $root/bin/go_scheduler$exe"
} finally {
    Pop-Location
}
