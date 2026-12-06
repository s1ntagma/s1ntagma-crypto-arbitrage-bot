# Start the leader bridge.  The bot itself is start.bat; this is a second window.
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

if (-not (Test-Path "bridge.env")) {
    Copy-Item "bridge.env.example" "bridge.env"
    Write-Host "Created bridge.env. Put the SECOND account's read-only key in it, save, then run this script again."
    notepad "bridge.env"
    exit 1
}

$python = Get-Command python -ErrorAction SilentlyContinue
if ($python) {
    python -m latbot.bridge.bybit_leader
} else {
    py -3 -m latbot.bridge.bybit_leader
}
exit $LASTEXITCODE
