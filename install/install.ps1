<#
.SYNOPSIS
  UNTESTED - best-effort Weave installer for Windows. No crew has validated
  the Windows paths; expect breakage and report it.

  Mirrors install/install.sh: checks Go >= 1.24 (never installs it), builds
  weave / weave-relay / weave-fleet, fetches the DuckDB CLI into
  ~/.weave/duckdb/, and prints the llama.cpp build steps.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File install/install.ps1
  powershell -ExecutionPolicy Bypass -File install/install.ps1 -NoBuild -DuckDBVersion v2.0.1
#>
param(
  [switch]$NoBuild,
  [switch]$NoDuckDB,
  [string]$DuckDBVersion = "v2.0.1",   # verified 2026-11-28 (duckdb/duckdb releases)
  [string]$Prefix = (Join-Path $HOME ".weave")
)

$ErrorActionPreference = "Stop"

function Log($m) { Write-Host "[install] $m" }
function Abort($m) { Write-Error "[install] ERROR: $m"; exit 1 }

# 0. repo root (this script lives in <repo>/install/)
$Repo = Split-Path -Parent $PSScriptRoot
if (-not (Test-Path (Join-Path $Repo "go.mod"))) { Abort "no go.mod in $Repo; run from a weave checkout." }

# 1. arch
$Asset = $null
switch (([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture).ToString()) {
  "X64"   { $Asset = "windows-amd64" }
  "Arm64" { $Asset = "windows-arm64" }
  default { Abort "unsupported Windows arch. Supported: X64, Arm64." }
}
Log "platform: Windows/$Asset"

# 2. Go check: prefer system Go, never install it
$Go = Get-Command go -ErrorAction SilentlyContinue
if (-not $Go) { Abort "Go not found. Install Go >= 1.24 from https://go.dev/dl/ then re-run." }
$GoVer = (& go version) -replace '^go version go([0-9.]+).*', '$1'
$Parts = $GoVer.Split('.')
$GoNum = [int]$Parts[0] * 1000 + [int]$Parts[1]
if ($GoNum -lt 1024) { Abort "Go $GoVer too old; need >= 1.24 (go.mod declares 1.26)." }
if ($GoNum -lt 1026) { Log "warning: Go $GoVer < 1.26 (go.mod). Build may fail; prefer Go 1.26+." }
Log "go: $GoVer"

$BinDir = Join-Path $Prefix "bin"

# 3. build
if (-not $NoBuild) {
  Log "building (go build ./...) in $Repo ..."
  Push-Location $Repo
  try {
    & go build ./... || Abort "go build ./... failed."
    New-Item -ItemType Directory -Force -Path $BinDir | Out-Null
    & go build -o (Join-Path $BinDir "weave.exe") ./cmd/weave
    & go build -o (Join-Path $BinDir "weave-relay.exe") ./cmd/weave-relay
    & go build -o (Join-Path $BinDir "weave-fleet.exe") ./cmd/weave-fleet
    Log "installed: $BinDir/weave.exe weave-relay.exe weave-fleet.exe"
  } finally { Pop-Location }
} else { Log "skipping build (-NoBuild)." }

# 4. DuckDB CLI
# The agent looks for <datadir>/duckdb/current/duckdb then
# <datadir>/duckdb/<asset>/duckdb; on Windows the file is duckdb.exe, so we
# lay down BOTH names (the exact-name lookup is untested on Windows).
if (-not $NoDuckDB) {
  $Stage = Join-Path $Prefix "duckdb/$Asset"
  if (Test-Path (Join-Path $Stage "duckdb.exe")) {
    Log "duckdb already staged at $Stage; skipping download."
  } else {
    $Url = "https://github.com/duckdb/duckdb/releases/download/$DuckDBVersion/duckdb-cli-$Asset.zip"
    Log "fetching $Url ..."
    New-Item -ItemType Directory -Force -Path $Stage | Out-Null
    $Tmp = Join-Path ([IO.Path]::GetTempPath()) ("weave-duckdb-" + [Guid]::NewGuid())
    New-Item -ItemType Directory -Force -Path $Tmp | Out-Null
    try {
      Invoke-WebRequest -Uri $Url -OutFile (Join-Path $Tmp "duckdb.zip")
      Expand-Archive -Path (Join-Path $Tmp "duckdb.zip") -DestinationPath $Tmp -Force
      $Found = Get-ChildItem -Path $Tmp -Recurse -Filter "duckdb.exe" | Select-Object -First 1
      if (-not $Found) { Abort "archive had no duckdb.exe; staged nothing." }
      Copy-Item $Found.FullName (Join-Path $Stage "duckdb.exe")
      Copy-Item $Found.FullName (Join-Path $Stage "duckdb")   # exact name the agent stats
      Log "staged: $Stage/duckdb.exe (+ extensionless copy)"
    } catch {
      Abort "download failed: $($_.Exception.Message). Check the version tag and network, or stage manually into $Stage."
    } finally { Remove-Item -Recurse -Force $Tmp -ErrorAction SilentlyContinue }
  }
  $Current = Join-Path $Prefix "duckdb/current"
  New-Item -ItemType Directory -Force -Path $Current | Out-Null
  if (-not (Test-Path (Join-Path $Current "duckdb.exe"))) {
    Copy-Item (Join-Path $Stage "duckdb.exe") (Join-Path $Current "duckdb.exe")
    Copy-Item (Join-Path $Stage "duckdb.exe") (Join-Path $Current "duckdb")
    Log "linked current -> $Asset (copy)"
  }
} else { Log "skipping duckdb (-NoDuckDB)." }

@'

llama.cpp is NOT installed by this script (separate source build).
The agent expects, in ~/.weave/llama/current/: llama-server,
ggml-rpc-server (RPC-capable), and a COMMIT file.

Pinned commit: a386950136a817a6e0368446922a48431920103c
Build with CMake + MSVC following https://github.com/ggerganov/llama.cpp
build docs, with GGML_RPC=ON, then copy the two server binaries plus the
commit hash (COMMIT file) into ~/.weave/llama/current/.

NOTE: Windows serving paths are UNTESTED by this crew. Serving is verified
on macOS/Linux only; on Windows prefer data/worker roles until validated.

Next: weave init --name mycluster && weave serve   (see README.md)
'@
