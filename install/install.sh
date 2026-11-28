#!/usr/bin/env bash
#
# Weave installer for macOS and Linux.
#
# What it does (nothing destructive):
#   1. checks for Go >= 1.24 (prefers system Go; never installs it for you)
#   2. `go build ./...` and installs weave / weave-relay / weave-fleet to ~/.weave/bin
#   3. fetches the DuckDB CLI into ~/.weave/duckdb/ (where the agent looks)
#   4. prints the llama.cpp source-build steps (pinned commit) — a separate manual step
#
# Usage:
#   ./install/install.sh [--no-build] [--no-duckdb] [--duckdb-version vX.Y.Z] [--prefix DIR] [--help]
#
# Only flags and downloads run here; nothing is started, no config is overwritten.

set -euo pipefail

PREFIX="${HOME}/.weave"
DO_BUILD=1
DO_DUCKDB=1
DUCKDB_VERSION="${DUCKDB_VERSION:-v2.0.1}"   # verified 2026-11-28 (duckdb/duckdb releases)
BIN_DIR=""

usage() {
  sed -n '2,/^$/p' "$0" | sed 's/^# \{0,1\}//'
  echo "Options:"
  echo "  --no-build              skip 'go build ./...' + binary install"
  echo "  --no-duckdb             skip the DuckDB CLI download"
  echo "  --duckdb-version VER    DuckDB release tag (default: ${DUCKDB_VERSION}, or \$DUCKDB_VERSION)"
  echo "  --prefix DIR            weave data dir (default: ~/.weave)"
  echo "  --help                  this text"
}

while [ $# -gt 0 ]; do
  case "$1" in
    --no-build) DO_BUILD=0 ;;
    --no-duckdb) DO_DUCKDB=0 ;;
    --duckdb-version) DUCKDB_VERSION="${2:?missing version}"; shift ;;
    --duckdb-version=*) DUCKDB_VERSION="${1#*=}" ;;
    --prefix) PREFIX="${2:?missing dir}"; shift ;;
    --prefix=*) PREFIX="${1#*=}" ;;
    --help|-h) usage; exit 0 ;;
    *) echo "unknown flag: $1 (see --help)" >&2; exit 2 ;;
  esac
  shift
done
BIN_DIR="${PREFIX}/bin"

log() { printf '[install] %s\n' "$*"; }
abort() { printf '[install] ERROR: %s\n' "$*" >&2; exit 1; }

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || abort "'$1' not found. $2"
}

# ---- 0. repo root (this script lives in <repo>/install/) ----
REPO="$(cd "$(dirname "$0")/.." && pwd)"
[ -f "${REPO}/go.mod" ] || abort "no go.mod in ${REPO}; run from a weave checkout."

# ---- 1. OS/arch ----
OS="$(uname -s)"; ARCH="$(uname -m)"
case "${OS}/${ARCH}" in
  Darwin/arm64)   ASSET="osx-arm64" ;;
  Darwin/x86_64)  ASSET="osx-amd64" ;;
  Linux/x86_64|Linux/amd64)   ASSET="linux-amd64" ;;
  Linux/aarch64|Linux/arm64)  ASSET="linux-arm64" ;;
  *) abort "unsupported platform ${OS}/${ARCH}. Supported: macOS (arm64/amd64), Linux (amd64/arm64)." ;;
esac
log "platform: ${OS}/${ARCH} -> duckdb asset ${ASSET}"

# ---- 2. Go check: prefer system Go, never install it ----
need_cmd go "Install Go >= 1.24 from your package manager or https://go.dev/dl/ then re-run."
GOVER="$(go version | awk '{print $3}')"          # e.g. go1.24.3
GOMAJ="$(printf '%s' "${GOVER#go}" | cut -d. -f1)"
GOMIN="$(printf '%s' "${GOVER#go}" | cut -d. -f2)"
[ "${GOMAJ:-0}" -gt 1 ] || [ "${GOMAJ:-0}" -eq 1 -a "${GOMIN:-0}" -ge 24 ] || abort "Go ${GOVER} too old; need >= 1.24 (go.mod declares 1.26)."
if [ "${GOMAJ:-0}" -eq 1 -a "${GOMIN:-0}" -lt 26 ]; then
  log "warning: Go ${GOVER} < 1.26 (go.mod). Build may fail; prefer Go 1.26+."
fi
log "go: ${GOVER} ($(command -v go))"

# ---- 3. build ----
if [ "${DO_BUILD}" -eq 1 ]; then
  log "building (go build ./...) in ${REPO} ..."
  (cd "${REPO}" && go build ./...)
  mkdir -p "${BIN_DIR}"
  (cd "${REPO}" && go build -o "${BIN_DIR}/weave" ./cmd/weave \
    && go build -o "${BIN_DIR}/weave-relay" ./cmd/weave-relay \
    && go build -o "${BIN_DIR}/weave-fleet" ./cmd/weave-fleet)
  log "installed: ${BIN_DIR}/weave ${BIN_DIR}/weave-relay ${BIN_DIR}/weave-fleet"
  log "add to PATH: export PATH=\"\$HOME/.weave/bin:\$PATH\""
else
  log "skipping build (--no-build)."
fi

# ---- 4. DuckDB CLI ----
# The agent looks in: <datadir>/duckdb/current/duckdb, then
# <datadir>/duckdb/<osx-arm64|osx-amd64|linux-arm64|linux-amd64|windows-amd64>/duckdb
if [ "${DO_DUCKDB}" -eq 1 ]; then
  need_cmd curl "Install curl, or stage DuckDB manually into ${PREFIX}/duckdb/ (see below)."
  need_cmd tar "Install tar, or stage DuckDB manually."
  STAGE="${PREFIX}/duckdb/${ASSET}"
  if [ -x "${STAGE}/duckdb" ]; then
    log "duckdb already staged at ${STAGE}/duckdb; skipping download."
  else
    URL="https://github.com/duckdb/duckdb/releases/download/${DUCKDB_VERSION}/duckdb-cli-${ASSET}.tar.gz"
    log "fetching ${URL} ..."
    TMP="$(mktemp -d)"; trap 'rm -rf "${TMP}"' EXIT
    curl -fsSL --retry 3 -o "${TMP}/duckdb.tgz" "${URL}" \
      || abort "download failed. Check the version tag and network, or stage manually: unpack a 'duckdb-cli-<os>-<arch>.tar.gz' from https://github.com/duckdb/duckdb/releases into ${STAGE}/"
    mkdir -p "${STAGE}"
    tar -xzf "${TMP}/duckdb.tgz" -C "${TMP}"
    BIN_FOUND="$(find "${TMP}" -name duckdb -type f | head -1)"
    [ -n "${BIN_FOUND}" ] || abort "archive had no 'duckdb' binary; staged nothing."
    cp "${BIN_FOUND}" "${STAGE}/duckdb"
    chmod +x "${STAGE}/duckdb"
    rm -rf "${TMP}"; trap - EXIT
    log "staged: ${STAGE}/duckdb"
  fi
  mkdir -p "${PREFIX}/duckdb/current"
  if [ ! -e "${PREFIX}/duckdb/current/duckdb" ]; then
    # 'current' is what the agent prefers; keep it a copy so arch dirs stay pristine.
    cp "${STAGE}/duckdb" "${PREFIX}/duckdb/current/duckdb"
    log "linked current -> ${ASSET} (copy)"
  fi
  "${PREFIX}/duckdb/current/duckdb" -version 2>/dev/null | head -1 || log "warning: staged duckdb did not report a version."
else
  log "skipping duckdb (--no-duckdb). The agent needs <datadir>/duckdb/current/duckdb or <datadir>/duckdb/<os>-<arch>/duckdb."
fi

# ---- 5. llama.cpp: instructions only ----
cat <<'EOF'

llama.cpp is NOT installed by this script (separate source build).
The agent expects, in ~/.weave/llama/current/ (or your data dir):
  llama-server, ggml-rpc-server (RPC-capable), and a COMMIT file.

Pinned commit: a386950136a817a6e0368446922a48431920103c
  git clone https://github.com/ggerganov/llama.cpp
  cd llama.cpp
  git checkout a386950136a817a6e0368446922a48431920103c
  cmake -B build -DGGML_RPC=ON -DCMAKE_BUILD_TYPE=Release
  cmake --build build -j
  mkdir -p ~/.weave/llama/current
  cp build/bin/llama-server build/bin/ggml-rpc-server ~/.weave/llama/current/
  git rev-parse HEAD > ~/.weave/llama/current/COMMIT

Prebuilt fallback: llama.cpp GitHub releases ship binaries that work for
testing, but the COMMIT check will flag version skew -- prefer the pinned
source build for anything shared. Every serving node needs these binaries
('weave-fleet up' stages weave + duckdb only).

Next: weave init --name mycluster && weave serve   (see README.md)
EOF
