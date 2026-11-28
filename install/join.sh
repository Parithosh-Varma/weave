#!/usr/bin/env bash
#
# Weave one-command join. On any machine you own, paste:
#
#   curl -fsSL https://raw.githubusercontent.com/Parithosh-Varma/weave/main/install/join.sh | bash -s -- <token>
#
# where <token> comes from `weave token` on the head. It installs
# (via install.sh: go build + DuckDB) and runs `weave join`, which blocks
# until the owner approves it on the head, then serves automatically.
#
# Requirements: git, Go >= 1.24, curl, internet. Nothing runs as root.

set -euo pipefail

TOKEN="${1:-}"
if [ -z "${TOKEN}" ]; then
  echo "usage: curl -fsSL .../install/join.sh | bash -s -- <token>" >&2
  echo "  get <token> from \`weave token\` on the head" >&2
  exit 2
fi

for cmd in git go curl; do
  command -v "${cmd}" >/dev/null 2>&1 || {
    echo "[join] ERROR: missing '${cmd}' — install it first (e.g. apt install git golang curl)" >&2
    exit 1
  }
done

REPO="${WEAVE_REPO:-${HOME}/weave}"
if [ -d "${REPO}/.git" ]; then
  echo "[join] updating ${REPO} ..."
  git -C "${REPO}" pull --ff-only 2>/dev/null || echo "[join] note: could not fast-forward, using existing checkout"
else
  echo "[join] cloning into ${REPO} ..."
  git clone --depth 1 https://github.com/Parithosh-Varma/weave "${REPO}"
fi

echo "[join] installing (go build + DuckDB; needs a few minutes once) ..."
sh "${REPO}/install/install.sh"

BIN="${HOME}/.weave/bin/weave"
[ -x "${BIN}" ] || { echo "[join] ERROR: install did not produce ${BIN}" >&2; exit 1; }

echo "[join] joining the cluster (waits for the owner to approve) ..."
exec "${BIN}" join "${TOKEN}"
