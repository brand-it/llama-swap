#!/usr/bin/env bash
# Deploy llama-swap from the current git branch: build, test, swap binary,
# restart the systemd service. Safe to run repeatedly; keeps a .bak of the
# previous binary so `deploy.sh --rollback` restores it.
#
# Usage:
#   ./scripts/deploy.sh            build, test, deploy, restart
#   ./scripts/deploy.sh --skip-test
#   ./scripts/deploy.sh --rollback restore previous binary and restart
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

SERVICE="${LLAMA_SWAP_SERVICE:-llama-swap.service}"
BINARY="llama-swap"
BAK="${BINARY}.bak"

# Resolve the branch we are on so a mistake is loud, not silent.
branch=$(git branch --show-current)
[ -n "$branch" ] || { echo "not on a branch (detached HEAD)" >&2; exit 1; }
hash=$(git rev-parse --short HEAD)
dirty=$(git status --porcelain)

echo "branch : $branch"
echo "commit : $hash"
if [ -n "$dirty" ]; then
  echo "warning: working tree is dirty" >&2
fi

if [ "${1:-}" = "--rollback" ]; then
  if [ ! -f "$BAK" ]; then
    echo "no $BAK to roll back to" >&2
    exit 1
  fi
  echo "rolling back to $BAK"
  mv -f "$BAK" "$BINARY"
  sudo systemctl restart "$SERVICE"
  echo "rolled back and restarted $SERVICE"
  exit 0
fi

skip_test=false
if [ "${1:-}" = "--skip-test" ]; then skip_test=true; fi

if ! $skip_test; then
  echo "running tests..."
  go test ./internal/... || { echo "tests failed; not deploying" >&2; exit 1; }
fi

echo "building..."
make ui
go build -tags embed_ui -o "$BINARY" .

# Keep one previous binary for rollback.
cp -f "$BINARY" "$BAK"

sudo systemctl restart "$SERVICE"

echo "deployed $branch ($hash) and restarted $SERVICE"
echo "verify: systemctl status $SERVICE --no-pager -l | head"