#!/bin/zsh
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd -P)"
PYTHON_BIN="${PYTHON_BIN:-$(command -v python3 || true)}"
LABEL="com.myfuture.sync"
USER_ID="$(id -u)"
DOMAIN="gui/$USER_ID"

if [[ -z "$PYTHON_BIN" ]]; then
  print -u2 "找不到 python3，请先安装 Python 3。"
  exit 1
fi

if launchctl print "$DOMAIN/$LABEL" >/dev/null 2>&1; then
  print "LaunchAgent：运行中"
else
  print "LaunchAgent：未运行"
fi

cd "$PROJECT_DIR"
exec "$PYTHON_BIN" -m sync.main status
