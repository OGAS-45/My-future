#!/bin/zsh
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd -P)"
PYTHON_BIN="${PYTHON_BIN:-$(command -v python3 || true)}"
if [[ -z "$PYTHON_BIN" ]]; then
  print -u2 "找不到 python3，请先安装 Python 3。"
  exit 1
fi

LABEL="com.myfuture.sync"
USER_ID="$(id -u)"
DOMAIN="gui/$USER_ID"
LAUNCH_AGENTS_DIR="$HOME/Library/LaunchAgents"
DATA_DIR="$HOME/Library/Application Support/MyFuture"
PLIST_PATH="$LAUNCH_AGENTS_DIR/$LABEL.plist"

mkdir -p "$LAUNCH_AGENTS_DIR" "$DATA_DIR"

"$PYTHON_BIN" - "$PLIST_PATH" "$PROJECT_DIR" "$PYTHON_BIN" "$DATA_DIR" <<'PY'
from pathlib import Path
from sys import argv
from xml.sax.saxutils import escape

plist_path, project_dir, python_bin, data_dir = map(Path, argv[1:])

def xml(value: Path | str) -> str:
    return escape(str(value))

content = f'''<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.myfuture.sync</string>
  <key>ProgramArguments</key>
  <array>
    <string>{xml(python_bin)}</string>
    <string>-m</string>
    <string>sync.main</string>
    <string>run</string>
  </array>
  <key>WorkingDirectory</key>
  <string>{xml(project_dir)}</string>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>5</integer>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PYTHONUNBUFFERED</key>
    <string>1</string>
  </dict>
  <key>StandardOutPath</key>
  <string>/dev/null</string>
  <key>StandardErrorPath</key>
  <string>{xml(data_dir / "sync.err.log")}</string>
</dict>
</plist>
'''
plist_path.write_text(content, encoding="utf-8")
plist_path.chmod(0o600)
PY

# Reload only this user's MyFuture job. A missing old job is harmless.
launchctl bootout "$DOMAIN" "$PLIST_PATH" >/dev/null 2>&1 || true
launchctl bootstrap "$DOMAIN" "$PLIST_PATH"
launchctl enable "$DOMAIN/$LABEL" >/dev/null 2>&1 || true
launchctl kickstart -k "$DOMAIN/$LABEL"

print "已安装并启动 $LABEL"
print "项目目录：$PROJECT_DIR"
print "状态命令：$PROJECT_DIR/scripts/sync_status.sh"
