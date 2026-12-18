#!/bin/zsh
set -euo pipefail

LABEL="com.myfuture.sync"
USER_ID="$(id -u)"
DOMAIN="gui/$USER_ID"
PLIST_PATH="$HOME/Library/LaunchAgents/$LABEL.plist"

if [[ ! -f "$PLIST_PATH" ]]; then
  print "未找到 LaunchAgent：$PLIST_PATH"
  exit 0
fi

if launchctl print "$DOMAIN/$LABEL" >/dev/null 2>&1; then
  launchctl bootout "$DOMAIN" "$PLIST_PATH"
  print "已停止 $LABEL"
else
  print "$LABEL 当前未运行"
fi
