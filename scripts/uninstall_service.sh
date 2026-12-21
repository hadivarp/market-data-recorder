#!/usr/bin/env bash
# Remove the launchd agent. Recorded data and the spool are left alone.
set -euo pipefail
LABEL="com.hadivarp.mdrec"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
launchctl bootout "gui/$UID/$LABEL" 2>/dev/null || true
rm -f "$PLIST"
echo "removed $LABEL"
