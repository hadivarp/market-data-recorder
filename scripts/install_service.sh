#!/usr/bin/env bash
# Install the recorder as a launchd user agent, so it restarts by itself.
#
# launchd is macOS's equivalent of systemd. KeepAlive means "if this process
# exits for any reason, start it again", which is the answer to a recorder
# that stopped overnight and stayed stopped.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LABEL="com.hadivarp.mdrec"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"

mkdir -p "$HOME/Library/LaunchAgents" "$REPO/logs"
sed "s#__REPO__#$REPO#g" "$REPO/deploy/$LABEL.plist.template" > "$PLIST"

# bootout first so reinstalling picks up changes rather than silently keeping
# the old definition.
launchctl bootout "gui/$UID/$LABEL" 2>/dev/null || true
launchctl bootstrap "gui/$UID" "$PLIST"
launchctl enable "gui/$UID/$LABEL"

echo "installed $PLIST"
launchctl print "gui/$UID/$LABEL" 2>/dev/null | grep -E "state|pid|program =" | head -5 || true
echo
echo "stop:    launchctl bootout gui/$UID/$LABEL"
echo "start:   launchctl bootstrap gui/$UID $PLIST"
echo "logs:    tail -f $REPO/logs/service.log"
