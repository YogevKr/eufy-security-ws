#!/bin/bash
# Restart the eufy bridge container when Eufy push delivery has stalled.
#
# Symptoms watched (container logs, recent window):
#   - "Request has expired": pushthumb URLs already expired on arrival, i.e.
#     push notifications are being delivered long after the event happened.
#   - "Stale snapshot path": the device picture pointer froze, so events keep
#     referencing an old snapshot (forward.ts logs this and tries a cloud
#     refresh first; a restart is the stronger remedy).
#
# Install: copy to /usr/local/bin/ and add a cron entry, e.g.
#   */10 * * * * pi /usr/local/bin/eufy-push-watchdog.sh
set -u

CONTAINER="${EUFY_CONTAINER:-eufy-security-ws_eufy-security_1}"
STAMP="/tmp/eufy-push-watchdog.last-restart"
COOLDOWN_SECONDS=3600
LOOKBACK="15m"
THRESHOLD=3

hits=$(docker logs --since "$LOOKBACK" "$CONTAINER" 2>&1 \
  | grep -cE "Request has expired|Stale snapshot path")

if [ "$hits" -lt "$THRESHOLD" ]; then
  exit 0
fi

now=$(date +%s)
if [ -f "$STAMP" ]; then
  last=$(cat "$STAMP" 2>/dev/null || echo 0)
  if [ $((now - last)) -lt "$COOLDOWN_SECONDS" ]; then
    logger -t eufy-push-watchdog \
      "Stall symptoms persist ($hits in $LOOKBACK) but within restart cooldown; skipping"
    exit 0
  fi
fi

echo "$now" > "$STAMP"
logger -t eufy-push-watchdog \
  "Detected $hits push-stall symptoms in the last $LOOKBACK; restarting $CONTAINER"
docker restart "$CONTAINER"
