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
# The bridge keeps its email queue in memory. A restart drops each email that
# waits there for its snapshot. So the watchdog restarts the bridge only when
# the queue is empty. If the queue does not become empty in
# QUEUE_WAIT_SECONDS, the watchdog restarts the bridge and logs the number of
# emails that it drops.
#
# Install: copy to /usr/local/bin/ and add a cron entry, e.g.
#   */10 * * * * pi /usr/local/bin/eufy-push-watchdog.sh
set -u

CONTAINER="${EUFY_CONTAINER:-eufy-security-ws_eufy-security_1}"
STAMP="${EUFY_WATCHDOG_STAMP:-/tmp/eufy-push-watchdog.last-restart}"
LOCK="${EUFY_WATCHDOG_LOCK:-/tmp/eufy-push-watchdog.lock}"
COOLDOWN_SECONDS=3600
LOOKBACK="15m"
THRESHOLD=3
# An email is in the queue for a maximum of about 130 seconds: 60 seconds for
# the snapshot, then three delivery attempts.
QUEUE_LOOKBACK_SECONDS=600
QUEUE_WAIT_SECONDS="${EUFY_WATCHDOG_QUEUE_WAIT_SECONDS:-240}"
QUEUE_POLL_SECONDS="${EUFY_WATCHDOG_QUEUE_POLL_SECONDS:-2}"

# One run at a time. A run can wait for the queue, and cron starts the next
# run after 10 minutes.
if command -v flock >/dev/null 2>&1; then
  exec 9>"$LOCK"
  flock -n 9 || exit 0
fi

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

# Count the emails that are queued and have no delivery result. Read the log
# only from the last container start: an email that an earlier restart dropped
# has no result line, and it must not hold this restart.
queued_emails() {
  since=$(( $(date +%s) - QUEUE_LOOKBACK_SECONDS ))
  started=$(docker inspect -f '{{.State.StartedAt}}' "$CONTAINER" 2>/dev/null)
  started_epoch=$(date -d "$started" +%s 2>/dev/null || echo 0)
  if [ "$started_epoch" -gt "$since" ]; then
    since="$started_epoch"
  fi
  docker logs --since "$since" "$CONTAINER" 2>&1 | awk '
    match($0, /notification_id=[A-Za-z0-9._:-]+/) {
      id = substr($0, RSTART + 16, RLENGTH - 16)
      if ($0 ~ /Queued .* email notification/) {
        queued[id] = 1
      } else if ($0 ~ /Email sent successfully|Error sending email/) {
        delete queued[id]
      }
    }
    END {
      count = 0
      for (id in queued) count++
      print count
    }'
}

waited=0
queued=$(queued_emails)
while [ "$queued" -gt 0 ] && [ "$waited" -lt "$QUEUE_WAIT_SECONDS" ]; do
  sleep "$QUEUE_POLL_SECONDS"
  waited=$((waited + QUEUE_POLL_SECONDS))
  queued=$(queued_emails)
done

if [ "$queued" -gt 0 ]; then
  logger -t eufy-push-watchdog \
    "Email queue not empty after ${waited}s; the restart drops $queued queued emails"
elif [ "$waited" -gt 0 ]; then
  logger -t eufy-push-watchdog "Waited ${waited}s for the email queue to become empty"
fi

date +%s > "$STAMP"
logger -t eufy-push-watchdog \
  "Detected $hits push-stall symptoms in the last $LOOKBACK; restarting $CONTAINER"
docker restart "$CONTAINER"
