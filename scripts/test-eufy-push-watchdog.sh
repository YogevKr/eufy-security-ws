#!/bin/bash
# Tests for eufy-push-watchdog.sh. Docker, logger, and sleep are stand-ins.
#   bash scripts/test-eufy-push-watchdog.sh
set -eu

script_dir="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT
mkdir -p "$tmp_dir/bin"

# docker logs --since 15m ...  -> the symptom log
# docker logs --since EPOCH ... -> queue log number N, where N is the call number
cat >"$tmp_dir/bin/docker" <<'MOCK'
#!/bin/bash
case "$1" in
  logs)
    if [ "$3" = "15m" ]; then
      cat "$MOCK_DIR/symptoms.log"
      exit 0
    fi
    printf '%s\n' "$3" >>"$MOCK_DIR/since.args"
    calls=$(cat "$MOCK_DIR/queue.calls" 2>/dev/null || echo 0)
    calls=$((calls + 1))
    printf '%s' "$calls" >"$MOCK_DIR/queue.calls"
    file="$MOCK_DIR/queue.$calls.log"
    [ -f "$file" ] || file="$MOCK_DIR/queue.last.log"
    cat "$file"
    ;;
  inspect) printf '%s\n' "${MOCK_STARTED:-}" ;;
  restart)
    printf '%s\n' "$(cat "$MOCK_DIR/queue.calls" 2>/dev/null || echo 0)" >"$MOCK_DIR/restart.at-call"
    ;;
  *) exit 1 ;;
esac
MOCK
cat >"$tmp_dir/bin/logger" <<'MOCK'
#!/bin/bash
shift 2
printf '%s\n' "$*" >>"$MOCK_DIR/logger.out"
MOCK
cat >"$tmp_dir/bin/sleep" <<'MOCK'
#!/bin/bash
exit 0
MOCK
chmod +x "$tmp_dir/bin/docker" "$tmp_dir/bin/logger" "$tmp_dir/bin/sleep"

case_dir=""
new_case() {
  case_dir="$tmp_dir/case.$1"
  mkdir -p "$case_dir"
  printf '%s\n' \
    "<Error><Code>AccessDenied</Code><Message>Request has expired</Message>" \
    "<Error><Code>AccessDenied</Code><Message>Request has expired</Message>" \
    "<Error><Code>AccessDenied</Code><Message>Request has expired</Message>" >"$case_dir/symptoms.log"
  : >"$case_dir/queue.last.log"
}

run_watchdog() {
  PATH="$tmp_dir/bin:$PATH" \
    MOCK_DIR="$case_dir" \
    MOCK_STARTED="${TEST_STARTED:-}" \
    EUFY_WATCHDOG_STAMP="$case_dir/stamp" \
    EUFY_WATCHDOG_LOCK="$case_dir/lock" \
    EUFY_WATCHDOG_QUEUE_WAIT_SECONDS="${TEST_WAIT_SECONDS:-240}" \
    EUFY_WATCHDOG_QUEUE_POLL_SECONDS=2 \
    bash "$script_dir/eufy-push-watchdog.sh"
}

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  [ -f "$case_dir/logger.out" ] && cat "$case_dir/logger.out" >&2
  exit 1
}

queued_line() { printf 'INFO Queued Person Detected email notification notification_id=%s for Parking (T1)\n' "$1"; }
sent_line() { printf 'INFO Email sent successfully notification_id=%s attempt=1/3: 250 OK\n' "$1"; }
failed_line() { printf 'ERROR Error sending email notification_id=%s attempts=3\n' "$1"; }
attempt_line() { printf 'WARN Email delivery attempt failed notification_id=%s attempt=1/3\n' "$1"; }

# 1. No stall symptoms: no restart.
new_case no-symptoms
printf 'INFO all good\n' >"$case_dir/symptoms.log"
run_watchdog
[ ! -f "$case_dir/restart.at-call" ] || fail "restart without stall symptoms"

# 1b. A stale picture pointer is the normal condition, not a stall symptom.
new_case stale-pointer-only
printf '%s\n' \
  "WARN Stale snapshot path for Person Detected on Front Door" \
  "WARN Stale snapshot path for Motion Detected on Front Door" \
  "WARN Stale snapshot path for Person Detected on Doorbell" \
  "WARN Stale snapshot path for Motion Detected on Doorbell" >"$case_dir/symptoms.log"
run_watchdog
[ ! -f "$case_dir/restart.at-call" ] || fail "restart for stale picture pointers"

# 2. Stall symptoms and an empty queue: restart immediately.
new_case empty-queue
{ queued_line a; sent_line a; queued_line b; attempt_line b; failed_line b; } >"$case_dir/queue.last.log"
run_watchdog
[ "$(cat "$case_dir/restart.at-call" 2>/dev/null)" = "1" ] || fail "expected a restart after one queue check"
[ -f "$case_dir/stamp" ] || fail "expected a restart stamp"
if grep -q "Waited\|not empty" "$case_dir/logger.out"; then fail "no wait message expected"; fi

# 3. A queued email holds the restart until its delivery result arrives.
new_case wait-for-delivery
queued_line c >"$case_dir/queue.1.log"
{ queued_line c; attempt_line c; } >"$case_dir/queue.2.log"
{ queued_line c; attempt_line c; sent_line c; } >"$case_dir/queue.3.log"
{ queued_line c; attempt_line c; sent_line c; } >"$case_dir/queue.last.log"
run_watchdog
[ "$(cat "$case_dir/restart.at-call" 2>/dev/null)" = "3" ] || fail "expected the restart only after the delivery result"
grep -q "Waited 4s for the email queue to become empty" "$case_dir/logger.out" || fail "expected the wait message"

# 4. The queue does not become empty: restart after the wait limit, and log the loss.
new_case wait-limit
{ queued_line d; queued_line e; sent_line e; queued_line f; } >"$case_dir/queue.last.log"
TEST_WAIT_SECONDS=6 run_watchdog
[ "$(cat "$case_dir/restart.at-call" 2>/dev/null)" = "4" ] || fail "expected the restart after the wait limit"
grep -q "Email queue not empty after 6s; the restart drops 2 queued emails" "$case_dir/logger.out" ||
  fail "expected the message about dropped emails"

# 5. Inside the cooldown: no queue check and no restart.
new_case cooldown
date +%s >"$case_dir/stamp"
run_watchdog
[ ! -f "$case_dir/restart.at-call" ] || fail "restart inside the cooldown"
[ ! -f "$case_dir/queue.calls" ] || fail "queue check inside the cooldown"

# 6. The queue check reads the log from the last container start, so an email
# that an earlier restart dropped does not hold this restart.
if date -d '2026-01-01T00:00:00Z' +%s >/dev/null 2>&1; then
  new_case since-start
  started_epoch=$(( $(date +%s) - 60 ))
  TEST_STARTED="$(date -u -d "@$started_epoch" +%Y-%m-%dT%H:%M:%S.000000000Z)" run_watchdog
  [ "$(cat "$case_dir/since.args")" = "$started_epoch" ] || fail "expected the queue check to start at the container start"

  new_case since-lookback
  before=$(( $(date +%s) - 600 ))
  TEST_STARTED="2026-01-01T00:00:00.000000000Z" run_watchdog
  since="$(cat "$case_dir/since.args")"
  [ "$since" -ge "$before" ] && [ "$since" -le "$((before + 5))" ] || fail "expected the queue check to start 600 seconds back"
else
  printf 'skipped: container start cases need a date command with -d\n'
fi

printf 'watchdog tests passed\n'
