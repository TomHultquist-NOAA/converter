#!/usr/bin/env bash
# OMD EVU: scheduled RZDM-only retention, independent of converter lanes.
# Run by cron; never touches local WCOSS2 Zarr or runtime converter settings.
set -euo pipefail
umask 022
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
LOG_DIR="$BASE_DIR/logs"
mkdir -p "$LOG_DIR"
STAMP="$(date -u +%Y%m%d_%H%M%S)"
LOG_FILE="$LOG_DIR/rzdm_retention_auto_${STAMP}_$$.log"
# Keep console quiet during normal cron operation; record all SSH/worker output.
exec >"$LOG_FILE" 2>&1
printf 'START scheduled RZDM retention UTC=%s pid=%s\n' "$(date -u +%FT%TZ)" "$$"
if [[ ! -x "$BASE_DIR/run_rzdm_retention.sh" ]]; then
  echo 'ERROR: missing executable RZDM retention runner' >&2
  exit 2
fi
# The remote retention worker permits 1..500 per invocation; a 400-item limit
# clears a legacy backlog over several safe runs and caps each SSH operation.
# Retention DAYS are still loaded from live converter configuration by the retention driver.
export RZDM_RETENTION_MAX_REMOVALS="${RZDM_RETENTION_MAX_REMOVALS:-400}"
export RZDM_RETENTION_DETAILS="${RZDM_RETENTION_DETAILS:-0}"
if [[ ! "$RZDM_RETENTION_MAX_REMOVALS" =~ ^[0-9]+$ ]] ||
   (( RZDM_RETENTION_MAX_REMOVALS < 1 || RZDM_RETENTION_MAX_REMOVALS > 500 )); then
  echo 'ERROR: RZDM_RETENTION_MAX_REMOVALS must be 1..500' >&2; exit 2
fi
# Low priority by default, so the real-time converter retains compute priority.
if command -v renice >/dev/null 2>&1; then
  renice -n "${RZDM_RETENTION_NICE:-15}" -p "$$" >/dev/null 2>&1 || true
fi
rc=0
"$BASE_DIR/run_rzdm_retention.sh" --apply || rc=$?
result="$(grep '^RESULT removed=' "$LOG_FILE" | tail -n 1 || true)"
if (( rc != 0 )) || [[ -z "$result" ]]; then
  (( rc != 0 )) || rc=1
  printf 'ERROR scheduled retention failed or returned no completion summary rc=%s\n' "$rc" >&2
  printf 'FAIL UTC=%s exit=%s log=%s\n' "$(date -u +%FT%TZ)" "$rc" "$LOG_FILE" >"$LOG_DIR/rzdm_retention_auto_last_status.txt"
  exit "${rc:-1}"
fi
status="SUCCESS UTC=$(date -u +%FT%TZ) $result"
printf '%s\n' "$status" >"$LOG_DIR/.rzdm_retention_auto_last_status.tmp.$$"
mv -f "$LOG_DIR/.rzdm_retention_auto_last_status.tmp.$$" "$LOG_DIR/rzdm_retention_auto_last_status.txt"
printf '%s\n' "$status"
# Only this job's logs are aged out. Forecast data and other logs are untouched.
find "$LOG_DIR" -maxdepth 1 -type f -name 'rzdm_retention_auto_*.log' -mtime +14 -delete
