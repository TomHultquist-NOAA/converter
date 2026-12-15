#!/usr/bin/env bash
# Dedicated, opt-in model-store publication; no conversion or GRIB download.
set -euo pipefail
umask 022
LANE="${1:-fast}"
case "$LANE" in fast|backfill) ;; *) echo 'Usage: run_evu_publish_cron.sh fast|backfill' >&2; exit 2;; esac
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
mkdir -p "$BASE_DIR/logs" "$BASE_DIR/work"
exec >>"$BASE_DIR/logs/async_publish_${LANE}_$(date -u +%Y%m%d_%H%M%S)_$$.log" 2>&1
printf 'ASYNCHRONOUS PUBLISH START %s lane=%s pid=%s\n' "$(date -u +%FT%TZ)" "$LANE" "$$"
CONVERTER_ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
[[ -r "$CONVERTER_ENV_FILE" ]] || { echo "Missing $CONVERTER_ENV_FILE" >&2; exit 2; }
set +u; source "$CONVERTER_ENV_FILE"; set -u
CONVERTER_CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
[[ -r "$CONVERTER_CONFIG_FILE" ]] || { echo "Missing $CONVERTER_CONFIG_FILE" >&2; exit 2; }
set +u; source "$CONVERTER_CONFIG_FILE"; set -u
PYTHON_BIN="${PYTHON_BIN:-python3}"
# v1.5.112: recovery mode is explicit and isolated from the destructive normal path.
if [[ "${EVU_RECOVERY_PUBLISH_ENABLED:-0}" == 1 ]]; then
  [[ "${NO_PUBLISH:-0}" == 1 && "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 0 ]] || {
    echo 'STOP: recovery publication requires normal publication OFF'; exit 2;
  }
  [[ "${REFS_PROB_PUBLISH:-0}" == 0 && "${NBM_PROB_PUBLISH:-0}" == 0 && "${SURFACE_WEATHER_PUBLISH:-0}" == 0 ]] || {
    echo 'STOP: independent publication flags must remain off'; exit 2;
  }
  # Serialize across cron hosts and across the old temporary scheduler.
  # Old scheduler MUST be removed from crontab before activation; its lock
  # is retained here to wait out any already-started run without killing it.
  exec 9>"$BASE_DIR/recovery_20261202/automated_recovery.lock"
  flock -n 9 || { echo 'Recovery publisher busy; skip'; exit 0; }
  if [[ "$(date -u +%M)" == 00 && -r "$BASE_DIR/cleanup_cron_logs.py" ]]; then
    "$PYTHON_BIN" "$BASE_DIR/cleanup_cron_logs.py" --logs-dir "$BASE_DIR/logs"       --retention-days "${EVU_PERF_RETENTION_DAYS:-14}" --prefix async_publish_fast || true
    "$PYTHON_BIN" "$BASE_DIR/cleanup_cron_logs.py" --logs-dir "$BASE_DIR/logs"       --retention-days "${EVU_PERF_RETENTION_DAYS:-14}" --prefix async_publish_backfill || true
  fi
  limit="${EVU_RECOVERY_FAST_MAX_STORES:-6}"
  if [[ "$LANE" == backfill ]]; then
    limit="${EVU_RECOVERY_BACKFILL_MAX_STORES:-1}"
    renice -n "${EVU_BACKFILL_NICE:-10}" -p "$$" >/dev/null 2>&1 || true
  fi
  args=(--lane "$LANE" --limit "$limit" --apply)
  [[ "${EVU_RECOVERY_PUBLISH_DRY_RUN:-0}" == 1 ]] && args=(--lane "$LANE" --limit "$limit" --check)
  "${PYTHON_BIN:-python3}" "$BASE_DIR/evu_recovery_live.py" "${args[@]}"
  printf 'RECOVERY-SAFE PUBLISH DONE %s lane=%s\n' "$(date -u +%FT%TZ)" "$LANE"
  exit 0
fi
if [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" != 1 ]]; then
  echo 'Dedicated publisher disabled; existing inline publisher remains authoritative'; exit 0
fi
if [[ "${NO_PUBLISH:-0}" == 1 ]]; then echo 'NO_PUBLISH=1; remote publication disabled'; exit 0; fi
[[ "${EVU_CONCURRENT_LANES:-0}" == 1 ]] || {
  echo 'Dedicated publication requires EVU_CONCURRENT_LANES=1'; exit 2;
}
PYTHON_BIN="${PYTHON_BIN:-python3}"
if [[ "$PYTHON_BIN" == */* ]]; then [[ -x "$PYTHON_BIN" ]] || exit 127
else PYTHON_BIN="$(command -v "$PYTHON_BIN")" || exit 127; fi
[[ -r "$BASE_DIR/evu_async_publisher.py" ]] || { echo 'Publisher module missing' >&2; exit 2; }
# Retain bounded per-invocation logs; run the directory scan only once per hour.
if [[ "$(date -u +%M)" == 00 && -r "$BASE_DIR/cleanup_cron_logs.py" ]]; then
  "$PYTHON_BIN" "$BASE_DIR/cleanup_cron_logs.py" --logs-dir "$BASE_DIR/logs" \
    --retention-days "${EVU_PERF_RETENTION_DAYS:-14}" --prefix async_publish_fast || true
  "$PYTHON_BIN" "$BASE_DIR/cleanup_cron_logs.py" --logs-dir "$BASE_DIR/logs" \
    --retention-days "${EVU_PERF_RETENTION_DAYS:-14}" --prefix async_publish_backfill || true
fi
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
WORK_ROOT="${WORK_ROOT:-$BASE_DIR/work}"
PROTECTED_CYCLES_FILE="${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}"
PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
exec 9>"$BASE_DIR/.evu_async_publish_${LANE}.lock"
flock -n 9 || { echo "Another $LANE publisher remains active; skipping without blocking conversion"; exit 0; }
if [[ "$LANE" == backfill ]]; then
  command -v renice >/dev/null && renice -n "${EVU_BACKFILL_NICE:-10}" -p "$$" >/dev/null 2>&1 || true
  WORKERS="${EVU_ASYNC_PUBLISH_BACKFILL_WORKERS:-1}"
  MAX_STORES="${EVU_ASYNC_PUBLISH_BACKFILL_MAX_STORES:-10}"
else
  WORKERS="${EVU_ASYNC_PUBLISH_FAST_WORKERS:-3}"
  MAX_STORES="${EVU_ASYNC_PUBLISH_FAST_MAX_STORES:-48}"
fi
args=(--lane "$LANE" --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT"
      --protected-cycles-file "$PROTECTED_CYCLES_FILE" --publish-host "$PUBLISH_HOST"
      --publish-dir "$PUBLISH_DIR" --workers "$WORKERS" --max-stores "$MAX_STORES"
      --catalog-workers "${EVU_ASYNC_PUBLISH_CATALOG_WORKERS:-4}"
      --retry-seconds "${EVU_ASYNC_PUBLISH_RETRY_SECONDS:-300}"
      --rrfs-retention "${RRFS_RETENTION_DAYS:-4}" --gfs-retention "${GFS_RETENTION_DAYS:-7}"
      --ai-retention "${AI_RETENTION_DAYS:-14}" --nbm-retention "${NBM_NDFD_RETENTION_DAYS:-4}")
if [[ "${EVU_ASYNC_PUBLISH_DRY_RUN:-0}" == 1 ]]; then args+=(--dry-run); fi
"$PYTHON_BIN" "$BASE_DIR/evu_async_publisher.py" "${args[@]}"
printf 'ASYNCHRONOUS PUBLISH DONE %s lane=%s\n' "$(date -u +%FT%TZ)" "$LANE"
