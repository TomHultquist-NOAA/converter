#!/usr/bin/env bash
# Independent official gettrk research worker. Do not run via mpirun: the
# upstream gettrk executable is serial. Parallel model/cycle workers each
# receive isolated run scripts, scratch space, and GRIB index files.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
mkdir -p "$BASE_DIR/logs"
CRON_HOST="$(hostname -s 2>/dev/null || echo unknown)"
[[ "$CRON_HOST" =~ ^[A-Za-z0-9_.-]+$ ]] || CRON_HOST=unknown
LOG_FILE="$BASE_DIR/logs/official_gettrk_$(date -u +%Y%m%d_%H%M%S)_${CRON_HOST}_$$.log"
# Dry-run is interactive: show the plan as well as retaining the log.
if [[ " $* " == *" --dry-run "* ]]; then
  exec > >(tee -a "$LOG_FILE") 2>&1
else
  exec >>"$LOG_FILE" 2>&1
fi
printf 'OFFICIAL GETTRK START %s UTC PID=%s\n' "$(date -u +%FT%TZ)" "$$"
[[ -r "$BASE_DIR/converter_cron_env.sh" ]] || { echo 'Missing captured converter runtime' >&2;exit 2; }
set +u; source "$BASE_DIR/converter_cron_env.sh"; set -u
CONVERTER_CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
if [[ -r "$CONVERTER_CONFIG_FILE" ]]; then set +u;source "$CONVERTER_CONFIG_FILE";set -u;fi
# Reuse selected native compressed GRIB2 messages across forecast converters
# and official gettrk. This is a bounded TEMPORARY cache, never research data.
EVU_GRIB_CACHE_ENABLED="${EVU_GRIB_CACHE_ENABLED:-1}"
EVU_GRIB_CACHE_ROOT="${EVU_GRIB_CACHE_ROOT:-$BASE_DIR/work/shared_grib_cache}"
EVU_GRIB_CACHE_TTL_HOURS="${EVU_GRIB_CACHE_TTL_HOURS:-36}"
EVU_GRIB_CACHE_MAX_GIB="${EVU_GRIB_CACHE_MAX_GIB:-4}"
export EVU_BASE_DIR="$BASE_DIR" EVU_GRIB_CACHE_ENABLED EVU_GRIB_CACHE_ROOT EVU_GRIB_CACHE_TTL_HOURS EVU_GRIB_CACHE_MAX_GIB
[[ "${OFFICIAL_GETTRK_ENABLED:-1}" == 1 ]] || { echo 'Official tracking disabled';exit 0; }
# Legacy Zarr low detector is retired; only OFFICIAL_GETTRK_ENABLED controls this worker.
PYTHON_BIN="${PYTHON_BIN:-python3}"
WGRIB2_BIN="${WGRIB2_BIN:-$(command -v wgrib2 || true)}"
[[ -x "$PYTHON_BIN" && -x "$WGRIB2_BIN" ]] || { echo 'Python/wgrib2 unavailable in captured runtime' >&2;exit 127; }
[[ -r "$BASE_DIR/case_cron_coordination.sh" ]] || { echo 'Missing case/cron coordination script' >&2;exit 2; }
source "$BASE_DIR/case_cron_coordination.sh"
if ! acquire_cron_case_gate "$BASE_DIR"; then echo 'Historical case has priority; official tracker skipped';exit 0;fi
exec 9>"$BASE_DIR/.official_gettrk.lock"
if ! flock -n 9;then echo 'Previous official tracker still active; skipping duplicate poll';exit 0;fi
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
OFFICIAL_GETTRK_ROOT="${OFFICIAL_GETTRK_ROOT:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/gettrk_test/GFDL-VortexTracker}"
OFFICIAL_TRACK_ARCHIVE_ROOT="${OFFICIAL_TRACK_ARCHIVE_ROOT:-$BASE_DIR/low_track_research_archive/official_gettrk}"
OFFICIAL_TRACK_BACKUP_ROOT="${OFFICIAL_TRACK_BACKUP_ROOT:-$BASE_DIR/low_track_research_backup/official_gettrk}"
OFFICIAL_TRACK_WORK_ROOT="${OFFICIAL_TRACK_WORK_ROOT:-$BASE_DIR/work/official_gettrk}"
OFFICIAL_TRACK_WORKERS="${OFFICIAL_TRACK_WORKERS:-2}"
OFFICIAL_TRACK_MAX_CYCLES="${OFFICIAL_TRACK_MAX_CYCLES:-8}"
# Bound per-cycle forecast-hour staging and shared total I/O concurrency.
OFFICIAL_TRACK_STAGE_WORKERS="${OFFICIAL_TRACK_STAGE_WORKERS:-4}"
OFFICIAL_TRACK_STAGE_TOTAL_WORKERS="${OFFICIAL_TRACK_STAGE_TOTAL_WORKERS:-8}"
OFFICIAL_TRACK_TIMEOUT_SECONDS="${OFFICIAL_TRACK_TIMEOUT_SECONDS:-10800}"
PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
# Match the established converter profiler.  Enable with EVU_PERF_ENABLED=1.
# Sampling uses Linux /proc and measures the Python worker plus gettrk children.
EVU_PERF_ENABLED="${EVU_PERF_ENABLED:-0}"
EVU_PERF_SAMPLE_SECONDS="${EVU_PERF_SAMPLE_SECONDS:-5}"
EVU_PERF_RETENTION_DAYS="${EVU_PERF_RETENTION_DAYS:-7}"
EVU_PERF_LOG_DIR="${EVU_PERF_LOG_DIR:-$BASE_DIR/logs/performance}"
export EVU_PERF_ENABLED EVU_PERF_SAMPLE_SECONDS EVU_PERF_RETENTION_DAYS EVU_PERF_LOG_DIR
# Only operational logs expire; raw ATCF/SQLite and compact science metadata
# are retained indefinitely. The shared flock is already held here, so
# pruning cannot race another instance of this cron worker.
OFFICIAL_TRACK_LOG_RETENTION_DAYS="${OFFICIAL_TRACK_LOG_RETENTION_DAYS:-7}"
OFFICIAL_TRACK_ORPHAN_WORK_DAYS="${OFFICIAL_TRACK_ORPHAN_WORK_DAYS:-7}"
OFFICIAL_TRACK_CRON_CAPTURE_MAX_MIB="${OFFICIAL_TRACK_CRON_CAPTURE_MAX_MIB:-8}"
# A plan/dry-run must not delete old log files as a side effect.
log_cleanup_args=()
if [[ " $* " == *" --dry-run "* ]]; then log_cleanup_args+=(--dry-run); fi
if [[ -r "$BASE_DIR/cleanup_cron_logs.py" ]]; then
  "$PYTHON_BIN" "$BASE_DIR/cleanup_cron_logs.py" \
    --logs-dir "$BASE_DIR/logs" --retention-days "$OFFICIAL_TRACK_LOG_RETENTION_DAYS" \
    --prefix official_gettrk "${log_cleanup_args[@]}" || echo 'WARNING: dated official tracker log cleanup failed' >&2
fi
if [[ -r "$BASE_DIR/cleanup_official_tracker_logs.py" ]]; then
  "$PYTHON_BIN" "$BASE_DIR/cleanup_official_tracker_logs.py" \
    --archive-root "$OFFICIAL_TRACK_ARCHIVE_ROOT" \
    --backup-root "$OFFICIAL_TRACK_BACKUP_ROOT" \
    --work-root "$OFFICIAL_TRACK_WORK_ROOT" \
    --performance-dir "$EVU_PERF_LOG_DIR" \
    --cron-capture "$BASE_DIR/low_tracks_cron.log" \
    --retention-days "$OFFICIAL_TRACK_LOG_RETENTION_DAYS" \
    --perf-retention-days "$EVU_PERF_RETENTION_DAYS" \
    --orphan-work-days "$OFFICIAL_TRACK_ORPHAN_WORK_DAYS" \
    --capture-max-mib "$OFFICIAL_TRACK_CRON_CAPTURE_MAX_MIB" "${log_cleanup_args[@]}" \
    || echo 'WARNING: official tracker archive log cleanup failed' >&2
fi
NO_PUBLISH="${NO_PUBLISH:-0}"
OFFICIAL_TRACK_ALLOW_REMOTE="${OFFICIAL_TRACK_ALLOW_REMOTE:-1}"
export OFFICIAL_TRACK_ALLOW_REMOTE AI_SOURCE_MODE AI_AIGFS_LOCAL_BASE AI_AIGEFS_LOCAL_BASE AI_HGEFS_LOCAL_BASE
export GFS_V17_BASE_DIR OFFICIAL_GFS_V16_LOCAL_TEMPLATE OFFICIAL_GFS_V16_BASE_URL AI_EAGLE_SOLO_BASE AI_EAGLE_MEMBER000_BASE AI_GEFS_BASE
args=(--output-root "$OUTPUT_ROOT" --archive-root "$OFFICIAL_TRACK_ARCHIVE_ROOT"
      --backup-root "$OFFICIAL_TRACK_BACKUP_ROOT" --work-root "$OFFICIAL_TRACK_WORK_ROOT"
      --tracker-root "$OFFICIAL_GETTRK_ROOT" --wgrib2 "$WGRIB2_BIN"
      --max-cycles "$OFFICIAL_TRACK_MAX_CYCLES" --workers "$OFFICIAL_TRACK_WORKERS"
      --stage-workers "$OFFICIAL_TRACK_STAGE_WORKERS"
      --stage-total-workers "$OFFICIAL_TRACK_STAGE_TOTAL_WORKERS"
      --timeout-seconds "$OFFICIAL_TRACK_TIMEOUT_SECONDS"
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR")
[[ "$NO_PUBLISH" == 1 ]] && args+=(--no-publish)
[[ "$#" -lt 1 ]] || args+=("$@")
"$PYTHON_BIN" "$BASE_DIR/official_gettrk_pipeline.py" "${args[@]}"
"$PYTHON_BIN" "$BASE_DIR/official_gettrk_archive.py" --audit \
  --output-root "$OUTPUT_ROOT" --archive-root "$OFFICIAL_TRACK_ARCHIVE_ROOT" \
  --backup-root "$OFFICIAL_TRACK_BACKUP_ROOT"
printf 'OFFICIAL GETTRK END %s UTC\n' "$(date -u +%FT%TZ)"
