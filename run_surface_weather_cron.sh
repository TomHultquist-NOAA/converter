#!/usr/bin/env bash
# Dedicated, independently scheduled OMD EVU surface-weather producer.
# Deploy through ONE crontab entry; the converter/analysis crons no longer call it.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
CONFIG="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
RUNTIME="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
mkdir -p "$BASE_DIR/logs" "$BASE_DIR/work"
LOGFILE="$BASE_DIR/logs/surface_weather_$(date -u +%Y%m%d_%H%M%S)_$(hostname -s)_$$.log"
exec >>"$LOGFILE" 2>&1
START_EPOCH=$(date +%s)
END_RESULT=failed
finish() {
  local rc=$?
  trap - EXIT
  local elapsed=$(( $(date +%s) - START_EPOCH ))
  echo "SURFACE WEATHER END $(date -u +%FT%TZ) result=$END_RESULT rc=$rc elapsed_seconds=$elapsed"
  exit "$rc"
}
trap finish EXIT
# Use the same captured WCOSS2 runtime as the model converter: avoid invoking
# the interactive module command or guessing Python dependencies.
if [[ ! -r "$RUNTIME" ]]; then
  echo "ERROR: missing captured converter runtime: $RUNTIME" >&2
  exit 2
fi
set +u; source "$RUNTIME"; set -u
if [[ -r "$CONFIG" ]]; then
  set +u; source "$CONFIG"; set -u
fi
if [[ "${SURFACE_WEATHER_ENABLED:-1}" != 1 ]]; then
  END_RESULT=disabled
  echo 'Surface weather disabled by SURFACE_WEATHER_ENABLED; no processing.'
  exit 0
fi
PYTHON_BIN="${PYTHON_BIN:-python3}"
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  echo "ERROR: Python binary unavailable: $PYTHON_BIN" >&2
  exit 127
fi
# Honor the historical-case exclusive execution gate. The original independent
# job only held its own lock and could read half-updated historical Zarr.
if [[ ! -r "$BASE_DIR/case_cron_coordination.sh" ]]; then
  echo 'ERROR: missing shared case/cron coordination script' >&2
  exit 2
fi
source "$BASE_DIR/case_cron_coordination.sh"
if ! acquire_cron_case_gate "$BASE_DIR"; then
  END_RESULT=skipped_case
  echo 'Surface-weather scan skipped while a historical case is updating stores.'
  exit 0
fi
DATA_ROOT="${SURFACE_WEATHER_ZARR_ROOT:-$BASE_DIR/zarr}"
WEATHER_ROOT="${SURFACE_WEATHER_OUTPUT_ROOT:-$BASE_DIR/surface_weather}"
PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
mkdir -p "$WEATHER_ROOT"
# All hosts share this lock; no simultaneous Zarr scanning, cursor writes,
# cleanup or publication from concurrent cron and manual invocations.
exec 9>"$BASE_DIR/work/surface_weather.lock"
if ! flock -n 9; then
  END_RESULT=locked
  echo 'Surface weather already running on a frontend; will retry next cron.'
  exit 0
fi
# Defend against accidental non-numeric settings before invoking the generator.
for setting in SURFACE_WEATHER_MAX_STORES SURFACE_WEATHER_MAX_NEW_HOURS SURFACE_WEATHER_HOURS_PER_STORE SURFACE_WEATHER_MAX_POINTS SURFACE_WEATHER_MAX_RUNTIME_SECONDS; do
  value="${!setting:-}"
  if [[ -n "$value" && ! "$value" =~ ^[0-9]+$ ]]; then
    echo "ERROR: $setting must be a nonnegative integer, got '$value'" >&2
    exit 2
  fi
done
echo "SURFACE WEATHER START $(date -u +%FT%TZ) host=$(hostname -s) source=$DATA_ROOT output=$WEATHER_ROOT"
"$PYTHON_BIN" "$BASE_DIR/surface_weather_analysis.py" --scan-root "$DATA_ROOT" --output-dir "$WEATHER_ROOT" \
  --max-stores "${SURFACE_WEATHER_MAX_STORES:-48}" --max-new-hours "${SURFACE_WEATHER_MAX_NEW_HOURS:-8}" \
  --max-points "${SURFACE_WEATHER_MAX_POINTS:-90000}" --max-hours-per-store "${SURFACE_WEATHER_HOURS_PER_STORE:-2}" \
  --max-runtime-seconds "${SURFACE_WEATHER_MAX_RUNTIME_SECONDS:-240}" \
  --status-json "$BASE_DIR/logs/surface_weather_status.json"
# GeoJSON is an ephemeral viewer cache, not durable research material.
SURFACE_WEATHER_RETENTION_DAYS="${SURFACE_WEATHER_RETENTION_DAYS:-10}"
if [[ "$SURFACE_WEATHER_RETENTION_DAYS" =~ ^[0-9]+$ ]] && (( SURFACE_WEATHER_RETENTION_DAYS >= 2 && SURFACE_WEATHER_RETENTION_DAYS <= 60 )); then
  find "$WEATHER_ROOT" -maxdepth 1 -name '*.geojson' -type f -mtime +"$SURFACE_WEATHER_RETENTION_DAYS" -delete
else
  echo "WARNING: invalid SURFACE_WEATHER_RETENTION_DAYS=$SURFACE_WEATHER_RETENTION_DAYS, skipped cleanup" >&2
fi
# Dedicated, non-official F000 analysis-center histories. These are rebuilt
# after the surface-weather analysis scan; no interaction with official gettrk
# archive, ATCF records, or forecast tracks.
"$PYTHON_BIN" "$BASE_DIR/build_f000_analysis_tracks.py" \
  --surface-weather-root "$WEATHER_ROOT" --output-root "$DATA_ROOT" \
  --days "$SURFACE_WEATHER_RETENTION_DAYS"
if [[ "${SURFACE_WEATHER_PUBLISH:-1}" == 1 && "${NO_PUBLISH:-0}" != 1 ]]; then
  if [[ -z "$PUBLISH_HOST" || -z "$PUBLISH_DIR" ]]; then
    echo 'ERROR: surface weather publication requires PUBLISH_HOST and PUBLISH_DIR' >&2
    exit 2
  fi
  if ! command -v rsync >/dev/null 2>&1; then
    echo 'ERROR: rsync unavailable for surface weather publication' >&2
    exit 127
  fi
  if [[ ! "$PUBLISH_DIR" =~ ^/[A-Za-z0-9_/.-]+$ ]]; then
    echo 'ERROR: unsafe PUBLISH_DIR: expected simple absolute path' >&2
    exit 2
  fi
  ssh -o BatchMode=yes -- "$PUBLISH_HOST" "mkdir -p '$PUBLISH_DIR/surface_weather' && chmod 755 '$PUBLISH_DIR/surface_weather'"
  rsync -az --chmod=F644,D755 --delete --exclude='.surface_weather_scan_cursor' -- "$WEATHER_ROOT/" "$PUBLISH_HOST:$PUBLISH_DIR/surface_weather/"
  # Do not rsync --delete across low_tracks: official gettrk owns the
  # forecast-track products and mixed-version catalog in that directory.
  ssh -o BatchMode=yes -- "$PUBLISH_HOST" "mkdir -p '$PUBLISH_DIR/low_tracks' && chmod 755 '$PUBLISH_DIR/low_tracks'"
  rsync -az --chmod=F644,D755 -- "$DATA_ROOT/low_tracks/analysis_f000_rap_surface.json" \
    "$DATA_ROOT/low_tracks/analysis_f000_gfs_v16.json" "$PUBLISH_HOST:$PUBLISH_DIR/low_tracks/"
fi
END_RESULT=completed
echo "SURFACE WEATHER FINISH $(date -u +%FT%TZ)"
