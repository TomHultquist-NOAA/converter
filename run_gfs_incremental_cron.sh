#!/usr/bin/env bash
# Optional independent GFS v16/v17 poller; run every 30 minutes.
# Runs only forecast conversion; the established verification pipeline owns analyses.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
EVU_FAST_ONLY=0
EVU_BACKFILL_ONLY=0
case "${1:-}" in
  --fast-only) EVU_FAST_ONLY=1; shift ;;
  --backfill-only) EVU_BACKFILL_ONLY=1; shift ;;
  '') ;;
  *) echo "Unknown GFS cron option: $1" >&2; exit 2 ;;
esac
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
LOG_DIR="$BASE_DIR/logs"
mkdir -p "$LOG_DIR"
CRON_HOST="$(hostname -s 2>/dev/null || echo unknown)"
[[ "$CRON_HOST" =~ ^[A-Za-z0-9_.-]+$ ]] || CRON_HOST=unknown
exec >>"$LOG_DIR/gfs_incremental_$(date -u +%Y%m%d_%H%M%S)_${CRON_HOST}_$$.log" 2>&1
printf 'GFS POLL START %s UTC pid=%s\n' "$(date -u +%FT%TZ)" "$$"
CONVERTER_ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
if [[ ! -r "$CONVERTER_ENV_FILE" ]]; then echo "Missing $CONVERTER_ENV_FILE" >&2; exit 2; fi
set +u; source "$CONVERTER_ENV_FILE"; set -u
CONVERTER_CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
if [[ -r "$CONVERTER_CONFIG_FILE" ]]; then
  set +u; source "$CONVERTER_CONFIG_FILE"; set -u
# Reuse selected native compressed GRIB2 messages across forecast converters
# and official gettrk. This is a bounded TEMPORARY cache, never research data.
EVU_GRIB_CACHE_ENABLED="${EVU_GRIB_CACHE_ENABLED:-1}"
EVU_GRIB_CACHE_ROOT="${EVU_GRIB_CACHE_ROOT:-$BASE_DIR/work/shared_grib_cache}"
EVU_GRIB_CACHE_TTL_HOURS="${EVU_GRIB_CACHE_TTL_HOURS:-36}"
EVU_GRIB_CACHE_MAX_GIB="${EVU_GRIB_CACHE_MAX_GIB:-4}"
export EVU_BASE_DIR="$BASE_DIR" EVU_GRIB_CACHE_ENABLED EVU_GRIB_CACHE_ROOT EVU_GRIB_CACHE_TTL_HOURS EVU_GRIB_CACHE_MAX_GIB
fi
[[ "${GFS_ENABLED:-1}" == 1 ]] || { echo 'GFS workflow disabled'; exit 0; }
PYTHON_BIN="${PYTHON_BIN:-python3}"
WGRIB2_BIN="${WGRIB2_BIN:-}"
if [[ ! -x "$PYTHON_BIN" || ! -x "$WGRIB2_BIN" ]]; then
  echo 'Capture the executable paths in the shared runtime environment before running GFS' >&2; exit 127
fi
source "$BASE_DIR/case_cron_coordination.sh"
EVU_CONCURRENT_LANES="${EVU_CONCURRENT_LANES:-0}"
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 0 ]]; then EVU_BACKFILL_ONLY=1; fi
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then
  # Do not use global resource quotas; lower CPU priority for background work.
  if command -v renice >/dev/null 2>&1; then
    renice -n "${EVU_BACKFILL_NICE:-10}" -p "$$" >/dev/null 2>&1 || true
  fi
fi
if [[ "$EVU_FAST_ONLY" == 1 ]]; then EVU_CRON_PRIORITY_FAST=1 EVU_CRON_PRIORITY_KIND=gfs; fi
if [[ "$EVU_CONCURRENT_LANES" != 1 ]]; then
  if ! acquire_cron_case_gate "$BASE_DIR"; then
    echo 'GFS poll skipped: historical-case priority'; exit 0
  fi
  exec 9>"$BASE_DIR/.gfs_incremental.lock"
  if ! flock -n 9; then
    if [[ "$EVU_FAST_ONLY" == 1 ]]; then evu_priority_request "$BASE_DIR" gfs || true; fi
    echo 'GFS poll skipped: prior poll still active'; exit 0
  fi
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then evu_priority_ack "$BASE_DIR" gfs || true; fi
else
  echo "CONCURRENT LANES: operational cycle and older-cycle backfill use separate ownership locks"
fi
GFS_MODELS="${GFS_MODELS:-all}"
GFS_LAG_HOURS="${GFS_LAG_HOURS:-3.5}"
GFS_CATCHUP_CYCLES="${GFS_CATCHUP_CYCLES:-8}"
GFS_WORKERS="${GFS_WORKERS:-4}"
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then
  GFS_WORKERS="${EVU_BACKFILL_GFS_WORKERS:-2}"
  echo "Reserved operational capacity: GFS backfill workers=$GFS_WORKERS"
fi
GFS_MAX_HOUR_JOBS="${GFS_MAX_HOUR_JOBS:-0}"
GFS_RETRY_MINUTES="${GFS_RETRY_MINUTES:-45}"
RETENTION_DAYS="${GFS_RETENTION_DAYS:-${RETENTION_DAYS:-7}}"
if [[ ! "$RETENTION_DAYS" =~ ^[0-9]+$ ]] || (( RETENTION_DAYS < 1 || RETENTION_DAYS > 366 )); then echo "Invalid GFS retention" >&2; exit 2; fi
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
WORK_ROOT="${WORK_ROOT:-$BASE_DIR/work}"
PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
PROTECTED_CYCLES_FILE="${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}"
GFS_V17_BASE_DIR="${GFS_V17_BASE_DIR:-/lfs/h2/emc/gfstemp/emc.global/comroot/retrov17_01_realtime}"
NO_PUBLISH="${NO_PUBLISH:-0}"
# Dedicated model publisher owns store/catalog transfers when explicitly enabled.
# Data conversion, per-cycle ownership, and independent backfill continue normally.
if [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 ]]; then
  NO_PUBLISH=1
  export EVU_CRON_ASYNC_CATALOG_OWNER=1
  echo 'DEDICATED MODEL PUBLICATION: inline store uploads disabled'
fi
GFS_SKIP_PROFILES="${GFS_SKIP_PROFILES:-0}"
GFS_MARINE_ENABLED="${GFS_MARINE_ENABLED:-1}"
GFS_MATERIALIZE_DIFFERENCES="${GFS_MATERIALIZE_DIFFERENCES:-0}"
# Whole-cron performance monitoring (same reporting directory and limits as
# the other incremental wrapper). The sampler observes the GFS process tree;
# it never limits workers or changes forecast selection.
EVU_PERF_ENABLED="${EVU_PERF_ENABLED:-0}"
EVU_PERF_SAMPLE_SECONDS="${EVU_PERF_SAMPLE_SECONDS:-5}"
EVU_PERF_RETENTION_DAYS="${EVU_PERF_RETENTION_DAYS:-$RETENTION_DAYS}"
EVU_PERF_LOG_DIR="${EVU_PERF_LOG_DIR:-$BASE_DIR/logs/performance}"
export EVU_PERF_ENABLED EVU_PERF_SAMPLE_SECONDS EVU_PERF_RETENTION_DAYS EVU_PERF_LOG_DIR
GFS_PERF_MONITOR_PID=""
gfs_perf_cleanup() {
  if [[ -n "${GFS_PERF_MONITOR_PID:-}" ]]; then
    kill -TERM "$GFS_PERF_MONITOR_PID" 2>/dev/null || true
    wait "$GFS_PERF_MONITOR_PID" 2>/dev/null || true
  fi
}
trap gfs_perf_cleanup EXIT
if [[ "$EVU_PERF_ENABLED" == 1 && -r "$BASE_DIR/perf_monitor.py" ]]; then
  if mkdir -p "$EVU_PERF_LOG_DIR" 2>/dev/null; then
    "$PYTHON_BIN" "$BASE_DIR/perf_monitor.py" --watch-pid "$$" \
      --label "gfs_incremental_cron" --log-dir "$EVU_PERF_LOG_DIR" \
      --interval "$EVU_PERF_SAMPLE_SECONDS" --retention-days "$EVU_PERF_RETENTION_DAYS" &
    GFS_PERF_MONITOR_PID=$!
  else
    echo "WARNING: GFS performance log directory unavailable: $EVU_PERF_LOG_DIR" >&2
  fi
fi
# GFS has an independent poller; prune its dated logs on every run instead
# of relying solely on the separate daily model-retention sweep.
# Failure to prune logs must not prevent forecast conversion.
if ! "$PYTHON_BIN" "$BASE_DIR/cleanup_cron_logs.py" \
    --logs-dir "$LOG_DIR" --retention-days "$RETENTION_DAYS" --prefix gfs_incremental; then
  echo 'WARNING: GFS cron log retention did not complete' >&2
fi
# Enumerate the latest possible finished cycle plus older cycles.  Missed and
# delayed runs are checked again on subsequent polls without resetting hours.
# The dedicated realtime lane polls initial forecasts before the conservative
# full/backfill eligibility lag. Missing source files remain retryable.
GFS_DISCOVERY_LAG_HOURS="${GFS_LAG_HOURS}"
# Backfill and realtime must use the same cycle clock: the previous
# operational cycle becomes eligible as soon as its successor takes over.
if [[ "$EVU_CONCURRENT_LANES" == 1 && ( "$EVU_FAST_ONLY" == 1 || "${EVU_RECENT_BACKFILL_ENABLED:-1}" == 1 ) ]]; then
  GFS_DISCOVERY_LAG_HOURS="${EVU_GFS_OPERATIONAL_LAG_HOURS:-0.5}"
fi
echo "GFS discovery lag=${GFS_DISCOVERY_LAG_HOURS}h lane=$([[ "$EVU_FAST_ONLY" == 1 ]] && echo realtime || echo backfill)"
CYCLE_CHOICES=$("$PYTHON_BIN" - "$GFS_DISCOVERY_LAG_HOURS" "$GFS_CATCHUP_CYCLES" <<'PY'
import datetime as d,sys
lag=float(sys.argv[1]); back=int(sys.argv[2])
if not 0 <= lag <= 12 or not 0 <= back <= 20:raise SystemExit('GFS lag must be 0..12 and backfill 0..20 cycles')
now=d.datetime.now(d.timezone.utc)-d.timedelta(hours=lag)
start=now.replace(hour=(now.hour//6)*6, minute=0, second=0, microsecond=0)
for k in range(back+1):print((start-d.timedelta(hours=6*k)).strftime('%Y%m%d %H'))
PY
) || { echo "ERROR: cycle discovery failed" >&2; exit 2; }
[[ -n "$CYCLE_CHOICES" ]] || { echo "ERROR: no cycle choices" >&2; exit 2; }
mapfile -t CYCLES <<<"$CYCLE_CHOICES"
if [[ "$EVU_CONCURRENT_LANES" == 1 ]]; then
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then
    read -r _lane_date _lane_cycle <<<"${CYCLES[0]}"
    exec 9>"$BASE_DIR/.evu_gfs_operational_${_lane_date}_${_lane_cycle}.lock"
    if ! flock -n 9; then echo 'GFS operational cycle already running'; exit 0; fi
  else
    exec 9>"$BASE_DIR/.evu_gfs_backfill.lock"
    if ! flock -n 9; then echo 'GFS backfill already running'; exit 0; fi
  fi
fi
extra=()
if [[ "$NO_PUBLISH" == 1 ]]; then extra+=(--no-publish); fi
if [[ "$GFS_SKIP_PROFILES" == 1 ]]; then extra+=(--skip-profiles); fi
if [[ "$GFS_MARINE_ENABLED" != 1 ]]; then extra+=(--skip-marine); fi
if [[ "$GFS_MATERIALIZE_DIFFERENCES" == 1 ]]; then extra+=(--materialize-differences); fi
# Forecast cyclone tracking is exclusively owned by run_official_track_cron.sh.
status=0
if [[ "$EVU_BACKFILL_ONLY" != 1 && "${EVU_PRIORITY_FAST_ENABLED:-1}" == 1 ]]; then
  read -r fast_date fast_cycle <<<"${CYCLES[0]}"
  echo "PRIORITY FAST BEGIN $(date -u +%FT%TZ) gfs ${fast_date}${fast_cycle} early_hours=${EVU_GFS_FAST_HOURS:-0-6}"
  fast_start=$SECONDS
  # Preserve full native profiles for the normal pass. The early pass only
  # needs forecast maps and must not block their publication on 81 profiles.
  fast_extra=(--skip-profiles --skip-marine --no-remote-cleanup --no-local-cleanup)
  [[ "$NO_PUBLISH" != 1 ]] || fast_extra+=(--no-publish)
  fast_rc=0
  fast_groups=("$GFS_MODELS")
  if [[ "$GFS_MODELS" == all ]]; then
    # Each model can reach RZDM independently; never make the first v16 maps
    # wait for v17 native-GRIB staging (or vice versa).
    fast_groups=(gfs_v16 gfs_v17)
  fi
  fast_pids=() fast_names=()
  # Independent model-cycle locks allow the two operational models to make
  # progress simultaneously; slow v16 GRIB transfer no longer holds v17 up.
  for fast_group in "${fast_groups[@]}"; do
    echo "PRIORITY GFS GROUP START $fast_group"
    "$PYTHON_BIN" "$BASE_DIR/gfs_to_zarr.py" --date "$fast_date" --cycle "$fast_cycle" \
        --models "$fast_group" --hours "${EVU_GFS_FAST_HOURS:-0-6}" --workers "$GFS_WORKERS" \
        --max-hour-jobs 0 --retry-failed-minutes "$GFS_RETRY_MINUTES" \
        --wgrib2 "$WGRIB2_BIN" --v17-base-dir "$GFS_V17_BASE_DIR" \
        --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
        --protected-cycles-file "$PROTECTED_CYCLES_FILE" --retention-days "$RETENTION_DAYS" \
        --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" "${fast_extra[@]}" &
    fast_pids+=("$!"); fast_names+=("$fast_group")
  done
  for i in "${!fast_pids[@]}"; do
    if ! wait "${fast_pids[i]}"; then
      fast_rc=1; status=1
      echo "WARNING: priority GFS group ${fast_names[i]} failed; other models continue"
    fi
  done
  echo "PRIORITY FAST END $(date -u +%FT%TZ) gfs ${fast_date}${fast_cycle} rc=$fast_rc elapsed_seconds=$((SECONDS-fast_start))"
  # Delayed experimental v17 recent-cycle retries run only AFTER newest-cycle
  # full-horizon reconciliation. They must not postpone operational v16 F009+.

fi
# Retain the discovered prior cycles for noncritical v17 catchup, even after
# the newest operational work list is narrowed to a single cycle.
GFS_RECENT_CYCLES=("${CYCLES[@]}")
GFS_PREVIOUS_CYCLE="${CYCLES[1]:-}"
if [[ "$EVU_CONCURRENT_LANES" == 1 ]]; then
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then
    echo 'OPERATIONAL GFS: newest cycle full horizon, including native profiles as configured'
    CYCLES=("${CYCLES[0]}")
    GFS_MAX_HOUR_JOBS="${EVU_OPERATIONAL_GFS_MAX_HOUR_JOBS:-18}"
    echo "Bounded realtime reconciliation: GFS task budget=$GFS_MAX_HOUR_JOBS; remaining forecast hours resume next poll"
  else
    CYCLES=("${CYCLES[@]:1}")
    GFS_MAX_HOUR_JOBS="${EVU_BACKFILL_GFS_MAX_HOUR_JOBS:-${EVU_BACKFILL_MAX_HOUR_JOBS:-18}}"
    echo "BACKFILL GFS: ${#CYCLES[@]} older cycles; full horizon reconciliation"
    (( ${#CYCLES[@]} > 0 )) || exit "$status"
  fi
else
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then
    echo 'PRIORITY FAST ONLY: skip full horizon, profile enrichment and convective research'
    exit "$status"
  fi
fi
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 && "${EVU_PRIORITY_ROTATING_CATCHUP:-1}" == 1 && ${#CYCLES[@]} -gt 1 ]]; then
  cursor="$WORK_ROOT/.priority_rotation_gfs_concurrent"
  last=$(cat "$cursor" 2>/dev/null || echo 0)
  [[ "$last" =~ ^[0-9]{1,8}$ ]] || last=0
  idx=$((last % ${#CYCLES[@]}))
  if [[ "${EVU_RECENT_BACKFILL_ENABLED:-1}" == 1 ]]; then
    recent_marker="$cursor.recent_cycle"
    last_prior=$(cat "$recent_marker" 2>/dev/null || true)
    if recent_idx=$("$PYTHON_BIN" "$BASE_DIR/evu_recent_backfill.py" --output-root "$OUTPUT_ROOT" \
        --family gfs --models "$GFS_MODELS" --cursor "$last" --last-prior "$last_prior" "${CYCLES[@]}"); then
      if [[ "$recent_idx" =~ ^[0-9]+$ ]] && (( recent_idx < ${#CYCLES[@]} )); then
        idx=$recent_idx
        if (( idx == 0 )); then
          if printf '%s\n' "${CYCLES[0]}" > "$recent_marker.$$" && mv -f "$recent_marker.$$" "$recent_marker"; then :
          else rm -f "$recent_marker.$$"; echo 'WARNING: recent handoff marker not writable' >&2; fi
        fi
      fi
    else
      echo 'WARNING: recent-cycle priority planner failed; using ordinary rotation' >&2
    fi
  fi
  cursor_tmp="$cursor.$$"
  if printf '%s\n' "$((last+1))" > "$cursor_tmp" && mv -f "$cursor_tmp" "$cursor"; then :
  else rm -f "$cursor_tmp"; echo 'WARNING: concurrent backfill cursor not writable' >&2; fi
  echo "CONCURRENT BACKFILL ROTATION: chosen=${CYCLES[$idx]} index=$idx count=${#CYCLES[@]}"
  CYCLES=("${CYCLES[$idx]}")
fi
if [[ "$EVU_CONCURRENT_LANES" != 1 && "${EVU_PRIORITY_ROTATING_CATCHUP:-1}" == 1 && ${#CYCLES[@]} -gt 2 ]]; then
  older=$(( ${#CYCLES[@]}-1 ))
  # Persistent round-robin cursor avoids starving half the backfill cycles
  # when long polls cause every other 30-minute invocation to be skipped.
  cursor="$WORK_ROOT/.priority_rotation_gfs"
  last=$(cat "$cursor" 2>/dev/null || echo 0)
  [[ "$last" =~ ^[0-9]{1,8}$ ]] || last=0
  idx=$((last % older + 1))
  cursor_tmp="$cursor.$$"
  if printf '%s\n' "$idx" > "$cursor_tmp" && mv -f "$cursor_tmp" "$cursor"; then
    :
  else
    rm -f "$cursor_tmp"
    echo 'WARNING: priority backfill cursor not writable; older rotation may repeat' >&2
  fi
  echo "PRIORITY BACKFILL current=${CYCLES[0]} older=${CYCLES[$idx]} (round-robin $idx/$older)"
  CYCLES=("${CYCLES[0]}" "${CYCLES[$idx]}")
fi
lane_full_extra=()
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 1 ]]; then
  lane_full_extra=(--no-local-cleanup --no-remote-cleanup)
  if [[ "${EVU_GFS_MAP_FIRST_ENABLED:-1}" == 1 ]]; then
    map_budget_default=24
    [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" != 1 ]] || map_budget_default=36
    lane_full_extra+=(--operational-map-first --operational-map-budget "${EVU_GFS_OPERATIONAL_MAP_BUDGET:-$map_budget_default}")
  fi
fi
for item in "${CYCLES[@]}"; do
  read -r date cycle <<<"$item"
  # A prior operational pass can still own this cycle at handoff. Never
  # wait on it in backfill or start a second family wrapper for the same run.
  if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then
    exec 8>"$BASE_DIR/.evu_gfs_operational_${date}_${cycle}.lock"
    if ! flock -n 8; then
      echo "RECENT BACKFILL: ${date}${cycle} still owned by another poll; defer"
      exec 8>&-
      continue
    fi
  fi
  cycle_timer=$SECONDS
  echo "FULL CYCLE BEGIN $(date -u +%FT%TZ) gfs ${date}${cycle}"
  cycle_full_extra=("${lane_full_extra[@]}")
  if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 &&
        "${EVU_RECENT_BACKFILL_ENABLED:-1}" == 1 && "${EVU_GFS_MAP_FIRST_ENABLED:-1}" == 1 &&
        "$item" == "$GFS_PREVIOUS_CYCLE" && "$GFS_MAX_HOUR_JOBS" =~ ^[0-9]{1,3}$ ]] &&
        (( GFS_MAX_HOUR_JOBS >= 1 && GFS_MAX_HOUR_JOBS <= 105 )); then
    cycle_full_extra+=(--operational-map-first --operational-map-budget "$GFS_MAX_HOUR_JOBS")
  fi
  full_groups=("$GFS_MODELS")
  [[ "$GFS_MODELS" != all ]] || full_groups=(gfs_v16 gfs_v17)
  full_pids=() full_names=()
  for full_group in "${full_groups[@]}"; do
    full_group_extra=("${cycle_full_extra[@]}")
    if [[ "$GFS_MODELS" == all && "$full_group" == gfs_v17 ]]; then
      # v16 owns shared retention; do not run a second cleanup in parallel.
      full_group_extra+=(--no-local-cleanup --no-remote-cleanup)
    fi
    "$PYTHON_BIN" "$BASE_DIR/gfs_to_zarr.py" --date "$date" --cycle "$cycle" \
      --models "$full_group" --workers "$GFS_WORKERS" \
      --reconcile-missing --max-hour-jobs "$GFS_MAX_HOUR_JOBS" --retry-failed-minutes "$GFS_RETRY_MINUTES" \
      --wgrib2 "$WGRIB2_BIN" --v17-base-dir "$GFS_V17_BASE_DIR" \
      --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
      --protected-cycles-file "$PROTECTED_CYCLES_FILE" --retention-days "$RETENTION_DAYS" \
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
      "${full_group_extra[@]}" "${extra[@]}" &
    full_pids+=("$!");full_names+=("$full_group")
  done
  for i in "${!full_pids[@]}"; do
    if ! wait "${full_pids[i]}"; then
      status=1;echo "WARNING: GFS reconciliation failed ${date}${cycle} ${full_names[i]}"
    fi
  done
  echo "FULL CYCLE END $(date -u +%FT%TZ) gfs ${date}${cycle} elapsed_seconds=$((SECONDS-cycle_timer))"
  if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then exec 8>&-; fi
  if [[ "${EVU_CASE_YIELD_ENABLED:-0}" == 1 ]] && evu_priority_requested "$BASE_DIR" gfs; then
    echo 'PRIORITY YIELD: GFS fast poll waiting; ending full pass after completed cycle'
    exit "$status"
  fi
done
# The older experimental v17 early-hour retry policy is retained, but cannot
# delay the newest operational v16 full-horizon pass. Backfill has a separate
# lock and stays independent; retries remain bounded to recent cycles.
  if [[ "$EVU_FAST_ONLY" == 1 && "$EVU_CONCURRENT_LANES" == 1 && "${EVU_PRIORITY_FAST_ENABLED:-1}" == 1 && ( "$GFS_MODELS" == all || "$GFS_MODELS" == *gfs_v17* ) ]]; then
    # The v17 experiment may stage one or two cycles behind v16. Do not
    # demote those cycles to the rotating historical lane. Recent v17 F000–F018
    # has its own model/cycle writer lock and leaves v16 and older work alone.
    # On the operational fast poll, do not use this same cycle's GFS lock
    # for experimental old-v17 retries while v16's full 0-384h map
    # horizon is still incomplete. Backfill has its own independent lane.
    v16_complete=1
    if [[ "$GFS_MODELS" == all ]]; then
      if ! "$PYTHON_BIN" - "$OUTPUT_ROOT" "$fast_date" "$fast_cycle" <<'PY_CHECK_V16'
from pathlib import Path
import sys
store=Path(sys.argv[1])/('gfs_v16_%s_%s00.zarr'%(sys.argv[2],sys.argv[3]))
# Both fields are already required operational maps, not extra conversions.
for field in ('t2m','mslp'):
    if any(not (store/field/('%d.0.0'%h)).is_file() for h in list(range(0,241,3))+list(range(246,385,6))):
        raise SystemExit(1)
PY_CHECK_V16
      then
        v16_complete=0
        echo 'GFS OPERATIONAL PRIORITY: v16 F000-F384 incomplete; defer older experimental v17 retries (backfill continues independently)'
      fi
    fi
    recent_count="${EVU_GFS_V17_RECENT_CYCLES:-2}"
    if [[ "$v16_complete" != 1 ]]; then recent_count=0; fi
    [[ "$recent_count" =~ ^[0-9]$ ]] || recent_count=2
    if (( recent_count > 3 )); then recent_count=3; fi
    for ((i=1; i<=recent_count && i<${#GFS_RECENT_CYCLES[@]}; i++)); do
      read -r recent_date recent_cycle <<<"${GFS_RECENT_CYCLES[i]}"
      # Never keep the newest-cycle wrapper waiting on an older backfill.
      exec 8>"$BASE_DIR/.evu_gfs_operational_${recent_date}_${recent_cycle}.lock"
      if ! flock -n 8; then
        echo "PRIORITY V17 RECENT: ${recent_date}${recent_cycle} already owned; defer"
        exec 8>&-
        continue
      fi
      echo "PRIORITY V17 RECENT BEGIN $(date -u +%FT%TZ) ${recent_date}${recent_cycle} F000-F018"
      if ! "$PYTHON_BIN" "$BASE_DIR/gfs_to_zarr.py" --date "$recent_date" --cycle "$recent_cycle" \
          --models gfs_v17 --hours "${EVU_GFS_V17_RECENT_HOURS:-0-18}" --workers "$GFS_WORKERS" \
          --max-hour-jobs 0 --retry-failed-minutes "$GFS_RETRY_MINUTES" \
          --wgrib2 "$WGRIB2_BIN" --v17-base-dir "$GFS_V17_BASE_DIR" \
          --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
          --protected-cycles-file "$PROTECTED_CYCLES_FILE" --retention-days "$RETENTION_DAYS" \
          --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" "${fast_extra[@]}"; then
        echo "WARNING: priority recent v17 ${recent_date}${recent_cycle} failed"; status=1
      fi
      echo "PRIORITY V17 RECENT END $(date -u +%FT%TZ) ${recent_date}${recent_cycle}"
      exec 8>&-
    done
  fi
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 1 ]]; then
  echo "GFS operational full-horizon pass complete (status=$status)"
  exit "$status"
fi
# Pass shared settings to the independent convective-object research collector.
export EVU_BASE_DIR="$BASE_DIR" PYTHON_BIN OUTPUT_ROOT PUBLISH_HOST PUBLISH_DIR NO_PUBLISH
export CONVECTIVE_RESEARCH_ENABLED CONVECTIVE_RESEARCH_MAX_NEW_HOURS CONVECTIVE_RESEARCH_ARCHIVE_ROOT
export RESEARCH_DASHBOARD_HOST RESEARCH_DASHBOARD_DIR CONVECTIVE_RESEARCH_FEED_PUBLISH
if [[ "${CONVECTIVE_RESEARCH_ENABLED:-1}" == 1 && "${CONVECTIVE_RESEARCH_SCHEDULER:-inline}" != dedicated ]]; then
  "$BASE_DIR/run_convective_research.sh" gfs || status=1
fi
# Surface-weather analysis runs exclusively from its own cron entry.
printf 'GFS POLL END %s UTC status=%s\n' "$(date -u +%FT%TZ)" "$status"
exit "$status"
