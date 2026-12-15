#!/usr/bin/env bash
# OMD EVU v1.5.57: priority newest-cycle throughput and regional watchdog.
# Run every 15 minutes alongside the existing hourly verification/obs cron.
# This watcher only writes model Zarr stores and model-specific catalogs.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
EVU_FAST_ONLY=0
EVU_BACKFILL_ONLY=0
case "${1:-}" in
  --fast-only) EVU_FAST_ONLY=1; shift ;;
  --backfill-only) EVU_BACKFILL_ONLY=1; shift ;;
  '') ;;
  *) echo "Unknown regional cron option: $1" >&2; exit 2 ;;
esac
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
OUTPUT_ROOT="$BASE_DIR/zarr"
WORK_ROOT="$BASE_DIR/work"

# Create a per-invocation log immediately, before environment, configuration,
# case-priority, or writer-lock checks. This makes skipped and failed launches
# visible instead of sending their only messages to cron's fixed stderr capture.
CRON_KIND="model_incremental"
CRON_START_EPOCH=$(date +%s)
CRON_OUTCOME=running
CRON_REASON=none
PERF_MONITOR_PID=""
LOGFILE=""
if mkdir -p "$BASE_DIR/logs" 2>/dev/null; then
  CRON_HOST="$(hostname -s 2>/dev/null || echo unknown)"
  [[ "$CRON_HOST" =~ ^[A-Za-z0-9_.-]+$ ]] || CRON_HOST=unknown
  LOGFILE="$BASE_DIR/logs/${CRON_KIND}_$(date -u +%Y%m%d_%H%M%S)_${CRON_HOST}_$$.log"
  if ! ( : >> "$LOGFILE" ) 2>/dev/null; then LOGFILE=""; fi
fi
if [[ -n "$LOGFILE" ]]; then
  exec >>"$LOGFILE" 2>&1
fi
cron_exit_trap() {
  local rc=$?
  trap - EXIT
  if [[ -n "${PERF_MONITOR_PID:-}" ]]; then
    kill -TERM "$PERF_MONITOR_PID" 2>/dev/null || true
    wait "$PERF_MONITOR_PID" 2>/dev/null || true
  fi
  local finish_epoch elapsed outcome
  finish_epoch=$(date +%s)
  elapsed=$((finish_epoch-CRON_START_EPOCH))
  outcome="$CRON_OUTCOME"
  if [[ "$outcome" == running ]]; then
    if (( rc == 0 )); then outcome=completed; else outcome=failed; fi
  fi
  if [[ -n "$LOGFILE" ]]; then
    printf '=== INVOCATION END %s UTC outcome=%s exit_status=%s elapsed_seconds=%s reason=%s pid=%s ===\n' \
      "$(date -u +%FT%TZ)" "$outcome" "$rc" "$elapsed" "$CRON_REASON" "$$" || true
  fi
  exit "$rc"
}
trap cron_exit_trap EXIT
printf '=== INVOCATION START %s UTC cron=%s pid=%s host=%s user=%s ===\n' \
  "$(date -u +%FT%TZ)" "$CRON_KIND" "$$" "$(hostname 2>/dev/null || echo unknown)" "$(id -un 2>/dev/null || echo unknown)"

CONVERTER_ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
if [[ ! -r "$CONVERTER_ENV_FILE" ]]; then
  echo "Missing runtime environment: $CONVERTER_ENV_FILE" >&2; exit 2
fi
set +u; source "$CONVERTER_ENV_FILE"; set -u
PYTHON_BIN="${PYTHON_BIN:-}"
WGRIB2_BIN="${WGRIB2_BIN:-}"
if [[ ! -x "$PYTHON_BIN" || ! -x "$WGRIB2_BIN" ]]; then
  echo 'Missing captured Python/wgrib2 executable; regenerate converter runtime' >&2; exit 127
fi
# The shared operational configuration controls both cron workflows and
# historical case processing (models, soundings, analyses, observations,
# GLM, publication, retention, and CASE_* worker overrides).
# INCREMENTAL_CONFIG_FILE remains a deprecated environment-variable alias.
CONFIG_OVERRIDE=""
if [[ -n "${CONVERTER_CONFIG_FILE:-}" ]]; then
  CONFIG_OVERRIDE="$CONVERTER_CONFIG_FILE"
elif [[ -n "${INCREMENTAL_CONFIG_FILE:-}" ]]; then
  CONFIG_OVERRIDE="$INCREMENTAL_CONFIG_FILE"
  echo "NOTICE: INCREMENTAL_CONFIG_FILE is deprecated; use CONVERTER_CONFIG_FILE." >&2
fi
if [[ -n "$CONFIG_OVERRIDE" ]]; then
  CONVERTER_CONFIG_FILE="$CONFIG_OVERRIDE"
else
  CONVERTER_CONFIG_FILE="$BASE_DIR/converter_config.sh"
  # One-release migration fallback: continue reading the old filename if the
  # new canonical file has not yet been renamed on the installation.
  if [[ ! -r "$CONVERTER_CONFIG_FILE" && -r "$BASE_DIR/incremental_model_config.sh" ]]; then
    CONVERTER_CONFIG_FILE="$BASE_DIR/incremental_model_config.sh"
    echo "NOTICE: Using legacy incremental_model_config.sh; rename it to converter_config.sh." >&2
  fi
fi
if [[ -r "$CONVERTER_CONFIG_FILE" ]]; then
  set +u
  source "$CONVERTER_CONFIG_FILE"
  set -u
elif [[ -n "$CONFIG_OVERRIDE" ]]; then
  echo "Configured converter settings file is not readable: $CONVERTER_CONFIG_FILE" >&2
  exit 2
fi
# Reuse selected native compressed GRIB2 messages across forecast converters
# and official gettrk. This is a bounded TEMPORARY cache, never research data.
EVU_GRIB_CACHE_ENABLED="${EVU_GRIB_CACHE_ENABLED:-1}"
EVU_GRIB_CACHE_ROOT="${EVU_GRIB_CACHE_ROOT:-$BASE_DIR/work/shared_grib_cache}"
EVU_GRIB_CACHE_TTL_HOURS="${EVU_GRIB_CACHE_TTL_HOURS:-36}"
EVU_GRIB_CACHE_MAX_GIB="${EVU_GRIB_CACHE_MAX_GIB:-4}"
export EVU_BASE_DIR="$BASE_DIR" EVU_GRIB_CACHE_ENABLED EVU_GRIB_CACHE_ROOT EVU_GRIB_CACHE_TTL_HOURS EVU_GRIB_CACHE_MAX_GIB
# Operational RRFS/REFS: begin polling the latest cycle after 15 minutes.
# Missing GRIB indexes/products are retried on later polls; no assumed completeness.
INCREMENTAL_CYCLE_LAG_HOURS="${INCREMENTAL_CYCLE_LAG_HOURS:-0.25}"
INCREMENTAL_CATCHUP_CYCLES="${INCREMENTAL_CATCHUP_CYCLES:-3}"
INCREMENTAL_LOOKAHEAD="${INCREMENTAL_LOOKAHEAD:-12}"
INCREMENTAL_MAX_HOUR_JOBS="${INCREMENTAL_MAX_HOUR_JOBS:-0}"
INCREMENTAL_MISSING_RETRY_MINUTES="${INCREMENTAL_MISSING_RETRY_MINUTES:-60}"
INCREMENTAL_WORKERS="${INCREMENTAL_WORKERS:-12}"
# Conversion and profile generation use distinct stores/catalogs. Set 0 to
# revert to the previous serial order if the node is resource constrained.
INCREMENTAL_PARALLEL_STAGES="${INCREMENTAL_PARALLEL_STAGES:-1}"
# Keep wgrib2 OpenMP single-threaded; cap concurrent model-hour tasks.
MODELS="${MODELS:-all}"
RETENTION_DAYS="${RETENTION_DAYS:-7}"
RRFS_RETENTION_DAYS="${RRFS_RETENTION_DAYS:-$RETENTION_DAYS}"
GFS_RETENTION_DAYS="${GFS_RETENTION_DAYS:-$RETENTION_DAYS}"
OBS_RETENTION_DAYS="${OBS_RETENTION_DAYS:-$RETENTION_DAYS}"
for entry in "RRFS:$RRFS_RETENTION_DAYS" "GFS:$GFS_RETENTION_DAYS" "OBS:$OBS_RETENTION_DAYS"; do
  period="${entry#*:}"
  if [[ ! "$period" =~ ^[0-9]+$ ]] || (( period < 1 || period > 366 )); then echo "Invalid retention policy: $entry (1..366 required)" >&2; exit 2; fi
done
echo "Retention (days): RRFS/REFS/HRRR=$RRFS_RETENTION_DAYS GFS=$GFS_RETENTION_DAYS OBS=$OBS_RETENTION_DAYS"
PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
PROTECTED_CYCLES_FILE="${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}"
NO_PUBLISH="${NO_PUBLISH:-0}"
# Dedicated model publisher owns store/catalog transfers when explicitly enabled.
# Data conversion, per-cycle ownership, and independent backfill continue normally.
if [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 ]]; then
  NO_PUBLISH=1
  # The independent publisher also owns model catalog reconciliation.
  # Cron converters must not rescan all retained stores under family locks.
  export EVU_CRON_ASYNC_CATALOG_OWNER=1
  echo 'DEDICATED MODEL PUBLICATION: store and catalog commits delegated to async publisher'
fi
PUBLISH_WORKERS="${PUBLISH_WORKERS:-3}"
export PUBLISH_WORKERS
mkdir -p "$BASE_DIR/logs" "$OUTPUT_ROOT" "$WORK_ROOT"
# Case/cron coordination: both cron types may run at the same time, but
# a waiting or active historical case has priority over NEW scheduled runs.
CASE_GATE_HELPER="$BASE_DIR/case_cron_coordination.sh"
if [[ ! -r "$CASE_GATE_HELPER" ]]; then
  echo "Missing case/cron coordination helper: $CASE_GATE_HELPER" >&2
  exit 2
fi
source "$CASE_GATE_HELPER"
EVU_CONCURRENT_LANES="${EVU_CONCURRENT_LANES:-0}"
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 0 ]]; then EVU_BACKFILL_ONLY=1; fi
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then
  INCREMENTAL_WORKERS="${EVU_BACKFILL_REGIONAL_WORKERS:-8}"
  echo "Reserved operational capacity: regional backfill workers=$INCREMENTAL_WORKERS"
  # Do not use global resource quotas; lower CPU priority for background work.
  if command -v renice >/dev/null 2>&1; then
    renice -n "${EVU_BACKFILL_NICE:-10}" -p "$$" >/dev/null 2>&1 || true
  fi
fi
if [[ "$EVU_CONCURRENT_LANES" == 1 ]]; then
  echo "LANE MODE regional: $([[ "$EVU_FAST_ONLY" == 1 ]] && echo operational || echo backfill); independent cycle writers"
fi
if [[ "$EVU_FAST_ONLY" == 1 ]]; then EVU_CRON_PRIORITY_FAST=1 EVU_CRON_PRIORITY_KIND=regional; fi
if [[ "$EVU_CONCURRENT_LANES" != 1 ]]; then
  if ! acquire_cron_case_gate "$BASE_DIR"; then
    CRON_OUTCOME=skipped
    CRON_REASON="${CRON_SKIP_REASON:-case_priority_gate}"
    exit 0
  fi
  # Independent model lock: verification and observations may run concurrently
  # (different stores), while two model writers cannot collide.
  exec 9>"$BASE_DIR/.model_incremental.lock"
  if ! flock -n 9; then
    CRON_OUTCOME=skipped
    CRON_REASON=model_incremental_writer_lock_busy
    if [[ "$EVU_FAST_ONLY" == 1 ]]; then evu_priority_request "$BASE_DIR" regional || true; fi
    echo 'Incremental model poll skipped; previous model invocation still active.'
    exit 0
  fi
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then evu_priority_ack "$BASE_DIR" regional || true; fi
else
  # No global case or model gate in concurrent mode. Python converters acquire
  # per-family/cycle flock locks, shared with direct create_case runs.
  # A lane launcher gets its own invocation lock AFTER choosing its cycle.
  :
fi
# Whole-cron process-tree sampler complements per-command stage/task events.
# It excludes its own helper PID and is stopped cleanly by the EXIT trap.
EVU_PERF_ENABLED="${EVU_PERF_ENABLED:-0}"
EVU_PERF_SAMPLE_SECONDS="${EVU_PERF_SAMPLE_SECONDS:-5}"
EVU_PERF_RETENTION_DAYS="${EVU_PERF_RETENTION_DAYS:-$RETENTION_DAYS}"
# Telemetry retention is independent of short-lived Zarr retention.
EVU_PERF_LOG_DIR="${EVU_PERF_LOG_DIR:-$BASE_DIR/logs/performance}"
export EVU_PERF_ENABLED EVU_PERF_SAMPLE_SECONDS EVU_PERF_RETENTION_DAYS EVU_PERF_LOG_DIR
if [[ "$EVU_PERF_ENABLED" == 1 && -r "$BASE_DIR/perf_monitor.py" ]]; then
  if mkdir -p "$EVU_PERF_LOG_DIR" 2>/dev/null; then
    "$PYTHON_BIN" "$BASE_DIR/perf_monitor.py" --watch-pid "$$" \
      --label "model_incremental_cron" --log-dir "$EVU_PERF_LOG_DIR" \
      --interval "$EVU_PERF_SAMPLE_SECONDS" --retention-days "$EVU_PERF_RETENTION_DAYS" &
    PERF_MONITOR_PID=$!
  else
    echo "WARNING: performance log directory is unavailable; continuing without whole-cron sampling: $EVU_PERF_LOG_DIR"
  fi
fi
cd "$BASE_DIR"
# Forecast cyclone tracking is exclusively owned by run_official_track_cron.sh.
# Capture the discovery process exit status before using its output.  Bash
# mapfile < <(command) does *not* propagate a failed command's exit status:
# a bad catchup setting previously yielded zero cycles, yet a successful cron.
# Align catchup limits with GFS/AI (0..20 six-hour cycles), not the old 0..3.
if ! CYCLE_CHOICES=$("$PYTHON_BIN" - "$INCREMENTAL_CYCLE_LAG_HOURS" "$INCREMENTAL_CATCHUP_CYCLES" <<'PYCYCLES'
import datetime as dt,math,sys
try:
    lag=float(sys.argv[1]);back=int(sys.argv[2])
except (ValueError, OverflowError):
    raise SystemExit('Invalid incremental cycle lag/catchup values')
if not math.isfinite(lag) or not 0<=lag<=6 or not 0<=back<=20:
    raise SystemExit('Invalid incremental lag (0-6 hours) or back cycles (0-20)')
now=dt.datetime.now(dt.timezone.utc)-dt.timedelta(hours=lag)
latest=now.replace(hour=(now.hour//6)*6,minute=0,second=0,microsecond=0)
for i in range(back+1):
    print((latest-dt.timedelta(hours=6*i)).strftime('%Y%m%d %H'))
PYCYCLES
); then
  CRON_REASON=cycle_discovery_failed
  echo 'ERROR: Regional model cycle discovery failed; no model conversions were started.' >&2
  exit 2
fi
if [[ -z "$CYCLE_CHOICES" ]]; then
  CRON_REASON=cycle_discovery_empty
  echo 'ERROR: Regional model cycle discovery returned zero cycles; refusing successful no-op.' >&2
  exit 2
fi
mapfile -t CYCLES <<<"$CYCLE_CHOICES"
# Record successful cycle discovery for every scheduled operational dispatch,
# including a run that correctly exits because this cycle is already owned.
# Distinct from the lock-acquired processing heartbeat below.
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 1 ]]; then
  read -r dispatch_date dispatch_cycle <<<"${CYCLES[0]}"
  dispatch_path="$WORK_ROOT/.evu_regional_fast_dispatch_${dispatch_date}${dispatch_cycle}"
  dispatch_tmp="${dispatch_path}.$$"
  if printf '%s\n' "$(date +%s)" > "$dispatch_tmp"; then
    mv -f "$dispatch_tmp" "$dispatch_path"
  else
    echo 'WARNING: could not update regional fast dispatch heartbeat' >&2
  fi
fi
# Recovery watchdog: the scheduled fast-only crontab may not be executed by
# the host even when backfill is working. Backfill launches a SEPARATE fast
# process only when this cycle has no recent operational start. That process
# acquires the standard per-cycle operational flock, never the backfill lock.
# Close inherited descriptor 9 so a detached fast process cannot prolong a
# backfill-only lock owned by its parent shell.
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" != 1 && "${EVU_REGIONAL_FAST_WATCHDOG_ENABLED:-1}" == 1 ]]; then
  read -r watchdog_date watchdog_cycle <<<"${CYCLES[0]}"
  watchdog_heartbeat="$WORK_ROOT/.evu_regional_fast_heartbeat_${watchdog_date}${watchdog_cycle}"
  watchdog_now=$(date +%s)
  watchdog_last=$(cat "$watchdog_heartbeat" 2>/dev/null || echo 0)
  [[ "$watchdog_last" =~ ^[0-9]{1,13}$ ]] || watchdog_last=0
  dispatch_heartbeat="$WORK_ROOT/.evu_regional_fast_dispatch_${watchdog_date}${watchdog_cycle}"
  watchdog_dispatch=$(cat "$dispatch_heartbeat" 2>/dev/null || echo 0)
  [[ "$watchdog_dispatch" =~ ^[0-9]{1,13}$ ]] || watchdog_dispatch=0
  # Respect ordinary cron dispatches even when they hit an existing lock.
  # When cron truly stops firing, this heartbeat expires and recovery remains.
  if (( watchdog_dispatch > watchdog_last )); then watchdog_last=$watchdog_dispatch; fi
  watchdog_age=$((watchdog_now-watchdog_last))
  watchdog_interval="${EVU_REGIONAL_FAST_WATCHDOG_MINUTES:-20}"
  if [[ ! "$watchdog_interval" =~ ^[0-9]{1,3}$ ]] || (( watchdog_interval < 10 || watchdog_interval > 90 )); then
    echo "WARNING: invalid EVU_REGIONAL_FAST_WATCHDOG_MINUTES; using 20" >&2
    watchdog_interval=20
  fi
  if (( watchdog_age >= watchdog_interval*60 )); then
    echo "REGIONAL FAST WATCHDOG: no operational start for ${watchdog_date}${watchdog_cycle} within ${watchdog_interval}m; launching detached fast lane"
    nohup "$BASE_DIR/run_model_incremental_cron.sh" --fast-only </dev/null >/dev/null 2>&1 9>&- &
    echo "REGIONAL FAST WATCHDOG: launched pid=$! (per-cycle operational lock protects against duplicates)"
  else
    echo "REGIONAL FAST WATCHDOG: operational start ${watchdog_age}s ago for ${watchdog_date}${watchdog_cycle}; no recovery needed"
  fi
fi
extra=()
if [[ "$NO_PUBLISH" == 1 ]]; then extra+=(--no-publish); fi
status=0
printf 'Cycle discovery lag: %s hours; missing-data retry: %s minutes\n' "$INCREMENTAL_CYCLE_LAG_HOURS" "$INCREMENTAL_MISSING_RETRY_MINUTES"
printf '=== %s UTC incremental model poll: %s ===\n' "$(date -u +%FT%TZ)" "${CYCLES[*]}"
printf "Resource settings: incremental workers=%s, publish workers=%s, parallel stages=%s, OMP_NUM_THREADS=%s, nproc=%s\n" "$INCREMENTAL_WORKERS" "$PUBLISH_WORKERS" "$INCREMENTAL_PARALLEL_STAGES" "$OMP_NUM_THREADS" "$(nproc)"
if [[ "$EVU_CONCURRENT_LANES" == 1 ]]; then
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then
    read -r _lane_date _lane_cycle <<<"${CYCLES[0]}"
    exec 9>"$BASE_DIR/.evu_regional_operational_${_lane_date}_${_lane_cycle}.lock"
    if ! flock -n 9; then echo "Operational regional ${_lane_date}${_lane_cycle} already running; subsequent poll will retry"; exit 0; fi
    # Stamp only AFTER successfully acquiring the operational lock.  A missed
    # cron invocation therefore cannot suppress the backfill watchdog.
    fast_heartbeat="$WORK_ROOT/.evu_regional_fast_heartbeat_${_lane_date}${_lane_cycle}"
    heartbeat_tmp="$fast_heartbeat.$$"
    if printf '%s\n' "$(date +%s)" > "$heartbeat_tmp"; then
      mv -f "$heartbeat_tmp" "$fast_heartbeat"
    else
      echo 'WARNING: could not update regional fast heartbeat' >&2
    fi
  else
    exec 9>"$BASE_DIR/.evu_regional_backfill.lock"
    if ! flock -n 9; then echo 'Regional backfill already running; operational lane unaffected'; exit 0; fi
  fi
fi
# Time-critical maps FIRST. Same locked writer, same source Zarr and atomic delta
# publication. Never launch a second writer concurrently against these stores.
if [[ "$EVU_BACKFILL_ONLY" != 1 && "${EVU_PRIORITY_FAST_ENABLED:-1}" == 1 ]]; then
  read -r fast_date fast_cycle <<<"${CYCLES[0]}"
  echo "PRIORITY FAST BEGIN $(date -u +%FT%TZ) regional ${fast_date}${fast_cycle} early_hours=${EVU_REGIONAL_FAST_HOURS:-0-6}"
  fast_start=$SECONDS
  fast_cmd=("$PYTHON_BIN" "$BASE_DIR/multi_model_to_zarr_wcoss2.py"
    --date "$fast_date" --cycle "$fast_cycle" --models "$MODELS"
    --incremental --hours "${EVU_REGIONAL_FAST_HOURS:-0-6}"
    --lookahead-hours "$INCREMENTAL_LOOKAHEAD" --max-hour-jobs 0
    --missing-retry-minutes "$INCREMENTAL_MISSING_RETRY_MINUTES"
    --workers "$INCREMENTAL_WORKERS" --wgrib2 "$WGRIB2_BIN"
    --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT"
    --retention-days "$RRFS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE"
    --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR"
    --obs-retention-days "$OBS_RETENTION_DAYS" --gfs-retention-days "$GFS_RETENTION_DAYS"
    --publish-mode auto --no-local-cleanup --no-remote-cleanup "${extra[@]}")
  if "${fast_cmd[@]}"; then fast_rc=0; else fast_rc=$?; status=1; fi
  echo "PRIORITY FAST END $(date -u +%FT%TZ) regional ${fast_date}${fast_cycle} rc=$fast_rc elapsed_seconds=$((SECONDS-fast_start))"
fi
if [[ "$EVU_CONCURRENT_LANES" == 1 ]]; then
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then
    echo 'OPERATIONAL LANE: completing all available forecast hours for newest cycle.'
    CYCLES=("${CYCLES[0]}")
    # Prior default 32 was a GLOBAL total across all eight RRFS/REFS/HRRR
    # models, so the first poll often ended near F010 even when F084 was ready.
    # Keep an explicit private override but default to 160 model-hour jobs.
    # The new remote-only cap protects the large budget against upstream 404s.
    INCREMENTAL_MAX_HOUR_JOBS="${EVU_OPERATIONAL_INCREMENTAL_MAX_HOUR_JOBS:-160}"
    INCREMENTAL_MAX_REMOTE_HOUR_JOBS="${EVU_OPERATIONAL_MAX_REMOTE_HOUR_JOBS:-12}"
    INCREMENTAL_WORKERS="${EVU_OPERATIONAL_REGIONAL_WORKERS:-${INCREMENTAL_WORKERS}}"
    echo "Bounded realtime reconciliation: GLOBAL model-hour budget=$INCREMENTAL_MAX_HOUR_JOBS; remote-only cap=$INCREMENTAL_MAX_REMOTE_HOUR_JOBS; workers=$INCREMENTAL_WORKERS (across all models)"
    if [[ "$INCREMENTAL_MAX_HOUR_JOBS" =~ ^[0-9]+$ ]] && (( INCREMENTAL_MAX_HOUR_JOBS < 80 )); then
      echo 'WARNING: operational model-hour budget below 80 may stop around F010; increase EVU_OPERATIONAL_INCREMENTAL_MAX_HOUR_JOBS in private config'
    fi
  else
    CYCLES=("${CYCLES[@]:1}")
    INCREMENTAL_MAX_HOUR_JOBS="${EVU_BACKFILL_INCREMENTAL_MAX_HOUR_JOBS:-${EVU_BACKFILL_MAX_HOUR_JOBS:-32}}"
    echo "BACKFILL LANE: reconciling ${#CYCLES[@]} older regional cycles, no per-cycle forecast-hour cutoff"
    (( ${#CYCLES[@]} > 0 )) || exit "$status"
  fi
elif [[ "$EVU_FAST_ONLY" == 1 ]]; then
  echo 'PRIORITY FAST ONLY: skip full-horizon conversion, profiles, research and retention'
  exit "$status"
fi
# Full-horizon work remains enabled. Rotate ONE older cycle per scheduled poll
# so the 15-minute writer is not held by all historic cycles simultaneously.
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 && "${EVU_PRIORITY_ROTATING_CATCHUP:-1}" == 1 && ${#CYCLES[@]} -gt 1 ]]; then
  cursor="$WORK_ROOT/.priority_rotation_regional_concurrent"
  last=$(cat "$cursor" 2>/dev/null || echo 0)
  [[ "$last" =~ ^[0-9]{1,8}$ ]] || last=0
  idx=$((last % ${#CYCLES[@]}))
  if [[ "${EVU_RECENT_BACKFILL_ENABLED:-1}" == 1 ]]; then
    recent_marker="$cursor.recent_cycle"
    last_prior=$(cat "$recent_marker" 2>/dev/null || true)
    if recent_idx=$("$PYTHON_BIN" "$BASE_DIR/evu_recent_backfill.py" --output-root "$OUTPUT_ROOT" \
        --family regional --models "$MODELS" --cursor "$last" --last-prior "$last_prior" "${CYCLES[@]}"); then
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
  cursor="$WORK_ROOT/.priority_rotation_regional"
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
for choice in "${CYCLES[@]}"; do
  cycle_started=$SECONDS
  read -r date cycle <<<"$choice"
  # A prior operational pass can still own this cycle at handoff. Never
  # wait on it in backfill or start a second family wrapper for the same run.
  if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then
    exec 8>"$BASE_DIR/.evu_regional_operational_${date}_${cycle}.lock"
    if ! flock -n 8; then
      echo "RECENT BACKFILL: ${date}${cycle} still owned by another poll; defer"
      exec 8>&-
      continue
    fi
  fi
  cycle_timer=$SECONDS
  echo "FULL CYCLE BEGIN $(date -u +%FT%TZ) regional ${date}${cycle}"
  echo "=== $(date -u +%FT%TZ) $date $cycle UTC ==="
  model_cmd=("$PYTHON_BIN" "$BASE_DIR/multi_model_to_zarr_wcoss2.py" \
    --date "$date" --cycle "$cycle" --models "$MODELS" \
    --incremental --force-missing-check --reconcile-full-horizon --lookahead-hours "$INCREMENTAL_LOOKAHEAD" \
    --max-hour-jobs "$INCREMENTAL_MAX_HOUR_JOBS" \
    --max-remote-hour-jobs "${INCREMENTAL_MAX_REMOTE_HOUR_JOBS:-0}" \
    --missing-retry-minutes "$INCREMENTAL_MISSING_RETRY_MINUTES" \
    --workers "$INCREMENTAL_WORKERS" --wgrib2 "$WGRIB2_BIN" \
    --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
    --retention-days "$RRFS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
    --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
    --obs-retention-days "$OBS_RETENTION_DAYS" --gfs-retention-days "$GFS_RETENTION_DAYS" \
    --publish-mode auto --no-local-cleanup --no-remote-cleanup \
    "${extra[@]}")
  model_pid=""
  if [[ "$INCREMENTAL_PARALLEL_STAGES" == 1 && "${SOUNDING_PROFILES_ENABLED:-1}" == 1 ]]; then
    # Model Zarr and sounding Zarr stores are distinct. Regional + soundings
    # may run together; the shared sounding catalog has its own short flock.
    "${model_cmd[@]}" &
    model_pid=$!
  else
    "${model_cmd[@]}" || status=1
  fi
  # Operational sounding pipeline: bounded work and separate 12-km Zarr
  # stores. Enabled by default; disable with SOUNDING_PROFILES_ENABLED=0.
  # REFS has fewer levels: include one member each poll to bound data load.
  if [[ "${SOUNDING_PROFILES_ENABLED:-1}" == 1 ]]; then
    echo "=== Sounding profile poll $date $cycle ==="
    # Rotate through the five REFS members across successive quarter-hour
    # polls, rather than downloading every ensemble member simultaneously.
    # Forecast-hour backfill is bounded to protect normal model ingest.
    profiles="${SOUNDING_PROFILE_MODELS:-rrfs,hrrr}"
    # Native GRIB profiles may arrive before their map-hour processing stamps.
    # Head-start ONLY the newest operational cycle; never spend speculative
    # probes on old-cycle backfill. REFS Mean starts at F001, not F000.
    profile_headstart=0
    if [[ "$EVU_CONCURRENT_LANES" == 1 ]]; then
      if [[ "$EVU_FAST_ONLY" == 1 ]]; then
        profile_headstart="${SOUNDING_PROFILE_EARLY_HOURS:-${SOUNDING_PROFILE_RRFS_HEADSTART_HOURS:-4}}"
      fi
    elif [[ "$choice" == "${CYCLES[0]}" ]]; then
      profile_headstart="${SOUNDING_PROFILE_EARLY_HOURS:-${SOUNDING_PROFILE_RRFS_HEADSTART_HOURS:-4}}"
    fi
    profile_retry="${SOUNDING_PROFILE_EARLY_RETRY_MINUTES:-${SOUNDING_PROFILE_RRFS_HEADSTART_RETRY_MINUTES:-15}}"
    if [[ "${SOUNDING_PROFILE_REFS_ENABLED:-1}" == 1 ]]; then
      member_index=$(( ($(date -u +%s) / 900) % 5 + 1 ))
      printf -v selected_member 'refs_m%03d' "$member_index"
      profiles="${profiles},${selected_member}"
    fi
    # REFS Mean GRIB2 contains native sparse T, Td, and wind fields. Run its
    # independent model store concurrently with other sounding stores in the
    # operational lane; the shared local profile catalog is flock-serialized.
    mean_pid=""
    if [[ "${SOUNDING_PROFILE_REFS_MEAN_ENABLED:-1}" == 1 ]]; then
      echo "=== REFS Mean sounding profile $date $cycle ==="
      mean_cmd=("$PYTHON_BIN" "$BASE_DIR/sounding_profiles.py"
        --date "$date" --cycle "$cycle" --models refs_mean
        --max-hours-per-model "${SOUNDING_PROFILE_MAX_HOURS:-1}"
        --headstart-hours "$profile_headstart"
        --headstart-retry-minutes "$profile_retry"
        --hour-workers "${SOUNDING_PROFILE_HOUR_WORKERS:-2}"
        --grid-stride "${SOUNDING_PROFILE_GRID_STRIDE:-4}"
        --wgrib2 "$WGRIB2_BIN"
        --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT"
        --retention-days "$RRFS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE"
        --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR"
        "${extra[@]}")
      if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 1 ]]; then
        "${mean_cmd[@]}" &
        mean_pid=$!
      fi
    fi
    "$PYTHON_BIN" "$BASE_DIR/sounding_profiles.py" \
      --date "$date" --cycle "$cycle" \
      --models "$profiles" \
      --max-hours-per-model "${SOUNDING_PROFILE_MAX_HOURS:-1}" \
      --headstart-hours "$profile_headstart" \
      --headstart-retry-minutes "$profile_retry" \
      --hour-workers "${SOUNDING_PROFILE_HOUR_WORKERS:-2}" \
      --grid-stride "${SOUNDING_PROFILE_GRID_STRIDE:-4}" \
      --wgrib2 "$WGRIB2_BIN" --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
      --retention-days "$RRFS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
      "${extra[@]}" || status=1
    if [[ -n "$mean_pid" ]]; then
      wait "$mean_pid" || status=1
    elif [[ "${SOUNDING_PROFILE_REFS_MEAN_ENABLED:-1}" == 1 ]]; then
      "${mean_cmd[@]}" || status=1
    fi
  fi
  if [[ -n "$model_pid" ]]; then
    wait "$model_pid" || status=1
  fi
  echo "REGIONAL FULL CYCLE END $(date -u +%FT%TZ) ${date}${cycle} elapsed_seconds=$((SECONDS-cycle_started))"
  echo "FULL CYCLE END $(date -u +%FT%TZ) regional ${date}${cycle} elapsed_seconds=$((SECONDS-cycle_timer))"
  if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then exec 8>&-; fi
  if [[ "${EVU_CASE_YIELD_ENABLED:-0}" == 1 ]] && evu_priority_requested "$BASE_DIR" regional; then
    echo 'PRIORITY YIELD: regional fast poll waiting; release writer lock before optional enrichment and older cycles'
    exit "$status"
  fi
done
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 1 ]]; then
  echo "Operational regional latest-cycle full-horizon pass done (status=$status); optional enrichment runs in backfill lane"
  exit "$status"
fi
# RAP analyses are hourly. The old two-hour-only (lag 2/3) poll left
# permanent sounding gaps whenever regional conversion ran late, skipped due
# to a shared lock, or upstream RAP publishing was delayed. Backfill a rolling
# UTC window, but decode no more than a small configured work budget per poll.
# Healthy hours are skipped via completion stamps AND physical Zarr chunk
# checks. This does not fetch extra full RAP GRIBs for already healthy hours.
if [[ "${SOUNDING_PROFILES_ENABLED:-1}" == 1 && "${SOUNDING_PROFILE_RAP_ENABLED:-1}" == 1 ]]; then
  RAP_PROFILE_LOOKBACK_HOURS="${SOUNDING_PROFILE_RAP_LOOKBACK_HOURS:-48}"
  RAP_PROFILE_MAX_NEW_HOURS="${SOUNDING_PROFILE_RAP_MAX_NEW_HOURS:-8}"
  if [[ ! "$RAP_PROFILE_LOOKBACK_HOURS" =~ ^[0-9]+$ ]] ||
     (( RAP_PROFILE_LOOKBACK_HOURS < 4 || RAP_PROFILE_LOOKBACK_HOURS > 168 )); then
    echo 'Invalid SOUNDING_PROFILE_RAP_LOOKBACK_HOURS (4..168)' >&2; status=1
  elif [[ ! "$RAP_PROFILE_MAX_NEW_HOURS" =~ ^[0-9]+$ ]] ||
       (( RAP_PROFILE_MAX_NEW_HOURS < 1 || RAP_PROFILE_MAX_NEW_HOURS > 24 )); then
    echo 'Invalid SOUNDING_PROFILE_RAP_MAX_NEW_HOURS (1..24)' >&2; status=1
  else
    # Keep historical RAP repair working when an independent fast RAP lane is
    # enabled, but give it *non-overlapping* valid times. Otherwise two jobs
    # could simultaneously write the same RAP F000 Zarr store.
    read -r rap_start rap_end < <("$PYTHON_BIN" - "$RAP_PROFILE_LOOKBACK_HOURS" \
      "${RAP_PROFILE_STANDALONE:-0}" "${RAP_PROFILE_FAST_LOOKBACK_HOURS:-12}" \
      "${RAP_PROFILE_FAST_LAG_MINUTES:-20}" <<'PYRAP'
import datetime as dt,sys
now=dt.datetime.now(dt.timezone.utc).replace(minute=0,second=0,microsecond=0)
start=now-dt.timedelta(hours=int(sys.argv[1]))
if sys.argv[2]=='1':
    latest=(dt.datetime.now(dt.timezone.utc)-dt.timedelta(minutes=int(sys.argv[4]))).replace(minute=0,second=0,microsecond=0)
    oldest_fast=latest-dt.timedelta(hours=int(sys.argv[3])-1)
    end=oldest_fast-dt.timedelta(hours=1)
else:
    end=now-dt.timedelta(hours=2)
print(start.strftime('%Y%m%d%H'),end.strftime('%Y%m%d%H'))
PYRAP
)
    if [[ "$rap_start" > "$rap_end" ]]; then
      echo "RAP older-hour repair: no hours outside the dedicated fast window"
    else
    echo "=== RAP native sounding catch-up ${rap_start}..${rap_end}Z (max ${RAP_PROFILE_MAX_NEW_HOURS} new hours) ==="
    "$PYTHON_BIN" "$BASE_DIR/sounding_profiles.py" \
      --date "${rap_start:0:8}" --cycle "${rap_start:8:2}" --models rap_analysis \
      --start-hour "$rap_start" --end-hour "$rap_end" \
      --max-total-new-hours "$RAP_PROFILE_MAX_NEW_HOURS" --max-hours-per-model 1 \
      --grid-stride "${SOUNDING_PROFILE_RAP_STRIDE:-1}" \
      --wgrib2 "$WGRIB2_BIN" --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
      --retention-days "$OBS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
      "${extra[@]}" || status=1
    fi
  fi
fi
# REFS Mean PMM and ensemble products sometimes arrive well after the
# original run. Keep the proven 72/96-hour recovery behavior independently
# of the old model cron (disabled by MODEL_SCHEDULER=incremental).
UTC_HOUR=$(date -u +%H)
UTC_MINUTE=$(date -u +%M)
if [[ "$UTC_MINUTE" == 00 && " 04 10 16 22 " == *" $UTC_HOUR "* ]]; then
  for lag in 72 96; do
    read -r date cycle < <("$PYTHON_BIN" - "$lag" <<'PYLATE'
import datetime as dt,sys
now=dt.datetime.now(dt.timezone.utc)-dt.timedelta(hours=int(sys.argv[1]))
t=now.replace(hour=(now.hour//6)*6,minute=0,second=0,microsecond=0)
print(t.strftime('%Y%m%d %H'))
PYLATE
)
    if [[ -d "$OUTPUT_ROOT/refs_mean_${date}_${cycle}00.zarr" ]]; then
      echo "=== REFS Mean late repair $date $cycle ==="
      "$PYTHON_BIN" "$BASE_DIR/multi_model_to_zarr_wcoss2.py" \
        --date "$date" --cycle "$cycle" --models refs_mean \
        --repair-refs-mean --workers 2 --obs-retention-days "$OBS_RETENTION_DAYS" --gfs-retention-days "$GFS_RETENTION_DAYS" --wgrib2 "$WGRIB2_BIN" \
        --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
        --retention-days "$RRFS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
        --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
        --no-local-cleanup --no-remote-cleanup \
        "${extra[@]}" || status=1
    fi
  done
fi
# Pass shared settings to the independent convective-object research collector.
export EVU_BASE_DIR="$BASE_DIR" PYTHON_BIN OUTPUT_ROOT PUBLISH_HOST PUBLISH_DIR NO_PUBLISH
export CONVECTIVE_RESEARCH_ENABLED CONVECTIVE_RESEARCH_MAX_NEW_HOURS CONVECTIVE_RESEARCH_ARCHIVE_ROOT
export RESEARCH_DASHBOARD_HOST RESEARCH_DASHBOARD_DIR CONVECTIVE_RESEARCH_FEED_PUBLISH
if [[ "${CONVECTIVE_RESEARCH_ENABLED:-1}" == 1 && "${CONVECTIVE_RESEARCH_SCHEDULER:-inline}" != dedicated ]]; then
  "$BASE_DIR/run_convective_research.sh" regional || status=1
  "$BASE_DIR/run_convective_research.sh" analysis || status=1
elif [[ "${CONVECTIVE_RESEARCH_ENABLED:-1}" == 1 ]]; then
  echo 'Convective research runs from dedicated cron; regional writer lock released without research scans.'
fi
# Start routine retention after 03 UTC, but retry at later polls until it
# COMPLETES. An exact 03:00 test silently missed whole days whenever that poll
# was skipped by case priority, an overlapping writer, or a cron schedule that
# did not include 03:00. Mark success only after profile + model cleanup (and
# publication catalog refresh) complete; keep the last-success marker local.
RETENTION_DAY=$(date -u +%Y%m%d)
RETENTION_HOUR=$(date -u +%H)
RETENTION_MARKER="$BASE_DIR/.model_retention_last_success"
# Include the active retention period in the success marker. Otherwise a
# change from e.g. seven to four days after today's sweep is silently ignored
# until the next UTC date, even though the new policy has not run remotely.
# Legacy date-only markers intentionally trigger one new sweep.
RETENTION_POLICY_KEY="${RETENTION_DAY}:rrfs=${RRFS_RETENTION_DAYS}:obs=${OBS_RETENTION_DAYS}:gfs=${GFS_RETENTION_DAYS}"
RETENTION_LAST=$(cat "$RETENTION_MARKER" 2>/dev/null || true)
if (( 10#$RETENTION_HOUR >= 3 )) && [[ "$RETENTION_LAST" != "$RETENTION_POLICY_KEY" ]]; then
  echo "=== Daily RRFS ${RRFS_RETENTION_DAYS}-day, OBS ${OBS_RETENTION_DAYS}-day retention and catalog refresh: $RETENTION_DAY UTC ==="
  retention_ok=1
  if [[ "${SOUNDING_PROFILES_ENABLED:-1}" == 1 ]]; then
    "$PYTHON_BIN" "$BASE_DIR/sounding_profiles.py" \
      --date "$(date -u +%Y%m%d)" --cycle 00 --models rrfs \
      --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
      --retention-days "$RRFS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
      --cleanup-only "${extra[@]}" || { status=1; retention_ok=0; }
  fi
  "$PYTHON_BIN" "$BASE_DIR/multi_model_to_zarr_wcoss2.py" \
    --date "$(date -u +%Y%m%d)" --cycle 00 --models all --cleanup-only --obs-retention-days "$OBS_RETENTION_DAYS" --gfs-retention-days "$GFS_RETENTION_DAYS" --logs-dir "$BASE_DIR/logs" \
    --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
    --retention-days "$RRFS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
    --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
    "${extra[@]}" || { status=1; retention_ok=0; }
  if [[ "$NO_PUBLISH" != 1 ]]; then
  "$PYTHON_BIN" "$BASE_DIR/multi_model_to_zarr_wcoss2.py" \
    --date "$(date -u +%Y%m%d)" --cycle 00 --models all --publish-only --obs-retention-days "$OBS_RETENTION_DAYS" --gfs-retention-days "$GFS_RETENTION_DAYS" \
    --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
    --retention-days "$RRFS_RETENTION_DAYS" --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
    --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
    --no-local-cleanup --no-remote-cleanup \
    "${extra[@]}" || { status=1; retention_ok=0; }
  fi
  if (( retention_ok == 1 )) && { [[ "$NO_PUBLISH" != 1 ]] || [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 ]]; }; then
    retention_tmp="$RETENTION_MARKER.$$"
    if printf '%s\n' "$RETENTION_POLICY_KEY" > "$retention_tmp" && mv -f "$retention_tmp" "$RETENTION_MARKER"; then
      echo "Daily retention completed successfully: $RETENTION_POLICY_KEY"
    else
      rm -f "$retention_tmp"
      echo 'ERROR: Could not persist daily retention success marker; will retry next poll.' >&2
      status=1
    fi
  elif (( retention_ok == 1 )); then
    echo 'Local retention completed; remote publication disabled, so remote cleanup will retry when enabled.'
  else
    echo 'WARNING: Daily retention incomplete; next eligible model poll will retry.' >&2
  fi
fi
# Surface-weather analysis runs exclusively from its own cron entry.
printf '=== incremental model poll complete, status=%s ===\n' "$status"
exit "$status"
