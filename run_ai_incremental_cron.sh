#!/usr/bin/env bash
# Independent AI/GEFS mean poller; schedule every 30 minutes.
# Uses the existing runtime, protected-cycle file and case/cron coordination.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
EVU_FAST_ONLY=0
EVU_BACKFILL_ONLY=0
case "${1:-}" in
  --fast-only) EVU_FAST_ONLY=1; shift ;;
  --backfill-only) EVU_BACKFILL_ONLY=1; shift ;;
  '') ;;
  *) echo "Unknown AI cron option: $1" >&2; exit 2 ;;
esac
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
mkdir -p "$BASE_DIR/logs"
CRON_HOST="$(hostname -s 2>/dev/null || echo unknown)"
[[ "$CRON_HOST" =~ ^[A-Za-z0-9_.-]+$ ]] || CRON_HOST=unknown
exec >>"$BASE_DIR/logs/ai_incremental_$(date -u +%Y%m%d_%H%M%S)_${CRON_HOST}_$$.log" 2>&1
printf 'AI/GEFS poll START %s UTC PID=%s\n' "$(date -u +%FT%TZ)" "$$"
CONVERTER_ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
[[ -r "$CONVERTER_ENV_FILE" ]] || { echo "Missing converter runtime: $CONVERTER_ENV_FILE" >&2; exit 2; }
set +u; source "$CONVERTER_ENV_FILE"; set -u
CONVERTER_CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
if [[ -r "$CONVERTER_CONFIG_FILE" ]]; then set +u; source "$CONVERTER_CONFIG_FILE"; set -u; # Reuse selected native compressed GRIB2 messages across forecast converters
# and official gettrk. This is a bounded TEMPORARY cache, never research data.
EVU_GRIB_CACHE_ENABLED="${EVU_GRIB_CACHE_ENABLED:-1}"
EVU_GRIB_CACHE_ROOT="${EVU_GRIB_CACHE_ROOT:-$BASE_DIR/work/shared_grib_cache}"
EVU_GRIB_CACHE_TTL_HOURS="${EVU_GRIB_CACHE_TTL_HOURS:-36}"
EVU_GRIB_CACHE_MAX_GIB="${EVU_GRIB_CACHE_MAX_GIB:-4}"
export EVU_BASE_DIR="$BASE_DIR" EVU_GRIB_CACHE_ENABLED EVU_GRIB_CACHE_ROOT EVU_GRIB_CACHE_TTL_HOURS EVU_GRIB_CACHE_MAX_GIB
fi
[[ "${AI_ENABLED:-1}" == 1 ]] || { echo 'AI poll disabled'; exit 0; }
PYTHON_BIN="${PYTHON_BIN:-python3}"
WGRIB2_BIN="${WGRIB2_BIN:-}"
[[ -x "$PYTHON_BIN" && -x "$WGRIB2_BIN" ]] || { echo 'Runtime Python or wgrib2 not executable' >&2; exit 127; }
source "$BASE_DIR/case_cron_coordination.sh"
EVU_CONCURRENT_LANES="${EVU_CONCURRENT_LANES:-0}"
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 0 ]]; then EVU_BACKFILL_ONLY=1; fi
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then
  # Do not use global resource quotas; lower CPU priority for background work.
  if command -v renice >/dev/null 2>&1; then
    renice -n "${EVU_BACKFILL_NICE:-10}" -p "$$" >/dev/null 2>&1 || true
  fi
fi
if [[ "$EVU_FAST_ONLY" == 1 ]]; then EVU_CRON_PRIORITY_FAST=1 EVU_CRON_PRIORITY_KIND=ai; fi
if [[ "$EVU_CONCURRENT_LANES" != 1 ]]; then
  if ! acquire_cron_case_gate "$BASE_DIR"; then echo 'AI poll skipped: historical-case priority'; exit 0; fi
  exec 9>"$BASE_DIR/.ai_incremental.lock"
  if ! flock -n 9; then
    if [[ "$EVU_FAST_ONLY" == 1 ]]; then evu_priority_request "$BASE_DIR" ai || true; fi
    echo 'AI poll skipped: earlier AI poll still running'; exit 0
  fi
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then evu_priority_ack "$BASE_DIR" ai || true; fi
else
  echo "CONCURRENT LANES: operational cycle and older-cycle backfill use separate ownership locks"
fi
AI_MODELS="${AI_MODELS:-all}"
# Developmental EAGLE Solo runs independently from the operational AI model list.
# Observed NOAA S3 Last-Modified lags for the newest usable 2026111206
# EAGLE Solo cycle were ~7.55 h. Poll eligible cycles from 7 h; this is
# an initial threshold, not a guarantee of availability. Keep remote work
# bounded and retain 30-minute retries and bounded EAGLE-specific historical rotation.
AI_EAGLE_SOLO_ENABLED="${AI_EAGLE_SOLO_ENABLED:-1}"
AI_EAGLE_MEMBER000_ENABLED="${AI_EAGLE_MEMBER000_ENABLED:-1}"
AI_EAGLE_SOLO_LAG_HOURS="${AI_EAGLE_SOLO_LAG_HOURS:-7.0}"
AI_EAGLE_SOLO_CATCHUP_CYCLES="${AI_EAGLE_SOLO_CATCHUP_CYCLES:-56}"
AI_EAGLE_SOLO_MAX_HOUR_JOBS="${AI_EAGLE_SOLO_MAX_HOUR_JOBS:-8}"
AI_EAGLE_SOLO_RETRY_MINUTES="${AI_EAGLE_SOLO_RETRY_MINUTES:-30}"
AI_EAGLE_SOLO_REMOTE_WORKERS="${AI_EAGLE_SOLO_REMOTE_WORKERS:-2}"
# Independently bounded EAGLE ensemble mem000 polling; never inherit unbound variables.
AI_EAGLE_MEMBER000_LAG_HOURS="${AI_EAGLE_MEMBER000_LAG_HOURS:-4.0}"
AI_EAGLE_MEMBER000_CATCHUP_CYCLES="${AI_EAGLE_MEMBER000_CATCHUP_CYCLES:-56}"
AI_EAGLE_MEMBER000_MAX_HOUR_JOBS="${AI_EAGLE_MEMBER000_MAX_HOUR_JOBS:-8}"
AI_EAGLE_MEMBER000_RETRY_MINUTES="${AI_EAGLE_MEMBER000_RETRY_MINUTES:-30}"
AI_EAGLE_MEMBER000_REMOTE_WORKERS="${AI_EAGLE_MEMBER000_REMOTE_WORKERS:-2}"
AI_LAG_HOURS="${AI_LAG_HOURS:-4.0}"
AI_CATCHUP_CYCLES="${AI_CATCHUP_CYCLES:-3}"
# Local operational GRIB reads can run much faster than external downloads.
# AI_WORKERS remains a legacy fallback for AWS only; use independent knobs.
AI_LOCAL_WORKERS="${AI_LOCAL_WORKERS:-8}"
AI_REMOTE_WORKERS="${AI_REMOTE_WORKERS:-${AI_WORKERS:-3}}"
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then
  AI_LOCAL_WORKERS="${EVU_BACKFILL_AI_LOCAL_WORKERS:-4}"
  AI_REMOTE_WORKERS="${EVU_BACKFILL_AI_REMOTE_WORKERS:-2}"
  echo "Reserved operational capacity: AI backfill local=$AI_LOCAL_WORKERS remote=$AI_REMOTE_WORKERS"
fi
AI_SOURCE_MODE="${AI_SOURCE_MODE:-local}"
AI_NOMADS_FALLBACK="${AI_NOMADS_FALLBACK:-0}"
# GEFS mean's latest-cycle lane uses the WCOSS2 COM source exclusively by
# default. Do not burn time on S3 HEAD/downloads for leads not published yet.
# Older-cycle backfill retains S3 recovery unless explicitly disabled.
AI_GEFS_FAST_LOCAL_ONLY="${AI_GEFS_FAST_LOCAL_ONLY:-1}"
AI_GEFS_BACKFILL_S3_FALLBACK="${AI_GEFS_BACKFILL_S3_FALLBACK:-1}"
AI_MAX_HOUR_JOBS="${AI_MAX_HOUR_JOBS:-0}"
AI_RETRY_MINUTES="${AI_RETRY_MINUTES:-45}"
RETENTION_DAYS="${AI_RETENTION_DAYS:-14}"
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
WORK_ROOT="${WORK_ROOT:-$BASE_DIR/work}"
PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
PROTECTED_CYCLES_FILE="${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}"
NO_PUBLISH="${NO_PUBLISH:-0}"
# Dedicated model publisher owns store/catalog transfers when explicitly enabled.
# Data conversion, per-cycle ownership, and independent backfill continue normally.
if [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 ]]; then
  NO_PUBLISH=1
  export EVU_CRON_ASYNC_CATALOG_OWNER=1
  echo 'DEDICATED MODEL PUBLICATION: inline store uploads disabled'
fi
[[ "$RETENTION_DAYS" =~ ^[0-9]+$ ]] && (( RETENTION_DAYS >= 1 && RETENTION_DAYS <= 366 )) || { echo 'Invalid AI retention'; exit 2; }
# Low-overhead whole-poll samples for the AI model family. Each ai_to_zarr
# child also records per-model/hour task timings when telemetry is enabled.
# Start AFTER both case and incremental locks to avoid reports for skipped polls.
EVU_PERF_ENABLED="${EVU_PERF_ENABLED:-0}"
EVU_PERF_SAMPLE_SECONDS="${EVU_PERF_SAMPLE_SECONDS:-5}"
EVU_PERF_RETENTION_DAYS="${EVU_PERF_RETENTION_DAYS:-$RETENTION_DAYS}"
EVU_PERF_LOG_DIR="${EVU_PERF_LOG_DIR:-$BASE_DIR/logs/performance}"
export EVU_PERF_ENABLED EVU_PERF_SAMPLE_SECONDS EVU_PERF_RETENTION_DAYS EVU_PERF_LOG_DIR
AI_PERF_MONITOR_PID=""
ai_perf_cleanup() {
  if [[ -n "${AI_PERF_MONITOR_PID:-}" ]]; then
    kill -TERM "$AI_PERF_MONITOR_PID" 2>/dev/null || true
    wait "$AI_PERF_MONITOR_PID" 2>/dev/null || true
  fi
}
trap ai_perf_cleanup EXIT
if [[ "$EVU_PERF_ENABLED" == 1 && -r "$BASE_DIR/perf_monitor.py" ]]; then
  if mkdir -p "$EVU_PERF_LOG_DIR" 2>/dev/null; then
    "$PYTHON_BIN" "$BASE_DIR/perf_monitor.py" --watch-pid "$$" \
      --label "ai_incremental_cron" --log-dir "$EVU_PERF_LOG_DIR" \
      --interval "$EVU_PERF_SAMPLE_SECONDS" --retention-days "$EVU_PERF_RETENTION_DAYS" &
    AI_PERF_MONITOR_PID=$!
  else
    echo "WARNING: AI performance log directory unavailable: $EVU_PERF_LOG_DIR" >&2
  fi
fi

# Optional provider endpoint overrides are environment settings, not hardcoded
# alternate mirrors; named exactly as in ai_to_zarr.py's --*-base arguments.
[[ "$AI_LOCAL_WORKERS" =~ ^[0-9]+$ ]] && (( AI_LOCAL_WORKERS >= 1 )) || { echo 'Invalid AI_LOCAL_WORKERS'; exit 2; }
[[ "$AI_REMOTE_WORKERS" =~ ^[0-9]+$ ]] && (( AI_REMOTE_WORKERS >= 1 )) || { echo 'Invalid AI_REMOTE_WORKERS'; exit 2; }
[[ "$AI_SOURCE_MODE" == local || "$AI_SOURCE_MODE" == remote ]] || { echo 'AI_SOURCE_MODE must be local or remote'; exit 2; }
[[ "$AI_NOMADS_FALLBACK" == 0 || "$AI_NOMADS_FALLBACK" == 1 ]] || { echo 'Invalid AI_NOMADS_FALLBACK'; exit 2; }
for k in AI_GEFS_FAST_LOCAL_ONLY AI_GEFS_BACKFILL_S3_FALLBACK; do
  [[ "${!k}" == 0 || "${!k}" == 1 ]] || { echo "Invalid $k (expected 0 or 1)" >&2; exit 2; }
done
[[ "$AI_EAGLE_SOLO_ENABLED" == 0 || "$AI_EAGLE_SOLO_ENABLED" == 1 ]] || { echo 'Invalid AI_EAGLE_SOLO_ENABLED'; exit 2; }
[[ "$AI_EAGLE_MEMBER000_ENABLED" == 0 || "$AI_EAGLE_MEMBER000_ENABLED" == 1 ]] || { echo 'Invalid AI_EAGLE_MEMBER000_ENABLED'; exit 2; }
for k in AI_EAGLE_SOLO_MAX_HOUR_JOBS AI_EAGLE_SOLO_RETRY_MINUTES AI_EAGLE_SOLO_REMOTE_WORKERS AI_EAGLE_MEMBER000_MAX_HOUR_JOBS AI_EAGLE_MEMBER000_RETRY_MINUTES AI_EAGLE_MEMBER000_REMOTE_WORKERS; do
  [[ "${!k}" =~ ^[0-9]+$ ]] && (( ${!k} >= 1 )) || { echo "Invalid $k"; exit 2; }
done
extra=(--local-workers "$AI_LOCAL_WORKERS" --remote-workers "$AI_REMOTE_WORKERS" --ai-source "$AI_SOURCE_MODE")
[[ "$AI_NOMADS_FALLBACK" == 0 ]] || extra+=(--nomads-fallback)
[[ "$NO_PUBLISH" != 1 ]] || extra+=(--no-publish)
[[ -z "${AI_AIGFS_BASE:-}" ]] || extra+=(--aigfs-base "$AI_AIGFS_BASE")
[[ -z "${AI_EAGLE_SOLO_BASE:-}" ]] || extra+=(--eagle-solo-base "$AI_EAGLE_SOLO_BASE")
[[ -z "${AI_EAGLE_MEMBER000_BASE:-}" ]] || extra+=(--eagle-member000-base "$AI_EAGLE_MEMBER000_BASE")
[[ -z "${AI_AIGEFS_BASE:-}" ]] || extra+=(--aigefs-mean-base "$AI_AIGEFS_BASE")
[[ -z "${AI_HGEFS_BASE:-}" ]] || extra+=(--hgefs-mean-base "$AI_HGEFS_BASE")
[[ -z "${AI_GEFS_BASE:-}" ]] || extra+=(--gefs-mean-base "$AI_GEFS_BASE")
[[ -z "${AI_AIGFS_LOCAL_BASE:-}" ]] || extra+=(--aigfs-local-base "$AI_AIGFS_LOCAL_BASE")
[[ -z "${AI_AIGEFS_LOCAL_BASE:-}" ]] || extra+=(--aigefs-mean-local-base "$AI_AIGEFS_LOCAL_BASE")
[[ -z "${AI_HGEFS_LOCAL_BASE:-}" ]] || extra+=(--hgefs-mean-local-base "$AI_HGEFS_LOCAL_BASE")
# Optional GEFS root override applies consistently to both native resolutions.
[[ -z "${AI_GEFS_LOCAL_BASE:-}" ]] || extra+=(--gefs-mean-local-base "$AI_GEFS_LOCAL_BASE" --gefs-mean-p25-local-base "$AI_GEFS_LOCAL_BASE")
echo "AI acquisition: $AI_SOURCE_MODE; local workers=$AI_LOCAL_WORKERS; remote workers=$AI_REMOTE_WORKERS; NOMADS fallback=$AI_NOMADS_FALLBACK"
echo "GEFS policy: fast local-only=$AI_GEFS_FAST_LOCAL_ONLY; older-cycle S3 fallback=$AI_GEFS_BACKFILL_S3_FALLBACK"
gefs_fast_extra=()
if [[ "$AI_SOURCE_MODE" == local && ( "$AI_GEFS_FAST_LOCAL_ONLY" == 1 || "$AI_GEFS_BACKFILL_S3_FALLBACK" != 1 ) ]]; then
  gefs_fast_extra=(--gefs-local-only)
fi
# A lag is an initial *eligibility* threshold, not an assumption that all
# forecast leads are present. Each poll retries unavailable leads.
# The dedicated realtime lane polls initial forecasts before the conservative
# full/backfill eligibility lag. Missing source files remain retryable.
AI_DISCOVERY_LAG_HOURS="${AI_LAG_HOURS}"
# Backfill and realtime must use the same cycle clock: the previous
# operational cycle becomes eligible as soon as its successor takes over.
if [[ "$EVU_CONCURRENT_LANES" == 1 && ( "$EVU_FAST_ONLY" == 1 || "${EVU_RECENT_BACKFILL_ENABLED:-1}" == 1 ) ]]; then
  AI_DISCOVERY_LAG_HOURS="${EVU_AI_OPERATIONAL_LAG_HOURS:-1.0}"
fi
echo "AI discovery lag=${AI_DISCOVERY_LAG_HOURS}h lane=$([[ "$EVU_FAST_ONLY" == 1 ]] && echo realtime || echo backfill)"
CYCLE_CHOICES=$("$PYTHON_BIN" - "$AI_DISCOVERY_LAG_HOURS" "$AI_CATCHUP_CYCLES" <<'PY'
import datetime as d,sys
lag=float(sys.argv[1]);back=int(sys.argv[2])
if not 0<=lag<=12 or not 0<=back<=20:raise SystemExit('AI lag must be 0..12 hours, catchup 0..20 cycles')
now=d.datetime.now(d.timezone.utc)-d.timedelta(hours=lag)
start=now.replace(hour=(now.hour//6)*6,minute=0,second=0,microsecond=0)
for k in range(back+1):print((start-d.timedelta(hours=6*k)).strftime('%Y%m%d %H'))
PY
) || { echo "ERROR: cycle discovery failed" >&2; exit 2; }
[[ -n "$CYCLE_CHOICES" ]] || { echo "ERROR: no cycle choices" >&2; exit 2; }
mapfile -t CYCLES <<<"$CYCLE_CHOICES"
if [[ "$EVU_CONCURRENT_LANES" == 1 ]]; then
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then
    read -r _lane_date _lane_cycle <<<"${CYCLES[0]}"
    exec 9>"$BASE_DIR/.evu_ai_operational_${_lane_date}_${_lane_cycle}.lock"
    if ! flock -n 9; then echo 'AI operational cycle already running'; exit 0; fi
  else
    exec 9>"$BASE_DIR/.evu_ai_backfill.lock"
    if ! flock -n 9; then echo 'AI backfill already running'; exit 0; fi
  fi
fi
# Forecast cyclone tracking is exclusively owned by run_official_track_cron.sh.
status=0
if [[ "$EVU_BACKFILL_ONLY" != 1 && "${EVU_PRIORITY_FAST_ENABLED:-1}" == 1 ]]; then
  read -r fast_date fast_cycle <<<"${CYCLES[0]}"
  echo "PRIORITY FAST BEGIN $(date -u +%FT%TZ) ai ${fast_date}${fast_cycle} early_hours=${EVU_AI_FAST_HOURS:-0-12}"
  fast_start=$SECONDS
  fast_extra=(--no-remote-cleanup --no-local-cleanup)
  fast_rc=0
  fast_groups=("$AI_MODELS")
  if [[ "$AI_MODELS" == all ]]; then
    # Publish low-latency operational AI and local-first GEFS in separate groups.
    # The GEFS invocation automatically includes its 0.25-degree companion.
    # HGEFS has a longer, independent upstream readiness delay. Never make
    # source-ready GEFS mean wait behind unavailable HGEFS inventory/decoding.
    # Model groups stay bounded and serial on this login host; the GEFS group
    # is also independently capable of publishing its companion 0.25-degree
    # fields. Keep HGEFS in the poll, but schedule it last.
    fast_groups=(aigfs,aigefs_mean gefs_mean hgefs_mean)
  fi
  for fast_group in "${fast_groups[@]}"; do
    echo "PRIORITY AI GROUP $fast_group"
    if ! "$PYTHON_BIN" "$BASE_DIR/ai_to_zarr.py" --date "$fast_date" --cycle "$fast_cycle" \
        --models "$fast_group" --hours "${EVU_AI_FAST_HOURS:-0-12}" \
        --max-hour-jobs 0 --retry-failed-minutes "$AI_RETRY_MINUTES" \
        --retention-days "$RETENTION_DAYS" --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
        --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
        --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
        --wgrib2 "$WGRIB2_BIN" "${extra[@]}" "${gefs_fast_extra[@]}" "${fast_extra[@]}"; then
      fast_rc=1; status=1
      echo "WARNING: priority AI group $fast_group failed; continuing with other group"
    fi
  done
  echo "PRIORITY FAST END $(date -u +%FT%TZ) ai ${fast_date}${fast_cycle} rc=$fast_rc elapsed_seconds=$((SECONDS-fast_start))"
fi
if [[ "$EVU_CONCURRENT_LANES" == 1 ]]; then
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then
    echo 'OPERATIONAL AI: newest cycle full horizon, including native profiles as configured'
    CYCLES=("${CYCLES[0]}")
    AI_MAX_HOUR_JOBS="${EVU_OPERATIONAL_AI_MAX_HOUR_JOBS:-18}"
    echo "Bounded realtime reconciliation: AI task budget=$AI_MAX_HOUR_JOBS; remaining forecast hours resume next poll"
  else
    CYCLES=("${CYCLES[@]:1}")
    AI_MAX_HOUR_JOBS="${EVU_BACKFILL_AI_MAX_HOUR_JOBS:-${EVU_BACKFILL_MAX_HOUR_JOBS:-18}}"
    echo "BACKFILL AI: ${#CYCLES[@]} older cycles; full horizon reconciliation"
    (( ${#CYCLES[@]} > 0 )) || exit "$status"
  fi
else
  if [[ "$EVU_FAST_ONLY" == 1 ]]; then
    echo 'PRIORITY FAST ONLY: skip older models, EAGLE Solo, convective research'
    exit "$status"
  fi
fi
# HGEFS late-arriving operational data can remain incomplete when newer
# AIGFS/AIGEFS cycles become eligible.  Give SOURCE-READY previous HGEFS
# cycles a bounded priority repair inside the ALREADY-INSTALLED concurrent
# backfill invocation, before its ordinary older-cycle rotation.  This cannot
# hold up the separate real-time lane, change AI_CATCHUP_CYCLES, or alter cron.
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 &&
      "${AI_HGEFS_LATE_PRIORITY_ENABLED:-1}" == 1 && "$AI_SOURCE_MODE" == local &&
      ( "$AI_MODELS" == all || "$AI_MODELS" == all-with-development ||
        ",$AI_MODELS," == *",hgefs_mean,"* ) ]]; then
  hgefs_late_max_cycles="${AI_HGEFS_LATE_MAX_CYCLES:-2}"
  hgefs_late_jobs="${AI_HGEFS_LATE_MAX_HOUR_JOBS:-18}"
  hgefs_late_workers="${AI_HGEFS_LATE_LOCAL_WORKERS:-8}"
  if [[ ! "$hgefs_late_jobs" =~ ^[0-9]+$ || "$hgefs_late_jobs" == 0 ||
        ! "$hgefs_late_workers" =~ ^[0-9]+$ || "$hgefs_late_workers" == 0 ]]; then
    echo 'WARNING: invalid HGEFS late-priority hour/worker settings; skipping' >&2
  else
    hgefs_late_args=(--output-root "$OUTPUT_ROOT"
        --operational-lag-hours "${EVU_AI_OPERATIONAL_LAG_HOURS:-1.0}"
        --catchup-cycles "$AI_CATCHUP_CYCLES"
        --max-cycles "$hgefs_late_max_cycles")
    [[ -z "${AI_HGEFS_LOCAL_BASE:-}" ]] || hgefs_late_args+=(--hgefs-local-base "$AI_HGEFS_LOCAL_BASE")
    if hgefs_late_plan=$("$PYTHON_BIN" "$BASE_DIR/hgefs_late_priority.py" "${hgefs_late_args[@]}"); then
      while read -r hgefs_date hgefs_cycle hgefs_missing; do
        [[ -n "$hgefs_date" ]] || continue
        exec 8>"$BASE_DIR/.evu_ai_operational_${hgefs_date}_${hgefs_cycle}.lock"
        if ! flock -n 8; then
          echo "HGEFS LATE PRIORITY: ${hgefs_date}${hgefs_cycle} still owned; defer"
          exec 8>&-
          continue
        fi
        echo "HGEFS LATE PRIORITY: ${hgefs_date} ${hgefs_cycle}Z source-ready missing_t2m=${hgefs_missing}"
        if ! "$PYTHON_BIN" "$BASE_DIR/ai_to_zarr.py" \
            --date "$hgefs_date" --cycle "$hgefs_cycle" --models hgefs_mean \
            --reconcile-missing --max-hour-jobs "$hgefs_late_jobs" \
            --retry-failed-minutes "$AI_RETRY_MINUTES" \
            --retention-days "$RETENTION_DAYS" --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
            --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
            --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
            --wgrib2 "$WGRIB2_BIN" "${extra[@]}" \
            --local-workers "$hgefs_late_workers" --remote-workers "$AI_REMOTE_WORKERS" \
            --no-local-cleanup --no-remote-cleanup; then
          echo "WARNING: late HGEFS ${hgefs_date}${hgefs_cycle} failed; retry next backfill poll" >&2
          status=1
        fi
        exec 8>&-
      done <<<"$hgefs_late_plan"
    else
      echo 'WARNING: HGEFS source-aware late-priority planner failed; continuing regular backfill' >&2
      status=1
    fi
  fi
fi

if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 && "${EVU_PRIORITY_ROTATING_CATCHUP:-1}" == 1 && ${#CYCLES[@]} -gt 1 ]]; then
  cursor="$WORK_ROOT/.priority_rotation_ai_concurrent"
  last=$(cat "$cursor" 2>/dev/null || echo 0)
  [[ "$last" =~ ^[0-9]{1,8}$ ]] || last=0
  idx=$((last % ${#CYCLES[@]}))
  if [[ "${EVU_RECENT_BACKFILL_ENABLED:-1}" == 1 ]]; then
    recent_marker="$cursor.recent_cycle"
    last_prior=$(cat "$recent_marker" 2>/dev/null || true)
    if recent_idx=$("$PYTHON_BIN" "$BASE_DIR/evu_recent_backfill.py" --output-root "$OUTPUT_ROOT" \
        --family ai --models "$AI_MODELS" --cursor "$last" --last-prior "$last_prior" "${CYCLES[@]}"); then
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
  cursor="$WORK_ROOT/.priority_rotation_ai"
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
fi
for item in "${CYCLES[@]}"; do
  read -r date cycle <<<"$item"
  # A prior operational pass can still own this cycle at handoff. Never
  # wait on it in backfill or start a second family wrapper for the same run.
  if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then
    exec 8>"$BASE_DIR/.evu_ai_operational_${date}_${cycle}.lock"
    if ! flock -n 8; then
      echo "RECENT BACKFILL: ${date}${cycle} still owned by another poll; defer"
      exec 8>&-
      continue
    fi
  fi
  cycle_timer=$SECONDS
  echo "FULL CYCLE BEGIN $(date -u +%FT%TZ) ai ${date}${cycle}"
  echo "AI/GEFS poll $date $cycle UTC"
  gefs_cycle_extra=()
  if [[ "$AI_SOURCE_MODE" == local ]]; then
    if [[ "$AI_GEFS_BACKFILL_S3_FALLBACK" != 1 ]]; then
      gefs_cycle_extra=(--gefs-local-only)
    elif [[ "$EVU_FAST_ONLY" == 1 && "$AI_GEFS_FAST_LOCAL_ONLY" == 1 ]]; then
      gefs_cycle_extra=(--gefs-local-only)
    elif [[ "$EVU_CONCURRENT_LANES" != 1 && "$AI_GEFS_FAST_LOCAL_ONLY" == 1 && "$item" == "${CYCLES[0]}" ]]; then
      gefs_cycle_extra=(--gefs-local-only)
    fi
  fi
  if ! "$PYTHON_BIN" "$BASE_DIR/ai_to_zarr.py" \
      --date "$date" --cycle "$cycle" --models "$AI_MODELS" \
      --reconcile-missing --max-hour-jobs "$AI_MAX_HOUR_JOBS" \
      --retry-failed-minutes "$AI_RETRY_MINUTES" --retention-days "$RETENTION_DAYS" \
      --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
      --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
      --wgrib2 "$WGRIB2_BIN" "${lane_full_extra[@]}" "${extra[@]}" "${gefs_cycle_extra[@]}"; then
    echo "WARNING AI/GEFS $date $cycle failed; later polls will retry"
    status=1
  fi
  echo "FULL CYCLE END $(date -u +%FT%TZ) ai ${date}${cycle} elapsed_seconds=$((SECONDS-cycle_timer))"
  if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_BACKFILL_ONLY" == 1 ]]; then exec 8>&-; fi
  if [[ "${EVU_CASE_YIELD_ENABLED:-0}" == 1 ]] && evu_priority_requested "$BASE_DIR" ai; then
    echo 'PRIORITY YIELD: AI fast poll waiting; defer older cycles and experimental EAGLE work'
    exit "$status"
  fi
done
if [[ "$EVU_CONCURRENT_LANES" == 1 && "$EVU_FAST_ONLY" == 1 ]]; then
  echo "AI operational full-horizon pass complete (status=$status)"
  exit "$status"
fi
# EAGLE Solo is experimental and fetched remotely even when operational
# AI_SOURCE_MODE=local. Run as a separate bounded pass; the normal AI model
# sequence and its worker budget remain unchanged. The previous-cycle retries
# permit late or incomplete AWS objects to be filled incrementally.
if [[ "${EVU_EAGLE_DEDICATED:-0}" != 1 && "$AI_EAGLE_SOLO_ENABLED" == 1 && "$AI_MODELS" != all-with-development && ",${AI_MODELS}," != *,eagle_solo,* ]]; then
  selected=$("$PYTHON_BIN" "$BASE_DIR/eagle_cycle_window.py" --days "$RETENTION_DAYS" --catchup "$AI_EAGLE_SOLO_CATCHUP_CYCLES" --lag "$AI_EAGLE_SOLO_LAG_HOURS" --cursor "$WORK_ROOT/.priority_rotation_eagle")
  EAGLE_CYCLES=()
  if [[ -n "$selected" ]]; then mapfile -t EAGLE_CYCLES <<< "$selected"; fi
  eagle_extra=(--remote-workers "$AI_EAGLE_SOLO_REMOTE_WORKERS" --local-workers "$AI_LOCAL_WORKERS" --ai-source remote)
  [[ "$NO_PUBLISH" != 1 ]] || eagle_extra+=(--no-publish)
  [[ -z "${AI_EAGLE_SOLO_BASE:-}" ]] || eagle_extra+=(--eagle-solo-base "$AI_EAGLE_SOLO_BASE")
  for item in "${EAGLE_CYCLES[@]}"; do
    read -r date cycle <<<"$item"
    echo "EAGLE Solo developmental poll $date $cycle UTC (lag=${AI_EAGLE_SOLO_LAG_HOURS}h; remote workers=$AI_EAGLE_SOLO_REMOTE_WORKERS)"
    if ! "$PYTHON_BIN" "$BASE_DIR/ai_to_zarr.py" \
      --date "$date" --cycle "$cycle" --models eagle_solo \
      --reconcile-missing --max-hour-jobs "$AI_EAGLE_SOLO_MAX_HOUR_JOBS" \
      --retry-failed-minutes "$AI_EAGLE_SOLO_RETRY_MINUTES" --retention-days "$RETENTION_DAYS" \
      --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
      --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
      --wgrib2 "$WGRIB2_BIN" "${eagle_extra[@]}"; then
      echo "WARNING EAGLE Solo $date $cycle failed; later polls will retry"
      status=1
    fi
  done
fi
# EAGLE Ensemble member 000 temporary replacement for the HEAGLE panel.
# EAGLE member000 is experimental and fetched remotely even when operational
# AI_SOURCE_MODE=local. Run as a separate bounded pass; the normal AI model
# sequence and its worker budget remain unchanged. The previous-cycle retries
# permit late or incomplete AWS objects to be filled incrementally.
if [[ "${EVU_EAGLE_DEDICATED:-0}" != 1 && "$AI_EAGLE_MEMBER000_ENABLED" == 1 && "$AI_MODELS" != all-with-development && ",${AI_MODELS}," != *,eagle_member000,* ]]; then
  selected=$("$PYTHON_BIN" "$BASE_DIR/eagle_cycle_window.py" --days "$RETENTION_DAYS" --catchup "$AI_EAGLE_MEMBER000_CATCHUP_CYCLES" --lag "$AI_EAGLE_MEMBER000_LAG_HOURS" --cursor "$WORK_ROOT/.priority_rotation_eagle_member000")
  EAGLE_MEMBER_CYCLES=()
  if [[ -n "$selected" ]]; then mapfile -t EAGLE_MEMBER_CYCLES <<< "$selected"; fi
  eagle_extra=(--remote-workers "$AI_EAGLE_MEMBER000_REMOTE_WORKERS" --local-workers "$AI_LOCAL_WORKERS" --ai-source remote)
  [[ "$NO_PUBLISH" != 1 ]] || eagle_extra+=(--no-publish)
  [[ -z "${AI_EAGLE_MEMBER000_BASE:-}" ]] || eagle_extra+=(--eagle-member000-base "$AI_EAGLE_MEMBER000_BASE")
  for item in "${EAGLE_MEMBER_CYCLES[@]}"; do
    read -r date cycle <<<"$item"
    echo "EAGLE member000 developmental poll $date $cycle UTC (lag=${AI_EAGLE_MEMBER000_LAG_HOURS}h; remote workers=$AI_EAGLE_MEMBER000_REMOTE_WORKERS)"
    if ! "$PYTHON_BIN" "$BASE_DIR/ai_to_zarr.py" \
      --date "$date" --cycle "$cycle" --models eagle_member000 \
      --reconcile-missing --max-hour-jobs "$AI_EAGLE_MEMBER000_MAX_HOUR_JOBS" \
      --retry-failed-minutes "$AI_EAGLE_MEMBER000_RETRY_MINUTES" --retention-days "$RETENTION_DAYS" \
      --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
      --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
      --wgrib2 "$WGRIB2_BIN" "${eagle_extra[@]}"; then
      echo "WARNING EAGLE member000 $date $cycle failed; later polls will retry"
      status=1
    fi
  done
fi
if [[ -f "$BASE_DIR/cleanup_cron_logs.py" ]]; then
  "$PYTHON_BIN" "$BASE_DIR/cleanup_cron_logs.py" --logs-dir "$BASE_DIR/logs" \
    --retention-days "$RETENTION_DAYS" --prefix ai_incremental || true
fi
# Pass shared settings to the independent convective-object research collector.
export EVU_BASE_DIR="$BASE_DIR" PYTHON_BIN OUTPUT_ROOT PUBLISH_HOST PUBLISH_DIR NO_PUBLISH
export CONVECTIVE_RESEARCH_ENABLED CONVECTIVE_RESEARCH_MAX_NEW_HOURS CONVECTIVE_RESEARCH_ARCHIVE_ROOT
export RESEARCH_DASHBOARD_HOST RESEARCH_DASHBOARD_DIR CONVECTIVE_RESEARCH_FEED_PUBLISH
if [[ "${CONVECTIVE_RESEARCH_ENABLED:-1}" == 1 && "${CONVECTIVE_RESEARCH_SCHEDULER:-inline}" != dedicated ]]; then
  "$BASE_DIR/run_convective_research.sh" ai || status=1
fi
# Surface-weather analysis runs exclusively from its own cron entry.
printf 'AI/GEFS poll END %s UTC status=%s\n' "$(date -u +%FT%TZ)" "$status"
exit "$status"
