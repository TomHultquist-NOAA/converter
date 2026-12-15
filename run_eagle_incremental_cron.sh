#!/usr/bin/env bash
# Dedicated EAGLE source lane. Schedule --solo and --member000 independently.
# Deliberately no global AI/backfill lock; each model owns only its own lane.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
case "${1:-}" in
  --solo) FAMILY=SOLO; MODEL=eagle_solo; TAG=eagle_solo ;;
  --member000) FAMILY=MEMBER000; MODEL=eagle_member000; TAG=eagle_member000 ;;
  *) echo 'Usage: run_eagle_incremental_cron.sh --solo|--member000' >&2; exit 2 ;;
esac
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
mkdir -p "$BASE_DIR/logs"
exec >>"$BASE_DIR/logs/${TAG}_$(date -u +%Y%m%d_%H%M%S)_$$.log" 2>&1
printf 'EAGLE %s START %s UTC PID=%s host=%s\n' "$MODEL" "$(date -u +%FT%TZ)" "$$" "$(hostname -s)"
CONVERTER_ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
[[ -r "$CONVERTER_ENV_FILE" ]] || { echo "Missing runtime $CONVERTER_ENV_FILE" >&2; exit 2; }
set +u; source "$CONVERTER_ENV_FILE"; set -u
CONVERTER_CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
if [[ -r "$CONVERTER_CONFIG_FILE" ]]; then set +u; source "$CONVERTER_CONFIG_FILE"; set -u; fi
ENABLE_KEY="AI_EAGLE_${FAMILY}_ENABLED"
[[ "${AI_ENABLED:-1}" == 1 && "${!ENABLE_KEY:-1}" == 1 ]] || { echo "$MODEL disabled"; exit 0; }
PYTHON_BIN="${PYTHON_BIN:-python3}"; WGRIB2_BIN="${WGRIB2_BIN:-$(command -v wgrib2 || true)}"
[[ -x "$PYTHON_BIN" && -x "$WGRIB2_BIN" ]] || { echo 'Python/wgrib2 not executable' >&2; exit 127; }
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"; WORK_ROOT="${WORK_ROOT:-$BASE_DIR/work}"
mkdir -p "$WORK_ROOT"
# One family lock, including across login hosts when WORK_ROOT is shared.
exec 9>"$WORK_ROOT/.evu_${TAG}_dedicated.lock"
if ! flock -n 9; then echo "EAGLE ${MODEL}: previous dedicated poll active; skip"; exit 0; fi
LAG_KEY="AI_EAGLE_${FAMILY}_LAG_HOURS"; CATCH_KEY="AI_EAGLE_${FAMILY}_CATCHUP_CYCLES"
JOBS_KEY="AI_EAGLE_${FAMILY}_MAX_HOUR_JOBS"; WORKERS_KEY="AI_EAGLE_${FAMILY}_REMOTE_WORKERS"
RETRY_KEY="AI_EAGLE_${FAMILY}_RETRY_MINUTES"; BASE_KEY="AI_EAGLE_${FAMILY}_BASE"
LAG="${!LAG_KEY:-$([[ "$MODEL" == eagle_solo ]] && echo 7.0 || echo 4.0)}"
CATCH="${!CATCH_KEY:-56}"; JOBS="${!JOBS_KEY:-24}"; WORKERS="${!WORKERS_KEY:-4}"; RETRY="${!RETRY_KEY:-20}"
[[ "$JOBS" =~ ^[0-9]+$ && "$WORKERS" =~ ^[0-9]+$ && "$RETRY" =~ ^[0-9]+$ ]] || exit 2
(( JOBS >= 1 && WORKERS >= 1 && RETRY >= 1 )) || exit 2
PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
PROTECTED_CYCLES_FILE="${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}"
RETENTION_DAYS="${AI_RETENTION_DAYS:-14}"
# Select the newest eligible candidate plus one older timestamp in rotation.
# The full scan window is bounded by initialization age, not just cycle count.
selected=$("$PYTHON_BIN" "$BASE_DIR/eagle_cycle_window.py" --days "$RETENTION_DAYS" --catchup "$CATCH" --lag "$LAG" --cursor "$WORK_ROOT/.priority_rotation_${TAG}_dedicated")
[[ -n "$selected" ]] || { echo "No EAGLE cycles eligible"; exit 0; }
mapfile -t CYCLES <<< "$selected"
echo "EAGLE $MODEL retention_days=$RETENTION_DAYS prior_cycle_limit=$CATCH selected_cycles=${#CYCLES[@]}"
extra=(--remote-workers "$WORKERS" --local-workers "${AI_LOCAL_WORKERS:-8}" --ai-source remote --no-local-cleanup --no-remote-cleanup)
# EAGLE has its own cron wrappers rather than the standard AI wrapper.
# Do not publish inline when the dedicated forecast sidecar is the owner.
if [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 || "${NO_PUBLISH:-0}" == 1 ]]; then
  extra+=(--no-publish)
fi
[[ -z "${!BASE_KEY:-}" ]] || extra+=("--${TAG//_/-}-base" "${!BASE_KEY}")
status=0
for item in "${CYCLES[@]}"; do
  read -r date cycle <<<"$item"
  echo "EAGLE $MODEL $date $cycle selected $(date -u +%FT%TZ) max_hour_jobs=$JOBS remote_workers=$WORKERS retry=$RETRY"
  if ! "$PYTHON_BIN" "$BASE_DIR/ai_to_zarr.py" --date "$date" --cycle "$cycle" --models "$MODEL" \
       --reconcile-missing --max-hour-jobs "$JOBS" --retry-failed-minutes "$RETRY" \
       --retention-days "$RETENTION_DAYS" --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
       --protected-cycles-file "$PROTECTED_CYCLES_FILE" \
       --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR" \
       --wgrib2 "$WGRIB2_BIN" "${extra[@]}"; then
    echo "WARNING EAGLE $MODEL $date $cycle failed"; status=1
  fi
  "$PYTHON_BIN" "$BASE_DIR/eagle_hour_status.py" --model "$MODEL" --date "$date" --cycle "$cycle" \
    --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" || true
done
printf 'EAGLE %s END %s UTC status=%s\n' "$MODEL" "$(date -u +%FT%TZ)" "$status"
exit "$status"
