#!/usr/bin/env bash
# Independent delayed EAGLE Ensemble Mean; no remote fallback, no deletion.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
mkdir -p "$BASE_DIR/logs"
exec >>"$BASE_DIR/logs/eagle_ensemble_$(date -u +%Y%m%d_%H%M%S)_$$.log" 2>&1
printf 'EAGLE MEAN START %s UTC PID=%s host=%s\n' "$(date -u +%FT%TZ)" "$$" "$(hostname -s)"
set +u
source "${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
source "${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
set -u
[[ "${AI_ENABLED:-1}" == 1 && "${AI_EAGLE_ENSEMBLE_ENABLED:-1}" == 1 ]] || exit 0
PYTHON_BIN="${PYTHON_BIN:-python3}"; WGRIB2_BIN="${WGRIB2_BIN:-$(command -v wgrib2 || true)}"
[[ -x "$PYTHON_BIN" && -x "$WGRIB2_BIN" ]] || { echo 'Python/wgrib2 not executable'; exit 127; }
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"; WORK_ROOT="${WORK_ROOT:-$BASE_DIR/work}"
mkdir -p "$WORK_ROOT"
exec 9>"$WORK_ROOT/.evu_eagle_ensemble_dedicated.lock"
flock -n 9 || { echo 'EAGLE mean previous poll active; skip'; exit 0; }
ROOT="${AI_EAGLE_ENSEMBLE_LOCAL_BASE:-/lfs/h2/emc/ptmp/bo.cui/com/aigefs/v1.0}"
DAYS="${AI_RETENTION_DAYS:-14}"; CATCH="${AI_EAGLE_ENSEMBLE_CATCHUP_CYCLES:-56}"
JOBS="${AI_EAGLE_ENSEMBLE_MAX_HOUR_JOBS:-8}"; WORKERS="${AI_EAGLE_ENSEMBLE_LOCAL_WORKERS:-2}"
RETRY="${AI_EAGLE_ENSEMBLE_RETRY_MINUTES:-30}"
for n in "$CATCH" "$JOBS" "$WORKERS" "$RETRY"; do [[ "$n" =~ ^[0-9]+$ ]] || exit 2; done
(( CATCH <= 124 && JOBS >= 1 && WORKERS >= 1 && RETRY >= 1 )) || exit 2
# Discovery follows actual native cycles, not an assumption that today-4d exists.
cycles=$("$PYTHON_BIN" "$BASE_DIR/eagle_mean_sources.py" --root "$ROOT" --days "$DAYS")
[[ -n "$cycles" ]] || { echo 'No EAGLE mean cycles eligible; next cron poll will retry'; exit 0; }
selected=$(printf '%s\n' "$cycles" | "$PYTHON_BIN" "$BASE_DIR/eagle_cycle_window.py" --days "$DAYS" --catchup "$CATCH" --cursor "$WORK_ROOT/.priority_rotation_eagle_ensemble_dedicated")
[[ -n "$selected" ]] || exit 0
mapfile -t CYCLES <<< "$selected"
echo "EAGLE mean retention_days=$DAYS prior_cycle_limit=$CATCH selected_cycles=${#CYCLES[@]}"
# In recovery, only the recovery publisher is allowed to commit RZDM data.
extra=(--no-local-cleanup --no-remote-cleanup)
if [[ "${NO_PUBLISH:-0}" == 1 || "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 || "${EVU_RECOVERY_PUBLISH_ENABLED:-0}" == 1 ]]; then extra+=(--no-publish); fi
status=0
for item in "${CYCLES[@]}"; do
  read -r date cycle <<< "$item"
  echo "EAGLE ensemble mean $date $cycle selected; local only; $JOBS leads, $WORKERS workers"
  if ! "$PYTHON_BIN" "$BASE_DIR/ai_to_zarr.py" --date "$date" --cycle "$cycle" --models eagle_ensemble \
      --ai-source local --eagle-ensemble-local-base "$ROOT" --reconcile-missing --max-hour-jobs "$JOBS" \
      --retry-failed-minutes "$RETRY" --local-workers "$WORKERS" --remote-workers 1 \
      --retention-days "$DAYS" --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" \
      --protected-cycles-file "${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}" \
      --publish-host "${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}" \
      --publish-dir "${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}" \
      --wgrib2 "$WGRIB2_BIN" "${extra[@]}"; then status=1; fi
  "$PYTHON_BIN" "$BASE_DIR/eagle_hour_status.py" --model eagle_ensemble --date "$date" --cycle "$cycle" \
    --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" || true
done
printf 'EAGLE MEAN END %s UTC status=%s\n' "$(date -u +%FT%TZ)" "$status"
exit "$status"
