#!/usr/bin/env bash
# OMD EVU: independent, bounded operational REFS probability/spread lane.
# Manual cron activation only; never edit existing regional/AI cron jobs.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
BASE_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "$BASE_DIR/logs" "$BASE_DIR/work"
CRON_HOST="$(hostname -s 2>/dev/null || printf unknown)"
[[ "$CRON_HOST" =~ ^[A-Za-z0-9_.-]+$ ]] || CRON_HOST=unknown
LOGFILE="$BASE_DIR/logs/refs_prob_$(date -u +%Y%m%d_%H%M%S)_${CRON_HOST}_$$.log"
exec >>"$LOGFILE" 2>&1
printf 'REFS PROBS start %s host=%s pid=%s\n' "$(date -u +%FT%TZ)" "$(hostname -s)" "$$"
# The independent lock prevents only overlapping invocations of this lane.
exec 9>"$BASE_DIR/work/refs_prob_cron.lock"
if ! flock -n 9; then echo 'Another REFS Probs run is active; skip'; exit 0; fi
# Existing captured WCOSS2 binaries and private publication settings.
if [[ ! -r "$BASE_DIR/converter_cron_env.sh" ]]; then
 echo 'Missing converter_cron_env.sh: run existing capture_converter_runtime.sh first' >&2; exit 2
fi
set +u; source "$BASE_DIR/converter_cron_env.sh"; set -u
if [[ -r "$BASE_DIR/converter_config.sh" ]]; then
 set +u; source "$BASE_DIR/converter_config.sh"; set -u
fi
PYTHON="${PYTHON_BIN:-python3}"
WGRIB2="${WGRIB2_BIN:-$(command -v wgrib2 || true)}"
if [[ ! -x "$(command -v "$PYTHON" 2>/dev/null || true)" ]]; then echo 'Python not executable' >&2; exit 127; fi
if [[ -z "$WGRIB2" || ! -x "$WGRIB2" ]]; then echo 'wgrib2 is not executable' >&2; exit 127; fi
"$PYTHON" - <<'PY'
import sys
if sys.version_info < (3,8):
 raise SystemExit('REFS probability converter requires Python 3.8+ from captured WCOSS2 runtime')
PY
# Latest native cycle with both products present. No fabricated forecast date.
CYCLE_INFO="$(cd "$BASE_DIR" && "$PYTHON" - <<'PY'
import datetime as dt
import wcoss2_local_sources as local
now=dt.datetime.now(dt.timezone.utc)
for lag in range(0,43,6):
 t=now-dt.timedelta(hours=lag)
 cyc=(t.hour//6)*6
 when=t.replace(hour=cyc,minute=0,second=0,microsecond=0)
 date=when.strftime('%Y%m%d');cycle='%02d'%cyc
 if local.regional('refs_prob',date,cycle,1,'prob') and local.regional('refs_spread',date,cycle,1,'sprd'):
  print(date,cycle)
  break
PY
)"
if [[ -z "$CYCLE_INFO" ]]; then echo 'No available local REFS prob/sprd cycle in past 42 hours'; exit 0; fi
read -r YYYYMMDD CC <<< "$CYCLE_INFO"
PROTECTED_ARGS=()
if [[ -n "${PROTECTED_CYCLES_FILE:-}" ]]; then
 PROTECTED_ARGS=(--protected-cycles-file "$PROTECTED_CYCLES_FILE")
elif [[ -f "$BASE_DIR/protected_cycles.json" ]]; then
 PROTECTED_ARGS=(--protected-cycles-file "$BASE_DIR/protected_cycles.json")
fi
# Publication remains opt-in until manual WCOSS2/RZDM test succeeds.
PUBLISH_ARGS=()
if [[ "${REFS_PROB_PUBLISH:-0}" == 1 ]]; then
 if [[ -z "${PUBLISH_HOST:-}" || -z "${PUBLISH_DIR:-}" ]]; then
  echo 'REFS_PROB_PUBLISH=1 but PUBLISH_HOST/PUBLISH_DIR missing' >&2; exit 2
 fi
 PUBLISH_ARGS=(--publish --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR")
fi
printf 'Cycle %s %sZ, max_hours=%s, batch=%s, publish=%s\n' "$YYYYMMDD" "$CC" "${REFS_PROB_MAX_HOURS:-12}" "${REFS_PROB_DECODE_BATCH:-4}" "${REFS_PROB_PUBLISH:-0}"
LATEST_RESULT="$("$PYTHON" "$BASE_DIR/refs_ensemble_products.py" \
 --date "$YYYYMMDD" --cycle "$CC" --hours 1-60 \
 --max-hours "${REFS_PROB_MAX_HOURS:-12}" \
 --decode-batch "${REFS_PROB_DECODE_BATCH:-4}" \
 --output-root "$BASE_DIR/zarr" --work-root "$BASE_DIR/work" \
 --wgrib2 "$WGRIB2" --retention-days "${REFS_PROB_RETENTION_DAYS:-7}" \
 "${PROTECTED_ARGS[@]}" \
 "${PUBLISH_ARGS[@]}")"
printf '%s\n' "$LATEST_RESULT"
# Repair recent older cycles ONLY when no new native field-hours were added
# to the newest source-ready cycle. This is bounded, optional, and shares the
# lane's lock so two publication catalogs cannot overwrite one another.
if [[ "$LATEST_RESULT" =~ REFS\ probabilistic\ products:\ 0\ field\ hours ]]; then
 REPAIR_CYCLES="${REFS_PROB_REPAIR_CYCLES:-3}"
 REPAIR_HOURS="${REFS_PROB_REPAIR_MAX_HOURS:-3}"
 if [[ "$REPAIR_CYCLES" =~ ^[0-9]+$ && "$REPAIR_HOURS" =~ ^[0-9]+$ ]] &&
    (( REPAIR_CYCLES >= 1 && REPAIR_CYCLES <= 3 && REPAIR_HOURS >= 1 && REPAIR_HOURS <= 12 )); then
  REPAIR_INFO="$(cd "$BASE_DIR" && "$PYTHON" "$BASE_DIR/select_refs_prob_repair_cycle.py" \
   --date "$YYYYMMDD" --cycle "$CC" --max-previous "$REPAIR_CYCLES" \
   --work-root "$BASE_DIR/work")"
  if [[ -n "$REPAIR_INFO" ]]; then
   read -r REPAIR_DATE REPAIR_CC <<< "$REPAIR_INFO"
   printf 'REFS PROBS recent-cycle repair %s %sZ, max_hours=%s\n' "$REPAIR_DATE" "$REPAIR_CC" "$REPAIR_HOURS"
   "$PYTHON" "$BASE_DIR/refs_ensemble_products.py" \
    --date "$REPAIR_DATE" --cycle "$REPAIR_CC" --hours 1-60 \
    --max-hours "$REPAIR_HOURS" --decode-batch "${REFS_PROB_DECODE_BATCH:-4}" \
    --output-root "$BASE_DIR/zarr" --work-root "$BASE_DIR/work" \
    --wgrib2 "$WGRIB2" --retention-days "${REFS_PROB_RETENTION_DAYS:-7}" \
    "${PROTECTED_ARGS[@]}" \
    "${PUBLISH_ARGS[@]}"
  fi
 fi
fi
printf 'REFS PROBS end %s\n' "$(date -u +%FT%TZ)"
