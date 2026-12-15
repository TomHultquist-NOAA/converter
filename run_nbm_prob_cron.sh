#!/usr/bin/env bash
# Independent NBM probabilities/spread lane. Manual activation only.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
BASE_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "$BASE_DIR/logs" "$BASE_DIR/work"
CRON_HOST="$(hostname -s 2>/dev/null || printf unknown)"
[[ "$CRON_HOST" =~ ^[A-Za-z0-9_.-]+$ ]] || CRON_HOST=unknown
LOGFILE="$BASE_DIR/logs/nbm_prob_$(date -u +%Y%m%d_%H%M%S)_${CRON_HOST}_$$.log"
exec >>"$LOGFILE" 2>&1
printf 'NBM PROBS start %s host=%s pid=%s\n' "$(date -u +%FT%TZ)" "$(hostname -s)" "$$"
# Lock only this lane, never block operational deterministic NBM or REFS.
exec 9>"$BASE_DIR/work/nbm_prob_cron.lock"
if ! flock -n 9; then echo 'NBM Probs already running; skip'; exit 0; fi
if [[ ! -r "$BASE_DIR/converter_cron_env.sh" ]]; then
 echo 'converter_cron_env.sh unavailable; capture existing runtime' >&2; exit 2
fi
set +u; source "$BASE_DIR/converter_cron_env.sh"; set -u
if [[ -r "$BASE_DIR/converter_config.sh" ]]; then
 set +u; source "$BASE_DIR/converter_config.sh"; set -u
fi
PYTHON="${PYTHON_BIN:-python3}"
WGRIB2="${WGRIB2_BIN:-$(command -v wgrib2 || true)}"
if [[ -z "$WGRIB2" || ! -x "$WGRIB2" ]]; then echo 'wgrib2 unavailable' >&2; exit 127; fi
"$PYTHON" - <<'PY'
import sys
if sys.version_info < (3,8):raise SystemExit('Python 3.8+ required')
PY
# Use native WCOSS2 operational NBM core for the latest NBM 01/07/13/19Z cycle.
CYCLE_INFO="$(cd "$BASE_DIR" && "$PYTHON" - <<'PY'
import datetime as dt
import wcoss2_local_sources as local
now=dt.datetime.now(dt.timezone.utc)
for lag in range(0,55):
 t=now-dt.timedelta(hours=lag)
 if t.hour not in (1,7,13,19):continue
 if local.nbm(t.strftime('%Y%m%d'),t.strftime('%H'),3):
  print(t.strftime('%Y%m%d %H'));break
PY
)"
if [[ -z "$CYCLE_INFO" ]]; then echo 'No local 01/07/13/19Z NBM F003 core product in past 54 hours'; exit 0; fi
read -r YYYYMMDD CC <<< "$CYCLE_INFO"
PROTECTED_ARGS=()
if [[ -n "${PROTECTED_CYCLES_FILE:-}" ]]; then
 PROTECTED_ARGS=(--protected-cycles-file "$PROTECTED_CYCLES_FILE")
elif [[ -f "$BASE_DIR/protected_cycles.json" ]]; then
 PROTECTED_ARGS=(--protected-cycles-file "$BASE_DIR/protected_cycles.json")
fi
PUBLISH_ARGS=()
if [[ "${NBM_PROB_PUBLISH:-0}" == 1 ]]; then
 if [[ -z "${PUBLISH_HOST:-}" || -z "${PUBLISH_DIR:-}" ]]; then
  echo 'NBM_PROB_PUBLISH=1 but PUBLISH_HOST/PUBLISH_DIR missing' >&2;exit 2
 fi
 PUBLISH_ARGS=(--publish --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR")
fi
printf 'NBM cycle %s %sZ, hours=%s fields=%s publish=%s\n' "$YYYYMMDD" "$CC" "${NBM_PROB_MAX_HOURS:-10}" "${NBM_PROB_MAX_FIELDS:-96}" "${NBM_PROB_PUBLISH:-0}"
"$PYTHON" "$BASE_DIR/nbm_ensemble_products.py" \
 --date "$YYYYMMDD" --cycle "$CC" --hours "${NBM_PROB_HOURS:-1-180}" \
 --max-hours "${NBM_PROB_MAX_HOURS:-10}" --max-fields "${NBM_PROB_MAX_FIELDS:-96}" \
 --sources "${NBM_PROB_SOURCES:-core}" \
 --output-root "$BASE_DIR/zarr" --work-root "$BASE_DIR/work" \
 --wgrib2 "$WGRIB2" --retention-days "${NBM_PROB_RETENTION_DAYS:-7}" \
 "${PROTECTED_ARGS[@]}" \
 "${PUBLISH_ARGS[@]}"
printf 'NBM PROBS end %s\n' "$(date -u +%FT%TZ)"
