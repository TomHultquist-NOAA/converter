#!/usr/bin/env bash
# Independent newest-first RAP F000 native sounding lane.
# Intentionally separate from long-running regional fast/backfill conversion.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
BASE_DIR="${EVU_BASE_DIR:-$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)}"
mkdir -p "$BASE_DIR/logs" "$BASE_DIR/work"
HOST="$(hostname -s 2>/dev/null || printf unknown)"
[[ "$HOST" =~ ^[A-Za-z0-9_.-]+$ ]] || HOST=unknown
LOGFILE="$BASE_DIR/logs/rap_profile_fast_$(date -u +%Y%m%d_%H%M%S)_${HOST}_$$.log"
exec >>"$LOGFILE" 2>&1
printf 'RAP SOUNDING FAST START %s host=%s pid=%s\n' "$(date -u +%FT%TZ)" "$HOST" "$$"
trap 'rc=$?; printf "RAP SOUNDING FAST END %s rc=%s\\n" "$(date -u +%FT%TZ)" "$rc"; exit "$rc"' EXIT

ENVFILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
CFGFILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
[[ -r "$ENVFILE" ]] || { echo "Missing cron environment $ENVFILE" >&2; exit 2; }
set +u; source "$ENVFILE"; set -u
[[ -r "$CFGFILE" ]] || { echo "Missing configuration $CFGFILE" >&2; exit 2; }
set +u; source "$CFGFILE"; set -u
if [[ "${SOUNDING_PROFILES_ENABLED:-1}" != 1 || "${SOUNDING_PROFILE_RAP_ENABLED:-1}" != 1 ]]; then
 echo 'Native RAP profiles disabled in configuration'; exit 0
fi
if [[ "${RAP_PROFILE_STANDALONE:-0}" != 1 ]]; then
 echo 'RAP_PROFILE_STANDALONE is not enabled; existing regional backfill remains responsible for RAP'; exit 0
fi
PYTHON="${PYTHON_BIN:-python3}"
WGRIB2="${WGRIB2_BIN:-}"
[[ -x "$(command -v "$PYTHON" 2>/dev/null || true)" ]] || { echo 'Python unavailable' >&2; exit 127; }
[[ -n "$WGRIB2" && -x "$WGRIB2" ]] || { echo 'Captured wgrib2 unavailable' >&2; exit 127; }
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
WORK_ROOT="${WORK_ROOT:-$BASE_DIR/work}"
mkdir -p "$WORK_ROOT"
# Only the dedicated RAP cron overlaps with itself. Never take the regional,
# GFS, observation or publication locks.
exec 9>"$WORK_ROOT/.rap_profile_fast.lock"
flock -n 9 || { echo 'Prior dedicated RAP sounding job is still running; skip'; exit 0; }
LAG="${RAP_PROFILE_FAST_LAG_MINUTES:-20}"
LOOKBACK="${RAP_PROFILE_FAST_LOOKBACK_HOURS:-12}"
BUDGET="${RAP_PROFILE_FAST_MAX_NEW_HOURS:-6}"
RETRY="${RAP_PROFILE_FAST_MISSING_RETRY_HOURS:-0.1}"
[[ "$LAG" =~ ^[0-9]+$ ]] && (( LAG >= 0 && LAG <= 180 )) || { echo 'Invalid RAP_PROFILE_FAST_LAG_MINUTES' >&2; exit 2; }
[[ "$LOOKBACK" =~ ^[0-9]+$ ]] && (( LOOKBACK >= 2 && LOOKBACK <= 48 )) || { echo 'Invalid RAP_PROFILE_FAST_LOOKBACK_HOURS' >&2; exit 2; }
[[ "$BUDGET" =~ ^[0-9]+$ ]] && (( BUDGET >= 1 && BUDGET <= 24 )) || { echo 'Invalid RAP_PROFILE_FAST_MAX_NEW_HOURS' >&2; exit 2; }
[[ "$RETRY" =~ ^([0-9]+([.][0-9]*)?|[.][0-9]+)$ ]] || { echo 'Invalid RAP_PROFILE_FAST_MISSING_RETRY_HOURS' >&2; exit 2; }
read -r START END < <("$PYTHON" - "$LAG" "$LOOKBACK" <<'PY'
import datetime as dt,sys
now=dt.datetime.now(dt.timezone.utc)-dt.timedelta(minutes=int(sys.argv[1]))
latest=now.replace(minute=0,second=0,microsecond=0)
oldest=latest-dt.timedelta(hours=int(sys.argv[2])-1)
print(oldest.strftime('%Y%m%d%H'),latest.strftime('%Y%m%d%H'))
PY
)
[[ "$START" =~ ^[0-9]{10}$ && "$END" =~ ^[0-9]{10}$ ]] || { echo 'Could not compute RAP valid-time range' >&2; exit 2; }
ARGS=(--date "${START:0:8}" --cycle "${START:8:2}" --models rap_analysis
 --start-hour "$START" --end-hour "$END"
 --max-total-new-hours "$BUDGET" --max-hours-per-model 1
 --grid-stride "${SOUNDING_PROFILE_RAP_STRIDE:-1}"
 --missing-retry-hours "$RETRY"
 --wgrib2 "$WGRIB2"
 --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT"
 --retention-days "${OBS_RETENTION_DAYS:-8}"
 --protected-cycles-file "${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}"
 --publish-host "${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
 --publish-dir "${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}")
# The two-minute async publisher owns remote catalog commits when enabled;
# otherwise use the sounding converter's normal direct publication path.
if [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 && "${EVU_CONCURRENT_LANES:-0}" == 1 || "${NO_PUBLISH:-0}" == 1 ]]; then
 ARGS+=(--no-publish)
fi
printf 'RAP F000 valid hours %s..%s UTC, newest first, new-hour budget %s, async=%s\n' "$START" "$END" "$BUDGET" "${EVU_ASYNC_PUBLISH_ENABLED:-0}"
"$PYTHON" "$BASE_DIR/sounding_profiles.py" "${ARGS[@]}"
