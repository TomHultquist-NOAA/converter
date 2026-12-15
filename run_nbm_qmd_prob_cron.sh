#!/usr/bin/env bash
# Operationally independent NBM QMD probability/spread lane.
# QMD cycle is 00/06/12/18 UTC, NOT NBM/NDFD 01/07/13/19 UTC.
# Opt in with a separate cron entry after the 01/07/13/19 lane is stable.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
BASE_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "$BASE_DIR/logs" "$BASE_DIR/work"
CRON_HOST="$(hostname -s 2>/dev/null || printf unknown)"
[[ "$CRON_HOST" =~ ^[A-Za-z0-9_.-]+$ ]] || CRON_HOST=unknown
LOGFILE="$BASE_DIR/logs/nbm_qmd_prob_$(date -u +%Y%m%d_%H%M%S)_${CRON_HOST}_$$.log"
exec >>"$LOGFILE" 2>&1
printf 'NBM QMD PROBS start %s host=%s pid=%s\n' "$(date -u +%FT%TZ)" "$CRON_HOST" "$$"
exec 9>"$BASE_DIR/work/nbm_qmd_prob_cron.lock"
if ! flock -n 9; then echo 'NBM QMD Probs already running; skip'; exit 0; fi
if [[ ! -r "$BASE_DIR/converter_cron_env.sh" ]]; then
 echo 'converter_cron_env.sh unavailable; capture existing runtime' >&2;exit 2
fi
set +u;source "$BASE_DIR/converter_cron_env.sh";set -u
if [[ -r "$BASE_DIR/converter_config.sh" ]]; then
 set +u;source "$BASE_DIR/converter_config.sh";set -u
fi
PYTHON="${PYTHON_BIN:-python3}"
WGRIB2="${WGRIB2_BIN:-$(command -v wgrib2 || true)}"
if [[ -z "$WGRIB2" || ! -x "$WGRIB2" ]]; then echo 'wgrib2 unavailable' >&2;exit 127;fi
"$PYTHON" - <<'PY'
import sys
if sys.version_info<(3,8):raise SystemExit('Python 3.8+ required')
PY
# Search local, authentic QMD cycles only; never pass a 07Z QMD product off
# as if it were initialized at 07Z.  F001/F006 probes accommodate family
# differences without interpreting a missing file as a zero-probability event.
CYCLE_INFO="$(cd "$BASE_DIR" && "$PYTHON" - <<'PY'
import datetime as dt
import wcoss2_local_sources as local
now=dt.datetime.now(dt.timezone.utc)
for lag in range(0,55,6):
 when=(now-dt.timedelta(hours=lag))
 cycle=(when.hour//6)*6
 when=when.replace(hour=cycle,minute=0,second=0,microsecond=0)
 date=when.strftime('%Y%m%d');cc=f'{cycle:02d}'
 for h in (1,6,12):
  if local.first_existing('blend',f'blend.{date}',cc,'qmd',f'blend.t{cc}z.qmd.f{h:03d}.co.grib2'):
   print(date,cc);break
 else:continue
 break
PY
)"
if [[ -z "$CYCLE_INFO" ]]; then echo 'No available local NBM QMD 00/06/12/18Z product in past 54 hours';exit 0;fi
read -r YYYYMMDD CC <<<"$CYCLE_INFO"
PUBLISH_ARGS=()
if [[ "${NBM_PROB_PUBLISH:-0}" == 1 ]]; then
 if [[ -z "${PUBLISH_HOST:-}" || -z "${PUBLISH_DIR:-}" ]]; then
  echo 'NBM_PROB_PUBLISH=1 but PUBLISH_HOST/PUBLISH_DIR missing' >&2;exit 2
 fi
 PUBLISH_ARGS=(--publish --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR")
fi
printf 'NBM QMD cycle %s %sZ, hours=%s max_fields=%s publish=%s\n' "$YYYYMMDD" "$CC" "${NBM_QMD_PROB_MAX_HOURS:-6}" "${NBM_QMD_PROB_MAX_FIELDS:-96}" "${NBM_PROB_PUBLISH:-0}"
"$PYTHON" "$BASE_DIR/nbm_ensemble_products.py" \
 --date "$YYYYMMDD" --cycle "$CC" --models nbm_prob,nbm_spread --sources qmd \
 --hours "${NBM_QMD_PROB_HOURS:-1-180}" \
 --max-hours "${NBM_QMD_PROB_MAX_HOURS:-6}" --max-fields "${NBM_QMD_PROB_MAX_FIELDS:-96}" \
 --output-root "$BASE_DIR/zarr" --work-root "$BASE_DIR/work" \
 --wgrib2 "$WGRIB2" --retention-days "${NBM_PROB_RETENTION_DAYS:-7}" \
 "${PUBLISH_ARGS[@]}"
printf 'NBM QMD PROBS end %s\n' "$(date -u +%FT%TZ)"
