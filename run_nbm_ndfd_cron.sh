#!/usr/bin/env bash
# Isolated NBM/NDFD ingest: four UTC reference slots per day, immutable NDFD.
# Does not use or hold RRFS/GFS/AI/verification/official-track locks.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
MODE="${1:---nbm}"
case "$MODE" in
  --nbm) MODE=nbm ;;
  --ndfd) MODE=ndfd ;;
  --nbm-backfill) MODE=nbm-backfill ;;
  --ndfd-backfill) MODE=ndfd-backfill ;;
  *) echo 'Use --nbm, --ndfd, --nbm-backfill or --ndfd-backfill' >&2; exit 2 ;;
esac
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
mkdir -p "$BASE_DIR/logs"
exec >>"$BASE_DIR/logs/nbm_ndfd_${MODE}_$(date -u +%Y%m%d_%H%M%S)_$$.log" 2>&1
CONVERTER_ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
[[ -r "$CONVERTER_ENV_FILE" ]] || { echo "Missing $CONVERTER_ENV_FILE" >&2; exit 2; }
set +u; source "$CONVERTER_ENV_FILE"; set -u
CONVERTER_CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
if [[ -r "$CONVERTER_CONFIG_FILE" ]]; then
  set +u; source "$CONVERTER_CONFIG_FILE"; set -u
fi
[[ "${NBM_NDFD_ENABLED:-0}" == 1 ]] || { echo 'NBM/NDFD disabled (opt in via NBM_NDFD_ENABLED=1)'; exit 0; }
PYTHON_BIN="${PYTHON_BIN:-python3}"
WGRIB2_BIN="${WGRIB2_BIN:-wgrib2}"
# Accept either absolute executable paths or command names resolved by PATH.
resolve_bin() {
  case "$1" in
    */*) [[ -x "$1" ]] && printf '%s\n' "$1" ;;
    *) command -v "$1" ;;
  esac
}
PYTHON_BIN="$(resolve_bin "$PYTHON_BIN")" || { echo 'Python unavailable in shared cron environment' >&2; exit 127; }
WGRIB2_BIN="$(resolve_bin "$WGRIB2_BIN")" || { echo 'wgrib2 unavailable in shared cron environment' >&2; exit 127; }
[[ -r "$BASE_DIR/nbm_ndfd_to_zarr.py" ]] || { echo 'Missing nbm_ndfd_to_zarr.py' >&2; exit 2; }
exec 9>"$BASE_DIR/.nbm_ndfd_${MODE}_cron.lock"
flock -n 9 || { echo 'Prior NBM/NDFD pass is active; skipping without blocking other model lanes'; exit 0; }
if command -v renice >/dev/null 2>&1; then renice -n "${NBM_NDFD_NICE:-8}" -p "$$" >/dev/null 2>&1 || true; fi
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
WORK_ROOT="${WORK_ROOT:-$BASE_DIR/work}"
SOURCE_MODE="${MODE%%-backfill}"
BACKFILL_INDEX=0
RETRY_MINUTES="${NBM_NDFD_OPERATIONAL_RETRY_MINUTES:-15}"
if [[ "$MODE" == *-backfill ]]; then
  # Rotate through the four previous cycles without starving latest-cycle jobs.
  BACKFILL_INDEX=$(( ( $(date -u +%s) / 1800 ) % 4 + 1 ))
  RETRY_MINUTES="${NBM_NDFD_BACKFILL_RETRY_MINUTES:-45}"
fi
args=(--mode "$SOURCE_MODE" --backfill-index "$BACKFILL_INDEX" --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT" --wgrib2 "$WGRIB2_BIN"
  --max-nbm-hours "${NBM_NDFD_MAX_NBM_HOURS:-12}"
  --max-ndfd-fields "${NBM_NDFD_MAX_NDFD_FIELDS:-72}"
  --retry-minutes "$RETRY_MINUTES"
  --retention-days "${NBM_NDFD_RETENTION_DAYS:-4}"
  --publish-host "${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
  --publish-dir "${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}")
if [[ -n "${PROTECTED_CYCLES_FILE:-}" ]]; then
  args+=(--protected-cycles-file "$PROTECTED_CYCLES_FILE")
elif [[ -f "$BASE_DIR/protected_cycles.json" ]]; then
  args+=(--protected-cycles-file "$BASE_DIR/protected_cycles.json")
fi
if [[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 ]]; then
  echo 'DEDICATED NBM/NDFD PUBLICATION: inline store uploads disabled'
  args+=(--no-publish)
elif [[ "${NO_PUBLISH:-0}" == 1 ]]; then
  args+=(--no-publish)
fi
echo "NBM/NDFD START $(date -u +%FT%TZ) pid=$$"
"$PYTHON_BIN" "$BASE_DIR/nbm_ndfd_to_zarr.py" "${args[@]}"
echo "NBM/NDFD DONE $(date -u +%FT%TZ)"
