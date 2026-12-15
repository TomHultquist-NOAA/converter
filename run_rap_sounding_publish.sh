#!/usr/bin/env bash
# Explicit, bounded, single-hour RAP sounding recovery.
# This is NOT installed in cron; routine hourly RAP sounding publication is
# handled by the existing run_evu_publish_cron.sh entries.
set -euo pipefail
umask 022
BASE_DIR="${EVU_BASE_DIR:-$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)}"
MODE="${1:---dry-run}"
HOUR="${2:-}"
if [[ "$MODE" != --dry-run && "$MODE" != --apply ]] || [[ ! "$HOUR" =~ ^[0-9]{10}$ ]]; then
 echo 'Usage: ./run_rap_sounding_publish.sh --dry-run|--apply YYYYMMDDHH' >&2; exit 2
fi
ENVFILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
CFGFILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
[[ -r "$ENVFILE" && -r "$CFGFILE" ]] || { echo 'Missing converter runtime/config file' >&2; exit 2; }
set +u; source "$ENVFILE"; source "$CFGFILE"; set -u
[[ "${EVU_ASYNC_PUBLISH_ENABLED:-0}" == 1 && "${EVU_CONCURRENT_LANES:-0}" == 1 ]] || {
 echo 'Dedicated async publisher is not enabled; refusing conflicting direct publication' >&2; exit 2
}
if [[ "$MODE" == --apply && "${NO_PUBLISH:-0}" == 1 ]]; then
 echo 'NO_PUBLISH=1 forbids explicit remote publication' >&2; exit 2
fi
PYTHON="${PYTHON_BIN:-python3}"
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
WORK_ROOT="${WORK_ROOT:-$BASE_DIR/work}"
mkdir -p "$WORK_ROOT"
args=(--lane fast --output-root "$OUTPUT_ROOT" --work-root "$WORK_ROOT"
 --protected-cycles-file "${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}"
 --publish-host "${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
 --publish-dir "${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
 --only-rap-hour "$HOUR" --workers 1 --max-stores 1 --catalog-workers 1 --retry-seconds 0
 --rrfs-retention "${RRFS_RETENTION_DAYS:-4}" --gfs-retention "${GFS_RETENTION_DAYS:-7}"
 --ai-retention "${AI_RETENTION_DAYS:-14}" --nbm-retention "${NBM_NDFD_RETENTION_DAYS:-3}")
if [[ "$MODE" == --dry-run ]]; then args+=(--dry-run); fi
"$PYTHON" "$BASE_DIR/evu_async_publisher.py" "${args[@]}"
