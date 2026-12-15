#!/usr/bin/env bash
# Independent, opt-in archival worker. No GRIB downloads, operational locks or publication.
set -euo pipefail
umask 027
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
CONVERTER_ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
CONVERTER_CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
[[ -r "$CONVERTER_ENV_FILE" && -r "$CONVERTER_CONFIG_FILE" ]] || exit 2
set +u; source "$CONVERTER_ENV_FILE"; source "$CONVERTER_CONFIG_FILE"; set -u
[[ "${EVU_CYCLE_ARCHIVE_ENABLED:-0}" == 1 ]] || exit 0
[[ -n "${EVU_CYCLE_ARCHIVE_ROOT:-}" ]] || { echo 'Set EVU_CYCLE_ARCHIVE_ROOT outside rolling Zarr' >&2; exit 2; }
mkdir -p "$BASE_DIR/logs"
exec >>"$BASE_DIR/logs/cycle_archive_$(date -u +%Y%m%d_%H%M%S)_$$.log" 2>&1
exec "${PYTHON_BIN:-python3}" "$BASE_DIR/evu_cycle_archive.py" \
  --output-root "${OUTPUT_ROOT:-$BASE_DIR/zarr}" \
  --archive-root "$EVU_CYCLE_ARCHIVE_ROOT" \
  --run --max-stores "${EVU_CYCLE_ARCHIVE_MAX_STORES:-2}"
