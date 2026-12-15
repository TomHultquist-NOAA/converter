#!/usr/bin/env bash
# Independent, low-priority surface-front research archival job. No model locks.
set -euo pipefail
umask 027
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
CONFIG="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
RUNTIME="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
[[ -r "$RUNTIME" ]] && { set +u; source "$RUNTIME"; set -u; }
[[ -r "$CONFIG" ]] && { set +u; source "$CONFIG"; set -u; }
[[ "${FRONT_REFERENCE_ENABLED:-1}" == 1 ]] || exit 0
ROOT="${FRONT_REFERENCE_ARCHIVE_ROOT:-$BASE_DIR/front_reference_research_archive}"
[[ "$ROOT" != "${OUTPUT_ROOT:-$BASE_DIR/zarr}"* && "$ROOT" != "$BASE_DIR/zarr"* ]] || { echo 'ERROR: research archive must be outside Zarr' >&2;exit 2; }
mkdir -p "$ROOT" "$BASE_DIR/logs"
exec 9>"$ROOT/.run.lock"
flock -n 9 || exit 0
PYTHON_BIN="${PYTHON_BIN:-python3}"
log="$BASE_DIR/logs/front_reference_$(date -u +%Y%m%d_%H%M%S).log"
{
 echo "FRONT REFERENCE START $(date -u +%FT%TZ) host=$(hostname -s)"
 args=(--archive-root "$ROOT" --candidate-dir "${SURFACE_WEATHER_OUTPUT_ROOT:-$BASE_DIR/surface_weather}" \
    --max-xml-per-run "${FRONT_REFERENCE_MAX_XML_PER_RUN:-80}" --max-benchmarks "${FRONT_REFERENCE_MAX_BENCHMARKS:-12}" \
    --years "${FRONT_REFERENCE_YEARS:-2018:2022}")
 if [[ "${FRONT_REFERENCE_DOWNLOAD:-1}" == 1 ]]; then args+=(--download); fi
 nice -n 10 "$PYTHON_BIN" "$BASE_DIR/front_reference_archive.py" "${args[@]}"
 echo "FRONT REFERENCE END $(date -u +%FT%TZ)"
} >> "$log" 2>&1
