#!/usr/bin/env bash
# Dedicated remote-only retention. No converter, no backfill, no cron rewrite.
set -euo pipefail
umask 022
MODE="${1:---dry-run}"
case "$MODE" in --dry-run|--apply) ;; *) echo 'Use --dry-run or --apply' >&2;exit 2;; esac
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
[[ -d "$BASE_DIR" ]] || exit 2
CONVERTER_ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
[[ -r "$CONVERTER_ENV_FILE" ]] || { echo "Missing $CONVERTER_ENV_FILE" >&2;exit 2; }
set +u; source "$CONVERTER_ENV_FILE";set -u
CONVERTER_CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
[[ -r "$CONVERTER_CONFIG_FILE" ]] || { echo "Missing $CONVERTER_CONFIG_FILE" >&2;exit 2; }
set +u;source "$CONVERTER_CONFIG_FILE";set -u
PYTHON_BIN="${PYTHON_BIN:-python3}"
mkdir -p "$BASE_DIR/logs"
# Keep the existing lock filename to synchronize with any in-flight legacy retention runner.
exec 9>"$BASE_DIR/.rzdm_retention_v1592.lock"
flock -n 9 || { echo 'Another RZDM retention sweep is active; skipping';exit 1; }
if [[ "$MODE" == --apply && "${NO_PUBLISH:-0}" == 1 && "${EVU_ASYNC_PUBLISH_ENABLED:-0}" != 1 ]]; then
  echo 'No remote publisher enabled; refusing remote retention';exit 2
fi
ARGS=(--base "$BASE_DIR" --protected-cycles-file "${PROTECTED_CYCLES_FILE:-$BASE_DIR/protected_cycles.json}"
  --publish-host "${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
  --publish-dir "${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
  --regional-days "${RRFS_RETENTION_DAYS:-${RETENTION_DAYS:-4}}"
  --gfs-days "${GFS_RETENTION_DAYS:-${RETENTION_DAYS:-7}}"
  --ai-days "${AI_RETENTION_DAYS:-14}"
  --nbm-days "${NBM_NDFD_RETENTION_DAYS:-4}"
  --obs-days "${OBS_RETENTION_DAYS:-${RETENTION_DAYS:-7}}"
  --max-removals "${RZDM_RETENTION_MAX_REMOVALS:-120}"
  --details "${RZDM_RETENTION_DETAILS:-40}")
[[ "$MODE" == --apply ]] && ARGS+=(--apply)
"$PYTHON_BIN" "$BASE_DIR/rzdm_retention.py" "${ARGS[@]}"
