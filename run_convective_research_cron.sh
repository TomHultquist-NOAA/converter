#!/usr/bin/env bash
# Dedicated compact convective-research catch-up; never acquires model/GFS/AI
# writer locks because it only reads Zarr and writes the separate research DB.
# The pipeline has its own exclusive SQLite/backup/publication lock as well.
set -euo pipefail
umask 022
export OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
mkdir -p "$BASE_DIR/logs" "$BASE_DIR/work"
exec >>"$BASE_DIR/logs/convective_research_cron_$(date -u +%Y%m%d_%H%M%S)_$(hostname -s 2>/dev/null || echo unknown)_$$.log" 2>&1
start=$(date +%s)
status=0
finish() { local rc=$?; trap - EXIT; echo "=== CONVECTIVE RESEARCH END $(date -u +%FT%TZ) status=$rc elapsed_seconds=$(($(date +%s)-start)) ==="; exit "$rc"; }
trap finish EXIT
echo "=== CONVECTIVE RESEARCH START $(date -u +%FT%TZ) pid=$$ ==="
ENV_FILE="${CONVERTER_ENV_FILE:-$BASE_DIR/converter_cron_env.sh}"
[[ -r "$ENV_FILE" ]] || { echo "Missing cron runtime file: $ENV_FILE" >&2; exit 2; }
set +u; source "$ENV_FILE"; set -u
PYTHON_BIN="${PYTHON_BIN:-}"
[[ -n "$PYTHON_BIN" && -x "$PYTHON_BIN" ]] || { echo "Missing executable PYTHON_BIN" >&2; exit 127; }
CONFIG_FILE="${CONVERTER_CONFIG_FILE:-$BASE_DIR/converter_config.sh}"
if [[ -r "$CONFIG_FILE" ]]; then
  set +u; source "$CONFIG_FILE"; set -u
else
  echo "Missing converter settings file: $CONFIG_FILE" >&2; exit 2
fi
case "${CONVECTIVE_RESEARCH_SCHEDULER:-inline}" in
  dedicated) ;;
  inline) echo 'Research configured inline; dedicated invocation is a safe no-op.'; exit 0 ;;
  *) echo 'Invalid CONVECTIVE_RESEARCH_SCHEDULER (inline or dedicated)' >&2; exit 2 ;;
esac
[[ "${CONVECTIVE_RESEARCH_ENABLED:-1}" == 1 ]] || { echo 'Research collection disabled explicitly'; exit 0; }
# Respect historical-case priority; independent of forecast writer locks.
source "$BASE_DIR/case_cron_coordination.sh"
if ! acquire_cron_case_gate "$BASE_DIR"; then
  echo "Research deferred by case gate: ${CRON_SKIP_REASON:-unknown}"
  exit 0
fi
# Do not start a second dedicated collector on another login host. The research
# pipeline independently locks its persistent DB; this wrapper lock spans all
# family scans, including the short gap between invocations.
exec 9>"$BASE_DIR/.convective_research_cron.lock"
if ! flock -n 9; then
  echo 'Research skipped: previous dedicated collector still active.'
  exit 0
fi
export EVU_BASE_DIR="$BASE_DIR" OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
export PYTHON_BIN PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
export PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
export CONVECTIVE_RESEARCH_ENABLED CONVECTIVE_RESEARCH_MAX_NEW_HOURS
export CONVECTIVE_RESEARCH_ARCHIVE_ROOT CONVECTIVE_RESEARCH_BACKUP_ROOT
export RESEARCH_DASHBOARD_HOST RESEARCH_DASHBOARD_DIR NO_PUBLISH CONVECTIVE_RESEARCH_FEED_PUBLISH
# Scan each family separately to keep existing per-family limits/fairness and
# catch-up budgets. Retain all prior archive records and consistent DB backups.
for family in regional gfs ai analysis; do
  echo "=== RESEARCH FAMILY $family BEGIN $(date -u +%FT%TZ) ==="
  if "$BASE_DIR/run_convective_research.sh" "$family"; then
    echo "=== RESEARCH FAMILY $family END rc=0 ==="
  else
    rc=$?; status=1
    echo "WARNING: research $family rc=$rc; continuing other families" >&2
  fi
done
exit "$status"
