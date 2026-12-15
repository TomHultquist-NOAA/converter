#!/usr/bin/env bash
# Optional, cron-integrated research extraction. Reuses already converted Zarr;
# no direct GRIB downloads, no data retention mutation, no observation invention.
set -euo pipefail
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
[[ "${CONVECTIVE_RESEARCH_ENABLED:-1}" == 1 ]] || exit 0
family="${1:-all}"
case "$family" in regional|gfs|ai|analysis|all) ;; *) echo "Unknown convective research family: $family" >&2;exit 2;; esac
PYTHON_BIN="${PYTHON_BIN:-python3}"
OUTPUT_ROOT="${OUTPUT_ROOT:-$BASE_DIR/zarr}"
CONVECTIVE_RESEARCH_ARCHIVE_ROOT="${CONVECTIVE_RESEARCH_ARCHIVE_ROOT:-$BASE_DIR/convective_research_archive}"
CONVECTIVE_RESEARCH_MAX_NEW_HOURS="${CONVECTIVE_RESEARCH_MAX_NEW_HOURS:-64}"
CONVECTIVE_RESEARCH_BACKUP_ROOT="${CONVECTIVE_RESEARCH_BACKUP_ROOT:-$BASE_DIR/convective_research_backup}"
export CONVECTIVE_RESEARCH_CONTEXT_ENABLED="${CONVECTIVE_RESEARCH_CONTEXT_ENABLED:-1}"
PUBLISH_HOST="${PUBLISH_HOST:-thultquist@rzdm.ncep.noaa.gov}"
PUBLISH_DIR="${PUBLISH_DIR:-/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data}"
NO_PUBLISH="${NO_PUBLISH:-0}"
[[ -f "$BASE_DIR/convective_research_pipeline.py" ]] || { echo 'Missing convective_research_pipeline.py' >&2;exit 2; }
# Legacy winter-low verification feed was retired; convective research
# must not import obsolete low-track summaries during its normal cron work.
args=(--output-root "$OUTPUT_ROOT" --archive-root "$CONVECTIVE_RESEARCH_ARCHIVE_ROOT"
      --backup-root "$CONVECTIVE_RESEARCH_BACKUP_ROOT"
      --family "$family" --max-new-hours "$CONVECTIVE_RESEARCH_MAX_NEW_HOURS"
      --publish-host "$PUBLISH_HOST" --publish-dir "$PUBLISH_DIR")
if [[ -n "${RESEARCH_DASHBOARD_HOST:-}" && -n "${RESEARCH_DASHBOARD_DIR:-}" ]]; then
    args+=(--dashboard-publish-host "$RESEARCH_DASHBOARD_HOST" --dashboard-publish-dir "$RESEARCH_DASHBOARD_DIR")
fi
# WCOSS2-only research by default. A small research/ JSON feed is not used by
# the current Viewer; only publish it if explicitly opted in for a future UI.
CONVECTIVE_RESEARCH_FEED_PUBLISH="${CONVECTIVE_RESEARCH_FEED_PUBLISH:-0}"
case "$CONVECTIVE_RESEARCH_FEED_PUBLISH" in 0|1) ;; *) echo 'Invalid CONVECTIVE_RESEARCH_FEED_PUBLISH (0 or 1)' >&2;exit 2;; esac
if [[ "$NO_PUBLISH" == 1 || "$CONVECTIVE_RESEARCH_FEED_PUBLISH" != 1 ]]; then args+=(--no-publish); fi
printf 'Convective research: family=%s archive=%s max-new=%s\n' "$family" "$CONVECTIVE_RESEARCH_ARCHIVE_ROOT" "$CONVECTIVE_RESEARCH_MAX_NEW_HOURS"
if [[ "$CONVECTIVE_RESEARCH_FEED_PUBLISH" == 1 && "$NO_PUBLISH" != 1 ]]; then args+=(--publish-research-feed); fi
"$PYTHON_BIN" "$BASE_DIR/convective_research_pipeline.py" "${args[@]}"
