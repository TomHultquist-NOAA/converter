#!/usr/bin/env bash
# Install/check/remove ONE stable-name remote retention cron entry. Migrates v1.5.93.
set -euo pipefail
umask 022
ACTION="${1:---check}"
case "$ACTION" in --check|--install|--remove) ;; *) echo 'Usage: --check | --install | --remove' >&2; exit 2;; esac
BASE_DIR="${EVU_BASE_DIR:-/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing}"
RUNNER="$BASE_DIR/run_rzdm_retention_cron.sh"
TAG='# EVU_RZDM_RETENTION'
CRONTAB_BIN="${CRONTAB_BIN:-crontab}"
SCHEDULE='46 */4 * * *'
if [[ "$ACTION" == --install && ! -x "$RUNNER" ]]; then
  echo "Missing executable: $RUNNER" >&2; exit 2
fi
command -v "$CRONTAB_BIN" >/dev/null 2>&1 || { echo 'crontab not installed' >&2; exit 127; }
# WCOSS2 cron host is UTC; refuse unexpected timezone unless explicitly reviewed.
if [[ "$ACTION" == --install && "$(date +%z)" != '+0000' && "${EVU_ALLOW_NONUTC_CRON:-0}" != 1 ]]; then
  echo 'Cron host is not UTC; review cadence before setting EVU_ALLOW_NONUTC_CRON=1' >&2;exit 2
fi
current="$(mktemp)"; new="$(mktemp)"; verify="$(mktemp)"
trap 'rm -f "$current" "$new" "$verify"' EXIT
"$CRONTAB_BIN" -l >"$current" || { echo 'Unable to read existing crontab; refusing to overwrite' >&2;exit 2; }
# Exactly recognize either our current stable marker or the known v1.5.93 marker.
managed_re='# EVU_RZDM_RETENTION(_V1593)?[[:space:]]*$'
managed_count="$(grep -Ec "$managed_re" "$current" || true)"
if (( managed_count > 1 )); then
  echo 'Multiple managed RZDM retention cron entries found; inspect manually' >&2;exit 2
fi
if [[ "$ACTION" == --install ]]; then
  # An unrelated untagged retention cron MUST NOT be silently duplicated.
  if grep -E '^[[:space:]]*[^#[:space:]].*(run_rzdm_retention(_cron)?(_v[0-9]+)?\.sh|rzdm_retention(_v[0-9]+)?\.py)' "$current" \
       | grep -Ev "$managed_re" >/dev/null; then
    echo 'Another active (unmanaged) RZDM retention cron exists; review manually.' >&2
    exit 2
  fi
fi
expected="$SCHEDULE $RUNNER $TAG"
case "$ACTION" in
 --check)
   if (( managed_count == 1 )); then
     echo 'Current managed entry:'
     grep -E "$managed_re" "$current"
     if grep -Fxq "$expected" "$current"; then echo 'STATUS: STABLE ENTRY INSTALLED';
     else echo 'STATUS: LEGACY OR DIFFERENT MANAGED ENTRY - run --install to migrate';fi
   else
     echo 'STATUS: NO MANAGED RZDM RETENTION ENTRY'
   fi
   echo "Expected (UTC-host): $expected"
   status="$BASE_DIR/logs/rzdm_retention_auto_last_status.txt"
   [[ ! -f "$status" ]] || cat "$status"
   ;;
 --install|--remove)
   awk '!($0 ~ /# EVU_RZDM_RETENTION(_V1593)?[[:space:]]*$/)' "$current" >"$new"
   if [[ "$ACTION" == --install ]]; then
     # Ensure line boundary even if original crontab lacks a final newline.
     if [[ -s "$new" && "$(tail -c 1 "$new" | od -An -tu1 | tr -d ' ')" != 10 ]]; then printf '\n' >>"$new";fi
     printf '%s\n' "$expected" >>"$new"
   fi
   if cmp -s "$current" "$new"; then echo 'No crontab changes needed';exit 0;fi
   mkdir -p "$BASE_DIR/logs/cron_backups"
   backup="$BASE_DIR/logs/cron_backups/crontab_before_rzdm_retention_$(date -u +%Y%m%d_%H%M%S)_$$.txt"
   cp -p "$current" "$backup"
   if ! "$CRONTAB_BIN" -l >"$verify" || ! cmp -s "$verify" "$current"; then
     echo 'Crontab changed during migration; refusing overwrite' >&2;exit 2
   fi
   "$CRONTAB_BIN" "$new"
   echo "Crontab updated ($ACTION); backup: $backup"
   if [[ "$ACTION" == --install ]]; then "$CRONTAB_BIN" -l | grep -Fx "$expected";fi
   ;;
esac
