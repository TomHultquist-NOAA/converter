#!/usr/bin/env bash
# Live upgrade from v1.5.113 or v1.5.114; only four live configuration settings change.
set -Eeuo pipefail
umask 077
SRC=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
BASE=${EVU_BASE_DIR:?Set EVU_BASE_DIR in the established EVU shell}
BASE=$(cd -- "$BASE" && pwd -P)
REC=${RECOVERY_DIR:-$BASE/recovery_20261202}
CFG=${CONVERTER_CONFIG_FILE:-$BASE/converter_config.sh}
[[ $# == 0 && -d "$REC" && -d "$BASE/zarr" && "$SRC" != "$BASE" && -f "$CFG" && ! -L "$CFG" ]] || { echo 'STOP: expected separate staging, EVU base, zarr root and regular live config'; exit 2; }
CFG=$(realpath "$CFG")
FILES=(ai_reference_retention.py README.md RECOVERY_PUBLISH_DEPLOY.md ai_to_zarr.py eagle_cycle_window.py eagle_mean_sources.py evu_async_publisher.py evu_recovery_live.py evu_recovery_retention_review.py run_ai_incremental_cron.sh run_eagle_incremental_cron.sh run_eagle_mean_cron.sh run_evu_publish_cron.sh run_rap_sounding_publish.sh run_rzdm_retention.sh rzdm_retention.py update_eagle_retention_config.py aligned_analysis.py evu_analysis_commit.py gfs_to_zarr.py multi_model_to_zarr_wcoss2.py rzdm_remote_retention_worker.py verification_convert.py verification_pipeline.py RELEASE_NOTES_v1.5.115.md release.json)
for f in "${FILES[@]}"; do [[ -f "$SRC/$f" && ! -L "$SRC/$f" && ! -L "$BASE/$f" ]] || { echo "STOP: missing staged file or symlink $f"; exit 2; }; done
set +u
source "${CONVERTER_ENV_FILE:-$BASE/converter_cron_env.sh}"
source "$CFG"
set -u
[[ "$EVU_BASE_DIR" == "$BASE" && ${NO_PUBLISH:-0} == 1 && ${EVU_ASYNC_PUBLISH_ENABLED:-0} == 0 && ${EVU_RECOVERY_PUBLISH_ENABLED:-0} == 1 && ${REFS_PROB_PUBLISH:-0} == 0 && ${NBM_PROB_PUBLISH:-0} == 0 && ${SURFACE_WEATHER_PUBLISH:-0} == 0 ]] || { echo 'STOP: expected existing recovery-safe config'; exit 2; }
PY=${PYTHON_BIN:-python3}
"$PY" - "$BASE/release.json" "$SRC/release.json" <<'PY'
import json,sys
old,new=(json.load(open(x))['version'] for x in sys.argv[1:])
if old not in ('1.5.113','1.5.114','1.5.115') or new!='1.5.115':raise SystemExit('STOP: unexpected source/destination release version')
PY
backup=$(mktemp -d "$REC/v1.5.115.XXXXXX")
mkdir -m 700 "$backup/backup"
crontab -l > "$backup/crontab.before.txt"
active=$(grep -Ev '^[[:space:]]*(#|$)' "$backup/crontab.before.txt")
if grep -Eq 'run_rzdm_retention_cron\.sh|run_evu_recovery_cron\.sh' <<< "$active"; then echo 'STOP: old publisher or retention cron active'; exit 2; fi
[[ $(grep -c 'run_evu_publish_cron.sh' <<< "$active") == 2 ]] || { echo 'STOP: expected two current recovery publisher entries'; exit 2; }
exec 9>"$REC/automated_recovery.lock"
flock -w 300 9 || { echo 'Publisher still busy; nothing installed'; exit 3; }
exec 8>"$REC/regional_recovery_batch.lock"
flock -w 300 8 || { echo 'Regional recovery publisher busy; nothing installed'; exit 3; }
for f in "${FILES[@]}"; do
    case "$f" in *.py) "$PY" -m py_compile "$SRC/$f" ;; *.sh) bash -n "$SRC/$f" ;; esac
    if [[ -f "$BASE/$f" ]]; then cp -p "$BASE/$f" "$backup/backup/$f"; fi
done
cp -p "$CFG" "$backup/backup/converter_config.sh"
printf '%s\n' "$CFG" > "$backup/config.path"
# Private candidate; do not expose tokens or replace the live configuration with an example.
candidate=$(mktemp "$(dirname "$CFG")/.evu115-config.XXXXXX")
trap 'rm -f -- "$candidate"' EXIT
"$PY" "$SRC/update_eagle_retention_config.py" "$CFG" "$candidate"
chmod --reference="$CFG" "$candidate"
bash -n "$candidate"
(
  set +u; source "$candidate"; set -u
  [[ ${AI_RETENTION_DAYS:-} == 14 && ${AI_EAGLE_SOLO_CATCHUP_CYCLES:-} == 56 && ${AI_EAGLE_MEMBER000_CATCHUP_CYCLES:-} == 56 && ${AI_EAGLE_ENSEMBLE_CATCHUP_CYCLES:-} == 56 && ${NO_PUBLISH:-0} == 1 && ${EVU_ASYNC_PUBLISH_ENABLED:-0} == 0 && ${EVU_RECOVERY_PUBLISH_ENABLED:-0} == 1 ]]
  "$PY" "$SRC/evu_recovery_live.py" --lane fast --check
)
cmp -s "$CFG" "$backup/backup/converter_config.sh" || { echo 'STOP: live config changed during staging'; exit 2; }
crontab -l > "$backup/crontab.current.txt"
cmp -s "$backup/crontab.before.txt" "$backup/crontab.current.txt" || { echo 'STOP: cron changed during staging'; exit 2; }
installed=(); config_installed=0
rollback() {
    code=$?; trap - ERR
    echo "Installation failed (exit $code); restoring files from $backup/backup" >&2
    if (( config_installed )); then cp -p "$backup/backup/converter_config.sh" "$CFG.rollback.$$"; mv -f "$CFG.rollback.$$" "$CFG"; fi
    for f in "${installed[@]}"; do
      if [[ -f "$backup/backup/$f" ]]; then cp -p "$backup/backup/$f" "$BASE/.evu115-rollback-$f.$$"; mv -f "$BASE/.evu115-rollback-$f.$$" "$BASE/$f"; else rm -f -- "$BASE/$f"; fi
    done
    exit "$code"
}
trap rollback ERR
for f in "${FILES[@]}"; do
    case "$f" in *.py|*.sh) mode=755 ;; *) mode=644 ;; esac
    install -m "$mode" "$SRC/$f" "$BASE/.evu115-install-$f.$$"
    mv -f "$BASE/.evu115-install-$f.$$" "$BASE/$f"
    installed+=("$f")
done
(cd "$BASE"; PYTHONDONTWRITEBYTECODE=1 "$PY" -c 'import ai_reference_retention, gfs_to_zarr, verification_convert, verification_pipeline, aligned_analysis, evu_analysis_commit, rzdm_remote_retention_worker, eagle_cycle_window, eagle_mean_sources, ai_to_zarr, evu_recovery_live, evu_async_publisher, rzdm_retention; print("OPERATIONAL IMPORT CHECK PASSED")')
# Recheck immediately before changing configuration; no crontab modifications.
cmp -s "$CFG" "$backup/backup/converter_config.sh"
mv -f "$candidate" "$CFG"
config_installed=1
trap - ERR
printf 'SUCCESS: v1.5.115 installed.\nBackup: %s\nAI retention: 14 days; EAGLE prior-cycle limits: 56 each.\nGFSv16 reference stores and CCPA follow AI retention. Existing GFSv16 stores are not compacted. Existing cron unchanged; retention cron remains disabled.\n' "$backup/backup"
for job in 'run_eagle_incremental_cron.sh --solo' 'run_eagle_incremental_cron.sh --member000' 'run_eagle_mean_cron.sh'; do
  if grep -Fq -- "$job" <<< "$active"; then printf 'SCHEDULE PRESENT: %s\n' "$job"; else printf 'SCHEDULE NOT FOUND (not modified): %s\n' "$job"; fi
done
