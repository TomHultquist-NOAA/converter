# v1.5.115 live recovery deployment

Install over v1.5.113 or v1.5.114. Existing live configuration is backed up and updated in place (four AI settings only). No replacement crontab, no cleanup or publication-mode changes.

```bash
cd "$EVU_BASE_DIR"
stage=$(mktemp -d "$RECOVERY_DIR/upgrade115.XXXXXX")
unzip -q "$RECOVERY_DIR/OMD_EVU_Converter_v1.5.115_live_upgrade.zip" -d "$stage"
bash "$stage/install_evu_recovery_115.sh"
```

The installer coordinates with existing publisher locks, compiles staged scripts, validates the staged settings and remote inventory without publishing, checks operational imports, and preserves executable modes. It refuses unexpected live configuration or active retention/legacy-publisher schedules. It reports whether all three EAGLE cron entries are present, without adding or enabling jobs. Running converter processes may finish using their previous settings; subsequent invocations load the updated configuration.

Expected settings: `AI_RETENTION_DAYS=14`, `AI_EAGLE_SOLO_CATCHUP_CYCLES=56`, `AI_EAGLE_MEMBER000_CATCHUP_CYCLES=56`, `AI_EAGLE_ENSEMBLE_CATCHUP_CYCLES=56`. The actual count is restricted to the last 14 days. Other settings are preserved. No Viewer upgrade needed.

For rollback, coordinate with publisher and converter locks and restore saved files and the previous config from the private backup printed by the installer. No cron rollback needed. Do not enable automated retention until protected-case reconciliation is complete. The retention review is read-only.

Reference retention follows AI_RETENTION_DAYS for GFSv16 existing stores and CCPA, without changing GFS_RETENTION_DAYS or OBS_RETENTION_DAYS. Existing GFSv16 forecast chunks are preserved, not compacted. Previously deleted reference data are not restored by installation.
