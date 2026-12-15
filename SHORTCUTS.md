# OMD EVU Converter — Operational Shortcuts

**Converter 1.5.110 · November 30, 2026 UTC**  
Quick reference for operators. See [User Guide](USER_GUIDE.md) for context, safety notes, and scientific conventions. All dates/cycles are UTC. **Replace the example `YYYYMMDDHH` placeholders with real times.**

## Contents

- [Location and safe upgrade](#location-and-safe-upgrade)
- [Status and publication checks](#status-and-publication-checks)
- [RZDM retention](#rzdm-retention)
- [Historical case preview and recovery](#historical-case-preview-and-recovery)
- [Case monitoring](#case-monitoring)
- [Retire protected cycles](#retire-protected-cycles)
- [GFS v17 archive fallback](#gfs-v17-archive-fallback)
- [RAP profiles, NDFD, and marine observations](#rap-profiles-ndfd-and-marine-observations)
- [What to check when something is missing](#what-to-check-when-something-is-missing)
- [Inspect native snowfall and lightning fields](#inspect-native-snowfall-and-lightning-fields)

## Location and safe upgrade

```bash
cd /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing
# Install the documentation-refreshed full package after scripts are idle
unzip -o OMD_EVU_Converter_v1.5.110.zip
python3 -m py_compile create_case.py case_status.py gfs_to_zarr.py ai_to_zarr.py evu_recent_backfill.py
```

The ZIP does **not** include live credentials, `converter_config.sh`, `converter_cron_env.sh`, `protected_cycles.json`, Zarr stores, or cron definitions. The upgrade does not start case recovery or change schedules.

## Status and publication checks

```bash
crontab -l
./install_rzdm_retention_cron.sh --check
cat logs/rzdm_retention_auto_last_status.txt
```

Optional site-maintained audit scripts may be installed separately; they are **not** in this lean ZIP. Test for existence before running (`test -f audit_rap_pipeline.py`) and consult their `--help`. Check four distinct stages: WCOSS2 source availability → local Zarr/catalog → async publisher/ACK → RZDM Zarr/catalog.

## RZDM retention

| Action | Command |
|---|---|
| Preview (read-only) | `./run_rzdm_retention.sh --dry-run` |
| Show managed schedule | `./install_rzdm_retention_cron.sh --check` |
| Install/migrate one managed entry (only if needed) | `./install_rzdm_retention_cron.sh --install` |
| Last unattended status | `cat logs/rzdm_retention_auto_last_status.txt` |
| Deliberate bounded delete | `./run_rzdm_retention.sh --apply` |
| Remove managed entry only | `./install_rzdm_retention_cron.sh --remove` |

Scheduled default: `46 */4 * * *` UTC; up to 400 remote removals per run. Respect existing protected cycles. Do **not** create duplicate retention cron jobs.

## Historical case preview and recovery

```bash
# Read-only preview
python3 create_case.py --cycles YYYYMMDDHH,YYYYMMDDHH \
  --model-sets gfs-versions,rrfs-refs,ai-models

# Explicitly execute, only after reviewing the preview
python3 create_case.py --cycles YYYYMMDDHH,YYYYMMDDHH \
  --model-sets gfs-versions,rrfs-refs,ai-models \
  --rights-confirmed --execute

# Lower historical workload when operational demands warrant it
python3 create_case.py --cycles YYYYMMDDHH \
  --model-sets rrfs-refs --rights-confirmed --execute \
  --stage-workers 2 --workers 3 --sounding-workers 1
```

Default case caps: 4 stages, 4 model-hour workers, 2 sounding-hour workers, 2 simultaneous profile stages, 1 publication stage. Live work retains priority; same-cycle data/catalog locks remain. No automatic scheduled case recovery. See `CASE_STUDIES.md`.

## Case monitoring

```bash
# Read-only report of the latest historical run, including a stopped run
python3 case_status.py --latest

# Main log only, with no detailed evidence scan
python3 case_status.py --latest --no-evidence

# Machine-readable report for a particular run
python3 case_status.py --log /path/to/work/case_logs/case_RUN.log --json

# Live log (only when a case is actively running)
tail -f "$(ls -t work/case_logs/case_*.log | head -1)"
```

`DONE` indicates stage process completion, **not** complete field recovery. Check actual forecast-hour writes, unavailable source leads, sounding records, final case reports, and published catalogs.

## Retire protected cycles

```bash
# Preview: never deletes data
python3 create_case.py --retire-cycles YYYYMMDDHH,YYYYMMDDHH

# Apply only after all case processes have stopped
python3 create_case.py --retire-cycles YYYYMMDDHH,YYYYMMDDHH --confirm-retire
```

Applying creates a backup and only edits `protected_cycles.json`. Normal retention later removes eligible Viewer stores. Other protected cases' shared dependencies remain protected. WCOSS2 research archives are **not** affected.

## GFS v17 archive fallback

The converter checks the configured **real-time** `retrov17_01_realtime` source first, then `/lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01` for that *same* initialization and forecast lead.

```bash
# Replace cycle/date/lead to check the specific historical file
ls -lh /lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01/gfs.20261117/12/products/atmos/grib2/0p25/gfs.t12z.pres_a.0p25.f000.grib2

# Inspect bounded archived source inventory without writing data
python3 gfs_to_zarr.py --date 20261117 --cycle 12 \
  --models gfs_v17 --hours 0-12 --inventory-only --force-hours
```

The `input=EVS_archive` log message proves archive selection, while `fields written` is separate evidence of conversion. Source selection never substitutes another initialization.

## RAP profiles, NDFD, and marine observations

```bash
# RAP: targeted hourly profile preview, then an explicit repair only if needed
./run_rap_sounding_publish.sh --dry-run YYYYMMDDHH
# ./run_rap_sounding_publish.sh --apply YYYYMMDDHH

# Public marine collector, dry-run; opt-in actual ingest follows configured rights
python3 marine_observations.py --dry-run --output-root ./zarr
```

RAP analyses and sounding profiles support hourly valid times. NDFD 6-hour records require exact accumulation periods; the optional snapshot repair/audit utilities referenced in prior releases are **not bundled** with this ZIP. Do not enable routine NBM/NDFD historical backfill by default.

## What to check when something is missing

1. **Source:** Exact cycle, lead, native file, valid time, and accumulation interval.
2. **Conversion:** Local manifest, required Zarr chunks, and local catalog.
3. **Publication:** Async publisher selection, ACK, RZDM chunks and catalog.
4. **Viewer:** Model set, variable, reference time, analysis availability, and caching.
5. **Storage:** Retention status and protections before any manual delete.

Durable research SQLite/ATCF archives and backups stay on WCOSS2. RZDM receives only Viewer-needed derivatives (e.g., compact low-track JSON); unused convective research feeds are not published by default.

## Inspect native snowfall and lightning fields

```bash
# Change to a real WCOSS2 model source GRIB path / matching forecast lead:
wgrib2 /full/path/to/model/source.grib2 -s | grep -E ':(TSNOWP|WEASD|SNOD|LTNG|LTNGSD):'
```

`TSNOWP` is total *falling snow precipitation* water equivalent; `WEASD` is snowpack water equivalent; `SNOD` is snowpack depth. Optional `LTNG` and `LTNGSD` records are distinct from observed GLM flashes. The updated regional converter extracts exact native GRIB levels and rejects unrelated multihour lightning maxima. Missing native data must stay missing in Viewer.

## Inspect recent-cycle handoff and GFS performance

Replace `YYYYMMDD` with the UTC date. Read-only log checks:

```bash
grep -HE 'RECENT BACKFILL|GFS MAP-FIRST|GFS TASK SELECTION|GFS SOURCE DISCOVERY|GFS DECODE COMMIT|GFS MARINE|GFS INLINE PUBLICATION|GFS CATALOG|FULL CYCLE END' logs/gfs_incremental_YYYYMMDD_*.log
grep -HE 'RECENT BACKFILL|AI TASK SELECTION|FULL CYCLE END' logs/ai_incremental_YYYYMMDD_*.log
```

Confirm primary map chunk coverage, profile and marine recovery, and publication on RZDM. Task-selection counts alone are not proof of successful conversion. See the User Guide for optional rollback switches.
