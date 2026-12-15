# OMD EVU Multi-Model Converter

**Version 1.5.115** · Office of Modeling and Development (OMD), Evaluation and Verification Unit (EVU)

The converter is the WCOSS2 processing and publication component of the EVU Dynamic Viewer. It discovers native forecast and analysis files, extracts supported fields, writes chunked Zarr stores and JSON catalogs, and publishes them to the Viewer data directory on RZDM. It supports real-time monitoring, model evaluation, historical case preservation and separate research archives. The companion Viewer is a browser application; it does not run the converter itself.

## Products and processing design

| Family | Products |
| --- | --- |
| Regional | RRFS, HRRR, REFS members 1–5, mean, native probabilities and spread |
| Global | GFS v16/v17, GEFS mean and supported 0.25° products |
| AI/hybrid | AIGFS, AIGEFS mean, HGEFS mean, EAGLE Solo, Member 000 and Ensemble Mean |
| Blended | NBM/NDFD deterministic guidance, supported NBM probabilities and spread |
| Reference data | RAP, RTMA, URMA, MRMS, CCPA, Stage IV, NOHRSC, hourly RAP profiles |
| Observations and diagnostics | GLM, METAR, mPING, SPC and precipitation/snow reports, optional marine observations, soundings, surface weather and research products |

The workflow is source discovery → GRIB inventory and extraction → local Zarr chunks → committed catalog → RZDM publication → Viewer. Fresh model cycles and matching analyses/observations take precedence over bounded catch-up. Availability is source-driven: a missing record or incomplete accumulation is not zero. Native WCOSS2 files are preferred where configured; remote fallbacks depend on the model and access permissions. Optional research products are not prerequisites for ordinary maps.

## Requirements

- Authorized WCOSS2 processing account and storage, with access to the selected native model/analysis sources and approved external endpoints.
- Linux/Bash, Python **3.10 or later** on the processing host, a working `wgrib2` executable and its shared libraries. NumPy is used by numerical/derived-field paths; `netCDF4` is needed for the GLM NetCDF path. Use the tested site runtime rather than an arbitrary system Python.
- SSH key-based, noninteractive access to the approved RZDM account and its dedicated web data root; standard SSH, tar and locking utilities. The remote retention/publishing workers also require a compatible remote Python runtime.
- Sufficient storage and quotas for model chunks, analyses, temporary GRIBs and logs; separate archive/backup space for optional research. If official tracking is enabled, install and test the compatible NCEP/GFDL `gettrk` executable and runtime libraries independently.
- Separate authorized credentials and redistribution rights for licensed observation feeds. Never commit live secret files or generated runtime paths.

## Install on WCOSS2

### Fresh installation

Choose an approved absolute converter directory. The example below assumes the archive has already been uploaded there. Replace the example paths with your site's own; some operational scripts retain WCOSS2-specific fallback paths, so explicitly configure all roots and remote destinations.

```bash
export EVU_BASE_DIR=/path/to/zarr_processing
mkdir -p "$EVU_BASE_DIR"
cd "$EVU_BASE_DIR"
unzip -n /path/to/OMD_EVU_Converter_v1.5.115_install.zip
mkdir -p zarr work logs
cp -n converter_config.example.sh converter_config.sh
cp -n converter_cron_env.example.sh converter_cron_env.sh
cp -n protected_cycles.example.json protected_cycles.json
chmod 600 converter_config.sh converter_cron_env.sh
```

Edit `converter_config.sh` before running anything. At minimum set the following **explicitly** (replace existing assignments rather than appending duplicates):

```bash
export EVU_BASE_DIR=/path/to/zarr_processing
export OUTPUT_ROOT="$EVU_BASE_DIR/zarr"
export WORK_ROOT="$EVU_BASE_DIR/work"
export PROTECTED_CYCLES_FILE="$EVU_BASE_DIR/protected_cycles.json"
export PUBLISH_HOST=user@authorized-rzdm-host
export PUBLISH_DIR=/path/to/dynamic_viewer/data
export NO_PUBLISH=1
export EVU_ASYNC_PUBLISH_ENABLED=0
export EVU_RECOVERY_PUBLISH_ENABLED=0
```

These publication settings are a local-only initial test, not a production publishing configuration. Disable optional feeds until the associated data access and licenses have been reviewed. Keep `protected_cycles.json` even when no cycles are protected; do not substitute an empty file for an existing case policy.

From the working interactive WCOSS2 shell (load the site's Python/wgrib2 modules first):

```bash
./capture_converter_runtime.sh
# Tests the noninteractive runtime without starting ingest:
env -i HOME="$HOME" PATH=/usr/bin:/bin EVU_BASE_DIR="$EVU_BASE_DIR" \
    CHECK_ENV_ONLY=1 /bin/bash "$EVU_BASE_DIR/run_multimodel_cron.sh"
```

The capture writes the private `converter_runtime_paths.sh` file. Review the config and source paths, confirm the output and work directories, then test a bounded recent-cycle conversion with publication disabled. Consult the relevant entry point's `--help` for exact options. Inspect actual local chunks and catalog entries before authorizing publication. Establish the RZDM destination and install the companion Viewer separately.

### Upgrade an existing installation

1. Record the current release, live configuration and crontab; back up the installed application scripts. Coordinate with active converter/publisher jobs so no process reads partially replaced code.
2. Extract the full application ZIP **over the existing converter root** (`unzip -o /path/to/OMD_EVU_Converter_v1.5.115_install.zip`). Do not delete the live directory first. Preserve `converter_config.sh`, `converter_cron_env.sh`, `converter_runtime_paths.sh`, `protected_cycles.json`, secrets, `zarr/`, `work/`, `logs/`, case reports and research archives. The package supplies examples only.
3. Review new configuration options against your site configuration; do not replace it with the example. Verify `release.json`, runtime check, executable permissions and existing crontab. An overlay does not remove obsolete files; retire only files confirmed unused by active jobs.
4. Resume the existing authorized schedules; verify source readiness, local data and RZDM publication. No schedule or live configuration is modified by extracting this package.

## Configuration reference

`converter_config.example.sh` contains the available operating switches. `verification_sources.json` describes verification inputs. `weather_events_cron_config.example.sh`, `event_regions.example.json` and `event_thresholds.example.json` are optional event-discovery templates. The live configuration is authoritative.

| Area | Settings / files |
| --- | --- |
| Runtime and roots | `EVU_BASE_DIR`, `OUTPUT_ROOT`, `WORK_ROOT`, `PYTHON_BIN`, `WGRIB2_BIN`, `converter_cron_env.sh` |
| Source selection | `EVU_WCOSS2_LOCAL_FIRST`, `EVU_WCOSS2_COM_ROOT`, model-specific source overrides |
| Processing | `MODEL_SCHEDULER`, `MODELS`, `GFS_MODELS`, `AI_MODELS`, worker and max-hour-job caps |
| Priority | `EVU_PRIORITY_FAST_ENABLED`, `EVU_CONCURRENT_LANES`, `EVU_RECENT_BACKFILL_ENABLED`, `EVU_*_FAST_HOURS` |
| Catch-up | `INCREMENTAL_CATCHUP_CYCLES`, `GFS_CATCHUP_CYCLES`, `AI_CATCHUP_CYCLES`; keep ordinary catch-up bounded |
| EAGLE | `EVU_EAGLE_DEDICATED`, `AI_EAGLE_SOLO_CATCHUP_CYCLES`, `AI_EAGLE_MEMBER000_CATCHUP_CYCLES`, `AI_EAGLE_ENSEMBLE_CATCHUP_CYCLES` |
| Publication | `PUBLISH_HOST`, `PUBLISH_DIR`, `NO_PUBLISH`, `EVU_ASYNC_PUBLISH_ENABLED`, `EVU_RECOVERY_PUBLISH_ENABLED` |
| Protection | `PROTECTED_CYCLES_FILE` and dataset-specific retention settings below |
| Monitoring | `EVU_PERF_ENABLED`, `EVU_PERF_SAMPLE_SECONDS`, `EVU_PERF_RETENTION_DAYS` |

## Schedule and operate

Use one authorized scheduler per lane. `crontab.example.txt` is a **reference schedule**, not a command to overwrite an existing crontab. The core fast lanes prioritize fresh cycles; the companion regular invocations handle bounded catch-up. Independent lanes support delayed EAGLE, probabilities, soundings and optional products. Enable their corresponding config switches only when the jobs are intended to run. Keep historical NBM/NDFD backfill disabled until real-time performance is established. `crontab -l` is the authority for an installed site.

| Entry point | Role |
| --- | --- |
| `run_model_incremental_cron.sh` | RRFS/REFS/HRRR conversion; `--fast-only` for fresh work |
| `run_gfs_incremental_cron.sh`, `run_ai_incremental_cron.sh` | Global/AI maps and associated products; `--fast-only` available |
| `run_multimodel_cron.sh` | Verification/observations and regional workflow; `--fresh-only` for the newest verifying hours |
| `run_eagle_incremental_cron.sh --solo` / `--member000`, `run_eagle_mean_cron.sh` | Dedicated delayed EAGLE polling |
| `run_nbm_ndfd_cron.sh --nbm` / `--ndfd`, `run_refs_prob_cron.sh`, `run_nbm_prob_cron.sh`, `run_nbm_qmd_prob_cron.sh` | Blended/ensemble products and supported probabilities |
| `run_rap_sounding_cron.sh`, `run_surface_weather_cron.sh` | Optional standalone RAP profiles and synoptic surface weather |
| `run_evu_publish_cron.sh fast` / `backfill` | Dedicated publication, when configured |
| `run_rzdm_retention_cron.sh` | Independent, bounded remote cleanup |
| `run_official_track_cron.sh`, `run_convective_research_cron.sh`, `run_front_reference_cron.sh`, `run_weather_events_cron.sh` | Optional tracking/research/event workflows |

### Publication modes

- **Local testing:** `NO_PUBLISH=1`, both dedicated publishing modes off. No remote publishing should be enabled.
- **Normal inline:** `NO_PUBLISH=0`, `EVU_ASYNC_PUBLISH_ENABLED=0`, `EVU_RECOVERY_PUBLISH_ENABLED=0`. Ordinary configured publishers handle transfers.
- **Normal asynchronous:** `NO_PUBLISH=0`, `EVU_ASYNC_PUBLISH_ENABLED=1`, `EVU_CONCURRENT_LANES=1`, recovery mode off. Install both fast and backfill publisher jobs; verify other independent publishers and their ownership according to the live config. The dry-run option is `EVU_ASYNC_PUBLISH_DRY_RUN=1`.
- **Failover recovery-safe:** `NO_PUBLISH=1`, `EVU_ASYNC_PUBLISH_ENABLED=0`, `EVU_RECOVERY_PUBLISH_ENABLED=1`, `REFS_PROB_PUBLISH=0`, `NBM_PROB_PUBLISH=0`, `SURFACE_WEATHER_PUBLISH=0`; ordinary and independent publisher flags remain disabled. Preserve the existing recovery workspace (`recovery_20261202/`, used by the installed lock and publisher), and remove competing temporary publisher schedules only after coordinating in-flight work. `EVU_RECOVERY_PUBLISH_DRY_RUN=1` selects checks instead of applying. Existing chunks are preserved, and recent mutable overlays have separate validation/backup safeguards. This mode is for a reconciled failover workflow, not the default fresh-install route.

Do not change modes merely to make a maintenance job pass. Confirm both local and remote catalogs and matching store coverage after publishing. Never enable competing writers to the same destination. Research archives and licensed observation feeds have additional publication constraints.

## Retention, case preservation and storage

The following are the intended EVU operational periods; set and confirm them in the live configuration. Model age is measured by UTC initialization, analysis/observation age by the associated UTC valid time. Group-specific settings override `RETENTION_DAYS`.

| Data | Days | Setting |
| --- | ---: | --- |
| RRFS, HRRR, REFS members/mean/probability/spread and regional soundings | 4 | `RRFS_RETENTION_DAYS` |
| NBM/NDFD and supported probability/spread | 4 | `NBM_NDFD_RETENTION_DAYS` |
| GFS forecasts and GFS soundings | 8 | `GFS_RETENTION_DAYS` |
| General analyses, RAP soundings and observations | 8 | `OBS_RETENTION_DAYS` |
| AI and supported EAGLE/ensemble guidance | 14 | `AI_RETENTION_DAYS` |
| GFSv16 F000 reference; native/GFS-grid/existing aligned CCPA | At least 14 | AI reference retention follows `AI_RETENTION_DAYS` |
| Explicitly protected cases and associated verifying data | Until retired | `protected_cycles.json` |

Existing GFSv16 stores are retained whole to preserve F000 safely; older stores newly recovered by the recovery publisher transfer F000 only. This exception does not extend GFSv17, GFS soundings or unrelated observations. Separate research databases and their backups must remain outside ordinary rolling Zarr cleanup.

The dedicated remote cleanup reads the live config and policy, reports expired stores and missing catalog references, and does not touch WCOSS2 data. Preview and reconcile policy first:

```bash
./install_rzdm_retention_cron.sh --check
./run_rzdm_retention.sh --dry-run
```

Only after confirming the protection policy, correct target and compatible publication state, run the bounded cleanup and restore the managed cron:

```bash
./run_rzdm_retention_cron.sh
cat logs/rzdm_retention_auto_last_status.txt
# Continue only after successful cleanup:
./install_rzdm_retention_cron.sh --install
./install_rzdm_retention_cron.sh --check
```

The managed job runs at minute 46 every four UTC hours, with a default cap of 400 removals per run. The manual `--apply` path defaults to 120; both are bounded. **Important:** v1.5.115's apply guard refuses cleanup when `NO_PUBLISH=1` and ordinary asynchronous publication is off, including the recovery-safe combination above. Leave destructive retention held if this guard triggers; reconcile the publication mode before changing it. Do not bypass the guard or assume enabling the cron proves successful deletion. The earlier recovery review utility remains useful for read-only remote inventory: `evu_recovery_retention_review.py` (consult `--help`). Check local retention separately in converter logs.

### Historical cases

Use exact UTC initializations and supported model-set IDs. Preview before execution; see [CASE_STUDIES.md](CASE_STUDIES.md) for model coverage, constraints and options:

```bash
source ./converter_cron_env.sh
source ./converter_config.sh
"$PYTHON_BIN" create_case.py --cycles YYYYMMDDHH,YYYYMMDDHH \
    --model-sets gfs-versions,rrfs-refs,ai-models
```

After reviewing the plan and obtaining source/publication authorization, add `--rights-confirmed --execute`. Recovery is low priority and writes to the normal configured Zarr and RZDM roots, preserving cases via the protection policy. Inspect `case_status.py`, stage logs and `OUTPUT_ROOT/case_reports/`; success of a stage does not prove complete data availability. To retire a protected cycle, preview with `create_case.py --retire-cycles YYYYMMDDHH`; add `--confirm-retire` only after review and when no case recovery is active. Retirement changes protection, not files directly.

## Monitor and troubleshoot

Check exact source cycle/lead timestamps, then local chunk/manifest availability, local catalog coverage, publication acknowledgments and the matching remote store/catalog. Diagnose conversion and publication separately. For REFS Mean, account for later upstream availability before attributing delay to the converter. Use `collect_evu_performance.sh` for operational telemetry when enabled. Inspect `logs/`, the root cron error logs and `work/` manifests; the retention status file is `logs/rzdm_retention_auto_last_status.txt`. Do not infer completeness from a directory or successful cron exit alone. Avoid increasing catch-up/worker limits until fresh cycles are timely. For a missing field inspect the matching native GRIB inventory with `wgrib2 <file> -s` and verify the exact parameter, level, units and interval.

## Further documentation

- [User Guide (PDF)](USER_GUIDE.pdf) and [Markdown](USER_GUIDE.md): detailed converter workflows. The bundled guide was prepared for v1.5.110; use the present README and live settings for current retention/publication details.
- [Shortcuts (PDF)](SHORTCUTS.pdf) and [Markdown](SHORTCUTS.md): common commands; confirm current options and paths.
- [Case studies](CASE_STUDIES.md), [Marine observations](MARINE_OBSERVATIONS.md): optional operating procedures and source limitations.

## Current release — v1.5.115

This release extends GFSv16 F000 and native/GFS-grid/existing aligned CCPA reference retention to match the 14-day AI window. Existing GFSv16 stores are protected whole; the recovery publisher transfers only F000 for newly recovered older reference stores. It includes the preceding 14-day AI/EAGLE retention and age-bounded 56-cycle delayed EAGLE search. No new destructive publication, cleanup schedule, or historical backfill is enabled by installation. This repository package removes the one-time December recovery upgrade installer and site-specific recovery templates, not the live recovery publisher. Operational code remains unchanged from the supplied release.
