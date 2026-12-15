# OMD EVU Multi-Model Converter — User Guide

**Release:** 1.5.110 · **Updated:** November 30, 2026 (UTC)  
**Office of Modeling and Development (OMD) · Evaluation and Verification Unit (EVU)**

This is the **WCOSS2 converter/operator guide**, not the Viewer user guide. It describes the current converter, safe operating procedures, data publication, retention, historical cases, and troubleshooting. Live site configuration and crontab entries are authoritative; this ZIP does not replace them.

**Navigation:** Select a topic below in Markdown, or click the linked contents and bookmarks in the PDF. For copy-ready commands, use `SHORTCUTS.md` / `SHORTCUTS.pdf`.

## Contents

- [Find a task quickly](#find-a-task-quickly)
- [How the converter works](#how-the-converter-works)
- [Products and scientific conventions](#products-and-scientific-conventions)
- [Native snowfall and model-lightning inventory](#native-snowfall-and-model-lightning-inventory)
- [Paths, configuration, and installation](#paths-configuration-and-installation)
- [Real-time priorities and scheduled jobs](#real-time-priorities-and-scheduled-jobs)
- [Monitor a missing or late product](#monitor-a-missing-or-late-product)
- [Retention and protected data](#retention-and-protected-data)
- [Historical case recovery](#historical-case-recovery)
- [Case status and logs](#case-status-and-logs)
- [Retire archived cases](#retire-archived-cases)
- [GFS v17 real-time and archive fallback](#gfs-v17-real-time-and-archive-fallback)
- [Research archive storage and RZDM policy](#research-archive-storage-and-rzdm-policy)
- [RAP analyses and hourly soundings](#rap-analyses-and-hourly-soundings)
- [NBM and NDFD interval handling](#nbm-and-ndfd-interval-handling)
- [Marine and observation feeds](#marine-and-observation-feeds)
- [Support evidence and related documentation](#support-evidence-and-related-documentation)

## Find a task quickly

| If you want to… | Go to… |
|---|---|
| Verify operational publication | [Monitor a missing or late product](#monitor-a-missing-or-late-product) |
| Check or preview remote cleanup | [Retention and protected data](#retention-and-protected-data) |
| Recover an old cycle | [Historical case recovery](#historical-case-recovery) |
| Check whether a case actually wrote data | [Case status and logs](#case-status-and-logs) |
| Stop protecting an old case | [Retire archived cases](#retire-archived-cases) |
| Locate older GFS v17 GRIBs | [GFS v17 real-time and archive fallback](#gfs-v17-real-time-and-archive-fallback) |
| Check what stays on WCOSS2 | [Research archive storage and RZDM policy](#research-archive-storage-and-rzdm-policy) |
| Fix RAP, NBM/NDFD, or marine-specific issues | Jump to the corresponding product section below |
| Check native TSNOWP or lightning input | [Native snowfall and model-lightning inventory](#native-snowfall-and-model-lightning-inventory) |

**Working rule:** The newest real-time cycles and their matching analyses/observations take priority over historical recovery. A successful stage, cron, or directory existence alone is *not* evidence that the Viewer can load the expected fields.

## How the converter works

The converter runs on WCOSS2. It reads operational model/analysis GRIB and selected observation feeds, extracts relevant fields, converts them to chunked Zarr stores, updates local catalogs, and publishes incremental changes to RZDM for the web Viewer. Operational jobs are divided into **fast** (freshest cycles and matching analyses/observations) and **backfill** (older missing hours) lanes. The asynchronous publisher ships committed stores and acknowledges remote catalogs; conversion and publication should be diagnosed separately.

**Typical chain:** WCOSS2/local or external source -> inventory/staging -> Zarr chunks -> local catalog -> async publication -> RZDM store and catalog -> Viewer fetch/render.

A successful cron exit does not by itself prove that the remote Viewer has the data. Use the audits below to check each stage.

## Products and scientific conventions

| Family | Included products | Notes |
| --- | --- | --- |
| Regional deterministic | RRFS, HRRR | Regional forecast fields, optional native profiles, analysis comparisons. |
| Regional ensemble | REFS members m001-m005, mean, probabilities and spread | Preserve native probability events/thresholds and the valid accumulation period; regional domain and hour limits apply. |
| Global deterministic | GFS v16, GFS v17; supported differences | Standard GFS fields and profiles. GFS v16 may extend to later 6-hour leads; source availability controls coverage. |
| Global/AI ensembles | AIGFS, AIGEFS mean, HGEFS mean, GEFS mean, GEFS 0.25-degree products, supported EAGLE sources | Source-driven, product-specific availability and schedules. |
| NBM/NDFD | Native deterministic NBM/NDFD; supported NBM probabilities and spread | NDFD uses an immutable snapshot around 01/07/13/19 UTC nominal slots; its GRIB reference time and forecast lead are **not** interchangeable with NBM. |
| Analyses | RAP pressure and surface, URMA, RTMA, MRMS, NOHRSC, CCPA, Stage IV, etc. | Native analysis processing is normal; routine aligned-grid production is disabled unless explicitly enabled for a documented task. |
| Overlays | GLM, ptype reports, SPC reports, precipitation/snow reports, METAR and supported regional supplements | Availability depends on source, permission, field, and observation-valid time. |
| Research / cases | Low tracks, official gettrk, convective-object archives, case protection | Separate retention/protection rules; do not delete research folders as part of ordinary cleanup. |

Do **not** assume every parameter is present at every forecast lead. A forecast hour should be published only after its source record and valid interval are established. Probability products are limited to events that correspond to supported deterministic parameters, levels, units and accumulation windows; unrelated GRIB probability events are intentionally excluded.

- **Source-driven verification:** URMA is preferred where compatible; RTMA is an available fallback and RAP may be a user-selected analysis where supported. The Viewer must check parameter, time, grid, units and accumulation compatibility; incomplete matching is not proof of source absence.
- **Probabilities:** Preserve probability comparator and threshold, accumulation period, level, and units. A native probability of 0% is visually transparent/background in the Viewer, but 0 is still a valid data value.
- **Soundings:** Native wind/thermodynamic levels remain source-driven. RAP uses complete native hourly analysis profiles; optional storm-relative calculations should never silently fabricate unavailable wind levels.
- **METAR/overlays:** The converter includes ptype and meteorological-report ingest/publish logic. International coverage depends on source feed permissions and availability and should be audited rather than assumed.
- **Accumulations and derived snow:** Do not equate snow depth change with snowfall accumulation, nor mix dissimilar accumulation windows in verification.
- **Retention:** Observation/report products generally follow `OBS_RETENTION_DAYS`; protected cases may extend life of selected model and analysis data. Research archives have separate rules.

## Native snowfall and model-lightning inventory

The Viewer now displays two independent adjustable-SLR snowfall methods. **SWE change** uses positive changes in the native snowpack state `WEASD`; **snow precip** uses increments of cumulative native `TSNOWP` (total snow precipitation, water equivalent). **Snow depth change** uses `SNOD` and does not use SLR. RRFS supplies native TSNOWP, and the GFS v17 input code already supports TSNOWP; do not infer it exists in HRRR, REFS mean/members, GFS v16, AI, or NBM from the converter's ability to search for the record. A model/forecast hour without the exact native input must remain missing in the Viewer.

The regional converter also looks for optional native **lightning forecast records** in source UPP GRIB inventories:

| Zarr field | GRIB parameter | Exact native level | View/meaning |
|---|---|---|---|
| `ltng` | `LTNG` | `entire atmosphere` | Native lightning diagnostic; GRIB label is non-dimensional and source interpretation may differ by model |
| `ltngsd1` | `LTNGSD` | `1 m above ground` | Native lightning-threat diagnostic 1 (`m⁻² s⁻¹`) |
| `ltngsd2` | `LTNGSD` | `2 m above ground` | Native lightning-threat diagnostic 2 (`m⁻² s⁻¹`) |

The matching regional product is selected only where its GRIB record actually exists. For native maximum fields, only compatible **single-hour** maxima are eligible, not multihour maxima falsely displayed as hourly fields. RRFS and HRRR have published lightning-product evidence; availability across the REFS member/mean pipelines requires direct WCOSS2 inspection. These are *forecast fields* distinct from the separately ingested GOES GLM observed flashes.

Where present in the native REFS `prob` GRIB, a **lightning probability** is also retained with its exact source event/threshold and native metadata. It is not automatically verified against GLM because a compatible independently matching analysis has not been implemented. Do not manufacture a deterministic lightning probability from `LTNGSD` or another field.

To inspect a source before diagnosing a missing field (use the correct existing path to the exact model/lead GRIB):

```bash
wgrib2 /full/path/to/model/source.grib2 -s | grep -E ':(TSNOWP|WEASD|SNOD|LTNG|LTNGSD):'
```

**Operational impact:** Newly added optional lightning fields are ingested by the normal regional conversion path. Existing Zarr stores may require a future missing-field pass to gain newly enabled variables; installing this ZIP alone does not retroactively fill published stores. All existing cron and retention settings are unchanged.

## Paths, configuration, and installation

**WCOSS2 converter root** (site installation):

`/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing`

**Common runtime locations** inside this directory:

- `zarr/` - local converted Zarr stores and analysis/profile catalogs.
- `work/` - staging, manifests, immutable NDFD snapshots, locks, publisher ledgers, and temporary conversion state.
- `logs/` - retention job logs, status, and crontab backups (other converter logs may also appear in the root).
- `protected_cycles.json` - local protection policy for saved cases (not included or overwritten by this ZIP).
- `converter_config.sh` and `converter_cron_env.sh` - **live, site-specific** settings; package includes examples, not replacements.

**RZDM Viewer data root** (remote SSH target):

`/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data`

The converter ZIP deliberately excludes live configuration files, credentials, remote Zarr stores, operational work directories, and protected case lists.

### Safe full-release installation

1. Copy `OMD_EVU_Converter_v1.5.110.zip` to the existing WCOSS2 converter directory.
2. Back up the current scripts/configuration as appropriate for your site; **do not overwrite** the runtime config files.
3. Extract in place, then compile the changed Python entry points:

```bash
cd /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing
unzip -o OMD_EVU_Converter_v1.5.110.zip
python3 -m py_compile create_case.py case_status.py case_resource_governor.py \
  ai_to_zarr.py gfs_to_zarr.py evu_recent_backfill.py marine_observations.py
```

4. **Do not change existing cron entries.** The retention cron migration described under [Retention and protected data](#retention-and-protected-data) is needed only for sites still running an older, version-suffixed entry point.
5. Confirm running crons and local/remote audits. Do not assume a successful `unzip` validates a live data ingest.

**Important:** Unzip replaces same-name files but does not remove previously installed older scripts. The new archive contains unversioned operational entry points; old numbered files on WCOSS2 may remain until you retire them. Don't remove an old script while it is referenced by an active crontab or running process.

## Real-time priorities and scheduled jobs

The operational schedules on the WCOSS2 cron host remain the authority; run `crontab -l` to confirm them. The established design prioritizes newest regional RRFS/REFS/HRRR cycles, GFS and AI fast lanes, and matching observations/analyses. Separate bounded backfill jobs recover gaps without monopolizing a single host. Existing per-cycle/store locks, catalog commit serialization, and asynchronous publisher acknowledgments remain in effect.

**This release does not change model-processing cron times, operational worker counts, NBM/NDFD backfill enablement, or catch-up limits.** Regional catch-up remains capped at three cycles in current operations. NBM/NDFD historical backfill remains intentionally disabled while current-cycle reliability is assessed.

Relevant stable operational wrappers include:

- `run_multimodel_cron.sh` - regional ingest and verification path.
- `run_gfs_incremental_cron.sh`, `run_ai_incremental_cron.sh`, `run_model_incremental_cron.sh` - model processing lanes.
- `run_nbm_ndfd_cron.sh`, `run_nbm_prob_cron.sh`, `run_nbm_qmd_prob_cron.sh` - native blended data and supported probabilities.
- `run_refs_prob_cron.sh` - REFS probability processing.
- `run_rap_sounding_cron.sh` - dedicated hourly RAP profiles when `RAP_PROFILE_STANDALONE=1`.
- `run_evu_publish_cron.sh` - asynchronous remote publication lanes.
- `run_rzdm_retention_cron.sh` - independent RZDM-only retention.

These wrappers may run on different WCOSS2 hosts; avoid introducing duplicate jobs across hosts.

### Recent-cycle handoff and map-first GFS reconciliation (v1.5.110)

In concurrent-lane deployments, the GFS and AI backfill cycle lists now use the same UTC eligibility clock as their corresponding operational lanes. At the default GFS 0.5-hour operational lag, the 06Z cycle becomes an older-cycle backfill candidate at 12:30 UTC, not 15:30 UTC. For AI, the default handoff is 13:00 UTC, not 16:00 UTC. Regional already uses a common cycle clock. The configured number of older cycles is unchanged; the list is now anchored to the operational cycle rather than the delayed backfill clock.

A newly preceding cycle with incomplete core map coverage gets the first available backfill opportunity. Thereafter two of every three selection turns prefer a partial recent cycle; the third rotates through older cycles. Completed recent maps return to ordinary rotation. Coverage is a priority hint, not proof that every field or profile is complete. GFSv16 also checks for an exact local source for a missing map lead. Normal conversion still verifies sources and reconciles missing fields. A cycle still owned by a previous operational poll is skipped without waiting; underlying per-model and catalog locks are unchanged. Existing HGEFS late-source repairs and V17 early-hour retries retain their dedicated logic but avoid waiting on an already-owned older wrapper cycle.

GFS large local-source backlogs use map-first reconciliation. When at least the smaller of the configured base budget and 18 unprocessed leads have known local source files, primary maps can be processed without pressure-profile decoding or marine processing in that pass. The normal realtime base budget remains 18 by default; a map-only pass defaults to 24 hours with inline publication or 36 with the existing async publisher. Explicitly larger base budgets are honored. The immediately preceding cycle may also use map-first processing within its existing backfill budget. Deferred profiles and marine fields are eligible for normal reconciliation; small batches, remote/unknown source availability, and ordinary older-cycle repairs keep the existing combined workflow. V16 standard/extended-lead allocation remains in effect. V17 older early-hour retries wait until V16's full map horizon is available when both models are enabled. GFS metadata probes use up to four threads and reuse missing-field inventory during selection; GRIB decoding worker counts are unchanged.

Optional settings in the private `converter_config.sh` (not required for the upgrade):

- `EVU_RECENT_BACKFILL_ENABLED=0` restores the old GFS/AI eligibility clock and ordinary rotating selection. Nonblocking ownership safeguards remain active.
- `EVU_GFS_MAP_FIRST_ENABLED=0` disables adaptive GFS selection and parallel discovery. The original combined processing budget remains in effect.
- `EVU_GFS_OPERATIONAL_MAP_BUDGET=24` explicitly caps the adaptive realtime map budget (1–105; never below a larger explicit base budget). The prior-cycle pass retains its configured backfill budget.

Check the new log markers `RECENT BACKFILL`, `GFS MAP-FIRST`, `GFS SOURCE DISCOVERY`, `GFS TASK SELECTION`, `GFS DECODE COMMIT`, `GFS MARINE`, `GFS INLINE PUBLICATION`, `GFS CATALOG`, `AI TASK SELECTION`, and `FULL CYCLE END`. Selected tasks are not confirmed writes: compare source inventory, actual Zarr chunks, catalog coverage, and RZDM. Monitor deferred soundings and marine fields as well as primary maps. The fresh analysis and observation valid-hour partition, retention, async publication configuration, and NBM/NDFD backfill enablement are unchanged. No cron entries or worker counts need to be increased. The adaptive budget is a conservative starting policy, not a measured WCOSS2 throughput guarantee.

## Monitor a missing or late product

**Recommended order of investigation**

1. Check the source's availability and timestamp using source inventory/staging logs.
2. Check staging manifest (`pending`, `partial`, `complete`), missing selector fields and error text.
3. Check local Zarr chunks plus local catalog. Existence of a directory alone is insufficient.
4. Check async publisher selection, per-store acknowledgments and catalog retries.
5. Check RZDM store/chunk and catalog against the exact same valid hour.
6. Finally investigate Viewer field/analysis selection, cache and rendering.

**Useful optional read-only audit scripts (not necessarily bundled with this lean release):**

`audit_operational_timeliness.py`, `audit_regional_cycle_readiness.py`, `audit_regional_publication_gap.py`, `audit_native_probabilities.py`, `audit_probability_verification_readiness.py`, `audit_nbm_ndfd_status.py`, `audit_rap_pipeline.py`, `audit_sounding_profiles.py`, `audit_model_retention.py`, `audit_observation_feeds.py`, `check_shared_locks.py`, and `check_cron_status.sh`.

Before running an audit, check that the script exists at the installed site (`test -f script_name.py`). The inventory above includes site-maintained audit utilities that are **not** part of the 1.5.109 lean ZIP. Use each installed script's `--help` for correct version-specific arguments. Diagnostic snapshots should be shared as text, with no private credentials. For RAP pressure maps, a manifest may remain `partial` because optional shear is deferred while core upper-air Zarr and remote publication are healthy.

**Important operational cautions:**

- Do not enable NBM/NDFD historical backfill solely to repair an isolated old case.
- Do not increase catch-up cycles until new-cycle timeliness is consistently healthy.
- Do not run two remote retention jobs at once. The stable runner retains the legacy lock filename for cross-release safety.
- Do not purge manual deletions from catalogs indiscriminately; report missing current/protected stores and only reconcile appropriately expired references.
- Do not alter operational protected-cycle settings in a ZIP update.
- Reprocessing a source or changing a product's valid-time semantics can corrupt scientific comparability. Prefer immutable snapshot inspection and small, measured repairs.

## Retention and protected data

The old remote purge was bypassed when `NO_PUBLISH=1` with the dedicated async publisher. WCOSS2 local retention continued, but RZDM retained expired Zarr stores, soundings and observation reports. The independent retention worker corrects this without changing local WCOSS2 data.

Current **observed RZDM policy** (from November 21 audits; the live config remains authoritative):

| Family | Days |
| --- | ---: |
| RRFS/REFS/HRRR, regional sounding profiles, REFS probabilities/spread | 4 |
| GFS and GFS sounding profiles | 7 |
| AI/GEFS/HGEFS/AIGEFS models | 7 |
| NBM/NDFD and supported probability/spread stores | 3 |
| Analyses, RAP profiles, GLM, ptype, SPC and precipitation/snow reports | 7 |

The scheduled job is configured for **46 minutes after every fourth UTC hour** (`46 */4 * * *`), with a default maximum **400 removals per execution**, independent from model-processing crons. It respects the protected case file, retains unrecognized terrain/research/static folders, and reconciles affected catalogs. Current or protected missing store references are reported, not automatically deleted. A protection count of zero is **not** proof that there are no cases you intended to save; confirm your policy.

**Migration from the installed v1.5.93 retention cron:**

```bash
cd /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing
./install_rzdm_retention_cron.sh --check
./run_rzdm_retention.sh --dry-run
./install_rzdm_retention_cron.sh --install
./install_rzdm_retention_cron.sh --check
```

The installer recognizes the existing `EVU_RZDM_RETENTION_V1593` marker and replaces only that managed line with `# EVU_RZDM_RETENTION`. It backs up the original crontab, refuses duplicates or untagged competing retention schedules, and preserves all unrelated jobs. The cadence stays the same. **Do not manually add a second cron line.**

Read-only preview (safe): `./run_rzdm_retention.sh --dry-run`  
Manual deletion (explicit, bounded): `./run_rzdm_retention.sh --apply`  
Last unattended result: `logs/rzdm_retention_auto_last_status.txt`  
Uninstall only the managed entry: `./install_rzdm_retention_cron.sh --remove`

For failures, inspect the latest `logs/rzdm_retention_auto_*.log`. The SSH login banner is normal. Remote actions are synchronous; they do not continue after the command returns.

**Protected Viewer cases:** `protected_cycles.json` may extend retention for selected forecast initializations and related analyses. Retiring a case removes its protection but never directly deletes its products. See [Retire archived cases](#retire-archived-cases). Research databases have separate storage and cleanup rules; see [Research archive storage and RZDM policy](#research-archive-storage-and-rzdm-policy).

## Historical case recovery

Historical recovery is **optional** and must never be scheduled as a routine cron job. Use `create_case.py` to preview specific UTC initializations, then explicitly execute. It writes into the normal local Zarr and RZDM Viewer data paths, not a separate permanent archive. Eligible cycles are added to `protected_cycles.json`. The newest 24 hours of matching analyses/observations remain assigned to the operational fresh lane.

**Preview first:**

```bash
python3 create_case.py --cycles YYYYMMDDHH,YYYYMMDDHH \
  --model-sets gfs-versions,rrfs-refs,ai-models
```

**Execute only with authorization and available resources:**

```bash
python3 create_case.py --cycles YYYYMMDDHH,YYYYMMDDHH \
  --model-sets gfs-versions,rrfs-refs,ai-models \
  --rights-confirmed --execute
```

Use real, known available dates in place of the placeholders. For the complete set definitions and prerequisites consult `CASE_STUDIES.md`. Repeating the command after a stopped run can fill missing output, but the source GRIB files must still exist. Before starting, verify that no previous case processes remain active.

**Concurrency and safeguards (v1.5.109):** Four independent stage slots and four model-hour workers per forecast converter by default (subject to a total upper bound), two sounding-hour workers per profile stage, no more than two simultaneous profile stages, and a single publication stage. Case work has reduced CPU/I/O priority; independent historical model families may proceed alongside current-cycle jobs, but same-cycle Zarr writes and shared catalog writes remain locked. New stage admission reduces under heavy operational activity. Approved additional WCOSS2 hosts may be configured explicitly, but are off by default.

To reduce historical load:

```bash
python3 create_case.py --cycles YYYYMMDDHH \
  --model-sets rrfs-refs --rights-confirmed --execute \
  --stage-workers 2 --workers 3 --sounding-workers 1
```

Always check the actual field writes and final completeness inventory, not only the number of scheduler `DONE` stages. A missing source, already-complete hour, and new field write are different outcomes.

## Case status and logs

The optional `case_status.py` utility reads a saved case run's main log and
bounded portions of its completed stage logs. It does **not** start work,
change protections, read native GRIB files, or contact RZDM. A completed
`DONE` stage means its subprocess exited successfully, **not** that every
requested forecast hour or analysis exists.

```bash
# Latest saved run, including after it was stopped
python3 case_status.py --latest

# Read only the lightweight main case log, without inspecting stage logs
python3 case_status.py --latest --no-evidence

# Save machine-readable counts for a specific older run
python3 case_status.py --log /path/to/work/case_logs/case_YYYYMMDDHH_YYYYMMDDHH_TIMESTAMP.log --json
```

The report separates successful/failed/skipped scheduler stages from **log
evidence** of GFS v17 archive source selection, actual forecast-hour field
writes, native sounding completions, unavailable leads, and zero-selected
checks. Evidence is deduplicated by model/cycle/forecast lead and drawn only
from completed stage logs. Each log is read with a strict first/last 64 KiB
limit to avoid scanning large WCOSS2 decoder logs. Counters are conservative
observations, not a complete forecast inventory; use the existing
`OUTPUT_ROOT/case_reports/` inventory and RZDM catalogs independently.

Long-running stage heartbeats now include `elapsed=<seconds>s`, making it
easier to distinguish slow sounding extraction or publication from a stalled
scheduler. No forecast conversion logic, publication behavior, operational
cron schedule, protected-cycle state, stage concurrency, or retention policy
has changed. This improvement can be installed without resuming an archived
case.

**Live progress:** case logs are under `work/case_logs/` and detailed stage logs under `work/case_stage_logs/<case-run>/`. From the converter root:

```bash
tail -f "$(ls -t work/case_logs/case_*.log | head -1)"
```

`case_status.py` is **read-only**. It samples bounded pieces of stage logs and cannot prove every needed Zarr chunk or published RZDM catalog is present. Check local case reports and published catalogs for scientific completeness.

## Retire archived cases

Preview a single or multiple **existing** protected UTC initialization(s):

```bash
python3 create_case.py --retire-cycles YYYYMMDDHH,YYYYMMDDHH
```

After all historical case-recovery processes are finished, and **only** when you have reviewed the preview and want those cases to expire under normal retention, apply the policy change:

```bash
python3 create_case.py --retire-cycles YYYYMMDDHH,YYYYMMDDHH --confirm-retire
```

This operation updates **only** the existing `protected_cycles.json`, with a timestamped backup and atomic replacement. It does **not** delete local Zarr, remove RZDM files, adjust cron or touch separate research archives. Model stores still needed as references by other protected cycles remain pinned; standalone `protected_analysis` entries stay unchanged. Missing requested cases cause a failed apply rather than accidentally retiring a subset. Do not perform retirement during active case creation/recovery (the apply refuses the active-case lock).

The existing scheduled local/RZDM retention jobs are responsible for subsequently pruning ordinary Viewer fields after their age limits. Verify via `./run_rzdm_retention.sh --dry-run`; old-but-still-published data can require multiple scheduled sweeps, and a dry-run is never a deletion.

**Important:** The preview is not an archive deletion. The apply command only updates the protection JSON after creating a timestamped backup. Normal local and remote retention can subsequently remove age-expired Viewer datasets; shared dependencies held by other protected cases remain pinned.

## GFS v17 real-time and archive fallback

The GFS v17 atmospheric converter now resolves **each cycle and forecast lead** from the native real-time `pres_a` GRIB first, then from the EVS historical archive when that individual file is absent or empty. The atmospheric **archive root** is:

`/lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01`

For example, for **2026-11-17 12Z F000** the archive fallback resolves to:

`/lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01/gfs.20261117/12/products/atmos/grib2/0p25/gfs.t12z.pres_a.0p25.f000.grib2`

The production primary remains `/lfs/h2/emc/gfstemp/emc.global/comroot/retrov17_01_realtime`. Native pressure-level companion `pres_b`, if present, follows the same root chosen for `pres_a`. A forecast lead is never substituted with a different initialization; missing GRIBs remain missing. The selected file is logged (`realtime` versus `EVS_archive`) and its absolute path is written in the hour manifest. `--reconcile-missing` fingerprints the selected source, so case reruns automatically recognize archival files newly available after the operational source expires. No manual deletion of processed stores is necessary.

**Inspect the source before running a large archive pass** (read-only):

```bash
ls -lh /lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01/gfs.20261117/12/products/atmos/grib2/0p25/gfs.t12z.pres_a.0p25.f000.grib2
```

**Preview the inventory** for a bounded set of historical leads (no Zarr changes):

```bash
python3 gfs_to_zarr.py --date 20261117 --cycle 12 --models gfs_v17 \
  --hours 0-12 --force-hours --inventory-only
```

The new archive fallback works by default, even when the existing operational `--v17-base-dir` remains configured. To override the fallback only, use `--v17-archive-dir PATH` for `gfs_to_zarr.py`, `--gfs-v17-archive-dir PATH` for `create_case.py`, or `export GFS_V17_ARCHIVE_DIR=PATH` for converter child processes. All other families, real-time cron schedules, protected cases and retention settings are unchanged. Verify GRIB availability on WCOSS2; this release has been tested locally using synthetic file trees, not against the target filesystem.

## Research archive storage and RZDM policy

Permanent research archives (convective-object SQLite, official cyclone-track/ATCF and SQLite records, backups, and optional cycle/front reference archives) stay in the configured **WCOSS2 archive roots**. They are not published as databases to the Viewer server.

Only derived products used by the Viewer should be published to RZDM. In particular, compact `low_tracks/*.json` is still published for the low-track overlay. Unused convective research summaries (`research/dashboard_summary.json` and `research/catalog.json`) are **WCOSS2-only by default**; publishing them requires an explicit `CONVECTIVE_RESEARCH_FEED_PUBLISH=1`. A prior installation may still have old `data/research/` files on RZDM—this release does not delete them.

The installed RZDM Viewer data root is `/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data`. The full research databases and their backups belong on WCOSS2, not under that directory. Retiring protected *Viewer* cycles does not change research-archive retention.

## RAP analyses and hourly soundings

RAP valid-time analyses and native F000 sounding profiles are supported **hourly**, not just at 00/06/12/18 UTC.

**Recent repairs now validated in live use:**

- v1.5.94 asynchronous profile discovery and catalog acknowledgment recognize `sounding_rap_analysis_YYYYMMDD_HH00.zarr` at all UTC hours. A 15 UTC full RAP profile was confirmed in the Viewer after publication.
- The fresh-priority verification path attempts RAP **pressure** before surface and defers optional costly shear/storm-motion supplements.
- v1.5.95 converts native RAP `wrfprs` `Path` provenance to a JSON string, preventing `PosixPath is not JSON serializable` manifest errors.
- At 2026-11-21 23Z and 2026-11-22 00Z, WCOSS2 and RZDM audits confirmed RAP pressure stores/catalogs, 500-hPa height, 850-hPa temperature, and complete sounding T/Td/U/V chunks. The user then confirmed upper-air maps display.

**Interpretation of a `partial` RAP pressure manifest:** `shru01` and `shrv01` (0-1 km vector shear components) may be unavailable/deferred while 45 other native fields are selected. These are **not** the SRH fields. In the recent successful cases, `srh01` and `srh03` were selected. The sounding workflow stores its own full vertical T/Td/U/V profile and can calculate profile-derived wind diagnostics independently. Never invent unavailable shear values.

**Read-only site audit, if `audit_rap_pipeline.py` is installed locally:**

```bash
cd /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing
python3 audit_rap_pipeline.py --base "$PWD" --recent 6
python3 audit_rap_pipeline.py --base "$PWD" --hour YYYYMMDDHH
```

Look for `pressure_exists`, `pressure_catalog`, `pressure_h500`, `pressure_t850`, `sounding_chunks`, `profile_catalog` and `sounding_published_ledger`. Local data do not prove RZDM publication; remote chunks do not by themselves prove the Viewer rendered them.

**Single-hour RAP sounding recovery, explicit action only:**

```bash
./run_rap_sounding_publish.sh --dry-run YYYYMMDDHH
./run_rap_sounding_publish.sh --apply YYYYMMDDHH
```

Use `--apply` only after the preview selects the intended store. This is not a standing backfill job and is not necessary when hourly publication is healthy.

## NBM and NDFD interval handling

NDFD's GRIB interval notation may include mixed minute/hour offsets, such as `210 min-(210 min+6 hour) acc fcst`. The v1.5.89 parser correctly recognizes exact 6-hour accumulation durations and retains source valid times, e.g. 18Z, 00Z, 06Z, yielding F005, F011, F017, etc. for the archived 13Z reference slot. Such a record **must not** be mislabeled a 1-hour accumulation. NBM and NDFD should be matched by **valid time and exact accumulation window**, never by nominal forecast lead alone.

An **optional site-maintained** repair utility, `repair_ndfd_native_6h_snapshot.py` (not included in this lean ZIP), works against a retained immutable NDFD snapshot, previews by default, and only changes local chunks when `--apply` is specified. It does **not** publish directly to RZDM; the asynchronous publisher handles that later. Keep this as a deliberately bounded recovery tool, not a scheduled historical backfill.

If the optional NDFD audit and repair tools are installed, inspect their help before use:

```bash
python3 audit_nbm_ndfd_native_interval_wind.py --help
python3 repair_ndfd_native_6h_snapshot.py --help
```

For a retained immutable snapshot:

```bash
python3 repair_ndfd_native_6h_snapshot.py \
  --base /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing \
  --cycle YYYYMMDDHH --max-field-hours 6
```

Only explicitly reprocess old snapshots when justified; routine real-time processing has higher priority. Native NBM/NDFD wind variables must share a compatible grid and actual valid hour before wind-barb display.

**Long accumulations:** Native NBM/NDFD 12- and 72-hour precipitation and 12-hour snowfall composites require exact contiguous input intervals; missing intervals cannot be silently filled with zero. Do not compare fields with mismatched accumulation start/end times.

## Marine and observation feeds

The opt-in `marine_observations.py` collector publishes NOAA NDBC and, with explicitly authorized Synoptic access, primary swell and wind-wave buoy reports for the global GFS plots. It reuses normal `OUTPUT_ROOT` and `PUBLISH_DIR` locations, preserves protected case valid-time hours, and adds no new cron entries or forecast workers. Public NOAA NDBC uses no token; Synoptic redistribution needs separate confirmation. Refer to `MARINE_OBSERVATIONS.md` for setup, source limitations, and commands.

The `marine_observations.py` collector supports public NOAA NDBC and, where explicitly authorized, Synoptic marine measurements. Atmospheric buoy values are shown only on compatible physical plots; GFS marine plots can use wave and swell components where observed. Data publication, coverage, and rights are source-dependent. `MARINE_OBSERVATIONS.md` documents the precise configuration.

```bash
python3 marine_observations.py --dry-run --output-root ./zarr
```

Do not expose provider credentials in documentation, logs, or support attachments.

## Support evidence and related documentation

This is a **converter-only** ZIP. No Viewer JavaScript, map components, HTML, `.htaccess`, or web server configuration is included. Viewer changes are distributed separately.

When reporting a persistent gap, include (a) model, cycle and valid time; (b) field/level/accumulation; (c) whether local chunks and catalog exist; (d) whether RZDM has the same chunks/catalog; and (e) the exact Viewer error or screenshot. If the optional site RAP audit script exists, a useful short report is:

```bash
cd /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing
python3 audit_rap_pipeline.py --base "$PWD" --recent 12 > rap_pipeline_followup.txt 2>&1
```

**Release information:** See `README.md` for the current release, supported deployment and updated retention/publication instructions. This guide describes the v1.5.110 workflows.

**Companion documents:** `SHORTCUTS.md` / `SHORTCUTS.pdf` for command recipes, `CASE_STUDIES.md` for historical model-set details, `MARINE_OBSERVATIONS.md` for marine ingest, and `README.md` for current release information. The Viewer has its own separate User Guide and Shortcuts.

