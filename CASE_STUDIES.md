# Case studies: recover into the normal Viewer dataset (v1.5.108)

**A protected case is a normal published Viewer cycle, not a duplicate archive.**
`create_case.py` reads the operational `converter_config.sh` and uses its existing
`OUTPUT_ROOT` (local WCOSS2 Zarr), `WORK_ROOT` (conversion work), `PUBLISH_HOST`,
`PUBLISH_DIR` (the RZDM Viewer `dynamic_viewer/data` directory), and
`PROTECTED_CYCLES_FILE` (the operational retention whitelist). The case creator
has **no `--archive-root` argument** and creates no independent case bundle.
It does not need a separate Viewer path or any Viewer code change.

When a case is requested, it first merges the requested cycle/model entries
into the existing `protected_cycles.json`, preserving prior protection, then
recovers missing forecast and relevant analysis/observation products through
the converter's usual ingest and publishing paths. Subsequent retention
cleanup recognizes the protected model stores and the corresponding verifying
analysis and observation windows, regardless of their age. Local catalogs and
RZDM catalogs retain protected entries. An item that has already been deleted
must be fetched and processed again, if its historical upstream source exists;
whitelisting alone cannot restore it.

## Preview and select

Choose one or more Viewer model sets:

| ID | Selected forecast inputs |
| --- | --- |
| `rrfs-refs` | RRFS, HRRR, REFS members 1–5 and mean |
| `refs-probs` | REFS probabilities, mean and spread |
| `gfs-versions` | GFS v16 and v17 |
| `ai-models` | AIGFS, AIGEFS/HGEFS/GEFS means and supported companions |
| `nbm-ndfd` | Deterministic NBM and historical NDFD cycle snapshot |
| `nbm-probs` | NBM probabilities, deterministic NBM and spread |

The regional/GFS/AI cycles generally start at 00/06/12/18 UTC; the
operational deterministic NBM/NDFD cycles start at 01/07/13/19 UTC.
The NBM probability QMD also has synoptic cycles; to preserve QMD only
at 00/06/12/18 UTC use `--models nbm_prob,nbm_spread` rather than
`--model-sets nbm-probs` (which includes a deterministic NBM product).

Individual UTC initializations are supplied with `--cycles` (there is no
implicit catch-up). The default command only previews the work:

```bash
python3 create_case.py \
  --cycles 2026112000,2026112001,2026112006,2026112007 \
  --model-sets rrfs-refs,refs-probs,nbm-ndfd,nbm-probs
```

For a single cycle, use `--cycle YYYYMMDDHH`; for every six-hour
synoptic cycle over a range, use `--start-cycle` with `--end-cycle`.
For individual forecast components, use `--models` with explicit IDs.

## Execute historical recovery

Run from the same converter installation and configured environment used
by the operational cron jobs. After inspecting the preview and confirming
applicable rights for the restricted Synoptic/mPING publications:

```bash
python3 create_case.py \
  --cycles 2026112000,2026112001,2026112006,2026112007 \
  --model-sets rrfs-refs,refs-probs,nbm-ndfd,nbm-probs \
  --rights-confirmed --execute
```

Do not put a manual case request in recurring cron. By default the command
publishes recovered data into the *existing* configured Viewer destination.
`--no-publish` is intentionally local-only and should **not** be used when
you want the recovered case visible in RZDM. The script makes a timestamped
backup before updating `protected_cycles.json`; do not overwrite that
operational whitelist during software upgrades.

The case tries local-first and configured historical remote retrieval for
missing forecasts, probabilities and spread. It covers supported verifying
analysis products (MRMS, RAP, URMA, RTMA, Stage IV, CCPA, NOHRSC and matching
GFS-resolution variants) over the selected model families' valid times,
not an arbitrary F084 limit. It also attempts sounding profiles, PTYPE,
mPING, SPC reports, permitted Synoptic/CoCoRaHS observations and GLM when
configured. Requested windows are grouped without processing unrelated
dates between sparse cases.

Optional `--refresh-official-tracks` re-runs the existing tracker when its
native historical GRIB is accessible, and `--refresh-surface-weather`
rebuilds available experimental GeoJSON overlays. **These two features
have separate upstream/derived-data lifetimes.** Their availability must be
checked; the normal forecast and analysis whitelist alone does not
certify long-term availability of every auxiliary derived product.
Never substitute present-day NDFD snapshots for unavailable historical ones.

## Low-priority case concurrency (v1.5.104)

**Operational forecasting remains first priority, but historical forecasts no
longer wait for an entire model family to be idle.** The historical case owns
`.historical_case_instance.lock` only, so simultaneous separate manual cases
remain serialized; scheduled cron starts are not denied. Existing real-time
cron cadence and resource allocations are unchanged.

- Case children inherit `nice=15`, idle-class `ionice` where available, and
  single-threaded OpenMP/BLAS settings. Default historical limits remain one
  active stage, two model workers, one publishing worker and one analysis
  worker. These are bounded caps, not a guarantee of spare shared-I/O capacity.
- **Forecast admission:** the case deliberately ignores the mere presence of
  `.evu_ai_operational_*.lock`, `.evu_gfs_operational_*.lock`, and equivalent
  regional operational-family locks. Those flocks indicate activity, not a
  reason to exclude an independent old forecast cycle. The AI (`ai`), GFS
  (`gfs_v16`/`gfs_v17`), and regional (`regional`) **per-cycle** native flocks
  remain mandatory. Competing writers for the *same* cycle still serialize.
  Family-specific catalog flocks still protect metadata and publication.
- **Legacy shared writers remain exclusive:** REFS/NBM probability,
  NBM/NDFD, verification/observation, official-track and surface-weather
  writers retain the relevant existing legacy gates. They are not assumed
  safe for fully overlapping writes solely because another cycle was chosen.
- **Short restartable forecast stages:** regional conversion stages cover
  six forecast leads; GFS covers five 3-hour leads; AI covers five 6-hour leads
  for one model. The log now shows a separate `START` / `DONE` for each batch
  rather than staying at `0/151` for a long aggregate AI stage. Each cycle
  finishes with a separate catalog/publish checkpoint.
- **Avoid repeated publication:** GFS and AI batch conversions publish any
  *changed* forecast stores, but defer a full catalog scan/publication until
  one finalization step per family and cycle. That finalization also revisits
  any existing case-cycle store publication ledger so an interrupted previous
  upload can be retried even if no additional GRIB lead is selected. AI
  finalization publishes only the catalogs for the requested AI model IDs.
  This is not a blanket suppression of remote publication; files are only
  advertised after successful transfer acknowledgments.
- The newest **24 valid hours** of verification/observation recovery remain
  the responsibility of the operational fresh-data lane. Re-run case recovery
  later if those hours are still needed.

Run from the established converter root, with the usual site configuration and
publication permissions:

```bash
python3 create_case.py \
  --cycles 2026111712,2026111800,2026111812,2026111900 \
  --model-sets gfs-versions,rrfs-refs,ai-models \
  --rights-confirmed --execute
```

**Restart:** terminate the previous manual case, verify it and its child
converters are no longer writing, install v1.5.104, then run the same command.
Do not remove `.lock` files or erase existing Zarr, manifests, `.published`
publication ledgers, `protected_cycles.json`, or case logs. Previously
completed work is retained and repaired only when the native source check
identifies missing required chunks. The old `CASE LOW PRIORITY: waiting on ai
... .evu_ai_operational_...` messages should not recur for a *different*
historical cycle; a genuine same-cycle writer or legacy shared writer can
still delay a stage.

One historical worker can still contend for shared filesystem bandwidth or
RZDM networking even with `nice` and `ionice`. Confirm actual real-time
source-to-Zarr and Zarr-to-RZDM latency using
`audit_operational_timeliness.py` and the usual operational logs. This release
has been tested offline; live WCOSS2/RZDM contention and end-to-end recovery
still need confirmation.

## Automatic terminal and file logs (v1.5.102)

Every `--execute` run now writes a timestamped **main log** automatically,
including the default single-stage mode. It also prints to the terminal:

```
<WORK_ROOT>/case_logs/case_<first-init>_<last-init>_<UTC-start>.log
```

The resolved path appears near the beginning as `CASE LOG: ...`. Each START,
DONE, FAIL, skip, lock/pending-lane delay and child converter output appears
in this log. The case emits a `CASE HEARTBEAT` at least every 60 seconds
while a silent child is still running, and at the stage scheduler when a
stage has not finished within that interval. For `--stage-workers > 1`,
individual child output is additionally written to `WORK_ROOT/case_stage_logs/`
while the main log records overall progress. Main logs are mode 0600;
private runtime settings and credentials are not copied into the log.

Monitor a running case without interrupting it:

```bash
ls -ltr work/case_logs/
tail -f "$(ls -t work/case_logs/case_*.log | head -1)"
```

If you stop an incomplete case, rerun the **same** `create_case.py` command.
The protected-cycle merge is idempotent and native conversion uses existing
missing-field checks and per-cycle/per-product manifests. A new run creates a
new timestamped log, while existing local and RZDM data stay in place.

This reduces interference but cannot guarantee zero shared filesystem/network
contention. A live job that tries a legacy family lock during a historical
batch may defer until its next scheduled poll. Monitor the first large
real-world case with `audit_operational_timeliness.py` and normal cron logs.
No scheduled NBM/NDFD backfill is enabled by this release.

## Validation, recovery and permanence

The case report is written under the same local `OUTPUT_ROOT`:

```
<output-root>/case_reports/case_<first-init>_<last-init>.json
```

It identifies missing/empty model Zarrs, model stores without local
catalog entries, groups of analyses observed and counts of observation
files. This is a **local inventory**, not proof that every field/hour is
scientifically complete or that RZDM playback succeeds. Inspect the
normal Viewer and the RZDM catalogs after publication. Re-run the same
case command to retry missing hours or late-arriving observations; the
whitelist merge is idempotent.

The protection file must be available to **all** real-time conversion,
cleanup and RZDM retention tasks. They must run with the same operational
file: this is what makes protected cases survive routine purges. This
release keeps existing operational cron schedules and the three-cycle
incremental catch-up limit unchanged. NBM/NDFD scheduled historical
backfill remains disabled. Manual cases yield at every bounded subprocess
boundary and leave the newest 24-hour observations to the fresh lane.

Historical recovery is limited by the actual sources' availability and
permissions. Original native NDFD snapshots and raw-GRIB-dependent tracks
may no longer be recoverable. Neither a successful subprocess nor an
unexpired Zarr alone certifies a complete case. Live WCOSS2/RZDM historical
recovery, transfer and retention after the usual expiry dates still require
operational testing.

## Separate research archives (not part of case creation)

The converter may also have independent research systems, including
`evu_cycle_archive.py`, official track archives and convective-object
research archives. They are **not used by `create_case.py`**, and their
archive-root settings are not required for Viewer case preservation.
Those existing specialized workflows were not changed by this release.


## v1.5.105 — Higher-throughput historical recovery

The case archiver defaults to **four concurrent independent stages** and **four forecast-hour workers per converter**, subject to a total configured upper bound of 32. Sounding recovery uses two hourly workers per stage and at most two independent sounding stages; at most one catalog/publication stage runs at once. Existing same-cycle Zarr and catalog locks and shared-writer protections remain enforced. The archiver keeps reduced CPU/I/O priority and modestly reduces **new stage admission** when multiple live operational forecast locks are held.

There is now a separate `WORK_ROOT/case_stage_logs/<case-run>/` file for each stage. The main automatic `WORK_ROOT/case_logs/` log records `START`, `DONE`, capped active counts, and the latest meaningful completion message from each running stage. A successful stage is **not** evidence that every requested source hour exists; always inspect the case completeness report and actual published catalogs.

For a more conservative load use `--stage-workers 2 --workers 3 --sounding-workers 1`. To use approved WCOSS2 hosts with **identical shared project and Zarr paths** and working key-based SSH, optionally add `--case-hosts host1,host2 --case-host-slots 1`. Remote workers are strictly conversion-only, with no credentials or RZDM transfers, and are disabled by default. Never pass hostnames or credentials obtained from an untrusted source.

The NBM/NDFD converter now forms 12- and 72-hour precipitation and 12-hour snow amounts only when exact native accumulation windows cover the full period. The optional AI/GEFS native WEASD/SNOD input allows the Viewer to display clearly labeled snowpack-state-change proxies where available; missing AI snowpack data remains unavailable rather than being inferred from temperature or total precipitation.


## GFS v17 historical source fallback (v1.5.106)

For case runs including `gfs-versions`, native GFS v17 forecast GRIBs are located first in:

`/lfs/h2/emc/gfstemp/emc.global/comroot/retrov17_01_realtime/gfs.YYYYMMDD/CC/products/atmos/grib2/0p25/gfs.tCCz.pres_a.0p25.fHHH.grib2`

If the matching lead is missing or zero bytes, the converter checks the existing EVS historical source:

`/lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01/gfs.YYYYMMDD/CC/products/atmos/grib2/0p25/gfs.tCCz.pres_a.0p25.fHHH.grib2`

For example, the provided archival sample is:

`/lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01/gfs.20261101/12/products/atmos/grib2/0p25/gfs.t12z.pres_a.0p25.f000.grib2`

The `--reconcile-missing` fingerprint check considers both roots; unavailable older GFS v17 GRIBs can be discovered on a resumed case run without deleting Zarr or forcing a reprocess of already good fields. The chosen input path is written to the GFS manifest and logged in the corresponding stage log. Optional companion `pres_b` profile records are read only from the selected root; the archiver does not mix forecast cycles or invent missing records. Use `--gfs-v17-archive-dir ROOT` to override the fallback path for this case without changing the realtime primary root.

**Rerun the existing case command** after stopping the prior case and its child converters. The archive does not guarantee all cycle/lead files exist; check source presence and output manifests for actual recovery. Existing protected cycles, analysis/observation windows, normal Zarr output, RZDM publication and the four-stage historical resource caps remain unchanged.


## v1.5.107 — Retire saved Viewer cases without deleting data

Preview a single or multiple **existing** protected UTC initialization(s):

```bash
python3 create_case.py --retire-cycles 2026111712,2026111800
```

After all historical case-recovery processes are finished, and **only** when you have reviewed the preview and want those cases to expire under normal retention, apply the policy change:

```bash
python3 create_case.py --retire-cycles 2026111712,2026111800 --confirm-retire
```

This operation updates **only** the existing `protected_cycles.json`, with a timestamped backup and atomic replacement. It does **not** delete local Zarr, remove RZDM files, adjust cron or touch separate research archives. Model stores still needed as references by other protected cycles remain pinned; standalone `protected_analysis` entries stay unchanged. Missing requested cases cause a failed apply rather than accidentally retiring a subset. Do not perform retirement during active case creation/recovery (the apply refuses the active-case lock).

The existing scheduled local/RZDM retention jobs are responsible for subsequently pruning ordinary Viewer fields after their age limits. Verify via `./run_rzdm_retention.sh --dry-run`; old-but-still-published data can require multiple scheduled sweeps, and a dry-run is never a deletion.

**Research storage:** durable convective-object and official low-track research archives (SQLite, original ATCF files, backups, optional cycle/front archives) remain in their configured **WCOSS2 archive roots**, not in the RZDM Viewer `/data` directory. Compact `low_tracks/*.json` remains published because the current Viewer uses it. By default the unused research `research/dashboard_summary.json` / `research/catalog.json` feed is now retained only on WCOSS2; publishing it requires explicit `CONVECTIVE_RESEARCH_FEED_PUBLISH=1`. Pre-existing RZDM `research/` files are **not** automatically removed by this upgrade; inspect before deleting them separately. No production configuration, old local data or crontab is bundled into the ZIP.


## v1.5.108 - Read-only case status and elapsed-time heartbeats

The optional `case_status.py` utility reads a saved case run's main log and
bounded portions of its completed stage logs. It does **not** start work,
change protections, read native GRIB files, or contact RZDM. A completed
`DONE` stage means its subprocess exited successfully, **not** that every
requested forecast hour or analysis exists.

```bash
# Report the latest saved case run (works after a run is stopped)
python3 case_status.py --latest

# Read only the lightweight main case log, without inspecting stage logs
python3 case_status.py --latest --no-evidence

# Save machine-readable counts for a specific older run
python3 case_status.py --log /path/to/work/case_logs/case_<run>.log --json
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
