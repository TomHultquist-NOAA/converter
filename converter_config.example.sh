#!/usr/bin/env bash
# OMD EVU Converter v1.5.47 — SAMPLE TEMPLATE only; not the uploaded live config.
# This is a starting template for converter_config.sh. Preserve all
# existing site-specific settings and private credentials when merging it.
# Worker values are concurrency caps, not strict CPU or memory quotas.
# Workflows can run on multiple independent compute hosts; tune throughput from
# measured host-specific CPU/RSS/I/O, never a fixed percentage of one node.

# Performance monitoring is opt-in and OFF in this example.
# Official gettrk uses the same EVU_PERF_ENABLED switch and performance directory.
# To collect comprehensive regional/GFS/AI/verification reports, set to 1.
# Normal processing/error cron logs remain enabled regardless.
# See PERFORMANCE_MONITORING.md for details and cleanup of legacy reports.
export EVU_PERF_ENABLED=0
export EVU_PERF_SAMPLE_SECONDS=5
export EVU_PERF_RETENTION_DAYS=14
# Optional override: export EVU_PERF_LOG_DIR=/path/to/performance/logs

# If gettrk.x was compiled with libnetcdf.so.18 but tracker wcoss2.sh
# cannot load it after `module reset`, set this to the directory that actually
# contains the shared library (NOT a symlink to a different SONAME).
# Tested WCOSS2 gettrk.x runtime from the successful November 2026 installation.
# Verify that this directory contains the genuine libnetcdf.so.18 on your hosts.
# For this project it was: OFFICIAL_GETTRK_NETCDF_LIB_DIR=/apps/prod/hpc-stack/intel-19.1.3.304/cray-mpich-8.1.4/netcdf/4.7.4/lib
# Set explicitly only after confirming the exact library on the deployment host.

# WCOSS2 local-first operational files: v1.5.42 general sources; v1.5.43
# REFS individual members in /rrfs/v*/rrfsens.YYYYMMDD/CC/m00#/.
# These are source switches, NOT cron schedule changes. The converter still
# validates GRIB fields/grids and uses its existing remote source if absent.
# Use 0 for emergency remote-only rollback, never remove the existing cron lanes.
export EVU_WCOSS2_LOCAL_FIRST=1
export EVU_WCOSS2_COM_ROOT=/lfs/h1/ops/prod/com

# NBM/NDFD independent operational and historical lanes (existing crontab).
# The v1.5.44 review template accidentally omitted this enablement block;
# disabled NBM/NDFD wrappers exit cleanly without processing data.
export NBM_NDFD_ENABLED=1
# Moderate initial throughput trial versus 4/24: use telemetry to tune further.
export NBM_NDFD_MAX_NBM_HOURS=12
export NBM_NDFD_MAX_NDFD_FIELDS=72
export NBM_NDFD_OPERATIONAL_RETRY_MINUTES=15
export NBM_NDFD_BACKFILL_RETRY_MINUTES=45
export NBM_NDFD_RETENTION_DAYS=4

# Shared temporary compressed GRIB2 message cache (regional, GFSv16, remote
# AI/GEFS/EAGLE and official gettrk). It is NOT the permanent research archive.
# Message files are SHA-256 checked on read and removed by TTL/size-cap GC.
# Sources already local on WCOSS2 are read directly without copying to cache.
export EVU_GRIB_CACHE_ENABLED=1
export EVU_GRIB_CACHE_ROOT="${EVU_BASE_DIR:-$HOME/zarr_processing}/work/shared_grib_cache"
export EVU_GRIB_CACHE_TTL_HOURS=36
export EVU_GRIB_CACHE_MAX_GIB=4

# Scheduling and common retention/publication policy
export MODEL_SCHEDULER=incremental
export MODELS=all
# Legacy fallback: if a group-specific value is unset it uses RETENTION_DAYS.
export RETENTION_DAYS=7
export RRFS_RETENTION_DAYS=4      # RRFS, REFS, HRRR + their sounding profiles
export GFS_RETENTION_DAYS=8       # GFSv16/v17 + their sounding profiles; AI reference exception applies
export OBS_RETENTION_DAYS=8       # RAP, MRMS, Stage IV, NOHRSC, GLM, reports; CCPA AI exception applies
export NO_PUBLISH=1              # Safe local-only starting point; authorize publication explicitly
# Optional site-specific values can also be centralized here:
# export PUBLISH_HOST=user@web-server
# export PUBLISH_DIR=/path/to/web/data
# export PROTECTED_CYCLES_FILE=/path/to/protected_cycles.json
# export OUTPUT_ROOT=/path/to/zarr
# export WORK_ROOT=/path/to/work
# export PTYPE_OBS_SECRETS_FILE=/path/to/ptype_obs_secrets.sh

# Forecast-model cron
# Begin polling new operational RRFS/REFS cycles 15 minutes after initialization.
# Source-file availability still controls which forecast hours can be processed.
export INCREMENTAL_CYCLE_LAG_HOURS=0.25
export INCREMENTAL_CATCHUP_CYCLES=3  # 0..20; 4 is supported (latest plus 4 preceding cycles)
# Full forecast-hour horizon is checked by cron; LOOKAHEAD affects manual incremental runs without --reconcile-full-horizon.
export INCREMENTAL_LOOKAHEAD=16
# Full-pass forecast-hour budget is set in the priority scheduling block below.
export INCREMENTAL_MISSING_RETRY_MINUTES=60
export INCREMENTAL_WORKERS=16
export INCREMENTAL_PARALLEL_STAGES=1

# GFS v16/v17 native 0.25-degree forecast conversion (optional separate cron).
# Set GFS_ENABLED=0 to disable without affecting RRFS/REFS/HRRR jobs.
export GFS_ENABLED=1
export GFS_MODELS=all
export GFS_LAG_HOURS=3.5
export GFS_CATCHUP_CYCLES=3
export GFS_WORKERS=2
export GFS_MAX_HOUR_JOBS=0  # Process every eligible missing lead per cycle/model
# Native-grid GFS sounding profiles are automatic by default.
export GFS_SKIP_PROFILES=0
export GFS_RETRY_MINUTES=45
# Default: viewer computes GFS differences on demand; converter safely purges old redundant difference stores.
# Set to 1 only if separate precomputed GFS comparison Zarrs are explicitly wanted.
export GFS_MATERIALIZE_DIFFERENCES=0
# Optional local v17 root override: GFS_V17_BASE_DIR=/path/to/realtime
# GFS v17 automatically falls back to this native historical archive if an
# individual real-time pres_a GRIB is absent or empty. This is the DEFAULT;
# no configuration change is required for this exact WCOSS2 archive location.
# To customize the fallback, set/export in the runtime environment:
# export GFS_V17_ARCHIVE_DIR=/lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01
# The GFS cron uses GFS_RETENTION_DAYS, protected-cycle JSON, and
# publication destinations as the other forecast jobs. No analysis/obs ingest.

# Native sounding profiles in the incremental cron
export SOUNDING_PROFILES_ENABLED=1
export SOUNDING_PROFILE_MODELS=rrfs,hrrr
export SOUNDING_PROFILE_REFS_ENABLED=1
export SOUNDING_PROFILE_REFS_MEAN_ENABLED=1
export SOUNDING_PROFILE_RAP_ENABLED=1
# Native RRFS pressure soundings are allowed to start on F000/F001 before
# the regular map conversion finishes; only on the newest cycle. Keep the
# small limit to avoid competing with forecast processing.
export SOUNDING_PROFILE_RRFS_HEADSTART_HOURS=2
export SOUNDING_PROFILE_RRFS_HEADSTART_RETRY_MINUTES=15
export SOUNDING_PROFILE_MAX_HOURS=3
export SOUNDING_PROFILE_HOUR_WORKERS=4
export SOUNDING_PROFILE_GRID_STRIDE=4
export SOUNDING_PROFILE_RAP_STRIDE=1
# RAP hourly native sounding gap recovery (independent of the map catalog).
# Limits are work budgets; larger ranges do not re-decode healthy hours.
export SOUNDING_PROFILE_RAP_LOOKBACK_HOURS=48
export SOUNDING_PROFILE_RAP_MAX_NEW_HOURS=8

# Native and aligned hourly analysis cron
export VERIFY_ENABLED=1
export VERIFY_LOOKBACK_HOURS=20
export MRMS_STRIDE=1
# New terrain-relative MRMS REFD: bounded acquisition of MSL CAPPI levels.
export MRMS_AGL_ENABLED=1
export MRMS_AGL_MAX_NEW_HOURS=1
# Retry an unavailable CAPPI hour after 30 min; meanwhile attempt other hours.
export MRMS_AGL_RETRY_MINUTES=30
# Routine aligned Zarr generation is no longer required by viewer v1.3.52.
# Both switches must be 1 to restore legacy aligned publishing in cron.
export ALIGNED_ENABLED=0
export EVU_ROUTINE_ALIGNMENT_ENABLED=0
export ALIGNED_WORKERS=4
export ALIGNED_MAX_NEW_HOURS=16

# Observations and storm reports. Keep non-secret switches here so both cron
# wrappers use this one file. API tokens remain in ptype_obs_secrets.sh.
# Quantitative precipitation and new-snow observation overlays
export COCORAHS_ENABLED=1
export COCORAHS_LOOKBACK_DAYS=3
export AWC_METAR_ENABLED=0     # Legacy switch ignored unless METAR_AMOUNT_SOURCE=awc
export METAR_AMOUNT_SOURCE=synoptic  # Prefer API; never schedule AWC CSV implicitly
export PRECIP_SNOW_REPORT_PUBLISH=1
# Synoptic token required; never enable/publicly publish without approved terms.
export METAR_PRECIP_ENABLED=1     # Requires mode-600 token file and approved access
export METAR_PRECIP_LOOKBACK_HOURS=6
export METAR_PRECIP_RIGHTS_CONFIRMED=0
# Synoptic nearest-time output includes METAR present weather, aviation fields,
# and numeric surface elements (T, Td, RH, wind vector, and sea-level pressure).
# These remain subject to the existing publication rights confirmation below.
# NOAA NDBC marine observations for the global GFS wave and surface plots.
# Enable only after deploying the companion Viewer with marine overlays.
# Default OFF to avoid altering an existing operational cron deployment.
export MARINE_OBS_ENABLED=0
export MARINE_OBS_SOURCE=auto     # Synoptic (if authorized), NOAA NDBC fallback
export MARINE_OBS_PUBLISH=1
export MARINE_OBS_LOOKBACK_HOURS=3
export MARINE_OBS_RIGHTS_CONFIRMED=0   # Set 1 ONLY with authorized Synoptic redistribution

export PTYPE_OBS_ENABLED=1
export PTYPE_OBS_LOOKBACK_HOURS=6
export PTYPE_OBS_PUBLISH=1
export PTYPE_OBS_RIGHTS_CONFIRMED=0
export SPC_LSR_ENABLED=1
export SPC_LSR_LOOKBACK_DAYS=3
export HOURLY_PARALLEL_REPORTS=1

# GOES GLM lightning (netCDF4 is the only required NetCDF reader)
export GLM_ENABLED=1
export GLM_LOOKBACK_HOURS=3       # Recent completed hours revisited by hourly cron
export GLM_WORKERS=4              # Concurrent HTTP downloads (any positive integer); NetCDF parsing is serialized
export GLM_PUBLISH=1              # NO_PUBLISH=1 still overrides this
# GLM retention follows OBS_RETENTION_DAYS above; no separate GLM retention value.
export GLM_CASE_ENABLED=0         # Set to 1 to backfill GLM for historical create_case runs

# SCP/SSH publication; per-process transfer pool, not an extra CPU worker pool
export PUBLISH_WORKERS=4

# Legacy model schedule fallback if MODEL_SCHEDULER is changed
export WORKERS=16

# Historical case recovery is BELOW real-time work. It never inherits
# operational worker pools, and old CASE_* values larger than these safety
# defaults are capped at runtime. Use explicit create_case.py CLI worker
# flags only when running on an isolated, intentionally dedicated host.
export CASE_WORKERS=2
export CASE_STAGE_WORKERS=1
export CASE_SOUNDING_WORKERS=1
export CASE_ALIGNED_WORKERS=1
export CASE_PUBLISH_WORKERS=1
export EVU_CASE_NICE=15
export EVU_CASE_POLL_SECONDS=12

# These values limit a single historical invocation; separate production
# operational cron jobs retain their existing worker/catchup settings.
# No global case-vs-cron writer lock is acquired. The historical job waits
# when real-time operational locks are active and briefly takes the existing
# family lock for a small REFS/NBM or verification batch only.

# Synoptic/mPING API credentials remain in the separate, mode-0600
# ptype_obs_secrets.sh file. Put non-secret PTYPE_OBS_* switches in this file.

# AIGFS / AIGEFS mean / HGEFS mean / GEFS mean (independent 30-minute poll)
# Forecasts are 6-hourly; HGEFS ends F240, the other three up to F384.
# Source availability controls actual work; tune lag from operational inventories and logs.
export AI_ENABLED=1
export AI_MODELS=all
export AI_LAG_HOURS=4.0
export AI_CATCHUP_CYCLES=3
# v1.5.87: the EXISTING AI backfill cron additionally prioritizes source-ready
# HGEFS hours from late-arriving preceding cycles.  No new cron entry needed.
# The newest AI fast lane remains independent; this uses no more than the
# configured AI_CATCHUP_CYCLES (currently 3) and at most two older cycles/poll.
# export AI_HGEFS_LATE_PRIORITY_ENABLED=1       # default 1, 0 for rollback
# export AI_HGEFS_LATE_MAX_CYCLES=2             # default 2, max 3
# export AI_HGEFS_LATE_MAX_HOUR_JOBS=18        # default 18 per cycle
# export AI_HGEFS_LATE_LOCAL_WORKERS=8         # default 8, separate from backfill workers
# AIGFS/AIGEFS/HGEFS and GEFS now prefer local WCOSS2 files. For GEFS,
# pgrb2ap5 (0.5 degree) and pgrb2sp25 (0.25 degree surface) retain exact
# current field/grid selectors. Older-cycle backfill uses S3 fallback
# independently of AI_NOMADS_FALLBACK, which governs non-GEFS AI.
# Do NOT point either GEFS stream to pgrb22p5 or another grid by filename.
export AI_SOURCE_MODE=local
export AI_GEFS_FAST_LOCAL_ONLY=1
export AI_GEFS_BACKFILL_S3_FALLBACK=1
export AI_LOCAL_WORKERS=8
export AI_REMOTE_WORKERS=3
export AI_NOMADS_FALLBACK=0
# Optional local source root overrides (normally unnecessary):
# export AI_AIGFS_LOCAL_BASE=/lfs/h1/ops/prod/com/aigfs/v1.1
# export AI_AIGEFS_LOCAL_BASE=/lfs/h1/ops/prod/com/aigefs/v1.0
# export AI_HGEFS_LOCAL_BASE=/lfs/h1/ops/prod/com/hgefs/v1.0
# GEFS uses auto-discovered production v12.* roots by default. No override
# is needed for /gefs/v12.3/gefs.YYYYMMDD/CC/atmos/ subdirectories.
# The operational GEFS lane is LOCAL ONLY: do not make S3 HEAD/downloads
# for forecast hours that are not in COM yet. Revisit next scheduled poll.
# Older-cycle backfill may still use S3 for missing or unreadable local files.
# These options apply only to GEFS mean; other AI models are unchanged.
# export AI_GEFS_LOCAL_BASE=/lfs/h1/ops/prod/com/gefs/v12.3
export AI_MAX_HOUR_JOBS=0  # Reconcile every eligible missing AI hour each cron (workers cap concurrency)
export AI_RETRY_MINUTES=45
export AI_RETENTION_DAYS=14
# Independent experimental EAGLE Solo / developmental AIGFS from NOAA NODD S3.
# Enable in existing AI cron; operational AIGFS/AIGEFS/HGEFS stay on local WCOSS2.
export AI_EAGLE_SOLO_ENABLED=1
export AI_EAGLE_SOLO_LAG_HOURS=7.0
export AI_EAGLE_SOLO_CATCHUP_CYCLES=56
export AI_EAGLE_SOLO_MAX_HOUR_JOBS=8
export AI_EAGLE_SOLO_RETRY_MINUTES=30
export AI_EAGLE_SOLO_REMOTE_WORKERS=2
# export AI_EAGLE_SOLO_BASE=https://noaa-nws-graphcastgfs-pds.s3.amazonaws.com
# Temporary HEAGLE panel replacement: EAGLE ensemble member 000, remotely
# sourced from NOAA GraphCastGFS S3. Defaults below are conservative.
export AI_EAGLE_MEMBER000_ENABLED=1
export AI_EAGLE_MEMBER000_LAG_HOURS=4.0
export AI_EAGLE_MEMBER000_CATCHUP_CYCLES=56
export AI_EAGLE_MEMBER000_MAX_HOUR_JOBS=8
export AI_EAGLE_MEMBER000_RETRY_MINUTES=30
export AI_EAGLE_MEMBER000_REMOTE_WORKERS=2

# Delayed EAGLE Ensemble Mean: separate local developmental source (not operational AIGEFS).
export AI_EAGLE_ENSEMBLE_ENABLED=1
export AI_EAGLE_ENSEMBLE_LOCAL_BASE=/lfs/h2/emc/ptmp/bo.cui/com/aigefs/v1.0
export AI_EAGLE_ENSEMBLE_CATCHUP_CYCLES=56
export AI_EAGLE_ENSEMBLE_MAX_HOUR_JOBS=8
export AI_EAGLE_ENSEMBLE_LOCAL_WORKERS=2
export AI_EAGLE_ENSEMBLE_RETRY_MINUTES=30

# export AI_EAGLE_MEMBER000_BASE=https://noaa-nws-graphcastgfs-pds.s3.amazonaws.com
# Optional remote endpoint overrides: AI_AIGFS_BASE, AI_AIGEFS_BASE, AI_HGEFS_BASE, AI_GEFS_BASE

# Legacy independently computed Zarr MSLP low tracks are RETIRED.
# There is no automatic legacy detector in any converter cron. Do not enable
# old LOW_TRACKS_ENABLED/LOW_TRACK_MAX_NEW_HOURS flags; they are ignored.
# Existing legacy archive records are preserved for scientific provenance.
# LOW_TRACK_ARCHIVE_ROOT=/path/to/existing/legacy_low_track_research_archive

# Persistent, compact convective-object research archive (v1.4.66).
# Built from already processed native Zarr refc/MXUPHL and MRMS fields.
# Store this OUTSIDE Zarr retention; back it up regularly.
CONVECTIVE_RESEARCH_ENABLED=1
CONVECTIVE_RESEARCH_MAX_NEW_HOURS=64
# Durable research databases and backups stay on WCOSS2; do not publish unused
# dashboard_summary/catalog research JSON to RZDM unless a future Viewer needs it.
export CONVECTIVE_RESEARCH_FEED_PUBLISH=0
# Default inline protects installations that have not added the dedicated cron.
# Switch to dedicated ONLY after installing the new hourly research cron entry.
# The dedicated job uses the same backed-up research database and its own lock;
# it does not block forecast model writers while scanning/archiving Zarr.
export CONVECTIVE_RESEARCH_SCHEDULER=dedicated  # requires the already-installed hourly research cron
# CONVECTIVE_RESEARCH_ARCHIVE_ROOT=/path/to/backed-up/convective_research_archive
# Optional second copy of compact feeds to the Dashboard's SAME-ORIGIN data root.
# Leave unset until destination and permissions are confirmed.
# RESEARCH_DASHBOARD_HOST=dashboard_user@dashboard_host
# RESEARCH_DASHBOARD_DIR=/path/to/dashboard/data

# Official NCEP/GFDL gettrk v2026.01 (independent serial jobs in parallel).
# Keep OFFICIAL_GETTRK_ENABLED=1 only if compiled gettrk is installed and tested.
export OFFICIAL_GETTRK_ENABLED=1
# Set your actual installed NOAA/GFDL tracker path in private config.
# export OFFICIAL_GETTRK_ROOT=/absolute/path/to/GFDL-VortexTracker
export OFFICIAL_TRACK_WORKERS=2           # Independent model/cycle workers, NOT MPI ranks
export OFFICIAL_TRACK_MAX_CYCLES=8        # One short newest-first batch; avoid blocking upcoming cycles
export OFFICIAL_TRACK_TIMEOUT_SECONDS=10800
# Tracker diagnostic logs are not research data. Purge logs and abandoned
# temporary runs after 7 days; keep original ATCF/SQLite/metadata forever.
export OFFICIAL_TRACK_LOG_RETENTION_DAYS=7
export OFFICIAL_TRACK_ORPHAN_WORK_DAYS=7
export OFFICIAL_TRACK_CRON_CAPTURE_MAX_MIB=8
export OFFICIAL_TRACK_STALE_HOURS=12      # Archive native-resolution tail after inputs idle; avoid per-hour reruns
export OFFICIAL_TRACK_ALLOW_REMOTE=1     # Partial GRIB2 ranges from public S3 for nonlocal inputs
# Independent of 4–7-day Zarr retention. Distinct non-nested archive and
# backup directories may share the WCOSS2 filesystem if site backups cover both.
# export OFFICIAL_TRACK_ARCHIVE_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/low_track_research_archive/official_gettrk
# export OFFICIAL_TRACK_BACKUP_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/low_track_research_backup/official_gettrk
# export OFFICIAL_TRACK_WORK_ROOT=/scratch/official_gettrk
# Optional when GFSv16 GRIB2 is locally available; otherwise public GFS S3 is used:
# export OFFICIAL_GFS_V16_LOCAL_TEMPLATE='/path/gfs.{date}/{cycle}/atmos/gfs.t{cycle}z.pgrb2.0p25.f{hh}'
# Existing AI_EAGLE_SOLO_BASE and AI_*_LOCAL_BASE overrides are respected.

# Surface weather is scheduled by its OWN cron entry starting with v1.4.85.
# See SURFACE_WEATHER_DEPLOY.md; do not call it from model/GFS/AI cron wrappers.
# Existing settings SURFACE_WEATHER_* in converter_config.sh remain unchanged.
# Optional 5-minute-job wall time budget, checked between forecast hours:
# export SURFACE_WEATHER_MAX_RUNTIME_SECONDS=240

# Experimental synoptic surface-weather analyzer (standalone cron):
# Uncomment to test a 360,000-point sampled-grid budget. The independent
# ~35-km minimum synoptic grid spacing still applies and may be more limiting.
# Keep the active site config value rather than replacing it with this example.
# export SURFACE_WEATHER_MAX_POINTS=360000

# -----------------------------------------------------------------------------
# Current-cycle-first publication: F000-F006 for regional/GFS and F000-F012
# for AI, followed by full-horizon reconciliation of the newest cycle.
# -----------------------------------------------------------------------------
export EVU_PRIORITY_FAST_ENABLED=1
export EVU_PRIORITY_ROTATING_CATCHUP=1
export EVU_REGIONAL_FAST_HOURS=0-6
export EVU_GFS_FAST_HOURS=0-6
# Fast operational polling checks new cycle IDs sooner. Concurrent backfill shares this clock by default.
export EVU_GFS_OPERATIONAL_LAG_HOURS=0.5
export EVU_AI_FAST_HOURS=0-12
export EVU_AI_OPERATIONAL_LAG_HOURS=1.0
# Completion-aware recent backfill, default on; same existing catch-up count.
export EVU_RECENT_BACKFILL_ENABLED=1
# Map-first for large local GFS backlogs; no change to decode worker counts.
export EVU_GFS_MAP_FIRST_ENABLED=1
# Optional override; default 24 with inline publication / 36 with async.
# export EVU_GFS_OPERATIONAL_MAP_BUDGET=24
# Legacy task ceilings are bypassed in concurrent-lane mode (0 = no limit).
export INCREMENTAL_MAX_HOUR_JOBS=0

# Optional additional priority-request servicing between bounded case stages.
export EVU_CASE_YIELD_ENABLED=1  # historical cases yield at safe stages to newer operational cron jobs
export EVU_CASE_YIELD_COOLDOWN_SECONDS=600
export EVU_PRIORITY_REQUEST_TTL_SECONDS=1800
export EVU_FRESH_ALIGNED_MAX_NEW_HOURS=8

# v1.5.14+: independent operational and historical/backfill processing lanes.
# This template reflects the established paired fast/full cron deployment.
# If migrating a NEW host, confirm both schedules before using this value.
# Newest-cycle operations have full forecast horizons, bounded task batches,
# and per-family/cycle Zarr ownership locks; background reconciliation runs
# simultaneously with separate workers and lower CPU scheduling priority.
export EVU_CONCURRENT_LANES=1  # requires existing paired fast/full cron lanes
export EVU_BACKFILL_MAX_HOUR_JOBS=0
export EVU_BACKFILL_REGIONAL_WORKERS=8
export EVU_BACKFILL_GFS_WORKERS=2
export EVU_BACKFILL_AI_LOCAL_WORKERS=4
export EVU_BACKFILL_AI_REMOTE_WORKERS=2
export EVU_BACKFILL_ALIGNED_WORKERS=2
export EVU_BACKFILL_NICE=10
# Fresh analysis/observation valid-time partition (3..24 h).
export EVU_FRESH_VERIFY_LOOKBACK_HOURS=8

# Optional dedicated model publication (disabled until cron entries are installed).
# See CRONTAB_v1.5.47_CHANGES.md. Keep both processing lanes and observations.
export EVU_ASYNC_PUBLISH_ENABLED=0
export EVU_ASYNC_PUBLISH_FAST_WORKERS=2
export EVU_ASYNC_PUBLISH_BACKFILL_WORKERS=1
export EVU_ASYNC_PUBLISH_FAST_MAX_STORES=48
export EVU_ASYNC_PUBLISH_BACKFILL_MAX_STORES=10
export EVU_ASYNC_PUBLISH_RETRY_SECONDS=300
export EVU_ASYNC_PUBLISH_DRY_RUN=0

# v1.5.49 NBM/NDFD paired operational cycles (01/07/13/19 + 2h NDFD capture)
# export NBM_NDFD_NDFD_DELAY_MINUTES=110
# export NBM_NDFD_NDFD_CAPTURE_WINDOW_MINUTES=90

# v1.5.55: recent late GFSv17 operational run recovery (prior 2 cycles).
export EVU_GFS_V17_RECENT_CYCLES=2
export EVU_GFS_V17_RECENT_HOURS=0-18

# v1.5.86: independently schedule RAP F000 soundings (opt in after adding
# CRONTAB_RAP_PROFILE_v1.5.86.txt on ONE host); leave off otherwise.
export RAP_PROFILE_STANDALONE=0
export RAP_PROFILE_FAST_LAG_MINUTES=20
export RAP_PROFILE_FAST_LOOKBACK_HOURS=12
export RAP_PROFILE_FAST_MAX_NEW_HOURS=6
export RAP_PROFILE_FAST_MISSING_RETRY_HOURS=0.1

# Optional historical-only recovery caps (do not change operational cron pools):
# CASE_WORKERS=4
# CASE_STAGE_WORKERS=4
# CASE_SOUNDING_WORKERS=2
# CASE_PROFILE_STAGE_LIMIT=2
# CASE_PUBLISH_STAGE_LIMIT=1
# CASE_ADAPTIVE_THROTTLE=1
# Optional preapproved shared-filesystem SSH hosts (blank = local only):
# CASE_REMOTE_HOSTS=
# CASE_HOST_SLOTS=1

# v1.5.112: special failover recovery publication (normal deployments leave OFF).
export EVU_RECOVERY_PUBLISH_ENABLED=0
export EVU_RECOVERY_FAST_MAX_STORES=6
export EVU_RECOVERY_BACKFILL_MAX_STORES=1
export EVU_RECOVERY_PUBLISH_DRY_RUN=0
export EVU_RECOVERY_LICENSED_OBS_PUBLISH=0
