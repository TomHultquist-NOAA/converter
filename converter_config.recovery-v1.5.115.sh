#!/usr/bin/env bash
# OMD EVU converter v1.5.113 | recovery-safe publication configuration | 2026-12-03
# Source: current user-supplied configuration. All existing assignments retained.
# Not the original pre-failover configuration. Keep single-scheduler ownership.

# 01 | Deployment paths and source policy
# Captured runtime is maintained separately in converter_runtime_paths.sh.
# Native WCOSS2 COM files are preferred; model-specific fallback rules still apply.
export EVU_BASE_DIR=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing
export OUTPUT_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/zarr
export WORK_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/work
export EVU_WCOSS2_LOCAL_FIRST=1
export EVU_WCOSS2_COM_ROOT=/lfs/h1/ops/prod/com

# 02 | Publication and historical preservation (recovery mode)
# Keep ordinary publishers and RZDM retention disabled until catalogs, stores and protected cases are reconciled.
# The normal cron entrypoint selects the recovery-safe append-only publisher.
# NO_PUBLISH=1 continues to prevent all ordinary producer-side publication.
# The provisional protection file is not the recovered historical case policy.
export NO_PUBLISH=1
export PUBLISH_HOST=thultquist@rzdm.ncep.noaa.gov
export PUBLISH_DIR=/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data
export PUBLISH_WORKERS=4
export PROTECTED_CYCLES_FILE=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/protected_cycles.recovery-only.json
export REFS_PROB_PUBLISH=0
export NBM_PROB_PUBLISH=0
export SURFACE_WEATHER_PUBLISH=0
export PRECIP_SNOW_REPORT_PUBLISH=0
export PTYPE_OBS_PUBLISH=0
export MARINE_OBS_PUBLISH=0
export GLM_PUBLISH=0
export CONVECTIVE_RESEARCH_FEED_PUBLISH=0
export EVU_ASYNC_PUBLISH_ENABLED=0
export EVU_ASYNC_PUBLISH_FAST_WORKERS=4
export EVU_ASYNC_PUBLISH_BACKFILL_WORKERS=2
export EVU_ASYNC_PUBLISH_FAST_MAX_STORES=48
export EVU_ASYNC_PUBLISH_BACKFILL_MAX_STORES=10
export EVU_ASYNC_PUBLISH_RETRY_SECONDS=300
export EVU_ASYNC_PUBLISH_DRY_RUN=0
# Recovery publication is independent of ordinary inline/asynchronous publishing.
export EVU_RECOVERY_PUBLISH_ENABLED=1
export EVU_RECOVERY_FAST_MAX_STORES=6
export EVU_RECOVERY_BACKFILL_MAX_STORES=1
export EVU_RECOVERY_PUBLISH_DRY_RUN=0
# Licensed-provider publication remains opt-in; individual rights confirmations
# are also required. Enable only when credentials and redistribution terms are verified.
export EVU_RECOVERY_LICENSED_OBS_PUBLISH=0

# 03 | Retention, monitoring and shared GRIB cache
# Local retention values are unchanged. The shared GRIB cache is temporary, not an archive.
export RETENTION_DAYS=7
export RRFS_RETENTION_DAYS=4
export GFS_RETENTION_DAYS=8
export OBS_RETENTION_DAYS=8
export AI_RETENTION_DAYS=14
export EVU_PERF_ENABLED=1
export EVU_PERF_SAMPLE_SECONDS=5
export EVU_PERF_RETENTION_DAYS=14
export EVU_GRIB_CACHE_ENABLED=1
export EVU_GRIB_CACHE_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/work/shared_grib_cache
export EVU_GRIB_CACHE_TTL_HOURS=36
export EVU_GRIB_CACHE_MAX_GIB=4

# 04 | Regional model conversion (RRFS / REFS / HRRR)
# Three-cycle catch-up and 16 operational workers retained. Worker counts are concurrency caps.
export MODEL_SCHEDULER=incremental
export MODELS=all
export WORKERS=16
export INCREMENTAL_CYCLE_LAG_HOURS=0.25
export INCREMENTAL_CATCHUP_CYCLES=3
export INCREMENTAL_LOOKAHEAD=16
export INCREMENTAL_MISSING_RETRY_MINUTES=60
export INCREMENTAL_WORKERS=16
export INCREMENTAL_PARALLEL_STAGES=1
export EVU_REGIONAL_FAST_HOURS=0-6
export INCREMENTAL_MAX_HOUR_JOBS=0
export EVU_OPERATIONAL_REGIONAL_WORKERS=16
export EVU_OPERATIONAL_INCREMENTAL_MAX_HOUR_JOBS=160
export EVU_OPERATIONAL_MAX_REMOTE_HOUR_JOBS=12
export EVU_REGIONAL_FAST_WATCHDOG_ENABLED=1

# 05 | GFS v16 / v17
# Native 0.25-degree data; viewer computes differences on demand. Existing v17 archive fallback is unchanged.
export GFS_ENABLED=1
export GFS_MODELS=all
export GFS_LAG_HOURS=3.5
export GFS_CATCHUP_CYCLES=3
export GFS_WORKERS=2
export GFS_MAX_HOUR_JOBS=0  # Process every eligible missing lead per cycle/model
export GFS_SKIP_PROFILES=0
export GFS_RETRY_MINUTES=45
export GFS_MATERIALIZE_DIFFERENCES=0
export EVU_GFS_MAP_FIRST_ENABLED=1
export EVU_GFS_V17_RECENT_CYCLES=2
export EVU_GFS_V17_RECENT_HOURS=0-18

# 06 | AI and ensemble guidance
# Operational GEFS uses native local files; older-cycle GEFS may use S3.
# EAGLE Solo and member000 have separate scheduled lanes.
export EVU_EAGLE_DEDICATED=1
export AI_ENABLED=1
export AI_MODELS=all
export AI_LAG_HOURS=4.0
export AI_CATCHUP_CYCLES=3
export AI_SOURCE_MODE=local
export AI_GEFS_FAST_LOCAL_ONLY=1
export AI_GEFS_BACKFILL_S3_FALLBACK=1
export AI_LOCAL_WORKERS=8
export AI_REMOTE_WORKERS=3
export AI_NOMADS_FALLBACK=0
export AI_MAX_HOUR_JOBS=0  # Reconcile every eligible missing AI hour each cron (workers cap concurrency)
export AI_RETRY_MINUTES=45
export AI_EAGLE_SOLO_ENABLED=1
export AI_EAGLE_SOLO_LAG_HOURS=7.0
export AI_EAGLE_SOLO_CATCHUP_CYCLES=56
export AI_EAGLE_SOLO_MAX_HOUR_JOBS=8
export AI_EAGLE_SOLO_RETRY_MINUTES=30
export AI_EAGLE_SOLO_REMOTE_WORKERS=2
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


# 07 | NBM / NDFD deterministic guidance
# Operational lanes enabled; historical NBM/NDFD backfill stays disabled in crontab.
export NBM_NDFD_ENABLED=1
export NBM_NDFD_MAX_NBM_HOURS=12
export NBM_NDFD_MAX_NDFD_FIELDS=72
export NBM_NDFD_OPERATIONAL_RETRY_MINUTES=15
export NBM_NDFD_BACKFILL_RETRY_MINUTES=45
export NBM_NDFD_RETENTION_DAYS=4
export NBM_NDFD_NDFD_DELAY_MINUTES=120
export NBM_NDFD_NDFD_CAPTURE_WINDOW_MINUTES=90

# 08 | Native model and RAP soundings
# Standalone RAP sounding cron enabled; bounded profile work budgets retained.
export SOUNDING_PROFILES_ENABLED=1
export SOUNDING_PROFILE_MODELS=rrfs,hrrr
export SOUNDING_PROFILE_REFS_ENABLED=1
export SOUNDING_PROFILE_REFS_MEAN_ENABLED=1
export SOUNDING_PROFILE_RAP_ENABLED=1
export SOUNDING_PROFILE_RRFS_HEADSTART_HOURS=2
export SOUNDING_PROFILE_RRFS_HEADSTART_RETRY_MINUTES=15
export SOUNDING_PROFILE_MAX_HOURS=3
export SOUNDING_PROFILE_HOUR_WORKERS=4
export SOUNDING_PROFILE_GRID_STRIDE=4
export SOUNDING_PROFILE_RAP_STRIDE=1
export SOUNDING_PROFILE_RAP_LOOKBACK_HOURS=48
export SOUNDING_PROFILE_RAP_MAX_NEW_HOURS=8
export RAP_PROFILE_STANDALONE=1
export RAP_PROFILE_FAST_LAG_MINUTES=20
export RAP_PROFILE_FAST_LOOKBACK_HOURS=12
export RAP_PROFILE_FAST_MAX_NEW_HOURS=6
export RAP_PROFILE_FAST_MISSING_RETRY_HOURS=0.1
export SOUNDING_PROFILE_EARLY_HOURS=4
export SOUNDING_PROFILE_EARLY_RETRY_MINUTES=15

# 09 | Analyses and verification
# Native analysis ingestion enabled. Legacy aligned Zarr generation remains disabled.
export EVU_ROUTINE_ALIGNMENT_ENABLED=0
export EVU_FRESH_VERIFY_LOOKBACK_HOURS=8
export EVU_FRESH_ALIGNED_MAX_NEW_HOURS=8
export VERIFY_ENABLED=1
export VERIFY_LOOKBACK_HOURS=20
export MRMS_STRIDE=1
export MRMS_AGL_ENABLED=1
export MRMS_AGL_MAX_NEW_HOURS=1
export MRMS_AGL_RETRY_MINUTES=30
export ALIGNED_ENABLED=0
export ALIGNED_WORKERS=4
export ALIGNED_MAX_NEW_HOURS=16

# 10 | Observations and reports
# Existing enabled switches and rights confirmations preserved. Actual API access requires a valid private mode-0600 ptype_obs_secrets.sh.
# Do not put credentials in this file; redistribution remains disabled during recovery.
export HOURLY_PARALLEL_REPORTS=1
export COCORAHS_ENABLED=1
export COCORAHS_LOOKBACK_DAYS=3
export AWC_METAR_ENABLED=0     # Legacy switch ignored unless METAR_AMOUNT_SOURCE=awc
export METAR_AMOUNT_SOURCE=synoptic  # Prefer API; never schedule AWC CSV implicitly
export METAR_PRECIP_ENABLED=1
export METAR_PRECIP_LOOKBACK_HOURS=6
export METAR_PRECIP_RIGHTS_CONFIRMED=1
export MARINE_OBS_ENABLED=1
export MARINE_OBS_SOURCE=auto
export MARINE_OBS_LOOKBACK_HOURS=3
export MARINE_OBS_RIGHTS_CONFIRMED=1   # Set 1 ONLY with authorized Synoptic redistribution
export PTYPE_OBS_ENABLED=1
export PTYPE_OBS_LOOKBACK_HOURS=6
export PTYPE_OBS_RIGHTS_CONFIRMED=1
export SPC_LSR_ENABLED=1
export SPC_LSR_LOOKBACK_DAYS=3
export GLM_ENABLED=1
export GLM_LOOKBACK_HOURS=3       # Recent completed hours revisited by hourly cron
export GLM_WORKERS=4              # Concurrent HTTP downloads (any positive integer); NetCDF parsing is serialized
export GLM_CASE_ENABLED=0         # Set to 1 to backfill GLM for historical create_case runs

# 11 | Operational priority and concurrent backfill
# Paired fast/full cron lanes retained; newest cycles take priority.
export EVU_PRIORITY_FAST_ENABLED=1
export EVU_PRIORITY_ROTATING_CATCHUP=1
export EVU_GFS_FAST_HOURS=0-6
export EVU_GFS_OPERATIONAL_LAG_HOURS=0.5
export EVU_AI_FAST_HOURS=0-12
export EVU_AI_OPERATIONAL_LAG_HOURS=1.0
export EVU_RECENT_BACKFILL_ENABLED=1
export EVU_PRIORITY_REQUEST_TTL_SECONDS=1800
export EVU_CONCURRENT_LANES=1  # requires existing paired fast/full cron lanes
export EVU_BACKFILL_MAX_HOUR_JOBS=0
export EVU_BACKFILL_REGIONAL_WORKERS=8
export EVU_BACKFILL_GFS_WORKERS=2
export EVU_BACKFILL_AI_LOCAL_WORKERS=4
export EVU_BACKFILL_AI_REMOTE_WORKERS=2
export EVU_BACKFILL_ALIGNED_WORKERS=2
export EVU_BACKFILL_NICE=10

# 12 | Historical case work budgets
# Historical cases yield at safe stages to operational work.
export CASE_WORKERS=4
export CASE_STAGE_WORKERS=4
export CASE_SOUNDING_WORKERS=2
export CASE_ALIGNED_WORKERS=1
export CASE_PUBLISH_WORKERS=1
export EVU_CASE_NICE=15
export EVU_CASE_POLL_SECONDS=12
export EVU_CASE_YIELD_ENABLED=1  # historical cases yield at safe stages to newer operational cron jobs
export EVU_CASE_YIELD_COOLDOWN_SECONDS=600
export CASE_PROFILE_STAGE_LIMIT=2
export CASE_PUBLISH_STAGE_LIMIT=1

# 13 | Surface weather and research archives
# Surface weather is generated locally by its dedicated cron. Research archives remain outside Zarr retention.
export SURFACE_WEATHER_ENABLED=1
export FRONT_REFERENCE_ARCHIVE_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/front_reference_research_archive
export CONVECTIVE_RESEARCH_ENABLED=1
CONVECTIVE_RESEARCH_MAX_NEW_HOURS=64
export CONVECTIVE_RESEARCH_SCHEDULER=dedicated  # requires the already-installed hourly research cron
export CONVECTIVE_RESEARCH_ARCHIVE_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/convective_research_archive
export CONVECTIVE_RESEARCH_BACKUP_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/convective_research_backup
export FRONT_REFERENCE_ENABLED=1

# 14 | Official GFDL gettrk v2026.01
# Installed executable and isolated runtime preflight passed. Keep the tested NetCDF SONAME directory.
# Original ATCF and research records are retained outside Zarr retention.
export OFFICIAL_GETTRK_ENABLED=1
export OFFICIAL_TRACK_WORKERS=2           # Independent model/cycle workers, NOT MPI ranks
export OFFICIAL_TRACK_MAX_CYCLES=8        # One short newest-first batch; avoid blocking upcoming cycles
export OFFICIAL_TRACK_TIMEOUT_SECONDS=10800
export OFFICIAL_TRACK_LOG_RETENTION_DAYS=7
export OFFICIAL_TRACK_ORPHAN_WORK_DAYS=7
export OFFICIAL_TRACK_CRON_CAPTURE_MAX_MIB=8
export OFFICIAL_TRACK_STALE_HOURS=12      # Archive native-resolution tail after inputs idle; avoid per-hour reruns
export OFFICIAL_TRACK_ALLOW_REMOTE=1     # Partial GRIB2 ranges from public S3 for nonlocal inputs
export OFFICIAL_GETTRK_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/gettrk_test/GFDL-VortexTracker
export OFFICIAL_GETTRK_NETCDF_LIB_DIR=/apps/prod/hpc-stack/intel-19.1.3.304/cray-mpich-8.1.4/netcdf/4.7.4/lib
export OFFICIAL_TRACK_ARCHIVE_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/low_track_research_archive/official_gettrk
export OFFICIAL_TRACK_BACKUP_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/low_track_research_backup/official_gettrk
