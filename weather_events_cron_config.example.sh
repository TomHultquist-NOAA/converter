# COPY to weather_events_cron_config.sh and adjust paths before enabling cron.
# This file is sourced by a trusted local shell script: do not edit with untrusted input.
WEATHER_EVENT_PYTHON=python3
WEATHER_EVENT_DATA_ROOT=/path/to/actual/zarr/data
WEATHER_EVENT_WORK_DIR=/path/to/weather_events_work
# Leave EMPTY for preview-only runs. To publish the validated feed, use exactly ONE:
# WEATHER_EVENT_PUBLISH_TARGET='local:/absolute/path/to/viewer/data/weather_events.json'
# WEATHER_EVENT_PUBLISH_TARGET='ssh:user@hostname:/absolute/path/to/viewer/data/weather_events.json'
WEATHER_EVENT_PUBLISH_TARGET=''
# Default is retrospective observed/analysis-driven case discovery over 5 days.
# The existing scheduled cron automatically uses this even with an older config.
# To run the old forecast-first scanner, set WEATHER_EVENT_MODE=forecast.
WEATHER_EVENT_MODE=observed
WEATHER_EVENT_LOOKBACK_DAYS=5
# Workers are separate processes, not threads; default uses four CPU cores.
# Recommend 2-4 while operational converters are busy; 1 = serial fallback.
# Maximum 16; each process may decompress one 128 MiB Zarr chunk.
WEATHER_EVENT_WORKERS=4
WEATHER_EVENT_MAX_CHUNK_MB=128
# 0 = scan ALL retained eligible hours on each run (processed history avoids
# rereading older successful hours); positive value limits/backlogs the run.
WEATHER_EVENT_OBSERVATION_SCENES=0
# 30 km coarse search followed by exact grid-cell peak refinement.
WEATHER_EVENT_SAMPLE_KM=30
# Evaluate up to 30 observed candidate cases for WWA before final top 15.
WEATHER_EVENT_ALERT_CANDIDATES=30
# One run can take several hours; nonblocking lock skips an overlapping cron.
WEATHER_EVENT_SCAN_TIMEOUT_HOURS=5
# Experimental archived Local Storm Reports; unavailable API is nonfatal.
WEATHER_EVENT_SKIP_LSRS=0
# Optional offline path for archived LSR CSV (normally blank):
WEATHER_EVENT_LSR_CSV=''
# The following legacy forecast settings matter ONLY in forecast mode.
# Forecast screening depth: F006..F072 at six-hour intervals (when data are available).
# This is more comprehensive than the original F012/F024/F036/F048 test scan.
# The frame cap should be >= the number of desired sampled hours.
WEATHER_EVENT_RECENT_CYCLES=1
WEATHER_EVENT_MAX_HOUR=72
WEATHER_EVENT_HOUR_STEP=6
WEATHER_EVENT_MAX_FRAMES_PER_MODEL=12
WEATHER_EVENT_MAX_EVENTS=15
WEATHER_EVENT_MAX_CYCLE_AGE_HOURS=36
# 0=collect (IEM historical/active alert context); 1=omit alert context (offline mode)
WEATHER_EVENT_SKIP_ALERTS=0
# 0=publish even with unavailable alerts (show status); 1=require every lookup to succeed
WEATHER_EVENT_STRICT_ALERTS=0
