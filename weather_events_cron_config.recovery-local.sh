#!/usr/bin/env bash
# Recovery-only weather-event configuration; source existing settings, then enforce local preview.
# Used only by the weather-event cron entry in crontab.20261202.txt.
set +u
source /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/converter_runtime_paths.sh
if [[ -r /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/weather_events_cron_config.sh ]]; then
    source /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/weather_events_cron_config.sh
else
    source /lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/weather_events_cron_config.example.sh
fi
set -u
WEATHER_EVENT_PYTHON="$PYTHON_BIN"
WEATHER_EVENT_DATA_ROOT=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/zarr
WEATHER_EVENT_WORK_DIR=/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/zarr_processing/work/weather_events
WEATHER_EVENT_PUBLISH_TARGET=''
WEATHER_EVENT_WORKERS=2
