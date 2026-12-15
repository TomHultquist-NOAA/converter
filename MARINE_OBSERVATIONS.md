# GFS marine buoy observation ingest — v1.5.103

This optional observation-only ingest extends the global GFS Viewer with
marine station reports. It **does not change forecast Zarr stores, operational
model scheduling, the live case-recovery process, or installed crontabs**.

## Providers and scientific meaning

* **Synoptic** (NDBC network 286) when the existing Synoptic token is authorized
  for these data **and their redistribution**. It may provide separate primary
  swell and wind-wave properties. Not all stations/variables report them.
* **NOAA NDBC** public latest-observations feed when Synoptic is unavailable,
  as fallback or standalone. It commonly reports significant combined wave
  height, dominant period, average period, mean wave direction, sea-level
  pressure, wind, gust, temperature/dewpoint, and sea-surface temperature.
  Its `WVHT` and `DPD` are **not** separate swell or wind-sea measurements.
* A station/variable is shown only when its actual measurement timestamp is
  within the configured valid-time window (default ±30 minutes). No field is
  inferred from another and data are not carried forward across hours.

## Installation and activation

1. Overlay the converter ZIP in the existing WCOSS2 installation, **preserving**
   `converter_config.sh`, `protected_cycles.json`, site credentials, existing
   crontabs, and all live `zarr/` and `work/` data. Deploy matching Viewer
   v1.3.140 or later before enabling the producer.
2. In the existing private `converter_config.sh`, add:

   ```bash
   export MARINE_OBS_ENABLED=1
   export MARINE_OBS_SOURCE=auto
   export MARINE_OBS_PUBLISH=1
   export MARINE_OBS_LOOKBACK_HOURS=3
   export MARINE_OBS_RIGHTS_CONFIRMED=0
   ```

   This setting enables **NOAA NDBC only**, without a token. To use Synoptic,
   confirm the rights for marine measurements **and publication in the Viewer**,
   then set `MARINE_OBS_RIGHTS_CONFIRMED=1`. The existing mode-0600
   `ptype_obs_secrets.sh` must already supply `SYNOPTIC_API_TOKEN`. Do not put
   tokens in public files. Unset or unauthorized Synoptic automatically falls
   back to NOAA NDBC when `MARINE_OBS_SOURCE=auto`.
3. The existing multi-source observation cron runs the marine collector only
   in the appropriate non-backfill, non-model-only lane. No extra cron is
   needed; the operational historical case-recovery process is untouched.

## Inspect or run manually

```bash
# Read-only plan, without a provider request or file changes:
python3 marine_observations.py --dry-run --output-root ./zarr

# Real-time public NOAA NDBC snapshot; no publication:
python3 marine_observations.py --source ndbc --output-root ./zarr \
    --protected-cycles-file ./protected_cycles.json

# Explicit Synoptic historical valid UTC hour (requires authorized token):
python3 marine_observations.py --source synoptic \
    --date 20261117 --hour 12 --synoptic-rights-confirmed \
    --output-root ./zarr --protected-cycles-file ./protected_cycles.json
```

For the authorized Synoptic command, `SYNOPTIC_API_TOKEN` must be available in
that shell's environment. If publication is wanted, add `--publish`, along
with the site's normal `--publish-host` and `--publish-dir` if nondefault.
**Do not run any unverified historical source with an NDBC live snapshot**;
the collector explicitly refuses to misdate current NDBC data as historical.

## Storage and retention

* Local: `OUTPUT_ROOT/marine_observations/YYYYMMDDHH.json`
* Published: `PUBLISH_DIR/marine_observations/YYYYMMDDHH.json`
* Schema: `omd-evu-marine-observations-1` (sanitized GeoJSON; no token)
* The file is atomically replaced only on a meaningful station-data change.
  A checksummed `.published/` marker ensures an interrupted remote publication
  is retried even if local data are unchanged. Its presence records the last
  successful send, not a remote audit.
* Local and remote age-based retention reuse the supported
  `protected_cycles.json` **analysis valid-time intervals**, so a case's
  archived observation hours are protected along with associated analyses.
  The standalone collector can be invoked later for a historical hour;
  existing `create_case.py` does **not yet** automatically invoke this new
  collector for historical marine gaps.
* For historical hours older than the NDBC latest feed, the Synoptic API must
  be authorized and have the corresponding station data. Older observations
  unavailable from providers cannot be reconstructed by protection alone.

## Viewer

On the **GFS v16/v17 model set**, choose a marine wave/swell height/period
plot, or MSLP/10-m wind/gust/2-m temperature/dewpoint. Under **Data overlays**,
check **Marine observations**. Numeric markers follow the same density,
contrast, right-click styling, synchronized click popup and export policies as
METAR numeric labels. Swell and wind-wave markers only appear where the
source reports their distinct measurements. Other model sets are unchanged.

## Validation

The published package passed synthetic NDBC/Synoptic parsing, UTC matching,
unit conversion, deduplication, no-swell-substitution, publication retry,
Python and shell syntax checks. Actual Synoptic permissions, data field names,
provider coverage, WCOSS2 scheduling and RZDM playback need site validation.
