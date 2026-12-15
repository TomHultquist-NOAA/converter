#!/usr/bin/env python3
"""Read-only source-aware plan for late-arriving HGEFS cycle conversion.

Only plans *older* cycles within the existing AI catch-up window.  A cycle is
queued only if BOTH local HGEFS input parts are nonempty and a corresponding
2-m temperature chunk is not yet present.  This avoids redundant network
checks against not-yet-arrived newer HGEFS cycles and keeps real-time AI work
independent.  The converter revalidates GRIB contents before committing data.
"""
from __future__ import annotations

import argparse
import datetime as dt
from pathlib import Path

import ai_to_zarr as ai

UTC = dt.timezone.utc


def cycle_floor(value: dt.datetime) -> dt.datetime:
    value = value.astimezone(UTC)
    return value.replace(hour=(value.hour // 6) * 6, minute=0, second=0, microsecond=0)


def source_ready(path: Path) -> bool:
    try:
        return path.is_file() and path.stat().st_size > 16
    except OSError:
        return False


def plan_late_hgefs(
    now: dt.datetime,
    output_root: Path,
    operational_lag_hours: float = 1.0,
    catchup_cycles: int = 3,
    max_cycles: int = 2,
    local_base: str | None = None,
) -> list[tuple[str, str, tuple[int, ...]]]:
    """Return newest-first [(date, cycle, ready_unconverted_leads), ...]."""
    if not (0 <= operational_lag_hours <= 12 and 1 <= catchup_cycles <= 20
            and 1 <= max_cycles <= min(catchup_cycles, 3)):
        raise ValueError('HGEFS late-priority cycles must fit the configured catch-up and a 3-cycle maximum')
    newest = cycle_floor(now - dt.timedelta(hours=operational_lag_hours))
    override = {'hgefs_mean': local_base} if local_base else None
    selected = []
    for age in range(1, min(3, catchup_cycles) + 1):
        cycle = newest - dt.timedelta(hours=6 * age)
        date, hh = cycle.strftime('%Y%m%d'), cycle.strftime('%H')
        store = output_root / f'hgefs_mean_{date}_{hh}00.zarr'
        ready_missing = []
        for forecast_hour in range(0, ai.MAX_HOUR['hgefs_mean'] + 1, 6):
            if (store / 't2m' / f'{forecast_hour}.0.0').is_file():
                continue
            parts = ai.source_local_paths('hgefs_mean', date, hh, forecast_hour, override)
            if set(parts) == {'pres', 'sfc'} and all(map(source_ready, parts.values())):
                ready_missing.append(forecast_hour)
        if ready_missing:
            selected.append((date, hh, tuple(ready_missing)))
            if len(selected) >= max_cycles:
                break
    return selected


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output-root', type=Path, required=True)
    ap.add_argument('--operational-lag-hours', type=float, default=1.0)
    ap.add_argument('--catchup-cycles', type=int, default=3)
    ap.add_argument('--max-cycles', type=int, default=2)
    ap.add_argument('--hgefs-local-base', default=None)
    ap.add_argument('--now-utc', default=None, help='Testing only: ISO timestamp with UTC offset')
    args = ap.parse_args(argv)
    now = dt.datetime.fromisoformat(args.now_utc.replace('Z', '+00:00')) if args.now_utc else dt.datetime.now(UTC)
    if now.tzinfo is None:
        ap.error('--now-utc must include timezone')
    try:
        plan = plan_late_hgefs(now, args.output_root, args.operational_lag_hours,
                               args.catchup_cycles, args.max_cycles, args.hgefs_local_base)
    except ValueError as exc:
        ap.error(str(exc))
    for date, cycle, hours in plan:
        # Stable, safely parseable stdout for the existing backfill wrapper.
        print(date, cycle, len(hours))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
