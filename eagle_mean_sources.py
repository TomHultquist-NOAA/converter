#!/usr/bin/env python3
"""Read-only discovery of retained developmental EAGLE ensemble mean cycles.
Only exact AIGEFS-style avg files under the configured developmental root.
Never looks at the operational AIGEFS tree or spread/member files.
"""
import argparse
import datetime as dt
import os
from pathlib import Path
import re
import sys

DEFAULT_ROOT = '/lfs/h2/emc/ptmp/bo.cui/com/aigefs/v1.0'
UTC = dt.timezone.utc

def discover(root, days=14, now=None):
    root = Path(root)
    now = now or dt.datetime.now(UTC)
    cutoff = now - dt.timedelta(days=days)
    if not root.is_absolute() or not root.is_dir():
        raise OSError('Developmental EAGLE mean root not accessible: ' + str(root))
    found = []
    for offset in range(days + 1):
        day = (now - dt.timedelta(days=offset)).strftime('%Y%m%d')
        for cycle in ('18','12','06','00'):
            init = dt.datetime.strptime(day+cycle,'%Y%m%d%H').replace(tzinfo=UTC)
            if not cutoff <= init <= now:
                continue
            folder = root / ('aigefs.'+day) / cycle / 'ensstat/products/atmos/grib2'
            if not folder.is_dir():
                continue
            # Require at least one nonempty native pressure/surface mean file.
            # Partial cycles are eligible; never fabricate unavailable hours.
            match = re.compile(r'aigefs\.t'+cycle+r'z\.(pres|sfc)\.avg\.f(\d{3})\.grib2$')
            for file in folder.iterdir():
                m = match.fullmatch(file.name)
                if m and int(m.group(2)) in range(0,385,6) and file.is_file() and file.stat().st_size>16:
                    found.append((day,cycle)); break
    return found

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',default=os.environ.get('AI_EAGLE_ENSEMBLE_LOCAL_BASE',DEFAULT_ROOT))
    p.add_argument('--days',type=int,default=int(os.environ.get('AI_RETENTION_DAYS','14')))
    a=p.parse_args()
    if not 1<=a.days<=31:p.error('Discovery window must be 1–31 days')
    try: cycles=discover(a.root,a.days)
    except OSError as exc:
        print(str(exc),file=sys.stderr); return 2
    if not cycles:
        print('No retained EAGLE mean cycles found under expected aigefs.YYYYMMDD/HH/ensstat/products/atmos/grib2 layout; check availability or naming.',file=sys.stderr)
        return 0
    for date,cycle in cycles: print(date,cycle)
    return 0
if __name__=='__main__':sys.exit(main())
