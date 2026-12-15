#!/usr/bin/env python3
"""Bound EAGLE cycle discovery and select newest plus one rotating older cycle.

A timestamp cursor rather than a moving list index keeps progress stable when
new initializations arrive. No source network requests or data-store mutations.
"""
import argparse
import datetime as dt
from pathlib import Path
import sys
import os

UTC = dt.timezone.utc
MAX_DAYS = 31
MAX_CATCHUP = MAX_DAYS * 4


def validate(days, catchup):
    if not 1 <= days <= MAX_DAYS or not 0 <= catchup <= MAX_CATCHUP:
        raise ValueError('EAGLE days must be 1..31 and prior-cycle limit 0..124')


def stamp(row):
    return dt.datetime.strptime(' '.join(row.split()), '%Y%m%d %H').replace(tzinfo=UTC)


def remote_cycles(days, catchup, lag, now=None):
    validate(days, catchup)
    if not 0 <= lag <= 12:
        raise ValueError('EAGLE remote minimum poll lag must be 0..12 hours')
    now = now or dt.datetime.now(UTC)
    eligible = now - dt.timedelta(hours=lag)
    latest = eligible.replace(hour=eligible.hour // 6 * 6, minute=0, second=0, microsecond=0)
    cutoff = now - dt.timedelta(days=days)
    return [(latest - dt.timedelta(hours=6*k)).strftime('%Y%m%d %H')
            for k in range(catchup+1) if latest - dt.timedelta(hours=6*k) >= cutoff]


def select(rows, catchup, cursor):
    if not 0 <= catchup <= MAX_CATCHUP:
        raise ValueError('Invalid EAGLE prior-cycle limit')
    rows = sorted({stamp(r).strftime('%Y%m%d %H') for r in rows if r.strip()}, reverse=True)[:catchup+1]
    if len(rows) <= 1:
        return rows
    # Legacy index cursors are deliberately reset on first use.
    cursor = Path(cursor)
    try:
        last = stamp(cursor.read_text().strip()).strftime('%Y%m%d %H')
    except (OSError, ValueError):
        last = ''
    older = rows[1:]
    chosen = next((r for r in older if r < last), older[0])
    tmp = cursor.with_name(cursor.name + '.' + str(os.getpid()))
    try:
        tmp.write_text(chosen+'\n')
        tmp.replace(cursor)
    finally:
        if tmp.exists(): tmp.unlink()
    return [rows[0], chosen]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--days', type=int, required=True)
    p.add_argument('--catchup', type=int, required=True)
    p.add_argument('--cursor', required=True)
    p.add_argument('--lag', type=float)
    a = p.parse_args()
    try:
        validate(a.days,a.catchup)
        if a.lag is not None:
            rows = remote_cycles(a.days,a.catchup,a.lag)
        else:
            now=dt.datetime.now(UTC)
            rows = [r for r in sys.stdin if r.strip() and now-dt.timedelta(days=a.days)<=stamp(r)<=now]
        print('\n'.join(select(rows,a.catchup,a.cursor)))
    except (ValueError,OSError) as e:
        p.error(str(e))

if __name__ == '__main__': main()
