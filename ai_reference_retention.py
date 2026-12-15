#!/usr/bin/env python3
"""Rolling AI verifying-reference window, separate from permanent saved cases.
GFSv16 F000 shares forecast stores: retain whole existing stores until a safe
compaction workflow is available. Never extend GFSv17, profiles or differences.
"""
import datetime as dt
import os
import re

UTC=dt.timezone.utc
CCPA_PRODUCTS=frozenset(('ccpa_1h','ccpa_3h','ccpa_6h','gfs_ccpa_1h','gfs_ccpa_3h','gfs_ccpa_6h'))

def days():
    value=int(os.environ.get('AI_RETENTION_DAYS','14'))
    if not 1<=value<=366:raise ValueError('AI_RETENTION_DAYS must be 1..366')
    return value

def cutoff(now=None):
    return (now or dt.datetime.now(UTC))-dt.timedelta(days=days())

def retain_gfs_v16(name,now=None):
    m=re.fullmatch(r'gfs_v16_(\d{8})_(00|06|12|18)00\.zarr',name)
    if not m:return False
    try:t=dt.datetime.strptime(''.join(m.groups()),'%Y%m%d%H').replace(tzinfo=UTC)
    except ValueError:return False
    now=now or dt.datetime.now(UTC)
    return cutoff(now)<=t<=now

def retain_ccpa(product,stamp,now=None):
    if product not in CCPA_PRODUCTS:return False
    try:t=dt.datetime.strptime(stamp,'%Y%m%d%H').replace(tzinfo=UTC)
    except ValueError:return False
    now=now or dt.datetime.now(UTC)
    return cutoff(now)<=t<=now

def ccpa_rules(rules=(),now=None):
    """Use only in product-specific analysis operations, NOT case/obs ranges."""
    now=now or dt.datetime.now(UTC)
    start=cutoff(now)
    # Hourly valid timestamps: round the lower bound up to the first eligible hour.
    hour=start.replace(minute=0,second=0,microsecond=0)
    if hour<start:hour+=dt.timedelta(hours=1)
    return tuple(rules)+((hour.strftime('%Y%m%d%H'),now.strftime('%Y%m%d%H'),tuple(sorted(CCPA_PRODUCTS))),)
