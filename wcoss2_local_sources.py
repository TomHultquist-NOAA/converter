#!/usr/bin/env python3
"""Bounded, read-only WCOSS2 operational GRIB source selection.

Never write to /lfs/h1/ops/prod/com.  A source is eligible only when the exact
expected file exists and is nonempty.  Remote behavior is unchanged if a local
file is missing, and callers validate selected records/grids as before.

Set EVU_WCOSS2_LOCAL_FIRST=0 to roll back without replacing code.  The root
may be overridden with EVU_WCOSS2_COM_ROOT for isolated offline tests.
"""
from __future__ import annotations
import os
from pathlib import Path
import re
import subprocess

ROOT = '/lfs/h1/ops/prod/com'
PREFERRED = {
    'rrfs': ('v1.0',), 'refs': ('v1.0',), 'hrrr': ('v4.1',),
    'gfs': ('v16.3','v16.2'), 'gefs': ('v12.3','v12.2'),
    'rap': ('v5.1',), 'rtma': ('v2.10',), 'urma': ('v2.10',),
    'blend': ('v5.1','v5.0'), 'pcpanl': ('v4.1',), 'ccpa': ('v4.2',),
}

def enabled():
    return os.environ.get('EVU_WCOSS2_LOCAL_FIRST','1').strip().lower() not in ('0','false','no','off')

def root():
    return Path(os.environ.get('EVU_WCOSS2_COM_ROOT',ROOT))

def version_roots(family):
    """Operational version preference, with history-aware older-version fallback."""
    base=root()/family
    if not enabled():return ()
    choices=list(PREFERRED.get(family,()))
    # Never accidentally select experimental/HOLD directories. A configured
    # source version can be used when the production version advances.
    try:
        candidates=[p.name for p in base.iterdir() if p.is_dir() and
                    re.fullmatch(r'v\d+(?:\.\d+)+',p.name)]
    except OSError:
        candidates=[]
    def key(v):return tuple(int(x) for x in v[1:].split('.'))
    choices=sorted(set(choices)|set(candidates),key=key,reverse=True)
    return tuple(base/v for v in choices)

def first_existing(family, *relative):
    if not enabled():return None
    for base in version_roots(family):
        candidate=base.joinpath(*relative)
        try:
            if candidate.is_file() and candidate.stat().st_size>16:
                return candidate
        except OSError:
            continue
    return None

def regional(model, date, cycle, hour, product):
    """Exact operational CONUS forecast product (no geometry substitution)."""
    if model=='rrfs':
        return first_existing('rrfs',f'rrfs.{date}',cycle,
           f'rrfs.t{cycle}z.{product}.3km.f{hour:03d}.conus.grib2')
    if model in ('refs_prob','refs_spread'):
        if product not in ('prob','sprd'):
            return None
        return first_existing('refs', f'refs.{date}', cycle, 'ensprod',
           f'refs.t{cycle}z.{product}.f{hour:02d}.conus.grib2')
    if model=='refs_mean':
        return first_existing('refs',f'refs.{date}',cycle,'ensprod',
           f'refs.t{cycle}z.{product}.f{hour:02d}.conus.grib2')
    if model=='hrrr':
        return first_existing('hrrr',f'hrrr.{date}','conus',
           f'hrrr.t{cycle}z.{product}f{hour:02d}.grib2')
    # REFS individual members are stored in the RRFS operational family,
    # NOT in /com/refs/.  This mirrors the verified RRFS ensemble member
    # product identity (member, domain, grid, lead, source product) used by
    # the remote S3/NOMADS fallback; never substitute REFS ensemble statistics.
    if re.fullmatch(r'refs_m00[1-5]', model) and product in ('2dfldnomads', 'prslevnomads'):
        member = model.split('_', 1)[1]
        return first_existing('rrfs', f'rrfsens.{date}', cycle, member,
            f'rrfs.t{cycle}z.{member}.{product}.3km.f{hour:03d}.conus.grib2')
    return None

def gfs_v16(date, cycle, hour, supplemental=False):
    suffix='pgrb2b' if supplemental else 'pgrb2'
    return first_existing('gfs',f'gfs.{date}',cycle,'atmos',
                          f'gfs.t{cycle}z.{suffix}.0p25.f{hour:03d}')

def nbm(date, cycle, hour):
    return first_existing('blend',f'blend.{date}',cycle,'core',
                          f'blend.t{cycle}z.core.f{hour:03d}.co.grib2')

def analysis(product, valid):
    """An exact requested analysis/accumulation; never change grid/product.

    CCPA uses the 0.125-degree operational product only.  Alternative native
    ndgd grids are intentionally NOT used as substitutes.
    """
    d=valid.strftime('%Y%m%d');h=valid.strftime('%H')
    if product=='rap_surface':
        return first_existing('rap',f'rap.{d}',f'rap.t{h}z.awp130bgrbf00.grib2')
    if product=='rap_pressure':
        return first_existing('rap',f'rap.{d}',f'rap.t{h}z.awp130pgrbf00.grib2')
    if product in ('urma','rtma'):
        return first_existing(product,f'{product}2p5.{d}',
                 f'{product}2p5.t{h}z.2dvaranl_ndfd.grb2_wexp')
    if product.startswith('stageiv_'):
        p=1 if product=='stageiv_apcp' else int(product.split('_')[1][:-1])
        return first_existing('pcpanl',f'pcpanl.{d}',f'st4_conus.{d}{h}.{p:02d}h.grb2')
    if product.startswith('ccpa_'):
        import datetime as dt
        p=int(product.split('_')[1][:-1]);future=valid+dt.timedelta(hours=(-valid.hour)%6)
        return first_existing('ccpa',f'ccpa.{future:%Y%m%d}',f'{future:%H}',
                 f'ccpa.t{h}z.{p:02d}h.0p125.conus.gb2')
    return None

def stable_index(path, wgrib2):
    """Inventory local GRIB without writing sidecars into operational COM."""
    path=Path(path)
    before=path.stat()
    if before.st_size<16:raise OSError('Empty local operational GRIB: '+str(path))
    idx=Path(str(path)+'.idx')
    if idx.is_file():
        text=idx.read_text(errors='replace')
    else:
        proc=subprocess.run([str(wgrib2),str(path),'-s'],check=True,text=True,
                     stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        text=proc.stdout
    after=path.stat()
    if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):
        raise OSError('Source changed while inventorying: '+str(path))
    return text,after.st_size

def selected_ranges(path,records,destination):
    """Copy compressed GRIB messages by exact parsed offsets, not whole files."""
    path=Path(path);destination=Path(destination)
    before=path.stat()
    ordered=sorted((item['record'] for item in records),key=lambda r:r['msg'])
    with path.open('rb') as stream,destination.open('wb') as dest:
        for rec in ordered:
            start,end=rec['offset'],rec['end']
            if start<0 or end<start or end>=before.st_size:
                raise ValueError('Invalid local GRIB message offsets: '+str(path))
            stream.seek(start)
            count=end-start+1
            # Chunk read so the largest GRIB message never becomes a giant byte buffer.
            while count:
                piece=stream.read(min(count,4*1024*1024))
                if not piece:raise IOError('Short local GRIB read: '+str(path))
                dest.write(piece);count-=len(piece)
    after=path.stat()
    if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):
        destination.unlink(missing_ok=True)
        raise OSError('Source changed during local message acquisition: '+str(path))
    return destination
