#!/usr/bin/env python3
"""Selective, native-grid operational AI/GEFS and EAGLE Solo GRIB2 -> viewer Zarr.

Independent of the RRFS and GFS pollers. Python >=3.10, wgrib2, standard
library only. Downloads *indexed GRIB message ranges*, not ensemble members.
Missing optional variables are never fabricated. GFSv16 F000 is shared from
its existing catalog and is not acquired by this program.
"""
from __future__ import annotations

import argparse
from array import array
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
import datetime as dt
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import threading
import sys
import tempfile
import time
import urllib.error
import zlib

for _key in ('OMP_NUM_THREADS', 'OMP_THREAD_LIMIT', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS'):
    os.environ[_key] = '1'

import perf_monitor
import multi_model_to_zarr_wcoss2 as shared
from retention_policy import load_policy
import wcoss2_local_sources as wcoss2_local

core = shared.core
LOG = logging.getLogger('ai_to_zarr')
OPERATIONAL_MODELS = ('aigfs', 'aigefs_mean', 'hgefs_mean', 'gefs_mean', 'gefs_mean_p25')
DEVELOPMENT_MODELS = ('eagle_solo', 'eagle_member000', 'eagle_ensemble')
EAGLE_MEAN_LOCAL_BASE = '/lfs/h2/emc/ptmp/bo.cui/com/aigefs/v1.0'
LOCAL_ONLY_MODELS = frozenset(('eagle_ensemble',))
MODELS = OPERATIONAL_MODELS + DEVELOPMENT_MODELS
# Separate native-resolution stores share one GEFS Mean catalog and panel.
# Keep 0.5-degree pressure fields and prefer 0.25-degree surface fields.
GEFS_PUBLIC_MODEL = 'gefs_mean'
MODEL_LABELS = {'aigfs': 'AIGFS', 'aigefs_mean': 'AIGEFS Mean',
                'hgefs_mean': 'HGEFS Mean', 'gefs_mean': 'GEFS Mean',
                'gefs_mean_p25': 'GEFS Mean', 'eagle_solo': 'EAGLE Solo (developmental AIGFS)',
                'eagle_member000': 'EAGLE Ensemble Member 000', 'eagle_ensemble': 'EAGLE Ensemble Mean'}
MAX_HOUR = {'aigfs': 384, 'aigefs_mean': 384, 'hgefs_mean': 240, 'gefs_mean': 384, 'gefs_mean_p25': 240, 'eagle_solo': 384, 'eagle_member000': 384, 'eagle_ensemble': 384}
# Operational AI products are on the shared filesystem. Read them there by
# default; never make a NOMADS request for these models unless explicitly
# requested (--ai-source remote or --nomads-fallback).
LOCAL_BASES = {
    'eagle_ensemble': EAGLE_MEAN_LOCAL_BASE,
    'aigfs': '/lfs/h1/ops/prod/com/aigfs/v1.1',
    'aigefs_mean': '/lfs/h1/ops/prod/com/aigefs/v1.0',
    'hgefs_mean': '/lfs/h1/ops/prod/com/hgefs/v1.0',
    'gefs_mean': '/lfs/h1/ops/prod/com/gefs/v12.3',
    'gefs_mean_p25': '/lfs/h1/ops/prod/com/gefs/v12.3',
}
LOCAL_MODELS = frozenset(LOCAL_BASES)
BASES = {
    'eagle_ensemble': EAGLE_MEAN_LOCAL_BASE,
    'aigfs': 'https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod',
    'aigefs_mean': 'https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigefs/prod',
    'hgefs_mean': 'https://nomads.ncep.noaa.gov/pub/data/nccf/com/hgefs/prod',
    'gefs_mean': 'https://noaa-gefs-pds.s3.amazonaws.com',
    'gefs_mean_p25': 'https://noaa-gefs-pds.s3.amazonaws.com',
    'eagle_solo': 'https://noaa-nws-graphcastgfs-pds.s3.amazonaws.com',
    'eagle_member000': 'https://noaa-nws-graphcastgfs-pds.s3.amazonaws.com',
}
WEST, EAST, SOUTH, NORTH = 160.0, 310.0, 5.0, 75.0
CYCLE_RE = re.compile(r'^(00|06|12|18)$')
STORE_RE = re.compile(r'^(aigfs|aigefs_mean|hgefs_mean|gefs_mean_p25|gefs_mean|eagle_solo|eagle_member000|eagle_ensemble)_(\d{8})_(00|06|12|18)00\.zarr$')
CHUNK_RE = re.compile(r'^(\d+)\.0\.0$')
# One source record can be used by multiple derived fields. The exact level
# comparison prevents 1000-hPa temperatures from matching a 100-hPa record.
NATIVE = {
    'h250': ('HGT', '250 mb'), 'u250': ('UGRD', '250 mb'), 'v250': ('VGRD', '250 mb'),
    'h300': ('HGT', '300 mb'), 'u300': ('UGRD', '300 mb'), 'v300': ('VGRD', '300 mb'),
    'h500': ('HGT', '500 mb'), 'u500': ('UGRD', '500 mb'), 'v500': ('VGRD', '500 mb'),
    't700': ('TMP', '700 mb'), 'h700': ('HGT', '700 mb'),
    'u700': ('UGRD', '700 mb'), 'v700': ('VGRD', '700 mb'),
    'q700': ('SPFH', '700 mb'), 'td700': ('DPT', '700 mb'),
    't850': ('TMP', '850 mb'), 'h850': ('HGT', '850 mb'),
    'u850': ('UGRD', '850 mb'), 'v850': ('VGRD', '850 mb'),
    'q850': ('SPFH', '850 mb'), 'td850': ('DPT', '850 mb'),
    't925': ('TMP', '925 mb'), 'h925': ('HGT', '925 mb'),
    'q925': ('SPFH', '925 mb'), 'td925': ('DPT', '925 mb'),
    'u925': ('UGRD', '925 mb'), 'v925': ('VGRD', '925 mb'),
    't1000': ('TMP', '1000 mb'), 'h1000': ('HGT', '1000 mb'),
    'u1000': ('UGRD', '1000 mb'), 'v1000': ('VGRD', '1000 mb'),
    'mslp': ('MSLET', 'mean sea level'), 'psfc': ('PRES', 'surface'), 't2m': ('TMP', '2 m above ground'),
    'dpt2m': ('DPT', '2 m above ground'),
    'u10': ('UGRD', '10 m above ground'), 'v10': ('VGRD', '10 m above ground'),
    'apcp': ('APCP', 'surface'),
    # Optional native snowpack states. Presence is model/product-dependent;
    # NEVER infer snowfall from temperature or precipitation alone.
    'weasd': ('WEASD', 'surface'), 'snod': ('SNOD', 'surface'),
}
# Add optional native pressure vertical velocity and geometric vertical
# speed to each advertised upper-air level. Native VVEL and DZDT are not
# interchangeable; an omega derivation, when possible, is separately labeled.
for _p in (250,300,500,700,850,925,1000):
    NATIVE[f'omega{_p}']=('VVEL',f'{_p} mb')
    NATIVE[f'w{_p}']=('DZDT',f'{_p} mb')
    NATIVE.setdefault(f't{_p}',('TMP',f'{_p} mb'))
UNITS = {name: ('gpm'  if name.startswith('h') else 'K' if (name.startswith('t') and name[1:].isdigit()) or name in ('t2m','dpt2m','td700','td850','td925')
                else 'Pa' if name in ('mslp','psfc') else 'kg kg-1' if name in ('q2m','q700','q850','q925')
                else 'kg m-2' if name in ('apcp','weasd') else 'm' if name=='snod' else 'Pa s-1' if name.startswith('omega') else 'm s-1') for name in NATIVE}
UNITS.update({'wspd250': 'm s-1', 'wspd300': 'm s-1', 'wspd10': 'm s-1', 'absv500': 's-1'})


def spacing(model):
    return 0.5 if model == 'gefs_mean' else 0.25


def dimensions(model):
    d = spacing(model)
    return (int(round((EAST-WEST)/d))+1, int(round((NORTH-SOUTH)/d))+1)


def grid_attrs(model):
    dx = spacing(model)
    nx, ny = dimensions(model)
    return {'GRIB_gridType': 'regular_ll', 'GRIB_Nx': nx, 'GRIB_Ny': ny,
            'GRIB_DxInDegrees': dx, 'GRIB_DyInDegrees': dx,
            'GRIB_longitudeOfFirstGridPointInDegrees': WEST,
            'GRIB_longitudeOfLastGridPointInDegrees': EAST,
            'GRIB_latitudeOfFirstGridPointInDegrees': SOUTH,
            'GRIB_latitudeOfLastGridPointInDegrees': NORTH}


def source_urls(model, date, cycle, hour, bases=None):
    if model not in MODELS or not CYCLE_RE.fullmatch(str(cycle)):
        raise ValueError('Invalid AI model or cycle')
    base = ((bases or {}).get(model) or BASES[model]).rstrip('/')
    h = f'{hour:03d}'
    if model=='eagle_member000':
        root = f'{base}/EAGLE_ensemble/aigefs.{date}/{cycle}/mem000/model/atmos/grib2/aigefs.t{cycle}z.'
        return {'pres': f'{root}pres.f{h}.grib2', 'sfc': f'{root}sfc.f{h}.grib2'}
    if model in ('aigfs','eagle_solo'):
        root = f'{base}/aigfs.{date}/{cycle}/model/atmos/grib2/aigfs.t{cycle}z.'
        return {'pres': f'{root}pres.f{h}.grib2', 'sfc': f'{root}sfc.f{h}.grib2'}
    if model in ('aigefs_mean','hgefs_mean','eagle_ensemble'):
        family = 'hgefs' if model == 'hgefs_mean' else 'aigefs'
        root = f'{base}/{family}.{date}/{cycle}/ensstat/products/atmos/grib2/{family}.t{cycle}z.'
        return {'pres': f'{root}pres.avg.f{h}.grib2', 'sfc': f'{root}sfc.avg.f{h}.grib2'}
    if model == 'gefs_mean_p25':
        root = f'{base}/gefs.{date}/{cycle}/atmos/pgrb2sp25/'
        return {'surface025': f'{root}geavg.t{cycle}z.pgrb2s.0p25.f{h}'}
    root = f'{base}/gefs.{date}/{cycle}/atmos/pgrb2ap5/'
    return {'combined': f'{root}geavg.t{cycle}z.pgrb2a.0p50.f{h}'}


def source_local_paths(model, date, cycle, hour, local_bases=None):
    """Build local operational input paths without assuming .idx sidecars."""
    if model not in LOCAL_MODELS:
        return {}
    # GEFS files may arrive on WCOSS2 after the public S3 mirror, or be
    # absent for retained historic dates. Missing GEFS parts continue to use
    # the existing remote URL even when AI_NOMADS_FALLBACK=0 (which governs
    # the three locally authoritative AI models, not GEFS S3).
    if model in ('gefs_mean','gefs_mean_p25'):
        if not wcoss2_local.enabled():return {}
        override=(local_bases or {}).get(model)
        bases=[Path(override)] if override else wcoss2_local.version_roots('gefs')
        found={}
        for base in bases:
            candidates=source_urls(model,date,cycle,hour,{model:str(base)})
            for part,value in candidates.items():
                path=Path(value)
                try:
                    if part not in found and path.is_file() and path.stat().st_size>16:
                        found[part]=path
                except OSError:
                    continue
        return found
    base = (local_bases or {}).get(model) or (os.environ.get('AI_EAGLE_ENSEMBLE_LOCAL_BASE') if model in LOCAL_ONLY_MODELS else None) or LOCAL_BASES[model]
    return {part: Path(value) for part, value in
            source_urls(model, date, cycle, hour, {model: str(base)}).items()}


@perf_monitor.timed_task('ai_local_inventory', include_metrics=False)
def local_inventory(path, wgrib2):
    """Inventory a read-only local GRIB; .idx if present, wgrib2 -s otherwise.

    Never write generated indexes into operational production directories.
    A changing/incomplete GRIB is retried on a later poll, not published.
    """
    path = Path(path)
    stat_before = path.stat()
    if not path.is_file() or stat_before.st_size < 16:
        raise OSError('Local GRIB is missing or empty: ' + str(path))
    idx_path = Path(str(path) + '.idx')
    if idx_path.is_file():
        inventory = idx_path.read_text(errors='replace')
    else:
        proc = subprocess.run([wgrib2, str(path), '-s'], check=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        inventory = proc.stdout
    stat_after = path.stat()
    if (stat_before.st_size != stat_after.st_size or
            stat_before.st_mtime_ns != stat_after.st_mtime_ns):
        raise OSError('Local GRIB changed while inventorying: ' + str(path))
    rows = core.parse_idx(inventory, stat_after.st_size)
    if any(row['offset'] < 0 or row['end'] >= stat_after.st_size or
           row['end'] < row['offset'] for row in rows):
        raise OSError('Local GRIB/index offsets do not match the file: ' + str(path))
    return rows


@perf_monitor.timed_task('ai_local_acquisition', include_metrics=False)
def copy_local_selected(path, ordered, output_path):
    """Copy only selected GRIB messages from local data, streaming ranges."""
    chosen = [{'record': item['record']} for item in ordered]
    groups = []
    for item in chosen:
        if groups and item['record']['msg'] == groups[-1][-1]['record']['msg'] + 1:
            groups[-1].append(item)
        else:
            groups.append([item])
    with Path(path).open('rb') as src, Path(output_path).open('wb') as dst:
        for group in groups:
            start = group[0]['record']['offset']
            end = group[-1]['record']['end']
            if start < 0 or end < start:
                raise ValueError('Invalid local GRIB index range')
            src.seek(start)
            remaining = end - start + 1
            while remaining:
                buf = src.read(min(4 * 1024 * 1024, remaining))
                if not buf:
                    raise IOError('Local GRIB became truncated during a selected read')
                dst.write(buf)
                remaining -= len(buf)


def select_records(rows, hour, model):
    result = {}
    # A GRIB index can contain hundreds of records. Bucket each message once
    # instead of rescanning the full inventory for every requested variable.
    by_short = {}
    for record in rows:
        by_short.setdefault(record['short_name'].strip().upper().split()[0], []).append(record)
    for name, (short, level) in NATIVE.items():
        marker = ':' + level.lower() + ':'
        if name == 'mslp':
            # Prefer MSLET even if PRMSL occurs earlier in the GRIB inventory.
            matches = []
            for alias in shared.MSLP_PREFERENCE:
                matches = [r for r in by_short.get(alias, ())
                           if ':mean sea level:' in r['text'].lower()]
                if matches:break
        else:
            matches = [r for r in by_short.get(short, ()) if marker in r['text'].lower()]
        if name == 'apcp':
            if hour == 0:
                continue
            timed = [(r, shared.parse_acc_interval(r['text'], hour)) for r in matches]
            timed = [(r, it) for r, it in timed if isinstance(it, tuple) and
                     it[1] == hour and 0 <= it[0] < hour]
            if not timed:
                continue
            # A 0-F accumulation is already a run total. Otherwise prefer a
            # complete six-hour interval to limit cumulative dependencies.
            rec, interval = max(timed, key=lambda pair:
                (pair[1][0] == 0, pair[1][1]-pair[1][0] == 6,
                 pair[1][1]-pair[1][0], -pair[0]['msg']))
            result[name] = (rec, interval)
        elif matches:
            result[name] = (min(matches,key=lambda r:r['msg']), None)
    return result


def pack(values):
    vals = array('f', values)
    if sys.byteorder != 'little': vals.byteswap()
    return vals.tobytes()


def floats(raw, npts):
    out = array('f'); out.frombytes(raw)
    if sys.byteorder != 'little': out.byteswap()
    if len(out) != npts:
        raise ValueError('Invalid cropped native-grid array length')
    return out


def wind_speed(u, v, npts):
    a, b = floats(u, npts), floats(v, npts)
    return pack(math.hypot(x, y) if math.isfinite(x) and math.isfinite(y) else math.nan
                for x, y in zip(a,b))


def vorticity_500(u, v, nx, ny, step):
    """Absolute vorticity on regular lat/lon, in s^-1, including metric term.

    Only calculate valid cells; do not replace missing winds with zero. This
    diagnoses the *ensemble mean wind* in the mean panels, not mean vorticity.
    """
    uu, vv = floats(u,nx*ny), floats(v,nx*ny)
    result = array('f', [math.nan]) * (nx*ny)
    rad = math.pi/180.0
    radius = 6371229.0
    for j in range(ny):
        phi = (SOUTH+j*step)*rad
        cosphi = math.cos(phi)
        if abs(cosphi) < 0.01: continue
        jm, jp = max(0,j-1), min(ny-1,j+1)
        delta_y = (jp-jm)*step*rad*radius
        for i in range(nx):
            im, ip = max(0,i-1), min(nx-1,i+1)
            here=j*nx+i; vl=j*nx+im; vr=j*nx+ip
            ub=jm*nx+i; ut=jp*nx+i
            values=(uu[here],uu[ub],uu[ut],vv[here],vv[vl],vv[vr])
            if any(not math.isfinite(x) or abs(x)>500 for x in values):continue
            delta_x=(ip-im)*step*rad*radius*cosphi
            if not delta_x or not delta_y:continue
            dv_dx=(vv[vr]-vv[vl])/delta_x
            du_dy=(uu[ut]-uu[ub])/delta_y
            result[here]=dv_dx-du_dy+uu[here]*math.tan(phi)/radius+2*7.2921159e-5*math.sin(phi)
    return pack(result)


@perf_monitor.timed_task('ai_grib_decode', lambda a,k: a[5], include_metrics=False)
def cropped_ieee(wgrib2, selected, cropped, ieee, nrec, model):
    # Retain native grid points; never bilinearly regrid ensemble mean products.
    subprocess.run([wgrib2, str(selected), '-small_grib',f'{WEST:g}:{EAST:g}',
                    f'{SOUTH:g}:{NORTH:g}',str(cropped)],check=True,stdout=subprocess.DEVNULL)
    proc=subprocess.run([wgrib2,str(cropped),'-d','1','-grid'],check=True,
                        stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    nx, ny=dimensions(model)
    found=re.search(r'\(\s*(\d+)\s*x\s*(\d+)\s*\)',proc.stdout)
    if not found or (int(found.group(1)),int(found.group(2)))!=(nx,ny):
        raise ValueError('Unexpected '+model+' native cropped grid: '+proc.stdout[:500])
    core.decode_to_ieee(wgrib2,cropped,ieee)
    size=ieee.stat().st_size
    if size!=nrec*nx*ny*4:
        raise ValueError(f'{model}: unexpected decoded IEEE bytes {size}, expected {nrec*nx*ny*4}')


def decode_inventory(rows, hour, model, wgrib2, scratch, populate_subset, needed_fields=None):
    chosen = select_records(rows, hour, model)
    if needed_fields is not None:
        chosen = {name: value for name, value in chosen.items() if name in needed_fields}
    if not chosen:
        return {'available': True, 'records': {}, 'reason': 'No selected variables'}
    by_num = {}
    for name, (r, interval) in chosen.items():
        by_num.setdefault(r['msg'], {'record': r, 'names': []})['names'].append((name, interval))
    ordered = sorted(by_num.values(), key=lambda item: item['record']['msg'])
    selected = scratch / 'subset.grib2'
    cropped = scratch / 'crop.grib2'
    ieee = scratch / 'fields.ieee'
    populate_subset(ordered, selected)
    cropped_ieee(wgrib2, selected, cropped, ieee, len(ordered), model)
    nx, ny = dimensions(model)
    found = {}
    with ieee.open('rb') as inp:
        for item in ordered:
            raw = inp.read(nx * ny * 4)
            if len(raw) != nx * ny * 4:
                raise IOError('Short decoded GRIB field')
            for name, interval in item['names']:
                found[name] = (raw, interval)
    return {'available': True, 'records': found, 'reason': 'ok',
            'native_source_records':{name:rec['text'] for name,(rec,_) in chosen.items()},
            'inventory_size': len(rows)}


@perf_monitor.timed_task('ai_remote_part', lambda a,k: '%s F%03d' % (a[3],a[2]), include_metrics=False)
def retrieve_part(client, url, hour, model, wgrib2, scratch, needed_fields=None):
    """HTTP/S3 acquisition for fallback, remote-only and development models."""
    try:
        idx = client.text(url + '.idx')
        length = client.size(url)
        rows = core.parse_idx(idx, length)
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, RuntimeError, OSError) as exc:
        return {'available': False, 'reason': str(exc), 'records': {}}
    return decode_inventory(rows, hour, model, wgrib2, scratch,
        lambda ordered, dest: core.download_partial(client, url,
            [{'record': item['record']} for item in ordered], dest), needed_fields)


@perf_monitor.timed_task('ai_local_part', lambda a,k: '%s F%03d' % (a[2],a[1]), include_metrics=False)
def retrieve_local_part(path, hour, model, wgrib2, scratch, needed_fields=None):
    """Acquire just the required records from the shared operational GRIB."""
    try:
        before = Path(path).stat() if model in LOCAL_ONLY_MODELS else None
        rows = local_inventory(path, wgrib2)
        result = decode_inventory(rows, hour, model, wgrib2, scratch,
            lambda ordered, dest: copy_local_selected(path, ordered, dest), needed_fields)
        if before is not None:
            after=Path(path).stat()
            if (before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns)!=(after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns):
                raise OSError('Developmental mean file changed during acquisition')
        # An existing GRIB whose index has none of the required GEFS records
        # must not be considered a successful local acquisition. Backfill can
        # then try S3; a fresh fast poll leaves the hour retryable.
        if (model in ('gefs_mean','gefs_mean_p25') and not result['records'] and
                (needed_fields is None or needed_fields)):
            result = {'available':False, 'reason':'Local GEFS index has no requested fields', 'records':{}}
        return result
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as exc:
        return {'available': False, 'reason': 'Local file: ' + str(exc), 'records': {}}


@perf_monitor.timed_task('ai_forecast_hour', lambda a,k: '%s %s%s F%03d' % (a[0],a[1],a[2],a[3]))
def process_hour(model, date, cycle, hour, bases, wgrib2, timeout, retries,
                 local_bases=None, ai_source='local', nomads_fallback=False,
                 network_gate=None, needed_fields=None, gefs_local_only=False):
    if model in LOCAL_ONLY_MODELS:
        ai_source='local'; nomads_fallback=False
    client = core.HTTPClient(timeout=timeout, retries=retries)
    records = {}
    native_source_records = {}
    preferred_part = {}
    parts = {}
    source_by_part = {}
    local_gefs_only=(gefs_local_only and ai_source=='local' and
                     model in ('gefs_mean','gefs_mean_p25') and wcoss2_local.enabled())
    local_files = (source_local_paths(model, date, cycle, hour, local_bases)
                   if ai_source == 'local' else {})
    with tempfile.TemporaryDirectory(prefix=f'evu_ai_{model}_{date}_{cycle}_{hour:03d}_') as td:
        for part, url in source_urls(model, date, cycle, hour, bases).items():
            scratch = Path(td) / part
            scratch.mkdir()
            try:
                if part in local_files:
                    result = retrieve_local_part(local_files[part], hour, model, wgrib2, scratch, needed_fields)
                    origin = 'wcoss2_local:' + str(local_files[part])
                    if not result['available'] and not local_gefs_only and (nomads_fallback or model in ('gefs_mean', 'gefs_mean_p25')):
                        # Backfill can still recover from a corrupt, changing or
                        # missing local GEFS GRIB using the public S3 mirror.
                        LOG.info('%s F%03d %s local unavailable; trying remote source: %s',
                                 model, hour, part, result['reason'])
                        with (network_gate or nullcontext()):
                            result = retrieve_part(client, url, hour, model, wgrib2, scratch, needed_fields)
                        origin = 'remote_fallback:' + url
                elif local_gefs_only:
                    result = {'available': False, 'reason': 'WCOSS2 local file not yet available', 'records': {}}
                    origin = 'local_pending'
                else:
                    with (network_gate or nullcontext()):
                        result = retrieve_part(client, url, hour, model, wgrib2, scratch, needed_fields)
                    origin = 'remote:' + url
                parts[part] = result['available']
                source_by_part[part] = origin
                LOG.info('%s F%03d %s source=%s available=%s fields=%d',
                         model, hour, part, origin, result['available'],len(result['records']))
                for name, item in result['records'].items():
                    # Prefer the highest-quality MSLP record across BOTH
                    # surface and pressure files. A later PRMSL must never
                    # replace an MSLET selected from the other file.
                    inventory = result.get('native_source_records',{}).get(name,'')
                    if name=='mslp' and name in records:
                        def priority(text):
                            code=text.split(':')[3].strip().upper().split()[0] if len(text.split(':'))>3 else ''
                            try:return shared.MSLP_PREFERENCE.index(code)
                            except ValueError:return len(shared.MSLP_PREFERENCE)
                        previous = native_source_records.get(name,'')
                        replace = (priority(inventory)<priority(previous) or
                                   (priority(inventory)==priority(previous) and part=='sfc'
                                    and preferred_part.get(name)!='sfc'))
                    else:
                        # Existing behavior for non-MSLP fields is unchanged.
                        prefer_sfc = name in ('psfc', 't2m', 'dpt2m', 'q2m', 'u10', 'v10', 'apcp')
                        replace = name not in records or (part=='sfc' and prefer_sfc)
                    if replace:
                        records[name] = item
                        native_source_records[name] = inventory
                        preferred_part[name] = part
                if not result['available']:
                    LOG.info('%s %s F%03d %s unavailable: %s', model,
                             date + cycle, hour, part, result['reason'])
            except Exception as exc:
                LOG.warning('%s F%03d %s processing failed: %s', model, hour, part, exc)
                parts[part] = False
    result_status = ('complete' if parts and all(parts.values()) else
                     ('partial' if any(parts.values()) else 'unavailable'))
    return {'model': model, 'hour': hour, 'records': records, 'parts': parts,
            'source_by_part': source_by_part,
            'native_source_records':native_source_records, 'status': result_status}


def create_store(store,model,date,cycle,compression):
    nx,ny=dimensions(model);max_h=MAX_HOUR[model];space=spacing(model)
    init=shared.iso_init(date,cycle)
    attrs={
        'model':MODEL_LABELS[model], 'model_id':model, 'domain':'North America / Alaska / Hawaii / Puerto Rico',
        'native_grid':True, 'regridded':False, 'grid_spacing_degrees':space,
        'grid_order':'WE:SN','init_time':init.strftime('%Y-%m-%dT%H:%M:%SZ'),
        'source':('NOAA developmental EAGLE ensemble mean, WCOSS2 developmental postprocessing (local avg products only)' if model=='eagle_ensemble'
                  else 'NOAA EAGLE Ensemble mem000, NOAA public GraphCastGFS S3' if model=='eagle_member000'
                  else 'NOAA EAGLE developmental Solo, GraphCastGFS S3 (distinct from operational AIGFS)' if model=='eagle_solo'
                  else 'NOAA GEFS geavg 0.25 degree surface (WCOSS2 local / public S3)' if model=='gefs_mean_p25'
                  else 'NOAA GEFS geavg 0.5 degree (WCOSS2 local / public S3)' if model=='gefs_mean'
                  else 'NOMADS ensemble statistics / AIGFS'),
        'dimensions':{'valid_time':max_h+1,'y':ny,'x':nx},**grid_attrs(model)}
    store.mkdir(parents=True,exist_ok=True)
    if (store/'.zattrs').is_file():
        old=json.loads((store/'.zattrs').read_text())
        if old.get('model_id')!=model or old.get('init_time')!=attrs['init_time'] or any(old.get(k)!=v for k,v in grid_attrs(model).items()):
            raise ValueError('Existing AI store has incompatible grid or init; refusing overwrite')
    else:
        core.json_write(store/'.zgroup',{'zarr_format':2})
        core.json_write(store/'.zattrs',attrs)
    hours=max_h+1
    for field,length,dtype,raw,unit,dim in (
        ('forecast_hour',hours,'<i2',core.pack_int16_le(range(hours)),'hours','valid_time'),
        ('valid_time',hours,'<i8',core.pack_int64_le(int((init+dt.timedelta(hours=h)).timestamp()) for h in range(hours)),'seconds since 1970-01-01','valid_time'),
        ('latitude',ny,'<f4',pack(SOUTH+space*j for j in range(ny)),'degrees_north','y'),
        ('longitude',nx,'<f4',pack(WEST+space*i for i in range(nx)),'degrees_east','x')):
        core.ensure_array(store,field,(length,),(length,),dtype,None,
                          {'_ARRAY_DIMENSIONS':[dim],'units':unit},compression)
        if not (store/field/'0').is_file():core.write_compressed_chunk(store/field/'0',raw,compression)
    core.ensure_array(store,'processed',(hours,),(hours,),'|u1',0,
                      {'_ARRAY_DIMENSIONS':['valid_time']},compression)
    if not (store/'processed'/'0').exists():
        core.write_compressed_chunk(store/'processed'/'0',bytes(hours),compression)


def ensure_field(store,model,name,compression):
    nx,ny=dimensions(model); length=MAX_HOUR[model]+1
    short,level=NATIVE.get(name,('DERIVED','derived'))
    core.ensure_array(store,name,(length,ny,nx),(1,ny,nx),'<f4','NaN',
        {'_ARRAY_DIMENSIONS':['valid_time','y','x'],'long_name':name,
         'units':UNITS[name],'GRIB_shortName':('model-native (per-hour selection)' if name=='mslp' else short),
         'GRIB_level':level,
         **({'provenance':'Native VVEL or derived from same-hour DZDT/TMP (optional SPFH)',
             'GRIB_shortName':'VVEL or derived from DZDT'} if name.startswith('omega') else {}),
         **({'GRIB_preferred_shortName':'MSLET',
             'GRIB_acceptable_shortNames':list(shared.MSLP_PREFERENCE)} if name=='mslp' else {}),
         **({'derivation':'native U/V spherical finite difference plus Coriolis',
             'source_fields':['u500','v500']} if name=='absv500' else {})},compression)


@perf_monitor.timed_task('ai_zarr_commit', lambda a,k: '%s F%03d' % (a[1],a[2]['hour']))
def commit_hour(store,model,result,compression):
    h=result['hour'];nx,ny=dimensions(model);n=nx*ny
    new=[];pending=[]
    for name,(raw,interval) in result['records'].items():
        target=store/name/f'{h}.0.0'
        if target.is_file(): continue
        if name=='apcp':
            start,end=interval
            # Only stage unresolved accumulation intervals. Native 0-F totals
            # and complete windows do not need duplicate temporary storage.
            if start:
                prior=store/'apcp'/f'{start}.0.0'
                if not prior.is_file():
                    staged=store/'.accum_intervals'/'apcp'/f'{h}.zlib'
                    core.write_compressed_chunk(staged,raw,compression)
                    pending.append(h)
                    continue
                a,b=floats(zlib.decompress(prior.read_bytes()),n),floats(raw,n)
                raw=pack(x+y if math.isfinite(x) and math.isfinite(y) else math.nan for x,y in zip(a,b))
        ensure_field(store,model,name,compression)
        core.write_compressed_chunk(target,raw,compression)
        new.append(name)
    def derive(out,from_u,from_v,fn):
        dest=store/out/f'{h}.0.0'
        if dest.is_file():return
        up=store/from_u/f'{h}.0.0';vp=store/from_v/f'{h}.0.0'
        if not up.is_file() or not vp.is_file():return
        data=fn(zlib.decompress(up.read_bytes()),zlib.decompress(vp.read_bytes()))
        ensure_field(store,model,out,compression)
        core.write_compressed_chunk(dest,data,compression)
        new.append(out)
    derive('wspd10','u10','v10',lambda u,v:wind_speed(u,v,n))
    derive('wspd250','u250','v250',lambda u,v:wind_speed(u,v,n))
    derive('wspd300','u300','v300',lambda u,v:wind_speed(u,v,n))
    from upper_air_moisture import derive_dewpoint_bytes
    for pressure in (700,850,925):
        output=f'td{pressure}'
        dest=store/output/f'{h}.0.0'
        if dest.is_file():continue
        q=store/f'q{pressure}'/f'{h}.0.0'
        t=store/f't{pressure}'/f'{h}.0.0'
        if not(q.is_file() and t.is_file()):continue
        result=derive_dewpoint_bytes(zlib.decompress(q.read_bytes()),zlib.decompress(t.read_bytes()),pressure)
        ensure_field(store,model,output,compression)
        core.write_compressed_chunk(dest,result,compression)
        new.append(output)
    derive('absv500','u500','v500',lambda u,v:vorticity_500(u,v,nx,ny,spacing(model)))
    from vertical_motion import derive_stored_omega
    for pressure in (250,300,500,700,850,925,1000):
        result=derive_stored_omega(store,h,pressure,compression,core.write_compressed_chunk,
             before_write=lambda p:ensure_field(store,model,f'omega{p}',compression))
        if result:new.append(f'omega{pressure}')
    return new,pending


def recover_precip(store,model,compression):
    """Recover cumulative totals when earlier lead arrives after later lead."""
    candidates=sorted((store/'.accum_intervals'/'apcp').glob('*.zlib')) if (store/'.accum_intervals'/'apcp').exists() else []
    changed=[]; nx,ny=dimensions(model);n=nx*ny
    for item in candidates:
        h=int(item.stem)
        target=store/'apcp'/f'{h}.0.0'
        if target.exists():continue
        # Interval metadata is written in a separate file by the coordinator.
        meta=store/'.accum_intervals'/'apcp'/f'{h}.json'
        if not meta.exists():continue
        start,end=json.loads(meta.read_text())
        if end!=h:continue
        raw=zlib.decompress(item.read_bytes())
        if start:
            prior=store/'apcp'/f'{start}.0.0'
            if not prior.is_file():continue
            a,b=floats(zlib.decompress(prior.read_bytes()),n),floats(raw,n)
            raw=pack(x+y if math.isfinite(x) and math.isfinite(y) else math.nan for x,y in zip(a,b))
        ensure_field(store,model,'apcp',compression)
        core.write_compressed_chunk(target,raw,compression)
        changed.append(h)
        # The published run-total supersedes the temporary interval. Reclaim
        # scratch disk once the cumulative field has been safely written.
        item.unlink(missing_ok=True)
        meta.unlink(missing_ok=True)
    return changed


def scan_stores(output,protected=(),retention_days=7,only_stores=None):
    cutoff=dt.datetime.now(dt.timezone.utc)-dt.timedelta(days=retention_days)
    results={name:[] for name in MODELS}
    if only_stores is not None:
        cached={}
        try:
            for model in MODELS:
                if model=='gefs_mean_p25':continue  # Included in GEFS mean catalog.
                entries=json.loads((output/('catalog_'+model+'.json')).read_text())['datasets']
                if not isinstance(entries,list):raise ValueError('Invalid catalog cache')
                cached[model]=entries
        except (OSError,ValueError,KeyError,TypeError):
            only_stores=None  # Full reconciliation on first run / bad cache.
        if only_stores is not None:
            changed={Path(path).stem for path in only_stores}
            for entries in cached.values():
                for entry in entries:
                    name=entry.get('path','') if isinstance(entry,dict) else ''
                    match=STORE_RE.fullmatch(name)
                    if not match or Path(name).stem in changed:continue
                    model,day,cc=match.groups()
                    st=output/name
                    if not st.is_dir() or st.is_symlink():continue
                    if shared.iso_init(day,cc)<cutoff and name not in protected:continue
                    results[model].append(dict(entry,is_case=name in protected))
    to_scan=(sorted(output.iterdir()) if output.is_dir() else []) if only_stores is None else sorted(map(Path,only_stores))
    for store in to_scan:
        m=STORE_RE.fullmatch(store.name)
        if not m or not store.is_dir() or store.is_symlink():continue
        model,day,cc=m.groups()
        if shared.iso_init(day,cc)<cutoff and store.name not in protected:continue
        try:
            attrs=json.loads((store/'.zattrs').read_text())
            done=core.read_processed(store,MAX_HOUR[model]+1) if hasattr(core,'read_processed') else shared.read_processed(store,MAX_HOUR[model]+1)
            valid={h for h,x in enumerate(done) if x}
            if not valid:continue
            variables=[]
            for field in store.iterdir():
                if not field.is_dir() or not (field/'.zarray').is_file() or field.name in ('processed','forecast_hour','valid_time','latitude','longitude'):continue
                meta=json.loads((field/'.zarray').read_text())
                hours=sorted(int(mat.group(1)) for f in field.iterdir() if f.is_file() and (mat:=CHUNK_RE.fullmatch(f.name)) and int(mat.group(1)) in valid)
                if hours: variables.append({'name':field.name,'shape':meta['shape'],'chunks':meta['chunks'],
                    'dtype':meta['dtype'],'compressor':meta['compressor'],
                    'attrs':json.loads((field/'.zattrs').read_text()),'available_hours':hours})
            if variables:results[model].append({'id':store.stem,'path':store.name,'model':attrs['model'],
                'domain':attrs['domain'],'init_time':attrs['init_time'],'grid':grid_attrs(model),
                'variables':variables,'is_case':store.name in protected})
        except (OSError,ValueError,KeyError,zlib.error) as exc:
            LOG.warning('Skipping incomplete catalog store %s: %s',store,exc)
    catalogs={}
    for model in MODELS:
        if model=='gefs_mean_p25':
            continue  # GEFS resolution variants belong in the SAME viewer source.
        datasets=list(results[model])
        if model=='gefs_mean':
            datasets.extend(results['gefs_mean_p25'])
            # Stable within each initialization: prefer native 0.25 degree.
            datasets.sort(key=lambda d:(d['init_time'],
                -float(d['grid']['GRIB_DxInDegrees'])),reverse=True)
        else:
            datasets.sort(key=lambda d:d['init_time'],reverse=True)
        catalog=output/f'catalog_{model}.json'
        core.json_write(catalog,{'schema':'rrfs-zarr-viewer-1',
            'generated_utc':dt.datetime.now(dt.timezone.utc).isoformat(),
            'datasets':datasets})
        catalogs[model]=catalog
    catalogs['gefs_mean_p25']=catalogs['gefs_mean']
    return catalogs


def cleanup_local(out,work,protected,retention_days,dry=False):
    cutoff=dt.datetime.now(dt.timezone.utc)-dt.timedelta(days=retention_days)
    removed=[]
    for root,pattern in ((out,'*.zarr'),(work/'.published','*.zarr.json'),(work/'ai_manifests','*.json')):
        if not root.is_dir() or root.is_symlink():continue
        for obj in root.glob(pattern):
            stem=obj.name[:-5] if obj.name.endswith('.json') else obj.name
            match=STORE_RE.fullmatch(stem)
            if not match or obj.is_symlink():continue
            model,day,cyc=match.groups()
            if shared.iso_init(day,cyc)>=cutoff or stem in protected:continue
            removed.append(str(obj))
            if not dry:
                if obj.is_dir():shutil.rmtree(obj)
                else:obj.unlink()
    return removed


@perf_monitor.timed_task('ai_catalog_publication')
def publish_catalog(catalog,host,remote_dir):
    import shlex
    import publish_transport
    shared.validate_publisher(host,remote_dir)
    target='.'+catalog.name+'.'+str(os.getpid())+'.incoming'
    publish_transport.run(['scp',str(catalog),host+':'+remote_dir+'/'+target],check=True)
    publish_transport.run(['ssh',host,'cd '+shlex.quote(remote_dir)+' && mv -f '+shlex.quote(target)+' '+shlex.quote(catalog.name)],check=True)


@perf_monitor.timed_task('ai_remote_cleanup')
def remote_cleanup(host,remote_dir,protected,days,dry=False):
    import publish_transport
    import shlex
    shared.validate_publisher(host,remote_dir)
    cutoff=(dt.datetime.now(dt.timezone.utc)-dt.timedelta(days=days)).strftime('%Y%m%d%H')
    # Narrow allowlist: never touch RRFS, GFS, verification or historical cases.
    script=r'''import pathlib,re,shutil,sys
root=pathlib.Path(sys.argv[1]);cutoff=sys.argv[2];dry=sys.argv[3]=='1';protected=set(sys.argv[4].split(','))
pattern=re.compile(r'^(aigfs|aigefs_mean|hgefs_mean|gefs_mean_p25|gefs_mean|eagle_solo|eagle_member000|eagle_ensemble)_(\d{8})_(00|06|12|18)00\.zarr$')
if root.name!='data' or root.is_symlink() or not root.is_dir():raise SystemExit('Unsafe AI remote root')
for p in root.iterdir():
 m=pattern.fullmatch(p.name)
 if m and p.is_dir() and not p.is_symlink() and m.group(2)+m.group(3)<cutoff and p.name not in protected:
  print(('WOULD REMOVE ' if dry else 'REMOVE ')+str(p))
  if not dry:shutil.rmtree(p)
'''
    publish_transport.run(['ssh',host,'python3 -c '+shlex.quote(script)+' '+
        ' '.join(shlex.quote(x) for x in (remote_dir,cutoff,'1' if dry else '0',','.join(sorted(protected))))],check=True)


def parse_hours(value,model):
    max_h=MAX_HOUR[model]
    # Forecasts extend through each model's verified published limit (HGEFS F240).
    if not value:return tuple(range(0,max_h+1,6))
    hours=set()
    for part in value.split(','):
        if '-' in part:
            a,b=map(int,part.split('-',1))
            if a>b or a%6 or b%6:raise ValueError('Invalid six-hourly range')
            hours.update(range(a,b+1,6))
        else:hours.add(int(part))
    if not hours or any(h<0 or h>max_h or h%6 for h in hours):
        raise ValueError('AI forecast hours must be multiples of 6 in model horizon')
    return tuple(sorted(hours))


AI_RECONCILE_REVISION = 1  # Increment when native field selectors change.


def ai_source_fingerprint(model,date,cycle,hour,bases,local_bases,source_mode,
                          nomads_fallback,timeout,retries,gefs_local_only=False):
    import source_fingerprint as sf
    if model in LOCAL_ONLY_MODELS:
        source_mode='local'; nomads_fallback=False
    urls=source_urls(model,date,cycle,hour,bases)
    local=(source_local_paths(model,date,cycle,hour,local_bases)
           if source_mode=='local' else {})
    client=None
    result={}
    for part,url in urls.items():
        if part in local:
            native=sf.local_fingerprint(local[part])
            if native is None:return None
            if native.get('kind')!='missing' or not nomads_fallback:
                result[part]=native
                continue
        # On the current operational GEFS cycle, a not-yet-written local
        # file must not initiate dozens of serial public-S3 HEAD requests.
        # A subsequent cron poll will revisit this lead as soon as it appears.
        if (gefs_local_only and source_mode=='local' and
                model in ('gefs_mean','gefs_mean_p25') and wcoss2_local.enabled()):
            result[part]={'kind':'missing'}
            continue
        if client is None:
            client=core.HTTPClient(timeout=timeout,retries=retries)
        remote=sf.remote_fingerprint(client,url)
        if remote is None:return None
        result[part]=remote
    return result


def ai_reconcile_needed(store,model,h,manifest_hour,source_signature):
    missing=missing_ai_native_fields(store,model,h)
    if not missing:
        return manifest_hour.get('status')!='complete'
    if source_signature is None or manifest_hour.get('reconcile_revision')!=AI_RECONCILE_REVISION:
        return True
    return (manifest_hour.get('reconcile_source_fingerprint')!=source_signature or
            manifest_hour.get('reconcile_missing_fields')!=list(missing) or
            manifest_hour.get('status')!='complete')


def missing_ai_native_fields(store, model, hour):
    """Find absent native chunks; a processed flag only means some data exist.

    Derived wind/vorticity/moisture products use existing cached source chunks,
    and should never trigger full source downloads on their own.
    """
    return tuple(name for name in NATIVE
                 # Some AI/GEFS products have no snowpack fields. Never trigger
                 # perpetual re-downloads solely to hunt optional absent snow.
                 if name not in ('weasd', 'snod')
                 if not (name == 'apcp' and hour == 0)
                 and not (store/name/f'{hour}.0.0').is_file()
                 and not (store/'.accum_intervals'/name/f'{hour}.zlib').is_file())


def order_eagle_candidates(candidates, manifest):
    """Fairly probe unseen development leads before retrying old failures.

    Public development sources may be uploaded out of lead order; repeatedly
    prioritizing unavailable F000 must not starve all subsequent forecast leads.
    """
    def last_checked(hour):
        return str(manifest.get('hours',{}).get(str(hour),{}).get('checked_utc') or '')
    return sorted(candidates, key=lambda hour:(last_checked(hour),hour))


@perf_monitor.monitored('ai_conversion')
def _run_cycle_locked(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date',required=True,help='YYYYMMDD')
    parser.add_argument('--cycle',required=True,choices=('00','06','12','18'))
    parser.add_argument('--models',default='all',help='all = operational only; all-with-development = all models; or comma-separated '+','.join(MODELS))
    parser.add_argument('--hours',help='comma/range of 6-hourly forecast leads, default 0..model maximum')
    parser.add_argument('--output-root',type=Path,default=Path.cwd()/'zarr')
    parser.add_argument('--work-root',type=Path,default=Path.cwd()/'work')
    parser.add_argument('--wgrib2',default=None)
    parser.add_argument('--workers',type=int,default=None,
                        help='Legacy worker override for both local and remote streams')
    parser.add_argument('--local-workers',type=int,default=None,
                        help='Concurrent hours for local AIGFS/AIGEFS/HGEFS (default 8)')
    parser.add_argument('--remote-workers',type=int,default=None,
                        help='Concurrent S3/NOMADS fallback requests (default 3)')
    parser.add_argument('--ai-source',choices=('local','remote'),default='local',
                        help='Use local operational AI files by default, or force NOMADS')
    parser.add_argument('--nomads-fallback',action='store_true',
                        help='Opt-in remote fallback for missing local AI files')
    parser.add_argument('--gefs-local-only', action='store_true',
                        help='For GEFS only, use WCOSS2 local files without S3 probes/fallback; useful for fast operational lane')
    parser.add_argument('--max-hour-jobs',type=int,default=0)
    parser.add_argument('--compression-level',type=int,default=3)
    parser.add_argument('--retry-failed-minutes',type=int,default=45)
    parser.add_argument('--timeout',type=int,default=60)
    parser.add_argument('--retries',type=int,default=2)
    parser.add_argument('--retention-days',type=int,default=int(os.environ.get('AI_RETENTION_DAYS','14')))
    parser.add_argument('--protected-cycles-file',type=Path,default=Path(__file__).with_name('protected_cycles.json'))
    parser.add_argument('--publish-host',default=shared.core.DEFAULT_PUBLISH_HOST)
    parser.add_argument('--publish-dir',default=shared.core.DEFAULT_PUBLISH_DIR)
    parser.add_argument('--no-publish',action='store_true')
    parser.add_argument('--no-remote-cleanup',action='store_true')
    parser.add_argument('--no-local-cleanup',action='store_true',help='Skip retention/deletion during current-cycle priority processing')
    parser.add_argument('--cleanup-only',action='store_true')
    parser.add_argument('--case-defer-catalog',action='store_true',
                        help='Historical case chunks: publish changed stores now, rebuild catalogs once at case-cycle finalization')
    parser.add_argument('--case-publish-existing',action='store_true',
                        help='Historical case cleanup-only finalization: retry acknowledged publication of all selected cycle stores')
    parser.add_argument('--cleanup-dry-run',action='store_true')
    parser.add_argument('--inventory-only',action='store_true')
    parser.add_argument('--force-hours',action='store_true')
    parser.add_argument('--reconcile-missing',action='store_true',
                        help='Each poll revisits missing native chunks in completed hours without overwriting existing chunks')
    parser.add_argument('--plan',action='store_true',help='No network or data writes; print URLs and selection')
    parser.add_argument('--verbose',action='store_true')
    for model in MODELS: parser.add_argument('--'+model.replace('_','-')+'-base',default=None)
    for model in LOCAL_MODELS:
        parser.add_argument('--'+model.replace('_','-')+'-local-base',default=None)
    a=parser.parse_args(argv)
    if a.case_defer_catalog and a.case_publish_existing:
        parser.error('Case catalog-defer and publish-existing modes are mutually exclusive')
    if a.case_defer_catalog and (a.cleanup_only or not a.no_remote_cleanup or not a.no_local_cleanup):
        parser.error('--case-defer-catalog requires normal processing and --no-local-cleanup --no-remote-cleanup')
    if a.case_publish_existing and (not a.cleanup_only or not a.no_remote_cleanup or not a.no_local_cleanup):
        parser.error('--case-publish-existing requires --cleanup-only --no-local-cleanup --no-remote-cleanup')
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format='%(asctime)s %(levelname)s %(message)s')
    try:
        dt.datetime.strptime(a.date,'%Y%m%d')
        models=(OPERATIONAL_MODELS if a.models=='all' else MODELS if a.models=='all-with-development'
                else tuple(dict.fromkeys(x.strip() for x in a.models.split(','))))
        if not models or any(model not in MODELS for model in models):raise ValueError('Unknown AI models')
        # Existing AI_MODELS=gefs_mean configurations automatically acquire
        # the 0.25-degree companion; no cron or config change is required.
        if 'gefs_mean' in models and 'gefs_mean_p25' not in models:
            models=models+('gefs_mean_p25',)
        a.local_workers = a.local_workers or a.workers or 8
        a.remote_workers = a.remote_workers or a.workers or 3
        if not (a.local_workers >= 1 and a.remote_workers >= 1 and
                a.max_hour_jobs>=0 and 1<=a.retention_days<=366 and
                0<=a.compression_level<=9 and 1<=a.retry_failed_minutes<=1440):raise ValueError('Invalid worker/retention options')
        selected={m:(tuple(h for h in parse_hours(a.hours,'gefs_mean') if h<=MAX_HOUR[m])
                     if m=='gefs_mean_p25' and a.hours else parse_hours(a.hours,m))
                  for m in models}
        a.wgrib2=(core.find_wgrib2(a.wgrib2) if not (a.plan or a.cleanup_only) else a.wgrib2)
        # No missing whitelist means 'unprotected': fail closed instead.
        policy=load_policy(a.protected_cycles_file) if not a.plan else None
        protected=policy.model_stores if policy else frozenset()
    except (OSError,ValueError,RuntimeError) as exc:
        parser.error(str(exc))
    perf_monitor.record_event('run_config', workflow='ai_conversion', date=a.date, cycle=a.cycle,
        models=list(models), hours_by_model={key:len(value) for key,value in selected.items()},
        local_workers=a.local_workers, remote_workers=a.remote_workers,
        max_hour_jobs=a.max_hour_jobs, reconcile_missing=a.reconcile_missing, source_mode=a.ai_source,
        nomads_fallback=a.nomads_fallback, gefs_local_only=a.gefs_local_only,
        publish=not a.no_publish,
        inventory_only=a.inventory_only)
    bases={m:getattr(a,m+'_base',None) for m in MODELS}
    local_bases = {m: getattr(a, m+'_local_base', None) for m in LOCAL_MODELS}
    network_gate = threading.BoundedSemaphore(a.remote_workers)
    if not bases['gefs_mean_p25']:
        bases['gefs_mean_p25']=bases['gefs_mean']
    if a.plan:
        for model,hours in selected.items():
            print(model, 'resolution',spacing(model),'degrees; hours',len(hours),
                  'F006 fallback URL (not accessed during local-only runs):',
                  source_urls(model,a.date,a.cycle,6,bases))
            if model in ('gefs_mean','gefs_mean_p25'):
                print('  GEFS selected mode:',
                      ('WCOSS2 local-only' if a.ai_source=='local' and a.gefs_local_only and wcoss2_local.enabled()
                       else 'WCOSS2 local-first, S3 recovery' if a.ai_source=='local' and wcoss2_local.enabled()
                       else 'remote'))
            local = (source_local_paths(model,a.date,a.cycle,6,local_bases)
                     if a.ai_source == 'local' or model in LOCAL_ONLY_MODELS else {})
            if local:
                print('  F006 local:', {k:str(v) for k,v in local.items()},
                      'Remote fallback:', model not in LOCAL_ONLY_MODELS and bool(a.nomads_fallback or model in ('gefs_mean','gefs_mean_p25')) and
                      not (a.gefs_local_only and wcoss2_local.enabled() and model in ('gefs_mean','gefs_mean_p25')))
            print('  workers:', a.local_workers if model in LOCAL_MODELS and (a.ai_source == 'local' or model in LOCAL_ONLY_MODELS)
                  else a.remote_workers)
        return 0
    out=a.output_root.expanduser().resolve();work=a.work_root.expanduser().resolve()
    if len(out.parts)<3 or len(work.parts)<3 or out==work or out.is_symlink() or work.is_symlink():
        raise ValueError('Unsafe AI output/work directories')
    out.mkdir(parents=True,exist_ok=True);work.mkdir(parents=True,exist_ok=True)
    changed=[]
    if not a.cleanup_only:
        for model,hours in selected.items():
            store=out/f'{model}_{a.date}_{a.cycle}00.zarr'
            if not a.inventory_only:create_store(store,model,a.date,a.cycle,a.compression_level)
            flags=shared.read_processed(store,MAX_HOUR[model]+1) if store.is_dir() else bytes(MAX_HOUR[model]+1)
            mpath=work/'ai_manifests'/f'{store.name}.json'
            manifest=json.loads(mpath.read_text()) if mpath.is_file() else {'schema':1,'hours':{}}
            now=dt.datetime.now(dt.timezone.utc)
            signatures={}
            def signature(h):
                if h not in signatures:
                    signatures[h]=ai_source_fingerprint(model,a.date,a.cycle,h,bases,
                        local_bases,a.ai_source,a.nomads_fallback,a.timeout,a.retries,
                        gefs_local_only=a.gefs_local_only)
                return signatures[h]
            if a.reconcile_missing and not a.inventory_only:
                # Derive absent wind/vorticity/dewpoint chunks using stored
                # native inputs without any remote GRIB I/O.
                for h in hours:
                    if not flags[h]:
                        continue
                    local_new,_=commit_hour(store,model,{'hour':h,'records':{}},a.compression_level)
                    if local_new:
                        changed.append(store)
                        old=manifest['hours'].setdefault(str(h),{})
                        old['fields']=sorted(set(old.get('fields',[]))|set(local_new))
                        LOG.info('%s F%03d reconstructed %s from cached fields',model,h,','.join(local_new))
                if changed:
                    core.json_write(mpath,manifest)
            def eligible(h):
                if a.force_hours:return True
                entry=manifest['hours'].get(str(h),{})
                if flags[h] and a.reconcile_missing:
                    if not missing_ai_native_fields(store,model,h) and entry.get('status')=='complete':
                        return False
                    sig=signature(h)
                    # No source is available to repair this hour yet.  In
                    # fast GEFS local-only mode this is a cheap filesystem
                    # check; it must not schedule redundant decoding work.
                    import source_fingerprint as sf
                    if sf.all_sources_missing(sig):return False
                    return ai_reconcile_needed(store,model,h,entry,sig)
                if a.reconcile_missing:
                    # Absent future local files / remote S3 objects still get
                    # an availability check every poll, but not a full GRIB
                    # download until at least one source actually appears.
                    import source_fingerprint as sf
                    return not sf.all_sources_missing(signature(h))
                if flags[h] and entry.get('status')=='complete':return False
                if entry.get('status') not in ('unavailable','partial'):return True
                try:return now-dt.datetime.fromisoformat(entry['checked_utc'])>=dt.timedelta(minutes=a.retry_failed_minutes)
                except (ValueError,KeyError,TypeError):return True
            if model in DEVELOPMENT_MODELS and a.reconcile_missing and not a.inventory_only:
                # Development S3 can arrive out of order. Avoid a serial HEAD
                # scan of the entire 65-lead horizon before doing any work.
                # Revisit unprobed/failed leads fairly under a bounded budget.
                def retry_due(h):
                    row=manifest['hours'].get(str(h),{})
                    try:return now-dt.datetime.fromisoformat(row['checked_utc'])>=dt.timedelta(minutes=a.retry_failed_minutes)
                    except (KeyError,ValueError,TypeError):return True
                probe=sorted(hours,key=lambda h:(bool(flags[h]),str(manifest['hours'].get(str(h),{}).get('checked_utc') or ''),h))
                candidates=[];probed=0
                limit=max(8,2*(a.max_hour_jobs or len(hours)))
                for h in probe:
                    if not a.force_hours and not retry_due(h):continue
                    if flags[h] and not missing_ai_native_fields(store,model,h) and manifest['hours'].get(str(h),{}).get('status')=='complete' and not a.force_hours:continue
                    if probed>=limit or (a.max_hour_jobs and len(candidates)>=a.max_hour_jobs):break
                    probed+=1
                    if eligible(h):candidates.append(h)
                    else:
                        row=manifest['hours'].setdefault(str(h),{})
                        # For completed hours preserve the previous science
                        # status and provenance; only update probe time.
                        row['checked_utc']=now.isoformat()
                        if not flags[h]:row['status']='unavailable'
                core.json_write(mpath,manifest)
                LOG.info('%s bounded %s probes=%d selected=%d',model,'local' if model in LOCAL_ONLY_MODELS else 'S3',probed,len(candidates))
            else:candidates=[h for h in hours if eligible(h)]
            if a.reconcile_missing:
                # Prefer missing forecast hours, then rotate completed-hour
                # audits by last check to avoid starvation under a job cap.
                candidates.sort(key=lambda h:(bool(flags[h]),
                    str(manifest['hours'].get(str(h),{}).get('checked_utc') or ''),h))
            elif model in DEVELOPMENT_MODELS:
                candidates=order_eagle_candidates(candidates,manifest)
            eligible_count=len(candidates)
            if a.max_hour_jobs:candidates=candidates[:a.max_hour_jobs]
            LOG.info('%s %s %s selected %d of %d 6-hourly leads',model,a.date,a.cycle,len(candidates),len(hours))
            LOG.info('AI TASK SELECTION %s %s%s eligible=%d selected=%d deferred=%d',model,a.date,a.cycle,eligible_count,len(candidates),eligible_count-len(candidates))
            perf_monitor.record_event('work_selection', workflow='ai_conversion', model=model,
                eligible_hours=eligible_count, selected_hours=len(candidates), deferred_hours=eligible_count-len(candidates), requested_hours=len(hours),
                already_complete_or_deferred=len(hours)-len(candidates))
            if a.inventory_only:
                client=core.HTTPClient(timeout=a.timeout,retries=a.retries)
                for h in candidates[:3]:
                    local_files=(source_local_paths(model,a.date,a.cycle,h,local_bases)
                                 if a.ai_source=='local' or model in LOCAL_ONLY_MODELS else {})
                    for part,url in source_urls(model,a.date,a.cycle,h,bases).items():
                        try:
                            if part in local_files:
                                try:
                                    rows=local_inventory(local_files[part],a.wgrib2)
                                    origin='local '+str(local_files[part])
                                except (OSError,RuntimeError,ValueError,subprocess.CalledProcessError):
                                    if (a.gefs_local_only and a.ai_source=='local' and wcoss2_local.enabled() and
                                            model in ('gefs_mean','gefs_mean_p25')):raise
                                    if model in LOCAL_ONLY_MODELS or not (a.nomads_fallback or model in ('gefs_mean','gefs_mean_p25')):raise
                                    rows=core.parse_idx(client.text(url+'.idx'),client.size(url))
                                    origin='NOMADS fallback '+url
                            else:
                                if (a.gefs_local_only and a.ai_source=='local' and wcoss2_local.enabled() and
                                        model in ('gefs_mean','gefs_mean_p25')):
                                    LOG.info('%s F%03d %s awaiting local WCOSS2 file',model,h,part)
                                    continue
                                rows=core.parse_idx(client.text(url+'.idx'),client.size(url))
                                origin='remote '+url
                            chosen=select_records(rows,h,model)
                            LOG.info('%s F%03d %s %s: %d inventory items, fields=%s',
                                     model,h,part,origin,len(rows),','.join(chosen))
                        except Exception as exc:
                            LOG.warning('%s F%03d %s inventory unavailable: %s',model,h,part,exc)
                continue
            workers=(a.local_workers if model in LOCAL_MODELS and (a.ai_source=='local' or model in LOCAL_ONLY_MODELS)
                     else a.remote_workers)
            LOG.info('%s acquisition=%s mode=%s workers=%d remote_gate=%d',
                     model, ('local-first' if model in LOCAL_MODELS and (a.ai_source=='local' or model in LOCAL_ONLY_MODELS) else 'remote'),
                     ('local-only (no S3)' if model in LOCAL_ONLY_MODELS or a.gefs_local_only and a.ai_source=='local' and wcoss2_local.enabled() and
                      model in ('gefs_mean','gefs_mean_p25') else 'remote fallback permitted'),
                     workers, a.remote_workers)
            last_catalog_commit=0.0
            with ThreadPoolExecutor(max_workers=workers) as pool:
                future_map={pool.submit(process_hour,model,a.date,a.cycle,h,bases,
                     a.wgrib2,a.timeout,a.retries,local_bases,a.ai_source,
                     a.nomads_fallback,network_gate,
                     (missing_ai_native_fields(store,model,h) if
                      a.reconcile_missing and flags[h] else None),
                     a.gefs_local_only):h for h in candidates}
                for future in as_completed(future_map):
                    h=future_map[future]
                    try:
                        result=future.result()
                        # Never overwrite already validated chunks, even in
                        # force-hours mode; incremental catch-up remains safe.
                        new,pending=commit_hour(store,model,result,a.compression_level)
                        for field,(raw,interval) in result['records'].items():
                            if field=='apcp' and interval and h in pending:
                                core.json_write(store/'.accum_intervals'/'apcp'/f'{h}.json',list(interval))
                        if new:
                            flags=bytearray(flags);flags[h]=1
                            core.write_compressed_chunk(store/'processed'/'0',bytes(flags),a.compression_level)
                            changed.append(store)
                        state='complete' if result['parts'] and all(result['parts'].values()) and (new or flags[h]) else 'partial'
                        previous=manifest['hours'].get(str(h),{})
                        if a.reconcile_missing and flags[h]:
                            # A failed supplemental request is not grounds to
                            # downgrade an already published forecast hour.
                            state='complete' if previous.get('status')=='complete' else state
                        manifest['hours'][str(h)]={'status':state,'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat(),
                            'parts':{**previous.get('parts',{}),**result['parts']},
                            'fields':sorted(set(previous.get('fields',[]))|set(new)),
                            'pending_precip':sorted(set(previous.get('pending_precip',[]))|set(pending)),
                            # Last actual acquisition source for each part;
                            # prevents a local-first selection being mistaken
                            # for proof that the local GRIB was decoded.
                            'sources':{**previous.get('sources',{}),
                                       **{part:origin for part,origin in result.get('source_by_part',{}).items()
                                          if result['parts'].get(part)}},
                            'last_attempt_sources':result.get('source_by_part',{})}
                        if 'mslp' in new:
                            manifest['hours'][str(h)]['mslp_source_inventory']=result.get('native_source_records',{}).get('mslp')
                        elif 'mslp_source_inventory' in previous:
                            manifest['hours'][str(h)]['mslp_source_inventory']=previous['mslp_source_inventory']
                        if a.reconcile_missing and flags[h]:
                            sig=signature(h)
                            if sig is not None:
                                row=manifest['hours'][str(h)]
                                row['reconcile_revision']=AI_RECONCILE_REVISION
                                row['reconcile_source_fingerprint']=sig
                                row['reconcile_missing_fields']=list(missing_ai_native_fields(store,model,h))
                        core.json_write(mpath,manifest)
                        if model in DEVELOPMENT_MODELS and a.no_publish and not a.case_defer_catalog and flags[h]:
                            LOG.info('%s F%03d committed new_fields=%d processed=%d',model,h,len(new),sum(bool(x) for x in flags))
                            if time.monotonic()-last_catalog_commit>=60:
                                from evu_lane_locks import catalog_lock
                                try:
                                    with catalog_lock(out,'ai'):
                                        scan_stores(out,protected,a.retention_days,only_stores=[store])
                                    last_catalog_commit=time.monotonic()
                                    LOG.info('%s local catalog updated during acquisition',model)
                                except (OSError,ValueError,KeyError) as exc:
                                    LOG.warning('%s interim catalog update deferred: %s',model,exc)
                        if pending:LOG.info('%s F%03d awaiting preceding precipitation window %s',model,h,pending)
                    except Exception:
                        LOG.exception('%s F%03d failed',model,h)
                        if model in DEVELOPMENT_MODELS:
                            # Record transient failures so the next poll can
                            # advance to other leads instead of retrying one
                            # persistently broken object forever.
                            manifest['hours'][str(h)]={'status':'partial',
                                'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat(),
                                'parts':{},'fields':[]}
                            core.json_write(mpath,manifest)
            fixed=recover_precip(store,model,a.compression_level)
            if fixed:
                changed.append(store)
                LOG.info('%s: recovered cumulative APCP for F%s',model,','.join(map(str,fixed)))
    if a.inventory_only:return 0
    if a.case_publish_existing:
        # A prior delta may have failed or the process may have exited before
        # publishing. Reconcile the publication ledger even when no native
        # forecast lead is eligible on the current retry.
        for model in models:
            existing = out/f'{model}_{a.date}_{a.cycle}00.zarr'
            if existing.is_dir() and not existing.is_symlink():
                changed.append(existing)
        LOG.info('Historical AI finalization: %d existing stores for publication retry',len(changed))
    if not a.no_local_cleanup:
        cleanup_local(out,work,protected,a.retention_days,dry=a.cleanup_dry_run)
    if not a.no_publish and not a.cleanup_dry_run:
        shared.validate_publisher(a.publish_host,a.publish_dir)
        for store in dict.fromkeys(changed):
            shared._publish_delta(store,None,work,a.publish_host,a.publish_dir)
    if a.case_defer_catalog:
        LOG.info('Historical AI batch: catalog scan/remote catalog commit deferred to cycle finalization')
    elif a.no_publish and os.environ.get('EVU_CRON_ASYNC_CATALOG_OWNER')=='1':
        LOG.info('Delegated AI catalog reconciliation to async publisher')
    else:
        from evu_lane_locks import catalog_lock
        from evu_catalog_commit import publish_model_catalog
        with catalog_lock(out,'ai'):
            catalogs=scan_stores(out,protected,a.retention_days)
            if not a.no_publish and not a.cleanup_dry_run:
                # Case finalization only needs the requested model catalogs;
                # do not repeatedly ship unrelated EAGLE or other AI catalogs.
                target_catalogs = (catalogs[m] for m in models) if a.case_publish_existing else catalogs.values()
                for catalog in dict.fromkeys(target_catalogs):
                    publish_model_catalog(catalog,work,a.publish_host,a.publish_dir)
    if not a.no_publish and not a.no_remote_cleanup:
        remote_cleanup(a.publish_host,a.publish_dir,protected,a.retention_days,dry=a.cleanup_dry_run)
    return 0



def run(argv=None):
    # Individual cycle ownership is shared by cron and direct historical cases.
    # Unlike old family-wide cron locks, it permits DIFFERENT cycles to process
    # concurrently while preventing concurrent writers to one cycle's Zarr.
    import argparse as _evu_argparse
    import sys as _evu_sys
    from evu_lane_locks import cycle_lock
    _argv = _evu_sys.argv[1:] if argv is None else list(argv)
    _parser = _evu_argparse.ArgumentParser(add_help=False)
    _parser.add_argument('--date')
    _parser.add_argument('--cycle')
    _parser.add_argument('--output-root')
    _parsed, _ = _parser.parse_known_args(_argv)
    if _parsed.date and _parsed.cycle and _parsed.output_root:
        start=time.monotonic()
        print('AI cycle lock wait '+_parsed.date+_parsed.cycle,flush=True)
        with cycle_lock(_parsed.output_root, 'ai', _parsed.date, _parsed.cycle):
            print('AI cycle lock acquired after %.1fs'%(time.monotonic()-start),flush=True)
            return _run_cycle_locked(argv)
    return _run_cycle_locked(argv)

if __name__=='__main__':
    raise SystemExit(run())
