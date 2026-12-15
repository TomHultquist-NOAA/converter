#!/usr/bin/env python3
"""GFS v16 (NODD indexed GRIB) and experimental v17 (local GRIB2) -> native 0.25° Zarr.

This pipeline intentionally does not use the 3-km Lambert conversion path, and
has no observations/analysis ingest. Requires Python stdlib and wgrib2 only.
"""
from __future__ import annotations

import argparse
from array import array
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import zlib

# Limit wgrib2 thread contention before importing the shared converter.
for _k in ('OMP_NUM_THREADS', 'OMP_THREAD_LIMIT', 'MKL_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'NUMEXPR_NUM_THREADS'):
    os.environ[_k] = '1'

import perf_monitor
import multi_model_to_zarr_wcoss2 as shared
import gfs_profiles as profiles
import sounding_profiles as sounding
import wcoss2_local_sources as wcoss2_local

core = shared.core
MODELS = ('gfs_v16', 'gfs_v17')
DIFFERENCE_MODELS = ('gfs_diff_v17_v16', 'gfs_diff_v16_analysis', 'gfs_diff_v17_analysis')
CATALOG_MODELS = MODELS + DIFFERENCE_MODELS
# GFSv16 continues six-hourly after F240 for AI/GFS/GEFS comparisons.
# GFSv17, all GFS v16/v17 differences, and the GFS-only display remain F240.
HOURS_STANDARD = tuple(range(0, 241, 3))
HOURS_V16 = HOURS_STANDARD + tuple(range(246, 385, 6))
HOURS = HOURS_V16
TIME_LENGTH = {'gfs_v16': 385, 'gfs_v17': 241}


def prioritize_v16_extended_candidates(candidates, budget):
    """Reserve part of a capped v16 reconcile pass for F246..F384.

    The caller's eligibility/recency ordering is preserved within each group.
    Newest-cycle early leads still receive the majority of task slots, and
    uncapped/manual passes retain their exact original order. GFSv17 is not
    affected.
    """
    if not budget or len(candidates) <= budget:
        return candidates[:budget] if budget else candidates
    early = [hour for hour in candidates if hour <= 240]
    extended = [hour for hour in candidates if hour >= 246]
    if not extended or not early:
        return candidates[:budget]
    late_slots = min(len(extended), max(1, budget // 3))
    # Reserve a majority of the limited slots for F000..F240. The separate
    # priority-fast stage already publishes F000..F006 first.
    selected = early[:budget - late_slots] + extended[:late_slots]
    if len(selected) < budget:
        used = set(selected)
        selected.extend(hour for hour in candidates if hour not in used)
    return selected[:budget]


def operational_map_batch(model, candidates, state, signatures, budget, map_budget):
    """Expand only known-local, new-map work; preserve ordinary fallback/repair.

    A zero budget is an explicit unlimited configuration, not an invitation to
    alter it. Leave small batches combined to avoid needless second decoding.
    """
    if not budget:
        return None
    ready = [h for h in candidates if not state[h] and
             isinstance(signatures.get(h), dict) and signatures[h].get('kind') == 'local']
    if len(ready) < min(budget,18):
        return None
    cap = max(budget, map_budget)
    return (prioritize_v16_extended_candidates(ready, cap) if model == 'gfs_v16'
            else ready[:cap])


def time_length(model):
    return TIME_LENGTH[model]


def allowed_hours(model):
    return HOURS_V16 if model == 'gfs_v16' else HOURS_STANDARD


def store_time_length(store):
    return 385 if 'gfs_v16_' in store.name else 241


def resize_existing_time_axis(store, model, init, compression):
    """Expand older v16 stores *in place*, preserving completed F000-F240.

    Sparse field time chunks remain at one forecast hour; only their Zarr
    metadata changes. Processed and coordinate chunks are rewritten atomically
    with the new time length. Retrying an interrupted migration is safe.
    """
    length = time_length(model)
    if length == 241:return
    previous=json.loads((store/'.zattrs').read_text())
    if int(previous.get('dimensions',{}).get('valid_time',241))==length:
        return
    processed = store/'processed'/'0'
    if processed.is_file():
        raw = zlib.decompress(processed.read_bytes())
        if len(raw) > length:raise ValueError('GFS processed chunk exceeds expected horizon')
        if len(raw) < length:
            core.write_compressed_chunk(processed,raw+bytes(length-len(raw)),compression)
    # For existing stores, all per-hour arrays have chunk size 1; preserve
    # their existing field data and update only the first dimension.
    for folder in store.iterdir():
        if not folder.is_dir():continue
        metadata = folder/'.zarray'
        if not metadata.is_file():continue
        attrs = folder/'.zattrs'
        try:
            dims = json.loads(attrs.read_text()).get('_ARRAY_DIMENSIONS',[]) if attrs.is_file() else []
            array_info = json.loads(metadata.read_text())
        except (OSError,ValueError):continue
        if not dims or dims[0]!='valid_time':continue
        current = int(array_info['shape'][0])
        if current > length:raise ValueError('GFS array time dimension larger than supported horizon: '+str(folder))
        if current == length:continue
        array_info['shape'][0] = length
        if folder.name in ('processed','valid_time','forecast_hour'):
            array_info['chunks'][0] = length
        core.json_write(metadata,array_info)
    # Do not rely on an existing 241-hour coordinate chunk after its metadata
    # has been expanded to 385: readers could otherwise infer wrong times.
    core.write_compressed_chunk(store/'forecast_hour'/'0',core.pack_int16_le(range(length)),compression)
    core.write_compressed_chunk(store/'valid_time'/'0',core.pack_int64_le(
        int((init+dt.timedelta(hours=h)).timestamp()) for h in range(length)),compression)
    attrs = json.loads((store/'.zattrs').read_text())
    attrs['dimensions']['valid_time'] = length
    attrs['forecast_horizon_hours'] = 384
    attrs['late_hour_cadence'] = 'F246-F384 every 6 h; only GFSv16'
    core.json_write(store/'.zattrs',attrs)


# Lon is deliberately 0..360 to make one contiguous subgrid across the dateline.
WEST, EAST, SOUTH, NORTH, STEP = 160.0, 310.0, 5.0, 75.0, 0.25
NX = int(round((EAST - WEST) / STEP)) + 1
NY = int(round((NORTH - SOUTH) / STEP)) + 1
NPTS = NX * NY
FIELD_BYTES = NPTS * 4
V16_BASE = 'https://noaa-gfs-bdp-pds.s3.amazonaws.com'
V17_BASE = '/lfs/h2/emc/gfstemp/emc.global/comroot/retrov17_01_realtime'
V17_ARCHIVE_BASE = '/lfs/h2/emc/gfstemp/emc.global/EVS_archive/retrov17_01'
STORES = re.compile(r'^(gfs_v16|gfs_v17)_(\d{8})_(00|06|12|18)00\.zarr$')
CHUNKS = re.compile(r'^(\d+)\.0\.0$')
# These products are not valid as 3-hour-resolution GFS fields.
EXCLUDE = frozenset(('mxuphl', 'mxuphl_run', 'shear01', 'shear06'))
DERIVED = frozenset(('wspd10', 'wspd300', 'wspd250', 'ptype', 'flightcat'))
# Only APCP and true interval snowfall fields are converted to run totals.
# WEASD/SNOD are state fields and must NOT be accumulated in time.
ACCUM = frozenset(('apcp', 'frozr', 'frzr', 'tsnowp', 'asnow'))
FIELDS = {k: v for k, v in shared.FIELDS.items()
          if k not in EXCLUDE and k not in ('shru01', 'shrv01', 'shru06', 'shrv06')}
# GFS v16 main pgrb2 and v17 pres_a carry surface visibility and
# geopotential height at cloud ceiling. The HGT record is ASL, so convert
# to an AGL ceiling on the SAME native grid using HGT:surface. Native CEIL
# (already AGL), if present, is preferred instead of this fallback.
FIELDS.update({
    'vis': dict(long_name='Surface visibility', short='VIS', level='surface', units='m', product='pres_a'),
    'ceil': dict(long_name='Cloud ceiling above ground', short='CEIL', level='cloud ceiling', units='m', product='pres_a'),
    'hceil': dict(long_name='Cloud ceiling height ASL (intermediate)', short='HGT', level='cloud ceiling', units='gpm', product='pres_a'),
    'hsfc': dict(long_name='Terrain geopotential height ASL (intermediate)', short='HGT', level='surface', units='gpm', product='pres_a'),
    'flightcat': dict(long_name='Flight category (0 VLIFR to 4 VFR)', short='DERIVED', level='surface', units='1', product='derived'),
})
# GFS 0.25° mostly has these in its main pgrb2/pres_a product. All are optional.
# SCP and STP are omitted from shared.FIELDS, for every model group.
# GFS bulk shear and missing SRH are derived from native isobaric winds/heights.
DERIVED_KINEMATICS = ('shear01','shear06','shru01','shrv01','shru06','shrv06','srh01','srh03')
for _name in DERIVED_KINEMATICS:
    FIELDS.setdefault(_name, shared.FIELDS[_name])

# AI/GEFS comparison shares this *existing* GFSv16 catalog and F000 analysis.
# Add only the additional native pressure levels; old Zarr fields and plots
# remain unchanged, with missing GRIB records explicitly absent.
for _pressure in (250, 300, 500):
    FIELDS[f't{_pressure}']=dict(long_name=f'{_pressure}-hPa temperature',short='TMP',level=f'{_pressure} mb',units='K',product='pres_a')
    for _prefix, _short, _units in (('h', 'HGT', 'gpm'), ('u', 'UGRD', 'm s-1'), ('v', 'VGRD', 'm s-1')):
        FIELDS[f'{_prefix}{_pressure}'] = dict(long_name=f'{_pressure}-hPa {_prefix}',
            short=_short,level=f'{_pressure} mb',units=_units,product='pres_a')
FIELDS['t1000'] = dict(long_name='1000-hPa temperature', short='TMP',
    level='1000 mb',units='K',product='pres_a')
FIELDS['h1000'] = dict(long_name='1000-hPa geopotential height',short='HGT',
    level='1000 mb',units='gpm',product='pres_a')
for _component, _short in (('u1000', 'UGRD'), ('v1000', 'VGRD')):
    FIELDS[_component] = dict(long_name='1000-hPa '+_component[0].upper()+' wind',
        short=_short, level='1000 mb', units='m s-1', product='pres_a')
# Pressure-level vertical motion is optional. Never treat geometric w as
# native omega; derivation uses colocated TMP and records its provenance.
for _pressure in (250,1000):
    FIELDS[f'omega{_pressure}']=dict(long_name=f'{_pressure}-hPa pressure vertical velocity',
        short='VVEL',level=f'{_pressure} mb',units='Pa s-1',product='pres_a')
    FIELDS[f'w{_pressure}']=dict(long_name=f'{_pressure}-hPa geometric vertical velocity',
        short='DZDT',level=f'{_pressure} mb',units='m s-1',product='pres_a')
FIELDS['wspd250'] = dict(long_name='250-hPa wind speed',short='DERIVED',
    level='250 mb',units='m s-1',product='derived')


def v16_url(date: str, cycle: str, hour: int, base: str = V16_BASE) -> str:
    return f'{base.rstrip("/")}/gfs.{date}/{cycle}/atmos/gfs.t{cycle}z.pgrb2.0p25.f{hour:03d}'


def v17_path(date: str, cycle: str, hour: int, base: str = V17_BASE) -> Path:
    return Path(base) / f'gfs.{date}' / cycle / 'products/atmos/grib2/0p25' / f'gfs.t{cycle}z.pres_a.0p25.f{hour:03d}.grib2'


def v17_candidate_paths(date: str, cycle: str, hour: int,
                        realtime_base: str = V17_BASE,
                        archive_base: str = V17_ARCHIVE_BASE):
    """Yield distinct native v17 GRIBs, preferring operational before archive.

    Both roots use the exact native cycle/lead structure; the archive is
    observationally immutable and never written to by the converter.
    """
    seen = set()
    for label, base in (('realtime', realtime_base), ('EVS_archive', archive_base)):
        if not base:
            continue
        path = v17_path(date, cycle, hour, base)
        if path in seen:
            continue
        seen.add(path)
        yield label, path


def v17_resolve_source(date: str, cycle: str, hour: int,
                       realtime_base: str = V17_BASE,
                       archive_base: str = V17_ARCHIVE_BASE):
    """Choose the first nonempty file without touching or copying sources."""
    for label, path in v17_candidate_paths(date, cycle, hour, realtime_base, archive_base):
        try:
            if path.is_file() and path.stat().st_size > 0:
                return path, label
        except OSError:
            # A stat/read error must not prevent checking the other root.
            continue
    return None, None


def v17_fingerprint(date: str, cycle: str, hour: int,
                    realtime_base: str = V17_BASE,
                    archive_base: str = V17_ARCHIVE_BASE):
    """Fingerprint the selected native source, not a permanently absent root.

    Missing-only reconciliation must see the archive after the live tree has
    expired. Include the selected source path so a later primary replacement
    will be recognized even if the GRIB sizes/timestamps happen to match.
    A transient stat failure is unknown (retry), not proven missing.
    """
    import source_fingerprint as sf
    uncertain = False
    for label, path in v17_candidate_paths(date, cycle, hour, realtime_base, archive_base):
        signature = sf.local_fingerprint(path)
        if signature is None:
            uncertain = True
        elif signature.get('kind') == 'local':
            return dict(signature, source_root=label, source_path=str(path))
    return None if uncertain else {'kind': 'missing'}


def supplemental_profile_source(model, primary_source):
    """Optional companion GRIB2 holding additional native pressure levels."""
    if model == 'gfs_v16':
        result=str(primary_source).replace('.pgrb2.0p25.', '.pgrb2b.0p25.')
        return Path(result) if isinstance(primary_source,Path) else result
    # Experimental layouts differ; use pres_b only if locally present.
    return Path(str(primary_source).replace('.pres_a.0p25.', '.pres_b.0p25.'))


def additional_profile_records(primary, supplemental):
    """Select only absent native (variable, pressure) pairs; never replace primary."""
    missing = {k: row for k, row in profiles.select(supplemental).items() if k not in primary}
    # Ground-height is available in the primary file and must never be overridden.
    return missing


def native_profile_coverage(primary, supplemental=()):
    """Summarize native sounding records from both products, including RH moisture.

    Report a level as dewpoint-capable only when a temperature record and
    SPFH, DPT, or RH are available at that *same* native pressure. This is an
    inventory audit, not a promise that the underlying samples are nonmissing.
    """
    merged = dict(primary)
    merged.update(additional_profile_records(primary, supplemental))
    levels = {
        component: [p for p in profiles.PRESSURES if (component, p) in merged]
        for component in ('t', 'q', 'u', 'v', 'z', 'omega', 'rh', 'td_native')
    }
    levels['td_capable'] = [p for p in profiles.PRESSURES
        if ('t', p) in merged and any((moisture, p) in merged
                                     for moisture in ('q', 'td_native', 'rh'))]
    return levels


def parse_idx(text: str, total_size: int):
    """S3 .idx and wgrib2 -s both start with record-number:byte-offset."""
    return core.parse_idx(text, total_size)


def choose_records(rows, hour):
    """Match native shortName AND exact level; never substitute neighboring levels."""
    selected = {}
    for name in FIELDS:
        if name in DERIVED or name in ('shear01','shear06','shru01','shrv01','shru06','shrv06') or (hour == 0 and name in ACCUM):
            continue
        rec = shared.choose_field(rows, name, hour, fields=FIELDS)
        if rec is None:
            continue
        if name in ACCUM:
            interval = shared.parse_acc_interval(rec['text'], hour)
            if not isinstance(interval, tuple) or interval[1] != hour or not 0 <= interval[0] < hour or interval[1] - interval[0] < 3:
                # Some records are averages/unknown intervals, not period totals.
                continue
        else:
            interval = None
        selected[name] = (rec, interval)
    return selected


def native_grid_attrs():
    return {
        'GRIB_gridType': 'regular_ll', 'GRIB_Nx': NX, 'GRIB_Ny': NY,
        'GRIB_DxInDegrees': STEP, 'GRIB_DyInDegrees': STEP,
        'GRIB_longitudeOfFirstGridPointInDegrees': WEST,
        'GRIB_latitudeOfFirstGridPointInDegrees': SOUTH,
        'GRIB_longitudeOfLastGridPointInDegrees': EAST,
        'GRIB_latitudeOfLastGridPointInDegrees': NORTH,
    }


def validate_grid_description(grid: str):
    """Fail closed if -small_grib did not crop or if the native spacing changed."""
    shape = re.search(r'\(\s*(\d+)\s*x\s*(\d+)\s*\)', grid)
    if shape is None or (int(shape.group(1)), int(shape.group(2))) != (NX, NY):
        raise ValueError(f'Unexpected cropped GFS grid, expected {NX}x{NY}: {grid[:600]}')
    lat = re.search(r'lat\s+(-?\d+(?:\.\d+)?)\s+to\s+(-?\d+(?:\.\d+)?)\s+by\s+(-?\d+(?:\.\d+)?)', grid, re.I)
    lon = re.search(r'lon\s+(-?\d+(?:\.\d+)?)\s+to\s+(-?\d+(?:\.\d+)?)\s+by\s+(-?\d+(?:\.\d+)?)', grid, re.I)
    if lat is None or lon is None:
        raise ValueError('Missing latitude/longitude bounds in cropped GFS grid: ' + grid[:600])
    lat_start, lat_end, dy = map(float, lat.groups())
    lon_start, lon_end, dx = map(float, lon.groups())
    # GRIB's first/last point may follow north-to-south scan order; the IEEE
    # output is explicitly converted to WE:SN below. Also accept -50° = 310°E.
    if not (abs(min(lat_start,lat_end)-SOUTH)<.005 and
            abs(max(lat_start,lat_end)-NORTH)<.005 and abs(abs(dy)-STEP)<.005 and
            abs((lon_start % 360)-WEST)<.005 and
            abs((lon_end % 360)-EAST)<.005 and abs(abs(dx)-STEP)<.005):
        raise ValueError('Cropped GFS domain does not match the configured un-interpolated grid')


@perf_monitor.timed_task('gfs_local_acquisition', include_metrics=False)
def local_selected_grib(source: Path, rows, selection, target: Path):
    """Copy complete message ranges from a local v17 GRIB2, no external GRIB tools."""
    targets = sorted((v[0] for v in selection.values()), key=lambda row: row['msg'])
    with source.open('rb') as stream, target.open('wb') as dest:
        for rec in targets:
            n = rec['end'] - rec['offset'] + 1
            if n <= 0:
                raise ValueError('Invalid local GRIB2 byte range')
            stream.seek(rec['offset'])
            data = stream.read(n)
            if len(data) != n:
                raise IOError('Short local GRIB2 record read')
            dest.write(data)
    return targets


@perf_monitor.timed_task('gfs_range_acquisition', include_metrics=False)
def fetch_v16_grib(client, url, rows, selection, target: Path):
    reqs = [{'record': rec} for rec, _ in selection.values()]
    reqs.sort(key=lambda x: x['record']['msg'])
    core.download_partial(client, url, reqs, target)
    return [r['record'] for r in reqs]


@perf_monitor.timed_task('gfs_grib_decode', include_metrics=False)
def cropped_ieee(wgrib2, selected: Path, cropped: Path, ieee: Path, count: int):
    # -small_grib preserves the input grid points and native spacing. -new_grid
    # must NOT be used: it may interpolate the data and would inflate output.
    subprocess.run([wgrib2, str(selected), '-small_grib', f'{WEST:g}:{EAST:g}',
                    f'{SOUTH:g}:{NORTH:g}', str(cropped)], check=True,
                   stdout=subprocess.DEVNULL)
    if not cropped.is_file() or cropped.stat().st_size < 16:
        raise RuntimeError('wgrib2 did not produce a cropped GRIB2 file')
    proc = subprocess.run([wgrib2, str(cropped), '-d', '1', '-grid'], check=True,
                          text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    validate_grid_description(proc.stdout)
    core.decode_to_ieee(wgrib2, cropped, ieee)
    if ieee.stat().st_size != count * FIELD_BYTES:
        raise RuntimeError(f'Unexpected IEEE output bytes ({ieee.stat().st_size} != {count*FIELD_BYTES}); crop mismatch')


def arrfloat(raw):
    out = array('f')
    out.frombytes(raw)
    if sys.byteorder != 'little':
        out.byteswap()
    if len(out) != NPTS:
        raise ValueError('Invalid regional GFS float array')
    return out


def packfloat(data):
    if sys.byteorder != 'little':
        data.byteswap()
    return data.tobytes()


def combine_accums(prior: bytes, current: bytes):
    a, b = arrfloat(prior), arrfloat(current)
    return packfloat(array('f', (x + y if math.isfinite(x) and math.isfinite(y) else math.nan
                                for x, y in zip(a, b))))


def derive_wind_speed(u, v):
    return shared.decode_wspd(u, v)


def derive_ptype(raws):
    a = {k: arrfloat(v) for k, v in raws.items()}
    out = bytearray(NPTS)
    for i in range(NPTS):
        flags = (a['crain'][i] > .5, a['csnow'][i] > .5,
                 a['cfrzr'][i] > .5, a['cicep'][i] > .5)
        n = sum(flags)
        out[i] = 5 if n > 1 else next((j + 1 for j, hit in enumerate(flags) if hit), 0)
    return bytes(out)


def create_store(store: Path, model: str, date: str, cycle: str, compression: int):
    store.mkdir(parents=True, exist_ok=True)
    init = shared.iso_init(date, cycle)
    attrs = {
        'model': 'GFS v16' if model == 'gfs_v16' else 'GFS v17',
        'model_id': model, 'domain': 'North America / Alaska / Hawaii / Puerto Rico',
        'grid_spacing_degrees': STEP, 'grid_order': 'WE:SN',
        'native_grid': True, 'regridded': False,
        'init_time': init.strftime('%Y-%m-%dT%H:%M:%SZ'),
        'source': 'NODD 0.25-degree GFS GRIB2' if model == 'gfs_v16' else 'Locally available GFS v17 pres_a 0.25-degree GRIB2',
        'viewer_hint': 'regular latlon; 0..360 longitude; WE:SN',
        'dimensions': {'valid_time': time_length(model), 'y': NY, 'x': NX},
        **native_grid_attrs(),
    }
    if (store / '.zattrs').is_file():
        previous = json.loads((store / '.zattrs').read_text())
        if previous.get('model_id') != model or previous.get('init_time') != attrs['init_time'] or any(
                previous.get(k) != v for k, v in native_grid_attrs().items()):
            raise ValueError('Existing GFS store metadata incompatible with selected domain; refusing overwrite')
        resize_existing_time_axis(store,model,init,compression)
    else:
        core.json_write(store / '.zgroup', {'zarr_format': 2})
        core.json_write(store / '.zattrs', attrs)
    hours = time_length(model)
    core.ensure_array(store, 'processed', (hours,), (hours,), '|u1', 0,
                      {'_ARRAY_DIMENSIONS': ['valid_time']}, compression)
    coordinates = [
        ('valid_time', '<i8', core.pack_int64_le(int((init + dt.timedelta(hours=h)).timestamp()) for h in range(hours)), 'seconds since 1970-01-01'),
        ('forecast_hour', '<i2', core.pack_int16_le(range(hours)), 'hours'),
        ('latitude', '<f4', packfloat(array('f', (SOUTH + STEP * i for i in range(NY)))), 'degrees_north'),
        ('longitude', '<f4', packfloat(array('f', (WEST + STEP * i for i in range(NX)))), 'degrees_east'),
    ]
    for name, dtype, data, units in coordinates:
        length = hours if name in ('valid_time', 'forecast_hour') else NY if name == 'latitude' else NX
        dimension = 'valid_time' if name in ('valid_time','forecast_hour') else 'y' if name == 'latitude' else 'x'
        core.ensure_array(store, name, (length,), (length,), dtype, None,
                          {'_ARRAY_DIMENSIONS': [dimension], 'units': units}, compression)
        if not (store / name / '0').is_file():
            core.write_compressed_chunk(store / name / '0', data, compression)
    if not (store / 'processed' / '0').exists():
        core.write_compressed_chunk(store / 'processed' / '0', bytes(hours), compression)


def ensure_field(store, name, compression):
    spec = FIELDS.get(name, {})
    dtype = '|u1' if name == 'ptype' else '<f4'
    attrs = {'_ARRAY_DIMENSIONS': ['valid_time', 'y', 'x'],
             'long_name': spec.get('long_name', 'Precipitation type' if name == 'ptype' else name),
             'units': spec.get('units', '1'),
             'GRIB_shortName': ('model-native (per-hour inventory)' if name=='mslp' else spec.get('short', 'DERIVED')),
             'GRIB_level': spec.get('level', 'derived')}
    if name=='mslp':
        attrs.update({'GRIB_preferred_shortName':'MSLET',
                      'GRIB_acceptable_shortNames':list(shared.MSLP_PREFERENCE),
                      'actual_source':'per-hour manifest mslp_source_inventory'})
    if name == 'ceil':
        attrs.update({'height_reference':'AGL', 'provenance':'Native CEIL, or same-hour HGT:cloud ceiling ASL minus HGT:surface ASL'})
    if name == 'flightcat':
        attrs.update({'category_labels':['VLIFR','LIFR','IFR','MVFR','VFR'],
                      'derived_from':['vis','ceil'],
                      'provenance':'Most restrictive same-hour visibility or AGL cloud ceiling'})
    if name.startswith('omega') and name[5:].isdigit():
        attrs.update({'GRIB_shortName':'VVEL or derived from DZDT',
                      'provenance':'Native pressure omega where supplied; otherwise same-hour DZDT/TMP (and optional SPFH) hydrostatic conversion'})
    if name in DERIVED_KINEMATICS:
        attrs['provenance'] = ('Native GRIB2 when available; derived from native vertical profiles otherwise'
                               if name.startswith('srh') else 'Derived from native isobaric winds and AGL heights')
    core.ensure_array(store, name, (store_time_length(store), NY, NX), (1, NY, NX), dtype,
                      0 if name == 'ptype' else 'NaN', attrs, compression)


def read_status(store):
    n=store_time_length(store)
    chunk=store/'processed'/'0'
    if not chunk.is_file():return bytearray(n)
    old=bytearray(zlib.decompress(chunk.read_bytes()))
    if len(old)>n:raise ValueError('Unexpected processed time dimension for '+str(store))
    return old+bytearray(n-len(old))


def manifest_path(work_root, store):
    return work_root / 'gfs_manifests' / (store.name + '.json')


def load_manifest(work_root, store):
    path = manifest_path(work_root, store)
    if path.is_file():
        return json.loads(path.read_text())
    return {'schema': 1, 'store': store.name, 'hours': {}}


def write_manifest(work_root, store, manifest):
    core.json_write(manifest_path(work_root, store), manifest)


@perf_monitor.timed_task('gfs_forecast_hour', lambda a,k: '%s %s%s F%03d' % (a[0], a[1], a[2], a[3]))
def process_hour(model, date, cycle, hour, v17_root, v16_root, wgrib2, timeout, retries, profile_enabled=True, profile_only=False, aviation_only=False, missing_only_fields=None, mslp_only=False, v17_archive_root=V17_ARCHIVE_BASE):
    """Worker phase: I/O and decoding only. Coordinator commits chunks atomically."""
    client = core.HTTPClient(timeout=timeout, retries=retries)
    with tempfile.TemporaryDirectory(prefix=f'gfs_{model}_{date}_{cycle}_{hour:03d}_') as temp:
        work = Path(temp)
        selected, cropped, ieee = (work / s for s in ('selected.grib2', 'cropped.grib2', 'regional.ieee'))
        if model == 'gfs_v16':
            source = (wcoss2_local.gfs_v16(date, cycle, hour) or
                      v16_url(date, cycle, hour, v16_root))
            try:
                if isinstance(source, Path):
                    text, size = wcoss2_local.stable_index(source, wgrib2)
                else:
                    text = client.text(source + '.idx')
                    size = client.size(source)
            except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as exc:
                return {'hour': hour, 'status': 'unavailable', 'reason': str(exc)}
            rows = parse_idx(text, size)
        else:
            source, source_root = v17_resolve_source(date, cycle, hour, v17_root, v17_archive_root)
            if source is None:
                return {'hour': hour, 'status': 'unavailable',
                        'reason': 'v17 GRIB2 absent from realtime and EVS_archive roots'}
            logging.info('gfs_v17 %s%s F%03d input=%s source=%s',
                         date, cycle, hour, source_root, source)
            result = subprocess.run([wgrib2, str(source), '-s'], check=True, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            rows = parse_idx(result.stdout, source.stat().st_size)
        requested = choose_records(rows, hour)
        if mslp_only:
            # Refill only the existing pressure chunk, never other fields or profiles.
            requested = {k:v for k,v in requested.items() if k=='mslp'}
        if aviation_only:
            # Targeted repair of historic completed forecast hours. Never
            # refetch pressure profiles, accumulation fields or other maps.
            requested = {k:v for k,v in requested.items() if k in ('vis','ceil','hceil','hsfc')}
        if missing_only_fields is not None:
            # Inventory first, but fetch only native records whose output
            # chunks are absent from an already processed hour.  This keeps
            # cron lookback reconciliation from downloading complete fields.
            wanted = set(missing_only_fields)
            if profile_only:
                wanted.update(('psfc','t2m','dpt2m','u10','v10',
                               'ustm','vstm','srh01','srh03'))
            requested = {k:v for k,v in requested.items() if k in wanted}
        elif profile_only:
            # Existing map hour is intact. Reuse only near-surface/map inputs
            # needed to complete the missing sounding and shear diagnostics.
            requested = {k:v for k,v in requested.items() if k in
                         ('psfc','t2m','dpt2m','u10','v10','ustm','vstm','srh01','srh03')}
        profile_requests = profiles.select(rows) if profile_enabled else {}
        if not requested and not profile_requests:
            return {'hour': hour, 'status': 'unavailable', 'reason': ('no aviation fields in GFS inventory' if aviation_only else 'no supported GFS fields in inventory')}
        # A single native message can satisfy a map and a profile field.
        # Fetch it just once and dispatch the one decoded array to both.
        by_message = {}
        for name,(rec,interval) in requested.items():
            by_message.setdefault(rec['msg'],{'row':rec,'map':[],'profile':[]})['map'].append((name,interval))
        for key,rec in profile_requests.items():
            by_message.setdefault(rec['msg'],{'row':rec,'map':[],'profile':[]})['profile'].append(key)
        unique = {str(msg):(item['row'],None) for msg,item in by_message.items()}
        ordered = (local_selected_grib(source, rows, unique, selected)
                   if isinstance(source, Path) else
                   fetch_v16_grib(client, source, rows, unique, selected))
        cropped_ieee(wgrib2, selected, cropped, ieee, len(ordered))
        # The message order in the regional binary is identical to ordered.
        raw = {}
        profile_raw = {}
        with ieee.open('rb') as inp:
            for row in ordered:
                data = inp.read(FIELD_BYTES)
                if len(data) != FIELD_BYTES:
                    raise IOError('Unexpected EOF from cropped GFS IEEE data')
                item = by_message[row['msg']]
                for name,interval in item['map']:
                    raw[name] = (data,interval)
                for key in item['profile']:
                    profile_raw[key] = data
        # The primary pgrb2/pres_a inventory is not a complete pressure-level
        # sounding. Fetch optional companion native records *only* for levels
        # missing from the primary inventory. Map fields remain primary-only.
        supplement_count = 0
        if profile_enabled:
            extra_source = supplemental_profile_source(model, source)
            if model=='gfs_v16' and isinstance(source,Path) and not extra_source.is_file():
                extra_source=supplemental_profile_source(model,v16_url(date,cycle,hour,v16_root))
            try:
                if isinstance(extra_source, Path) and extra_source.is_file() and extra_source.stat().st_size:
                    extra_text, extra_size = wcoss2_local.stable_index(extra_source, wgrib2)
                    extra_rows = parse_idx(extra_text, extra_size)
                elif isinstance(extra_source, str):
                    extra_text = client.text(extra_source + '.idx')
                    extra_size = client.size(extra_source)
                    extra_rows = parse_idx(extra_text, extra_size)
                elif extra_source.is_file() and extra_source.stat().st_size:
                    inv = subprocess.run([wgrib2, str(extra_source), '-s'], check=True,
                        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    extra_rows = parse_idx(inv.stdout, extra_source.stat().st_size)
                else:
                    extra_rows = []
                missing = additional_profile_records(profile_requests, extra_rows)
                if missing:
                    extra_selection = {str(i): (rec, None) for i, rec in enumerate(missing.values())}
                    extra_selected, extra_cropped, extra_ieee = (
                        work / f'supplement_{suffix}' for suffix in ('selected.grib2', 'cropped.grib2', 'regional.ieee'))
                    extra_ordered = (fetch_v16_grib(client, extra_source, extra_rows, extra_selection, extra_selected)
                        if isinstance(extra_source, str) else local_selected_grib(extra_source, extra_rows, extra_selection, extra_selected))
                    cropped_ieee(wgrib2, extra_selected, extra_cropped, extra_ieee, len(extra_ordered))
                    keys_by_msg = {rec['msg']: key for key, rec in missing.items()}
                    with extra_ieee.open('rb') as inp:
                        for row in extra_ordered:
                            data = inp.read(FIELD_BYTES)
                            if len(data) != FIELD_BYTES:
                                raise IOError('Unexpected EOF in supplemental GFS pressure profile')
                            profile_raw[keys_by_msg[row['msg']]] = data
                    supplement_count = len(extra_ordered)
                coverage = native_profile_coverage(profile_requests, extra_rows)
                logging.info('%s F%03d native profile coverage after companion: '
                             'T=%d Td-capable=%d U=%d V=%d HGT=%d VVEL=%d of %d levels; '
                             'supplemental RH=%d',
                             model, hour, len(coverage['t']), len(coverage['td_capable']),
                             len(coverage['u']), len(coverage['v']), len(coverage['z']),
                             len(coverage['omega']), len(profiles.PRESSURES), len(coverage['rh']))
            except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError,
                    subprocess.CalledProcessError) as exc:
                logging.warning('%s F%03d supplemental pressure levels unavailable: %s', model, hour, exc)
        return {'hour': hour, 'status': 'complete', 'fields': raw,
                'mslp_source_inventory':requested['mslp'][0]['text'] if 'mslp' in requested else None,
                'profile_fields':profile_raw, 'profile_only':profile_only,
                'source': str(source), 'selected': len(ordered), 'supplemental_profile_records': supplement_count}


@perf_monitor.timed_task('gfs_zarr_commit', lambda a,k: '%s F%03d' % (a[0].name, a[2]['hour']))
def commit_hour(store, work, result, compression, preserve_existing=False):
    hour = result['hour']
    raw = result['fields']
    committed = []
    pending = {}
    # Raw intervals are persisted so that later backfill can reconstruct totals.
    from aviation_fields import sanitize_native_meters, ceiling_agl_bytes, flight_category_bytes
    for name, (data, interval) in raw.items():
        if name in ('hceil','hsfc'):
            # Intermediate source HGT never needs publishing as a new map field.
            continue
        if name in ('vis','ceil'):
            data = sanitize_native_meters(data, name)
        if name in ACCUM:
            start, end = interval
            # Keep the actual interval separately; never label interval-only GRIB as run total.
            interval_path = store / '.accum_intervals' / name / f'{hour}.zlib'
            core.write_compressed_chunk(interval_path, data, compression)
            pending[name] = [start, end]
            if start != 0:
                previous = store / name / f'{start}.0.0'
                if not previous.is_file():
                    continue
                data = combine_accums(zlib.decompress(previous.read_bytes()), data)
        if preserve_existing and (store / name / f'{hour}.0.0').is_file():
            continue
        ensure_field(store, name, compression)
        core.write_compressed_chunk(store / name / f'{hour}.0.0', data, compression)
        committed.append(name)
    from upper_air_moisture import derive_dewpoint_bytes
    for pressure in (700,850,925):
        name=f'td{pressure}'
        if name not in raw and f'q{pressure}' in raw and f't{pressure}' in raw:
            ensure_field(store,name,compression)
            core.write_compressed_chunk(store/name/f'{hour}.0.0',
                derive_dewpoint_bytes(raw[f'q{pressure}'][0],raw[f't{pressure}'][0],pressure),compression)
            committed.append(name)
    from vertical_motion import derive_stored_omega
    for pressure in (250,300,500,700,850,925,1000):
        name=f'omega{pressure}'
        # Never overwrite a valid native VVEL or a previously published hour.
        result=derive_stored_omega(store,hour,pressure,compression,
            core.write_compressed_chunk,before_write=lambda p:ensure_field(store,f'omega{p}',compression))
        if result:committed.append(name)
    for output, u, v in (('wspd10', 'u10', 'v10'), ('wspd300', 'u300', 'v300'), ('wspd250', 'u250', 'v250')):
        if u in raw and v in raw:
            ensure_field(store, output, compression)
            core.write_compressed_chunk(store / output / f'{hour}.0.0',
                                        derive_wind_speed(raw[u][0], raw[v][0]), compression)
            committed.append(output)
    if all(name in raw for name in ('crain', 'csnow', 'cfrzr', 'cicep')):
        ensure_field(store, 'ptype', compression)
        core.write_compressed_chunk(store / 'ptype' / f'{hour}.0.0',
                                    derive_ptype({k: raw[k][0] for k in ('crain', 'csnow', 'cfrzr', 'cicep')}), compression)
        committed.append('ptype')
    # Native CEIL (AGL) wins when available, otherwise convert the two
    # co-located ASL HGT messages; do not expose ASL heights as ceiling.
    ceiling = raw.get('ceil', (None,))[0]
    if ceiling is None and 'hceil' in raw and 'hsfc' in raw:
        ceiling = ceiling_agl_bytes(raw['hceil'][0], raw['hsfc'][0])
        ensure_field(store,'ceil',compression)
        core.write_compressed_chunk(store/'ceil'/f'{hour}.0.0',ceiling,compression)
        committed.append('ceil')
    elif ceiling is not None:
        ceiling = sanitize_native_meters(ceiling,'ceil')
    vis = sanitize_native_meters(raw['vis'][0],'vis') if 'vis' in raw else None
    category = flight_category_bytes(vis,ceiling)
    if category is not None:
        ensure_field(store,'flightcat',compression)
        core.write_compressed_chunk(store/'flightcat'/f'{hour}.0.0',category,compression)
        committed.append('flightcat')
    return committed, pending


def backfill_gfs_flight_categories(store, hours, manifest, compression):
    """Derive missing codes from existing native-grid vis/ceil without GRIB I/O."""
    from aviation_fields import flight_category_bytes
    repaired = []
    for hour in hours:
        target = store/'flightcat'/f'{hour}.0.0'
        if target.is_file():
            continue
        available = {}
        for field in ('vis','ceil'):
            path = store/field/f'{hour}.0.0'
            if path.is_file():
                available[field] = zlib.decompress(path.read_bytes())
        value = flight_category_bytes(available.get('vis'),available.get('ceil'))
        if value is None:
            continue
        ensure_field(store,'flightcat',compression)
        core.write_compressed_chunk(target,value,compression)
        row=manifest['hours'].setdefault(str(hour),{})
        row['fields']=sorted(set(row.get('fields',[]))|{'flightcat'})
        repaired.append(hour)
    return repaired


GFS_RECONCILE_REVISION = 1  # Increment if native field selection semantics change.


def gfs_source_fingerprint(model,date,cycle,hour,v16_base,v17_root,timeout,retries,v17_archive_root=V17_ARCHIVE_BASE):
    import source_fingerprint as sf
    if model == 'gfs_v17':
        return v17_fingerprint(date,cycle,hour,v17_root,v17_archive_root)
    local=wcoss2_local.gfs_v16(date,cycle,hour)
    if local is not None:return sf.local_fingerprint(local)
    client = core.HTTPClient(timeout=timeout,retries=retries)
    return sf.remote_fingerprint(client,v16_url(date,cycle,hour,v16_base))


def gfs_reconcile_needed(store,hour,manifest_hour,signature,missing=None):
    """Revisit missing chunks if source or requested field coverage changed."""
    if missing is None:
        missing=missing_gfs_native_fields(store,hour)
    if not missing:
        return False
    if signature is None or manifest_hour.get('reconcile_revision') != GFS_RECONCILE_REVISION:
        return True
    return (manifest_hour.get('reconcile_source_fingerprint') != signature or
            manifest_hour.get('reconcile_missing_fields') != list(missing))


def reconciled_gfs_status(existing_status, was_processed, profile_exists,
                          profile_written, skip_profiles):
    """Missing-field retries must not demote an already-completed GFS hour."""
    if skip_profiles or profile_written or (was_processed and
        (existing_status == 'complete' or profile_exists)):
        return 'complete'
    return 'profile_missing'


def missing_gfs_native_fields(store, hour):
    """Find all absent native output chunks in an existing GFS forecast hour.

    `hceil`/`hsfc` are temporary HGT source records and should only be
    requested when AGL CEIL itself is missing. Derived fields are repaired
    independently, never requested as non-existent GRIB messages.
    """
    missing = []
    for name in FIELDS:
        if name in DERIVED or name in DERIVED_KINEMATICS:
            continue
        if hour == 0 and name in ACCUM:
            continue
        if name in ('hceil', 'hsfc') and (store/'ceil'/f'{hour}.0.0').is_file():
            continue
        if name in ('hceil', 'hsfc') or not (store/name/f'{hour}.0.0').is_file():
            missing.append(name)
    return tuple(missing)


def refresh_gfs_flight_category(store, hour, compression):
    """Recompute category if source visibility or ceiling was added later."""
    from aviation_fields import flight_category_bytes
    source = {}
    for field in ('vis', 'ceil'):
        path = store/field/f'{hour}.0.0'
        if path.is_file():
            source[field] = zlib.decompress(path.read_bytes())
    if not source:
        return False
    value = flight_category_bytes(source.get('vis'),source.get('ceil'))
    if value is None:
        return False
    ensure_field(store, 'flightcat', compression)
    core.write_compressed_chunk(store/'flightcat'/f'{hour}.0.0',value,compression)
    return True


def needs_gfs_aviation_repair(store,hour):
    """True when an already-processed hour lacks source VIS or CEIL."""
    return not (store/'vis'/f'{hour}.0.0').is_file() or not (store/'ceil'/f'{hour}.0.0').is_file()


def recover_pending_accums(store, manifest, compression):
    changed = False
    for hour_text, entry in sorted(manifest['hours'].items(), key=lambda item: int(item[0])):
        hour = int(hour_text)
        for name, interval in entry.get('pending', {}).items():
            target = store / name / f'{hour}.0.0'
            if target.is_file():
                continue
            start, end = interval
            if end != hour:
                continue
            staged = store / '.accum_intervals' / name / f'{hour}.zlib'
            earlier = store / name / f'{start}.0.0'
            if not staged.is_file() or (start != 0 and not earlier.is_file()):
                continue
            data = zlib.decompress(staged.read_bytes())
            if start:
                data = combine_accums(zlib.decompress(earlier.read_bytes()), data)
            ensure_field(store, name, compression)
            core.write_compressed_chunk(target, data, compression)
            entry.setdefault('fields', []).append(name)
            entry['fields'] = sorted(set(entry['fields']))
            changed = True
    return changed


def scan_stores(output_root, protected=(), retention_days=7, explicitly_saved_cases=None,
                only_stores=None):
    if explicitly_saved_cases is None:
        explicitly_saved_cases = frozenset(protected)
    from ai_reference_retention import retain_gfs_v16
    now = dt.datetime.now(dt.timezone.utc)
    cutoff = now - dt.timedelta(days=retention_days)
    results = {m: [] for m in CATALOG_MODELS}
    # The dedicated publisher has already identified which stores received
    # new acknowledged chunks. Retain validated catalog entries for the rest,
    # rather than reopening every Zarr chunk directory after each 2-min poll.
    if only_stores is not None:
        cache={}
        try:
            for model in CATALOG_MODELS:
                obj=json.loads((output_root / ('catalog_'+model+'.json')).read_text())
                entries=obj['datasets']
                if not isinstance(entries,list):raise ValueError('Invalid catalog cache')
                cache[model]=entries
        except (OSError,ValueError,KeyError,TypeError):
            only_stores=None  # First run / damaged cache: fully reconcile.
        if only_stores is not None:
            changed={Path(path).stem for path in only_stores}
            for model,entries in cache.items():
                for entry in entries:
                    name=entry.get('path','') if isinstance(entry,dict) else ''
                    match=re.fullmatch(r'(gfs_v16|gfs_v17|gfs_diff_v17_v16|gfs_diff_v16_analysis|gfs_diff_v17_analysis)_(\d{8})_(00|06|12|18)00\.zarr',name)
                    if not match or match.group(1)!=model or Path(name).stem in changed:
                        continue
                    st=output_root / name
                    if not st.is_dir() or st.is_symlink():continue
                    if (shared.iso_init(match.group(2),match.group(3)) < cutoff
                        and name not in protected and not retain_gfs_v16(name, now) and not
                        (model.startswith('gfs_diff_') and any(
                            '%s_%s_%s00.zarr'%(m,match.group(2),match.group(3)) in protected
                            for m in MODELS))):continue
                    results[model].append(dict(entry,is_case=name in protected and name in explicitly_saved_cases))
    to_scan=(sorted(list(output_root.glob('gfs_v*.zarr')) + list(output_root.glob('gfs_diff_*.zarr')))
             if only_stores is None else sorted(map(Path,only_stores)))
    for store in to_scan:
        match = re.fullmatch(r'(gfs_v16|gfs_v17|gfs_diff_v17_v16|gfs_diff_v16_analysis|gfs_diff_v17_analysis)_(\d{8})_(00|06|12|18)00\.zarr', store.name)
        if not match or store.is_symlink() or not store.is_dir():
            continue
        model, day, cc = match.groups()
        if shared.iso_init(day, cc) < cutoff and store.name not in protected and not retain_gfs_v16(store.name, now) and not (model.startswith('gfs_diff_') and any(f'{m}_{day}_{cc}00.zarr' in protected for m in MODELS)):
            continue
        try:
            attrs = json.loads((store / '.zattrs').read_text())
            complete = {i for i, state in enumerate(read_status(store)) if state}
            if not complete:
                continue
            variables = []
            for path in sorted(store.iterdir()):
                if not path.is_dir() or not (path / '.zarray').is_file() or path.name in ('processed', 'forecast_hour', 'valid_time', 'latitude', 'longitude'):
                    continue
                md = json.loads((path / '.zarray').read_text())
                hours = sorted(int(m.group(1)) for child in path.iterdir()
                               if child.is_file() and (m := CHUNKS.fullmatch(child.name)) and int(m.group(1)) in complete)
                if hours:
                    variables.append({'name': path.name, 'shape': md['shape'], 'chunks': md['chunks'],
                                      'dtype': md['dtype'], 'compressor': md['compressor'],
                                      'attrs': json.loads((path / '.zattrs').read_text()),
                                      'available_hours': hours})
            if variables:
                results[model].append({'id': store.stem, 'path': store.name,
                                       'model': attrs['model'], 'domain': attrs['domain'],
                                       'init_time': attrs['init_time'], 'grid': native_grid_attrs(),
                                       'variables': variables, 'is_case': store.name in protected and store.name in explicitly_saved_cases})
        except (OSError, ValueError, KeyError, zlib.error) as exc:
            logging.warning('Skipping incomplete GFS catalog store %s: %s', store, exc)
    for model in CATALOG_MODELS:
        results[model].sort(key=lambda e: e['init_time'], reverse=True)
        core.json_write(output_root / f'catalog_{model}.json', {
            'schema': 'rrfs-zarr-viewer-1',
            'generated_utc': dt.datetime.now(dt.timezone.utc).isoformat(),
            'datasets': results[model]})
    return results


def explicit_case_stores(path):
    import json
    from retention_policy import ALL_PROTECTED_MODELS
    cfg=json.loads(Path(path).read_text(encoding='utf-8'))
    result=set()
    for item in cfg.get('protected_cycles', []):
        if isinstance(item,str):
            date,cycle=item.split('_');models=ALL_PROTECTED_MODELS
        else:
            date,cycle=item['date'],item['cycle'];models=item.get('models',ALL_PROTECTED_MODELS)
        for model in models:
            result.add(f'{model}_{date}_{cycle}00.zarr')
    return frozenset(result)


def clean_local(output, work, protected, days=7, dry_run=False, now=None):
    from ai_reference_retention import retain_gfs_v16
    now = now or dt.datetime.now(dt.timezone.utc)
    cutoff = now - dt.timedelta(days=days)
    removed = []
    for root, pattern in ((output, 'gfs_v*.zarr'),(output,'gfs_diff_*.zarr'),(output,'sounding_gfs_v*.zarr'),
                          (work / 'gfs_manifests', 'gfs_v*.zarr.json'),
                          (work / '.published', 'gfs_v*.zarr.json'),
                          (work / '.published', 'gfs_diff_*.zarr.json'),
                          (work / '.published', 'sounding_gfs_v*.zarr.json'),
                          (work, 'gfs_v*.tar'),(work,'gfs_diff_*.tar'),
                          (work,'sounding_gfs_v*.tar')):
        if root.is_symlink() or not root.is_dir():
            continue
        for candidate in sorted(root.glob(pattern)):
            stem = candidate.name[:-5] if candidate.name.endswith('.json') else candidate.name
            if stem.endswith('.delta.tar'):
                stem = stem[:-10] + '.zarr'
            elif stem.endswith('.tar'):
                stem = stem[:-4] + '.zarr'
            profile_stem=stem.startswith('sounding_')
            match = re.fullmatch(r'(?:gfs_v16|gfs_v17|gfs_diff_v17_v16|gfs_diff_v16_analysis|gfs_diff_v17_analysis)_(\d{8})_(00|06|12|18)00\.zarr', stem[9:] if profile_stem else stem)
            if (not match or candidate.is_symlink() or
                    shared.iso_init(match.group(1), match.group(2)) >= cutoff or
                    ((stem[9:] if profile_stem else stem) in protected or (stem.startswith('gfs_diff_') and any(f'{m}_{match.group(1)}_{match.group(2)}00.zarr' in protected for m in MODELS)))):
                continue
            if root == output and retain_gfs_v16(candidate.name, now):
                continue  # whole existing forecast store, temporary F000 safeguard
            removed.append(str(candidate))
            if not dry_run:
                if candidate.is_dir():
                    shutil.rmtree(candidate)
                elif candidate.is_file():
                    candidate.unlink()
    return removed


@perf_monitor.timed_task('gfs_catalog_publication')
def publish_catalogs_only(output, work, host, remote_dir):
    """Publish GFS source and comparison catalogs after cleanup."""
    import shlex
    import publish_transport
    shared.validate_publisher(host, remote_dir)
    for model in CATALOG_MODELS:
        source = output / f'catalog_{model}.json'
        if not source.is_file():
            continue
        target = f'.{source.name}.{os.getpid()}.incoming'
        from evu_catalog_commit import publish_model_catalog
        publish_model_catalog(source,work,host,remote_dir)



@perf_monitor.timed_task('gfs_store_publication')
def publish_stores(output, work, host, remote_dir, paths):
    shared.validate_publisher(host, remote_dir)
    for store in paths:
        match = re.fullmatch(r'(gfs_v16|gfs_v17|gfs_diff_v17_v16|gfs_diff_v16_analysis|gfs_diff_v17_analysis)_(\d{8})_(00|06|12|18)00\.zarr', store.name)
        if not match: raise ValueError('Unexpected GFS publication store: '+store.name)
        model = match.group(1)
        shared._publish_delta(store, None, work, host, remote_dir)


@perf_monitor.timed_task('gfs_remote_cleanup')
def cleanup_remote(host, remote_dir, protected, days, dry_run=False, purge_differences=False, retained_differences=()):
    """Delegate to a narrow allowlist; prevent directory traversal/symlink deletion."""
    import shlex
    import publish_transport
    shared.validate_publisher(host, remote_dir)
    from ai_reference_retention import cutoff as ai_cutoff
    now=dt.datetime.now(dt.timezone.utc)
    cutoff = (now - dt.timedelta(days=days)).strftime('%Y%m%d%H')
    reference_cutoff=ai_cutoff(now).strftime('%Y%m%d%H')
    script = r'''import pathlib, re, shutil, sys
root=pathlib.Path(sys.argv[1]); cutoff=sys.argv[2]; dry=sys.argv[3]=='1'; protected=set(sys.argv[4].split(','))
pattern=re.compile(r'^(?:sounding_)?(gfs_v16|gfs_v17|gfs_diff_v17_v16|gfs_diff_v16_analysis|gfs_diff_v17_analysis)_(\d{8})_(00|06|12|18)00\.zarr$')
stale=re.compile(r'^\.(?:sounding_)?(gfs_v16|gfs_v17|gfs_diff_v17_v16|gfs_diff_v16_analysis|gfs_diff_v17_analysis)_(\d{8})_(00|06|12|18)00(?:\.delta)?\.tar\.incoming$')
if root.name!='data' or root.is_symlink() or not root.is_dir(): raise SystemExit('unsafe GFS remote root')
for p in root.iterdir():
 m=pattern.fullmatch(p.name)
 if m and p.name.startswith('gfs_v16_') and (m.group(2)+m.group(3))>=sys.argv[6]:continue
 if m and not p.is_symlink() and (m.group(2)+m.group(3))<cutoff and (p.name[9:] if p.name.startswith('sounding_') else p.name) not in protected and not (m.group(1).startswith('gfs_diff_') and any(f'{model}_{m.group(2)}_{m.group(3)}00.zarr' in protected for model in ('gfs_v16','gfs_v17'))) and p.is_dir():
  print(('WOULD REMOVE ' if dry else 'REMOVE ')+str(p))
  if not dry:shutil.rmtree(p)
 m2=stale.fullmatch(p.name)
 if m2 and p.is_file() and not p.is_symlink():
  # Expire interrupted transfers only after BOTH their cycle and actual
  # modification time are older than the configured cutoff.
  import datetime as dt
  stamp=dt.datetime.fromtimestamp(p.stat().st_mtime,dt.timezone.utc).strftime('%Y%m%d%H')
  if (m2.group(2)+m2.group(3))<cutoff and stamp<cutoff:
   print(('WOULD REMOVE ' if dry else 'REMOVE ')+str(p))
   if not dry:p.unlink()
'''
    if purge_differences:
        import gfs_redundant_cleanup
        script += '\n' + gfs_redundant_cleanup.REMOTE_PURGE_SCRIPT
    command = 'cd '+shlex.quote(remote_dir)+' && flock -w 120 .evu_profiles_catalog.lock python3 - ' + ' '.join(shlex.quote(arg) for arg in
                  (remote_dir, cutoff, '1' if dry_run else '0', ','.join(sorted(protected)),
                   ','.join(sorted(retained_differences)), reference_cutoff))
    result = subprocess.run(['ssh', host, command], input=script, text=True,
                            stdout=subprocess.PIPE, check=True)
    if result.stdout:
        for line in result.stdout.splitlines():
            logging.info('GFS remote cleanup: %s',line)
    # A remote purge invalidates any local delta-publication snapshot, even if
    # the corresponding local store is already absent (remote-only orphan).
    purged = []
    if purge_differences and not dry_run:
        import gfs_redundant_cleanup
        for line in result.stdout.splitlines():
            match = re.match(r'^PURGE (gfs_diff_[A-Za-z0-9_]+\.zarr) \(\d+ native field/hour pairs verified\)$',line)
            if match and gfs_redundant_cleanup.STORES.fullmatch(match.group(1)):
                purged.append(match.group(1))
    return purged


def parse(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date', required=True, help='UTC YYYYMMDD')
    p.add_argument('--cycle', required=True, choices=('00', '06', '12', '18'))
    p.add_argument('--models', default='all', help='gfs_v16,gfs_v17, or all')
    p.add_argument('--hours', default=None, help='GFSv16 F000-F240 every 3h and F246-F384 every 6h (e.g. 0-240,246-384/6)')
    p.add_argument('--workers', type=int, default=4)
    p.add_argument('--max-hour-jobs', type=int, default=0, help='Maximum eligible lead jobs per model; 0 processes all available missing hours')
    p.add_argument('--output-root', type=Path, default=Path('./zarr'))
    p.add_argument('--work-root', type=Path, default=Path('./work'))
    p.add_argument('--wgrib2', default=None)
    p.add_argument('--v16-base-url', default=V16_BASE)
    p.add_argument('--v17-base-dir', default=V17_BASE,
                   help='Preferred real-time GFSv17 native GRIB2 root')
    p.add_argument('--v17-archive-dir', default=os.environ.get('GFS_V17_ARCHIVE_DIR', V17_ARCHIVE_BASE),
                   help='Fallback GFSv17 EVS historical GRIB2 root; empty string disables fallback')
    p.add_argument('--compression-level', type=int, default=3)
    p.add_argument('--timeout', type=int, default=90)
    p.add_argument('--retries', type=int, default=2)
    p.add_argument('--no-publish', action='store_true')
    p.add_argument('--skip-marine', action='store_true', help='Skip optional GFSv16/v17 common wave ingest')
    p.add_argument('--wave-base-dir', default=V17_BASE, help='Local v17 root containing wave/gridded/global.0p16')
    p.add_argument('--skip-profiles', action='store_true', help='Disable native-grid sounding generation for this run')
    p.add_argument('--materialize-differences', action='store_true', help='Publish native-grid GFS difference stores (viewer can otherwise compute compatible differences on demand)')
    p.add_argument('--publish-host', default=core.DEFAULT_PUBLISH_HOST)
    p.add_argument('--publish-dir', default=core.DEFAULT_PUBLISH_DIR)
    p.add_argument('--retention-days', type=int, default=7)
    p.add_argument('--protected-cycles-file', type=Path, default=Path(__file__).with_name('protected_cycles.json'))
    p.add_argument('--cleanup-only', action='store_true')
    p.add_argument('--case-defer-catalog', action='store_true',
                   help='Historical case chunks: defer full catalog work to case-cycle finalization')
    p.add_argument('--case-publish-existing', action='store_true',
                   help='Historical case cleanup-only finalization: retry publication of existing selected stores')
    p.add_argument('--cleanup-dry-run', action='store_true')
    p.add_argument('--inventory-only', action='store_true')
    p.add_argument('--no-remote-cleanup', action='store_true')
    p.add_argument('--no-local-cleanup', action='store_true', help='Skip local retention during current-cycle priority processing')
    p.add_argument('--retry-failed-minutes', type=int, default=30)
    p.add_argument('--force-hours', action='store_true', help='Reprocess already completed hours')
    p.add_argument('--repair-aviation', action='store_true', help='Fetch only missing VIS/CEIL for completed hours, derive Flight Category, and preserve other fields')
    p.add_argument('--refresh-mslp', action='store_true', help='Replace existing GFS MSLP chunks with the currently preferred native GRIB pressure record, without recomputing other fields')
    p.add_argument('--reconcile-missing', action='store_true', help='During normal processing also retry absent native-field chunks in already-completed hours')
    p.add_argument('--operational-map-first', action='store_true', help='Prefer known-local new maps in a large realtime backlog; defer profile/marine enrichment to later passes')
    p.add_argument('--operational-map-budget', type=int, default=36, help='Maximum forecast hours in a map-only realtime batch')
    p.add_argument('--verbose', action='store_true')
    a = p.parse_args(argv)
    if a.case_defer_catalog and a.case_publish_existing:
        p.error('Case catalog-defer and publish-existing modes are mutually exclusive')
    if a.case_defer_catalog and (a.cleanup_only or not a.no_local_cleanup or not a.no_remote_cleanup):
        p.error('--case-defer-catalog requires processing and --no-local-cleanup --no-remote-cleanup')
    if a.case_publish_existing and (not a.cleanup_only or not a.no_local_cleanup or
                                    not a.no_remote_cleanup or not a.skip_marine):
        p.error('--case-publish-existing requires --cleanup-only --skip-marine --no-local-cleanup --no-remote-cleanup')
    choices = MODELS if a.models == 'all' else tuple(x.strip() for x in a.models.split(','))
    if not choices or any(x not in MODELS for x in choices):
        p.error('--models must be gfs_v16,gfs_v17, or all')
    a.models = tuple(dict.fromkeys(choices))
    if a.hours is not None:
        try:
            bits = set()
            for part in a.hours.split(','):
                if '-' in part:
                    interval=6 if '/' in part else 3
                    span,sep,step=part.partition('/')
                    if sep:interval=int(step)
                    start,stop=map(int,span.split('-',1))
                    if start>stop or interval not in (3,6) or start%3 or stop%3:
                        raise ValueError('Invalid forecast hour range')
                    bits.update(range(start,stop+1,interval))
                else:
                    bits.add(int(part))
            if not bits or not bits.issubset(set(HOURS)):
                raise ValueError('unsupported hour')
            a.hours = tuple(sorted(bits))
        except (ValueError, TypeError):
            p.error('--hours must use 0..240/3 and v16-only 246..384/6')
    else:
        a.hours = HOURS
    if a.repair_aviation and (a.force_hours or a.reconcile_missing or a.refresh_mslp):
        p.error('--repair-aviation cannot be combined with --force-hours, --reconcile-missing or --refresh-mslp')
    if a.refresh_mslp:
        if a.force_hours or a.reconcile_missing or a.cleanup_only or a.cleanup_dry_run or a.materialize_differences or a.repair_aviation:
            p.error('--refresh-mslp cannot be combined with --force-hours, reconciliation, cleanup, differences or other repairs')
        a.skip_profiles = True
        a.skip_marine = True
    if a.workers<1:
        p.error('--workers must be positive')
    if not 1 <= a.operational_map_budget <= 105:
        p.error('--operational-map-budget must be 1..105')
    if a.operational_map_first and (not a.reconcile_missing or a.force_hours or a.refresh_mslp or a.repair_aviation or a.inventory_only or a.cleanup_only or a.case_defer_catalog or a.case_publish_existing):
        p.error('--operational-map-first is for normal cron reconciliation only')
    if a.max_hour_jobs<0:
        p.error('--max-hour-jobs must be non-negative (0 means all eligible hours)')
    if not 1 <= a.retention_days <= 366 or not 0 <= a.compression_level <= 9 or not 1 <= a.retry_failed_minutes <= 1440:
        p.error('invalid retention/compression configuration')
    try:
        shared.iso_init(a.date, a.cycle)
        a.wgrib2 = core.find_wgrib2(a.wgrib2) if not a.cleanup_only else a.wgrib2
        a.protected = shared.load_protected_cycles(a.protected_cycles_file)
    except (RuntimeError, ValueError, OSError) as exc:
        p.error(str(exc))
    return a


@perf_monitor.monitored('gfs_conversion')
def _run_cycle_locked(argv=None):
    # Configure logging BEFORE parse(): load_protected_cycles() calls
    # logging.info(), which can install the default WARNING-level handler.
    # Calling basicConfig() after that silently leaves all inventory INFO
    # messages suppressed. Preserve caller-supplied handlers where present.
    log_args = sys.argv[1:] if argv is None else argv
    log_level = logging.DEBUG if '--verbose' in log_args else logging.INFO
    logging.basicConfig(level=log_level,
                        format='%(asctime)s %(levelname)s %(message)s')
    logging.getLogger().setLevel(log_level)
    a = parse(argv)
    perf_monitor.record_event('run_config', workflow='gfs_conversion', date=a.date, cycle=a.cycle,
        models=list(a.models), selected_hours=len(a.hours), workers=a.workers,
        max_hour_jobs=a.max_hour_jobs, reconcile_missing=a.reconcile_missing, inventory_only=a.inventory_only,
        publish=not a.no_publish, profiles=not a.skip_profiles, materialize_differences=a.materialize_differences)
    out, work = a.output_root.expanduser().resolve(), a.work_root.expanduser().resolve()
    if len(out.parts) < 3 or len(work.parts) < 3 or out == work or out.is_symlink() or work.is_symlink():
        raise ValueError('Unsafe processing output/work root')
    out.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    touched = []
    touched_profiles = []
    defer_marine = False
    map_only_models = set()
    if not a.cleanup_only:
        for model in a.models:
            store = out / f'{model}_{a.date}_{a.cycle}00.zarr'
            if not a.inventory_only:
                create_store(store, model, a.date, a.cycle, a.compression_level)
            state = read_status(store) if store.is_dir() else bytearray(time_length(model))
            profile_store = out / f'sounding_{model}_{a.date}_{a.cycle}00.zarr'
            def has_profile(hour):
                # A completion stamp alone does not prove that the browser's
                # required T/Td/U/V chunks exist or that the catalog will
                # advertise this hour. Repair incomplete stamps/chunks rather
                # than leaving a permanent six-level viewer fallback.
                return sounding.stored_hour_quality(profile_store,model,hour)[0] in ('complete','partial')
            manifest = load_manifest(work, store)
            if (a.repair_aviation or a.reconcile_missing) and not a.inventory_only:
                repaired = backfill_gfs_flight_categories(store, [h for h in a.hours if h in allowed_hours(model) and state[h]], manifest, a.compression_level)
                if repaired:
                    touched.append(store)
                    write_manifest(work,store,manifest)
                    logging.info('%s: derived flightcat from stored VIS/CEIL at %d existing hours',model,len(repaired))
            discovery_start = time.monotonic()
            now = dt.datetime.now(dt.timezone.utc)
            checked_source={}
            selection_missing={}
            def missing_at_selection(h):
                if h not in selection_missing:
                    selection_missing[h]=missing_gfs_native_fields(store,h)
                return selection_missing[h]
            model_hours = tuple(h for h in a.hours if h in allowed_hours(model))
            # Only realtime reconciliation uses bounded parallel metadata probes.
            # No increase to wgrib2 workers; the remote fallback semantics remain.
            if a.operational_map_first:
                probe_hours = [h for h in model_hours if not state[h] or
                    missing_at_selection(h) or
                    (not a.skip_profiles and not has_profile(h))]
                def probe(h):
                    return gfs_source_fingerprint(model,a.date,a.cycle,h,
                        a.v16_base_url,a.v17_base_dir,a.timeout,a.retries,a.v17_archive_dir)
                with ThreadPoolExecutor(max_workers=4) as probes:
                    checked_source.update(zip(probe_hours,probes.map(probe,probe_hours)))
                logging.info('GFS SOURCE DISCOVERY %s %s%s probes=%d seconds=%.2f',model,a.date,a.cycle,
                             len(probe_hours),time.monotonic()-discovery_start)
            def reconcile_signature(hour):
                if hour not in checked_source:
                    checked_source[hour]=gfs_source_fingerprint(model,a.date,a.cycle,hour,
                        a.v16_base_url,a.v17_base_dir,a.timeout,a.retries,a.v17_archive_dir)
                return checked_source[hour]
            def mark_reconciled(hour):
                if a.reconcile_missing and state[hour]:
                    row=manifest['hours'].setdefault(str(hour),{})
                    sig=reconcile_signature(hour)
                    if sig is not None:
                        row['reconcile_revision']=GFS_RECONCILE_REVISION
                        row['reconcile_source_fingerprint']=sig
                        row['reconcile_missing_fields']=list(missing_gfs_native_fields(store,hour))
            def eligible(hour):
                if a.refresh_mslp:
                    # A deliberate replacement, not initial ingest or a missing-field backfill.
                    return bool(state[hour] and (store/'mslp'/f'{hour}.0.0').is_file())
                if a.repair_aviation:
                    if not state[hour] or not needs_gfs_aviation_repair(store,hour):
                        return False
                    checked = manifest['hours'].get(str(hour),{}).get('aviation_repair',{}).get('checked_utc')
                    try:
                        return now-dt.datetime.fromisoformat(checked)>=dt.timedelta(minutes=a.retry_failed_minutes)
                    except (ValueError, TypeError):
                        return True
                if a.force_hours:
                    return True
                if state[hour] and a.reconcile_missing and missing_at_selection(hour):
                    if gfs_reconcile_needed(store,hour,
                            manifest['hours'].get(str(hour),{}),reconcile_signature(hour),missing_at_selection(hour)):
                        return True
                if state[hour] and (a.skip_profiles or has_profile(hour)):
                    return False
                if a.reconcile_missing:
                    # Even hours beyond the latest published forecast lead are
                    # reconsidered every cron. A confirmed absent GRIB can be
                    # discarded without a costly inventory/decode attempt;
                    # a newly published source is detected by the next HEAD.
                    import source_fingerprint as sf
                    return not sf.all_sources_missing(reconcile_signature(hour))
                old = manifest['hours'].get(str(hour), {})
                if old.get('status') not in ('unavailable','failed','profile_missing'):
                    return True
                try:
                    last = dt.datetime.fromisoformat(old['checked_utc'])
                    return now - last >= dt.timedelta(minutes=a.retry_failed_minutes)
                except (ValueError, KeyError, TypeError):
                    return True
            candidates = [h for h in model_hours if eligible(h)]
            if a.reconcile_missing:
                # A capped cron must not retry the same earliest missing lead
                # forever while later available leads starve. Rotate by
                # earliest last check, with new hours ahead of supplemental
                # repairs to already completed hours.
                candidates.sort(key=lambda h:(bool(state[h]),
                    str(manifest['hours'].get(str(h),{}).get('checked_utc') or ''),h))
            eligible_count=len(candidates)
            map_batch = (operational_map_batch(model,candidates,state,checked_source,
                         a.max_hour_jobs,a.operational_map_budget) if a.operational_map_first else None)
            map_only = map_batch is not None
            if map_only:
                candidates=map_batch
                defer_marine=True
                map_only_models.add(model)
                logging.info('GFS MAP-FIRST %s %s%s selected=%d eligible=%d base_budget=%d map_budget=%d; profile/marine enrichment deferred',
                    model,a.date,a.cycle,len(candidates),eligible_count,a.max_hour_jobs,a.operational_map_budget)
                if model=='gfs_v16':
                    logging.info('GFSv16 F246-F384 six-hourly priority: %d extended + %d standard leads of %d selected (adaptive map-only batch)',
                                 sum(h>=246 for h in candidates),sum(h<=240 for h in candidates),eligible_count)
            elif a.max_hour_jobs:
                if model == 'gfs_v16' and a.reconcile_missing and not (a.repair_aviation or a.refresh_mslp or a.force_hours):
                    original_count=len(candidates)
                    candidates = prioritize_v16_extended_candidates(candidates,a.max_hour_jobs)
                    logging.info('GFSv16 F246-F384 six-hourly priority: %d extended + %d standard leads of %d selected (budget=%d)',
                        sum(h>=246 for h in candidates),sum(h<=240 for h in candidates),original_count,a.max_hour_jobs)
                else:
                    candidates = candidates[:a.max_hour_jobs]
            logging.info('%s %s%s selected %d/%d forecast leads', model, a.date, a.cycle, len(candidates), len(model_hours))
            logging.info('GFS TASK SELECTION %s %s%s eligible=%d selected=%d deferred=%d elapsed_seconds=%.2f',model,a.date,a.cycle,eligible_count,len(candidates),eligible_count-len(candidates),time.monotonic()-discovery_start)
            perf_monitor.record_event('work_selection', workflow='gfs_conversion', model=model,
                eligible_hours=eligible_count, selected_hours=len(candidates), deferred_hours=eligible_count-len(candidates), requested_hours=len(model_hours),
                already_complete_or_deferred=len(model_hours)-len(candidates))
            if a.inventory_only and not candidates:
                logging.warning('%s inventory: no eligible leads; use --force-hours to inspect already completed or recently checked hours', model)
            if a.inventory_only:
                for hour in candidates[:2]:
                    if model == 'gfs_v16':
                        candidate=wcoss2_local.gfs_v16(a.date,a.cycle,hour)
                        text = (wcoss2_local.stable_index(candidate,a.wgrib2)[0]
                                if candidate is not None else
                                core.HTTPClient(timeout=a.timeout,retries=a.retries).text(
                                    v16_url(a.date,a.cycle,hour,a.v16_base_url)+'.idx'))
                    else:
                        path, origin = v17_resolve_source(a.date,a.cycle,hour,
                            a.v17_base_dir,a.v17_archive_dir)
                        if path is None:
                            logging.info('%s F%03d: no realtime or archived source', model,hour)
                            continue
                        logging.info('%s F%03d inventory source=%s %s', model,hour,origin,path)
                        text = subprocess.run([a.wgrib2,str(path),'-s'],check=True,text=True,stdout=subprocess.PIPE).stdout
                    rows = parse_idx(text, 10**12)
                    chosen = choose_records(rows, hour)
                    logging.info('%s F%03d has %d matched fields: %s',model,hour,len(chosen),','.join(chosen))
                    if not a.skip_profiles:
                        native=profiles.select(rows)
                        counts={v:sum(1 for k in native if k[0]==v) for v in ('t','q','u','v','z')}
                        logging.info('%s F%03d primary profile records: %s; surface terrain height=%s',model,hour,
                                     counts,('yes' if ('z_sfc','surface') in native else 'no'))
                        extra_source = supplemental_profile_source(model,
                            (wcoss2_local.gfs_v16(a.date,a.cycle,hour) or v16_url(a.date,a.cycle,hour,a.v16_base_url))
                            if model=='gfs_v16' else path)
                        try:
                            if isinstance(extra_source,Path) and extra_source.is_file():
                                extra_rows=parse_idx(wcoss2_local.stable_index(extra_source,a.wgrib2)[0],extra_source.stat().st_size)
                            elif isinstance(extra_source,str):
                                client=core.HTTPClient(timeout=a.timeout,retries=a.retries)
                                extra_rows=parse_idx(client.text(extra_source+'.idx'),10**12)
                            elif extra_source.is_file():
                                extra_rows=parse_idx(subprocess.run([a.wgrib2,str(extra_source),'-s'],
                                    check=True,text=True,stdout=subprocess.PIPE).stdout,10**12)
                            else: extra_rows=[]
                            added=additional_profile_records(native,extra_rows)
                            coverage=native_profile_coverage(native,extra_rows)
                            combined={v:len(coverage[v]) for v in counts}
                            logging.info('%s F%03d combined native profile records: %s; additional=%d; '
                                         'Td-capable=%d/%d (RH supplemental=%d)',
                                model,hour,combined,len(added),len(coverage['td_capable']),
                                len(profiles.PRESSURES),len(coverage['rh']))
                        except (urllib.error.HTTPError,urllib.error.URLError,TimeoutError,OSError,
                                subprocess.CalledProcessError) as exc:
                            logging.warning('%s F%03d optional companion inventory unavailable: %s',model,hour,exc)
                continue
            decode_start=time.monotonic()
            with ThreadPoolExecutor(max_workers=a.workers) as pool:
                futures = {pool.submit(process_hour,model,a.date,a.cycle,h,
                                       a.v17_base_dir,a.v16_base_url,a.wgrib2,a.timeout,a.retries,
                                       bool(not (a.skip_profiles or a.repair_aviation or map_only) and
                                            (not state[h] or not has_profile(h) or a.force_hours)),
                                       bool(state[h] and not a.force_hours and not a.repair_aviation and
                                            not (a.reconcile_missing and (a.skip_profiles or has_profile(h)))),
                                       a.repair_aviation,
                                       (missing_at_selection(h) if
                                        a.reconcile_missing and state[h] and not a.force_hours else None),
                                       a.refresh_mslp,a.v17_archive_dir):h
                           for h in candidates}
                for future in as_completed(futures):
                    hour = futures[future]
                    try:
                        result = future.result()
                        if result['status'] != 'complete':
                            logging.info('%s F%03d %s: %s',model,hour,result['status'],result.get('reason'))
                            if a.refresh_mslp:
                                manifest['hours'].setdefault(str(hour),{})['mslp_refresh']={
                                    'status':result['status'],'reason':result.get('reason'),
                                    'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat()}
                            elif a.repair_aviation:
                                manifest['hours'].setdefault(str(hour),{})['aviation_repair']={
                                    'status':result['status'],'reason':result.get('reason'),
                                    'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat()}
                            elif a.reconcile_missing and state[hour]:
                                # An optional inventory record is still absent.
                                # Preserve the previously published hour and
                                # keep the retry diagnostic separate.
                                manifest['hours'].setdefault(str(hour),{})['reconcile_missing']={
                                    'status':result['status'],'reason':result.get('reason'),
                                    'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat()}
                                if result.get('reason')=='no supported GFS fields in inventory':
                                    mark_reconciled(hour)
                            else:
                                manifest['hours'][str(hour)] = {'status':result['status'],'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat()}
                            continue
                        committed, pending = commit_hour(store,work,result,a.compression_level,
                            preserve_existing=bool(a.reconcile_missing and state[hour]))
                        if a.refresh_mslp:
                            row=manifest['hours'].setdefault(str(hour),{})
                            if 'mslp' not in committed:
                                raise RuntimeError('MSLP refresh did not write the intended pressure chunk')
                            row['mslp_source_inventory']=result.get('mslp_source_inventory')
                            row['mslp_refresh']={'status':'complete',
                                'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat(),
                                'source':result['source']}
                            # Existing stores may still have an old nominal PRMSL
                            # variable attribute. The real record varies by hour.
                            metadata_file=store/'mslp'/'.zattrs'
                            metadata=json.loads(metadata_file.read_text())
                            metadata.update({'GRIB_shortName':'model-native (per-hour inventory)',
                                'GRIB_preferred_shortName':'MSLET',
                                'GRIB_acceptable_shortNames':list(shared.MSLP_PREFERENCE),
                                'actual_source':'per-hour manifest mslp_source_inventory'})
                            core.json_write(metadata_file,metadata)
                            touched.append(store)
                            logging.info('%s F%03d MSLP refreshed: %s',model,hour,row['mslp_source_inventory'])
                            continue
                        if a.repair_aviation:
                            row=manifest['hours'].setdefault(str(hour),{})
                            row['fields']=sorted(set(row.get('fields',[]))|set(committed))
                            row['aviation_repair']={'status':'complete','fields':sorted(committed),
                                'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat()}
                            if committed:touched.append(store)
                            logging.info('%s F%03d aviation repaired: %s',model,hour,','.join(committed))
                            continue
                        derived_names=[]
                        profile_written=False
                        if not a.skip_profiles and result.get('profile_fields'):
                            pstore,derived = profiles.commit(out,model,a.date,a.cycle,hour,
                                result['profile_fields'],result['fields'],NX,NY,native_grid_attrs(),a.compression_level)
                            if pstore is not None:
                                touched_profiles.append(pstore)
                                profile_written=True
                                for name,data in derived.items():
                                    # Native HLCY always takes precedence, and
                                    # only physical AGL reconstructions are written.
                                    if name in result['fields'] or (a.reconcile_missing and state[hour] and
                                            (store/name/f'{hour}.0.0').is_file()):
                                        continue
                                    ensure_field(store,name,a.compression_level)
                                    core.write_compressed_chunk(store/name/f'{hour}.0.0',data,a.compression_level)
                                    derived_names.append(name)
                                profiles.mark_hour_complete(pstore,hour,result['profile_fields'],derived_names)
                                logging.info('%s F%03d: native-grid sounding written; %d derived shear/SRH fields',model,hour,len(derived_names))
                            else:
                                logging.warning('%s F%03d: no native pressure temperatures; profile will be retried',model,hour)
                        committed.extend(derived_names)
                        if a.reconcile_missing and any(field in committed for field in ('vis','ceil')):
                            if refresh_gfs_flight_category(store,hour,a.compression_level):
                                committed.append('flightcat')
                        original=manifest['hours'].get(str(hour),{}) if (result.get('profile_only') or (a.reconcile_missing and state[hour])) else {}
                        prior_processed=bool(a.reconcile_missing and state[hour])
                        manifest['hours'][str(hour)] = {'status':reconciled_gfs_status(
                            original.get('status'),prior_processed,has_profile(hour),profile_written,a.skip_profiles),
                            'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat(),
                            'fields':sorted(set(original.get('fields',[]))|set(committed)),
                            'pending':{**original.get('pending',{}),**pending},
                            'derived_fields':derived_names,
                            'source':result['source']}
                        if 'mslp' in committed and result.get('mslp_source_inventory'):
                            manifest['hours'][str(hour)]['mslp_source_inventory'] = result['mslp_source_inventory']
                        if committed:
                            state[hour] = 1
                            shared.write_processed(store, state, a.compression_level)
                        if a.reconcile_missing:
                            mark_reconciled(hour)
                        if committed or derived_names:
                            touched.append(store)
                        logging.info('%s F%03d: %d fields written, profile=%s',model,hour,len(committed),
                                     'disabled' if a.skip_profiles else 'complete' if profile_written else 'pending')
                    except Exception as exc:
                        logging.exception('%s F%03d processing failed: %s',model,hour,exc)
                        failure={'status':'failed','error':str(exc),
                                 'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat()}
                        if a.repair_aviation or a.refresh_mslp or (a.reconcile_missing and state[hour]):
                            # Failed repairs never invalidate a healthy,
                            # previously completed forecast hour.
                            key=('mslp_refresh' if a.refresh_mslp else
                                 'aviation_repair' if a.repair_aviation else 'reconcile_missing')
                            manifest['hours'].setdefault(str(hour),{})[key]=failure
                        else:
                            manifest['hours'][str(hour)] = failure
                    finally:
                        write_manifest(work,store,manifest)
            logging.info('GFS DECODE COMMIT %s %s%s selected=%d elapsed_seconds=%.2f',model,a.date,a.cycle,len(candidates),time.monotonic()-decode_start)
            if not a.refresh_mslp and recover_pending_accums(store,manifest,a.compression_level):
                touched.append(store)
                write_manifest(work,store,manifest)
    if a.inventory_only:
        return 0
    if a.refresh_mslp:
        # Do not run marine processing, profile publication, or retention cleanup
        # during a pressure-only refresh. Existing catalog metadata remains valid.
        if not a.no_publish and touched:
            from publish_transport import session
            with session():
                publish_stores(out,work,a.publish_host,a.publish_dir,list(dict.fromkeys(touched)))
        return 0
    # Wave readiness is independent of atmospheric completion for BOTH versions.
    # Only common operational wave fields are selected from their inventories.
    if defer_marine and not a.skip_marine:
        logging.info('GFS MAP-FIRST: marine work deferred to regular reconciliation')
    if not a.skip_marine and not a.repair_aviation and not defer_marine:
        marine_start=time.monotonic()
        import gfs_marine
        try:
            touched.extend(gfs_marine.ingest(sys.modules[__name__], out, work, a.date, a.cycle,
                a.hours, a.v16_base_url, a.wave_base_dir, a.wgrib2, a.workers,
                a.compression_level, a.force_hours, a.models))
        except Exception:
            logging.exception('Nonfatal GFS marine ingest problem')
        finally:
            logging.info('GFS MARINE elapsed_seconds=%.2f',time.monotonic()-marine_start)
    # Native-grid difference stores are optional. The viewer can compute the
    # compatible GFS comparisons on demand from the underlying source grids,
    # which reduces preprocessing and backfill work. Operators can still
    # materialize/publish static difference Zarrs when desired.
    if a.materialize_differences:
        import gfs_differences
        changed_differences = gfs_differences.compute(out, a.date, a.cycle, a.hours,
                                                      a.compression_level, force=a.force_hours)
        touched.extend(changed_differences)
        # A newly published v16 F000 unlocks verifying comparisons for forecasts
        # initialized up to ten days earlier. Only revisit their matching lead,
        # avoiding an expensive 81-hour rescan of each prior GFS cycle.
        current_store = out / f'gfs_v16_{a.date}_{a.cycle}00.zarr'
        if (current_store / 'processed' / '0').is_file() and read_status(current_store)[0]:
            current_init = shared.iso_init(a.date, a.cycle)
            for lead in range(6, 241, 6):
                prior = current_init - dt.timedelta(hours=lead)
                day, cyc = prior.strftime('%Y%m%d'), prior.strftime('%H')
                if any((out / f'{m}_{day}_{cyc}00.zarr').is_dir() for m in MODELS):
                    touched.extend(gfs_differences.compute(out, day, cyc, (lead,), a.compression_level))
    else:
        logging.info('Skipping materialized GFS difference stores; compatible differences will render on demand in the viewer.')
    if not a.no_local_cleanup:
        removed = clean_local(out,work,a.protected,a.retention_days,dry_run=a.cleanup_dry_run)
        if removed:
            logging.info('%s local retention candidates: %s',len(removed),removed[:15])
        # Purge previously materialized comparison Zarrs only when every source
        # chunk was published successfully. Saved GFS/AI cases, native Zarrs and
        # aligned verification data are NEVER purge candidates.
        if not a.materialize_differences:
            import gfs_redundant_cleanup
            redundant_removed, redundant_skipped = gfs_redundant_cleanup.purge_local(
                out, work, dry_run=a.cleanup_dry_run)
            logging.info('Redundant GFS difference cleanup: %d %s, %d retained awaiting verified published inputs',
                         len(redundant_removed), 'dry-run candidate(s)' if a.cleanup_dry_run else 'store(s) purged',
                         len(redundant_skipped))
            if redundant_skipped:
                logging.info('Retained GFS difference examples: %s', redundant_skipped[:5])
    else:
        removed=[]
        logging.info('Priority lane: local retention/deletion deferred')
    retained_differences={p.name for p in out.glob('gfs_diff_*.zarr') if p.is_dir()}
    if a.cleanup_dry_run and not a.materialize_differences:
        retained_differences.difference_update(redundant_removed)
    if a.case_publish_existing:
        # Final pass also republishes changed stores from a prior interrupted
        # case attempt. Native publication ledger skips already-acknowledged
        # stores cheaply while recovering a missed RZDM delta.
        for model in a.models:
            existing=out/f'{model}_{a.date}_{a.cycle}00.zarr'
            if existing.is_dir() and not existing.is_symlink():
                touched.append(existing)
        logging.info('Historical GFS finalization: %d existing forecast stores for publication retry',
                     len(touched))
    if not a.no_publish and not a.cleanup_dry_run:
        publish_start=time.monotonic()
        from publish_transport import session
        with session():
            if touched:publish_stores(out,work,a.publish_host,a.publish_dir,list(dict.fromkeys(touched)))
            profile_candidates=set(touched_profiles)
            if not a.skip_profiles:
                for model in a.models:
                    if model in map_only_models:
                        continue  # Retry unchanged profile uploads on a regular pass.
                    pstore=out/f'sounding_{model}_{a.date}_{a.cycle}00.zarr'
                    if (pstore/'.hours').is_dir() and any((pstore/'.hours').glob('*.json')):
                        profile_candidates.add(pstore)
            for pstore in sorted(profile_candidates):
                sounding.web_permissions(pstore)
                shared.publish_one(pstore,None,work,a.publish_host,a.publish_dir,publish_mode='auto')
        logging.info('GFS INLINE PUBLICATION elapsed_seconds=%.2f',time.monotonic()-publish_start)
    # Cron's independent async publisher already scans only acknowledged
    # changed stores and commits the catalogs. Running a second full GFS and
    # profile scan after every cycle duplicates shared-FS I/O and can hold the
    # GFS family lock for minutes, starving fast regional publication.
    # Standalone/manual/case runs retain their original explicit behavior.
    catalog_start=time.monotonic()
    if a.case_defer_catalog:
        logging.info('Historical GFS batch: catalog work deferred to cycle finalization')
    elif a.no_publish and os.environ.get('EVU_CRON_ASYNC_CATALOG_OWNER')=='1':
        logging.info('Delegated GFS/profile catalog reconciliation to async publisher')
    else:
        from evu_lane_locks import catalog_lock
        with catalog_lock(out,'gfs'):
            if not a.cleanup_dry_run:
                scan_stores(out,a.protected,a.retention_days,explicit_case_stores(a.protected_cycles_file))
                sounding.refresh_catalog(out)
            if not a.no_publish and not a.cleanup_dry_run:
                catalog=sounding.refresh_catalog(out,published_only=True,published_work=work,
                    destination=work/'catalog_profiles.json')
                import profile_catalog_publish
                profile_catalog_publish.publish(catalog,a.publish_host,a.publish_dir)
                publish_catalogs_only(out,work,a.publish_host,a.publish_dir)
    logging.info('GFS CATALOG elapsed_seconds=%.2f',time.monotonic()-catalog_start)
    if not a.no_publish and not a.no_remote_cleanup:
        if a.cleanup_dry_run:
            cleanup_remote(a.publish_host,a.publish_dir,a.protected,a.retention_days,dry_run=True,
                           purge_differences=not a.materialize_differences,
                           retained_differences=retained_differences)
        else:
            remote_purged=cleanup_remote(a.publish_host,a.publish_dir,a.protected,a.retention_days,
                                        purge_differences=not a.materialize_differences,
                                        retained_differences=retained_differences)
            for name in remote_purged:
                state=work/'.published'/(name+'.json')
                if state.is_file() and not state.is_symlink():state.unlink()
    return 0



def run(argv=None):
    # Individual cycle ownership is shared by cron and direct historical cases.
    # Unlike old family-wide cron locks, it permits DIFFERENT cycles to process
    # concurrently while preventing concurrent writers to one cycle's Zarr.
    import argparse as _evu_argparse
    import sys as _evu_sys
    from evu_lane_locks import cycle_lock
    from contextlib import ExitStack
    _argv = _evu_sys.argv[1:] if argv is None else list(argv)
    _parser = _evu_argparse.ArgumentParser(add_help=False)
    _parser.add_argument('--date')
    _parser.add_argument('--cycle')
    _parser.add_argument('--output-root')
    _parser.add_argument('--models', default='all')
    _parsed, _ = _parser.parse_known_args(_argv)
    # Own each model's distinct Zarr store independently. A full two-model
    # invocation obtains BOTH locks in a fixed order, so it remains safe when
    # an operational v17 or v16 worker is already processing this cycle.
    groups = MODELS if _parsed.models == 'all' else tuple(sorted(set(x.strip() for x in _parsed.models.split(',') if x.strip())))
    if any(group not in MODELS for group in groups):
        raise ValueError('Unknown GFS model in cycle-lock selection')
    if _parsed.date and _parsed.cycle and _parsed.output_root:
        with ExitStack() as locks:
            for group in sorted(groups):
                locks.enter_context(cycle_lock(_parsed.output_root, group, _parsed.date, _parsed.cycle))
            return _run_cycle_locked(argv)
    return _run_cycle_locked(argv)

if __name__ == '__main__':
    sys.exit(run())
