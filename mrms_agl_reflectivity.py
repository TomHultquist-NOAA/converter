#!/usr/bin/env python3
"""Derive MRMS 1/4-km AGL radar reflectivity from native MSL CAPPIs.

The MRMS MergedReflectivityQC CAPPI products are *MSL*, not AGL.  Sample at
static RAP-derived terrain HGT(surface) + 1000/4000 m, after geographic alignment onto the existing
3-km RRFS/HRRR Lambert grid.  Interpolate linearly in Z (not in dBZ) between
bracketing MRMS heights; never label a native MSL CAPPI as an AGL field.

This runs under the existing verification cron lock, with a bounded number of
new valid hours per invocation.  Native CAPPIs are transient; the retained
compact two-field Zarr replaces them.  No NumPy is required (it is accelerated
when installed).  All source hours must be consistent within two minutes.
"""
from __future__ import annotations
from array import array
from datetime import datetime, timezone
import json
import hashlib
import fcntl
import logging
import math
import os
from pathlib import Path
import shutil
import sys
import tempfile
import zlib

import aligned_analysis as align
import verification_convert as convert
import verification_ingest as ingest
from multi_model_to_zarr_wcoss2 import core

LOG = logging.getLogger('mrms-agl')
VERSION = 4
PRODUCT = 'mrms_refd_agl'
FIELDS = {1000: 'refd1km', 4000: 'refd4km'}
# The 500-m spacing above 3 km is a bounded cost/accuracy compromise; lower
# heights include the published intermediate 250-m CAPPIs.
LEVELS_MSL = (500,750,1000,1250,1500,1750,2000,2250,2500,2750,3000,
              3500,4000,4500,5000,5500,6000,6500,7000,7500,8000,8500,9000,
              10000,11000)
MAX_SOURCE_CLOCK_OFFSET_SECONDS = 120
# Allow missing layers while still bounding representativeness in the vertical.
# Valid, time-matched levels are selected per grid cell, not merely per file.
MAX_INTERPOLATION_GAP_M = 3000
# In a single-sided column, the nearest genuine CAPPI is a bounded estimate;
# it must not be treated as a direct sample or as unrestricted extrapolation.
MAX_NEAREST_LEVEL_OFFSET_M = 750


def cappi_product(level_m):
    return 'MergedReflectivityQC_%02d.%02d' % (level_m//1000, (level_m%1000)//10)


def validate_native_cappi_product(product, level_m):
    """Require exact native product level (no shortened substring matches)."""
    if product != cappi_product(level_m):
        raise ValueError('MRMS CAPPI level does not match requested height')


def is_current(store):
    try:
        meta=json.loads((store/'.conversion.json').read_text())
        return (meta.get('mrms_agl_version')==VERSION and
                meta.get('product')==PRODUCT and
                all((store/field/'0.0.0').is_file() and
                    (store/field/'0.0.0').stat().st_size>0 for field in FIELDS.values()))
    except (OSError,ValueError,KeyError):return False


def terrain_on_target_grid(rap_store):
    """Reproject same-hour native RAP surface HGT onto model's 3-km grid."""
    attrs=json.loads((rap_store/'.zattrs').read_text())
    source_grid=attrs['grid']
    hgt=rap_store/'hsfc'/'0.0.0'
    if not hgt.is_file():raise FileNotFoundError('RAP F000 surface elevation HGT not yet published')
    if source_grid==align.TARGET:
        raw=zlib.decompress(hgt.read_bytes())
    else:
        mapping=(align.index_map_numpy(source_grid) if align.np is not None
                 else align.index_map_python(source_grid))
        raw=align.remap(zlib.decompress(hgt.read_bytes()),source_grid,mapping,'hsfc')
    arr=array('f');arr.frombytes(raw)
    if sys.byteorder!='little':arr.byteswap()
    if len(arr)!=align.NX*align.NY:raise ValueError('Invalid aligned RAP terrain array length')
    if not any(math.isfinite(x) and -600<x<9000 for x in arr):
        raise ValueError('RAP surface height has no valid terrain samples')
    return arr


# Immutable terrain reference on the fixed analysis Lambert grid. This file is
# durable across model cycles and remains outside time-based Zarr retention.
TERRAIN_CACHE_VERSION = 1
TERRAIN_CACHE_RELATIVE = Path('static') / 'mrms_agl_terrain_lambert_v1.f32.zlib'


def terrain_cache_candidate(outroot):
    """Cheap eligibility check; persistent_terrain validates checksum and grid.

    A cached *static* terrain is valid for subsequent UTC hours, so lack of
    same-hour RAP pressure must not block MRMS CAPPI processing.  The full
    validation remains in persistent_terrain; malformed caches fail safely.
    """
    cache = Path(outroot) / TERRAIN_CACHE_RELATIVE
    return cache.is_file() and cache.with_suffix(cache.suffix + '.json').is_file()


def persistent_terrain(outroot, rap_store):
    """Reuse one validated, locally aligned terrain grid for all future hours.

    Only the first invocation needs a RAP surface-HGT analysis. Concurrent
    analysis workers serialize cache creation but never acquire model locks.
    Cache updates are atomic; source provenance and SHA-256 are retained.
    """
    root = outroot / 'static'
    root.mkdir(parents=True, exist_ok=True)
    compressed = outroot / TERRAIN_CACHE_RELATIVE
    meta_path = compressed.with_suffix(compressed.suffix + '.json')
    expected_grid = dict(align.TARGET)

    def load():
        if not compressed.is_file() or not meta_path.is_file():
            return None
        try:
            info = json.loads(meta_path.read_text())
            if (info.get('terrain_cache_version') != TERRAIN_CACHE_VERSION or
                    info.get('grid') != expected_grid or
                    info.get('float32_cells') != align.NX * align.NY):
                return None
            raw = zlib.decompress(compressed.read_bytes())
            if (len(raw) != 4 * align.NX * align.NY or
                    hashlib.sha256(raw).hexdigest() != info.get('sha256')):
                LOG.warning('MRMS AGL static terrain cache fails checksum/shape; rebuilding')
                return None
            values = array('f'); values.frombytes(raw)
            if sys.byteorder != 'little':values.byteswap()
            return values, info
        except (OSError, ValueError, json.JSONDecodeError, zlib.error) as exc:
            LOG.warning('MRMS AGL static terrain cache unreadable: %s', exc)
            return None

    cached = load()
    if cached is not None:
        return cached
    lock = root / '.mrms_agl_terrain.lock'
    with lock.open('a+b') as lockfd:
        fcntl.flock(lockfd.fileno(), fcntl.LOCK_EX)
        cached = load()
        if cached is not None:
            return cached
        if not rap_store.is_dir():
            raise FileNotFoundError('Static MRMS AGL terrain missing and initial RAP surface HGT not yet available')
        values = terrain_on_target_grid(rap_store)
        raw = values.tobytes()
        if sys.byteorder != 'little':
            little = array('f', values);little.byteswap();raw = little.tobytes()
        if len(raw) != 4 * align.NX * align.NY:
            raise ValueError('Static MRMS terrain dimensions are not compatible with Lambert target')
        info = {
            'terrain_cache_version': TERRAIN_CACHE_VERSION,
            'float32_cells': align.NX * align.NY,
            'grid': expected_grid,
            'sha256': hashlib.sha256(raw).hexdigest(),
            'source': 'RAP F000 HGT(surface) reprojected to the MRMS target Lambert grid',
            'source_store': rap_store.name,
            'created_utc': datetime.now(timezone.utc).isoformat(),
        }
        with tempfile.NamedTemporaryFile(prefix='.mrms-terrain-', suffix='.tmp',
                                         dir=root, delete=False) as fh:
            tmp = Path(fh.name)
            fh.write(zlib.compress(raw, 3))
        try:
            os.replace(tmp,compressed)
        finally:
            if tmp.exists():tmp.unlink()
        convert.atomic_json(meta_path,info)
        LOG.info('Built persistent MRMS AGL terrain grid from %s',rap_store.name)
        return values, info


def interpolate_linear_reflectivity(z0, z1, fraction):
    """Linear-Z interpolation, preserving dBZ convention at output."""
    if (not math.isfinite(z0) or not math.isfinite(z1) or
            z0<=-90 or z1<=-90 or z0>100 or z1>100 or not 0<=fraction<=1):return float('nan')
    # Ordinary reflectivity is 10 log10(Z), where dBZ fields are already dB.
    try:
        power=(1-fraction)*10.0**(z0/10.0)+fraction*10.0**(z1/10.0)
        return 10.0*math.log10(power) if power>0 else float('nan')
    except (OverflowError,ValueError):return float('nan')


def _interpolate_agl_grid_numpy(terrain, levels, quality_counts=None):
    """Per-column, gap-tolerant sampling, one native CAPPI at a time.

    Prefer the exact target height; otherwise interpolate linear reflectivity Z
    between the *nearest valid samples in that column*, including across absent
    levels. If a bracket is too broad or missing, permit a nearest measured
    level only inside a conservative vertical offset. Never borrow values from
    another geographic cell or from a different valid time.
    """
    np=align.np
    elevation=np.asarray(terrain,dtype=np.float32)
    size=elevation.size
    ground_ok=np.isfinite(elevation)&(elevation>-600)&(elevation<9000)
    outputs={}
    methods={}
    lower_h={};lower_v={};near_d={};near_v={}
    targets={}
    for agl in FIELDS:
        target=elevation+np.float32(agl)
        targets[agl]=target
        outputs[agl]=np.full(size,np.nan,dtype=np.float32)
        methods[agl]=np.zeros(size,dtype=np.uint8)
        lower_h[agl]=np.full(size,np.nan,dtype=np.float32)
        lower_v[agl]=np.full(size,np.nan,dtype=np.float32)
        near_d[agl]=np.full(size,np.inf,dtype=np.float32)
        near_v[agl]=np.full(size,np.nan,dtype=np.float32)
    last_height=None
    for height,values in levels:
        if last_height is not None and height<=last_height:
            raise ValueError('MRMS CAPPI levels not increasing')
        last_height=height
        cap=np.asarray(values,dtype=np.float32)
        if cap.size!=size:raise ValueError('MRMS terrain/CAPPI grid size mismatch')
        cap=cap.reshape(-1)
        # MRMS -99/-999 and other fill values are not valid reflectivity.
        valid=ground_ok&np.isfinite(cap)&(cap>-90)&(cap<=100)&(height>=elevation-20)
        for agl in FIELDS:
            target=targets[agl]
            delta=target-height
            dist=np.abs(delta)
            near=valid&(dist<=MAX_NEAREST_LEVEL_OFFSET_M)&(dist<near_d[agl])
            near_d[agl][near]=dist[near]
            near_v[agl][near]=cap[near]
            exact=valid&(dist<.001)
            outputs[agl][exact]=cap[exact]
            methods[agl][exact]=1
            # This is the first available value above target, while lower_h
            # already holds the nearest valid value below target at each cell.
            between=valid&(delta<0)&np.isnan(outputs[agl])&np.isfinite(lower_h[agl])
            between&=(height-lower_h[agl]<=MAX_INTERPOLATION_GAP_M)
            ids=np.flatnonzero(between)
            if ids.size:
                fraction=((target[ids]-lower_h[agl][ids])/
                          (height-lower_h[agl][ids])).astype(np.float64)
                lo=lower_v[agl][ids].astype(np.float64)
                hi=cap[ids].astype(np.float64)
                power=(1-fraction)*np.power(10.,lo/10.)+fraction*np.power(10.,hi/10.)
                outputs[agl][ids]=(10*np.log10(power)).astype(np.float32)
                methods[agl][ids]=2
            below=valid&(delta>0)
            lower_h[agl][below]=height
            lower_v[agl][below]=cap[below]
    for agl in FIELDS:
        # Use true native samples only; a zero echo never substitutes for
        # missing source data. This is visibly distinguishable in provenance.
        nearest=np.isnan(outputs[agl])&np.isfinite(near_v[agl])
        outputs[agl][nearest]=near_v[agl][nearest]
        methods[agl][nearest]=3
        if quality_counts is not None:
            mode=methods[agl]
            quality_counts[str(agl)]={
                'valid_terrain_cells':int(np.count_nonzero(ground_ok)),
                'exact_native_level':int(np.count_nonzero(mode==1)),
                'vertical_interpolation':int(np.count_nonzero(mode==2)),
                'nearest_valid_level':int(np.count_nonzero(mode==3)),
                'unavailable':int(np.count_nonzero(ground_ok&(mode==0)))}
    result={}
    for agl,data in outputs.items():
        values=array('f')
        values.frombytes(data.astype('<f4',copy=False).tobytes())
        if sys.byteorder!='little':values.byteswap()
        result[agl]=values
    return result


def interpolate_agl_grid(terrain, levels, quality_counts=None):
    """Sample real CAPPI levels at terrain + 1/4 km, recording fallback counts."""
    n=len(terrain)
    if align.np is not None and n>1024:
        return _interpolate_agl_grid_numpy(terrain,levels,quality_counts)
    outputs={h:array('f',[float('nan')])*n for h in FIELDS}
    methods={h:bytearray(n) for h in FIELDS}
    lower_h={h:array('f',[float('nan')])*n for h in FIELDS}
    lower_v={h:array('f',[float('nan')])*n for h in FIELDS}
    near_d={h:array('f',[float('inf')])*n for h in FIELDS}
    near_v={h:array('f',[float('nan')])*n for h in FIELDS}
    last_height=None
    for height,values in levels:
        if last_height is not None and height<=last_height:
            raise ValueError('MRMS CAPPI levels not increasing')
        last_height=height
        if len(values)!=n:raise ValueError('MRMS terrain/CAPPI grid size mismatch')
        for i in range(n):
            hgt=terrain[i];v=values[i]
            if not (math.isfinite(hgt) and -600<hgt<9000 and
                    math.isfinite(v) and v>-90 and height>=hgt-20):continue
            for agl in FIELDS:
                target=hgt+agl
                dist=abs(height-target)
                if dist<=MAX_NEAREST_LEVEL_OFFSET_M and dist<near_d[agl][i]:
                    near_d[agl][i]=dist;near_v[agl][i]=v
                if dist<.001:
                    outputs[agl][i]=v;methods[agl][i]=1
                elif height>target and math.isnan(outputs[agl][i]):
                    low=lower_h[agl][i]
                    if math.isfinite(low) and height-low<=MAX_INTERPOLATION_GAP_M:
                        outputs[agl][i]=interpolate_linear_reflectivity(
                            lower_v[agl][i],v,(target-low)/(height-low))
                        if math.isfinite(outputs[agl][i]):methods[agl][i]=2
                if height<target:
                    lower_h[agl][i]=height;lower_v[agl][i]=v
    for agl in FIELDS:
        for i in range(n):
            if math.isnan(outputs[agl][i]) and math.isfinite(near_v[agl][i]):
                outputs[agl][i]=near_v[agl][i];methods[agl][i]=3
        if quality_counts is not None:
            counts={
                'valid_terrain_cells':sum(math.isfinite(v) and -600<v<9000 for v in terrain),
                'exact_native_level':methods[agl].count(1),
                'vertical_interpolation':methods[agl].count(2),
                'nearest_valid_level':methods[agl].count(3)}
            counts['unavailable']=counts['valid_terrain_cells']-sum(
                counts[x] for x in ('exact_native_level','vertical_interpolation','nearest_valid_level'))
            quality_counts[str(agl)]=counts
    return outputs


def wgrib2_lambert_args(grid):
    """Exact wgrib2 -new_grid projection syntax; tested against TARGET."""
    return ('lambert:{:.6f}:{:.6f}:{:.6f}:{:.6f}'.format(
        grid['GRIB_LoVInDegrees'],grid['GRIB_Latin1InDegrees'],
        grid['GRIB_Latin2InDegrees'],grid['GRIB_LaDInDegrees']),
        "{:g}:{}:{:g}".format(grid['GRIB_longitudeOfFirstGridPointInDegrees'],
                               grid['GRIB_Nx'],grid['GRIB_DxInMetres']),
        "{:g}:{}:{:g}".format(grid['GRIB_latitudeOfFirstGridPointInDegrees'],
                               grid['GRIB_Ny'],grid['GRIB_DyInMetres']))


def _regrid_cappi(wgrib2, source, destination):
    """Native MRMS 0.01-degree CAPPI -> 3-km Lambert, nearest-cell sampling."""
    grid=align.TARGET
    if (grid.get('GRIB_gridType')!='lambert' or
        grid['GRIB_Nx']!=1799 or grid['GRIB_Ny']!=1059):
        raise ValueError('MRMS AGL output grid must match expected CONUS 3-km Lambert')
    proj,lon,lat=wgrib2_lambert_args(grid)
    convert.run(wgrib2,source,'-new_grid_interpolation','neighbor','-new_grid',
                proj,lon,lat,destination)
    if not destination.is_file() or destination.stat().st_size<100:
        raise ValueError('MRMS CAPPI regridding produced no GRIB output')
    meta=convert.grid_details(wgrib2,destination)
    if meta['GRIB_Nx']!=align.NX or meta['GRIB_Ny']!=align.NY:
        raise ValueError('MRMS regridding returned unexpected dimensions')
    with tempfile.TemporaryDirectory(prefix='mrms-agl-ieee-') as td:
        values=convert.decode(wgrib2,destination,1,align.NX,align.NY,Path(td)/'data.ieee')
    return values


def select_cappi_sources(client, t):
    """Select synchronized CAPPI levels without requiring all optional slices.

    A complete native volume remains preferred. Missing slices may be bridged
    by nearby valid samples, with a bounded nearest-level estimate. Refuse an
    hour only if neither interpolation nor nearest-level sampling is feasible
    at both target heights over low terrain.
    """
    reference=None
    for reference_level in (4000,1000,2000):
        product=cappi_product(reference_level)
        reference=ingest.mrms_select(ingest.mrms_candidate_keys(client,t,product,{}),
                                     t,product,8)
        if reference is not None:break
    if reference is None:
        raise FileNotFoundError('No reference MRMS CAPPI near UTC '+ingest.stamp(t))
    _,source_time=reference
    selected={}; missing=[]
    for height in LEVELS_MSL:
        product=cappi_product(height)
        validate_native_cappi_product(product,height)
        keys=[key for key in ingest.mrms_candidate_keys(client,t,product,{})
              if product in key]
        match=ingest.mrms_select(keys,source_time,product,
                                  tolerance=MAX_SOURCE_CLOCK_OFFSET_SECONDS/60)
        if match is None:
            missing.append('%s (%s m MSL)'%(product,height))
        else:
            key,sample=match
            if abs((sample-source_time).total_seconds())>MAX_SOURCE_CLOCK_OFFSET_SECONDS:
                missing.append('%s (time mismatch)'%product)
            else:selected[height]=(key,sample)
    available=sorted(selected)
    def can_sample(target):
        return (any(abs(h-target)<=MAX_NEAREST_LEVEL_OFFSET_M for h in available)
                or any(lo<=target<=hi and hi-lo<=MAX_INTERPOLATION_GAP_M
                       for lo,hi in zip(available,available[1:])))
    if not can_sample(1000) or not can_sample(4000):
        raise FileNotFoundError('MRMS CAPPI missing usable low-terrain samples for '
          '1-km or 4-km AGL, have %s m MSL; missing %d/%d levels: %s' %
          (available,len(missing),len(LEVELS_MSL),', '.join(missing)))
    if missing:
        LOG.warning('MRMS CAPPI %s: %d/%d optional levels absent; '
                    'derive using up to %d m valid-column brackets and up to %d m '
                    'nearest-level offsets; missing: %s',
                    ingest.iso(source_time),len(missing),len(LEVELS_MSL),
                    MAX_INTERPOLATION_GAP_M,MAX_NEAREST_LEVEL_OFFSET_M,', '.join(missing))
    return source_time,selected


def _download_level(client, t, actual_time, level, workdir, selected=None):
    product=cappi_product(level)
    validate_native_cappi_product(product,level)
    if selected is None:
        keys=ingest.mrms_candidate_keys(client,t,product,{})
        selected=ingest.mrms_select(keys,actual_time,product,
                                    tolerance=MAX_SOURCE_CLOCK_OFFSET_SECONDS/60)
    if selected is None:
        raise FileNotFoundError('No MRMS %s within 2 min of %s' % (product,actual_time.isoformat()))
    key,sample=selected
    if product not in key:
        raise ValueError('MRMS CAPPI source key has wrong level: '+key)
    if abs((sample-actual_time).total_seconds())>MAX_SOURCE_CLOCK_OFFSET_SECONDS:
        raise ValueError('MRMS CAPPI times do not match')
    url=ingest.BUCKETS['mrms']+'/'+ingest.urllib.parse.quote(key,safe='/')
    raw=workdir/('cappi_%05d.grib2' % level)
    if url.endswith('.gz'):
        gz=raw.with_suffix(raw.suffix+'.gz')
        client.download(url,gz)
        with ingest.gzip.open(gz,'rb') as fh,raw.open('wb') as output:
            shutil.copyfileobj(fh,output,1024*1024)
        gz.unlink(missing_ok=True)
    else:client.download(url,raw)
    with raw.open('rb') as stream:
        if stream.read(4)!=b'GRIB':raise ValueError('CAPPI product is not GRIB2')
    return raw, key, sample


def convert_hour(client,wgrib2,t,outroot,compression=3):
    """Create one verified MRMS AGL store; commit only when both fields exist."""
    stamp=ingest.stamp(t)
    dest=outroot/'analysis'/('analysis_%s_%s.zarr' % (PRODUCT,stamp))
    if is_current(dest):return 'already'
    rap=outroot/'analysis'/('analysis_rap_pressure_%s.zarr'%stamp)
    try:
        terrain, terrain_info=persistent_terrain(outroot,rap)
    except FileNotFoundError:
        return 'pending_rap'
    with tempfile.TemporaryDirectory(prefix='evu-mrms-agl-') as td:
        scratch=Path(td)
        source_time,source_plan=select_cappi_sources(client,t)
        LOG.info('MRMS AGL source preflight OK for %s: %d synchronized CAPPI levels',
                 stamp,len(source_plan))
        provenance=[]
        def iter_cappis():
            for height in sorted(source_plan):
                raw,key,sample=_download_level(client,t,source_time,height,scratch,
                                               selected=source_plan[height])
                aligned=scratch/('lambert_%05d.grib2'%height)
                try:
                    values=_regrid_cappi(wgrib2,raw,aligned)
                    provenance.append({'msl_m':height,'source_time':ingest.iso(sample),
                                       's3_key':key})
                    yield height,values
                finally:
                    raw.unlink(missing_ok=True)
                    aligned.unlink(missing_ok=True)
        quality_counts={}
        outputs=interpolate_agl_grid(terrain,iter_cappis(),quality_counts)
        LOG.info('MRMS AGL %s sampling counts: %s',stamp,quality_counts)
        if not all(any(math.isfinite(x) for x in vals) for vals in outputs.values()):
            raise ValueError('At least one MRMS derived AGL field contains no valid values')
        dest.parent.mkdir(parents=True,exist_ok=True)
        temp=Path(tempfile.mkdtemp(prefix='.mrms-refd-agl-',dir=dest.parent))
        try:
            convert.atomic_json(temp/'.zgroup',{'zarr_format':2})
            grid=dict(align.TARGET)
            convert.atomic_json(temp/'.zattrs',{
                'model':'ANALYSIS','domain':'CONUS','init_time':ingest.iso(t),
                'valid_time':ingest.iso(t),'source_time':ingest.iso(source_time),
                'source_product':PRODUCT,'grid_order':'WE:SN',
                'dimensions':{'valid_time':1,'y':align.NY,'x':align.NX},
                'grid':grid,'mrms_agl_version':VERSION,
                'note':'MRMS CAPPI heights are MSL; interpolated to terrain+AGL on 3-km Lambert, NOT native MSL CAPPI.'})
            for agl,name in FIELDS.items():
                convert.write_array({'path':str(temp),**grid},name,outputs[agl],
                                    ingest.iso(t),{
                    'units':'dBZ','long_name':'%d km AGL Reflectivity (MRMS terrain-adjusted)'%(agl//1000),
                    'height_reference':'AGL','height_m':agl,'derived':True,
                    'derived_from':'MRMS MergedReflectivityQC MSL CAPPI + persistent RAP-derived surface elevation',
                    'vertical_interpolation':'nearest valid per-cell CAPPI bracket in linear Z (maximum %d m); nearest actual CAPPI within %d m otherwise'%(MAX_INTERPOLATION_GAP_M,MAX_NEAREST_LEVEL_OFFSET_M),
                    'horizontal_resampling':'nearest-neighbor from MRMS native grid',
                    'terrain_source':'Static cached terrain derived from '+terrain_info['source_store'],
                    'source_time':ingest.iso(source_time), 'source_product':PRODUCT},compression)
            convert.atomic_json(temp/'.conversion.json',{
                'name':dest.stem,'product':PRODUCT,'fields':list(FIELDS.values()),
                'valid_time':ingest.iso(t),'source_time':ingest.iso(source_time),
                'grid':grid,'mrms_agl_version':VERSION,
                'vertical_levels_msl':sorted(source_plan),
                'unavailable_levels_msl':sorted(set(LEVELS_MSL)-set(source_plan)),
                'max_interpolation_gap_m':MAX_INTERPOLATION_GAP_M,
                'max_nearest_level_offset_m':MAX_NEAREST_LEVEL_OFFSET_M,
                'quality_counts':quality_counts,'cappi_sources':provenance,
                'terrain_store':terrain_info['source_store'],
                'terrain_cache_sha256':terrain_info['sha256'],
                'method':'height_msl = terrain_msl + desired_height_agl; nearest valid column brackets in linear Z, limited nearest-level fallback'})
            for item in temp.rglob('*'):item.chmod(0o755 if item.is_dir() else 0o644)
            temp.chmod(0o755)
            if dest.exists():
                old=dest.with_name(dest.name+'.old')
                shutil.rmtree(old,ignore_errors=True)
                os.replace(dest,old);os.replace(temp,dest)
                shutil.rmtree(old,ignore_errors=True)
            else:os.replace(temp,dest)
        finally:
            if temp.exists():shutil.rmtree(temp)
        LOG.info('Created MRMS 1/4-km AGL at %s with %d CAPPI levels',stamp,len(provenance))
        return 'converted'
