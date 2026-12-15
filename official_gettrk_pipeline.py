#!/usr/bin/env python3
"""Isolated, bounded NCEP/GFDL gettrk v2026.01 model/cycle orchestration.

Uses native model GRIB2 (local WCOSS2 when available, S3 ranged GRIB message
reads otherwise) and the *official* executable, never a substitute detector.
When the official GRIB reader requires GDT 3.0, only private tracker staging
copies are regridded; the native model fields and research provenance remain intact.
Each run gets an isolated copy of the official run scripts and its own GRIB
index and work tree. Permanent data are ingested by official_gettrk_archive.py.
"""
from __future__ import annotations
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
import threading
from datetime import datetime, timezone
import gzip
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
from urllib.parse import urlparse
import official_gettrk_archive as store
import multi_model_to_zarr_wcoss2 as regional
import perf_monitor as perf
import gfs_to_zarr as gfs
import ai_to_zarr as ai
import wcoss2_local_sources as wcoss2_local

LOG=logging.getLogger('official-gettrk')
ALG=store.ALG
MODEL_RE=store.VALID_ID
FAMILY=lambda m:'regional' if m.startswith(('rrfs','refs_','hrrr')) else 'gfs' if m.startswith('gfs_') else 'ai'
CODES={'rrfs':'RRFT','refs_mean':'REFT','refs_m001':'R1FT','refs_m002':'R2FT',
       'refs_m003':'R3FT','refs_m004':'R4FT','refs_m005':'R5FT', 'hrrr':'HRRT',
       'gfs_v16':'G16T','gfs_v17':'G17T','aigfs':'AIFT','aigefs_mean':'AENT',
       'hgefs_mean':'HENT','gefs_mean':'GFET','eagle_solo':'EGST','eagle_member000':'E00T'}
INTS={'regional':1,'gfs':3,'ai':6}
MILESTONES={'regional':(12,24,48,60,84), 'gfs':(24,48,84,120,168,240),
            'ai':(24,48,84,120,168,240,300,384)}
# GFS and AI displayed Zarr fields both cover 160..310 E, 5..75 N.
# The previous tracker scan (180..340 E) missed the western 20 degrees
# and admitted lows 30 degrees east of the displayed forecast data.
# Bind defaults directly to the actual converter crop constants.
GLOBAL_VIEWER_BOUNDS=(float(gfs.WEST),float(gfs.EAST),float(gfs.SOUTH),float(gfs.NORTH))
if GLOBAL_VIEWER_BOUNDS!=(float(ai.WEST),float(ai.EAST),float(ai.SOUTH),float(ai.NORTH)):
    raise RuntimeError('GFS/AI geographic cropping no longer matches; update official tracking bounds deliberately')

def regional_native_grid_bounds():
    """Return a safe W/E/S/N envelope enclosing the native regional Lambert grid.

    Compute from the same metadata and spherical Lambert parameters used for
    the published RRFS/REFS/HRRR Zarr, not a hand-picked CONUS rectangle.
    The gettrk search API itself takes a rectangle. Off-grid points remain
    missing in the tracker-only regridding; viewer clipping uses the native
    *curved* Lambert boundary, not this rectangle.

    Half-degree outward rounding keeps the bounds divisible by 0.1, 0.05,
    0.025, 0.2 and 0.25 degree tracker-only output spacings.
    """
    g=regional.core.GRID_ATTRS
    if g.get('GRIB_gridType')!='lambert':
        raise RuntimeError('Regional grid type changed; re-evaluate official track bounds')
    n=math.sin(math.radians(float(g['GRIB_Latin1InDegrees'])))
    if not .1<n<1.:raise ValueError('Unsupported regional Lambert cone')
    phi=math.radians(float(g['GRIB_Latin1InDegrees']))
    r=6371229.0
    F=(math.cos(phi)*math.tan(math.pi/4+phi/2)**n)/n
    rho0=r*F/math.tan(math.pi/4+math.radians(float(g['GRIB_LaDInDegrees']))/2)**n
    lov=math.radians(float(g['GRIB_LoVInDegrees']))
    first_phi=math.radians(float(g['GRIB_latitudeOfFirstGridPointInDegrees']))
    first_lon=math.radians(float(g['GRIB_longitudeOfFirstGridPointInDegrees']))
    rho1=r*F/math.tan(math.pi/4+first_phi/2)**n
    x0=rho1*math.sin(n*(first_lon-lov))
    y0=rho0-rho1*math.cos(n*(first_lon-lov))
    xmax=(int(g['GRIB_Nx'])-1)*float(g['GRIB_DxInMetres'])
    ymax=(int(g['GRIB_Ny'])-1)*float(g['GRIB_DyInMetres'])
    if xmax<=0 or ymax<=0:raise ValueError('Invalid regional Lambert grid dimensions')
    loc=[]
    for i in range(65):
        t=i/64.
        for x,y in ((x0+t*xmax,y0),(x0+t*xmax,y0+ymax),
                    (x0,y0+t*ymax),(x0+xmax,y0+t*ymax)):
            xx=x; yy=rho0-y
            rho=math.hypot(xx,yy)
            lat=math.degrees(2*math.atan((r*F/rho)**(1/n))-math.pi/2)
            lon=(math.degrees(lov+math.atan2(xx,yy)/n)+360)%360
            loc.append((lon,lat))
    west=min(x for x,y in loc);east=max(x for x,y in loc)
    south=min(y for x,y in loc);north=max(y for x,y in loc)
    # Half degree outward margin. No more than half a degree beyond any
    # projected-grid edge; the final exact clipping lives in the viewer.
    return (math.floor(west*2)/2,math.ceil(east*2)/2,
            math.floor(south*2)/2,math.ceil(north*2)/2)

REGIONAL_VIEWER_ENVELOPE=regional_native_grid_bounds()

# MSLMA is GRIB2 discipline 0, category 3, parameter 198.  Unlike surface
# PRES, this is a model-native reduction to mean sea level; the converter
# already accepts it.  Require the official gettrk log to confirm this record
# was actually read before archiving any result.
# The official GFDL gettrk GRIB2 reader is documented for MSLP parameter
# numbers 192 (MSLET) and 1 (PRMSL). Native MSLMA is retained unchanged in
# the converter/display, but its *tracker staging copy only* is tagged MSLET
# using a metadata-only wgrib2 transform. Original pressure values and
# original GRIB source identifiers are preserved in archive provenance.
MSLP_IDS={'MSLET':192,'MSLMA':198,'PRMSL':1}
TRACKER_MSLP_ALIAS={'MSLET':'MSLET','MSLMA':'MSLET','PRMSL':'PRMSL'}
TRACKER_MSLP_ID={'MSLET':192,'PRMSL':1}

INVENTORY_KEYS=(
  [('ABSV',str(p)+' mb') for p in (850,700)]
  +[(short,str(p)+' mb') for p in (850,700,500,200) for short in ('UGRD','VGRD','HGT')]
  +[(short,'10 m above ground') for short in ('UGRD','VGRD')]
  +[(short,str(p)+' mb') for p in (850,1000,925,800,750,700,650,600) for short in ('TMP','SPFH','RH')]
  +[('VVEL','500 mb'),('LAND','surface')]
)

def remote(path):return str(path).startswith(('https://','http://'))

def get_src(model,date,cycle,hour):
    # Native GRIB source definitions are imported from the LIVE converters,
    # preventing silent drift in URL/name formats as operations change.
    if model=='gfs_v17':
        base=os.environ.get('GFS_V17_BASE_DIR',str(gfs.V17_BASE))
        archive=os.environ.get('GFS_V17_ARCHIVE_DIR',str(gfs.V17_ARCHIVE_BASE))
        available, source_root=gfs.v17_resolve_source(date,cycle,hour,base,archive)
        return [available or gfs.v17_path(date,cycle,hour,base)]
    if model=='gfs_v16':
        tmpl=os.environ.get('OFFICIAL_GFS_V16_LOCAL_TEMPLATE','')
        if tmpl:
            return [Path(tmpl.format(date=date,cycle=cycle,hour=hour,hh=f'{hour:03d}'))]
        return [wcoss2_local.gfs_v16(date,cycle,hour) or
                gfs.v16_url(date,cycle,hour,os.environ.get('OFFICIAL_GFS_V16_BASE_URL',str(gfs.V16_BASE)))]
    if model in ai.MODELS or model=='gefs_mean':
        model='gefs_mean' if model.startswith('gefs_') else model
        # GEFS: use the complete native 0.5-degree mean GRIB for internally
        # consistent pressure/surface grids. Publish a 0.25° store alias.
        override={
          'aigfs':os.environ.get('AI_AIGFS_LOCAL_BASE'),
          'aigefs_mean':os.environ.get('AI_AIGEFS_LOCAL_BASE'),
          'hgefs_mean':os.environ.get('AI_HGEFS_LOCAL_BASE')}
        if model in ai.LOCAL_MODELS and os.environ.get('AI_SOURCE_MODE','local')=='local':
            local=ai.source_local_paths(model,date,cycle,hour,
                         {model:override[model]} if override.get(model) else None)
            if local:return [local[p] for p in ('pres','sfc','combined') if p in local]
            # GEFS is also hosted on S3: a local GEFS lead may simply be
            # late. Preserve that operational fallback without relaxing the
            # locally authoritative AIGFS/AIGEFS/HGEFS policy.
            if model!='gefs_mean':
                return [ai.source_local_paths(model,date,cycle,hour,
                         {model:override[model]} if override.get(model) else None)[p]
                         for p in ('pres','sfc')]
        remote_bases={'eagle_solo':os.environ.get('AI_EAGLE_SOLO_BASE'),
          'eagle_member000':os.environ.get('AI_EAGLE_MEMBER000_BASE'),
          'gefs_mean':os.environ.get('AI_GEFS_BASE')}
        parts=ai.source_urls(model,date,cycle,hour,
                     {model:remote_bases[model]} if remote_bases.get(model) else None)
        return list(parts.values())
    if model in regional.MODELS:
        parts=regional.PRODUCTS[regional.family(model)]
        return [wcoss2_local.regional(model,date,cycle,hour,product) or
                regional.file_urls(model,date,cycle,hour,product)[0] for product in parts]
    raise ValueError('No GRIB resolver for '+model)

def inventory(client,wgrib2,src):
    src=str(src)
    if remote(src):
        if os.environ.get('OFFICIAL_TRACK_ALLOW_REMOTE','1')!='1':
            raise FileNotFoundError('Remote GRIB disabled by OFFICIAL_TRACK_ALLOW_REMOTE=0: '+src)
        length=client.size(src)
        rows=regional.core.parse_idx(client.text(src+'.idx'),length)
    else:
        f=Path(src)
        if not f.is_file() or f.stat().st_size<16:raise FileNotFoundError(src)
        size_before=f.stat()
        idx=f.with_name(f.name+'.idx')
        lines=(idx.read_text(errors='replace') if idx.is_file() else subprocess.run(
            [wgrib2,src,'-s'],check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True).stdout)
        size_after=f.stat()
        if size_before.st_size!=size_after.st_size or size_before.st_mtime_ns!=size_after.st_mtime_ns:
            raise RuntimeError('Native GRIB changed during inventory: '+src)
        rows=regional.core.parse_idx(lines,size_after.st_size)
    if not rows:raise ValueError('Empty GRIB inventory: '+src)
    return rows

def contains(row,short,level):
    # Exact native short name and level; no accidental use of surface pressure
    # in place of sea-level pressure, or cloud-base HGT as 850 hPa HGT.
    return row['short_name'].strip().upper().split()[0]==short and ':'+level.lower()+':' in row['text'].lower()

def plotted_mslp_choice(output_root,model,date,cycle,hour):
    """Get EXACT field selected for the plotted Zarr hour, if recorded.

    This is authoritative over a fresh independent inventory scan. Different
    converter families persist that provenance in separate manifest layouts.
    Missing manifests are supported for legacy backfills, with a warning.
    """
    output_root=Path(output_root)
    base=f'{model}_{date}_{cycle}00'
    if model in regional.MODELS:
        path=output_root/(base+'.selection.json')
        section=('forecast_hours',f'{hour:03d}')
    else:
        root=Path(os.environ.get('WORK_ROOT',str(output_root.parent/'work')))
        subdir='gfs_manifests' if FAMILY(model)=='gfs' else 'ai_manifests'
        path=root/subdir/(base+'.zarr.json')
        section=('hours',str(hour))
    if not path.is_file():
        LOG.warning('%s F%03d: converter MSLP manifest unavailable at %s; using shared pressure preference',model,hour,path)
        return None
    try:
        manifest=json.loads(path.read_text())
        entry=manifest.get(section[0],{}).get(section[1],{})
        if model in regional.MODELS:
            selection=entry.get('selections',{}).get('mslp') or {}
            record=selection.get('inventory','')
            product=selection.get('product')
        else:
            record=entry.get('mslp_source_inventory') or ''
            product=None
        if not record:
            LOG.warning('%s F%03d: converter manifest has no pressure inventory: %s',model,hour,path)
            return None
        parts=record.split(':')
        if len(parts)<5:raise ValueError('Malformed plotted pressure inventory')
        alias=parts[3].strip().upper().split()[0]
        if alias not in MSLP_IDS or ':mean sea level:' not in record.lower():
            raise ValueError(f'Unsupported plotted pressure field {alias!r}, inventory={record[:180]!r}')
        return {'alias':alias,'product':product,'inventory':record,'manifest':str(path)}
    except (OSError,TypeError,ValueError,KeyError,IndexError) as exc:
        raise ValueError(f'Invalid converter MSLP provenance {path} F{hour}: {exc}') from exc

def select_native_records(part_rows, expected=None, part_names=None):
    """Choose a real mean-sea-level pressure field and native auxiliary data.

    Honor the exact field plotted for this cycle/hour when converter metadata
    are available. Otherwise follow its shared MSLET -> MSLMA -> PRMSL order.
    Never substitute surface pressure.
    """
    selected=[[] for _ in part_rows]
    mslp=None
    preference=(expected['alias'],) if expected else tuple(regional.MSLP_PREFERENCE)
    for alias in preference:
        order=list(range(len(part_rows)))
        if expected and expected.get('product') and part_names:
            same=[i for i,p in enumerate(part_names) if p==expected['product']]
            if not same:
                raise ValueError(f'Plotted MSLP product {expected["product"]!r} unavailable from native resolver')
            order=same
        for i in order:
            rows=part_rows[i]
            matches=[r for r in rows if contains(r,alias,'mean sea level')]
            if expected and matches:
                # If several variants of the same field exist, preserve the
                # exact forecast product/time selected by the converter.
                recorded=expected.get('inventory','')
                exact=next((r for r in matches if r['text']==recorded),None)
                match=exact or matches[0]
            else:
                match=matches[0] if matches else None
            if match:
                mslp=(i,match,alias);break
        if mslp:break
    if not mslp:
        slp=[]
        for rows in part_rows:
            slp.extend(sorted({r['short_name'] for r in rows
                if ':mean sea level:' in r['text'].lower()}))
        raise ValueError(('Plotted native MSLP '+expected['alias']+' not found; ' if expected else 'No native supported MSLP (MSLET/MSLMA/PRMSL); ') +
                         'available mean-sea-level records='+str(slp)+
                         '; surface PRES is not an MSLP substitute')
    part,row,alias=mslp;selected[part].append(row)
    missing=[]
    for short,level in INVENTORY_KEYS:
        located=False
        for i,rows in enumerate(part_rows):
            match=next((r for r in rows if contains(r,short,level)),None)
            if match:
                selected[i].append(match);located=True;break
        if not located:missing.append(short+':'+level)
    # NCEP gettrk requires MSLP, 10m winds and 850-hPa fields for diagnostics.
    # MSLP-only output is not a scientifically validated full tracker result.
    for field in ('UGRD:850 mb','VGRD:850 mb','UGRD:10 m above ground','VGRD:10 m above ground'):
        if field in missing:raise ValueError('Incomplete cyclone input: missing '+field)
    return selected,alias,missing

def extract_part(client,src,rows,selected,out):
    if not selected:return 0
    chunks=[{'record':r} for r in sorted(selected,key=lambda x:x['offset'])]
    if remote(src):
        regional.core.download_partial(client,str(src),chunks,out)
    else:
        with Path(src).open('rb') as fin,Path(out).open('wb') as fout:
            for r in sorted(selected,key=lambda x:x['offset']):
                fin.seek(r['offset']);remaining=r['end']-r['offset']+1
                while remaining:
                    b=fin.read(min(1024*1024,remaining))
                    if not b:raise IOError('Source truncated while collecting GRIB records: '+str(src))
                    fout.write(b);remaining-=len(b)
    if out.stat().st_size<16:raise ValueError('Subset GRIB empty')
    return out.stat().st_size

def inspect_staged_product_template(wgrib2, grib_path, model, hour, tracker_alias):
    """Choose getgb2's exact JPDTN from the staged native GRIB2 records.

    The getgb2 reader matches the specified product-definition template
    *exactly*. A derived ensemble mean commonly uses template 4.2 (JPDTN=2),
    whereas an individual member commonly uses template 4.1 (JPDTN=1).
    Guessing from model names caused mean fields to fail at getgridinfo F000.

    A single gettrk execution has one JPDTN for its meteorological reads. Fail
    explicitly if the selected input records disagree, rather than silently
    dropping fields or altering their scientific product definitions. No native
    GRIB or staged GRIB metadata is rewritten by this inspection.
    """
    def run_inventory(*options):
        proc=subprocess.run([wgrib2,str(grib_path),*options],check=True,
                            stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        return proc.stdout.splitlines()

    details={}
    for line in run_inventory('-s'):
        match=re.match(r'^\s*(\d+(?:\.\d+)?):\d+:',line)
        if match:details[match.group(1)]={'inventory':line}
    if not details:
        raise RuntimeError(f'{model} F{hour:03d}: no inventory records in staged GRIB2')

    # wgrib2 releases use two distinct formats for -pdt output:
    #   1:4:code table 4.0=2 Derived forecasts ...  (older releases)
    #   1:4:pdt=2                              (newer releases)
    # Both are official -pdt inventory formats; the native message's Section 4
    # is read without modifying a single field or its product definition.
    pdt_lines=run_inventory('-pdt')
    pdts={}
    for line in pdt_lines:
        match=re.match(r'^\s*(\d+(?:\.\d+)?):\d+:',line)
        code=re.search(r'\b(?:code\s+table\s+4\.0|pdt)\s*=\s*(\d+)\b',line,re.I)
        if match and code:pdts[match.group(1)]=int(code.group(1))
    if set(pdts)!=set(details):
        sample=' | '.join(x[:120] for x in pdt_lines[:3])
        raise RuntimeError(f'{model} F{hour:03d}: could not determine GRIB2 product '
            f'templates for every selected message (inventory={len(details)}, '
            f'PDT={len(pdts)}); sample -pdt output: {sample!r}; '
            'refusing an unverified gettrk run')

    for index,pdt in pdts.items():details[index]['pdt']=pdt
    pressure=[r for r in details.values() if
              f':{tracker_alias}:mean sea level:' in r['inventory']]
    if len(pressure)!=1:
        raise RuntimeError(f'{model} F{hour:03d}: expected one staged '
            f'{tracker_alias}:mean sea level field, found {len(pressure)}')
    selected=pressure[0]['pdt']
    # Template 0 (deterministic), 1 (individual ensemble), 2 (ensemble
    # derived mean) are the known same-time supported forms in this workflow.
    if selected not in (0,1,2):
        raise RuntimeError(f'{model} F{hour:03d}: native MSLP product template '
            f'{selected} not yet validated for gettrk; preserve source GRIB '
            'and investigate before changing the scientific product definition')
    mismatched=[(r['inventory'].split(':',3)[-1][:90],r['pdt'])
                for r in details.values() if r['pdt']!=selected]
    if mismatched:
        from collections import Counter
        counts=dict(Counter(pdts.values()))
        raise RuntimeError(f'{model} F{hour:03d}: mixed GRIB2 product templates '
            f'{counts}, MSLP uses template {selected}; gettrk takes one '
            f'g2_jpdtn per run. Examples of incompatible fields: '
            f'{mismatched[:5]}. No native data changed')
    return selected


def grid_template_inventory(wgrib2, grib_path, *, label='tracker GRIB'):
    """Check each selected GRIB field's grid template, refusing unknown layouts.

    The official GRIB2 getgridinfo search requires GDT 3.0.  Projected
    model grids (for example RRFS/REFS Lambert GDT 3.30) must be regridded
    in the *private tracker input*, never in the model's original GRIB/Zarr.
    """
    proc=subprocess.run([wgrib2,str(grib_path),'-grid'],check=True,
                        stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    inventory=[line for line in proc.stdout.splitlines() if
               re.match(r'^\s*\d+(?:\.\d+)?:\d+:',line)]
    grids=[]
    for line in inventory:
        match=re.search(r'\bgrid_template\s*=\s*(\d+)\b',line,re.I)
        if match is None:
            raise RuntimeError(f'{label}: unrecognized wgrib2 -grid inventory: {line[:160]}')
        grids.append(int(match.group(1)))
    if not grids:
        raise RuntimeError(f'{label}: no GRIB2 grid templates returned by wgrib2 -grid')
    return tuple(grids)


def _grib_signatures(wgrib2,path):
    """Order-independent field signatures, including ensemble and lead metadata."""
    proc=subprocess.run([wgrib2,str(path),'-s'],check=True,
                        stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    fields=[]
    for line in proc.stdout.splitlines():
        match=re.match(r'^\s*\d+(?:\.\d+)?:\d+:(.+)$',line)
        if match:fields.append(match.group(1))
    if not fields:raise RuntimeError(f'No meteorological records in {path}')
    return Counter(fields)


def _tracker_grid(model,bounds,step):
    """Build a bounded, exactly aligned regular lat/lon research grid."""
    west,east,south,north=map(float,bounds)
    if not (0.025 <= step <= 0.25) or not math.isfinite(step):
        raise ValueError('OFFICIAL_TRACK_REGRID_STEP_DEG must be between 0.025 and 0.25')
    if not all(map(math.isfinite,(west,east,south,north))) or not (0<=west<east<=360 and -90<=south<north<=90):
        raise ValueError(f'Invalid official tracker research bounds: {bounds!r}')
    nx=round((east-west)/step)+1
    ny=round((north-south)/step)+1
    if (abs((nx-1)*step-(east-west))>1e-6 or
        abs((ny-1)*step-(north-south))>1e-6):
        raise ValueError(f'Tracker region {bounds!r} not divisible by grid spacing {step}; '
                         'choose a step that exactly fits the bounds')
    if nx*ny>2_000_000:
        raise ValueError(f'Tracker regrid would require {nx*ny:,} grid points; '
                         'maximum is 2,000,000 per forecast field')
    return ('latlon', f'{west:g}:{nx}:{step:g}',f'{south:g}:{ny}:{step:g}'),(nx,ny)


def ensure_tracker_grid(wgrib2,grib_path,model,hour,bounds,step):
    """Safely regrid a private staged input when its GDT is not regular lat/lon.

    Wgrib2's -new_grid requires U/V vectors to be ordered and paired.  Using
    -new_grid_order ensures all available vector pairs are rotated together;
    any orphaned wind field causes an explicit failure before gettrk executes.
    Compare every original inventory signature to the final file, then only
    replace the staged file after full verification of regular-lat/lon GDTs.
    """
    native=grid_template_inventory(wgrib2,grib_path,label=f'{model} F{hour:03d} native')
    if set(native)=={0}:
        return {'performed':False,'native_gdts':[0],'tracker_gdt':0}
    if len(set(native))!=1:
        raise RuntimeError(f'{model} F{hour:03d}: mixed source GDTs {sorted(set(native))}; '
                           'do not interpolate incompatible native fields together')
    if os.environ.get('OFFICIAL_TRACK_REGRID_ENABLED','1')!='1':
        raise RuntimeError(f'{model} F{hour:03d}: native GDT={native[0]} is not '
                           'regular lat/lon; tracker-only regrid disabled by configuration')
    grid,dims=_tracker_grid(model,bounds,step)
    src_inventory=_grib_signatures(wgrib2,grib_path)
    stage=Path(grib_path).parent
    ordered=stage/f'.gettrk_uvorder_{hour:03d}.grib2'
    orphans=stage/f'.gettrk_uvorphan_{hour:03d}.grib2'
    warped=stage/f'.gettrk_latlon_{hour:03d}.grib2'
    env=os.environ.copy()
    # Avoid multiplying thread pools across simultaneous regional GRIB tasks.
    env.update(OMP_NUM_THREADS='1',OMP_THREAD_LIMIT='1')
    try:
        try:
            subprocess.run([wgrib2,str(grib_path),'-new_grid_order',
                            str(ordered),str(orphans)],check=True,
                           stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,
                           env=env)
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(f'{model} F{hour:03d}: wgrib2 -new_grid_order '
                f'unavailable/failed: {(exc.stderr or "")[-500:]}') from exc
        if not ordered.is_file() or ordered.stat().st_size<16:
            raise RuntimeError(f'{model} F{hour:03d}: no GRIB output from -new_grid_order')
        if orphans.is_file() and orphans.stat().st_size>0:
            raise RuntimeError(f'{model} F{hour:03d}: unpaired U/V records after '
                               '-new_grid_order; refusing to silently omit wind fields')
        try:
            subprocess.run([wgrib2,str(ordered),'-set_grib_type','same',
                            '-new_grid_winds','earth',
                            '-new_grid_interpolation','bilinear',
                            '-if',':LAND:surface:',
                            '-new_grid_interpolation','neighbor','-fi',
                            '-new_grid',*grid,str(warped)],check=True,
                           stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,
                           env=env)
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(f'{model} F{hour:03d}: wgrib2 -new_grid failed; '
                f'check IPOLATES support: {(exc.stderr or "")[-700:]}') from exc
        if not warped.is_file() or warped.stat().st_size<16:
            raise RuntimeError(f'{model} F{hour:03d}: no interpolated GRIB output')
        out_inventory=_grib_signatures(wgrib2,warped)
        if out_inventory!=src_inventory:
            lost=list((src_inventory-out_inventory).elements())[:5]
            added=list((out_inventory-src_inventory).elements())[:5]
            raise RuntimeError(f'{model} F{hour:03d}: regrid changed GRIB '
                f'field inventory (lost={lost}, added={added}); refusing incomplete tracking')
        gdts=grid_template_inventory(wgrib2,warped,label=f'{model} F{hour:03d} latlon')
        if len(gdts)!=sum(out_inventory.values()) or set(gdts)!={0}:
            raise RuntimeError(f'{model} F{hour:03d}: output grid verification '
                f'failed: templates={sorted(set(gdts))}, count={len(gdts)}')
        warped.replace(grib_path)
        LOG.info('%s F%03d: tracker-only GDT %d -> GDT 0, %d x %d at %.3f deg; '
                 'U/V wind pairs rotated to earth-relative, %d fields preserved',
                 model,hour,native[0],*dims,step,sum(out_inventory.values()))
        return {'performed':True,'native_gdts':[native[0]],'tracker_gdt':0,
                'tracker_grid':' '.join(grid),'grid_dims':list(dims),
                'grid_step_degrees':step,'vector_winds':'earth',
                'interpolation':'bilinear_except_land_nearest'}
    finally:
        for temp in (ordered,orphans,warped):temp.unlink(missing_ok=True)


def stage_hour(wgrib2,model,date,cycle,hour,stage,filebase,client,output_root=None,tracker_tag=None,
               tracker_bounds=None,regrid_step=0.10):
    inputs=get_src(model,date,cycle,hour)
    # Missing optional secondary sources are skipped if primary still has all
    # required fields. Inventory failures are recorded for review.
    good=[];rows=[];errors=[];part_names=[]
    expected=plotted_mslp_choice(output_root,model,date,cycle,hour) if output_root is not None else None
    for item,src in enumerate(inputs):
        try:
            part=inventory(client,wgrib2,src)
            good.append(src);rows.append(part)
            if model in regional.MODELS:
                products=list(regional.PRODUCTS[regional.family(model)])
                part_names.append(products[item])
            else:
                part_names.append(None)
        except Exception as exc:errors.append(str(src)+': '+str(exc)[:180])
    if not rows:raise FileNotFoundError('No readable native GRIB sources: '+'; '.join(errors)[:350])
    try:
        selected,mslp,missing=select_native_records(rows,expected=expected,part_names=part_names)
    except ValueError as exc:
        summary='; '.join(f'{str(src)} [{len(part)} GRIB records]' for src,part in zip(good,rows))
        raise ValueError(f'{model} {date}{cycle} F{hour:03d}: {exc}; '
                         f'readable sources: {summary[:900]}; '
                         f'other input errors: {"; ".join(errors)[:350]}') from exc
    pieces=[]
    for i,part in enumerate(selected):
        if not part:continue
        p=stage/f'.part_{hour:03d}_{i}.grib2'
        extract_part(client,good[i],rows[i],part,p);pieces.append(p)
    if not pieces:raise ValueError('No selected model-native GRIB records')
    if len(pieces)>1:
        # A GRIB file may concatenate messages only when the selected
        # pressure and surface products occupy the same native grid. GEFS
        # uses its consistent 0.5-degree combined stream instead.
        grids=[]
        for piece in pieces:
            result=subprocess.run([wgrib2,str(piece),'-d','1','-grid'],
                                  stdout=subprocess.PIPE,stderr=subprocess.PIPE,
                                  text=True,check=True)
            description=result.stdout
            dims=re.search(r'\(\s*(\d+)\s*x\s*(\d+)\s*\)',description)
            if not dims:raise ValueError('Cannot verify native GRIB grid compatibility: '+description[:180])
            gridtype=('lambert' if 'lambert' in description.lower() else
                      'latlon' if ('lat-lon' in description.lower() or 'lat lon' in description.lower()) else
                      'other')
            grids.append((gridtype,int(dims[1]),int(dims[2])))
        if len(set(grids))>1:raise ValueError('Incompatible native grids in selected GRIB products: '+str(grids))
    dest=stage/f'{filebase}.f{hour*60:05d}'
    try:
        with dest.open('wb') as out:
            for piece in pieces:
                with piece.open('rb') as src:shutil.copyfileobj(src,out,4*1024*1024)
        if dest.stat().st_size<16:raise ValueError('Empty staged GRIB2')
        # gettrk handles standard parameter IDs 192 and 1. Some operational
        # model families plot native MSLMA (198). Change ONLY the parameter
        # metadata in this private tracker input; wgrib2 -grib preserves the
        # original packed data, while provenance retains original MSLMA.
        # All forecast hours in one official run must carry the SAME GRIB
        # parameter number. A model can legitimately switch native pressure
        # reduction sources by lead; keep its plotted numerical values but
        # retag the per-job GRIB metadata to the first lead's supported ID.
        tracker_alias=tracker_tag or TRACKER_MSLP_ALIAS[mslp]
        if tracker_alias not in TRACKER_MSLP_ID:
            raise ValueError('Unsupported tracker MSLP tag '+str(tracker_alias))
        if tracker_alias!=mslp:
            converted=stage/f'.renamed_{hour:03d}.grib2'
            subprocess.run([wgrib2,str(dest),'-if',f':{mslp}:mean sea level:',
                            '-set_var',tracker_alias,'-fi','-grib',str(converted)],
                           check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            if not converted.is_file() or converted.stat().st_size<16:
                raise RuntimeError('Tracker staging could not preserve model-native '+mslp+' as '+tracker_alias+'-tagged GRIB')
            check=subprocess.run([wgrib2,str(converted),'-s'],check=True,
                       stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True).stdout
            if check.count(':'+tracker_alias+':mean sea level:')!=1 or ':'+mslp+':mean sea level:' in check:
                raise RuntimeError('Pressure metadata normalization failed for '+mslp+' to '+tracker_alias+'; refusing archival')
            converted.replace(dest)
    finally:
        for p in pieces:p.unlink(missing_ok=True)
    if tracker_bounds is None:
        tracker_bounds=(REGIONAL_VIEWER_ENVELOPE if FAMILY(model)=='regional' else
                        GLOBAL_VIEWER_BOUNDS)
    grid_info=ensure_tracker_grid(wgrib2,dest,model,hour,tracker_bounds,regrid_step)
    pdt=inspect_staged_product_template(wgrib2,dest,model,hour,tracker_alias)
    return {'hour':hour,'mslp':mslp,'tracker_mslp':tracker_alias,'tracker_pdt':pdt,
            'tracker_grid':grid_info,
            'plotted_mslp_provenance':expected,'native_files':[str(s) for s in good],
            'missing_optional_fields':missing,'source_errors':errors,
            'staged_bytes':dest.stat().st_size}

def _netcdf_runtime_dir(binary):
    """Resolve the same genuine NetCDF SONAME used by the tested binary.

    WCOSS2 jobs may execute on different login nodes, with different default
    module stacks. The inherited loader PATH or NETCDF installation variables
    can retain the previously working ABI even when `ldd` cannot resolve it.
    Never substitute a different SONAME or modify the executable.
    """
    override=os.environ.get('OFFICIAL_GETTRK_NETCDF_LIB_DIR','').strip()
    if override:
        directory=Path(override).expanduser().resolve()
        if not directory.is_dir() or not (directory/'libnetcdf.so.18').is_file():
            raise RuntimeError('OFFICIAL_GETTRK_NETCDF_LIB_DIR must identify an existing '
                'directory with genuine libnetcdf.so.18: '+str(directory))
        return str(directory)
    candidates=[]
    proc=subprocess.run(['ldd',str(binary)],text=True,capture_output=True,check=False)
    match=re.search(r'(?m)^\s*libnetcdf\.so\.18\s*=>\s*(/[^\s]+)',proc.stdout)
    if match:
        candidates.append(Path(match.group(1)).parent)
    for key in ('LD_LIBRARY_PATH','LIBRARY_PATH'):
        candidates.extend(Path(x) for x in os.environ.get(key,'').split(':') if x)
    # Known working WCOSS2 ABI for this tested gettrk.x (verified November 2026).
    # A review-template replacement removed the former explicit override;
    # recover the genuine old ABI *only if the exact SONAME exists*.
    # Never fabricate a symlink or assume that a newer netcdf module is compatible.
    candidates.append(Path('/apps/prod/hpc-stack/intel-19.1.3.304/cray-mpich-8.1.4/netcdf/4.7.4/lib'))
    for key in ('NETCDF_LIB_DIR','NETCDF_LIBRARY_DIR'):
        if os.environ.get(key):candidates.append(Path(os.environ[key]))
    for key in ('NETCDF','NETCDF_HOME','NETCDF_ROOT','NETCDF_DIR'):
        if os.environ.get(key):
            root=Path(os.environ[key]);candidates.extend([root/'lib',root/'lib64'])
    # Dynamic linker cache is host specific, safe and fast; only accept the
    # requested SONAME and let the post-reset preflight verify full linking.
    try:
        out=subprocess.run(['ldconfig','-p'],text=True,capture_output=True,timeout=5)
        for m in re.finditer(r'(?m)^\s*libnetcdf\.so\.18\s+\([^\n]+=>\s*(/\S+)',out.stdout):
            candidates.append(Path(m.group(1)).parent)
    except (OSError,subprocess.TimeoutExpired):pass
    seen=set()
    for candidate in candidates:
        key=str(candidate)
        if key in seen:continue
        seen.add(key)
        if (candidate/'libnetcdf.so.18').is_file():
            return str(candidate.resolve())
    return ''


def _jpeg_runtime_dir(binary):
    """Find the real libjpeg.so.9, not a fabricated ABI symlink."""
    override=os.environ.get('OFFICIAL_GETTRK_JPEG_LIB_DIR','').strip()
    if override:
        directory=Path(override).expanduser().resolve()
        if not (directory/'libjpeg.so.9').is_file():
            raise RuntimeError('OFFICIAL_GETTRK_JPEG_LIB_DIR must contain libjpeg.so.9: '+str(directory))
        return str(directory)
    candidates=[]
    proc=subprocess.run(['ldd',str(binary)],text=True,capture_output=True,check=False,timeout=20)
    match=re.search(r'(?m)^\s*libjpeg\.so\.9\s*=>\s*(/[^\s]+)',proc.stdout)
    if match:candidates.append(Path(match.group(1)).parent)
    candidates.extend(Path(x) for x in os.environ.get('LD_LIBRARY_PATH','').split(':') if x)
    candidates.append(Path('/apps/spack/libjpeg/9c/intel/19.1.3.304/jkr3isi257ktoouprwaxcn4twtye747z/lib'))
    candidates.extend(sorted(Path('/apps/spack/libjpeg/9c/intel/19.1.3.304').glob('*/lib')))
    for directory in candidates:
        if (directory/'libjpeg.so.9').is_file():return str(directory.resolve())
    return ''


def preflight_gettrk_runtime(root, source_binary):
    """Validate the *same* module-reset environment used by runtrkr.sh.

    This deliberately happens BEFORE staging dozens of large GRIB subsets.
    A module-reset-induced missing dependency must never burn 25+ minutes of
    I/O merely to die at executable launch.
    """
    binary=Path(source_binary).resolve()
    script=(root/'compile/system-envs/intel/wcoss2.sh').resolve()
    runtime=os.environ.copy()
    directory=_netcdf_runtime_dir(binary)
    if directory:
        runtime['EVU_GETTRK_NETCDF_LIB_DIR']=directory
    jpeg=_jpeg_runtime_dir(binary)
    if jpeg:runtime['EVU_GETTRK_JPEG_LIB_DIR']=jpeg
    # Source the private runtime script, which calls `module reset`, just
    # as runtrkr.sh will.  Validate ALL dependencies, not only NetCDF.
    # Match the private per-job script: its appended NetCDF export runs AFTER
    # wcoss2.sh resets modules. The exported path is not enough by itself.
    probe='source "$1" >/dev/null 2>&1 || exit 23; ldd "$2"'
    try:
        check=subprocess.run(['bash','-c',probe,'_preflight',str(script),str(binary)],
            env=runtime,cwd=str(root/'run/scripts/grib'),text=True,
            stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=60)
    except (subprocess.TimeoutExpired,OSError) as exc:
        raise RuntimeError('Official gettrk runtime preflight could not execute: '+str(exc)) from exc
    unresolved=[line.strip() for line in check.stdout.splitlines() if 'not found' in line]
    if check.returncode or unresolved:
        msg='; '.join(unresolved) if unresolved else check.stdout[-1800:].strip()
        raise RuntimeError('Official gettrk runtime preflight FAILED before GRIB staging: '+msg+
            '. The tracker wcoss2.sh resets modules. Load a matching NetCDF '
            'module in the captured cron environment or set '
            'OFFICIAL_GETTRK_NETCDF_LIB_DIR to a directory containing '
            'the compiled executable\'s libnetcdf.so.18; '
            'set OFFICIAL_GETTRK_JPEG_LIB_DIR to the genuine libjpeg.so.9 directory if needed; '
            'also check ldd of the executable after sourcing wcoss2.sh.')
    LOG.info('gettrk runtime preflight OK: shared dependencies found after wcoss2 module reset%s',
             (' (NetCDF directory '+directory+')' if directory else '')+(' (JPEG directory '+jpeg+')' if jpeg else ''))
    return runtime


def isolated_root(source,tmp):
    """Copy official run scripts only; never edit the shared tested checkout.

    The expensive compiled executable is symlinked; per-job script and work
    files are private. Running two model cycles cannot overwrite a namelist.
    """
    source=Path(source);root=Path(tmp)/'official_tracker'
    for name in ('scripts','subscripts','init_data'):
        shutil.copytree(source/'run'/name,root/'run'/name,
                        ignore=shutil.ignore_patterns('*.o','*.mod','*.log','__pycache__','archived_vitals'))
    (root/'run/work/tmpfiles').mkdir(parents=True)
    (root/'run/subscripts/archived_vitals').mkdir(exist_ok=True)
    (root/'compile/src_code/exec').mkdir(parents=True)
    (root/'compile/system-envs/intel').mkdir(parents=True)
    (root/'compile/src_code/exec/gettrk.x').symlink_to((source/'compile/src_code/exec/gettrk.x').resolve())
    env_src=source/'compile/system-envs/intel/wcoss2.sh'
    env_dst=root/'compile/system-envs/intel/wcoss2.sh'
    shutil.copy2(env_src,env_dst)
    env_text=env_dst.read_text()
    if 'module load libjpeg/9c' not in env_text:
        with env_dst.open('a') as f:f.write('\n# EVU runtime dependency used by libg2\nmodule load libjpeg/9c || true\n')
    else:
        # The explicit ABI directory and full ldd preflight are authoritative.
        env_dst.write_text(re.sub(r'(?m)^(\s*module load libjpeg/9c)\s*$',r'\1 || true',env_text))
    # `wcoss2.sh` begins with `module reset`, which can unload the NetCDF
    # library used to link the official binary. Only append the directory
    # selected by runtime preflight; do NOT modify the shared checkout.
    with env_dst.open('a') as f:
        f.write('\n# EVU gettrk: preserve the compiled NetCDF SONAME after module reset\n'
                'if [[ -n "${EVU_GETTRK_NETCDF_LIB_DIR:-}" ]]; then\n'
                '  export LD_LIBRARY_PATH="${EVU_GETTRK_NETCDF_LIB_DIR}:${LD_LIBRARY_PATH:-}"\n'
                'fi\n'
                'if [[ -n "${EVU_GETTRK_JPEG_LIB_DIR:-}" ]]; then\n'
                '  export LD_LIBRARY_PATH="${EVU_GETTRK_JPEG_LIB_DIR}:${LD_LIBRARY_PATH:-}"\n'
                'fi\n')
    fields={'rootdir':root,'rundir':root/'run','scrdir':root/'run/scripts',
        'workdir':root/'run/work','compdir':root/'compile','codedir':root/'compile/src_code',
        'execdir':root/'compile/src_code/exec','builddir':root/'compile/src_code/build',
        'logdir':root/'compile/src_code/logfiles','system':'wcoss2','compiler':'intel',
        'clean':'fresh','mode':'prod'}
    (root/'run/work/tmpfiles/compileinputs.txt').write_text(''.join(f'{k}={json.dumps(str(v))}\n' for k,v in fields.items()))
    # Skip copying multi-GB native GRIB. The isolated WCOSS2 checkout can
    # already have the safe symlink patch from the hand-tested GFS run.
    p=root/'run/subscripts/grib_multi_fileseq.sh'
    p.write_text(normalize_grib_multi(p.read_text()))
    return root

def normalize_grib_multi(script):
    """Accept *only* the known upstream copy and tested symlink variants.

    Remains strict for unfamiliar script changes, but a previously applied
    symlink/index optimization is not a fatal error. Always edits the private
    per-job copy, never the compiled tracker checkout.
    """
    copied='cp ${datadir}/${filebase}.f${min5} ${wdir}/.'
    linked='ln -s -f ${datadir}/${filebase}.f${min5} ${wdir}/.'
    n_copy=script.count(copied)
    n_link=script.count(linked)
    if (n_copy,n_link) not in ((1,0),(0,1)):
        raise RuntimeError('Unrecognized GRIB staging step in official grib_multi_fileseq.sh; verify manually')
    if n_copy:
        script=script.replace(copied,linked,1)
    # Upstream can index a GRIB twice; only index if an index is absent.
    raw='grb2index ${gribfile} ${ixfile}'
    guard='[[ -s ${ixfile} ]] || '+raw
    if raw not in script:
        raise RuntimeError('Unrecognized GRIB indexing in official grib_multi_fileseq.sh')
    script=re.sub(r'(?m)^([ \t]*)'+re.escape(raw)+r'[ \t]*$',
                  lambda m:m.group(1)+guard,script)
    if script.count(linked)!=1 or guard not in script:
        raise RuntimeError('Unable to establish safe GRIB staging/indexing')
    return script

def set_exports(path,vals):
    p=Path(path);s=p.read_text()
    for name,value in vals.items():
        pat=r'(?m)^export '+re.escape(name)+r'=.*$'
        s,n=re.subn(pat,lambda m:'export '+name+'='+str(value),s)
        if n!=1:raise RuntimeError(f'Unexpected gettrk script layout: {p}: {name}, count {n}')
    p.write_text(s)

def configure(root,model,init,stage,hours,mslp,pdt,west,east,south,north):
    atcf=CODES[model];stamp=''.join(init.split())
    filebase=f'{atcf}.evu.full.{stamp}'
    setup=root/'run/scripts/grib/setup_grib.sh'
    set_exports(setup,{'datadir':repr(str(stage)),'initymdh':stamp,
        'fcsthrs':repr(' '.join(map(str,hours))), 'lead_time_units':repr('hours'),
        'gribver':'2','file_sequence':repr('multi'),'atcfname':repr(atcf),
        'rundescr':repr('evu'),'atcfdescr':repr('full'),
        'tcvitals_file':repr(str(root/'run/work/empty_vitals.txt')),
        'trkrtype':repr('midlat'),'modtyp':repr('global' if FAMILY(model)!='regional' else 'regional'),
        'nest_type':repr('fixed'),'use_land_mask':repr('n'),
        'read_separate_land_mask_file':repr('n'),'ls_mask_filename':repr(''),
        'vortex_tilt_flag':repr('n'),'vortex_tilt_parm':repr(''),
        'vortex_tilt_allow_thresh':'0.0','need_to_use_vint_or_tave':repr('n'),
        'need_to_interpolate_height':repr('n'),'need_to_interpolate_temperature':repr('n')})
    vars=root/'run/subscripts/trkrvars.sh'
    set_exports(vars,{'g2_mslp_parm_id':str(TRACKER_MSLP_ID[TRACKER_MSLP_ALIAS[mslp]]),
        'g2_jpdtn':str(pdt),
        'atcffreq':str(INTS[FAMILY(model)]*100),
        'trkrwbd':str(west),'trkrebd':str(east),'trkrsbd':str(south),'trkrnbd':str(north),
        'smoothe_mslp_for_gen_scan':repr('n'),'genflag':repr('y'),
        'phaseflag':repr('n'),'structflag':repr('n'),'ikeflag':repr('n'),
        'sstflag':repr('n'),'shear_calc_flag':repr('n')})
    (root/'run/work/empty_vitals.txt').write_text('')
    (root/'run/init_data/leadtimes.txt').write_text(''.join(f'{i:4d}{h*60:6d}\n' for i,h in enumerate(hours,1)))
    for h in hours:
        expected=stage/f'{filebase}.f{h*60:05d}'
        if not expected.is_file():raise RuntimeError('Missing prepared native lead '+str(expected))
    subprocess.run(['bash','-n',str(setup),str(vars),str(root/'run/subscripts/grib_multi_fileseq.sh')],check=True)
    return atcf,filebase

def get_existing_completed(archive):
    db=archive/'official_gettrk.sqlite3';result={}
    if not db.is_file():return result
    import sqlite3
    con=sqlite3.connect(db)
    try:
        for sid,hours in con.execute('SELECT source_id,processed_hours_json FROM runs'):
            parsed=json.loads(hours);result[sid]=max(parsed) if parsed else -1
    finally:con.close()
    return result

def available_stores(out,family):
    """Use completed converter MSLP chunks to select candidate native cycles."""
    found={}
    for path in out.glob('*.zarr'):
        sid=path.stem
        if not (MODEL_RE.fullmatch(sid) or re.fullmatch(r'gefs_mean_p25_\d{8}_(?:00|06|12|18)00',sid)) or not path.is_dir() or path.is_symlink():continue
        m=re.fullmatch(r'(.+)_(\d{8})_(\d{2})00',sid)
        if not m:continue
        model,date,cycle=m.groups()
        if family!='all' and FAMILY(model)!=family:continue
        if model=='gefs_mean_p25':model='gefs_mean';sid=store.source_id(model,date+cycle)
        chunkdir=path/'mslp'
        if not (chunkdir/'.zarray').is_file():continue
        hours=[];newest_chunk_mtime=0.0
        for c in chunkdir.glob('*.0.0'):
            v=re.fullmatch(r'(\d+)\.0\.0',c.name)
            if v and c.stat().st_size>0:
                hours.append(int(v[1]));newest_chunk_mtime=max(newest_chunk_mtime,c.stat().st_mtime)
        if not hours:continue
        if sid not in found or len(found[sid]['hours'])<len(hours):
            found[sid]={'source_id':sid,'model':model,'date':date,'cycle':cycle,
                        'init':date+cycle,'hours':sorted(set(hours)),
                        'last_mslp_chunk_mtime':newest_chunk_mtime}
    return list(found.values())

def planned_milestone(c,completed,max_lead=None,backfill=False,backfill_age_hours=24):
    hours=set(c['hours']);family=FAMILY(c['model']);step=INTS[family]
    # Do not infer unavailable native forecast times; identify the largest
    # ready *continuous* prefix at the model's actual native cadence.
    first=0 if 0 in hours else (1 if family=='regional' and 1 in hours else None)
    if first is None:return None
    h=first
    while h+step in hours:h+=step
    prev=completed.get(c['source_id'],-1)
    if max_lead is not None:
        # Explicit manual smoke test: process only the native continuous
        # prefix through the requested lead, independently of milestones.
        cap=first+((max_lead-first)//step)*step
        target=min(h,cap)
        if target<first or target<=prev:return None
        return target,list(range(first,target+1,step))
    milestones=MILESTONES[family]
    if family in ('gfs','ai'):
        # These are analysis checkpoints, NOT extra native forecast leads.
        # The old F120 -> F168 gap could leave 48 h of displayed GFS/AI
        # guidance without updated official tracks. Use closer checkpoints
        # while new forecasts arrive, with a separately bounded long range.
        early=int(os.environ.get('OFFICIAL_TRACK_EARLY_CANDIDATE_HOURS','12'))
        near=int(os.environ.get('OFFICIAL_TRACK_CHECKPOINT_HOURS','12'))
        far=int(os.environ.get('OFFICIAL_TRACK_LONG_CHECKPOINT_HOURS','24'))
        for name,value,lower in (
            ('OFFICIAL_TRACK_EARLY_CANDIDATE_HOURS',early,step),
            ('OFFICIAL_TRACK_CHECKPOINT_HOURS',near,6),
            ('OFFICIAL_TRACK_LONG_CHECKPOINT_HOURS',far,12)):
            if (value and (value<lower or value%step)) or (name!='OFFICIAL_TRACK_EARLY_CANDIDATE_HOURS' and value>48):
                raise ValueError(name+' must be a positive native-cadence multiple within the documented range')
        if early>=24:raise ValueError('OFFICIAL_TRACK_EARLY_CANDIDATE_HOURS must be <24 or zero')
        end=MILESTONES[family][-1]
        transition=min(240,end)
        checkpoints=set(milestones)
        if early:checkpoints.add(early)
        checkpoints.update(range(24,transition+1,near))
        checkpoints.update(range(transition+far,end+1,far))
        milestones=tuple(sorted(checkpoints))
    checkpoint=max((m for m in milestones if m<=h),default=None)
    # A newly crossed checkpoint triggers processing the *entire currently
    # available continuous native lead prefix*. Otherwise a displayed F159
    # GFS frame could still lack the F159 fix after an F156 checkpoint run.
    # This has no effect on the native field cadence or the 24-h requirement
    # for confirmed cyclone tracks. The next run still requires progress past
    # the following checkpoint, so we avoid re-running for every 3-h message.
    target=(h if family in ('gfs','ai') else checkpoint) if checkpoint is not None and checkpoint>prev else None
    # Historical cycles are collected in a single full-available-prefix pass,
    # using the exact same detector and native temporal resolution.  The
    # normal recent-cycle milestones stay unchanged.
    age_hours=(datetime.now(timezone.utc)-datetime.strptime(c['init'],'%Y%m%d%H')
               .replace(tzinfo=timezone.utc)).total_seconds()/3600.
    if backfill and age_hours >= backfill_age_hours:
        target=h
    # A forecast cycle can stop before the next planned checkpoint. Preserve
    # its native-resolution final tail once upstream MSLP has been idle long
    # enough, without re-running every time a single new GRIB appears.
    idle_hours=max(0.,(time.time()-float(c.get('last_mslp_chunk_mtime') or time.time()))/3600.)
    stale_hours=float(os.environ.get('OFFICIAL_TRACK_STALE_HOURS','12'))
    if h>(target if target is not None else -1) and idle_hours>=stale_hours:
        target=h
    if target is None or target<=prev:return None
    # Schedule one milestone per cycle per poll; don't rerun repeatedly for
    # a partially-filled forecast without new planned coverage.
    return target,list(range(first,target+1,step))

def failure_state_path(archive,sid):
    if not MODEL_RE.fullmatch(sid):raise ValueError('Invalid track source ID: '+sid)
    return archive/'scheduler_failures'/(sid+'.json')


def record_failure(archive,c,exc):
    """Avoid repeatedly trying an unchanged, unsupported old native source."""
    payload={'source_id':c['source_id'], 'attempt_utc':datetime.now(timezone.utc).isoformat(),
             'attempt_epoch':time.time(), 'last_mslp_chunk_mtime':c['last_mslp_chunk_mtime'],
             'target':c['target'], 'reason':str(exc)[:2000], 'error_type':type(exc).__name__}
    store.atomic_json(failure_state_path(archive,c['source_id']),payload)


def in_failure_cooldown(c,archive,retry_hours):
    path=failure_state_path(archive,c['source_id'])
    if not path.is_file():return False
    try:record=json.loads(path.read_text())
    except (OSError,ValueError):return False
    # Older releases recorded global loader failures as cycle-specific
    # failures. They are not evidence of missing inputs: retry immediately
    # after the one-time global preflight passes, preserving other cooldowns.
    reason=str(record.get('reason',''))
    if ('Official gettrk runtime preflight FAILED' in reason or
            'libnetcdf.so.18 => not found' in reason or 'libjpeg.so.9 => not found' in reason):
        return False
    if float(c['last_mslp_chunk_mtime'])>float(record.get('last_mslp_chunk_mtime',0)):
        return False  # A new converter pressure chunk warrants immediate retry.
    if c['target']!=record.get('target'):
        return False  # Newly available continuous hours warrant immediate retry.
    return (time.time()-float(record.get('attempt_epoch',0))) < retry_hours*3600.


def missing_local_native_hour(c, hours):
    """Return first locally unavailable GRIB hour, or None.

    A converted Zarr MSLP chunk confirms that a pressure field was processed,
    NOT that native GRIB (including 850-hPa winds) remains available. Check
    local-only resolvers without network activity; remote sources retain the
    existing inventory/retry policy. Multiple local GRIB parts can be optional
    until inventory(), so require at least one readable native source here.
    """
    for hour in hours:
        sources=get_src(c['model'],c['date'],c['cycle'],hour)
        if not sources:
            return hour,'native resolver returned no sources'
        if any(remote(str(x)) for x in sources):
            continue  # Avoid a remote availability request in discovery.
        if not any(Path(x).is_file() and Path(x).stat().st_size>=16 for x in sources):
            return hour,', '.join(str(x) for x in sources[:2])
    return None


def prioritize_tracking_candidates(candidates):
    """Newest eligible initialization first, regardless of backfill age.

    Less-complete models win ties at the *same* initialization time, so a
    model waiting for its first official tracks is not displaced by another
    model repeatedly extending its previously archived tracks. Backfill does not affect priority;
    old cycles remain eligible and are visited newest-to-oldest after recent
    work has been serviced. This is a selection policy, not tracking science.
    """
    return sorted(candidates, key=lambda c:(
        -int(c['init']), c['previous_max'], c['model'],
        -int(c['target']), c['source_id']))


def collect_candidates(out,archive,family,max_cycles=2,model=None,max_lead=None,
                       backfill=True,backfill_age_hours=24,retry_hours=6,init_filter=None):
    completed=get_existing_completed(archive)
    candidates=[]; deferred=[]; unavailable=[]
    now=datetime.now(timezone.utc)
    for c in available_stores(out,family):
        if model is not None and c['model']!=model:continue
        if init_filter is not None and c['init']!=init_filter:continue
        plan=planned_milestone(c,completed,max_lead=max_lead,backfill=backfill,
                              backfill_age_hours=backfill_age_hours)
        if not plan:continue
        target,hours=plan
        age=(now-datetime.strptime(c['init'],'%Y%m%d%H')
             .replace(tzinfo=timezone.utc)).total_seconds()/3600.
        c={**c,'target':target,'planned_hours':hours,
           'previous_max':completed.get(c['source_id'],-1),
           'backfill':bool(backfill and age>=backfill_age_hours)}
        if in_failure_cooldown(c,archive,retry_hours):
            deferred.append(c['source_id']);continue
        candidates.append(c)
    # Important: sort BEFORE checking native-GRIB availability. On a large
    # historical backlog, avoid thousands of unnecessary shared-FS stat calls
    # for cycles that cannot be scheduled in this invocation. Continue past
    # unavailable recent cycles until the bounded batch is filled.
    ordered=prioritize_tracking_candidates(candidates)
    selected=[]
    for c in ordered:
        if len(selected)>=max_cycles:break
        hours=c['planned_hours']
        try:
            missing=missing_local_native_hour(c,(hours[0],hours[-1]))
        except (OSError,ValueError,KeyError) as exc:
            missing=(hours[0],f'native path resolver failed: {exc}')
        if missing is not None:
            unavailable.append((c['source_id'],missing));continue
        selected.append(c)
    if unavailable:
        example='; '.join(f'{sid} F{h:03d} ({src})'
                          for sid,(h,src) in unavailable[:2])
        LOG.warning('Skipped %d higher-priority converted cycles with unavailable local native GRIB; '
                    'Zarr MSLP alone is not sufficient for official gettrk. '
                    'Examples: %s',len(unavailable),example)
    if deferred:
        LOG.info('Deferred %d unchanged failed cycles until retry timeout: %s',
                 len(deferred),', '.join(deferred[:8]))
    LOG.info('Newest-first official tracking: selected=%d eligible=%d '
             'backfill_selected=%d recent_selected=%d; batch limit=%d',
             len(selected),len(ordered),sum(c['backfill'] for c in selected),
             sum(not c['backfill'] for c in selected),max_cycles)
    if selected:
        LOG.info('Tracking batch (execution order): %s',
                 ' | '.join(f"{c['source_id']} F{c['target']:03d}"
                          f" {'backfill' if c['backfill'] else 'recent'}"
                          for c in selected))
    return selected

def save_performance_record(args, metrics):
    """Keep small per-attempt benchmarks with the permanent research archive.

    Telemetry errors never change the tracker/science success status.  A
    separate file per attempt avoids concurrent appends and losing earlier
    backfill benchmarks when a cycle is reprocessed.
    """
    if not metrics:
        return
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    name=f'{stamp}_{os.getpid()}_{metrics["source_id"]}.json'
    relative=Path('performance_runs')/metrics['model']/metrics['init']/name
    for root in (args.archive_root,args.backup_root):
        try:
            store.atomic_json(root/relative,metrics)
        except Exception as exc:
            LOG.warning('Could not preserve performance benchmark %s: %s',root/relative,exc)

def stage_leads_parallel(c, args, stage, filebase, metrics, gate=None):
    """Stage each forecast hour independently; preserve exact native lead order.

    First lead is staged synchronously so its official MSLP tag is fixed for
    *every* subsequent GRIB.  That is the established serial behavior when
    model pressure aliases vary with forecast hour.  The gettrk executable is
    invoked only after every staged lead succeeds, and remains serial.

    Each forecast-hour task uses its own HTTPClient and unique temporary and
    final filenames. A shared semaphore caps simultaneous staging across all
    model/cycle workers. The original native GRIB data are never modified.
    """
    hours=c['planned_hours']
    sid=c['source_id']
    total=len(hours)
    workers=min(args.stage_workers,total)
    gate=gate if gate is not None else nullcontext()
    results={}
    stage_start=time.monotonic()
    metrics['stage_workers']=workers
    metrics['stage_workers_global_cap']=args.stage_total_workers
    metrics['stage_work_seconds']=0.0  # sum of hourly task durations; not wall time
    metrics['stage_seconds']=0.0       # full end-to-end staging wall time
    metrics['stage_completed_leads']=0

    def one_hour(hour,tracker_tag,expected_pdt=None):
        task=f'{sid}:F{hour:03d}'
        t0=time.monotonic()
        perf.record_event('task_start',category='official_tracker_grib_hour',task_id=task)
        snapshot=perf.metric_snapshot()  # per-thread counters, safe with parallelism
        try:
            client=regional.core.HTTPClient(timeout=args.http_timeout,
                                            retries=getattr(args,'http_retries',4))
            with gate:
                bounds=(args.regional_west,args.regional_east,args.regional_south,args.regional_north) \
                    if FAMILY(c['model'])=='regional' else \
                    (args.global_west,args.global_east,args.global_south,args.global_north)
                row=stage_hour(args.wgrib2,c['model'],c['date'],c['cycle'],hour,
                               stage,filebase,client,args.output_root,tracker_tag,
                               tracker_bounds=bounds,regrid_step=args.regrid_step_deg)
                if expected_pdt is not None and row['tracker_pdt']!=expected_pdt:
                    raise RuntimeError(f'{sid} F{hour:03d}: GRIB2 product template '
                        f'{row["tracker_pdt"]} differs from first lead '
                        f'template {expected_pdt}; refusing a mixed-template gettrk run')
        except BaseException:
            perf.record_event('task',category='official_tracker_grib_hour',
                              task_id=task,label=task,status='failed',
                              elapsed_seconds=round(time.monotonic()-t0,3))
            raise
        elapsed=time.monotonic()-t0
        counters={k:v for k,v in perf.metric_delta(snapshot).items()
                  if k.startswith('grib_cache_')}
        perf.record_event('task',category='official_tracker_grib_hour',
                          task_id=task,label=task,status='complete',
                          elapsed_seconds=round(elapsed,3),
                          metrics={'gettrk_staged_bytes':row['staged_bytes'],**counters})
        return row,elapsed,counters

    def record(result):
        row,elapsed,counters=result
        hour=row['hour']
        if hour in results:raise RuntimeError(f'Duplicate staging result for F{hour:03d}')
        results[hour]=row
        metrics['stage_completed_leads']+=1
        metrics['stage_work_seconds']+=elapsed
        metrics['staged_bytes']+=row['staged_bytes']
        for k,v in counters.items():metrics[k]=metrics.get(k,0.0)+v
        if (metrics['stage_completed_leads']==total or
            metrics['stage_completed_leads']%args.stage_progress_hours==0):
            LOG.info('%s GRIB staging progress: %d/%d leads, %.1fs wall, %.1f MiB',
                     sid,metrics['stage_completed_leads'],total,
                     time.monotonic()-stage_start,metrics['staged_bytes']/1048576)

    try:
        # Preserve scientific behavior: first native MSLP alias determines
        # the gettrk parameter identifier used throughout this model/cycle.
        try:
            first=one_hour(hours[0],None)
        except BaseException:
            metrics['stage_hour_failures']+=1
            raise
        record(first)
        tracker_tag=first[0]['tracker_mslp']
        tracker_pdt=first[0]['tracker_pdt']
        LOG.info('%s GRIB staging: first lead F%03d native MSLP=%s tracker tag=%s; '
                 'native GRIB2 PDT=%d (g2_jpdtn=%d); remaining %d leads with '
                 'up to %d workers (global cap %d)',
                 sid,hours[0],first[0]['mslp'],tracker_tag,tracker_pdt,
                 tracker_pdt,total-1,workers,args.stage_total_workers)
        if total>1:
            if workers==1:
                for hour in hours[1:]:
                    try:record(one_hour(hour,tracker_tag,tracker_pdt))
                    except BaseException:
                        metrics['stage_hour_failures']+=1
                        raise
            else:
                with ThreadPoolExecutor(max_workers=workers,
                                        thread_name_prefix='gettrk-grib') as pool:
                    jobs={pool.submit(one_hour,h,tracker_tag,tracker_pdt):h for h in hours[1:]}
                    first_error=None
                    for future in as_completed(jobs):
                        try:record(future.result())
                        except BaseException as exc:
                            metrics['stage_hour_failures']+=1
                            first_error=exc
                            LOG.error('%s GRIB staging failed at F%03d: %s; '
                                      'cancelling remaining queued leads',
                                      sid,jobs[future],exc)
                            for other in jobs:other.cancel()
                            break
                    if first_error is not None:raise first_error
        if list(sorted(results))!=list(hours):
            raise RuntimeError(f'Incomplete or unordered GRIB staging for {sid}; '
                               f'expected {len(hours)} leads, got {len(results)}')
        return [results[hour] for hour in hours], first[0]['mslp'],tracker_tag,tracker_pdt
    finally:
        metrics['stage_seconds']=round(time.monotonic()-stage_start,3)
        metrics['stage_work_seconds']=round(metrics['stage_work_seconds'],3)
        metrics['staged_mib']=round(metrics['staged_bytes']/1048576,3)
        metrics['seconds_per_native_lead']=round(metrics['stage_seconds']/total,3)
        metrics['staging_parallelism_ratio']=round(
            metrics['stage_work_seconds']/max(metrics['stage_seconds'],0.001),3)


def run_one(c,args,stage_gate=None):
    t0=time.monotonic();sid=c['source_id'];model=c['model'];hours=c['planned_hours']
    metrics={'schema':'omd-evu-gettrk-benchmark-1','source_id':sid,'model':model,
             'init':c['init'],'started_utc':datetime.now(timezone.utc).isoformat(),
             'host':os.uname().nodename if hasattr(os,'uname') else 'unknown',
             'backfill':bool(c.get('backfill')),'native_leads':len(hours),
             'last_forecast_hour':hours[-1],'requested_hours':hours,
             'worker_pool':args.workers,'status':'preparing','staged_bytes':0,
             'stage_hour_failures':0,'stage_seconds':0.0}
    LOG.info('RUN %s %d native leads (F%03d..F%03d) previous=%d backfill=%s',sid,len(hours),hours[0],hours[-1],c.get('previous_max',-1),c.get('backfill',False))
    with tempfile.TemporaryDirectory(prefix=sid+'_',dir=str(args.work_root)) as tmp:
        tmp=Path(tmp)
        try:
            with perf.stage('official_tracker_workdir',source_id=sid):
                root=isolated_root(args.tracker_root,tmp)
                stage=tmp/'grib_stage';stage.mkdir()
            # Check *all* planned hours before first GRIB extraction. Candidate
            # discovery checks just the endpoints to keep repeated cron polls
            # inexpensive. This full check prevents a late missing Fxxx from
            # wasting many minutes of GRIB staging on historical backfill.
            missing=missing_local_native_hour(c,hours)
            if missing is not None:
                h,src=missing
                raise FileNotFoundError(
                    f'{sid}: native local GRIB unavailable at F{h:03d}: {src}; '
                    'converted Zarr pressure alone cannot supply the official tracker')
            # A failed loader must be discovered BEFORE multi-GB input staging.
            # This uses the exact private script invoked later by runtrkr.sh.
            # A shared job-level preflight already checked this compiled executable
            # in the SAME isolated module environment before submitting any cycles.
            # Do not repeat a failing loader check for every candidate (or mark
            # perfectly healthy forecast cycles as failed during a site outage).
            runtime_env=args.tracker_runtime_env
            metrics['library_preflight_ok']=True
            atcf=CODES[model];filebase=f'{atcf}.evu.full.{c["init"]}'
            with perf.stage('official_tracker_grib_stage',source_id=sid,
                            native_leads=len(hours),workers=args.stage_workers):
                details,mslp,tracker_tag,tracker_pdt=stage_leads_parallel(
                    c,args,stage,filebase,metrics,gate=stage_gate)
            metrics['tracker_grib2_pdt']=tracker_pdt
            if os.environ.get('EVU_GRIB_CACHE_ENABLED','0')=='1':
                LOG.info('%s shared GRIB cache: hits=%d, bytes reused=%.1f MiB, remote bytes=%.1f MiB',
                         sid,int(metrics.get('grib_cache_hits',0)),
                         metrics.get('grib_cache_hit_bytes',0)/1048576,
                         metrics.get('grib_cache_remote_bytes',0)/1048576)
            LOG.info('%s GRIB staging: %.1fs wall for %d native leads, %.1f MiB '
                     'subsets (%.2fs/lead wall; %.1fs summed work; %d workers)',
                     sid,metrics['stage_seconds'],len(hours),metrics['staged_mib'],
                     metrics['seconds_per_native_lead'],metrics['stage_work_seconds'],
                     metrics['stage_workers'])
            actual_native_tags=sorted({d['mslp'] for d in details})
            LOG.info('%s: plotted native MSLP sources=%s; official tracker GRIB '
                     'tag=%s, product definition template=%d',
                     sid,actual_native_tags,tracker_tag,tracker_pdt)
            # Region is midlatitude CONUS/Northern America for regional models;
            # global native grids cover all NH midlatitudes across the Pacific.
            bounds=(args.global_west,args.global_east,args.global_south,args.global_north)
            if FAMILY(model)=='regional':bounds=(args.regional_west,args.regional_east,args.regional_south,args.regional_north)
            LOG.info('%s official search region W/E/S/N=%s; regional Lambert envelope=%s, GFS/AI native crops=%s',
                     sid,bounds,REGIONAL_VIEWER_ENVELOPE,GLOBAL_VIEWER_BOUNDS)
            with perf.stage('official_tracker_setup',source_id=sid):
                configure(root,model,c['init'],stage,hours,mslp,tracker_pdt,*bounds)
            log=tmp/'gettrk.log'
            env=runtime_env.copy();env.update({k:'1' for k in ('OMP_NUM_THREADS','OMP_THREAD_LIMIT','MKL_NUM_THREADS','OPENBLAS_NUM_THREADS','NUMEXPR_NUM_THREADS')})
            metrics['status']='tracking'
            started=time.monotonic()
            try:
                with perf.stage('official_tracker_execute',source_id=sid,native_leads=len(hours)):
                    with log.open('wb') as out:
                        proc=subprocess.run(['bash','./setup_grib.sh'],cwd=root/'run/scripts/grib',
                            env=env,stdout=out,stderr=subprocess.STDOUT,timeout=args.timeout_seconds)
            finally:
                metrics['tracker_runner_seconds']=round(time.monotonic()-started,3)
                metrics['tracker_log_bytes']=log.stat().st_size if log.exists() else 0
                LOG.info('%s official gettrk runner: %.1fs, detailed log %.1f MiB',
                         sid,metrics['tracker_runner_seconds'],metrics['tracker_log_bytes']/1048576)
            metrics['tracker_returncode']=proc.returncode
            if proc.returncode:
                # Tiny actionable excerpt in the normal cron log: the full
                # Fortran log remains preserved (compressed) under failures/.
                recent=log.read_bytes()[-120000:].decode('utf-8',errors='replace')
                matches=[x.strip() for x in recent.splitlines() if re.search(
                    r'FATAL ERROR|ERROR: getgb2|FAILED getgb2|STOPPING|TRACKER DID NOT',x)]
                if matches:
                    LOG.error('%s gettrk diagnostics: %s',sid,' | '.join(matches[-8:])[:1400])
                raise RuntimeError(f'gettrk failed rc={proc.returncode}; '
                    f'GRIB2 PDT={tracker_pdt}; inspect {log}')
            metrics['status']='verifying'
            check_start=time.monotonic()
            log_data=log.read_bytes()
            if b'TRACKER RAN SUCCESSFULLY' not in log_data[-200000:]:
                raise RuntimeError('No official tracker success marker')
            # The official binary's documented MSLP IDs are 1 and 192;
            # locally-coded MSLMA/198 must be demonstrated by a successful
            # field read, rather than accepting a nominal zero return code.
            pressure_reads=re.findall(
                rb'\+\+\+ Successful getgb2 standard read for mslp.*?'
                rb'rec#\s+param\s+level.*?\n\s*\d+\s+'
                rb'(MSLET|MSLMA|PRMSL)\s+0\b',log_data,re.S)
            expected=tracker_tag.encode('ascii')
            if len(pressure_reads)!=len(hours) or any(x!=expected for x in pressure_reads):
                raise RuntimeError('Tracker MSLP read mismatch: selected '+mslp+
                    ', read '+str([x.decode('ascii') for x in pressure_reads])+
                    ' all requested forecast hours must confirm the native field')
            # An exit code 0 is insufficient if a lead silently failed. Only
            # certify explicit forecast hours found in the tracker execution log.
            actual=[int(x) for x in re.findall(rb'New forecast hour:\s*(\d+):\d+',log_data)]
            if actual!=hours:
                raise RuntimeError(f'Tracker lead coverage mismatch: requested {hours}, found {actual}')
            matches=list((root/'run/work').glob(f'*/{atcf}.{c["date"]}/trak.{atcf}.atcf_gen.{c["init"]}'))
            if len(matches)>1:raise RuntimeError('Ambiguous official ATCF output')
            raw=matches[0] if matches else tmp/'empty.atcf_gen'
            if not matches:raw.write_text('')
            verified_empty=raw.stat().st_size==0
            metrics['verification_seconds']=round(time.monotonic()-check_start,3)
            metrics['verified_lead_count']=len(actual)
            metrics['tracker_log_bytes']=log.stat().st_size
            # Archive supporting files and gzipped raw log for reproducibility.
            digest=hashlib.sha256(raw.read_bytes()).hexdigest()
            extra_rel=Path('diagnostics')/model/c['init']/digest
            diagnostic_start=time.monotonic()
            for archival in (args.archive_root,args.backup_root):
                target=archival/extra_rel;target.mkdir(parents=True,exist_ok=True)
                for suffix in ('atcfunix_ext','parmfix'):
                    f=raw.parent/f'trak.{atcf}.{suffix}.{c["init"]}'
                    if f.is_file():store.atomic_write(target/f.name,f.read_bytes())
                with gzip.open(target/'gettrk.log.gz','wb',compresslevel=6) as out:
                    with log.open('rb') as src:shutil.copyfileobj(src,out)
            metrics['diagnostics_copy_seconds']=round(time.monotonic()-diagnostic_start,3)
            metrics['mslp_native_aliases']=actual_native_tags
            metrics['tracker_mslp_tag']=tracker_tag
            metrics['status']='prepared'
            provenance={'tracker_git_tag':'v2026.01','model_source':sid,'native_grib':details,
                        'official_binary':str(args.tracker_root/'compile/src_code/exec/gettrk.x'),
                        'forecast_leads':hours,'mslp_short_name':(mslp if len(actual_native_tags)==1 else 'per-hour native'),
                        'mslp_native_aliases':actual_native_tags,'tracker_mslp_tag':tracker_tag,
                        'tracker_grib2_pdt':tracker_pdt,'bounds_w_e_s_n':bounds,
                        'domain_policy':'gfs-ai-native-viewer-grid-v2' if FAMILY(model)!='regional' else 'regional-lambert-native-envelope-v2',
                        'runtime_seconds':round(time.monotonic()-t0,2),
                        'diagnostic_dir':str(extra_rel)}
            return {'source':sid,'atcf_data':raw.read_bytes(), 'provenance':provenance,
                    'attempted_hours':hours,'model':model,'init':c['init'],
                    'verified_empty':verified_empty, 'performance':metrics}
        except Exception as exc:
            metrics['status']='failed'
            metrics['error_class']=type(exc).__name__
            metrics['error_message']=str(exc)[:400]
            # Propagate useful stage timings into the main worker's failure
            # benchmark, even if the preparation thread raises before commit.
            try:exc.official_track_metrics=metrics
            except Exception:pass
            # Retain failure evidence before removing temporary GRIB staging.
            stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
            rel=Path('failures')/model/c['init']/(stamp+'_'+str(os.getpid()))
            for archive in (args.archive_root,args.backup_root):
                target=archive/rel;target.mkdir(parents=True,exist_ok=True)
                logpath=tmp/'gettrk.log'
                if logpath.is_file():
                    with gzip.open(target/'gettrk.log.gz','wb') as out:
                        with logpath.open('rb') as src:shutil.copyfileobj(src,out)
                store.atomic_json(target/'attempt.json',
                    {'source_id':sid,'target_hours':hours,'failure_utc':stamp})
            raise
        finally:
            metrics['total_prepare_seconds']=round(time.monotonic()-t0,3)
            metrics['ended_prepare_utc']=datetime.now(timezone.utc).isoformat()

def persist_result(result,args):
    with tempfile.NamedTemporaryFile(prefix='gettrk_verified_',suffix='.atcf',dir=str(args.work_root),delete=False) as fp:
        fp.write(result['atcf_data']);name=Path(fp.name)
    try:
        payload=store.ingest(name,result['model'],result['init'],result['attempted_hours'],
            args.archive_root,args.backup_root,args.output_root,provenance=result['provenance'],
            publish=not args.no_publish,publish_host=args.publish_host,publish_dir=args.publish_dir,
            verified_empty=result['verified_empty'])
        return {'source':result['source'],'tracks':payload['track_count'],
                'fixes':payload['point_count'],'hours':len(payload['processed_hours'])}
    finally:name.unlink(missing_ok=True)

def retry_publication(args):
    """Retry JSON publication after a successful DB commit but failed SCP."""
    pending=args.archive_root/'publish_pending.json'
    if args.no_publish or not pending.is_file():return
    names=json.loads(pending.read_text()).get('filenames',[])
    if not names:
        pending.unlink(missing_ok=True);return
    if any(not re.fullmatch(r'[A-Za-z0-9_.-]+\.json',n) for n in names):
        raise ValueError('Unsafe official publication retry filename')
    files=[args.output_root/'low_tracks'/n for n in names]
    if not all(p.is_file() for p in files):
        raise FileNotFoundError('Missing pending official track JSON; re-ingest raw ATCF for recovery')
    from research_shared import publish
    publish(args.publish_host,args.publish_dir,files,batched=len(files)>10)
    pending.unlink(missing_ok=True)
    LOG.info('Retried publication of %d committed official track JSON products',len(files))

@perf.monitored('official_gettrk')
def cli(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--family',choices=('regional','gfs','ai','all'),default='all')
    p.add_argument('--model',choices=store.MODELS,help='Run only this model (manual diagnostics)')
    p.add_argument('--date',help='Optionally select an exact YYYYMMDD cycle for a manual test')
    p.add_argument('--cycle',choices=('00','06','12','18'),help='UTC cycle; requires --date')
    p.add_argument('--max-lead',type=int,help='Limit manual run to continuous native leads through this hour')
    p.add_argument('--backfill',action='store_true',default=os.environ.get('OFFICIAL_TRACK_BACKFILL','1')=='1',
                   help='Process older cycles at their fullest available native lead; selection is always newest-first')
    p.add_argument('--no-backfill',action='store_false',dest='backfill')
    p.add_argument('--backfill-age-hours',type=float,default=float(os.environ.get('OFFICIAL_TRACK_BACKFILL_AGE_HOURS','24')))
    p.add_argument('--retry-hours',type=float,default=float(os.environ.get('OFFICIAL_TRACK_RETRY_HOURS','6')))
    p.add_argument('--output-root',type=Path,required=True)
    p.add_argument('--archive-root',type=Path,required=True)
    p.add_argument('--backup-root',type=Path,required=True)
    p.add_argument('--work-root',type=Path,required=True)
    p.add_argument('--tracker-root',type=Path,required=True)
    p.add_argument('--wgrib2',required=True)
    p.add_argument('--regrid-step-deg',type=float,
                   default=float(os.environ.get('OFFICIAL_TRACK_REGRID_STEP_DEG','0.10')),
                   help='Tracker-only lat/lon spacing when native GDT != 0; '
                        'default 0.10 deg (0.05 for higher-resolution research)')
    p.add_argument('--max-cycles',type=int,default=2)
    p.add_argument('--workers',type=int,default=2)
    p.add_argument('--stage-workers',type=int,default=int(os.environ.get('OFFICIAL_TRACK_STAGE_WORKERS','4')),
                   help='Concurrent native GRIB hour tasks per model/cycle (default 4)')
    p.add_argument('--stage-total-workers',type=int,default=int(os.environ.get('OFFICIAL_TRACK_STAGE_TOTAL_WORKERS','8')),
                   help='Maximum simultaneous GRIB staging tasks across all model/cycle jobs (default 8)')
    p.add_argument('--stage-progress-hours',type=int,default=10,
                   help='Log progress at this many staged leads (default 10)')
    p.add_argument('--timeout-seconds',type=int,default=10800)
    p.add_argument('--http-timeout',type=int,default=120)
    p.add_argument('--http-retries',type=int,
                   default=int(os.environ.get('OFFICIAL_TRACK_HTTP_RETRIES','4')),
                   help='Retries for transient remote GRIB HTTP failures per request (default 4)')
    p.add_argument('--global-west',type=float,default=GLOBAL_VIEWER_BOUNDS[0])
    p.add_argument('--global-east',type=float,default=GLOBAL_VIEWER_BOUNDS[1])
    p.add_argument('--global-south',type=float,default=GLOBAL_VIEWER_BOUNDS[2])
    p.add_argument('--global-north',type=float,default=GLOBAL_VIEWER_BOUNDS[3])
    p.add_argument('--regional-west',type=float,default=REGIONAL_VIEWER_ENVELOPE[0])
    p.add_argument('--regional-east',type=float,default=REGIONAL_VIEWER_ENVELOPE[1])
    p.add_argument('--regional-south',type=float,default=REGIONAL_VIEWER_ENVELOPE[2])
    p.add_argument('--regional-north',type=float,default=REGIONAL_VIEWER_ENVELOPE[3])
    p.add_argument('--no-publish',action='store_true')
    p.add_argument('--publish-host',default='')
    p.add_argument('--publish-dir',default='')
    p.add_argument('--dry-run',action='store_true')
    args=p.parse_args(argv)
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    store.check_roots(args.archive_root,args.backup_root,args.output_root)
    args.work_root.mkdir(parents=True,exist_ok=True)
    if args.max_cycles<1:p.error('max-cycles must be >=1')
    if args.workers<1:p.error('workers must be >=1 (concurrency also limited by selected cycles)')
    if not 1<=args.stage_workers<=16:p.error('stage-workers must be 1..16')
    if not 1<=args.stage_total_workers<=32:p.error('stage-total-workers must be 1..32')
    if not 1<=args.stage_progress_hours<=1000:p.error('stage-progress-hours must be 1..1000')
    if not 0<=args.http_retries<=10:p.error('http-retries must be 0..10')
    if args.max_lead is not None and args.max_lead<0:p.error('max-lead must be >= 0')
    if not (math.isfinite(args.regrid_step_deg) and
            0.025 <= args.regrid_step_deg <= 0.25):
        p.error('regrid-step-deg must be finite and between 0.025 and 0.25')
    if args.backfill_age_hours<0 or args.retry_hours<0:p.error('backfill-age-hours/retry-hours must be >=0')
    if args.model and args.family!='all' and FAMILY(args.model)!=args.family:
        p.error('--model must belong to --family')
    if bool(args.date)!=bool(args.cycle):
        p.error('--date and --cycle must be supplied together')
    if args.date:
        if not re.fullmatch(r'\d{8}',args.date):
            p.error('--date must be YYYYMMDD')
        try: datetime.strptime(args.date,'%Y%m%d')
        except ValueError: p.error('--date must be a valid date')
    init_filter=args.date+args.cycle if args.date else None
    if args.dry_run:
        jobs=collect_candidates(args.output_root,args.archive_root,args.family,args.max_cycles,model=args.model,max_lead=args.max_lead,backfill=args.backfill,backfill_age_hours=args.backfill_age_hours,retry_hours=args.retry_hours,init_filter=init_filter)
        print(json.dumps({'candidates':jobs},indent=2));return 0
    binary=args.tracker_root/'compile/src_code/exec/gettrk.x'
    if not binary.is_file() or not os.access(binary,os.X_OK):
        p.error('Missing compiled, tested official gettrk executable: '+str(binary))
    if not Path(args.wgrib2).is_file():p.error('wgrib2 not found: '+args.wgrib2)
    perf.record_event('run_config',family=args.family,model=args.model,max_cycles=args.max_cycles,
                      workers=args.workers,stage_workers=args.stage_workers,
                      stage_total_workers=args.stage_total_workers,
                      backfill=args.backfill,timeout_seconds=args.timeout_seconds,
                      no_publish=args.no_publish,regrid_step_deg=args.regrid_step_deg,
                      http_retries=args.http_retries)
    with perf.stage('official_tracker_recovery'):
        repaired=store.reconcile_committed(args.archive_root,args.backup_root,args.output_root)
    LOG.info('Archive recovery check: %s',repaired)
    # Publication retry precedes new expensive model runs; independently
    # committed records must remain publishable even on a quiet forecast day.
    with perf.stage('official_tracker_publication_retry'):
        retry_publication(args)
    with perf.stage('official_tracker_discovery'):
        jobs=collect_candidates(args.output_root,args.archive_root,args.family,args.max_cycles,model=args.model,max_lead=args.max_lead,backfill=args.backfill,backfill_age_hours=args.backfill_age_hours,retry_hours=args.retry_hours,init_filter=init_filter)
    LOG.info('Official tracker eligible cycles=%d family=%s worker_pool=%d',len(jobs),args.family,args.workers)
    if not jobs:return 0
    # Global dependency failure is operational infrastructure failure, NOT a
    # model-cycle failure. Check it only once before creating worker jobs, so
    # missing libnetcdf.so.18 does not put many cycles into retry cooldown.
    # Test the *actual* isolated wcoss2.sh (including our post-reset exports).
    with tempfile.TemporaryDirectory(prefix='gettrk_preflight_',dir=str(args.work_root)) as tmp:
        try:
            isolated=isolated_root(args.tracker_root,Path(tmp))
            with perf.stage('official_tracker_library_preflight'):
                args.tracker_runtime_env=preflight_gettrk_runtime(isolated,binary)
        except (RuntimeError,OSError,subprocess.SubprocessError) as exc:
            LOG.error('GLOBAL GETTRK RUNTIME UNAVAILABLE on %s: %s',os.uname().nodename,exc)
            LOG.error('No model cycles attempted or put into failure cooldown. '
                      'Fix the compiled executable runtime and retry the same cycles.')
            return 2
    errors=0
    # Shared gate prevents four model-cycle workers each spawning staging
    # threads from overwhelming WCOSS2 I/O. Tracker execution is not gated.
    stage_gate=threading.BoundedSemaphore(args.stage_total_workers)
    with ThreadPoolExecutor(max_workers=min(args.workers,len(jobs))) as pool:
        futures={pool.submit(run_one,job,args,stage_gate):job for job in jobs}
        for future in as_completed(futures):
            job=futures[future]
            result=None
            finish_start=time.monotonic()
            record=None
            try:
                result=future.result()
                record=result.get('performance')
                with perf.stage('official_tracker_archive_commit',source_id=job['source_id']):
                    summary=persist_result(result,args)
                failure_state_path(args.archive_root,job['source_id']).unlink(missing_ok=True)
                LOG.info('ARCHIVED %s',summary)
                if record:
                    record['status']='archived'
                    record['archive_commit_seconds']=round(time.monotonic()-finish_start,3)
                    record['archived_tracks']=summary['tracks']
                    record['archived_fixes']=summary['fixes']
            except Exception as exc:
                errors+=1
                record=record or getattr(exc,'official_track_metrics',None)
                record_failure(args.archive_root,job,exc)
                LOG.exception('FAILED official tracking %s: %s',job['source_id'],exc)
                if record:
                    record['status']='failed'
                    record['error_class']=type(exc).__name__
                    record['error_message']=str(exc)[:400]
            finally:
                if record:
                    record['finished_utc']=datetime.now(timezone.utc).isoformat()
                    record['no_publish']=bool(args.no_publish)
                    save_performance_record(args,record)
    with perf.stage('official_tracker_archive_audit'):
        audit=store.audit(args.archive_root,args.backup_root,args.output_root)
    LOG.info('Archive audit: %s',audit)
    return 1 if errors or (audit.get('status') not in ('ok','uninitialized')) else 0

if __name__=='__main__':raise SystemExit(cli())
