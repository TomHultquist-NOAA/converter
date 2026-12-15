#!/usr/bin/env python3
"""Conservative removal of *derived* GFS comparison Zarrs.

Never touches native GFS, soundings, or aligned verification analyses.  A derived
store is redundant only when its native source chunks and matching successful
publication manifests are present.  The remote pass independently verifies
remote catalogs and source chunks before deleting the corresponding store.

Compatible with Python 3.6+ on the publication host; no third-party packages.
"""
from __future__ import print_function
import datetime as dt
import json
import logging
from pathlib import Path
import re
import shutil

DERIVED_SOURCES = {
    'gfs_diff_v17_v16': ('gfs_v17', 'gfs_v16'),
    'gfs_diff_v16_analysis': ('gfs_v16', 'gfs_v16'),
    'gfs_diff_v17_analysis': ('gfs_v17', 'gfs_v16'),
}
STORES = re.compile(r'^(gfs_diff_v17_v16|gfs_diff_v16_analysis|gfs_diff_v17_analysis)_(\d{8})_(00|06|12|18)00\.zarr$')
CHUNK = re.compile(r'^(\d+)\.0\.0$')
GRID_KEYS = ('GRIB_gridType', 'GRIB_Nx', 'GRIB_Ny', 'GRIB_DxInDegrees',
             'GRIB_DyInDegrees', 'GRIB_longitudeOfFirstGridPointInDegrees',
             'GRIB_latitudeOfFirstGridPointInDegrees', 'grid_order')
COORDS = frozenset(('processed','forecast_hour','valid_time','latitude','longitude'))


def _source_store(root, model, date, cycle, hour, analysis=False):
    origin = dt.datetime.strptime(date+cycle,'%Y%m%d%H')
    when = origin + dt.timedelta(hours=hour) if analysis else origin
    if analysis and when.hour not in (0,6,12,18):
        return None
    return root / ('%s_%s00.zarr' % (model, when.strftime('%Y%m%d_%H')))


def _published_files(work, store):
    state = work / '.published' / (store.name+'.json')
    if state.is_symlink() or not state.is_file():
        return None
    try:
        data=json.loads(state.read_text(encoding='utf-8'))
        if data.get('schema')!=1 or data.get('store')!=store.name or not isinstance(data.get('files'),dict):
            return None
        return data['files']
    except (OSError, ValueError, TypeError):
        return None


def _metadata(store):
    if store is None or store.is_symlink() or not store.is_dir():
        return None
    source=store/'.zattrs'
    if source.is_symlink() or not source.is_file():
        return None
    try:
        return json.loads(source.read_text(encoding='utf-8'))
    except (OSError, ValueError, TypeError):
        return None


def _matching_grid(a,b,c):
    # All required keys must exist; don't mistake two missing keys for a match.
    return all(key in a and key in b and key in c and a[key]==b[key]==c[key]
               for key in GRID_KEYS)


def redundant_local(store, output, work):
    """Return (safe-to-delete, reason); require confirmed published inputs."""
    m=STORES.fullmatch(store.name)
    if not m or store.is_symlink() or not store.is_dir():
        return False, 'not an eligible non-symlink difference store'
    product,date,cycle=m.groups()
    first,second=DERIVED_SOURCES[product]
    analysis=product!='gfs_diff_v17_v16'
    own=_metadata(store)
    if own is None:
        return False,'unreadable difference metadata'
    examined=0
    attrs_cache={};published_cache={}
    def cached_attrs(path):
        if path not in attrs_cache:
            attrs_cache[path]=_metadata(path)
        return attrs_cache[path]
    def cached_publication(path):
        if path not in published_cache:
            published_cache[path]=_published_files(work,path)
        return published_cache[path]
    for directory in sorted(store.iterdir()):
        if not directory.is_dir() or directory.name in COORDS:
            continue
        if directory.is_symlink() or not (directory/'.zarray').is_file():
            return False,'unrecognized or symlink field directory'
        field=directory.name
        for chunk in directory.iterdir():
            if not chunk.is_file():
                continue
            cm=CHUNK.fullmatch(chunk.name)
            if not cm:
                continue
            h=int(cm.group(1))
            a=_source_store(output,first,date,cycle,h)
            b=_source_store(output,second,date,cycle,h,analysis=analysis)
            attrs_a,attrs_b=cached_attrs(a),cached_attrs(b)
            if not attrs_a or not attrs_b or not _matching_grid(own,attrs_a,attrs_b):
                return False,'%s F%03d source missing or grids differ'%(field,h)
            ha=h; hb=0 if analysis else h
            fa=field+'/%d.0.0'%ha;fb=field+'/%d.0.0'%hb
            published_a=cached_publication(a)
            published_b=cached_publication(b)
            if (not published_a or not published_b or
                    fa not in published_a or fb not in published_b or
                    not (a/fa).is_file() or not (b/fb).is_file()):
                return False,'%s F%03d source not fully published'%(field,h)
            # A past success marker is insufficient if a local native chunk
            # has since been modified but has not yet reached the publisher.
            for native_path,record in ((a/fa,published_a[fa]),(b/fb,published_b[fb])):
                stamp=native_path.stat()
                if not (isinstance(record,(list,tuple)) and len(record)==2 and
                        [stamp.st_size,stamp.st_mtime_ns]==list(record)):
                    return False,'%s F%03d native source changed after publication'%(field,h)
            examined+=1
    if not examined:
        return False,'no derived difference chunks to validate'
    return True,'%d verified published native source pairs'%examined


def purge_local(output, work, dry_run=False):
    """Purge only verified redundant derived stores and their publication state."""
    output=Path(output);work=Path(work)
    if output.is_symlink() or not output.is_dir() or work.is_symlink():
        raise ValueError('Unsafe GFS cleanup roots')
    removed=[]; skipped=[]
    for store in sorted(output.glob('gfs_diff_*.zarr')):
        okay,reason=redundant_local(store,output,work)
        if not okay:
            skipped.append((store.name,reason))
            continue
        removed.append(store.name)
        logging.info('%s redundant GFS difference %s: %s',
                     'WOULD PURGE' if dry_run else 'PURGE',store.name,reason)
        if dry_run:continue
        shutil.rmtree(str(store))
        # A later explicit --materialize-differences must be able to republish
        # this product from scratch; do not retain stale delta snapshots.
        paths=(work/'.published'/(store.name+'.json'),
               work/(store.stem+'.tar'),work/(store.stem+'.delta.tar'))
        for path in paths:
            if not path.is_symlink() and path.is_file():
                path.unlink()
    for name,reason in skipped:
        logging.debug('Retained GFS difference %s: %s',name,reason)
    return removed,skipped


# The remotely executed program has its own stricter, independent evidence
# gate.  It never trusts the local deletion candidate list and never uses a
# recursive wildcard to select non-difference datasets.
REMOTE_PURGE_SCRIPT = r'''import datetime as dt
import json,pathlib,re,shutil,sys
root=pathlib.Path(sys.argv[1]);dry=sys.argv[3]=='1';retained=set(sys.argv[5].split(',')) if len(sys.argv)>5 else set()
pattern=re.compile(r'^(gfs_diff_v17_v16|gfs_diff_v16_analysis|gfs_diff_v17_analysis)_(\d{8})_(00|06|12|18)00\.zarr$')
chunk=re.compile(r'^(\d+)\.0\.0$')
models={'gfs_diff_v17_v16':('gfs_v17','gfs_v16'),
 'gfs_diff_v16_analysis':('gfs_v16','gfs_v16'),
 'gfs_diff_v17_analysis':('gfs_v17','gfs_v16')}
keys=('GRIB_gridType','GRIB_Nx','GRIB_Ny','GRIB_DxInDegrees','GRIB_DyInDegrees',
 'GRIB_longitudeOfFirstGridPointInDegrees','GRIB_latitudeOfFirstGridPointInDegrees')
if root.name!='data' or root.is_symlink() or not root.is_dir():
 raise SystemExit('Unsafe remote GFS difference cleanup root')
def catalog(model):
 p=root/('catalog_'+model+'.json')
 if p.is_symlink():return {}
 try:
  with p.open() as f: obj=json.load(f)
  if obj.get('schema')!='rrfs-zarr-viewer-1':return {}
  return {d['path']:d for d in obj.get('datasets',[]) if isinstance(d,dict) and 'path' in d}
 except (OSError,ValueError,TypeError,KeyError):return {}
catalogs={m:catalog(m) for m in ('gfs_v16','gfs_v17')}
def source(model,date,cycle,h,analysis):
 origin=dt.datetime.strptime(date+cycle,'%Y%m%d%H')
 when=origin+dt.timedelta(hours=h) if analysis else origin
 if analysis and when.hour not in (0,6,12,18):return None,None
 name=model+'_'+when.strftime('%Y%m%d_%H')+'00.zarr'
 path=root/name
 if path.is_symlink() or not path.is_dir():return None,None
 return path,catalogs[model].get(name)
def has_field(path,entry,field,h):
 if path is None or not entry:return False
 for variable in entry.get('variables',[]):
  if variable.get('name')==field and h in variable.get('available_hours',[]):
   child=path/field/('%d.0.0'%h)
   return child.is_file() and not child.is_symlink()
 return False
for store in sorted(root.iterdir()):
 m=pattern.fullmatch(store.name)
 if not m or store.name in retained or store.is_symlink() or not store.is_dir():continue
 product,date,cycle=m.groups();a_model,b_model=models[product]
 analysis=product!='gfs_diff_v17_v16'
 try:
  with (store/'.zattrs').open() as f: own=json.load(f)
  good=True;n=0
  for field_dir in store.iterdir():
   if not field_dir.is_dir() or field_dir.name in ('processed','forecast_hour','valid_time','latitude','longitude'):continue
   if field_dir.is_symlink() or not (field_dir/'.zarray').is_file():good=False;break
   for f in field_dir.iterdir():
    c=chunk.fullmatch(f.name)
    if not c or not f.is_file():continue
    h=int(c.group(1));pa,da=source(a_model,date,cycle,h,False)
    pb,db=source(b_model,date,cycle,h,analysis)
    if pa is None or pb is None or not da or not db:good=False;break
    ga,gb=da.get('grid',{}),db.get('grid',{})
    if not all(k in own and k in ga and k in gb and own[k]==ga[k]==gb[k] for k in keys):good=False;break
    hb=0 if analysis else h
    if not has_field(pa,da,field_dir.name,h) or not has_field(pb,db,field_dir.name,hb):good=False;break
    n+=1
   if not good:break
  if good and n:
   print(('WOULD PURGE ' if dry else 'PURGE ')+store.name+' (%d native field/hour pairs verified)'%n)
   if not dry:shutil.rmtree(str(store))
  else:print('RETAIN '+store.name+' (missing published native source coverage)')
 except (OSError,ValueError,TypeError,KeyError) as exc:
  print('RETAIN '+store.name+' (validation failed: '+str(exc)+')')
'''
