#!/usr/bin/env python3
"""Experimental retrospective US weather-case discovery, read-only input.

Uses time-stamped observation, RAP and GFSv16 F000 Zarr catalogs and optional archived
Local Storm Reports. Remembers bounded evidence as sources expire. Never
modifies forecast/analysis stores or protects/pins retained model cases.
Python >=3.6; standard library only.
"""
from __future__ import print_function
import argparse
from collections import Counter, OrderedDict
import csv
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import sys
from datetime import timedelta
import multiprocessing
import urllib.request
from urllib.parse import urlencode

from discover_weather_events import (SCHEMA, Geography, LocalCatalogSource,
    utcnow, iso_utc, parse_utc, top_extrema, geographic_distance_km,
    candidate_groups, select_groups, safe_write_json, MPS_TO_KT,
    normalized_longitude, point_in_polygon)

# Restrict detection centres to US CONUS / Alaska / Puerto Rico. Simplified
# geographic envelopes intentionally exclude the adjacent offshore domains
# from the previous forecast scanner. They are not political GIS boundaries.
CONUS = [(-124.9,48.8),(-117,49.2),(-109,49.2),(-101,49.2),(-95,49.2),
         (-89,47),(-84,46.9),(-82,45.8),(-82.7,43.5),(-79,43.0),
         (-76.5,44.0),(-71.9,45.1),(-67.0,47),(-66.8,44.3),(-70,42),
         (-73.8,40.5),(-74.5,39),(-75.4,35.5),(-80.0,32),(-80.1,25.0),
         (-81.8,24.0),(-83.0,25.3),(-82.3,28.0),(-85.2,29.8),
         (-89.8,29.0),(-94.7,29.0),(-97.2,25.7),(-104.5,28.9),
         (-106.6,31.7),(-111.1,31.3),(-114.8,32.6),(-117.2,32.1),
         (-120.6,34.7),(-122.0,37.4),(-124.8,41.7)]
ALASKA_MAIN = [(-168.5,53.5),(-165,54.0),(-160,54.0),(-155,56),(-151,57),
               (-147,57.4),(-142,58.5),(-137.0,59.3),(-130.0,54.5),
               (-130.0,60.5),(-141,61),(-141,70.2),(-149,71.9),
               (-157,71.2),(-162,69.6),(-165,66.2),(-169,65.0),
               (-171,62.0),(-169,58.0)]
# Aleutian chain approximate coastal envelope, excluding broad Bering Sea.
ALEUTIANS_EAST = [(-179.99,50.4),(-166,51.0),(-159,53.2),(-157,56.1),
                  (-169,56.4),(-179.99,53.3)]
ALEUTIANS_WEST = [(170.0,50.0),(179.99,50.4),(179.99,53.8),(170,53.0)]
PR = [(-67.45,17.85),(-67.05,18.58),(-65.18,18.58),(-65.17,17.82)]
REGIONS = OrderedDict([('CONUS',[CONUS]),('Alaska',[ALASKA_MAIN,ALEUTIANS_EAST,ALEUTIANS_WEST]),('Puerto Rico',[PR])])

def us_region(lat, lon):
    if not (-90 <= lat <= 90 and math.isfinite(lat) and math.isfinite(lon)):
        return None
    lon = normalized_longitude(lon)
    for name, polygons in REGIONS.items():
        for poly in polygons:
            if point_in_polygon(lon, lat, poly):
                return name
    return None

# These are case-screening thresholds, not verified extreme climatology.
LIMITS = dict(precip_1h_mm=25., precip_3h_mm=50., precip_6h_mm=65.,
              precip_24h_mm=125., snow_6h_cm=12., snow_24h_cm=25.,
              surface_gust_kt=50., surface_wind_kt=40., radar_reflectivity_dbz=58.,
              deep_low_hpa=980., cape_jkg=2500.)
OBS_SOURCES = OrderedDict([
    ('mrms_apcp_pass2',('apcp',1,1)), ('mrms_apcp_6h',('apcp',6,6)),
    ('mrms_apcp_24h',('apcp',24,24)),('ccpa_6h',('apcp',6,6)),
    ('stageiv_6h',('apcp',6,6)),('ccpa_3h',('apcp',3,3)),
    ('mrms_apcp',('apcp',1,1)),('stageiv_apcp',('apcp',1,1)),
    ('ccpa_1h',('apcp',1,1)),('stageiv_6h',('apcp',6,6)),
    ('stageiv_24h',('apcp',24,24)),
    ('nohrsc_6h',('snow6h',6,6)), ('nohrsc_24h',('snow24h',24,24)),
    ('urma',('gust',0,1)), ('rtma',('gust',0,1)),
    ('mrms_refc',('refc',0,1)),('rap_surface',('mslp',0,1)),
    ('rap_pressure',('mlcape',0,1)),
    ('gfs_v16',('mslp',0,6)),  # F000 initialization analysis; actual 00/06/12/18 cycles
])
# Native GFS-aligned analysis may be available instead of regular analysis;
# skip duplicates of product+valid time from separate grids.

def dataset_grid(raw):
    grid = dict(raw)
    if grid.get('GRIB_gridType')=='regular_ll' and 'GRIB_DxInDegrees' not in grid:
        nx,ny=int(grid['GRIB_Nx']),int(grid['GRIB_Ny'])
        grid['GRIB_longitudeOfFirstGridPointInDegrees']=float(grid['longitude_min'])
        grid['GRIB_latitudeOfFirstGridPointInDegrees']=float(grid['latitude_min'])
        grid['GRIB_DxInDegrees']=(float(grid['longitude_max'])-float(grid['longitude_min']))/(nx-1)
        grid['GRIB_DyInDegrees']=(float(grid['latitude_max'])-float(grid['latitude_min']))/(ny-1)
    return grid

class ObservationSource(object):
    def __init__(self,root,max_chunk_mb=128):
        self.root=Path(root).expanduser().resolve()
        self.readers={'analysis':LocalCatalogSource(self.root/'analysis',max_chunk_mb,max_cache=1),
                      'aligned':LocalCatalogSource(self.root/'aligned',max_chunk_mb,max_cache=1),
                      'gfs':LocalCatalogSource(self.root,max_chunk_mb,max_cache=1)}
        self.errors=Counter()

    def catalog(self):
        datasets=[]
        for directory,filename in (('analysis','catalog_analysis.json'),('aligned','catalog_aligned_analysis.json')):
            path=self.root/filename
            if not path.is_file():
                self.errors['missing_'+filename]+=1
                continue
            try:
                with path.open('r') as f:payload=json.load(f)
                if payload.get('schema')!='rrfs-zarr-viewer-1':raise ValueError('Unknown observation catalog')
            except (OSError,ValueError,TypeError):
                self.errors['bad_'+filename]+=1;continue
            for entry in payload.get('datasets',[]):
                try:
                    product=str(entry['product']).lower()
                    store=str(entry['path'])
                    parts=Path(store).parts
                    if len(parts)!=2 or parts[0]!=directory or not re.match(r'^analysis_[a-z0-9_]+_\d{10}\.zarr$',parts[1]):
                        continue
                    if not (self.root/store).is_dir():continue
                    if product not in OBS_SOURCES:continue
                    stamp=parse_utc(entry['init_time'])
                    geo=Geography(dataset_grid(entry['grid']))
                    vars=dict((v['name'],v) for v in entry.get('variables',[]) if isinstance(v,dict) and 'name' in v)
                    ds=dict(entry,_init_dt=stamp,_model_id=product,_vars=vars,_geo=geo,
                            _catalog=filename,_reader=directory,_raw_path=store)
                    ds['path']=parts[1]
                    datasets.append(ds)
                except (ValueError,KeyError,TypeError,ZeroDivisionError):
                    self.errors['bad_analysis_dataset']+=1
        # Published GFSv16 F000 is a model initialization analysis, not an
        # independent observation. Read only actual F000 chunks, never F003+.
        try:
            for ds in self.readers['gfs'].load_catalog('gfs_v16'):
                ds['_reader'] = 'gfs'
                ds['_raw_path'] = ds['path']
                datasets.append(ds)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            self.errors['gfs_v16_catalog_unavailable'] += 1
        # Native non-interpolated data wins at equivalent valid time/product.
        datasets.sort(key=lambda d: (d['_init_dt'], d['_reader']=='analysis'),reverse=True)
        seen=set();result=[]
        for ds in datasets:
            key=(ds['_model_id'],ds['_init_dt'])
            if key in seen:continue
            seen.add(key);result.append(ds)
        return result

    def read(self,ds,field):
        return self.readers[ds['_reader']].read_hour(ds,field,0)

    def statistics(self):
        return {'compressed_bytes_read':sum(reader.bytes_read for reader in self.readers.values()),
                'zarr_chunks_read':sum(reader.chunks_read for reader in self.readers.values()),
                'skipped_data':dict(self.errors+sum((reader.errors for reader in self.readers.values()),Counter()))}

def record_id(product,stamp,field,lat,lon):
    token='%s|%s|%s|%.2f|%.2f'%(product,stamp,field,round(lat,2),round(lon,2))
    return hashlib.sha1(token.encode('utf8')).hexdigest()[:16]

def evidence(category,ds,field,value,units,lat,lon,relative,window):
    stamp=iso_utc(ds['_init_dt']);product=ds['_model_id']
    return {'id':record_id(product,stamp,field,lat,lon),'category':category,
       'title': {'heavy_precipitation':'Gridded heavy precipitation analysis',
                 'heavy_snowfall':'Gridded snowfall analysis',
                 'strong_wind':'Analyzed strong surface winds',
                 'deep_low':'Analysed deep surface low',
                 'radar_signal':'Radar indication of intense convection',
                 'high_cape':'Analysis of high convective instability',
                 'severe_report':'Preliminary severe-weather report'}[category],
       'model':product,'model_set':'observed','evidence_type':'model_analysis' if product=='gfs_v16' else 'analysis',
       'init_time':stamp,'valid_time':stamp,'forecast_hour':0,
       'relative_intensity':round(relative,3),'status':'analysis_evidence',
       'location':{'latitude':round(lat,4),'longitude':round(lon,4),'region':us_region(lat,lon)},
       'measurement':dict({'field':field,'value':round(value,3),'units':units},
                          **({'window_hours':window} if window else {})),
       'source_records':[{'model':product,'dataset':ds['id'],'catalog':ds['_catalog'],
                          'store':ds['_raw_path'],'field':field,'forecast_hour':0}],
       'suggested_view':{'center':[round(lon,4),round(lat,4)],'field':field,'model_set':'observed',
                         'source_model':product},'evidence_provenance':'Gridded analysis, not independent point report'}

def has_f000(ds, field):
    return field in ds['_vars'] and 0 in ds['_vars'][field].get('available_hours', [])


def screening_fields(ds):
    """Fields actually available at analysis valid time; never sample forecasts.

    Scan surface pressure and wind diagnostics separately, with a preferred
    CAPE source for instability. No F000 accumulated precipitation or snow.
    """
    product=ds['_model_id']
    if product in ('gfs_v16','rap_surface'):
        result=[]
        if has_f000(ds,'mslp'):result.append(('mslp',0))
        if has_f000(ds,'gust10'):result.append(('gust10',0))
        elif has_f000(ds,'gust'):result.append(('gust',0))
        elif has_f000(ds,'wspd10'):result.append(('wspd10',0))
        elif has_f000(ds,'u10') and has_f000(ds,'v10'):
            result.append(('wspd10_derived',0))
        if product=='gfs_v16':
            capefield=next((x for x in ('mlcape','sbcape','mucape') if has_f000(ds,x)),None)
            if capefield:result.append((capefield,0))
        return result
    if product=='rap_pressure':
        f=next((x for x in ('mlcape','sbcape','mucape') if has_f000(ds,x)),None)
        return [(f,0)] if f else []
    field,window,_=OBS_SOURCES[product]
    if product in ('urma','rtma'):
        if has_f000(ds,'gust10'):field='gust10'
        elif has_f000(ds,'gust'):field='gust'
        elif has_f000(ds,'u10') and has_f000(ds,'v10'):field='wspd10_derived'
        else:return []
    elif not has_f000(ds,field):return []
    return [(field,window)]


def observation_scan_key(product,field,stamp):
    """Maintain legacy completion keys for existing primary scans.

    New screening fields get a separate key, so an installed history file can
    be reused without suppressing the additional newly requested evidence.
    """
    original=OBS_SOURCES[product][0]
    if product in ('urma','rtma') or (product=='rap_pressure' and field in ('mlcape','sbcape','mucape')) or field==original and product!='gfs_v16':
        return product+'|'+stamp
    return product+'.'+field+'|'+stamp


def eligible_times(datasets,now,days,history):
    lower=now-timedelta(days=days)
    previous=set(history.get('processed',[]))
    for ds in datasets:
        t=ds['_init_dt'];product=ds['_model_id'];step=OBS_SOURCES[product][2]
        if not (lower<=t<=now):continue
        if t.hour%step:continue
        stamp=iso_utc(t)
        for field,window in screening_fields(ds):
            key=observation_scan_key(product,field,stamp)
            if key in previous and t<now-timedelta(hours=12):continue
            yield ds,field,window,key

def detect_analysis(source,ds,field,window,sample_km):
    product=ds['_model_id'];geo=ds['_geo']
    if field=='wspd10_derived':
        u=source.read(ds,'u10');v=source.read(ds,'v10')
        if u is None or v is None:raise ObservationDataUnavailable('Missing paired analysis wind components')
        def value(i):
            a,b=u[i],v[i]
            return math.hypot(a,b)*MPS_TO_KT if math.isfinite(a) and math.isfinite(b) else float('nan')
        plans=[('strong_wind','wspd10',LIMITS['surface_wind_kt'],'kt',value,0)]
    else:
        arr=source.read(ds,field)
        if arr is None:raise ObservationDataUnavailable('Analysis field missing or not yet readable')
        if field=='apcp':
            cutoff=LIMITS['precip_%dh_mm'%window]
            plans=[('heavy_precipitation','apcp',cutoff,'mm',lambda i:float(arr[i]),window)]
        elif field.startswith('snow'):
            cutoff=LIMITS['snow_%dh_cm'%window]
            plans=[('heavy_snowfall',field,cutoff,'cm',lambda i:float(arr[i])*100.,window)]
        elif field=='mslp':
            cutoff=LIMITS['deep_low_hpa']
            plans=[('deep_low','mslp',cutoff,'hPa',lambda i:float(arr[i])*0.01,0)]
        elif field in ('gust','gust10'):
            cutoff=LIMITS['surface_gust_kt']
            plans=[('strong_wind',field,cutoff,'kt',lambda i:float(arr[i])*MPS_TO_KT,0)]
        elif field=='wspd10':
            cutoff=LIMITS['surface_wind_kt']
            plans=[('strong_wind','wspd10',cutoff,'kt',lambda i:float(arr[i])*MPS_TO_KT,0)]
        elif field in ('mlcape','sbcape','mucape'):
            cutoff=LIMITS['cape_jkg']
            plans=[('high_cape',field,cutoff,'J kg-1',lambda i:float(arr[i]),0)]
        elif field=='refc':
            cutoff=LIMITS['radar_reflectivity_dbz']
            plans=[('radar_signal','refc',cutoff,'dBZ',lambda i:float(arr[i]),0)]
        else:return []
    result=[]
    for category,name,cutoff,units,values,win in plans:
        def safe_value(i):
            try:
                x=values(i)
                return x if math.isfinite(x) and abs(x)<1e10 and (name!='refc' or x>-90) else float('nan')
            except (IndexError,ValueError,OverflowError):return float('nan')
        picks=top_extrema(geo,safe_value,-cutoff if category=='deep_low' else cutoff,
                          'min' if category=='deep_low' else 'max',sample_km,max_points=3,
                          permitted=lambda lat,lon:us_region(lat,lon) is not None)
        for rank,val,lat,lon,ix,iy in picks:
            intensity=(1.+max(0.,cutoff-val)/25.) if category=='deep_low' else val/cutoff
            item=evidence(category,ds,name,val,units,lat,lon,intensity,win)
            if field=='wspd10_derived':item['source_records'][0]['field']='u10+v10'
            if product=='gfs_v16':
                item['evidence_provenance']='GFSv16 F000 model initialization analysis; diagnostic signal, not independent observed verification'
                item['review_notes']=['Model F000 fields are not direct observation or verified storm impacts.']
            elif product=='rap_surface':
                item['evidence_provenance']='RAP surface model-based analysis; not independent observed verification'
                if name=='mslp':item['evidence_provenance']+='; pressure reduction is uncertain over high terrain'
            elif product=='rap_pressure':
                item['evidence_provenance']='RAP pressure model-based instability analysis; not direct storm/impact verification'
                item['review_notes']=['Elevated analyzed CAPE is not proof of severe convection or observed impacts.']
            if name=='refc':
                item['evidence_provenance']='Radar reflectivity proxy; not a confirmed severe storm'
                item['review_notes']=['Radar reflectivity does not by itself establish a severe-weather impact.']
            result.append(item)
    return result

class ObservationDataUnavailable(Exception):
    """Incomplete store: do not mark processed; allow next run to retry."""

_WORKER_SOURCE = None

def init_observation_worker(root,max_chunk_mb):
    global _WORKER_SOURCE
    _WORKER_SOURCE = ObservationSource(root,max_chunk_mb)

def scan_observation_task(task):
    """One independent immutable Zarr store; no parent/history mutations.

    Each process has its own cache and reader. Return measured I/O counters,
    avoiding shared counters and nondeterministic concurrent history writes.
    """
    ds,field,window,key,sample_km=task
    source=_WORKER_SOURCE
    if source is None:raise RuntimeError('Observation worker not initialized')
    before=source.statistics()
    try:
        detections=detect_analysis(source,ds,field,window,sample_km)
        status='success';error=''
    except (ObservationDataUnavailable,OSError,ValueError,KeyError,TypeError,MemoryError) as exc:
        detections=[];status='retry';error=str(exc)[:160]
    after=source.statistics()
    return (key,ds['_model_id'],detections,status,error,
            after['zarr_chunks_read']-before['zarr_chunks_read'],
            after['compressed_bytes_read']-before['compressed_bytes_read'])

LSR_URL='https://mesonet.agron.iastate.edu/cgi-bin/request/gis/lsr.py'
def parse_lsr_time(value):
    # The IEM CSV often uses a space and no seconds for its VALID timestamp.
    try:return parse_utc(value)
    except (ValueError,TypeError):
        from datetime import datetime, timezone
        for pattern in ('%Y-%m-%d %H:%M:%S','%Y-%m-%d %H:%M',
                        '%Y-%m-%dT%H:%M','%Y/%m/%d %H:%M'):
            try:return datetime.strptime(str(value).strip(),pattern).replace(tzinfo=timezone.utc)
            except ValueError:pass
    raise ValueError('Unsupported LSR report timestamp')
def read_lsrs(start,end,source_csv=None,timeout=30):
    if source_csv:
        with open(source_csv,'rb') as f:blob=f.read(25*1024*1024+1)
        mode='local_csv'
    else:
        url=LSR_URL+'?'+urlencode({'wfo':'ALL','sts':start.strftime('%Y-%m-%dT%H:%MZ'),
                                   'ets':end.strftime('%Y-%m-%dT%H:%MZ'),'fmt':'csv'})
        req=urllib.request.Request(url,headers={'User-Agent':'EVU-Historical-WeatherEvents/1.0'})
        with urllib.request.urlopen(req,timeout=timeout) as resp:blob=resp.read(25*1024*1024+1)
        mode='IEM_archived_LSR'
    if len(blob)>25*1024*1024:raise ValueError('LSR CSV exceeds 25 MiB safeguard')
    decoded=blob.decode('utf-8-sig')
    records=[];invalid=0
    for row in csv.DictReader(io.StringIO(decoded)):
        r={str(k or '').strip().upper():str(v or '').strip() for k,v in row.items()}
        try:
            stamp=parse_lsr_time(r.get('VALID') or r.get('VALID_UTC') or r.get('TIMESTAMP'))
            lat=float(r.get('LAT') or r.get('LATITUDE'))
            lon=float(r.get('LON') or r.get('LONGITUDE'))
            region=us_region(lat,lon)
            if region is None or not(start<=stamp<=end):continue
            kind=(r.get('TYPETEXT') or r.get('TYPE') or '').lower()
            mag=r.get('MAG') or ''
            mag_value=float(mag) if mag and mag not in ('M','NA','None') else None
            category=None;units='report'
            if any(k in kind for k in ('tornado','waterspout')):category='severe_report'
            elif 'hail' in kind and mag_value is not None and mag_value>=1.:category='severe_report';units='in'
            elif any(k in kind for k in ('flash flood','flood','debris flow')):category='heavy_precipitation'
            elif 'snow' in kind and mag_value is not None and mag_value>=6.:category='heavy_snowfall';units='in'
            elif ('wind' in kind or 'thunderstorm' in kind) and (mag_value is None or mag_value>=50.):category='strong_wind';units='mph' if mag_value is not None else 'report'
            if not category:continue
            value=mag_value if mag_value is not None else 1.
            event={'id':record_id('lsr',iso_utc(stamp),kind,lat,lon),
                   'category':category,'title':'Reported '+kind.title(),
                   'model':'lsr','model_set':'observed','evidence_type':'local_storm_report',
                   'init_time':iso_utc(stamp),'valid_time':iso_utc(stamp),'forecast_hour':0,
                   'relative_intensity':1.7 if 'tornado' in kind else 1.25,
                   'status':'preliminary_report','location':{'latitude':lat,'longitude':lon,'region':region},
                   'measurement':{'field':'lsr','value':value,'units':units},
                   'source_records':[{'model':'lsr','catalog':'IEM archived Local Storm Reports',
                                     'dataset':'lsr_'+stamp.strftime('%Y%m%d%H%M'),
                                     'store':'https://mesonet.agron.iastate.edu/request/gis/lsrs.phtml',
                                     'field':'lsr','forecast_hour':0}],
                   'suggested_view':{'center':[lon,lat],'field':'lsr','model_set':'observed','source_model':'lsr'},
                   'evidence_provenance':'Preliminary local storm report; not a certified damage verification',
                   'report':{'type':kind,'source':r.get('SOURCE',''),
                             'state':r.get('STATE',''),'city':r.get('CITY',''),
                             'remarks':r.get('REMARK','')[:450]}}
            records.append(event)
        except (KeyError,TypeError,ValueError,OverflowError):invalid+=1
    return records,dict(source=mode,read=len(records),invalid=invalid)


# These links are navigational context, not evidence used to discover/rank a
# case. Match the native output cadence of the model, not the hourly cadence of
# the observations. GFS is selectable every three hours and AI every six.
FORECAST_CONTEXT_MODELS = (
    'rrfs', 'hrrr', 'refs_mean', 'gfs_v16', 'gfs_v17',
    'aigfs', 'aigefs_mean', 'hgefs_mean', 'gefs_mean', 'eagle_solo')
FORECAST_CONTEXT_STEPS = {'rrfs': 1, 'gfs': 3, 'ai': 6}
FORECAST_CONTEXT_MAX_OFFSET_HOURS = 3
FORECAST_CONTEXT_MAX_LEAD_HOURS = 168

# Ordered from event-relevant to general meteorological context. All choices
# refer to fields actually plotted by the corresponding viewer model set.
# A weak/missing forecast signal is NOT a reason to suppress a navigation link.
FORECAST_CONTEXT_FIELDS = {
    'heavy_precipitation': ('apcp', 'wspd10', 'mslp'),
    'heavy_snowfall': ('asnow', 't850', 'apcp', 'mslp'),
    'strong_wind': ('gust', 'wspd10', 'mslp'),
    'deep_low': ('mslp', 'wspd10', 't850'),
    'radar_signal': ('refc', 'apcp', 'mlcape', 'mslp'),
    'severe_report': ('refc', 'mlcape', 'sbcape', 'apcp', 'wspd10', 'mslp'),
    'high_cape': ('mlcape', 'sbcape', 'apcp', 't850', 'mslp'),
}
FORECAST_CONTEXT_AI_FIELDS = frozenset(('wspd10', 'mslp', 'apcp', 't850'))


def _context_times(group):
    """Actual observed times associated with this case, closest to the
    representative first. Do not extrapolate arbitrary unobserved hours.
    """
    representative = parse_utc(group['representative']['valid_time'])
    observed = {representative}
    for scene in group.get('scenes', []):
        try: observed.add(parse_utc(scene['valid_time']))
        except (ValueError, KeyError, TypeError): pass
    return representative, sorted(observed, key=lambda t: (abs((t-representative).total_seconds()), t))


def _forecast_field_record(ds, name, hour, model_set):
    """Return a genuine catalog-backed field, optionally a derived 10-m
    wind pair. Only emit viewer-supported menu choices.
    """
    if model_set == 'ai' and name not in FORECAST_CONTEXT_AI_FIELDS:
        return None
    if model_set == 'gfs' and name == 'asnow':
        return None  # GFS viewer's snowfall uses its separate SLR menu.
    if name == 'asnow' and model_set != 'rrfs':
        return None
    if name == 'wspd10':
        direct = ds['_vars'].get('wspd10')
        if direct and hour in direct.get('available_hours', []):
            return ('wspd10', 'wspd10', None)
        u, v = ds['_vars'].get('u10'), ds['_vars'].get('v10')
        if u and v and hour in u.get('available_hours', []) and hour in v.get('available_hours', []):
            return ('wspd10_derived', 'u10+v10', None)
        return None
    meta = ds['_vars'].get(name)
    if not meta or hour not in meta.get('available_hours', []):
        return None
    if name in ('apcp', 'asnow'):
        if hour == 0:
            return None  # Zero-lead accumulation is not event rainfall/snowfall.
        start = hour - 6
        if start >= 0 and start in meta.get('available_hours', []):
            return (name, name, start)
    return (name, name, None)


def matching_forecast_context(group, model_catalogs, max_context=9):
    """Link retained forecasts near actual observed times for each model.

    No event threshold is applied to forecasts. A case can have both a direct
    context field and a less direct supporting field; the latter is accurately
    labeled. Each forecast valid time is real and may differ by <=3 hours from
    its associated observed time due to GFS/AI output cadence. Nothing is
    backfilled, extrapolated or pinned by this function.
    """
    from discover_weather_events import MODEL_SETS
    representative, observed_times = _context_times(group)
    category = group['primary_category']
    fields = FORECAST_CONTEXT_FIELDS.get(category, ('mslp', 'wspd10'))
    references = []
    for model in FORECAST_CONTEXT_MODELS:
        model_set = MODEL_SETS[model]
        step = FORECAST_CONTEXT_STEPS[model_set]
        best = None
        for ds in model_catalogs.get(model, []):
            init = ds['_init_dt']
            for anchor in observed_times:
                if init > anchor:
                    continue  # A run initialized after the event is not a forecast of it.
                lead = (anchor-init).total_seconds()/3600.
                if lead > FORECAST_CONTEXT_MAX_LEAD_HOURS+FORECAST_CONTEXT_MAX_OFFSET_HOURS:
                    continue
                for rank, field in enumerate(fields):
                    if model_set == 'ai' and field not in FORECAST_CONTEXT_AI_FIELDS:
                        continue
                    if model_set != 'rrfs' and field == 'asnow':
                        continue
                    for hour in (int(lead//step)*step, (int(lead//step)+1)*step):
                        if hour < 0 or hour > FORECAST_CONTEXT_MAX_LEAD_HOURS or (model=='gfs_v16' and hour==0):
                            continue
                        delta = (init+timedelta(hours=hour)-anchor).total_seconds()/3600.
                        if abs(delta) > FORECAST_CONTEXT_MAX_OFFSET_HOURS+1e-6:
                            continue
                        field_info = _forecast_field_record(ds,field,hour,model_set)
                        if not field_info:
                            continue
                        scene_field, native_field, start = field_info
                        # Relevance first, then valid-time proximity and shorter
                        # forecast lead; tie-breaking is stable across runs.
                        score = (rank, abs(delta), abs((anchor-representative).total_seconds()),
                                 hour, -init.timestamp())
                        if best is None or score < best[0]:
                            best = (score, ds, anchor, hour, delta, scene_field, native_field, start)
        if best is None:
            continue
        _, ds, anchor, hour, delta, scene_field, native_field, start = best
        valid = ds['_init_dt'] + timedelta(hours=hour)
        window = 6 if start is not None else 0
        direct_fields = {
            'heavy_precipitation':('apcp',), 'heavy_snowfall':('asnow',),
            'strong_wind':('gust','wspd10','wspd10_derived'),
            'deep_low':('mslp',), 'radar_signal':('refc',),
            'severe_report':('refc','mlcape','sbcape'),
            'high_cape':('mlcape','sbcape'),
        }
        field_is_general = scene_field not in direct_fields.get(category, ())
        record = {'model':model, 'dataset':ds['id'], 'store':ds['path'],
                  'catalog':ds['_catalog'], 'field':native_field, 'forecast_hour':hour}
        if start is not None:
            record['start_hour'] = start
        scene = {
            'id':record_id(model,iso_utc(valid),scene_field,group['location']['latitude'],group['location']['longitude']),
            'model':model, 'model_set':model_set, 'evidence_type':'forecast_context',
            'title':'Retained forecast context (not event verification)',
            'init_time':iso_utc(ds['_init_dt']), 'valid_time':iso_utc(valid),
            'observed_reference_time':iso_utc(anchor),
            'context_time_offset_minutes':int(round(delta*60)),
            'context_kind':'supporting' if field_is_general else 'event_related',
            'forecast_hour':hour, 'category':category,
            'measurement':dict({'field':scene_field, 'value':None, 'units':''},
                                **({'window_hours':window} if window else {})),
            'suggested_view':{'center':[group['location']['longitude'],group['location']['latitude']],
                              'field':scene_field, 'forecast_hour':hour,
                              'model_set':model_set, 'source_model':model},
            'source_records':[record],
        }
        references.append(scene)
        if len(references) >= max_context:
            break
    return references


def attach_available_forecasts(groups,data_root,analysis_catalog=None):
    """Attach only optional retained forecasts. F000 analyses are discovery evidence."""
    reader=LocalCatalogSource(data_root)
    forecasts={}
    for model in FORECAST_CONTEXT_MODELS:
        try:forecasts[model]=reader.load_catalog(model)
        except (ValueError,OSError,KeyError,TypeError):forecasts[model]=[]
    for group in groups:
        group['forecast_context']=matching_forecast_context(group,forecasts)
    return forecasts

def load_history(path):
    if not path or not Path(path).is_file():return {'schema':'evu-observed-case-history-1','candidates':[],'processed':[]}
    with open(path,'r') as f:value=json.load(f)
    if value.get('schema')!='evu-observed-case-history-1' or not isinstance(value.get('candidates'),list):
        raise ValueError('Unknown persisted observed case history schema')
    return value

def valid_observation(item,start,end):
    try:
        when=parse_utc(item['valid_time'])
        return start<=when<=end and item['evidence_type'] in ('analysis','model_analysis','local_storm_report') and us_region(item['location']['latitude'],item['location']['longitude']) is not None
    except (KeyError,ValueError,TypeError):return False

def rolling_observation_memory(saved, new, begin, end, max_evidence):
    """Merge stable observation IDs without losing reports from older scans."""
    merged = OrderedDict()
    for item in sorted((x for x in saved+new if valid_observation(x,begin,end)),
                       key=lambda x:(x['valid_time'],x['id']),reverse=True):
        if item['id'] not in merged:
            merged[item['id']] = item
    return list(merged.values())[:max_evidence]


def rolling_processed_keys(keys, begin, end, max_keys=10000):
    recent = []
    for key in keys:
        try:
            product, stamp = key.rsplit('|',1)
            if product.split('.',1)[0] in OBS_SOURCES and begin<=parse_utc(stamp)<=end:
                recent.append(key)
        except (ValueError, TypeError):
            continue
    return sorted(set(recent), key=lambda x:(x.rsplit('|',1)[1],x))[-max_keys:]

def build_report(args, now=None, lsr_fetcher=read_lsrs):
    now=now or utcnow();begin=now-timedelta(days=args.lookback_days)
    source=ObservationSource(args.data_root,args.max_chunk_mb)
    if not source.root.is_dir():raise ValueError('Missing data root '+str(source.root))
    history=load_history(args.history_file)
    catalog=source.catalog()
    historical=[]
    by_product=Counter();coverage={};available_times={}
    for ds in catalog:
        product=ds['_model_id'];stamp=ds['_init_dt'];record=coverage.setdefault(product,{
            'status':'catalog_available','catalog_datasets':0,'eligible_datasets':0,'scanned_hours':0, 'screened_field_passes':0,
            'detections':0,'newest_valid_time':None,'oldest_valid_time':None})
        record['catalog_datasets']+=1
        previous=available_times.setdefault(product,[]);previous.append(stamp)
    for product,times in available_times.items():
        coverage[product]['newest_valid_time']=iso_utc(max(times))
        coverage[product]['oldest_valid_time']=iso_utc(min(times))
        coverage[product]['actual_span_days']=round((max(times)-min(times)).total_seconds()/86400.,2)
    processed=set(str(x) for x in history.get('processed',[]) if isinstance(x,str))
    touched=set()
    saved=[x for x in history['candidates'] if valid_observation(x,begin,now)]
    def save_observation_checkpoint():
        # The parent alone persists completed work. Recoverable even when a
        # later IEM LSR request, WWA enrichment or publication fails.
        if not args.history_file:
            return
        payload={'schema':'evu-observed-case-history-1',
                 'updated_utc':iso_utc(now),
                 'candidates':rolling_observation_memory(saved,historical,begin,now,
                                                         args.max_history_evidence),
                 'processed':rolling_processed_keys(processed,begin,now)}
        safe_write_json(args.history_file,payload)
    eligible=list(eligible_times(catalog,now,args.lookback_days,history))
    # Bound the initial backfill by selecting recent samples first; no fake
    # extension when older observations are missing.
    eligible.sort(key=lambda e:e[0]['_init_dt'],reverse=True)
    limit=args.max_observation_scenes
    # 0 means no artificial per-run cap. With the persistent processed-key
    # history the first scan can backfill all retained observations and future
    # scans examine only new/unfinished hours plus a 12-hour late-data buffer.
    scheduled=eligible if limit==0 else eligible[:limit]
    for ds,field,window,key in scheduled:
        coverage[ds['_model_id']]['eligible_datasets']+=1
    tasks=[(ds,field,window,key,args.sample_km) for ds,field,window,key in scheduled]
    io_chunks=0;io_bytes=0;failures=0
    def receive(result):
        nonlocal io_chunks,io_bytes,failures
        key,product,events,status,error,chunks,nbytes=result
        io_chunks+=chunks;io_bytes+=nbytes
        record=coverage[product]
        if status=='success':
            historical.extend(events)
            record['scanned_hours']+=1
            record['screened_field_passes']+=1
            record['detections']+=len(events)
            processed.add(key);touched.add(key)
        else:
            failures+=1;record['failed_hours']=record.get('failed_hours',0)+1
            source.errors['analysis_scan_errors']+=1
    completed=[0]
    def periodic_progress(key):
        completed[0]+=1
        if completed[0]%50==0 or completed[0]==len(tasks):
            save_observation_checkpoint()
            print('Analysis/evidence scan progress: %d/%d source-field passes; latest %s; failed %d' % (
                  completed[0],len(tasks),key,failures),flush=True)
    if args.workers==1 or len(tasks)<2:
        init_observation_worker(args.data_root,args.max_chunk_mb)
        for task in tasks:
            result=scan_observation_task(task);receive(result);periodic_progress(result[0])
    else:
        # Multiprocessing rather than threads: global grid screening is CPU
        # intensive and the Python GIL would serialize the inner loops.
        # Each worker holds only one decompressed chunk per analysis source.
        with multiprocessing.Pool(processes=args.workers,initializer=init_observation_worker,
                                  initargs=(args.data_root,args.max_chunk_mb),
                                  maxtasksperchild=80) as pool:
            for result in pool.imap_unordered(scan_observation_task,tasks,chunksize=1):
                receive(result);periodic_progress(result[0])
    # Always checkpoint before remote LSR/API calls, including an empty scan.
    save_observation_checkpoint()
    lsr_status={'status':'disabled'}
    if not args.skip_lsrs:
        try:
            lsrs,diag=lsr_fetcher(begin,now,args.lsr_csv)
            historical.extend(lsrs);lsr_status=dict(diag,status='scanned')
        except (OSError,ValueError,TypeError,LookupError,UnicodeError) as e:
            lsr_status={'status':'unavailable','error':str(e)[:160]}
    # Exact-source memory is bounded and only covers the requested window.
    evidence_list=rolling_observation_memory(saved,historical,begin,now,args.max_history_evidence)
    groups=candidate_groups(evidence_list,max_scenes=24)
    # Rank confirmed reports above purely diagnostic radar proxies. Never
    # interpret an issued WWA as verification or invent an observed value.
    for g in groups:
        g['title']=g['title'].replace('forecast','observed')
        if 'severe_report' in g['categories']:
            g['title']='Preliminary severe-weather reports and related signals'
        elif g['primary_category']=='radar_signal':
            g['title']='Intense radar reflectivity (unverified impact)'
        g['evidence_basis']=sorted(set(x['evidence_type'] for x in g['scenes']))
        g['case_type']='observed_retrospective'
        g['observation_count']=g['candidate_count']
        g['review_notes']=list(g['review_notes'])+['Identified from observed/analysis evidence; no verified impacts inferred solely from a warning.']
        if all(x['measurement']['field']=='refc' for x in g['scenes']):g['group_score']*=0.55
        if 'local_storm_report' in g['evidence_basis']:g['group_score']+=0.28
    groups.sort(key=lambda g:(-g['group_score'],g['id']))
    selected=select_groups(groups,args.max_events,args.max_per_category,0)
    attach_available_forecasts(selected,args.data_root,catalog)
    selected_id={g['id']:i+1 for i,g in enumerate(selected)}
    summaries=[]
    for g in groups:
        item={k:v for k,v in g.items() if k not in ('scenes','representative')}
        item['selected']=g['id'] in selected_id
        item['selection_rank']=selected_id.get(g['id'])
        item['selection_note']='selected' if item['selected'] else 'not_in_top_selected_events'
        summaries.append(item)
    diag=source.statistics()
    diag['zarr_chunks_read']+=io_chunks
    diag['compressed_bytes_read']+=io_bytes
    if failures:diag['skipped_data']['failed_analysis_hours']=failures
    report={'schema':SCHEMA,'mode':'observed_retrospective','generated_utc':iso_utc(now),
       'automatically_published':False,'cases_preserved':False,'review_required':True,
       'history_window':{'start_utc':iso_utc(begin),'end_utc':iso_utc(now),
                         'rolling_days':args.lookback_days,'memory_file_is_local_only':True},
       'methodology':{'type':'retrospective_observation_analysis_screening',
          'evidence':'published gridded precipitation/snowfall/wind/radar, RAP surface/pressure and GFSv16 F000 model analyses, and optional preliminary LSR',
          'model_analysis_role':'Threshold-qualified RAP and GFSv16 F000 can identify and group candidate cases; these are model-based diagnostics, not independent observed verification',
          'geographic_regions':list(REGIONS.keys()),
          'geography_limitation':'Simplified land-adjacent envelopes, not exact jurisdiction boundaries',
          'thresholds':LIMITS,
          'sampling':'every available hourly analysis, plus native multi-hour products; source-specific valid times',
          'missing_evidence':'absence of detection is not proof no event occurred',
          'retention':'actual catalog coverage recorded; rolling evidence memory persists through archive expiration'},
       'counts':{'candidate_detections':len(evidence_list),'candidate_event_groups':len(groups),
                 'selected_events':len(selected),'selected_event_groups':len(selected),
                 'zarr_chunks_read':diag['zarr_chunks_read'],'compressed_bytes_read':diag['compressed_bytes_read']},
       'coverage':coverage,'lsr_coverage':lsr_status,
       'analysis_evidence_coverage':{name:sum(any(scene['model']==name for scene in g['scenes']) for g in selected)
                                    for name in ('rap_surface','rap_pressure','gfs_v16')},
       'scan_coverage':{
           'available_catalog_datasets':len(catalog),'eligible_sampled_datasets':len(eligible),
           'scanned_this_run':len(touched),'scanned_unique_stores':len({key.rsplit('|',1)[1]+'|'+key.split('|',1)[0].split('.',1)[0] for key in touched}),'failed_datasets':failures,'backlog_remaining':max(0,len(eligible)-len(touched)),
           'workers_used':min(args.workers,max(1,len(tasks))),'sample_km':args.sample_km,
           'history_evidence_count':len(saved),'analysis_evidence_found_this_run':len(historical),
           'missing_expected_products':sorted(set(OBS_SOURCES)-set(coverage)),
           'source_hours_in_window':sum(1 for d in catalog if begin<=d['_init_dt']<=now),
           'oldest_selected_event_utc':min((g['start_time'] for g in selected),default=None)},
       'skipped_data':diag['skipped_data'],
       'candidate_breakdown':{'by_model':dict(Counter(e['model'] for e in evidence_list)),
                              'by_category':dict(Counter(e['category'] for e in evidence_list))},
       'event_groups':[{k:v for k,v in g.items() if k!='representative'} for g in selected],
       'candidate_group_summaries':summaries,
       'events':[dict(g['representative'],event_group_id=g['id']) for g in selected]}
    next_history={'schema':'evu-observed-case-history-1','updated_utc':iso_utc(now),
                  'candidates':evidence_list,
                  'processed':rolling_processed_keys(processed,begin,now)}
    # Safe to write history even before publication: always retains the original
    # evidence for retries; feed publication itself remains independently atomic.
    if args.history_file:safe_write_json(args.history_file,next_history)
    safe_write_json(args.output,report)
    print('EVU retrospective case discovery (observations + historical context)')
    print('Window: %s to %s | Observations: %d | Groups: %d | Selected: %d | Scanned source-field passes: %d | Backlog: %d' % (
      iso_utc(begin),iso_utc(now),len(evidence_list),len(groups),len(selected),len(touched),
      report['scan_coverage']['backlog_remaining']))
    print('Output: '+str(args.output))
    return report

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--data-root',required=True)
    p.add_argument('--output',required=True)
    p.add_argument('--history-file',help='persistent evidence memory in work directory (atomic)')
    p.add_argument('--lookback-days',type=int,default=5)
    p.add_argument('--max-events',type=int,default=15)
    p.add_argument('--max-per-category',type=int,default=6)
    p.add_argument('--max-observation-scenes',type=int,default=0,
                   help='0=all retained eligible hours; positive limits one run')
    p.add_argument('--workers',type=int,default=4,help='Independent analysis processes; 1 disables multiprocessing')
    p.add_argument('--max-history-evidence',type=int,default=3000)
    p.add_argument('--sample-km',type=float,default=30.)
    p.add_argument('--max-chunk-mb',type=int,default=128)
    p.add_argument('--skip-lsrs',action='store_true')
    p.add_argument('--lsr-csv',help='offline fallback archived IEM LSR CSV')
    a=p.parse_args(argv)
    for k in ('lookback_days','max_events','max_per_category','max_history_evidence','max_chunk_mb'):
        if getattr(a,k)<1:p.error('--'+k.replace('_','-')+' must be positive')
    if not 0<=a.max_observation_scenes:p.error('--max-observation-scenes must be >= 0')
    if not 1<=a.workers<=16:p.error('--workers must be between 1 and 16')
    if not 5<=a.sample_km<=500:p.error('--sample-km must be between 5 and 500')
    build_report(a)

if __name__=='__main__':main()
