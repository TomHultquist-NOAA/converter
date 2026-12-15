#!/usr/bin/env python3
"""NBM 01/07/13/19 UTC core and +2h immutable NDFD snapshots -> Zarr v2.

Operational principles:
* Four NBM cycles per day; NDFD has no physical initialization cycle.
* NDFD snapshots are captured ONCE, beginning two hours after the NBM cycle.
* Never silently substitute a later live NDFD download into a past snapshot.
* Valid times are extracted from actual GRIB records, never inferred from slot.
* NBM core records are fetched by HTTP byte range, not whole global GRIB files.
* Preserve native source grids and resample only for on-demand viewer differences.
* Exact GRIB statistics/intervals are checked for each QPF, snow, and ice field.
* Run-total fields are derived only from nonoverlapping, contiguous intervals.
* Source catalogs are committed AFTER verified Zarr publication.
"""
import argparse
from array import array
import datetime as dt
import hashlib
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
import perf_monitor
import urllib.error
import urllib.request
import zlib
import wcoss2_local_sources as wcoss2_local

LOG=logging.getLogger('nbm-ndfd')
UTC=dt.timezone.utc
# Storage time axis is shared with extended NDFD snapshot forecasts; do not
# shrink existing 265-slice Zarr stores or the NDFD data horizon.
HORIZON=264
HOURS=tuple(range(0,HORIZON+1))
NBM_FORECAST_HORIZON=180
def nbm_nominal_hours(horizon=NBM_FORECAST_HORIZON,cycle_hour=19):
 """Candidate non-hourly NBM core leads, aligned to UTC VALID time.

 NBM v5 extended short-range hourly output to F048 for many fields.
 The three-hourly products thereafter verify at 00/03/.../21 UTC,
 and six-hourly products beyond F192 verify at 00/06/12/18 UTC.
 The 01/07/13/19 key cycles thus have F050/F053/... rather than
 F051/F054/... as their main extended-period core products.
 This is only an eligibility envelope: exact GRIB metadata determine
 whether any particular variable is present at a given lead.
 """
 if not 0<=cycle_hour<24:raise ValueError('Invalid NBM cycle hour')
 short=tuple(range(1,min(horizon,48)+1))
 first_three=49+(-(cycle_hour+49))%3
 three=tuple(range(first_three,min(horizon,192)+1,3))
 first_six=193+(-(cycle_hour+193))%6
 six=tuple(range(first_six,horizon+1,6))
 return short+three+six

# Some 1-hour APCP records are separately issued at nearly every lead,
# including hours whose files contain no full three-hourly weather product.
# Keep these valid accumulation hours in the queue, rather than losing them
# when correcting the primary meteorological-field schedule.
def nbm_hours_for_field(key,cycle_hour=19,horizon=NBM_FORECAST_HORIZON):
 if key=='apcp1h':return tuple(range(1,horizon+1))
 return nbm_nominal_hours(horizon,cycle_hour)

# Convenience default used for display; operational processing is cycle-aware.
NBM_HOURS=nbm_nominal_hours()
CYCLES=(1,7,13,19)
NDFD_SNAPSHOT_DELAY_MINUTES=int(os.environ.get('NBM_NDFD_NDFD_DELAY_MINUTES','75'))
NDFD_SNAPSHOT_WINDOW_MINUTES=int(os.environ.get('NBM_NDFD_NDFD_CAPTURE_WINDOW_MINUTES','45'))
NBM_BASE='https://noaa-nbm-grib2-pds.s3.amazonaws.com'
NDFD_BASE='https://tgftp.nws.noaa.gov/SL.us008001/ST.opnl/DF.gr2/DC.ndfd/AR.conus'
# Comparable native scalar fields, interval-specific QPF/snow/ice and
# precipitation categories. Missing source products stay missing; they are
# never synthesized from a different statistical period or source grid.
FIELDS={
 't2m': ('TMP', '2 m above ground','temp','K','2-m temperature'),
 'dpt2m': ('DPT','2 m above ground','td','K','2-m dewpoint'),
 'rh2m': ('RH','2 m above ground','rhm','%','2-m relative humidity'),
 'wspd10': ('WIND','10 m above ground','wspd','m s-1','10-m wind speed'),
 'gust': ('GUST','surface','wgust','m s-1','10-m wind gust'),
 'sky': ('TCDC','surface','sky','%','Total sky cover'),
 'vis': ('VIS','surface','vis','m','Surface visibility'),
 'ceil': ('CEIL','cloud ceiling','cig','m','Cloud ceiling height AGL'),
 'wdir10': ('WDIR','10 m above ground','wdir','degree','10-m wind direction (FROM)'),
 # Index-selected mean/deterministic products; never substitute probabilities,
 # percentiles, snowfall-water-equivalent, or a different accumulation window.
 'apcp1h': ('APCP','surface','qpf01','kg m-2','1-hour quantitative precipitation'),
 'apcp6h': ('APCP','surface','qpf06','kg m-2','6-hour quantitative precipitation'),
 'apcp3h': ('APCP','surface','qpf03','kg m-2','3-hour precipitation (exact interval)'),
 'apcp24h': ('APCP','surface','qpf24','kg m-2','24-hour precipitation (exact interval)'),
 'apcp48h': ('APCP','surface','qpf48','kg m-2','48-hour precipitation (exact interval)'),
 'apcp12h': ('APCP','surface','qpf12','kg m-2','12-hour precipitation (exact interval)'),
 'apcp72h': ('APCP','surface','qpf72','kg m-2','72-hour precipitation (exact interval)'),
 'snow1h': ('ASNOW','surface','snow01','m','1-hour snow amount'),
 'snow6h': ('ASNOW','surface','snow06','m','6-hour snow amount'),
 'snow3h': ('ASNOW','surface','snow03','m','3-hour snow amount (exact interval)'),
 'snow12h': ('ASNOW','surface','snow12','m','12-hour snow amount (exact interval)'),
 'snow48h': ('ASNOW','surface','snow48','m','48-hour snow amount (exact interval)'),
 'snow24h': ('ASNOW','surface','snow24','m','24-hour snow amount'),
 'snow72h': ('ASNOW','surface','snow72','m','72-hour snow amount'),
 'ice1h': ('FICEAC','surface','ice01','kg m-2','1-hour ice accumulation'),
 'ice6h': ('FICEAC','surface','ice06','kg m-2','6-hour ice accumulation'),
 'ice3h': ('FICEAC','surface','ice03','kg m-2','3-hour ice accumulation (exact interval)'),
 'ice12h': ('FICEAC','surface','ice12','kg m-2','12-hour ice accumulation'),
 'ice24h': ('FICEAC','surface','ice24','kg m-2','24-hour ice accumulation'),
 'ice48h': ('FICEAC','surface','ice48','kg m-2','48-hour ice accumulation'),
 'ice72h': ('FICEAC','surface','ice72','kg m-2','72-hour ice accumulation'),
 'ptype': ('PTYPE','surface','ptype','category code','Precipitation type'),
 'crain': ('CRAIN','surface','rain_flag','flag','Categorical rain input'),
 'csnow': ('CSNOW','surface','snow_flag','flag','Categorical snow input'),
 'cfrzr': ('CFRZR','surface','freezing_flag','flag','Categorical freezing rain input'),
 'cicep': ('CICEP','surface','ice_pellets_flag','flag','Categorical ice pellets input'),
 'snow_ratio': ('SNOWLR','surface','snowratio','ratio','Snow-to-liquid ratio'),
 'snow_level': ('SNOWLVL','0 m above mean sea level','snowlevel','m','Snow level MSL'),
}
# Only allow an explicitly published NDFD element when its GRIB semantics match.
# The NBM core publishes probabilistic PTYPE classes, not a deterministic
# PTYPE grid nor CRAIN/CSNOW/CFRZR/CICEP flags. Those keys are available as
# output metadata but MUST NOT consume recurring native GRIB search slots.
NBM_NOT_NATIVE=frozenset(('ptype','crain','csnow','cfrzr','cicep'))
# There is no numeric categorical PTYPE NDFD file; ds.wx.bin is a coded
# weather string and must NOT be decoded as ordinary float categories.
ACCUM_INTERVALS={
 'apcp1h':1,'apcp3h':3,'apcp6h':6,'apcp12h':12,'apcp24h':24,'apcp48h':48,'apcp72h':72,
 'snow1h':1,'snow3h':3,'snow6h':6,'snow12h':12,'snow24h':24,'snow48h':48,'snow72h':72,
 'ice1h':1,'ice3h':3,'ice6h':6,'ice12h':12,'ice24h':24,'ice48h':48,'ice72h':72}
# These products are formed only from contiguous source intervals, not by
# requesting a nonexistent native 3/24/48-h product from the core GRIB.
SYNTHETIC_INTERVAL_FIELDS=frozenset(('apcp3h','apcp12h','apcp24h','apcp48h','apcp72h',
                                    'snow3h','snow12h','snow48h','ice3h'))
DERIVED_ACCUMS={
 'apcp':('apcp1h','apcp3h','apcp6h','apcp12h','apcp24h','apcp48h','apcp72h'),
 'asnow':('snow1h','snow3h','snow6h','snow12h','snow24h','snow48h','snow72h')}
INTERVAL_FAMILIES={
 'apcp':{1:'apcp1h',3:'apcp3h',6:'apcp6h',12:'apcp12h',24:'apcp24h',48:'apcp48h',72:'apcp72h'},
 'snow':{1:'snow1h',3:'snow3h',6:'snow6h',12:'snow12h',24:'snow24h',48:'snow48h',72:'snow72h'},
 'ice':{1:'ice1h',3:'ice3h',6:'ice6h',12:'ice12h',24:'ice24h',48:'ice48h',72:'ice72h'}}

# NBM inventory short names sometimes differ; every selection is still gated
# by exact level and excludes ensemble/probability/statistics products.
ALIASES={'wspd10':('WIND','WSPD'), 'rh2m':('RH','RHUM'), 'sky':('TCDC','SKY'), 'gust':('GUST','GUSTS'), 'wdir10':('WDIR','WDIR10'), 'ceil':('CEIL',),
 'snow1h':('ASNOW','SNOW'), 'snow6h':('ASNOW','SNOW'),
 'snow12h':('ASNOW','SNOW'), 'snow24h':('ASNOW','SNOW'),'snow72h':('ASNOW','SNOW'),
 'ice1h':('FICEAC',), 'ice6h':('FICEAC',),
 'ice12h':('FICEAC',), 'ice24h':('FICEAC',),
 'ice48h':('FICEAC',), 'ice72h':('FICEAC',),
 'ptype':('PTYPE',), 'snow_ratio':('SNOWLR','SNOWR'),
 'snow_level':('SNOWLVL',)}
NDFD_FILE={'t2m':'temp','dpt2m':'td','rh2m':'rhm','wspd10':'wspd','gust':'wgust','sky':'sky','vis':'vis','wdir10':'wdir','ceil':'cig',
 'apcp1h':'qpf','apcp6h':'qpf',
 'snow1h':'snow','snow6h':'snow','snow24h':'snow','snow72h':'snow',
 'ice1h':'iceaccum','ice6h':'iceaccum','ice12h':'iceaccum','ice24h':'iceaccum',
 'ice48h':'iceaccum','ice72h':'iceaccum',
 'snow_ratio':'snowratio','snow_level':'snowlevel'}
# Day-4/7 NDFD files have limited fields and do not necessarily provide 3-h
# data; precise validity is checked from GRIB metadata.
NDFD_WINDOWS=('VP.001-003','VP.004-007')

def iso(t):return t.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')
def atomic_json(path,data):
 path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
 temp=path.with_name('.'+path.name+'.%d.tmp'%os.getpid())
 temp.write_text(json.dumps(data,indent=2,sort_keys=True)+'\n',encoding='utf-8')
 os.replace(str(temp),str(path))

def slot_for(t):
 t=t.astimezone(UTC)
 base=t-dt.timedelta(hours=1)
 return base.replace(hour=(base.hour//6)*6,minute=0,second=0,microsecond=0)+dt.timedelta(hours=1)

def cycle_parts(t):return t.strftime('%Y%m%d'),t.strftime('%H')
def store_path(root,source,slot):
 day,hour=cycle_parts(slot)
 return Path(root)/('%s_%s_%s00.zarr'%(source,day,hour))

def _grid_number(text, name):
 m=re.search(r'\b'+re.escape(name)+r'\s*[=:]?\s*(-?\d+(?:\.\d+)?)',text,re.I)
 return float(m.group(1)) if m else None

def native_grid_from_text(description):
 """Parse wgrib2 -grid output without substituting an arbitrary default map.

 Recognize common NBM/NDFD Lambert conformal and geographic native grids;
 fail closed if the source projection cannot be represented exactly by viewer.
 """
 text=' '.join(description.split())
 dims=re.search(r'\(\s*(\d+)\s*x\s*(\d+)\s*\)',text)
 if not dims:raise ValueError('Cannot determine native GRIB dimensions: '+text[:280])
 nx,ny=map(int,dims.groups())
 if not (2<=nx<=10000 and 2<=ny<=10000 and nx*ny<=40_000_000):
  raise ValueError('Unsupported native grid dimensions %s x %s'%(nx,ny))
 if 'lambert' in text.lower():
  # wgrib2 -grid lines: Lat1 ... Lon1 ... LoV ... LatD ... Latin1 ... Latin2 ... Dx ... Dy ...
  def required(*names):
   for name in names:
    value=_grid_number(text,name)
    if value is not None:return value
   raise ValueError('Missing native Lambert '+str(names)+' in '+text[:350])
  lon=required('Lon1');lat=required('Lat1')
  return {'GRIB_gridType':'lambert','GRIB_Nx':nx,'GRIB_Ny':ny,
   'GRIB_DxInMetres':required('Dx'),'GRIB_DyInMetres':required('Dy'),
   'GRIB_LoVInDegrees':required('LoV'),'GRIB_LaDInDegrees':required('LatD'),
   'GRIB_Latin1InDegrees':required('Latin1'),'GRIB_Latin2InDegrees':required('Latin2'),
   'GRIB_longitudeOfFirstGridPointInDegrees':lon,
   'GRIB_latitudeOfFirstGridPointInDegrees':lat}
 if 'lat-lon' in text.lower() or 'latlon' in text.lower() or 'latitude-longitude' in text.lower():
  # Only accept regular geographic grids with explicit endpoints; do not
  # interpret a reduced/rotated/staggered grid as regular lat-lon.
  if any(bad in text.lower() for bad in ('rotated','reduced','gaussian')):
   raise ValueError('Unsupported specialized native geographic grid')
  lon1=_grid_number(text,'lon1');lat1=_grid_number(text,'lat1')
  lon2=_grid_number(text,'lon2');lat2=_grid_number(text,'lat2')
  if any(v is None for v in (lon1,lat1,lon2,lat2)):
   raise ValueError('Geographic GRIB lacks explicit native endpoints: '+text[:300])
  return {'GRIB_gridType':'regular_ll','GRIB_Nx':nx,'GRIB_Ny':ny,
   'GRIB_DxInDegrees':(lon2-lon1)/(nx-1), 'GRIB_DyInDegrees':(lat2-lat1)/(ny-1),
   'GRIB_longitudeOfFirstGridPointInDegrees':lon1,'GRIB_longitudeOfLastGridPointInDegrees':lon2,
   'GRIB_latitudeOfFirstGridPointInDegrees':lat1,'GRIB_latitudeOfLastGridPointInDegrees':lat2}
 raise ValueError('Unsupported native GRIB projection: '+text[:350])

def native_grid(wgrib,source,record=1):
 return native_grid_from_text(run(wgrib,source,'-d',str(record),'-grid'))

def http_bytes(url,limit=200_000_000,range_header=None,timeout=75):
 req=urllib.request.Request(url,headers={
  'User-Agent':'OMD-EVU-NBM-NDFD/1.0 (science comparison)',
  **({'Range':range_header} if range_header else {})})
 with urllib.request.urlopen(req,timeout=timeout) as resp:
  if range_header and resp.status!=206:
   raise RuntimeError('Server ignored HTTP range for '+url)
  content_len=resp.headers.get('Content-Length')
  if content_len and int(content_len)>limit:raise ValueError('Download over size limit: '+url)
  buf=resp.read(limit+1)
  if len(buf)>limit:raise ValueError('Download over size limit: '+url)
  return buf,dict(resp.headers)

def run(wgrib,*args):
 env=dict(os.environ,OMP_NUM_THREADS='1',OMP_THREAD_LIMIT='1')
 cp=subprocess.run([wgrib]+[str(a) for a in args],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
                   universal_newlines=True)
 if cp.returncode:raise RuntimeError('wgrib2 failed: '+cp.stderr[-750:])
 return cp.stdout

def nbm_url(slot,hour,base=NBM_BASE):
 d,cc=cycle_parts(slot)
 return '%s/blend.%s/%s/core/blend.t%sz.core.f%03d.co.grib2'%(base.rstrip('/'),d,cc,cc,hour)

def idx_rows(text):
 rows=[]
 for line in text.splitlines():
  m=re.match(r'^(\d+):(\d+):(.+)',line)
  if m:rows.append({'number':int(m.group(1)),'offset':int(m.group(2)),'text':m.group(3)})
 for index,row in enumerate(rows[:-1]):row['end']=rows[index+1]['offset']-1
 return rows

def accumulation_window(text):
 """Return (start, end, duration) for an *actual* GRIB accumulation.

 wgrib2 expresses an hour-long period ending at F006 as `5-6 hour acc
 fcst`.  The former parser took the number after the dash as the duration,
 and incorrectly treated that hour as a 6-hour accumulation.  A plain
 `6 hour acc fcst` is a six-hour duration with no explicit bounds.

 Never infer a period from the forecast valid hour, a probability/average,
 a rate, or a malformed/inverted interval.
 """
 s=' '.join(text.lower().split())
 # Do not treat a forecast interval printed inside an unrelated statistic
 # as an accumulation product. Keep the matching window narrowly scoped.
 if not re.search(r'\bacc(?:um(?:ulation|ulated)?)?\b',s):return None
 # NDFD GRIB2 files with minute-precision reference times express the SAME
 # six-hour statistic as `210 min-(210 min+6 hour) acc fcst`. The leading
 # minute offset is NOT the accumulation duration and the second offset
 # must be identical. The `-vt` inventory supplies the true ending UTC time;
 # never reinterpret the offsets as whole forecast hours.
 minute_offset=re.search(
  r'(?<![\w.])(\d+)\s*min(?:ute)?s?\s*[-\u2013\u2014]\s*\(\s*(\d+)\s*min(?:ute)?s?\s*\+\s*(\d+)\s*(?:hours?|hrs?|h)\s*\)\s*acc(?:um(?:ulation|ulated)?)?\b',s)
 if minute_offset:
  start,second,duration=map(int,minute_offset.groups())
  return (None,None,duration) if start==second and duration>0 else None
 # A malformed minute-based expression must not accidentally match an
 # embedded bare `6 hour acc` and be accepted under a different meaning.
 if re.search(r'\bmin(?:ute)?s?\s*[-\u2013\u2014]\s*\(',s):return None
 ranged=re.search(r'(?<![\w.])(\d+)\s*[-\u2013\u2014]\s*(\d+)\s*(?:hours?|hrs?|h)\s+acc(?:um(?:ulation|ulated)?)?\b',s)
 if ranged:
  start,end=map(int,ranged.groups())
  return (start,end,end-start) if end>start else None
 single=re.search(r'(?<![\w.\-])(\d+)\s*(?:hours?|hrs?|h)\s+acc(?:um(?:ulation|ulated)?)?\b',s)
 if single:
  span=int(single.group(1))
  return (None,None,span) if span>0 else None
 return None

def accumulation_hours(text):
 window=accumulation_window(text)
 return window[2] if window is not None else None

def record_matches_interval(text,key,forecast_hour=None):
 period=ACCUM_INTERVALS.get(key)
 if period is None:return True
 window=accumulation_window(text)
 if window is None or window[2]!=period:return False
 # NBM source files correspond to an exact forecast lead. If the
 # index explicitly says 5-6h, it must not be selected from F024.
 if forecast_hour is not None and window[1] is not None and window[1]!=forecast_hour:
  return False
 return True

def nbm_field_record(rows,key,forecast_hour=None):
 spec=FIELDS[key];shorts=ALIASES.get(key,(spec[0],))
 for row in rows:
  parts=row['text'].split(':')
  if len(parts)<3:continue
  if parts[1].upper() not in shorts:continue
  level=' '.join(parts[2].strip().lower().split())
  expected=spec[1].lower()
  # NBM's general sky cover is TCDC:surface. TCDC:reserved and
  # TCDC:high cloud layer are distinct aviation/cloud products, NOT the
  # all-sky percentage. The old 'entire atmosphere' filter missed sky.
  # Exact level equality also prevents selecting 12-m TMP as 2-m TMP.
  if level!=expected and not (key=='gust' and level=='10 m above ground') and not (key=='ceil' and level in ('cloud base','cloud ceiling')):continue
  # Require exact accumulation intervals. The same APCP/ASNOW/ICEAC
  # parameter can describe incompatible time windows.
  if not record_matches_interval(':'.join(parts[3:]),key,forecast_hour):continue
  # Do not accept derived probability/percentile/stddev records or periods.
  tail=':'.join(parts[3:]).lower()
  if any(s in tail for s in ('prob','percentile','ens std','spread','max fcst','min fcst')) or re.search(r'\b\d+(?:\.\d+)?\s*%\s*level\b',tail):continue
  return row
 return None

def source_message(slot,hour,key,cache,wgrib,base=NBM_BASE):
 url=nbm_url(slot,hour,base)
 date,cycle=cycle_parts(slot)
 local=wcoss2_local.nbm(date,cycle,hour)
 local_size=None
 if local is not None:
  # Inventory each source GRIB only ONCE per hour per invocation. A file
  # replaced while the cycle is being published receives a different key.
  stat=local.stat()
  local_size=stat.st_size
  local_index=Path(cache)/('nbm_local_%s_f%03d_%d_%d.idx'%(
     slot.strftime('%Y%m%d%H'),hour,stat.st_size,stat.st_mtime_ns))
  if local_index.is_file():
   index=local_index.read_text()
  else:
   index,local_size=wcoss2_local.stable_index(local,wgrib)
   local_index.write_text(index)
 else:
  index_file=Path(cache)/('nbm_%s_f%03d.idx'%(slot.strftime('%Y%m%d%H'),hour))
  if index_file.is_file():index=index_file.read_bytes()
  else:
   try:index,_=http_bytes(url+'.idx',limit=3_000_000)
   except (urllib.error.HTTPError,urllib.error.URLError,TimeoutError) as exc:
    LOG.info('NBM source index unavailable F%03d: %s (%s)',hour,url+'.idx',exc)
    index=b''
   index_file.write_bytes(index)
 if not index:return None
 rows=idx_rows(index.decode('utf-8','replace') if isinstance(index,bytes) else index)
 if not rows:
  LOG.warning('NBM index empty/unparseable for F%03d: %s.idx',hour,url)
 rec=nbm_field_record(rows,key,hour)
 if not rec:return None
 start=rec['offset'];end=rec.get('end')
 if end is None:
  if local_size is not None:
   end=local_size-1
  else:
   # Last remote index record; bound by a validated HEAD size.
   req=urllib.request.Request(url,method='HEAD')
   try:
    with urllib.request.urlopen(req,timeout=25) as r:end=int(r.headers['Content-Length'])-1
   except Exception:return None
 if end<start or end-start>80_000_000:raise ValueError('Invalid NBM GRIB record range')
 output=Path(cache)/('nbm_%s_f%03d_%s.grb2'%(slot.strftime('%Y%m%d%H'),hour,key))
 if not output.is_file():
  if local is not None:
   wcoss2_local.selected_ranges(local,[{'record':{
     'msg':rec['number'],'offset':start,'end':end}}],output)
   with output.open('rb') as f:
    if f.read(4)!=b'GRIB':raise ValueError('Local NBM selected record is not GRIB2')
  else:
   chunk,_=http_bytes(url,limit=end-start+1,range_header='bytes=%d-%d'%(start,end))
   if len(chunk)!=end-start+1 or not chunk.startswith(b'GRIB'):
    raise ValueError('Incomplete NBM GRIB2 byte-range response')
   output.write_bytes(chunk)
 return output

def extract_nbm_valid_time(wgrib,path):
 result=run(wgrib,path,'-vt')
 m=re.search(r'vt=(\d{10})',result)
 return dt.datetime.strptime(m.group(1),'%Y%m%d%H').replace(tzinfo=UTC) if m else None

def decode_native_grid(wgrib,source,target_dir,grib_record=1):
 """Decode source-resolution field and return (bytes, native spatial metadata)."""
 target_dir=Path(target_dir)
 ieee=target_dir/'field.ieee'
 if ieee.exists():ieee.unlink()
 metadata=native_grid(wgrib,source,grib_record)
 nx,ny=metadata['GRIB_Nx'],metadata['GRIB_Ny']
 run(wgrib,source,'-d',str(grib_record),'-no_header','-order','we:sn',
     '-little_endian','-ieee',ieee)
 data=ieee.read_bytes()
 if len(data)!=nx*ny*4:
  raise ValueError('Native field %d bytes, grid expects %d'%(len(data),nx*ny*4))
 return data,metadata

def core_module():
 import multi_model_to_zarr_wcoss2 as shared
 return shared.core

def pack_floats(values):
 a=array('f',values)
 if sys.byteorder!='little':a.byteswap()
 return a.tobytes()

def extend_time_axis(store,slot,core,old_length,new_length):
 """Preserve all existing chunks when expanding an older 181-step NBM store.

 Zarr v2 time-axis arrays have one time chunk; field arrays have 1-hour chunks.
 Refuse unfamiliar chunk layouts rather than silently invalidate stored data.
 Metadata writes are atomic, and the two coordinate chunks are regenerated.
 """
 if old_length==new_length:return
 if not (1<=old_length<new_length):
  raise ValueError('Unsupported existing NBM/NDFD time length %s'%old_length)
 updates=[]
 for folder in sorted(store.iterdir()):
  if not folder.is_dir() or not (folder/'.zarray').is_file():continue
  metadata=json.loads((folder/'.zarray').read_text())
  shape=metadata.get('shape',[]);chunks=metadata.get('chunks',[])
  if not shape or shape[0]!=old_length:
   if shape and shape[0]==new_length:continue
   raise ValueError('Incompatible Zarr time dimension: '+str(folder))
  if folder.name in ('forecast_hour','valid_time'):
   if len(shape)!=1 or chunks!=[old_length]:
    raise ValueError('Incompatible Zarr coordinate chunks: '+str(folder))
   metadata['chunks']=[new_length]
  elif len(shape)!=3 or chunks[0]!=1:
   raise ValueError('Incompatible Zarr field time chunks: '+str(folder))
  metadata['shape']=[new_length]+shape[1:]
  updates.append((folder,metadata))
 for folder,metadata in updates:
  if folder.name=='forecast_hour':
   raw=core.pack_int16_le(range(new_length))
   core.write_compressed_chunk(folder/'0',raw,4)
  elif folder.name=='valid_time':
   raw=core.pack_int64_le(int((slot+dt.timedelta(hours=h)).timestamp()) for h in range(new_length))
   core.write_compressed_chunk(folder/'0',raw,4)
  atomic_json(folder/'.zarray',metadata)
 attrs=json.loads((store/'.zattrs').read_text())
 attrs['dimensions']['valid_time']=new_length
 atomic_json(store/'.zattrs',attrs)
 LOG.info('Extended %s time axis F%03d -> F%03d; preserved forecast chunks',store.name,old_length-1,new_length-1)


def initialize_store(root,source,slot,snapshot=None,native=None):
 core=core_module()
 store=store_path(root,source,slot)
 store.mkdir(parents=True,exist_ok=True)
 previous=json.loads((store/'.zattrs').read_text()) if (store/'.zattrs').is_file() else None
 if native is None:
  if previous is None:raise ValueError('Native grid needed to create new '+source+' store')
  native=previous['native_grid_metadata']
 nx,ny=native['GRIB_Nx'],native['GRIB_Ny']
 attrs={'model':'National Blend of Models' if source=='nbm' else 'NDFD retained snapshot',
  'model_id':source,'domain':'CONUS','init_time':iso(slot),
  'comparison_reference_cycle':iso(slot),
  'source':'NBM core operational GRIB2' if source=='nbm' else 'NDFD continuously updated forecasts captured four times daily',
  'source_acquired_utc':snapshot.get('acquired_utc') if snapshot else None,
  'ndfd_is_model_cycle':False if source=='ndfd' else None,
  'grid_order':'WE:SN','regridded':False,'native_grid':True,
  'native_grid_metadata':native,'dimensions':{'valid_time':HORIZON+1,'y':ny,'x':nx},**native}
 if previous is not None:
  for key in ('init_time','model_id','native_grid_metadata'):
   if previous.get(key)!=attrs.get(key):
    raise ValueError('Existing store has incompatible native grid or source metadata; '+
                     'do not mix the old 0.05-degree store with native data: '+key)
  if source=='ndfd' and previous.get('source_acquired_utc')!=attrs['source_acquired_utc']:
   raise ValueError('Refusing to mix NDFD snapshots from different acquisition times')
  old_length=int(previous.get('dimensions',{}).get('valid_time',HORIZON+1))
  if old_length!=HORIZON+1:
   extend_time_axis(store,slot,core,old_length,HORIZON+1)
 else:
  core.json_write(store/'.zgroup',{'zarr_format':2})
  core.json_write(store/'.zattrs',attrs)
 n=HORIZON+1;compression=4
 for key,typ,seq,units in (
  ('forecast_hour','<i2',core.pack_int16_le(range(n)),'hours'),
  ('valid_time','<i8',core.pack_int64_le(int((slot+dt.timedelta(hours=h)).timestamp()) for h in range(n)),'seconds since 1970-01-01')):
  core.ensure_array(store,key,(n,),(n,),typ,None,{'_ARRAY_DIMENSIONS':['valid_time'],'units':units},compression)
  if not (store/key/'0').is_file():core.write_compressed_chunk(store/key/'0',seq,compression)
 return store

def commit_field(store,key,hour,raw):
 core=core_module();spec=FIELDS[key];native=json.loads((store/'.zattrs').read_text())['native_grid_metadata']
 nx,ny=native['GRIB_Nx'],native['GRIB_Ny']
 if len(raw)!=4*nx*ny:raise ValueError('Native field bytes do not match this store grid')
 attrs={'_ARRAY_DIMENSIONS':['valid_time','y','x'],'units':spec[3],
        'long_name':spec[4],'spatial_processing':'native GRIB grid; no geographic interpolation'}
 if key in ACCUM_INTERVALS:
  # The value is already the native GRIB accumulation over precisely this
  # interval. Clients must not subtract an earlier forecast-hour chunk.
  attrs.update({'accumulation_semantics':'native_interval',
                'accumulation_period_hours':ACCUM_INTERVALS[key],
                'accumulation_end':'forecast_valid_time'})
 if key=='ceil':
  attrs.update({'height_reference':'AGL','GRIB_shortName':'CEIL',
                'GRIB_parameter':'0-6-13',
                'source_provenance':'Native GRIB2 ceiling parameter CEIL (not HGT geopotential height)'})
 core.ensure_array(store,key,(HORIZON+1,ny,nx),(1,ny,nx),'<f4','NaN',attrs,4)
 core.write_compressed_chunk(store/key/('%d.0.0'%hour),raw,4)

def derive_native_ptype(store,hour):
 """Infer NBM categorical precip type from four same-hour native flags.

 No wx-code strings, ensemble probabilities or different valid times are
 substituted. GRIB records must be categorical deterministic 0/1 flags.
 """
 store=Path(store)
 target=store/'ptype'/('%d.0.0'%hour)
 if target.is_file():return
 flags=('crain','csnow','cfrzr','cicep')
 inputs={key:store/key/('%d.0.0'%hour) for key in flags}
 if not all(path.is_file() for path in inputs.values()):return
 from aviation_fields import ptype_from_native_bytes
 decoded={key:zlib.decompress(path.read_bytes()) for key,path in inputs.items()}
 result=ptype_from_native_bytes(decoded)
 if sys.byteorder!='little':result.byteswap()
 native=json.loads((store/'.zattrs').read_text())['native_grid_metadata']
 if len(result)!=native['GRIB_Nx']*native['GRIB_Ny']:
  raise ValueError('Categorical PType grid shape mismatch')
 commit_field(store,'ptype',hour,result.tobytes())
 attrs_path=store/'ptype'/'.zattrs'
 attrs=json.loads(attrs_path.read_text())
 attrs['provenance']='Derived from co-valid native categorical CRAIN/CSNOW/CFRZR/CICEP flags'
 atomic_json(attrs_path,attrs)

# NBM v5 core native PTYPE supplies four conditional categorical events
# encoded with GRIB2 Code Table 4.201, NOT a deterministic PTYPE field.
# This optional derived display guidance selects the most probable class
# where the *same valid hour* native one-hour QPF is positive. It is not an
# operational NBM deterministic PTYPE forecast and is labeled accordingly.
NBM_NATIVE_PTYPE_BINS={
 (1,):1,       # WMO 1 rain -> viewer code 1 rain
 (3,):3,       # WMO 3 freezing rain -> viewer code 3
 (5,6):2,      # WMO 5 snow / 6 wet snow -> viewer code 2
 (8,):4,       # WMO 8 ice pellets -> viewer code 4
}

def derive_nbm_most_likely_ptype(store,output,slot,max_new_hours=4):
 """Read only native same-cycle NBM probabilities, write only NBM ptype.

 Respect forecast initialization, geolocation, QPF valid hour, and *all*
 four native categorical bins. Zero QPF => no precipitation, missing
 values/tied probabilities => unknown. Never invent an unavailable event.
 This runs in the deterministic NBM lane, not the probability cron lane.
 """
 store=Path(store)
 if not (store/'.zattrs').is_file():return 0
 probability=store_path(output,'nbm_prob',slot)
 attrs_file=probability/'.zattrs'
 if not attrs_file.is_file():return 0
 try:
  original=json.loads((store/'.zattrs').read_text())
  probabilistic=json.loads(attrs_file.read_text())
 except (OSError,ValueError) as exc:
  LOG.warning('NBM derived PTYPE metadata not ready: %s',exc)
  return 0
 if (original.get('init_time')!=probabilistic.get('init_time') or
     original.get('native_grid_metadata')!=probabilistic.get('native_grid_metadata') or
     not original.get('native_grid') or not probabilistic.get('native_grid')):
  LOG.warning('NBM PTYPE probability/native deterministic grid or initialization mismatch; withholding derived PTYPE')
  return 0
 count=int(original['GRIB_Nx'])*int(original['GRIB_Ny'])
 candidates={}
 for folder in probability.iterdir():
  if not folder.is_dir() or not (folder/'.zattrs').is_file():continue
  try:md=json.loads((folder/'.zattrs').read_text())
  except (OSError,ValueError):continue
  if md.get('base_field')!='ptype' or md.get('source_product')!='prob' or md.get('neighborhood_probability'):continue
  codes=tuple(md.get('native_category_codes') or [])
  if codes not in NBM_NATIVE_PTYPE_BINS:continue
  if (md.get('operator')!='between' or md.get('lower_operator')!='>=' or
      md.get('upper_operator')!='<' or md.get('accumulation_hours')!=0):continue
  try:arr=json.loads((folder/'.zarray').read_text())
  except (OSError,ValueError):continue
  if arr.get('shape',[None,None,None])[1:]!=[original['GRIB_Ny'],original['GRIB_Nx']]:continue
  if codes in candidates:
   LOG.warning('Duplicate NBM native PTYPE probability %s; withholding derived PTYPE',codes)
   return 0
  candidates[codes]=folder
 if set(candidates)!=set(NBM_NATIVE_PTYPE_BINS):return 0
 qpf=store/'apcp1h'
 if not (qpf/'.zattrs').is_file():return 0
 qpf_attrs=json.loads((qpf/'.zattrs').read_text())
 if (qpf_attrs.get('accumulation_period_hours')!=1 or
     qpf_attrs.get('units')!='kg m-2'):return 0
 # Keep CPU utilization bounded; operate on available early times first.
 # A fixed four-hour budget provides eventual extended-range coverage.
 created=0
 for h in nbm_hours_for_field('apcp1h',slot.hour):
  if created>=max_new_hours:break
  out=store/'ptype'/('%d.0.0'%h)
  if out.is_file():continue
  q=qpf/('%d.0.0'%h)
  chunks=[candidates[c]/('%d.0.0'%h) for c in NBM_NATIVE_PTYPE_BINS]
  if not q.is_file() or not all(p.is_file() for p in chunks):continue
  try:
   # The operational native Lambert grid has millions of cells. Use
   # bounded vectorized math rather than tens of millions of Python loops.
   # NumPy is present in the NBM operational Python environment; if absent,
   # withhold derived PTYPE instead of delaying newest-cycle conversion.
   try:
    import numpy as np
   except ImportError:
    LOG.warning('NBM derived PTYPE unavailable: numpy not installed in this environment')
    return created
   qvals=np.frombuffer(zlib.decompress(q.read_bytes()),dtype='<f4')
   probabilities=np.stack([np.frombuffer(zlib.decompress(p.read_bytes()),dtype='<f4')
                           for p in chunks])
   if qvals.size!=count or probabilities.shape!=(4,count):
    raise ValueError('Native probability or QPF chunk has inconsistent grid size')
   valid_q=np.isfinite(qvals)&(qvals>=0)&(qvals<1.e9)
   valid_probs=np.all(np.isfinite(probabilities)&(probabilities>=0)&
                      (probabilities<=100.25),axis=0)
   from ptype_probability import dominant_type
   # Reorder native NBM GRIB2 4.201 bins as rain/snow/freezing rain/sleet.
   # Identically highest positive probabilities produce the Mixed category.
   values=dominant_type(probabilities[0],probabilities[2],
                        probabilities[1],probabilities[3],qpf=qvals).astype('<f4')
   values[~valid_probs]=np.nan
   commit_field(store,'ptype',h,values.tobytes())
   fields=store/'ptype'/'.zattrs'
   a=json.loads(fields.read_text())
   a.update({'long_name':'Most likely NBM precipitation type (derived from native probabilities)',
      'provenance':'Derived from four co-valid native NBM GRIB2 4.201 PTYPE probability bins and positive native one-hour QPF',
      'derived_method':'highest native PTYPE category probability, equal positive maxima Mixed; dry where native one-hour QPF is zero; incomplete inputs unknown',
      'derived_from_probability':True,'not_native_deterministic_ptype':True})
   atomic_json(fields,a)
   created+=1
  except (OSError,ValueError,zlib.error,KeyError,IndexError) as exc:
   LOG.warning('NBM derived PTYPE F%03d deferred: %s',h,exc)
 if created:LOG.info('NBM derived most-likely PTYPE committed for %d forecast hours',created)
 return created

def _read_native_chunk(path,count):
 values=array('f');values.frombytes(zlib.decompress(Path(path).read_bytes()))
 if sys.byteorder!='little':values.byteswap()
 if len(values)!=count:raise ValueError('Wrong accumulation chunk size '+str(path))
 return values


def derive_exact_interval_accums(store):
 """Produce 3/6/12/24/48/72-h QPF, snowfall, and ice windows from exact coverage.

 Each component is an actual published native period or a previously certified
 contiguous sum. Never subtract run totals, overlap windows, invent zeros or
 interpolate a missing hour. The end lead may be offset from initialization.
 """
 store=Path(store)
 attrs_file=store/'.zattrs'
 if not attrs_file.is_file():return 0
 store_attrs=json.loads(attrs_file.read_text())
 native=store_attrs['native_grid_metadata']
 cycle_hour=dt.datetime.fromisoformat(store_attrs['init_time'].replace('Z','+00:00')).hour
 count=native['GRIB_Nx']*native['GRIB_Ny'];made=0
 for family,period_keys in INTERVAL_FAMILIES.items():
  # Restrict composite endpoints to actual issued end hours. Scanning every
  # possible Zarr chunk at each field commit would dominate I/O latency.
  for duration,target in sorted(period_keys.items()):
   if duration==1:continue
   base_sources=[(span,key) for span,key in period_keys.items() if span<duration]
   if not base_sources:continue
   endpoints=set()
   for span,key in base_sources:
    for path in (store/key).glob('*.0.0'):
     try:endpoints.add(int(path.name.split('.')[0]))
     except ValueError:pass
   # Published period endpoints follow UTC valid-time boundaries, not
   # arbitrary rolling windows. This avoids expensive unrequested daily
   # composites and respects 01/07/13/19Z initialization offsets.
   cadence=min(duration,24)
   for end in sorted(h for h in endpoints if 1<=h<=HORIZON and (cycle_hour+h)%cadence==0):
    if (store/target/('%d.0.0'%end)).is_file():continue
    start=end-duration
    if start< -HORIZON:continue
    memo={}
    def route(position):
     if position==start:return ()
     if position<start:return None
     if position in memo:return memo[position]
     for span,key in sorted(base_sources,reverse=True):
      if position-span<start:continue
      path=store/key/('%d.0.0'%position)
      if not path.is_file():continue
      prev=route(position-span)
      if prev is not None:
       memo[position]=prev+((span,key,position,path),)
       return memo[position]
     memo[position]=None
     return None
    segments=route(end)
    if not segments or sum(row[0] for row in segments)!=duration:continue
    total=None
    for _span,_key,_h,path in segments:
     values=_read_native_chunk(path,count)
     if total is None:total=values
     else:total=array('f',(a+b if math.isfinite(a) and math.isfinite(b) else float('nan')
                           for a,b in zip(total,values)))
    if total is None:continue
    if sys.byteorder!='little':total.byteswap()
    commit_field(store,target,end,total.tobytes())
    attr=store/target/'.zattrs';metadata=json.loads(attr.read_text())
    metadata.update({'accumulation_semantics':'contiguous_exact_intervals',
      'accumulation_start_forecast_hour':start,
      'accumulation_end_forecast_hour':end,
      'provenance':'Sum of exact, nonoverlapping native GRIB accumulation windows; no missing intervals filled'})
    # Per-variable start/end vary with each chunk; preserve only per-chunk
    # semantics as metadata rather than a misleading fixed end hour.
    metadata.pop('accumulation_end_forecast_hour',None)
    metadata.pop('accumulation_start_forecast_hour',None)
    atomic_json(attr,metadata)
    made+=1
 if made:LOG.info('Derived %d exact NBM/NDFD 3/6/12/24/48/72-hour accumulation chunks',made)
 return made


def derive_running_accums(store):
 """Incrementally sum ONLY contiguous nonoverlapping native GRIB intervals.

 An interval ending at Fh may contribute only after the F(h-span)
 accumulated result exists. Never blend 1/6/24/72-hour windows that overlap,
 infer missing hours as zero, or interpolate. Gaps remain unpublished.
 This intentionally derives exact run-since-NBM-reference totals; for NDFD,
 whose source snapshot is two hours later, totals may legitimately be sparse.
 """
 store=Path(store)
 attrs_path=store/'.zattrs'
 if not attrs_path.is_file():return
 native=json.loads(attrs_path.read_text())['native_grid_metadata']
 nx,ny=native['GRIB_Nx'],native['GRIB_Ny'];count=nx*ny
 core=core_module()
 source=json.loads(attrs_path.read_text()).get('model_id','nbm')
 for target,inputs in DERIVED_ACCUMS.items():
  directory=store/target
  existing=directory/'.zattrs'
  previous_attrs=json.loads(existing.read_text()) if existing.is_file() else {}
  first_starts=[h-ACCUM_INTERVALS[key]
    for key in inputs for path in (store/key).glob('*.0.0')
    for h in (int(path.name.split('.')[0]),) if h>=1]
  if source=='ndfd':
   # A continuous NDFD snapshot has NO model initialization: anchor totals
   # to the first complete forecast interval rather than falsifying an NBM
   # cycle-total running from F000. Persist the anchor across later passes.
   anchor=int(previous_attrs.get('accumulation_start_forecast_hour',
                                 min(first_starts) if first_starts else 0))
  else:anchor=0
  for h in range(1,HORIZON+1):
   dest=directory/('%d.0.0'%h)
   if dest.is_file():continue
   available=[]
   for key in inputs:
    span=ACCUM_INTERVALS[key]
    chunk=store/key/('%d.0.0'%h)
    if not chunk.is_file() or h-span<anchor:continue
    prior=directory/('%d.0.0'%(h-span))
    if h-span==anchor or prior.is_file():available.append((span,chunk,prior))
   if not available:continue
   # Prefer shortest native interval, which minimizes overlap risk and
   # prioritizes contiguous hourly totals; longer intervals are valid when
   # they begin at the end of the previous published accumulation.
   span,interval_chunk,prior=min(available,key=lambda item:item[0])
   raw=array('f');raw.frombytes(zlib.decompress(interval_chunk.read_bytes()))
   if sys.byteorder!='little':raw.byteswap()
   if len(raw)!=count:raise ValueError('Native accumulation shape mismatch '+str(interval_chunk))
   if h-span!=anchor:
    previous=array('f');previous.frombytes(zlib.decompress(prior.read_bytes()))
    if sys.byteorder!='little':previous.byteswap()
    if len(previous)!=count:raise ValueError('Accumulation history shape mismatch '+str(prior))
    result=array('f',(a+b if math.isfinite(a) and math.isfinite(b) else float('nan')
                      for a,b in zip(previous,raw)))
   else:result=raw
   if sys.byteorder!='little':result.byteswap()
   core.ensure_array(store,target,(HORIZON+1,ny,nx),(1,ny,nx),'<f4','NaN',
    {'_ARRAY_DIMENSIONS':['valid_time','y','x'],
     'units':'kg m-2' if target=='apcp' else 'm',
     'long_name':'Accumulated precipitation' if target=='apcp' else 'Accumulated snowfall',
     'accumulation_reference':'NBM model reference time' if source=='nbm' else 'First complete NDFD forecast accumulation interval boundary',
     'accumulation_start_forecast_hour':anchor,
     'accumulation_semantics':'cycle_total' if source=='nbm' else 'snapshot_interval_total',
     'provenance':'Sum of contiguous nonoverlapping native GRIB accumulation windows; no gap filling'},4)
   core.write_compressed_chunk(dest,result.tobytes(),4)

def derive_wind_components(store,hour):
 """Derive native-grid earth-relative U/V only with matching speed/direction."""
 components=('u10','v10')
 if all((store/name/('%d.0.0'%hour)).exists() for name in components):return
 speed=store/'wspd10'/('%d.0.0'%hour)
 direction=store/'wdir10'/('%d.0.0'%hour)
 if not speed.is_file() or not direction.is_file():return
 metadata=json.loads((store/'.zattrs').read_text())['native_grid_metadata']
 nx,ny=metadata['GRIB_Nx'],metadata['GRIB_Ny']
 s=array('f');d=array('f')
 s.frombytes(zlib.decompress(speed.read_bytes()))
 d.frombytes(zlib.decompress(direction.read_bytes()))
 if sys.byteorder!='little':s.byteswap();d.byteswap()
 if len(s)!=nx*ny or len(d)!=nx*ny:raise ValueError('Wind source dimensions inconsistent')
 u=array('f');v=array('f')
 for sp,az in zip(s,d):
  if math.isfinite(sp) and math.isfinite(az) and 0<=sp<250 and 0<=az<=360:
   rad=math.radians(az)
   u.append(-sp*math.sin(rad));v.append(-sp*math.cos(rad))
  else:u.append(float('nan'));v.append(float('nan'))
 if sys.byteorder!='little':u.byteswap();v.byteswap()
 core=core_module()
 for name,data in zip(components,(u,v)):
  core.ensure_array(store,name,(HORIZON+1,ny,nx),(1,ny,nx),'<f4','NaN',
   {'_ARRAY_DIMENSIONS':['valid_time','y','x'],'units':'m s-1',
    'long_name':'Earth-relative 10-m '+name[0].upper()+' wind',
    'provenance':'Derived from same-hour native-grid WIND and WDIR'},4)
  core.write_compressed_chunk(store/name/('%d.0.0'%hour),data.tobytes(),4)

def derive_flight_category(store,hour):
 """Category codes 0=VLIFR,1=LIFR,2=IFR,3=MVFR,4=VFR; missing->NaN.

 Each valid input restricts the category independently. This is NOT a signed
 difference field and no nonexistent ceiling or visibility is inferred.
 """
 visibility=store/'vis'/('%d.0.0'%hour)
 ceiling=store/'ceil'/('%d.0.0'%hour)
 target=store/'flightcat'/('%d.0.0'%hour)
 if target.is_file() or not (visibility.is_file() and ceiling.is_file()):return
 metadata=json.loads((store/'.zattrs').read_text())['native_grid_metadata']
 count=metadata['GRIB_Nx']*metadata['GRIB_Ny']
 values=[]
 for path in (visibility,ceiling):
  a=array('f');a.frombytes(zlib.decompress(path.read_bytes()))
  if sys.byteorder!='little':a.byteswap()
  if len(a)!=count:raise ValueError('Flight category source shape mismatch')
  values.append(a)
 result=array('f')
 for meters,ceiling_m in zip(*values):
  if not(math.isfinite(meters) and math.isfinite(ceiling_m)) or not (0<=meters<1e7 and 0<=ceiling_m<1e6):
   result.append(float('nan'));continue
  miles=meters/1609.344;feet=ceiling_m*3.280839895
  viscat=0 if miles<.5 else 1 if miles<1 else 2 if miles<3 else 3 if miles<=5 else 4
  ceilcat=0 if feet<200 else 1 if feet<500 else 2 if feet<1000 else 3 if feet<=3000 else 4
  result.append(float(min(viscat,ceilcat)))
 if sys.byteorder!='little':result.byteswap()
 core=core_module()
 core.ensure_array(store,'flightcat',(HORIZON+1,metadata['GRIB_Ny'],metadata['GRIB_Nx']),
  (1,metadata['GRIB_Ny'],metadata['GRIB_Nx']),'<f4','NaN',
  {'_ARRAY_DIMENSIONS':['valid_time','y','x'],'units':'category code',
   'long_name':'Flight category (0 VLIFR, 1 LIFR, 2 IFR, 3 MVFR, 4 VFR)',
   'provenance':'Conservative minimum of collocated native ceiling and visibility'},4)
 core.write_compressed_chunk(target,result.tobytes(),4)

def ndfd_grib2_messages(content):
 """Locate and validate each GRIB2 message in a raw NWSTG NDFD bulletin.

 NDFD *.bin files begin with a WMO flag separator and bulletin headers,
 NOT necessarily with `GRIB`. Keep the original bytes for provenance and
 emit a GRIB-only copy for wgrib2 at decode time. Message lengths are from
 GRIB2 Section 0 (octets 9-16), and Section 8 must end with `7777`.
 """
 found=[]
 cursor=0
 length=len(content)
 while cursor<length:
  start=content.find(b'GRIB',cursor)
  if start<0:break
  if start+20>length:break
  if content[start+7]!=2:
   cursor=start+4
   continue
  size=int.from_bytes(content[start+8:start+16],byteorder='big')
  end=start+size
  if size<20 or end>length or content[end-4:end]!=b'7777':
   cursor=start+4
   continue
  found.append((start,end))
  cursor=end
 return found

def verified_ceiling_inventory(text):
 """Accept only GRIB CEIL records at recognized ceiling level encodings.

 NOAA NDFD GRIB2 ceiling is discipline 0, category 6, parameter 13,
 reported by wgrib2 as ``CEIL:surface`` (fixed surface type 1). NBM
 commonly reports the same parameter as ``CEIL:cloud ceiling``. The
 ``surface`` level describes the NDFD encoding, not a geopotential-height
 reference. Both contain aviation ceiling heights above ground level.
 Never accept HGT at any level or CEIL at an unexpected level.
 """
 lines=[line.strip() for line in text.splitlines() if line.strip()]
 # wgrib2 can print this known source-time warning alongside the inventory.
 # Ignore only that diagnostic, never an unknown record or unmatched field.
 lines=[line for line in lines if not re.match(
  r'^\*\*\s*Warning: reference time includes non-zero minutes/seconds\s*\*\*$',line,re.I)]
 return bool(lines) and all(re.search(
  r'^\d+:\d+:[^:]*:CEIL:(?:surface|cloud ceiling):',line,re.I
 ) for line in lines)


def verify_ceiling_grib(wgrib,clean,record=None):
 args=[wgrib,str(clean)]
 if record is not None:args.extend(['-d',str(record)])
 inventory=run(*(args+['-s']))
 if not verified_ceiling_inventory(inventory):
  raise ValueError('Ceiling GRIB2 record is not verified CEIL at an accepted level (surface/cloud ceiling); refusing to mislabel HGT as AGL')


def backfill_ceiling_reference(store,source,slot,work,wgrib):
 """Repair older ceiling .zattrs only after source identity verification.

 This is metadata-only; original GRIB snapshots, valid hours and Zarr chunks
 remain unchanged. The normal per-file delta publisher propagates the update.
 """
 attrs_path=Path(store)/'ceil'/'.zattrs'
 if not attrs_path.is_file():return False
 attrs=json.loads(attrs_path.read_text())
 if attrs.get('height_reference')=='AGL':return False
 if source=='ndfd':
  snapshot=Path(work)/'nbm_ndfd_snapshots'/slot.strftime('%Y%m%d_%H00')/'ceil_VP.001-003.grb2'
  if not snapshot.is_file():
   LOG.warning('Cannot certify older NDFD ceiling AGL: source snapshot missing %s',snapshot)
   return False
  with tempfile.TemporaryDirectory(prefix='ndfd_ceiling_provenance_') as tmp:
   try:
    clean=ndfd_decode_file(snapshot,tmp)
    verify_ceiling_grib(wgrib,clean)
   except (RuntimeError,ValueError,OSError) as exc:
    LOG.warning('Cannot certify older NDFD ceiling AGL from %s: %s',snapshot,exc)
    return False
 elif source!='nbm':return False
 # NBM ceiling was always sourced through an explicit CEIL-only index match.
 attrs.update({'height_reference':'AGL','GRIB_shortName':'CEIL','GRIB_parameter':'0-6-13',
               'source_provenance':'Verified CEIL:surface (NDFD) or CEIL:cloud ceiling (NBM) GRIB2 parameter; not HGT'})
 atomic_json(attrs_path,attrs)
 LOG.info('Certified %s ceiling height as AGL in %s',source,store)
 return True


def ndfd_decode_file(raw,decode_dir):
 """Generate an ephemeral header-free multi-message GRIB2 for wgrib2.

 The stored NWSTG snapshot remains completely unchanged and hash-verified.
 """
 raw=Path(raw)
 data=raw.read_bytes()
 messages=ndfd_grib2_messages(data)
 if not messages:
  raise ValueError('No complete GRIB2 messages in NDFD snapshot %s; first bytes=%s'%
                   (raw.name,data[:32].hex()))
 target=Path(decode_dir)/(raw.name+'.clean.grb2')
 with target.open('wb') as output:
  for start,end in messages:output.write(data[start:end])
 return target

def snapshot_dir(root,slot):return Path(root)/'nbm_ndfd_snapshots'/slot.strftime('%Y%m%d_%H00')

def acquire_ndfd_snapshot(work,slot,max_megabytes=110,wgrib=None):
 """Download ONE immutable NDFD snapshot for the selected NBM reference slot.

    A missed historical snapshot is not reproducible from the LIVE NDFD feed.
    Reject any attempt to back-label current NDFD as an earlier cycle.
 """
 folder=snapshot_dir(work,slot)
 marker=folder/'snapshot.json'
 if marker.is_file():return json.loads(marker.read_text())
 now=dt.datetime.now(UTC)
 age=(now-slot).total_seconds()/60
 if not NDFD_SNAPSHOT_DELAY_MINUTES<=age<NDFD_SNAPSHOT_DELAY_MINUTES+NDFD_SNAPSHOT_WINDOW_MINUTES:
  LOG.info('No NDFD snapshot: cycle %s needs age %.1f–%.1f min (actual %.1f)',
           iso(slot),NDFD_SNAPSHOT_DELAY_MINUTES,
           NDFD_SNAPSHOT_DELAY_MINUTES+NDFD_SNAPSHOT_WINDOW_MINUTES,age)
  return None
 # Atomic directory with source hashes and transfer timestamps; never overwrite.
 folder.parent.mkdir(parents=True,exist_ok=True)
 stage=Path(tempfile.mkdtemp(prefix='.ndfd_snapshot_',dir=str(folder.parent)))
 sources={};started=iso(dt.datetime.now(UTC))
 try:
  downloaded={}
  # Download unique NDFD publications with bounded parallelism. Source records
  # are continuously refreshed; fetching them one by one could take long
  # enough that F002 had already rolled off by the time later parameters were
  # acquired. Downloads run in short batches to bound both sockets and RSS.
  from concurrent.futures import ThreadPoolExecutor
  unique=[]
  for field in NDFD_FILE:
   for window in NDFD_WINDOWS:
    key=(window,NDFD_FILE[field])
    if key not in unique:unique.append(key)
  for batch_start in range(0,len(unique),4):
   batch=unique[batch_start:batch_start+4]
   with ThreadPoolExecutor(max_workers=4) as pool:
    futures={key:pool.submit(http_bytes,
       '%s/%s/ds.%s.bin'%(NDFD_BASE,key[0],key[1]),
       limit=max_megabytes*1024*1024,timeout=100) for key in batch}
    for window,source_field in batch:
     url='%s/%s/ds.%s.bin'%(NDFD_BASE,window,source_field)
     try:content,headers=futures[(window,source_field)].result()
     except (urllib.error.HTTPError,urllib.error.URLError,TimeoutError) as exc:
      LOG.warning('Unavailable NDFD %s %s: %s',source_field,window,exc);continue
     messages=ndfd_grib2_messages(content)
     if not messages:
      LOG.warning('Invalid NDFD bulletin %s %s: size=%d first_bytes=%s url=%s',
                  source_field,window,len(content),content[:32].hex(),url)
      continue
     LOG.info('Validated NDFD %s %s: %d GRIB2 messages, %d download bytes',
              source_field,window,len(messages),len(content))
     # Canonical filename is the first matching field key, with hardlinks
     # for aliases later. All source hashes are from these exact bytes.
     field=next(f for f in NDFD_FILE if NDFD_FILE[f]==source_field)
     dest=stage/('%s_%s.grb2'%(field,window))
     dest.write_bytes(content)
     downloaded[(window,source_field)]=dest.name
     sources[dest.name]={'url':url,'bytes':len(content),'sha256':hashlib.sha256(content).hexdigest(),
                         'last_modified':headers.get('Last-Modified')}
  for field in NDFD_FILE:
   for window in NDFD_WINDOWS:
    source_key=downloaded.get((window,NDFD_FILE[field]))
    if not source_key:continue
    dest=stage/('%s_%s.grb2'%(field,window))
    if dest.name==source_key:continue
    os.link(str(stage/source_key),str(dest))
    sources[dest.name]=dict(sources[source_key])
  if not all(('%s_VP.001-003.grb2'%x) in sources for x in ('t2m','wspd10')):
   raise ValueError('Critical NDFD snapshot fields absent (temperature and wind speed)')
  # A snapshot captured *before* F002 is published must not become immutable.
  # Verify the two essential fields using the GRIB valid time, not a guessed
  # NDFD model initialization. Retry at the next cron poll while the snapshot
  # window remains open. Never relabel an older valid time to F002.
  f002_status={}
  if wgrib:
   with tempfile.TemporaryDirectory(prefix='ndfd_f002_probe_') as probe:
    target=slot+dt.timedelta(hours=2)
    for field in ('t2m','wspd10'):
     raw=stage/('%s_VP.001-003.grb2'%field)
     clean=ndfd_decode_file(raw,probe)
     f002_status[field]=(target in ndfd_records(wgrib,clean,field))
   if not all(f002_status.values()):
    LOG.warning('NDFD snapshot F002 not yet present at age %.1f min; source fields=%s',age,f002_status)
    if age<110:
     shutil.rmtree(stage,ignore_errors=True)
     return None
    LOG.warning('NDFD F002 unavailable near cutoff; retaining truthful later valid times only')
  info={'schema':2,'reference_cycle':iso(slot),'acquired_utc':iso(dt.datetime.now(UTC)),
        'capture_delay_minutes':NDFD_SNAPSHOT_DELAY_MINUTES,
        'acquisition_started_utc':started,'snapshot_is_model_cycle':False,
        'f002_source_check':f002_status,'sources':sources}
  atomic_json(stage/'snapshot.json',info)
  if folder.exists():
   shutil.rmtree(stage)
   return json.loads(marker.read_text())
  os.replace(str(stage),str(folder))
  return info
 except Exception:
  shutil.rmtree(stage,ignore_errors=True)
  raise

def ndfd_records(wgrib,path,key=None):
 """Pair message number with TRUE GRIB valid time. May contain sparse 6-hour grids."""
 inventory=run(wgrib,path,'-vt')
 records={}
 indexed={}
 if key in ACCUM_INTERVALS:
  for row in run(wgrib,path,'-s').splitlines():
   m=re.match(r'^(\d+):\d+:(.*)$',row)
   if m:indexed[int(m.group(1))]=m.group(2)
 for line in inventory.splitlines():
  m=re.match(r'^(\d+):.*\bvt=(\d{10})\b',line)
  if not m:continue
  hour=int(m.group(1));stamp=dt.datetime.strptime(m.group(2),'%Y%m%d%H').replace(tzinfo=UTC)
  if key in ACCUM_INTERVALS and not record_matches_interval(indexed.get(hour,''),key):continue
  # Latest duplicate entry in the same snapshot is not automatically better;
  # choose the first published record deterministically.
  records.setdefault(stamp,hour)
 return records

def prioritize_ndfd_candidates(candidates, maximum):
 """Budget-fair immutable snapshot queue across early and late valid times.

 The first sorted 24/72 pending field-hours can lie entirely before day 3.
 Reserve bounded work for native day-6/7 2-m temperature and dewpoint,
 then fill all remaining slots from the original time-first queue. Only
 actual GRIB-valid records are eligible; no forecast time is invented.
 Existing stored chunks have already been removed from the input list.
 """
 ordered=sorted(candidates,key=lambda row:(row[0],list(NDFD_FILE).index(row[1])))
 if maximum<=0:return []
 if len(ordered)<=maximum:return ordered
 # Reserve no more than one quarter of a pass for each scarce late-time
 # temperature family, keeping at least half the budget on the original
 # earliest-lead progression. A single-field budget still progresses normally.
 reserved=[]; used=set()
 if maximum>=4:
  for key in ('t2m','dpt2m'):
   quota=max(1,maximum//8)
   for item in ordered:
    if len([r for r in reserved if r[1]==key])>=quota:break
    if item[0]>155 and item[1]==key and (item[0],item[1]) not in used:
     reserved.append(item);used.add((item[0],item[1]))
 return (reserved+[item for item in ordered if (item[0],item[1]) not in used])[:maximum]


def process_ndfd(output,work,slot,wgrib,maximum=24):
 """Convert an immutable NDFD snapshot in valid-hour-first order.

 A time-first queue prevents a long 1–7-day temperature series from using
 the full job allowance before the next field's F002–F012 arrives. Files
 are never relabeled to invented forecast leads; every candidate has a GRIB
 valid time equal to slot + lead, and only the NBM nominal cadence is used.
 """
 info=acquire_ndfd_snapshot(work,slot,wgrib=wgrib)
 if not info:return 0
 store=store_path(output,'ndfd',slot)
 if (store/'.zattrs').is_file() and not json.loads((store/'.zattrs').read_text()).get('native_grid'):
  raise ValueError('Legacy 0.05-degree NDFD store present; move it aside before native-grid ingest')
 folder=snapshot_dir(work,slot)
 completed=0; candidates=[]
 with tempfile.TemporaryDirectory(prefix='ndfd_decode_') as temp:
  backfill_ceiling_reference(store,'ndfd',slot,work,wgrib)
  cleaned={}
  for key in NDFD_FILE:
   for window in NDFD_WINDOWS:
    path=folder/('%s_%s.grb2'%(key,window))
    if not path.is_file():continue
    try:
     # Some keys reuse the same bulletin bytes via links. Decoding only once
     # per path avoids needless bulletin stripping; period matching remains
     # key-specific and must be evaluated separately.
     cache_key=(path.stat().st_ino,path.stat().st_size)
     if cache_key not in cleaned:
      clean=ndfd_decode_file(path,temp)
      cleaned[cache_key]=str(clean)
     clean=cleaned[cache_key]
     records=ndfd_records(wgrib,clean,key)
    except (OSError,ValueError,RuntimeError) as exc:
     LOG.warning('NDFD bulletin parse failed %s %s: %s',key,window,exc)
     continue
    for valid,index in records.items():
     delta=(valid-slot).total_seconds()/3600
     # NDFD is a *snapshot* with its own GRIB valid times, not an NBM
     # forecast run. Never discard a real F002 or other NDFD record just
     # because it is not on the NBM nominal core cadence.
     if delta.is_integer() and 1<=delta<=HORIZON:
      hour=int(delta)
      if not (store/key/('%d.0.0'%hour)).is_file():
       candidates.append((hour,key,str(clean),index))
  # A field may occur in both VP windows. First encountered window wins
  # deterministically, as before. No temporal interpolation or backfilling.
  candidates.sort(key=lambda row:(row[0],list(NDFD_FILE).index(row[1])))
  # Multiple day-window files may report the same field/valid time; the
  # first encountered (earliest period) remains authoritative.
  candidates=list({(row[0],row[1]):row for row in reversed(candidates)}.values())
  selected=prioritize_ndfd_candidates(candidates,maximum)
  for hour,key,path,index in selected:
   try:
    if key=='ceil':verify_ceiling_grib(wgrib,path,index)
    raw,metadata=decode_native_grid(wgrib,path,temp,index)
    initialize_store(output,'ndfd',slot,info,metadata)
    commit_field(store,key,hour,raw)
    if key in ('wspd10','wdir10'):derive_wind_components(store,hour)
    if key in ('vis','ceil'):derive_flight_category(store,hour)
    if key in ('ptype','crain','csnow','cfrzr','cicep'):derive_native_ptype(store,hour)
    completed+=1
   except (RuntimeError,ValueError,OSError) as exc:
    LOG.error('NDFD field %s hour %s failed: %s',key,hour,exc)
  if completed:
   derive_exact_interval_accums(store)
   derive_running_accums(store)
  if candidates:
   LOG.info('NDFD pending F%03d–F%03d; selected %d fields through F%03d; late temperature selected=%s; earliest pending per variable=%s; committed=%d budget=%d',
            min(row[0] for row in candidates),max(row[0] for row in candidates),len(selected),
            max((row[0] for row in selected),default=0),
            [row[0] for row in selected if row[1]=='t2m' and row[0]>155],
            {k:min(row[0] for row in candidates if row[1]==k) for k in NDFD_FILE if any(row[1]==k for row in candidates)},
            completed,maximum)
 return completed

def process_nbm(output,work,slot,wgrib,max_hours=6,base=NBM_BASE,retry_minutes=45):
 store=store_path(output,'nbm',slot)
 if (store/'.zattrs').is_file() and not json.loads((store/'.zattrs').read_text()).get('native_grid'):
  raise ValueError('Legacy 0.05-degree NBM store present; move it aside before native-grid ingest')
 completed=0;attempted=0
 # Retry discipline prevents repeated 404/index requests on incomplete cycles,
 # and avoids polling F000 hundreds of times while F180 is available.
 ledger=Path(work)/'nbm_ndfd_retries'/('nbm_'+slot.strftime('%Y%m%d_%H00')+'.json')
 try:history=json.loads(ledger.read_text()) if ledger.is_file() else {}
 except (ValueError,OSError):history={}
 epoch=dt.datetime.now(UTC).timestamp()
 # A permanently absent field (e.g., SKY in some NBM inventories) must
 # never occupy the first six forecast-hour attempts on every 15-min pass.
 # Keep the earliest forecast projections prioritized while rotating the
 # remaining eligible hours across runs, including F057-F180.
 eligible=[]
 # Build a per-field, valid-time-aligned work queue. In particular, do NOT
 # probe full meteorological fields at F051/F054 on 13/19 UTC cycles; those
 # files often contain only 1-hour APCP. Existing Zarr chunks and retry
 # ledger keys remain valid, allowing safe incremental repair of old cycles.
 candidates={}
 for key in FIELDS:
  if key in SYNTHETIC_INTERVAL_FIELDS or key in NBM_NOT_NATIVE:continue
  for hour in nbm_hours_for_field(key,slot.hour):
   candidates.setdefault(hour,[]).append(key)
 for h,keys in sorted(candidates.items()):
  pending=[key for key in keys if not (store/key/('%d.0.0'%h)).is_file() and
           epoch-float(history.get('%03d:%s'%(h,key),0))>=retry_minutes*60]
  if pending:eligible.append((h,pending))
 urgent=[item for item in eligible if item[0]<=12]
 # Round-robin among missing early leads, otherwise a permanently unavailable
 # F001/F002 can starve F003-F012 when retry_min=0 or on repeated polls.
 urgent_cursor=int(history.get('__urgent_cursor_hour',0))
 urgent=[item for item in urgent if item[0]>urgent_cursor]+[item for item in urgent if item[0]<=urgent_cursor]
 rest=[item for item in eligible if item[0]>12]
 cursor=int(history.get('__rotating_cursor_hour',12))
 # Deterministic NBM candidates never exceed F180; NDFD's own
 # GRIB-valid-time snapshot handling remains independent through F264.
 rotated=([item for item in rest if item[0]>cursor]+[item for item in rest if item[0]<=cursor])
 # Exact local WCOSS2 source files are positive availability evidence. If
 # a future extended lead isn't released yet, prioritize existing input
 # rather than spending the entire job budget probing its remote .idx.
 source_cache={}
 def source_ready(hour):
  # Local WCOSS2 lookup may itself probe directory patterns; never repeat a
  # source check for every scheduling tier in this invocation.
  if hour not in source_cache:
   source_cache[hour]=wcoss2_local.nbm(slot.strftime('%Y%m%d'),slot.strftime('%H'),hour) is not None
  return source_cache[hour]
 urgent.sort(key=lambda item:not source_ready(item[0]))
 rotated.sort(key=lambda item:not source_ready(item[0]))
 # Even a very small job budget continues to make forward progress. By
 # design, a majority of slots remain on progressing non-urgent hours.
 if max_hours==1:
  # Preserve the very first new-cycle F003 request; subsequent one-slot
  # invocations alternate so the long-range queue still makes progress.
  one_slot_runs=int(history.get('__single_slot_runs',0))
  urgent_slots=min(len(urgent),1) if one_slot_runs%3==0 else 0
  history['__single_slot_runs']=one_slot_runs+1
 else:
  urgent_slots=min(len(urgent),max(1,max_hours//3))
 # After the 13/19Z extended-cadence repair, F050/F053/F056 fields may be
 # waiting behind dozens of older pending leads in the rotating queue. Reserve
 # at most one quarter of each pass for exact LOCALLY PRESENT >F048 weather
 # hours. Do not reserve slots for speculative remote source hours, and never
 # starve pre-F049 fields, normal rotation, or hourly APCP-only records.
 focus=[]
 if max_hours>=3:
  focus=[item for item in rotated if 49<=item[0]<=180 and
         source_ready(item[0]) and any(key in item[1]
         for key in ('t2m','dpt2m','wspd10','sky'))]
  extended_cursor=int(history.get('__extended_cursor_hour',48))
  focus=[item for item in focus if item[0]>extended_cursor]+[item for item in focus if item[0]<=extended_cursor]
 focus_slots=min(len(focus),max(1,max_hours//4)) if focus else 0
 reserved=focus[:min(focus_slots,max_hours-urgent_slots)]
 # Reserve one F049–F089 probe when no locally confirmed long-cadence
 # weather field was selected. This reaches past the daily range quickly
 # without waiting for every repeatedly missing F013–F048 input.
 if max_hours>=4 and not any(49<=h<90 for h,_ in reserved):
  mid=[item for item in rotated if 49<=item[0]<90]
  mid_cursor=int(history.get('__mid_cursor_hour',48))
  mid=[item for item in mid if item[0]>mid_cursor]+[item for item in mid if item[0]<=mid_cursor]
  if mid and len(reserved)<max_hours-urgent_slots:
   reserved.append(mid[0]);history['__mid_cursor_hour']=mid[0][0]
 # If native local source lookup has not yet seen any F090+ hour, still
 # rotate ONE bounded late probe. This protects long-range progression when
 # missing early records consume recurring retries; it does not displace the
 # newest F001-F012 budget or normal forward rotation.
 if max_hours>=3 and not any(h>=90 for h,_ in reserved):
  late=[item for item in rotated if item[0]>=90]
  late_cursor=int(history.get('__late_cursor_hour',89))
  late=[item for item in late if item[0]>late_cursor]+[item for item in late if item[0]<=late_cursor]
  if late and len(reserved)<max_hours-urgent_slots:
   reserved.append(late[0])
   history['__late_cursor_hour']=late[0][0]
 used={h for h,_ in urgent[:urgent_slots]+reserved}
 selected=(urgent[:urgent_slots]+reserved+
           [item for item in rotated if item[0] not in used])[:max_hours]
 if reserved:history['__extended_cursor_hour']=reserved[-1][0]
 if urgent[:urgent_slots]:history['__urgent_cursor_hour']=urgent[:urgent_slots][-1][0]
 if len(selected)<max_hours:
  used={h for h,_ in selected}
  selected.extend(item for item in urgent[urgent_slots:] if item[0] not in used)
  selected=selected[:max_hours]
 if rotated and selected:
  nonurgent=[h for h,_ in selected if h>12]
  if nonurgent:history['__rotating_cursor_hour']=nonurgent[-1]
 # F003-F012 are rechecked as allowed by the normal retry ledger; extended
 # hours progress independently of chronically missing early source fields.
 with tempfile.TemporaryDirectory(prefix='nbm_core_decode_') as temp:
  backfill_ceiling_reference(store,'nbm',slot,work,wgrib)
  for h,pending in selected:
   attempted+=1
   found=False
   processed_fields=0
   source_seconds=0.0
   conversion_seconds=0.0
   for key in pending:
    history['%03d:%s'%(h,key)]=epoch
    try:
     source_start=dt.datetime.now(UTC).timestamp()
     try:
      source=source_message(slot,h,key,temp,wgrib,base)
     finally:
      source_seconds+=dt.datetime.now(UTC).timestamp()-source_start
     if source is None:continue
     actual=extract_nbm_valid_time(wgrib,source)
     if actual!=slot+dt.timedelta(hours=h):
      LOG.error('NBM valid-time mismatch F%03d %s: %s',h,key,actual);continue
     decode_start=dt.datetime.now(UTC).timestamp()
     try:
      raw,metadata=decode_native_grid(wgrib,source,temp)
      initialize_store(output,'nbm',slot,None,metadata)
      commit_field(store,key,h,raw)
      if key in ('wspd10','wdir10'):derive_wind_components(store,h)
      if key in ('vis','ceil'):derive_flight_category(store,h)
      if key in ('ptype','crain','csnow','cfrzr','cicep'):derive_native_ptype(store,h)
      found=True
      processed_fields+=1
     finally:
      conversion_seconds+=dt.datetime.now(UTC).timestamp()-decode_start
    except (RuntimeError,ValueError,OSError,urllib.error.URLError) as exc:
     LOG.warning('NBM %s F%03d unavailable: %s',key,h,exc)
   if found:completed+=1
   perf_monitor.record_event('nbm_hour_result',cycle=slot.strftime('%Y%m%d%H'),
       forecast_hour=h,requested_fields=len(pending),decoded_fields=processed_fields,
       acquisition_seconds=round(source_seconds,3),
       decode_commit_seconds=round(conversion_seconds,3),
       status='partial' if 0<processed_fields<len(pending) else
              ('complete' if processed_fields==len(pending) else 'unavailable'))
 if completed:
  derive_exact_interval_accums(store)
  derive_running_accums(store)
 # Read-only source inputs; only this locked NBM lane writes derived PTYPE.
 # PTYPE probabilities can arrive *after* deterministic meteorology, so
 # retry the bounded derivation even if no new deterministic fields arrived.
 derive_nbm_most_likely_ptype(store,output,slot)
 atomic_json(ledger,history)
 LOG.info('NBM attempted %d available forecast-hour candidates (F001 onward) and completed/extended %d',attempted,completed)
 if attempted and not completed:
  LOG.warning('No NBM fields decoded; check source .idx HTTP availability, cycle age, and actual GRIB inventory. Next attempt may be delayed by retry ledger: %s',ledger)
 return completed

def catalog_for_source(root,source):
 if source not in ('nbm','ndfd'):raise ValueError('Unsupported NBM/NDFD catalog source: '+str(source))
 entries=[]
 for store in sorted(Path(root).glob(source+'_????????_??00.zarr'),reverse=True):
  # Pre-migration 00/06/12/18 cycles may still be on disk or in old catalogs.
  # Retain them for explicit safe cleanup, but never offer them as valid runs.
  try:
   slot_hour=int(store.name[len(source)+10:len(source)+12])
   if slot_hour not in CYCLES:continue
  except (ValueError,IndexError):continue
  try:
   attrs=json.loads((store/'.zattrs').read_text())
   if attrs.get('native_grid') is not True or not attrs.get('native_grid_metadata'):
    LOG.warning('Ignoring legacy remapped NBM/NDFD store %s; migrate before native-grid publication',store)
    continue
   variables=[]
   for key in list(FIELDS)+['u10','v10','flightcat','apcp','asnow']:
    path=store/key
    if not path.is_dir() or not (path/'.zarray').is_file():continue
    hours=[h for h in HOURS if h<=(NBM_FORECAST_HORIZON if source=='nbm' else HORIZON) and (path/('%d.0.0'%h)).is_file()]
    if not hours:continue
    spec=json.loads((path/'.zarray').read_text())
    variables.append({'name':key,'shape':spec['shape'],'chunks':spec['chunks'],
                      'dtype':spec['dtype'],'compressor':spec['compressor'],
                      'attrs':json.loads((path/'.zattrs').read_text()),'available_hours':hours})
   if variables:
    entries.append({'id':store.stem,'path':store.name,'model':attrs['model'],
       'domain':'CONUS','init_time':attrs['init_time'],'grid':attrs['native_grid_metadata'],
       'variables':variables,'source_acquired_utc':attrs.get('source_acquired_utc'),
       'ndfd_is_model_cycle':attrs.get('ndfd_is_model_cycle')})
  except (OSError,ValueError,KeyError) as exc:LOG.warning('Omitting incomplete store %s: %s',store,exc)
 result={'schema':'rrfs-zarr-viewer-1','generated_utc':iso(dt.datetime.now(UTC)),'datasets':entries}
 atomic_json(Path(root)/('catalog_%s.json'%source),result)
 return result

def commit_catalog(output,work,source,host=None,remote=None):
 # The high-priority and older-cycle lanes can write separate stores at once.
 # Serialize only the final local catalog scan and remote atomic catalog swap.
 import fcntl
 from evu_catalog_commit import publish_model_catalog
 lock=Path(work)/('.nbm_ndfd_%s_catalog.lock'%source)
 lock.parent.mkdir(parents=True,exist_ok=True)
 with lock.open('a+') as stream:
  fcntl.flock(stream,fcntl.LOCK_EX)
  catalog_for_source(output,source)
  if host:publish_model_catalog(Path(output)/('catalog_%s.json'%source),work,host,remote)


def publish(output,work,host,remote,sources=('nbm','ndfd'),slot=None):
 import multi_model_to_zarr_wcoss2 as shared
 shared.validate_publisher(host,remote)
 for source in sources:
  if slot is not None:
   store=store_path(output,source,slot)
   if store.is_dir() and any((store/key).is_dir() for key in FIELDS):
    shared._publish_delta(store,None,Path(work),host,remote)
  else:
   for entry in catalog_for_source(output,source)['datasets']:
    shared._publish_delta(Path(output)/entry['path'],None,Path(work),host,remote)
  commit_catalog(output,work,source,host,remote)

def cleanup(output,work,retention,protected=()):
 protected=set(protected)
 limit=(dt.datetime.now(UTC)-dt.timedelta(days=retention)).strftime('%Y%m%d%H')
 for base,pattern in ((Path(output),'nbm_????????_??00.zarr'),(Path(output),'ndfd_????????_??00.zarr')):
  for store in base.glob(pattern):
   date=''.join(re.findall(r'\d{8}_\d{2}',store.name))
   if date.replace('_','')<limit and not store.is_symlink() and store.name not in protected:shutil.rmtree(store)
 for folder in (Path(work)/'nbm_ndfd_snapshots').glob('????????_??00'):
  if (folder.name.replace('_','')<limit and not folder.is_symlink() and
      ('ndfd_'+folder.name+'.zarr') not in protected):shutil.rmtree(folder)

def parser():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--output-root',type=Path,default=Path('zarr'))
 p.add_argument('--work-root',type=Path,default=Path('work'))
 p.add_argument('--wgrib2',default=os.environ.get('WGRIB2_BIN','wgrib2'))
 p.add_argument('--cycle',help='YYYYMMDDHH NBM reference cycle (01/07/13/19); NDFD early immutable snapshot targets F002')
 p.add_argument('--max-nbm-hours',type=int,default=4)
 p.add_argument('--retry-minutes',type=int,default=45)
 p.add_argument('--max-ndfd-fields',type=int,default=24)
 p.add_argument('--retention-days',type=int,default=4)
 p.add_argument('--protected-cycles-file',type=Path,help='Validated shared retention policy for preserved NBM/NDFD cycles')
 p.add_argument('--no-cleanup',action='store_true',help='Do not expire operational stores during explicit historical recovery')
 p.add_argument('--no-publish',action='store_true')
 p.add_argument('--publish-host',default=os.environ.get('PUBLISH_HOST','thultquist@rzdm.ncep.noaa.gov'))
 p.add_argument('--publish-dir',default=os.environ.get('PUBLISH_DIR','/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data'))
 p.add_argument('--catalog-only',action='store_true')
 p.add_argument('--mode',choices=('nbm','ndfd','both'),default='both')
 p.add_argument('--backfill-index',type=int,default=0,help='1..4 previous 6-h cycles; NDFD requires an already retained snapshot')
 p.add_argument('--dry-run',action='store_true')
 return p

@perf_monitor.monitored('nbm_ndfd')
def main():
 a=parser().parse_args()
 logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
 now=dt.datetime.now(UTC)
 if not 0<=a.backfill_index<=4:raise SystemExit('Backfill index must be 0..4')
 slot=dt.datetime.strptime(a.cycle,'%Y%m%d%H').replace(tzinfo=UTC) if a.cycle else slot_for(now)-dt.timedelta(hours=6*a.backfill_index)
 if slot.hour not in CYCLES:raise SystemExit('Cycle must be one of 01/07/13/19 UTC')
 if slot>now:raise SystemExit('Cannot process future cycles')
 if a.retention_days<1 or a.retention_days>30:raise SystemExit('Retention must be 1..30 days')
 if a.dry_run:
  print(json.dumps({'reference_cycle':iso(slot),'nbm_first_url':nbm_url(slot,3),
   'nbm_hours':nbm_nominal_hours(cycle_hour=slot.hour),
   'nbm_apcp1h_hours':list(nbm_hours_for_field('apcp1h',slot.hour)),
   'ndfd_snapshot_exists':(snapshot_dir(a.work_root,slot)/'snapshot.json').is_file(),
   'ndfd_snapshot_eligible':NDFD_SNAPSHOT_DELAY_MINUTES<=(now-slot).total_seconds()/60<NDFD_SNAPSHOT_DELAY_MINUTES+NDFD_SNAPSHOT_WINDOW_MINUTES,
   'grid_policy':'native GRIB resolution; on-demand browser differences only','fields':list(FIELDS)},indent=2))
  return
 if not a.catalog_only:
  if not shutil.which(a.wgrib2) and not Path(a.wgrib2).is_file():raise SystemExit('Missing wgrib2')
  a.output_root.mkdir(parents=True,exist_ok=True)
  a.work_root.mkdir(parents=True,exist_ok=True)
  ndfd=0;nbm=0
  if a.mode in ('ndfd','both'):
   with perf_monitor.stage('ndfd_ingest',cycle=slot.strftime('%Y%m%d%H')):
    ndfd=process_ndfd(a.output_root,a.work_root,slot,a.wgrib2,a.max_ndfd_fields)
  if a.mode in ('nbm','both'):
   with perf_monitor.stage('nbm_ingest',cycle=slot.strftime('%Y%m%d%H')):
    nbm=process_nbm(a.output_root,a.work_root,slot,a.wgrib2,a.max_nbm_hours,retry_minutes=a.retry_minutes)
  LOG.info('Committed %d NDFD field hours and %d NBM forecast hours',ndfd,nbm)
 if not a.no_cleanup:
  protected=()
  if a.protected_cycles_file is not None:
   from retention_policy import load_policy
   protected=load_policy(a.protected_cycles_file).model_stores
  cleanup(a.output_root,a.work_root,a.retention_days,protected)
 sources=('nbm','ndfd') if a.mode=='both' else (a.mode,)
 if not a.no_publish:
  with perf_monitor.stage('nbm_ndfd_publication',cycle=slot.strftime('%Y%m%d%H')):
   publish(a.output_root,a.work_root,a.publish_host,a.publish_dir,sources,slot)
 else:
  for source in sources:commit_catalog(a.output_root,a.work_root,source)

def run_locked():
 from evu_lane_locks import cycle_lock
 options=parser().parse_args()
 now=dt.datetime.now(UTC)
 slot=(dt.datetime.strptime(options.cycle,'%Y%m%d%H').replace(tzinfo=UTC)
       if options.cycle else slot_for(now)-dt.timedelta(hours=6*options.backfill_index))
 with cycle_lock(options.output_root,'nbm_ndfd',slot.strftime('%Y%m%d'),slot.strftime('%H')):
  return main()

if __name__=='__main__':run_locked()
