#!/usr/bin/env python3
"""Acquire time-matched marine point observations for the global GFS Viewer.

Synoptic NDBC network 286 is preferred if authorized, with direct NOAA/NDBC
latest observations as a public near-real-time fallback. Source values retain
per-variable UTC timestamps. No wave/swell components are inferred from a
combined wave height or period, and no expired live snapshot is used for a
historical valid hour. The Viewer receives only sanitized JSON (no API keys).
"""
from __future__ import annotations
import argparse
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import json
import hashlib
import logging
import math
import os
from pathlib import Path
import re
import shlex
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
import uuid

import publish_transport

UTC = timezone.utc
LOG = logging.getLogger('marine_observations')
SCHEMA = 'omd-evu-marine-observations-1'
SYNOPTIC = 'https://api.synopticdata.com/v2/stations/nearesttime'
NDBC = 'https://www.ndbc.noaa.gov/data/latest_obs/latest_obs.txt'
# Synoptic's publicly listed National Data Buoy Center (NDBC) network.
SYNOPTIC_NETWORK = '286'
MPS_TO_KT = 1.9438444924406
M_TO_FT = 3.280839895
# Aliases are semantic equivalents only. DPD is a dominant COMBINED-wave
# period; it is never inserted as a primary-swell period.
SYNOPTIC_FIELDS = {
    'wave_height_m': ('wave_height', 'significant_wave_height', 'sea_surface_wave_significant_height'),
    'wave_period_primary_s': ('dominant_wave_period', 'wave_period', 'peak_wave_period'),
    'wave_period_average_s': ('average_wave_period', 'mean_wave_period'),
    'wave_direction_deg': ('mean_wave_direction', 'wave_direction'),
    'wave_height_wind_m': ('wind_wave_height', 'wind_wave_significant_height'),
    'wave_period_wind_s': ('wind_wave_period',),
    'wave_direction_wind_deg': ('wind_wave_direction',),
    'swell_height_primary_m': ('primary_swell_wave_height', 'primary_swell_height'),
    'swell_period_primary_s': ('primary_swell_wave_period', 'primary_swell_period'),
    'swell_direction_primary_deg': ('primary_swell_wave_direction', 'primary_swell_direction'),
    'sea_level_pressure_hpa': ('sea_level_pressure',),
    'wind_speed_ms': ('wind_speed',),
    'wind_direction_deg': ('wind_direction',),
    'wind_gust_ms': ('wind_gust',),
    'air_temp_c': ('air_temp',),
    'dew_point_c': ('dew_point_temperature',),
    'relative_humidity_pct': ('relative_humidity',),
    'sea_surface_temp_c': ('sea_surface_temperature', 'water_temp'),
}
LIMITS = {
    'wave_height_m': (0, 45), 'wave_height_wind_m': (0, 45),
    'swell_height_primary_m': (0, 35),
    'wave_period_primary_s': (0.1, 40), 'wave_period_average_s': (0.1, 40),
    'wave_period_wind_s': (0.1, 40), 'swell_period_primary_s': (0.1, 40),
    'wave_direction_deg': (0, 360), 'wave_direction_wind_deg': (0, 360),
    'swell_direction_primary_deg': (0, 360),
    'sea_level_pressure_hpa': (850, 1100),
    'wind_speed_ms': (0, 110), 'wind_gust_ms': (0, 130),
    'wind_direction_deg': (0, 360), 'air_temp_c': (-110, 70),
    'dew_point_c': (-130, 70), 'relative_humidity_pct': (0, 100),
    'sea_surface_temp_c': (-5, 50),
}
NDBC_FIELDS = {'WDIR':'wind_direction_deg','WSPD':'wind_speed_ms','GST':'wind_gust_ms',
               'WVHT':'wave_height_m','DPD':'wave_period_primary_s',
               'APD':'wave_period_average_s','MWD':'wave_direction_deg',
               'PRES':'sea_level_pressure_hpa','ATMP':'air_temp_c',
               'WTMP':'sea_surface_temp_c','DEWP':'dew_point_c'}


def hour_key(when): return when.strftime('%Y%m%d%H')
def iso(when): return when.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')
def number(value, field):
    if value is None or str(value).upper() in ('MM','NA','NAN','NULL',''):
        return None
    try: n = float(value)
    except (ValueError, TypeError, OverflowError): return None
    low, high = LIMITS[field]
    return round(n, 4) if math.isfinite(n) and low <= n <= high else None

def when_utc(value):
    try: return datetime.fromisoformat(str(value).replace('Z','+00:00')).astimezone(UTC)
    except (ValueError, TypeError, OverflowError): return None

def request(url, *, limit=16_000_000, text=False):
    # Never emit URLs in errors: Synoptic uses a token in the URL.
    try:
        with urlopen(Request(url, headers={'User-Agent':'OMD-EVU-MarineObs/1.0'}), timeout=35) as resp:
            raw=resp.read(limit+1)
            if len(raw)>limit: raise RuntimeError('Observation response exceeded size limit')
        return raw.decode('utf-8') if text else json.loads(raw)
    except HTTPError as exc: raise RuntimeError(f'Provider HTTP {exc.code}') from None
    except (URLError, TimeoutError): raise RuntimeError('Provider network request failed') from None


def station_feature(station, lat, lon, provider):
    try: lat,lon=float(lat),float(lon)
    except (TypeError,ValueError): return None
    if not (-90<=lat<=90 and -180<=lon<=180) or not station:return None
    return {'type':'Feature','geometry':{'type':'Point','coordinates':[round(lon,5),round(lat,5)]},
            'properties':{'source':'marine','provider':provider,'station':str(station)[:48]}}


def add_value(props, field, value, stamp, target, minutes):
    n=number(value,field)
    if n is None or stamp is None or abs((stamp-target).total_seconds())>minutes*60:
        return False
    # Per-variable timestamps (rather than one station-wide time) are crucial
    # because wave and meteorological instruments update independently.
    existing=when_utc(props.get(field+'_utc'))
    if existing and abs((existing-target).total_seconds())<=abs((stamp-target).total_seconds()):
        return False
    props[field]=n
    props[field+'_utc']=iso(stamp)
    return True


def finalize(props):
    for met,display,scale,offset in (
        ('wave_height_m','wave_height_ft',M_TO_FT,0),
        ('wave_height_wind_m','wave_height_wind_ft',M_TO_FT,0),
        ('swell_height_primary_m','swell_height_primary_ft',M_TO_FT,0),
        ('wind_speed_ms','wind_speed_kt',MPS_TO_KT,0),
        ('wind_gust_ms','wind_gust_kt',MPS_TO_KT,0),
        ('air_temp_c','air_temp_f',1.8,32),
        ('dew_point_c','dew_point_f',1.8,32)):
        if met in props:props[display]=round(props[met]*scale+offset,3)
    all_times=[when_utc(value) for key,value in props.items() if key.endswith('_utc')]
    all_times=[x for x in all_times if x is not None]
    if all_times:props['observed_time']=iso(max(all_times))


def parse_ndbc_latest(payload, target, minutes=30):
    """Read NOAA's public all-station latest_obs.txt with column-keyed parsing."""
    results=[];columns=None
    for raw in payload.splitlines():
        line=raw.strip()
        if not line:continue
        if line.startswith('#STN'):
            columns=line.lstrip('#').split();continue
        if line.startswith('#') or not columns:continue
        values=line.split()
        if len(values)<len(columns):continue
        row=dict(zip(columns,values))
        try:
            stamp=datetime(*[int(row[x]) for x in ('YYYY','MM','DD','hh','mm')],tzinfo=UTC)
        except (KeyError, ValueError, OverflowError):continue
        if abs((stamp-target).total_seconds())>minutes*60:continue
        f=station_feature(row.get('STN'),row.get('LAT'),row.get('LON'),'noaa_ndbc')
        if f is None:continue
        props=f['properties']
        for rawkey,field in NDBC_FIELDS.items():
            add_value(props,field,row.get(rawkey),stamp,target,minutes)
        if any(k in props for k in LIMITS):finalize(props);results.append(f)
    return results


def key_prefix(key):
    # Synoptic keys are commonly *_value_1, but can be *_set_1.
    return re.sub(r'_(?:value|set)_\d+$','',str(key).lower())


def parse_synoptic(payload,target,minutes=30):
    if str(payload.get('SUMMARY',{}).get('RESPONSE_CODE')) not in ('1','2'):
        raise RuntimeError('Synoptic returned unsuccessful response code')
    rows=payload.get('STATION',[])
    if not isinstance(rows,list): raise RuntimeError('Synoptic station list invalid')
    result=[]
    for station in rows:
        if not isinstance(station,dict):continue
        f=station_feature(station.get('STID') or station.get('ID'),
                          station.get('LATITUDE'),station.get('LONGITUDE'),'synoptic_ndbc')
        if f is None:continue
        props=f['properties'];observations=station.get('OBSERVATIONS',{})
        if not isinstance(observations,dict):continue
        keyed={}
        for key,value in observations.items():
            if isinstance(value,dict) and 'date_time' in value:keyed.setdefault(key_prefix(key),[]).append(value)
        for field,aliases in SYNOPTIC_FIELDS.items():
            for alias in aliases:
                for item in keyed.get(alias,[]):
                    add_value(props,field,item.get('value'),when_utc(item.get('date_time')),target,minutes)
        if any(k in props for k in LIMITS):finalize(props);result.append(f)
    return result


def get_synoptic(target,token,minutes):
    if not token:return []
    # Nearesttime's 'within' is BACKWARD from attime; request +tolerance to
    # cover the actual symmetric valid-time window without asking for future.
    at=min(target+timedelta(minutes=minutes),datetime.now(UTC))
    params={'token':token,'attime':at.strftime('%Y%m%d%H%M'),
            'within':minutes*2,'network':SYNOPTIC_NETWORK,'units':'metric,temp|c,speed|mps,pres|mb,height|m',
            'showemptystations':'0','obtimezone':'UTC','output':'json'}
    return parse_synoptic(request(SYNOPTIC+'?'+urlencode(params)),target,minutes)


def merge_features(existing,incoming,target,minutes):
    """Deduplicate NDBC station IDs across providers; fresh values win.

    Missing values from one provider are supplemented from the other only if
    the individual measurement's timestamp matches the target hour.
    """
    chosen={}
    for f in [*existing,*incoming]:
        props=f.get('properties',{});site=str(props.get('station','')).upper()
        if not site or not f.get('geometry',{}).get('coordinates'):continue
        if site not in chosen:
            chosen[site]=station_feature(site,f['geometry']['coordinates'][1],
                                        f['geometry']['coordinates'][0],props.get('provider','noaa_ndbc'))
        dest=chosen[site]
        if dest is None:continue
        dp=dest['properties']
        for field in LIMITS:
            if field in props:
                stamp=when_utc(props.get(field+'_utc'))
                if add_value(dp,field,props[field],stamp,target,minutes):
                    dp['provider']=props.get('provider','noaa_ndbc')
        finalize(dp)
    return sorted((f for f in chosen.values() if f and any(k in f['properties'] for k in LIMITS)),
                  key=lambda f:f['properties']['station'])


def run_hour(target,args,token):
    root=args.output_root/'marine_observations';root.mkdir(parents=True,exist_ok=True)
    path=root/(hour_key(target)+'.json')
    old=None
    if path.is_file():
        try:
            old=json.loads(path.read_text())
            if old.get('schema')!=SCHEMA or old.get('valid_time')!=iso(target):old=None
        except (OSError,ValueError):old=None
    features=(old or {}).get('features',[])
    fresh=[];issues=[];available=[]
    if args.source in ('auto','synoptic') and token:
        try:
            fresh+=get_synoptic(target,token,args.window_minutes);available.append('synoptic')
        except Exception as exc:issues.append('Synoptic: '+str(exc))
    if args.source in ('auto','ndbc'):
        # NDBC latest_obs is only a 2-hour LIVE snapshot; it must never be
        # relabeled to fill old hours. Synoptic handles authorized history.
        if abs((datetime.now(UTC)-target).total_seconds())<=2*3600:
            try:
                fresh+=parse_ndbc_latest(request(NDBC,text=True),target,args.window_minutes)
                available.append('ndbc')
            except Exception as exc:issues.append('NOAA NDBC: '+str(exc))
        elif not token:issues.append('NOAA latest_obs cannot recover expired historical hours')
    if not fresh and not features and issues:
        LOG.warning('%s: %s',hour_key(target),'; '.join(issues))
        return False,len(features),issues
    merged=merge_features(features,fresh,target,args.window_minutes)
    result={'schema':SCHEMA,'type':'FeatureCollection','valid_time':iso(target),
            'features':merged,'sources_attempted':available}
    # Only mutate/publish if the actual station data changed. A volatile
    # collection timestamp would defeat the no-op publishing optimization.
    changed=not old or old.get('features')!=merged
    if changed:
        tmp=path.with_name(path.name+'.tmp.'+uuid.uuid4().hex)
        tmp.write_text(json.dumps(result,separators=(',',':'),ensure_ascii=False)+'\n',encoding='utf8')
        os.replace(tmp,path)
    # Record publication independently from local data modification. If the
    # network transfer fails or an earlier pass used --no-publish, retry even
    # when the local JSON is unchanged. Never treat a local write as published.
    marker_dir=root/'.published'
    marker=marker_dir/(hour_key(target)+'.sha256')
    digest=hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else ''
    remote_digest=marker.read_text(encoding='ascii').strip() if marker.is_file() else ''
    need_publish=bool(args.publish and digest and digest!=remote_digest)
    if need_publish:
        directory=shlex.quote(args.publish_dir.rstrip('/')+'/marine_observations')
        remote=shlex.quote(path.name)
        pending_name='.'+path.name+'.'+uuid.uuid4().hex+'.part'
        pending=shlex.quote(pending_name)
        host=args.publish_host
        publish_transport.run(['ssh',host,'mkdir -p '+directory],check=True,timeout=90)
        publish_transport.run(['scp','-q',str(path),host+':'+args.publish_dir.rstrip('/')+'/marine_observations/'+pending_name],check=True,timeout=120)
        publish_transport.run(['ssh',host,'mv '+directory+'/'+pending+' '+directory+'/'+remote+' && chmod 644 '+directory+'/'+remote],check=True,timeout=90)
        marker_dir.mkdir(parents=True,exist_ok=True)
        marker_tmp=marker.with_name(marker.name+'.tmp.'+uuid.uuid4().hex)
        marker_tmp.write_text(digest+'\n',encoding='ascii')
        os.replace(marker_tmp,marker)
    LOG.info('Marine %s: %s stations (%s), %s',hour_key(target),len(merged),
             '+'.join(available) or 'retained', 'published' if need_publish else 'changed locally' if changed else 'unchanged')
    for issue in issues:LOG.warning('%s: %s',hour_key(target),issue)
    return changed,len(merged),issues


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-root',type=Path,default=Path(__file__).resolve().parent/'zarr')
    parser.add_argument('--lookback-hours',type=int,default=3)
    parser.add_argument('--retention-days',type=int,default=7)
    parser.add_argument('--protected-cycles-file',type=Path,default=Path(__file__).resolve().parent/'protected_cycles.json')
    parser.add_argument('--window-minutes',type=int,default=30)
    parser.add_argument('--source',choices=('auto','ndbc','synoptic'),default='auto')
    parser.add_argument('--date',help='UTC YYYYMMDD')
    parser.add_argument('--hour',type=int)
    parser.add_argument('--publish',action='store_true')
    parser.add_argument('--synoptic-rights-confirmed',action='store_true')
    parser.add_argument('--publish-host',default='thultquist@rzdm.ncep.noaa.gov')
    parser.add_argument('--publish-dir',default='/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data')
    parser.add_argument('--dry-run',action='store_true')
    args=parser.parse_args(argv)
    if not 1<=args.retention_days<=366:parser.error('retention-days must be 1..366')
    if not 1<=args.lookback_hours<=24 or not 5<=args.window_minutes<=90:
        parser.error('lookback must be 1..24 hours; matching tolerance 5..90 min')
    if (args.date is None)!=(args.hour is None):parser.error('--date and --hour must be supplied together')
    token=os.environ.get('SYNOPTIC_API_TOKEN') if args.synoptic_rights_confirmed else None
    if args.source=='synoptic' and not token:parser.error('Synoptic source needs rights confirmation and SYNOPTIC_API_TOKEN')
    if args.source=='auto' and not token:
        LOG.warning('Synoptic not authorized/configured: using NOAA NDBC latest observations only')
    now=datetime.now(UTC)
    if args.date:
        try:target=datetime.strptime(args.date,'%Y%m%d').replace(tzinfo=UTC,hour=args.hour)
        except ValueError:parser.error('Invalid UTC date/hour')
        times=[target]
    else:
        target=now.replace(minute=0,second=0,microsecond=0)
        times=[target-timedelta(hours=i) for i in range(args.lookback_hours)]
    if args.dry_run:
        for target in times:print('Would acquire',hour_key(target),'to',args.output_root/'marine_observations'/f'{hour_key(target)}.json')
        return 0
    failures=0
    with publish_transport.session() if args.publish else nullcontext():
        for target in times:
            if target>now:continue
            try:run_hour(target,args,token)
            except Exception:
                LOG.exception('Marine hour %s failed',hour_key(target));failures+=1
    # Preserve case-associated observation hours in exactly the same protected
    # valid-time intervals as the forecast/verification stores. Fail CLOSED:
    # a missing or invalid policy never licenses us to purge anything.
    try:
        from retention_policy import load_policy
        policy=load_policy(args.protected_cycles_file)
        cutoff=now-timedelta(days=args.retention_days)
        folder=args.output_root/'marine_observations'
        removed=0
        for item in folder.glob('??????????.json'):
            if not re.fullmatch(r'\d{10}\.json',item.name) or item.is_symlink():continue
            try:valid=datetime.strptime(item.stem,'%Y%m%d%H').replace(tzinfo=UTC)
            except ValueError:continue
            if valid>=cutoff or any(a<=item.stem<=b for a,b,_ in policy.analysis_rules):continue
            item.unlink();removed+=1
            # Keep publication bookkeeping bounded by the same retention window.
            marker=folder/'.published'/(item.stem+'.sha256')
            if marker.is_file() and not marker.is_symlink():marker.unlink()
        if removed:LOG.info('Expired %s unprotected local marine observation hours',removed)
    except (OSError,ValueError) as exc:
        LOG.warning('Marine local retention skipped (fail closed): %s',exc)
    return 1 if failures else 0

if __name__=='__main__':
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    raise SystemExit(main())
