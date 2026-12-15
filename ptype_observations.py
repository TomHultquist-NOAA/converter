#!/usr/bin/env python3
"""Fetch public-eligible Synoptic and licensed mPING present-weather reports.

Writes sanitized, time-binned GeoJSON. Authentication is through environment
variables only. Does not depend on third-party Python packages. Publication is
opt-in and requires an explicit rights confirmation for this public viewer.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import io
from functools import lru_cache
from contextlib import nullcontext
import publish_transport
import perf_monitor
import datetime as dt
import json
import logging
import math
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.request import Request, urlopen

UTC = dt.timezone.utc
# Network 1 (ASOS/AWOS) serves primarily US airport stations; country=ca/mx
# does NOT make it return the separate Global METAR feed.  Network 239 is
# Synoptic's Global METAR (GLOBAL-METAR).  Add it for Canada/Mexico and PR
# without collecting worldwide data or changing the US network selection.
# The provider's country selector still limits each request independently.
METAR_BBOX = (-180.0, 14.0, -52.0, 84.0)
SYNOPTIC_COUNTRIES = ('us', 'ca', 'mx', 'pr')
SYNOPTIC_NETWORKS = {'us':'1', 'ca':'1,239', 'mx':'1,239', 'pr':'1,239'}

class SynopticReports(list):
    """Public-eligible reports plus provider coverage diagnostics (no tokens)."""
    def __init__(self, rows=(), failed_countries=(), station_counts=None, report_counts=None,
                 excluded_by_country=None, networks_by_country=None):
        super().__init__(rows)
        self.failed_countries = tuple(failed_countries)
        self.station_counts = dict(station_counts or {})
        self.report_counts = dict(report_counts or {})
        self.excluded_by_country = dict(excluded_by_country or {})
        self.networks_by_country = dict(networks_by_country or {})

MPING_BBOX = (-125.0, 24.0, -66.0, 50.0)
BBOX = MPING_BBOX  # Historical alias for domestic mPING selection.

SCHEMA = 'omd-evu-ptype-observations-2'
LEGACY_SCHEMAS = {'omd-evu-ptype-observations-1', SCHEMA}
MPING_ROOT = 'https://mping.ou.edu/mping/api/v2/reports'
SYNOPTIC_ROOT = 'https://api.synopticdata.com/v2/stations/nearesttime'
AWC_METAR_CACHE = 'https://aviationweather.gov/data/cache/metars.cache.csv.gz'
GLOBAL_BBOX = (-180.0,-90.0,180.0,90.0)
LABELS = {1:'Rain', 2:'Snow', 3:'Freezing rain', 4:'Sleet', 5:'Mixed'}
LOG = logging.getLogger('ptype_obs')


def utc_date(value):
    if not isinstance(value, str):
        raise ValueError('Invalid observation date')
    obj = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
    if obj.tzinfo is None:
        raise ValueError('UTC time zone missing')
    return obj.astimezone(UTC)


def classify_description(description):
    """Classify present weather only; never infer type from visibility or totals."""
    if not isinstance(description, str):
        return None
    s = description.lower().replace('_', ' ').replace('-', ' ')
    # Ignore non-precipitation descriptions such as blowing snow, freezing fog.
    for junk in ('blowing snow', 'blowing dust', 'freezing fog', 'ice fog',
                 'snow cover', 'snow depth', 'no precipitation', 'unknown precipitation',
                 'fog', 'haze', 'clear sky'):
        s = s.replace(junk, ' ')
    hit = set()
    if re.search(r'freezing\s+(?:rain|drizzle)|frz\s*(?:rain|drizzle)', s):
        hit.add(3)
        s = re.sub(r'freezing\s+(?:rain|drizzle)|frz\s*(?:rain|drizzle)', '', s)
    if re.search(r'ice pellets?|sleet|snow pellets?|small hail|graupel', s):
        hit.add(4)
        s = re.sub(r'ice pellets?|sleet|snow pellets?|small hail|graupel', '', s)
    if re.search(r'\bsnow(?:fall|flakes| grains| showers?)?\b|\bsnowing\b', s):
        hit.add(2)
    if re.search(r'\brain(?:fall| showers?|ing)?\b|\bdrizzle\b', s):
        hit.add(1)
    if re.search(r'\bmix(?:ed|ture)?\b', s) and hit:
        return 5
    return 5 if len(hit) > 1 else next(iter(hit), None)


# Synoptic weather condition number (WNUM), base-80 packed categories.
_WNUM_RAIN = {1, 2, 13, 14, 16, 17, 18, 51, 52, 66, 77, 78}
_WNUM_SNOW = {3, 20, 21, 22, 24, 55, 56, 59, 60}
_WNUM_FREEZING = {15, 19, 49, 50, 53, 54}
_WNUM_SLEET = {23, 25, 57, 58, 61, 62, 63, 67, 75, 76}


def classify_wnum(raw):
    try:
        val = int(float(raw))
    except (ValueError, TypeError, OverflowError):
        return None
    if val <= 0:
        return None
    codes = [(val // 6400) % 80, (val // 80) % 80, val % 80]
    kinds = set()
    for code in codes:
        if code in _WNUM_RAIN: kinds.add(1)
        if code in _WNUM_SNOW: kinds.add(2)
        if code in _WNUM_FREEZING: kinds.add(3)
        if code in _WNUM_SLEET: kinds.add(4)
    return 5 if len(kinds) > 1 else next(iter(kinds), None)


def json_request(url, headers=None):
    # The URL may contain Synoptic's secret token: never log it or propagate it
    # through exception text. Provider response bodies are also not logged.
    try:
        req = Request(url, headers={'Accept':'application/json', 'User-Agent':'OMD-EVU-PtypeObs/1.0', **(headers or {})})
        with urlopen(req, timeout=35) as response:
            if int(response.headers.get('Content-Length', '0') or '0') > 24_000_000:
                raise RuntimeError('API response too large')
            raw = response.read(24_000_001)
            if len(raw) > 24_000_000:
                raise RuntimeError('API response too large')
        return json.loads(raw)
    except HTTPError as exc:
        raise RuntimeError(f'API returned HTTP {exc.code}') from None
    except URLError:
        raise RuntimeError('API network request failed') from None


def coordinates(lon, lat, bbox=BBOX):
    try:
        lo, la = float(lon), float(lat)
    except (TypeError, ValueError):
        return None
    if not (math.isfinite(lo) and math.isfinite(la) and bbox[0] <= lo <= bbox[2] and bbox[1] <= la <= bbox[3]):
        return None
    return [round(lo, 5), round(la, 5)]


def feature(source, coords, ptype, observed, label, name, identity, extra=None):
    props={'source':source,'description':str(label)[:120],
           'observed_time':observed.isoformat().replace('+00:00','Z'),
           'station':str(name)[:100], 'id':str(identity)[:80]}
    if ptype is not None:props['ptype']=ptype
    if extra:props.update(extra)
    return {'type':'Feature', 'geometry':{'type':'Point','coordinates':coords},'properties':props}


def nearest_obs(obs, keys):
    candidates = []
    for key, value in obs.items():
        if not any(key.startswith(prefix + '_') for prefix in keys):
            continue
        if isinstance(value, dict) and value.get('date_time'):
            candidates.append((value['date_time'], value.get('value'), key))
    return candidates


def get_synoptic(valid_hour, minutes=30, token=None):
    if not token:
        raise RuntimeError('Synoptic token unavailable')
    # nearesttime is *backward-looking*: shift requested time forward by the
    # tolerance, then 'within' scans the symmetric window about valid_hour.
    # The nearest-time endpoint can be polled before the +30 minute window
    # closes. Cap its search at the actual current time, never request a
    # future timestamp and never wait for the whole valid-hour interval.
    request_time = min(valid_hour + dt.timedelta(minutes=minutes), dt.datetime.now(UTC))
    params = {'token': token, 'attime':request_time.strftime('%Y%m%d%H%M'),
              'within':minutes * 2,
              'vars':'weather_cond_code,weather_condition,visibility,ceiling,air_temp,dew_point_temperature,relative_humidity,wind_speed,wind_gust,wind_direction,sea_level_pressure,cloud_layer_1_code,cloud_layer_2_code,cloud_layer_3_code',
              'network':'1', 'hfmetars':'1', 'obtimezone':'UTC',
              'units':'metric,temp|c,speed|mps,pres|pa',
              'output':'json', 'showemptystations':'0'}
    # Country and network are *both* selectors. With network=1 alone, Canadian
    # and Mexican airport reports may be almost entirely absent, even when the
    # request returns HTTP success. Network 239 is Global METAR, not the
    # similarly named network category. One bounded request per country.
    # An empty result is explicitly reported, not treated as a transport error.
    stations=[];failures=[];station_counts={};report_counts={};successes=0
    for country in SYNOPTIC_COUNTRIES:
        params['country'] = country
        params['network'] = SYNOPTIC_NETWORKS[country]
        try:
            payload=json_request(SYNOPTIC_ROOT+'?'+urlencode(params))
            status=payload.get('SUMMARY',{})
            if str(status.get('RESPONSE_CODE')) not in ('1','2'):
                raise RuntimeError('Synoptic response code '+str(status.get('RESPONSE_CODE','unknown')))
            rows=payload.get('STATION',[])
            if not isinstance(rows,list):raise RuntimeError('Malformed Synoptic station list')
            station_counts[country]=len(rows)
            report_counts[country]=0
            stations.extend((country,station) for station in rows)
            successes+=1
        except Exception as exc:
            failures.append(country)
            LOG.warning('Synoptic METAR country %s unavailable: %s',country.upper(),exc)
    if not successes:raise RuntimeError('All Synoptic METAR country queries failed')
    results = []
    # Counts are recorded without station identifiers or private metadata.
    # Missing public-eligibility flags remain excluded, not assumed public.
    excluded_by_country={c:{'access_unknown':0,'restricted':0,'outside_region':0,
                            'no_observations':0,'no_usable_report':0} for c in SYNOPTIC_COUNTRIES}
    for country, station in stations:
        exclusions=excluded_by_country[country]
        # Restricted station records must never enter the publicly served JSON.
        access=str(station.get('RESTRICTED', '')).lower()
        if access not in ('false', '0'):
            exclusions['access_unknown' if access in ('','none','null') else 'restricted']+=1
            continue
        xy = coordinates(station.get('LONGITUDE'), station.get('LATITUDE'), METAR_BBOX)
        if not xy:
            exclusions['outside_region']+=1
            continue
        obs = station.get('OBSERVATIONS', {})
        if not isinstance(obs, dict) or not obs:
            exclusions['no_observations']+=1
            continue
        now=dt.datetime.now(UTC)
        live=valid_hour<=now<valid_hour+dt.timedelta(hours=1)
        target=now if live else valid_hour
        def closest(keys):
            entries=nearest_obs(obs,keys)
            matched=[]
            for timestamp,value,key in entries:
                try:when=utc_date(timestamp)
                except (TypeError,ValueError):continue
                if abs((when-valid_hour).total_seconds())<=minutes*60 and when<=now:
                    matched.append((abs((when-target).total_seconds()),when,value,key))
            return min(matched,key=lambda row:row[0]) if matched else None
        # Weather category is optional: aviation METARs reporting clear skies
        # remain useful to visibility and ceiling overlays.
        wx=closest(('weather_cond_code','weather_condition'))
        kind=None
        if wx:
            kind=(classify_wnum(wx[2]) if wx[3].startswith('weather_cond_code_')
                  else classify_description(wx[2]))
        visibility=closest(('visibility',))
        ceiling=closest(('ceiling',))
        # Synoptic nearesttime returns the latest sensor value and its own UTC
        # timestamp for each requested variable. Keep those per-variable times:
        # METAR sensors do not necessarily report every element simultaneously.
        variable_specs=(
            ('air_temp','air_temp_c',-100,65,1.0,0.0),
            ('dew_point_temperature','dew_point_c',-110,60,1.0,0.0),
            ('relative_humidity','relative_humidity_pct',0,100,1.0,0.0),
            ('wind_speed','wind_speed_ms',0,120,1.0,0.0),
            ('wind_gust','wind_gust_ms',0,120,1.0,0.0),
            ('wind_direction','wind_direction_deg',0,360,1.0,0.0),
            ('sea_level_pressure','sea_level_pressure_pa',50000,120000,1.0,0.0),
        )
        extra={}
        matched=[item for item in (wx,visibility,ceiling) if item]
        variable_times={}
        if visibility:
            try:amount=float(visibility[2])
            except (ValueError,TypeError):amount=float('nan')
            # Synoptic visibility variable is statute miles.
            if math.isfinite(amount) and 0<=amount<=100:extra['visibility_mi']=round(amount,3)
        if ceiling:
            try:amount=float(ceiling[2])
            except (ValueError,TypeError):amount=float('nan')
            # Synoptic ceiling variable is METRES AGL, absent when clear.
            if math.isfinite(amount) and 0<=amount<=30000:
                extra['ceiling_ft_agl']=round(amount*3.280839895,1)
        for variable,property_name,low,high,multiplier,offset in variable_specs:
            item=closest((variable,))
            if not item:continue
            try:value=float(item[2])
            except (TypeError,ValueError,OverflowError):continue
            if not math.isfinite(value) or not low<=value<=high:continue
            extra[property_name]=round(value*multiplier+offset,3)
            extra[property_name+'_utc']=item[1].isoformat().replace('+00:00','Z')
            variable_times[variable]=item[1]
            matched.append(item)
        # Add ready-to-use display/vector values while retaining the native
        # metric values for reproducibility and error calculations.
        if 'air_temp_c' in extra:extra['air_temp_f']=round(extra['air_temp_c']*9/5+32,3)
        if 'dew_point_c' in extra:extra['dew_point_f']=round(extra['dew_point_c']*9/5+32,3)
        if 'wind_gust_ms' in extra:extra['wind_gust_kt']=round(extra['wind_gust_ms']*1.9438444924406,3)
        # Decode each cloud-layer coverage code without inferring cloudiness
        # from missing observations, ceiling height, or the model forecast.
        cloud_codes=[]
        for layer in (1,2,3):
            item=closest(('cloud_layer_{}_code'.format(layer),))
            if not item:continue
            try:code=int(float(item[2]))
            except (TypeError,ValueError,OverflowError):continue
            condition=code%10
            if 0<=code<=8009 and condition in (1,2,3,4,5,6,7,8,9):
                cloud_codes.append((condition,item[1],layer))
        if cloud_codes:
            for condition,cloud_time,layer in cloud_codes:
                matched.append((abs((cloud_time-target).total_seconds()),cloud_time,
                                condition,'cloud_layer_{}_code'.format(layer)))
            coverage={1:0,2:0.375,3:0.75,4:1,5:1,6:0.375,7:0.75,8:1,9:1}
            condition,time,layer=max(cloud_codes,key=lambda row:coverage[row[0]])
            extra['sky_cover_fraction']=coverage[condition]
            extra['sky_cover_obscured']=condition in (5,9)
            extra['sky_cover_utc']=time.isoformat().replace('+00:00','Z')
            extra['sky_cover_source']='cloud_layer_{}_code'.format(layer)
        if 'wind_speed_ms' in extra:
            extra['wind_speed_kt']=round(extra['wind_speed_ms']*1.9438444924406,3)
            # Speed and direction are sometimes refreshed by separate sensors.
            # Only form a vector when the two observations are within 10 min;
            # otherwise the speed label remains available but its vector-error
            # size is deliberately unavailable rather than mixing reports.
            speed_time=variable_times.get('wind_speed')
            direction_time=variable_times.get('wind_direction')
            if direction_time and abs((speed_time-direction_time).total_seconds())<=600:
                direction=math.radians(extra['wind_direction_deg'])
                extra['wind_u_ms']=round(-extra['wind_speed_ms']*math.sin(direction),4)
                extra['wind_v_ms']=round(-extra['wind_speed_ms']*math.cos(direction),4)
                extra['wind_vector_utc']=max(speed_time,direction_time).isoformat().replace('+00:00','Z')
        if 'sea_level_pressure_pa' in extra:
            extra['sea_level_pressure_hpa']=round(extra['sea_level_pressure_pa']/100.0,3)
        if kind is None and not extra:
            exclusions['no_usable_report']+=1
            continue
        observed=min(matched,key=lambda x:x[0])[1] if matched else valid_hour
        label=LABELS[kind] if kind is not None else 'METAR surface weather'
        extra['country']=country.upper()
        results.append(feature('synoptic',xy,kind,observed,label,
                               station.get('STID',''),station.get('STID',''),extra=extra))
        report_counts[country]+=1
    # Tile boundaries can contain the same station twice; use one report per
    # station and actual observation time, preserving complete sensor metadata.
    unique={}
    for item in results:
        prop=item['properties']
        key=(prop.get('id'),prop.get('observed_time'))
        prior=unique.get(key)
        if prior is None or len(prop)>len(prior['properties']):unique[key]=item
    return SynopticReports(unique.values(),failures,station_counts,report_counts,
                           excluded_by_country,SYNOPTIC_NETWORKS)


def get_mping(valid_hour, minutes=30, key=None, max_pages=50):
    if not key: raise RuntimeError('mPING key unavailable')
    start = valid_hour - dt.timedelta(minutes=minutes)
    end = min(valid_hour + dt.timedelta(minutes=minutes), dt.datetime.now(UTC))
    params = {'obtime_gte': start.strftime('%Y-%m-%d %H:%M:%S'),
              'obtime_lte': end.strftime('%Y-%m-%d %H:%M:%S'),
              'in_bbox': ','.join(map(str, MPING_BBOX)), 'category':'Rain/Snow'}
    url = MPING_ROOT + '?' + urlencode(params)
    headers = {'Authorization': 'Token ' + key}
    seen_urls = set()
    reports = []
    for _ in range(max_pages):
        parsed = urlsplit(url)
        if parsed.scheme != 'https' or parsed.netloc != 'mping.ou.edu' or parsed.path != '/mping/api/v2/reports':
            raise RuntimeError('mPING pagination redirected outside approved endpoint')
        if url in seen_urls: raise RuntimeError('mPING pagination loop')
        seen_urls.add(url)
        payload = json_request(url, headers=headers)
        for rep in payload.get('results', []):
            if rep.get('category','').strip().lower() != 'rain/snow': continue
            kind = classify_description(rep.get('description',''))
            geom = rep.get('geom') or {}
            xy_raw = geom.get('coordinates') if isinstance(geom, dict) else None
            xy = coordinates(*xy_raw[:2], bbox=MPING_BBOX) if isinstance(xy_raw,list) and len(xy_raw)>=2 else None
            if kind is None or not xy: continue
            try: when = utc_date(rep.get('obtime',''))
            except (ValueError, TypeError): continue
            if abs((when-valid_hour).total_seconds()) > minutes*60: continue
            reports.append(feature('mping',xy,kind,when,rep.get('description',''), 'mPING report', rep.get('id','')))
        nxt = payload.get('next')
        if not nxt:
            return reports
        url = urljoin(url, nxt)
    raise RuntimeError('mPING pagination limit reached; refusing incomplete data')


@lru_cache(maxsize=1)
def download_awc_metar_csv():
    """Fetch the public all-current-METAR cache once per collection process.

    AWC's documented bulk CSV cache is preferable to querying thousands of
    stations individually. Protect the importer against oversized responses.
    """
    req=Request(AWC_METAR_CACHE,headers={'User-Agent':'OMD-EVU-Global-METAR/1.0',
                                        'Accept':'application/gzip,text/csv'})
    with urlopen(req,timeout=35) as response:
        content=response.read(14_000_001)
    if len(content)>14_000_000:raise RuntimeError('AWC METAR gzip cache exceeds size limit')
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(content)) as compressed:
            payload=compressed.read(42_000_001)
    except (OSError, EOFError) as exc:
        raise RuntimeError('Invalid AWC METAR gzip') from exc
    if len(payload)>42_000_000:raise RuntimeError('AWC METAR CSV exceeds size limit')
    return payload.decode('utf-8','replace')


def public_awc_country(station, longitude, latitude):
    """Assign AWC METAR country only when ICAO prefix AND geography agree.

    Bounds are intentionally generous; do not infer a Canadian or Mexican
    airport merely from its geographic box (which overlaps US territories).
    """
    code=str(station or '').strip().upper()
    try:lon,lat=float(longitude),float(latitude)
    except (TypeError,ValueError):return None
    if code.startswith('C') and len(code)==4 and -141.1<=lon<=-52 and 41<=lat<=84:
        return 'CA'
    if code.startswith('MM') and len(code)==4 and -118.5<=lon<=-86 and 14<=lat<=33:
        return 'MX'
    return None


def awc_metars_from_csv(csv_text,valid_hour,minutes=30,countries=None):
    """Decode *actual* global METAR reports, not synthetic NDFD observations.

    Supports both AWC's legacy ADDS field names and the newer METAR cache
    aliases.  All observation variables originate from the same report time.
    """
    lines=iter(csv_text.splitlines())
    header=None
    for line in lines:
        if line.lstrip().startswith('#') or not line.strip():continue
        if ('station_id' in line or 'icaoId' in line) and ('latitude' in line or ',lat,' in ','+line+','):
            header=line;break
    if header is None:raise ValueError('Unrecognized AWC METAR cache header')
    reader=csv.DictReader([header]+list(lines))
    if not reader.fieldnames:raise ValueError('AWC METAR CSV has no headers')
    now=dt.datetime.now(UTC)
    def get(row,*keys):
        for key in keys:
            value=row.get(key)
            if value is not None and value.strip():return value.strip()
        return None
    def numeric(row,*keys,lo=-1e10,hi=1e10):
        val=get(row,*keys)
        try:result=float(val)
        except (ValueError,TypeError,OverflowError):return None
        return result if math.isfinite(result) and lo<=result<=hi else None
    results=[]
    for row in reader:
        stamp=get(row,'observation_time','observation','obsTime','reportTime')
        if not stamp:continue
        try:
            if re.fullmatch(r'\d{9,13}(?:\.\d+)?',stamp):
                when=dt.datetime.fromtimestamp(float(stamp)/(1000 if float(stamp)>1e11 else 1),UTC)
            else:when=utc_date(stamp.replace(' ','T')+('Z' if not re.search(r'Z|[+-]\d\d:\d\d$',stamp) else ''))
        except (ValueError,OverflowError,OSError):continue
        # Do not reuse current METARs as a historical analysis. Also reject
        # future timestamps even if a clock or provider report is erroneous.
        if abs((when-valid_hour).total_seconds())>minutes*60 or (when-now).total_seconds()>300:continue
        xy=coordinates(get(row,'longitude','lon'),get(row,'latitude','lat'),bbox=GLOBAL_BBOX)
        station=get(row,'station_id','icaoId','icao_id')
        if not xy or not station:continue
        country=public_awc_country(station,xy[0],xy[1])
        if countries is not None and country not in countries:continue
        raw=get(row,'raw_text','rawOb','raw_ob') or ''
        weather=get(row,'wx_string','wxString','present_wx_string','wx') or ''
        # Aviation present-weather abbreviations are read from weather tokens
        # only, not from a station ID or the rest of the METAR string.
        wx_tokens=re.findall(r'(?<![A-Za-z])(?:[+-]?)(?:FZRA|FZDZ|SHSN|SHRA|RASN|SNRA|PL|SG|SN|RA|DZ|GR|GS)(?![A-Za-z])',weather.upper())
        kinds=set()
        for code in wx_tokens:
            code=code.lstrip('+-')
            if 'FZ' in code:kinds.add(3)
            elif 'PL' in code or code in ('GR','GS'):kinds.add(4)
            elif 'SN' in code or 'SG' in code:kinds.add(2)
            elif 'RA' in code or 'DZ' in code:kinds.add(1)
        kind=5 if len(kinds)>1 else next(iter(kinds),None)
        extra={'provider':'awc_global'}
        if country:extra['country']=country
        clock=when.isoformat().replace('+00:00','Z')
        for keys,output,low,high in [
            (('temp_c','temp'),'air_temp_c',-110,70),
            (('dewpoint_c','dewp','dewpoint'),'dew_point_c',-130,70),
            (('wind_dir_degrees','wdir','wind_dir'),'wind_direction_deg',0,360),
            (('wind_speed_kt','wspd','wind_speed'),'wind_speed_kt',0,220),
            (('wind_gust_kt','wgst','wind_gust'),'wind_gust_kt',0,250),
            (('visibility_statute_mi','visib','visibility'),'visibility_mi',0,100),
            (('sea_level_pressure_mb','slp','sea_level'),'sea_level_pressure_hpa',850,1100),
        ]:
            value=numeric(row,*keys,lo=low,hi=high)
            if value is not None:
                extra[output]=round(value,3);extra[output+'_utc']=clock
        if 'air_temp_c' in extra:extra['air_temp_f']=round(extra['air_temp_c']*1.8+32,2)
        if 'dew_point_c' in extra:extra['dew_point_f']=round(extra['dew_point_c']*1.8+32,2)
        if 'wind_speed_kt' in extra:
            extra['wind_speed_ms']=round(extra['wind_speed_kt']/1.94384449,3)
            if 'wind_direction_deg' in extra:
                angle=math.radians(extra['wind_direction_deg'])
                extra['wind_u_ms']=round(-extra['wind_speed_ms']*math.sin(angle),4)
                extra['wind_v_ms']=round(-extra['wind_speed_ms']*math.cos(angle),4)
                extra['wind_vector_utc']=clock
        if 'wind_gust_kt' in extra:extra['wind_gust_ms']=round(extra['wind_gust_kt']/1.94384449,3)
        category=(get(row,'flight_category','fltCat','flt_cat') or '').upper()
        # Match the viewer's 0-4 category indexes without interpreting null.
        catmap={'VFR':0,'MVFR':1,'IFR':2,'LIFR':3}
        if category in catmap:extra['flightcat']=catmap[category]
        if kind is None and len(extra)==1:continue
        results.append(feature('synoptic',xy,kind,when,'METAR '+weather[:60],station,station,extra=extra))
    return results


def get_awc_metars(valid_hour,minutes=30):
    # The public bulk cache contains *current* METARs only. Never relabel
    # these reports as old observations during retrospective backfills.
    if abs((dt.datetime.now(UTC)-valid_hour).total_seconds())>2*3600:return []
    return awc_metars_from_csv(download_awc_metar_csv(),valid_hour,minutes)


def get_awc_ca_mx_metars(valid_hour,minutes=30):
    """Public AWC aviation reports supplement Synoptic's missing CA/MX METARs.

    The bulk current cache is downloaded once per process, filtered to true
    Canadian/Mexican ICAO stations, and never used as historical observations.
    """
    if abs((dt.datetime.now(UTC)-valid_hour).total_seconds())>2*3600:return []
    return awc_metars_from_csv(download_awc_metar_csv(),valid_hour,minutes,
                               countries=frozenset(('CA','MX')))


@perf_monitor.timed_task('ptype_observation_hour', lambda a, k: a[0].strftime('%Y%m%d%H'))
def build_hour(when,args,old=None,getter_synoptic=get_synoptic,getter_mping=get_mping,getter_awc=get_awc_metars):
    sections={};failures=[]
    global_awc=os.getenv('EVU_AWC_GLOBAL_METAR_ENABLED','0').strip().lower() not in ('0','false','off','no')
    # Independent public NOAA aviation observations fill the CA/MX gap.
    # Preserve the historic GLOBAL switch and the same source/rights flags;
    # this targeted fallback has its own explicit disable control.
    targeted_awc=os.getenv('EVU_AWC_CA_MX_FALLBACK_ENABLED','1').strip().lower() not in ('0','false','off','no')
    enabled=global_awc or targeted_awc
    awc_fetch=(get_awc_ca_mx_metars if targeted_awc and not global_awc and
               getter_awc is get_awc_metars else getter_awc)
    if enabled:
        try:sections['awc']=awc_fetch(when,minutes=args.window_minutes)
        except Exception as exc:
            failures.append('awc: '+str(exc))
            sections['awc']=[f for f in (old or {}).get('features',[])
                             if f.get('properties',{}).get('provider')=='awc_global']
    else:sections['awc']=[]
    for src,env,func in [('synoptic','SYNOPTIC_API_TOKEN',getter_synoptic),('mping','MPING_API_KEY',getter_mping)]:
        try:
            sections[src]=func(when,minutes=args.window_minutes,
                               **{'token' if src=='synoptic' else 'key':os.getenv(env)})
            if src=='synoptic':
                if getattr(sections[src],'failed_countries',()):
                    LOG.warning('Synoptic North American METAR coverage incomplete: failed country requests %s',
                                ','.join(sections[src].failed_countries))
                for country in ('ca','mx'):
                    if getattr(sections[src],'report_counts',{}).get(country)==0:
                        LOG.warning('Synoptic %s: zero eligible METAR reports for %s (raw stations: %s)',
                                    country.upper(), when.isoformat(),
                                    getattr(sections[src],'station_counts',{}).get(country,'unavailable'))
        except Exception as exc:
            failures.append(src+': '+str(exc))
            sections[src]=[f for f in (old or {}).get('features',[])
                           if f.get('properties',{}).get('source')==src and
                           (src!='synoptic' or f.get('properties',{}).get('provider')!='awc_global')]
    if len(failures)==(3 if enabled else 2) and not any(sections.values()):
        raise RuntimeError('; '.join(failures))
    # Native Synoptic data take precedence over AWC for the same ICAO station
    # and valid hour, even if reports differ by a few minutes. mPING reports
    # are distinct and retain their actual timestamps.
    unique={}
    for f in sections['awc']+sections['synoptic']+sections['mping']:
        props=f['properties']
        key=(props['source'],str(props['id']).upper(),
             props['observed_time'] if props['source']=='mping' else when.strftime('%Y%m%d%H'))
        unique[key]=f
    awc_counts={country:sum(f['properties'].get('provider')=='awc_global' and
                            f['properties'].get('country')==country
                            for f in unique.values()) for country in ('CA','MX')}
    if targeted_awc and any(awc_counts.values()):
        LOG.info('AWC CA/MX supplemental METARs after station dedup: CA=%d MX=%d',awc_counts['CA'],awc_counts['MX'])
    return {'type':'FeatureCollection','schema':SCHEMA,
            'valid_time':when.isoformat().replace('+00:00','Z'),
            'window_minutes':args.window_minutes,
            'provider_status':{src:('stale' if any(x.startswith(src+':') for x in failures) else ('disabled' if src=='awc' and not enabled else ('partial' if src=='synoptic' and getattr(sections.get(src),'failed_countries',()) else 'ok')))
                               for src in ('awc','synoptic','mping')},
            'synoptic_coverage':{'countries_queried':list(SYNOPTIC_COUNTRIES),
                                 'countries_failed':list(getattr(sections.get('synoptic'),'failed_countries',())),
                                 'stations_by_country':getattr(sections.get('synoptic'),'station_counts',{}),
                                 'reports_by_country':getattr(sections.get('synoptic'),'report_counts',{}),
                                 'excluded_by_country':getattr(sections.get('synoptic'),'excluded_by_country',{}),
                                 'networks_by_country':getattr(sections.get('synoptic'),'networks_by_country',{}),
                                 'awc_supplement_by_country':awc_counts},
            'features':list(unique.values())},failures



def path_for_hour(root, when):
    return root / 'ptype_observations' / (when.strftime('%Y%m%d%H') + '.json')


def atomic_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    staging = path.with_suffix(path.suffix + '.incoming')
    staging.write_text(json.dumps(payload, separators=(',',':'), ensure_ascii=True) + '\n',encoding='utf8')
    staging.replace(path)
    path.chmod(0o644)  # Public data file; credentials remain private in secrets file.


def safe_publish(path, args, *, remote_ready=False):
    host, remote = args.publish_host, args.publish_dir
    if not re.fullmatch(r'[\w.@-]+', host) or not remote.startswith('/') or not re.fullmatch(r'[/\w.\-]+',remote):
        raise ValueError('Unsafe publishing destination')
    dest = remote.rstrip('/') + '/ptype_observations'
    remote_tmp = '.' + path.name + '.incoming'
    # A batch may contain up to 168 hours. Create the directory once, then
    # keep each individual file atomic (.incoming -> final path).
    with publish_transport.session():
        if not remote_ready:
            publish_transport.run(['ssh',host,'mkdir -p '+dest+' && chmod 755 '+dest],check=True,timeout=90)
        publish_transport.run(['scp','-q',str(path),host+':'+dest+'/'+remote_tmp],check=True,timeout=90)
        publish_transport.run(['ssh',host,'mv '+dest+'/'+remote_tmp+' '+dest+'/'+path.name+' && chmod 644 '+dest+'/'+path.name],check=True,timeout=90)
    return True


@perf_monitor.monitored('ptype_observations')
def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date',help='YYYYMMDD for a specific valid UTC date')
    p.add_argument('--hour',type=int,help='UTC valid hour (0-23), requires --date')
    p.add_argument('--lookback-hours',type=int,default=3,help='Recent completed valid hours to refresh (cron default 3)')
    p.add_argument('--start',help='UTC first valid hour (YYYYMMDDHH), for a bounded backfill')
    p.add_argument('--end',help='UTC final valid hour (YYYYMMDDHH), inclusive; requires --start')
    p.add_argument('--window-minutes',type=int,default=30,help='Symmetric matching window (default +/-30 minutes)')
    p.add_argument('--output-root',type=Path,default=Path('zarr'))
    p.add_argument('--publish',action='store_true',help='Publish sanitized GeoJSON to the configured web server')
    p.add_argument('--rights-confirmed',action='store_true',help='Affirm permission to publicly display both provider datasets')
    p.add_argument('--publish-host',default='thultquist@rzdm.ncep.noaa.gov')
    p.add_argument('--publish-dir',default='/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data')
    p.add_argument('--dry-run',action='store_true')
    a=p.parse_args(argv)
    perf_monitor.record_event('run_config', workflow='ptype_observations',
        lookback_hours=a.lookback_hours, window_minutes=a.window_minutes,
        publish=bool(a.publish), dry_run=bool(a.dry_run))
    if a.publish and not a.rights_confirmed:
        p.error('Public publication requires --rights-confirmed (confirm both provider licenses first).')
    if not 1 <= a.window_minutes <= 120 or not 1 <= a.lookback_hours <= 48:
        p.error('Out-of-range window/lookback')
    if (a.date is None) != (a.hour is None):
        p.error('--date and --hour are required together')
    if (a.start is None) != (a.end is None):p.error('--start and --end are required together')
    if a.start and a.date:p.error('Use either --date/--hour or --start/--end')
    now=dt.datetime.now(UTC)
    if a.start:
        first=dt.datetime.strptime(a.start,'%Y%m%d%H').replace(tzinfo=UTC)
        last=dt.datetime.strptime(a.end,'%Y%m%d%H').replace(tzinfo=UTC)
        delta=int((last-first).total_seconds()/3600)
        if delta<0 or delta>167:p.error('Historical backfill must be 1–168 consecutive UTC hours')
        times=[first+dt.timedelta(hours=i) for i in range(delta+1)]
    elif a.date:
        if not 0<=a.hour<=23:p.error('--hour must be 0-23')
        start=dt.datetime.strptime(a.date,'%Y%m%d').replace(tzinfo=UTC,hour=a.hour)
        times=[start]
    else:
        # Poll the live hour immediately. Re-publish atomically as reports arrive.
        latest=now.replace(minute=0,second=0,microsecond=0)
        times=[latest-dt.timedelta(hours=n) for n in range(a.lookback_hours)]
    failed_hours = []
    completed_hours = 0
    remote_dir_ready = False
    # Reuse one private SSH connection for the entire observation upload batch.
    with publish_transport.session() if a.publish and not a.dry_run else nullcontext():
        for valid_hour in times:
            if valid_hour>now:
                LOG.info('Skip future valid hour %s',valid_hour);continue
            path=path_for_hour(a.output_root,valid_hour)
            if a.dry_run:
                print('Would fetch UTC valid hour',valid_hour.isoformat(),'->',path.name)
                continue
            old=None
            if path.is_file():
                try:
                    prior=json.loads(path.read_text(encoding='utf8'))
                    if prior.get('schema') in LEGACY_SCHEMAS:old=prior
                except (ValueError,OSError): pass
            try:
                data, failures=build_hour(valid_hour,a,old)
                atomic_json(path,data)
                print('Observations',valid_hour.isoformat(),'Synoptic',sum(f['properties']['source']=='synoptic' for f in data['features']),
                      'mPING',sum(f['properties']['source']=='mping' for f in data['features']))
                for issue in failures:LOG.warning('%s %s',valid_hour,issue)
                if all(v=='stale' for v in data['provider_status'].values()):LOG.error('%s both providers stale; investigate token/key/network before interpreting empty reports',valid_hour)
                if a.publish:remote_dir_ready=safe_publish(path,a,remote_ready=remote_dir_ready)
                completed_hours += 1
            except Exception as exc:
                # A single historical hour (often API time-range/authorization
                # failure) must not abort the remaining 168-hour case backfill.
                # Leave the failed hour absent rather than publish a false zero.
                failed_hours.append((valid_hour, str(exc)))
                LOG.error('%s observation update failed: %s',valid_hour,exc)
    if failed_hours:
        LOG.error('Observation run: %d succeeded; %d failed. First failed UTC hour: %s. '
                  'Retry the failed valid hours after resolving the provider/publish error.',
                  completed_hours,len(failed_hours),failed_hours[0][0].strftime('%Y%m%d%H'))
    return 1 if failed_hours else 0

if __name__=='__main__':
    logging.basicConfig(level=logging.INFO,format='%(levelname)s: %(message)s')
    sys.exit(main())
