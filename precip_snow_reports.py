#!/usr/bin/env python3
"""Collect time-qualified CoCoRaHS daily and METAR precipitation point reports.

No zero-filled missing observations and no snow-depth-as-snowfall inference.
CoCoRaHS is published with attribution; Synoptic METAR precipitation must be
explicitly licensed/authorized by site configuration. No secrets in logs/JSON.
"""
from __future__ import annotations
import argparse, calendar, csv, datetime as dt, gzip, io, json, math, os, re, sys
from pathlib import Path
from contextlib import nullcontext
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
import publish_transport

UTC=dt.timezone.utc
SCHEMA='omd-evu-precip-snow-reports-1'
# Active operational domains: CONUS, Alaska, Hawaii and Puerto Rico.
# This is distinct from the optional Synoptic rectangular CONUS request.
BBOX=(-125.,24.,-66.,50.)
US_DOMAINS=(BBOX,(-180.,50.,-129.,73.),(-162.,18.,-153.,24.),(-68.,17.,-65.,19.))
COCORAHS='https://data.cocorahs.org/cocorahs/export/exportreports.aspx'
SYNOPTIC='https://api.synopticdata.com/v2/stations/precip'
SYNOPTIC_SERIES='https://api.synopticdata.com/v2/stations/timeseries'
AWC_CACHE='https://aviationweather.gov/data/cache/metars.cache.csv.gz'
DEST='precip_snow_reports'
MAX_BYTES=30_000_000


def request(url, *, csv_data=False):
    try:
        with urlopen(Request(url,headers={'User-Agent':'OMD-EVU-ObservationReports/1.0',
                 'Accept':'text/csv' if csv_data else 'application/json'}),timeout=45) as response:
            raw=response.read(MAX_BYTES+1)
            if len(raw)>MAX_BYTES:raise ValueError('Observation feed response exceeds safety limit')
        return raw.decode('utf-8-sig',errors='replace') if csv_data else json.loads(raw)
    except HTTPError as exc:raise RuntimeError('Observation provider HTTP '+str(exc.code)) from None
    except URLError:raise RuntimeError('Observation provider request failed') from None


def name(text):return re.sub(r'[^a-z0-9]','',str(text).lower())

def pick(row,*aliases):
    for a in aliases:
        v=row.get(name(a))
        if v is not None:return v
    return None

def amount(raw,max_value):
    if raw is None:return None,False
    s=str(raw).strip().upper()
    if s in ('T','TRACE'):return 0.,True
    if s in ('','NA','N/A','M','MM','--','*','NULL','NONE'):return None,False
    try:v=float(s)
    except (ValueError,TypeError):return None,False
    if not math.isfinite(v) or v<0 or v>max_value:return None,False
    return round(v,3),False

def coords(row):
    try:
        lat=float(pick(row,'Latitude','Lat'))
        lon=float(pick(row,'Longitude','Lon','Long'))
    except (TypeError,ValueError):return None
    if not(math.isfinite(lat) and math.isfinite(lon) and any(b[0]<=lon<=b[2] and b[1]<=lat<=b[3] for b in US_DOMAINS)):return None
    return [round(lon,5),round(lat,5)]

# The CoCoRaHS export supplies local observation times at many stations, but
# its date-only CSV often omits a UTC offset. Use an explicit offset first;
# otherwise resolve a named station timezone or a single-timezone US state.
# Ambiguous multi-timezone states without an explicit timezone are not assigned
# a guessed hour. Geographic estimates are labeled in the published metadata.
_STATE_ZONE={
 'CT':'America/New_York','DC':'America/New_York','DE':'America/New_York',
 'GA':'America/New_York','MA':'America/New_York','MD':'America/New_York',
 'ME':'America/New_York','NH':'America/New_York','NJ':'America/New_York',
 'NY':'America/New_York','NC':'America/New_York','OH':'America/New_York',
 'PA':'America/New_York','RI':'America/New_York','SC':'America/New_York',
 'VT':'America/New_York','VA':'America/New_York','WV':'America/New_York',
 'AL':'America/Chicago','AR':'America/Chicago','IA':'America/Chicago',
 'IL':'America/Chicago','LA':'America/Chicago','MN':'America/Chicago',
 'MO':'America/Chicago','MS':'America/Chicago','OK':'America/Chicago',
 'WI':'America/Chicago','CO':'America/Denver','MT':'America/Denver',
 'NM':'America/Denver','UT':'America/Denver','WY':'America/Denver',
 'AZ':'America/Phoenix','CA':'America/Los_Angeles',
 'NV':'America/Los_Angeles','WA':'America/Los_Angeles',
 'HI':'Pacific/Honolulu','PR':'America/Puerto_Rico',
}
_FIXED_OFFSETS={'EST':-5,'EDT':-4,'CST':-6,'CDT':-5,'MST':-7,
                'MDT':-6,'PST':-8,'PDT':-7,'AKST':-9,'AKDT':-8,
                'HST':-10,'AST':-4,'UTC':0,'GMT':0}

def parse_datetime_utc(value):
    if value is None:return None
    text=str(value).strip()
    if not text:return None
    try:
        value=dt.datetime.fromisoformat(text.replace('Z','+00:00'))
        if value.tzinfo is not None:return value.astimezone(UTC)
    except (ValueError,TypeError):pass
    return None

def _us_dst(local_date):
    # US daylight saving: 2nd Sunday in March to 1st Sunday in November.
    y=local_date.year
    mar=8+(6-calendar.weekday(y,3,8))%7
    nov=1+(6-calendar.weekday(y,11,1))%7
    return dt.date(y,3,mar)<=local_date<dt.date(y,11,nov)

def _zone_for(place,local_date):
    if place in _FIXED_OFFSETS:return dt.timezone(dt.timedelta(hours=_FIXED_OFFSETS[place]))
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo(place)
    except (ImportError,KeyError):
        try:
            from backports.zoneinfo import ZoneInfo
            return ZoneInfo(place)
        except (ImportError,KeyError):pass
    # Compatibility fallback for WCOSS installations without zoneinfo.
    offsets={'America/New_York':-5,'America/Chicago':-6,
             'America/Denver':-7,'America/Los_Angeles':-8,
             'America/Anchorage':-9,'America/Phoenix':-7,
             'Pacific/Honolulu':-10,'America/Puerto_Rico':-4}
    if place not in offsets:return None
    hours=offsets[place]+int(_us_dst(local_date) and place not in
               ('America/Phoenix','Pacific/Honolulu','America/Puerto_Rico'))
    return dt.timezone(dt.timedelta(hours=hours))

def cocorahs_end_utc(row,local_date,station):
    for key in ('EndUTC','EndTimeUTC','ObservationUTC','ObservationTimeUTC',
                'ReportTimeUTC','ObsDateTimeUTC','ObsDateTime'):
        value=parse_datetime_utc(pick(row,key))
        if value:return value,'provider-utc'
    raw=pick(row,'ObservationTime','ObsTime','Time','ReportTime','ObsDateTime')
    if not raw:return None,'not-recorded'
    explicit=parse_datetime_utc(raw)
    if explicit:return explicit,'explicit-offset'
    local_time=str(raw).strip()
    # Time-only values may have explicit Z/offset suffix; attach the local date.
    if re.search(r'(?:Z|[+-]\d{2}:?\d{2})$',local_time,re.I):
        value=parse_datetime_utc(local_date.isoformat()+'T'+local_time)
        if value:return value,'explicit-offset'
    # Parse ordinary local wall-clock times such as 07:00, 7:00 AM,
    # or ISO timestamp lacking timezone; never use submission time.
    clock=None
    try:
        naive=dt.datetime.fromisoformat(local_time)
        clock=naive.time()
    except ValueError:
        for pattern in ('%H:%M:%S','%H:%M','%I:%M %p','%I:%M:%S %p','%I %p'):
            try:clock=dt.datetime.strptime(local_time.upper(),pattern).time();break
            except ValueError:pass
    if clock is None:return None,'invalid-local-time'
    zone_label=str(pick(row,'TimeZone','TZ','StationTimeZone','IANATimeZone') or '').strip()
    tz_source='station-timezone' if zone_label else 'single-zone-state'
    if not zone_label:
        state=str(pick(row,'State','StateCode','Province') or station.split('-',1)[0]).strip().upper()
        zone_label=_STATE_ZONE.get(state,'')
        if state=='FL':
            # Panhandle is Central, most of the peninsula Eastern; leave
            # the transition zone near the Apalachicola River unresolved.
            try:lon=float(pick(row,'Longitude','Lon','Long'))
            except (TypeError,ValueError):lon=None
            if lon is not None:
                if lon<-85.5:zone_label='America/Chicago'
                elif lon>-85.0:zone_label='America/New_York'
    tz=_zone_for(zone_label,local_date) if zone_label else None
    if tz is None:return None,'ambiguous-timezone'
    local=dt.datetime.combine(local_date,clock).replace(tzinfo=tz)
    return local.astimezone(UTC),tz_source


def utc_label(value):return value.astimezone(UTC).isoformat().replace('+00:00','Z')


def valid_synoptic_payload(payload):
    code=str((payload.get('SUMMARY') or {}).get('RESPONSE_CODE'))
    if code not in ('1','2'):
        raise ValueError('Synoptic API response not successful (code '+code+')')


def snow_value_in(value,unit):
    try:value=float(value)
    except (ValueError,TypeError):return None
    if not math.isfinite(value) or value<0:return None
    unit=str(unit or 'mm').lower().strip()
    if unit in ('mm','millimeter','millimeters'):value/=25.4
    elif unit in ('cm','centimeter','centimeters'):value/=2.54
    elif unit in ('in','inch','inches'):pass
    else:return None
    return round(value,2) if value<=250 else None


def parse_synoptic_snow(payload,when):
    """Use explicit 24h snowfall and instantaneous snow depth, never inferred snow."""
    valid_synoptic_payload(payload)
    results=[];units=payload.get('UNITS') or {}
    for station in payload.get('STATION',[]):
        if station.get('RESTRICTED') not in (False,0,'0','false','False',None):continue
        if str(station.get('MNET_ID','1'))!='1':continue
        point=coords({'latitude':station.get('LATITUDE'),'longitude':station.get('LONGITUDE')})
        if not point:continue
        obs=station.get('OBSERVATIONS') or {};dates=obs.get('date_time') or []
        stid=str(station.get('STID',''))[:30]
        if not stid or not isinstance(dates,list):continue
        for var,property_name,hours in (('snow_depth','snow_depth_in',None),
                                         ('snow_accum_24_hour','snowfall_in',24)):
            options=[]
            for key,values in obs.items():
                if not re.fullmatch(re.escape(var)+r'_set_\d+',key) or not isinstance(values,list):continue
                for stamp,raw in zip(dates,values):
                    measured=parse_datetime_utc(stamp)
                    if not measured or abs((when-measured).total_seconds())>30*60:continue
                    value=snow_value_in(raw,units.get(var,'mm'))
                    if value is None:continue
                    options.append((abs((when-measured).total_seconds()),measured,value))
            if not options:continue
            _,measured,value=min(options)
            properties={'source':'metar','provider':'Synoptic Data (ASOS/AWOS)',
                        'station':stid,'station_name':str(station.get('NAME',''))[:90],
                        'end_utc':utc_label(measured),'sample_utc':utc_label(measured),
                        'time_basis':'UTC','report_type':var,
                        property_name:value}
            if hours:properties['period_hours']=hours
            results.append({'type':'Feature','geometry':{'type':'Point','coordinates':point},
                            'properties':properties})
    return results


def get_synoptic_snow(when,token):
    params={'token':token,'network':'1',
            'start':(when-dt.timedelta(minutes=30)).strftime('%Y%m%d%H%M'),
            'end':(when+dt.timedelta(minutes=5)).strftime('%Y%m%d%H%M'),
            'vars':'snow_depth,snow_accum_24_hour',
            'obtimezone':'UTC','units':'precip|mm','output':'json','showemptystations':'0'}
    return parse_synoptic_snow(request(SYNOPTIC_SERIES+'?'+urlencode(params)),when)


def parse_cocorahs(content,date):
    rows=list(csv.DictReader(io.StringIO(content)))
    if not rows:raise ValueError('No usable CoCoRaHS reports; daily export empty')
    head={name(k) for k in rows[0] if k}
    if not (head&{'latitude','lat'}) or not(head&{'longitude','lon','long'}):
        raise ValueError('CoCoRaHS CSV lacks station coordinates; refusing an empty report')
    if not(head&{'totalprecip','precip','gaugecatch','totalprecipin','gaugecatchin','totalprecipamt','totalprecipin','precipitation'}):
        raise ValueError('CoCoRaHS CSV format changed: precipitation header not recognized')
    features=[];seen=set()
    for raw in rows:
        r={name(k):v for k,v in raw.items() if k}
        xy=coords(r)
        if not xy:continue
        station=str(pick(r,'StationNumber','Station Number','Station ID','StationID') or '')[:48]
        if not station:continue
        reportdate=str(pick(r,'ObservationDate','ObsDate','Observation Date','Obs Date','Date') or date.isoformat())
        # Export filters by report date, but do not infer its local time zone.
        # CoCoRaHS gauge observations are 24h totals ending at local reading.
        for_day=re.search(r'(\d{4}-\d\d-\d\d)|(\d{1,2}/\d{1,2}/\d{4})',reportdate)
        if not for_day:continue
        rawday=for_day.group(0)
        try:parsed=dt.date.fromisoformat(rawday) if '-' in rawday else dt.datetime.strptime(rawday,'%m/%d/%Y').date()
        except ValueError:continue
        if parsed!=date:continue
        key=(station,parsed.isoformat())
        if key in seen:continue
        seen.add(key)
        precip,precip_trace=amount(pick(r,'TotalPrecip','TotalPrecipAmt','GaugeCatch','TotalPrecipIn','GaugeCatchIn','Precipitation','Precip'),70)
        snow,snow_trace=amount(pick(r,'NewSnowDepth','NewSnowDepthIn','DepthOfSnowfall','NewSnow','NewSnowIn','24hrSnowfall','Snowfall'),250)
        swe,swe_trace=amount(pick(r,'NewSnowSWE','WaterContentOfSnowfall','NewSnowWater','SnowfallSWE'),70)
        depth,depth_trace=amount(pick(r,'TotalSnowDepth','TotalSnowDepthIn','DepthOfSnowOnGround','SnowDepth','TotalSnow'),250)
        if all(x is None for x in (precip,snow,swe,depth)):continue
        # Convert station-local observation time to the real UTC valid hour.
        # A date-only report stays archived without a plotted valid hour.
        observed_end,time_origin=cocorahs_end_utc(r,parsed,station)
        utc_end=utc_label(observed_end) if observed_end else None
        props={'source':'cocorahs','station':station,
               'station_name':str(pick(r,'StationName','Station Name') or '')[:90],
               'report_date':parsed.isoformat(),'report_local_time':str(pick(r,'ObservationTime','ObsTime','Time') or '')[:30],
               'period_hours':24,'time_basis':time_origin,'report_type':'daily'}
        if utc_end:props['end_utc']=utc_end
        for val,trace,key in ((precip,precip_trace,'precip_in'),(snow,snow_trace,'snowfall_in'),
                              (swe,swe_trace,'snow_swe_in'),(depth,depth_trace,'snow_depth_in')):
            if val is not None:props[key]=val
            if trace:props[key+'_trace']=True
        features.append({'type':'Feature','geometry':{'type':'Point','coordinates':xy},'properties':props})
    if not features:raise ValueError('No usable CoCoRaHS reports; source format may have changed')
    return features


def parse_metar_synoptic(payload,when):
    valid_synoptic_payload(payload)
    result=[];seen=set()
    for station in payload.get('STATION',[]):
        if station.get('RESTRICTED') not in (False,0,'0','false','False',None):continue
        if str(station.get('MNET_ID','1'))!='1':continue
        xy=coords({'latitude':station.get('LATITUDE'),'longitude':station.get('LONGITUDE')})
        if not xy:continue
        stid=str(station.get('STID',''))[:30]
        items=station.get('OBSERVATIONS',{}).get('precipitation',[])
        if not isinstance(items,list):continue
        for item in items:
            try:interval=float(item.get('accum_hours',item.get('interval')));total=float(item['total'])
            except (KeyError,TypeError,ValueError):continue
            hours=round(interval)
            if hours not in (1,3,6,24,48) or abs(interval-hours)>.01 or not 0<=total<=1500 or not math.isfinite(total):continue
            # 'pmode=last' is explicitly end-anchored; nevertheless reject
            # metadata whose last sample is too far from requested valid time.
            end=item.get('last_report')
            if not end:continue
            try:sample=dt.datetime.fromisoformat(str(end).replace('Z','+00:00')).astimezone(UTC)
            except ValueError:continue
            if sample>when+dt.timedelta(minutes=2) or sample<when-dt.timedelta(minutes=30):continue
            key=(stid,hours)
            if key in seen:continue
            seen.add(key)
            props={'source':'metar','station':stid,'station_name':str(station.get('NAME',''))[:90],
                'end_utc':utc_label(when),
                'last_sample_utc':utc_label(sample),
                'provider':'Synoptic Data (ASOS/AWOS)',
                'period_hours':hours,'precip_in':round(total/25.4,3),
                'count':int(item.get('count') or 0),'report_type':str(item.get('report_type',''))[:40],
                'time_basis':'UTC derived accumulation'}
            result.append({'type':'Feature','geometry':{'type':'Point','coordinates':xy},'properties':props})
    return result


def get_cocorahs(date):
    params={'ReportType':'Daily','Format':'CSV','StartDate':date.isoformat(),
            'EndDate':date.isoformat(),'Units':'English'}
    return parse_cocorahs(request(COCORAHS+'?'+urlencode(params),csv_data=True),date)


def get_metar(when,token):
    params={'token':token,'network':'1',
      'end':when.strftime('%Y%m%d%H%M'),'pmode':'last','accum_hours':'1,3,6,24,48',
      'output':'json','obtimezone':'UTC','units':'precip|mm','showemptystations':'0'}
    return parse_metar_synoptic(request(SYNOPTIC+'?'+urlencode(params)),when)



def request_awc_cache():
    # The AWC cache is recommended for bulk METAR use and avoids the
    # 400-station per-API-request ceiling. It contains recent observations,
    # so the cron archives each valid UTC hour as it becomes available.
    try:
        with urlopen(Request(AWC_CACHE,headers={'User-Agent':'OMD-EVU-QuantitativeReports/1.0'}),timeout=50) as r:
            compressed=r.read(30_000_001)
        if len(compressed)>30_000_000:raise ValueError('AWC cache exceeds compressed safety cap')
        with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as g:
            content=g.read(90_000_001)
        if len(content)>90_000_000:raise ValueError('AWC cache exceeds expanded safety cap')
        return content.decode('utf8',errors='replace')
    except (HTTPError,URLError) as exc:
        raise RuntimeError('Public AWC METAR cache unavailable: '+type(exc).__name__) from None


def parse_awc_metar_cache(content,now):
    """Parse numeric METAR amounts from decoded columns and explicit remarks.

    Never infer liquid precipitation or snowfall from weather-type codes.

    Pxxxx: 1-hour precipitation, hundredths inches.
    6xxxx: 3- or 6-hour precipitation at corresponding synoptic report time.
    7xxxx: 24-hour precipitation.
    4/sss: total snow on ground in inches (not snowfall).
    SNINCR i/t: one-hour snow depth increase and current total depth. This
    is displayed as depth increase, not fresh snowboard snowfall.
    """
    lines=content.splitlines()
    start=next((i for i,line in enumerate(lines[:40]) if
        'raw_text' in line.lower() and 'station_id' in line.lower() and
        'latitude' in line.lower() and 'longitude' in line.lower()),None)
    if start is None:raise ValueError('AWC METAR cache CSV header unrecognized')
    reader=csv.DictReader(lines[start:]);groups={};unique={}
    for row in reader:
        rec={name(k):v for k,v in row.items() if k}
        xy=coords(rec)
        if not xy:continue
        station=str(pick(rec,'station_id','stationId','station') or '').strip()[:24]
        raw=str(pick(rec,'raw_text','rawText') or '').strip().upper()
        if not station:continue
        when_raw=pick(rec,'observation_time','observationTime')
        try:
            when=dt.datetime.fromisoformat(str(when_raw).replace('Z','+00:00')).astimezone(UTC)
        except (TypeError,ValueError):continue
        if not now-dt.timedelta(hours=5)<=when<=now+dt.timedelta(minutes=10):continue
        remarks=raw.split(' RMK ',1)[-1] if ' RMK ' in raw else ''
        period={}
        # The NOAA AWC cache supplies decoded observation columns even when a
        # numeric remark is absent or formatted unexpectedly. These are
        # reported totals, not weather-type inference. Prefer explicit
        # remarks when both sources are present.
        for hours,columns in ((1,('precip_in','precipitation_in')),
                              (3,('pcp3hr_in','precip3hr_in')),
                              (6,('pcp6hr_in','precip6hr_in')),
                              (24,('pcp24hr_in','precip24hr_in'))):
            value,trace=amount(pick(rec,*columns),70.)
            if value is not None:
                period[hours]=(value, 'NOAA AWC decoded '+str(hours)+'-hour METAR precipitation', trace)
        p=re.search(r'(?<!\w)P(\d{4})(?!\w)',remarks)
        if p:period[1]=(int(p.group(1))/100.,'METAR P 1-hour precipitation',p.group(1)=='0000')
        six=re.search(r'(?<!\w)6(\d{4})(?!\w)',remarks)
        # 3-hour summaries occur at 03/09/15/21Z; 6-hour at 00/06/12/18Z.
        if six and when.hour%3==0:
            period[6 if when.hour%6==0 else 3]=(int(six.group(1))/100.,'METAR 3/6-hour precipitation',False)
        seven=re.search(r'(?<!\w)7(\d{4})(?!\w)',remarks)
        if seven:period[24]=(int(seven.group(1))/100.,'METAR 24-hour precipitation',False)
        snow_incr=re.search(r'(?<!\w)SNINCR\s+(\d{1,3})/(\d{1,3})(?!\w)',remarks)
        snow_depth=re.search(r'(?<!\w)4/(\d{3})(?!\w)',remarks)
        # AWC CSV 'snow_in' is total depth on the ground, NOT new snowfall.
        decoded_depth,_=amount(pick(rec,'snow_in'),250.)
        stamp=when.isoformat().replace('+00:00','Z');hour=when.strftime('%Y%m%d%H')
        base={'source':'metar','provider':'NOAA Aviation Weather Center',
              'station':station,'report_date':when.date().isoformat(),
              'end_utc':stamp,'sample_utc':stamp,'time_basis':'UTC','raw_report':raw[:420]}
        records=[]
        for hours,(value,kind,trace) in period.items():
            if not 0<=value<=70:continue
            props={**base,'period_hours':hours,'precip_in':round(value,3),
                   'report_type':kind}
            if trace:props['precip_in_trace']=True
            records.append(props)
        if snow_depth or snow_incr or decoded_depth is not None:
            depth=int(snow_depth.group(1)) if snow_depth else int(snow_incr.group(2)) if snow_incr else decoded_depth
            if 0<=depth<=250:
                records.append({**base,'snow_depth_in':depth,
                     'report_type':'METAR measured snow depth (4/sss)' if snow_depth else
                        'METAR SNINCR total depth' if snow_incr else 'AWC decoded snow depth on ground'})
        if snow_incr:
            inc=int(snow_incr.group(1))
            if 0<=inc<=100:
                records.append({**base,'snowfall_in':inc,'period_hours':1,
                  'snowfall_is_depth_increase':True,
                  'report_type':'METAR SNINCR one-hour snow depth increase (not snowboard snowfall)'})
        for props in records:
            measure='snowfall' if 'snowfall_in' in props else 'depth' if 'snow_depth_in' in props else 'precip'
            key=(hour,station,measure,props.get('period_hours',0))
            prior=unique.get(key)
            if prior and prior['properties']['end_utc']>=stamp:continue
            unique[key]={'type':'Feature','geometry':{'type':'Point','coordinates':xy},'properties':props}
    for (hour,_,_,_),feature in unique.items():groups.setdefault(hour,[]).append(feature)
    return groups


def merge_hourly(path,new_features):
    prior=[]
    if path.exists():
        try:
            obj=json.loads(path.read_text())
            if obj.get('schema')==SCHEMA and obj.get('type')=='FeatureCollection':
                prior=obj.get('features',[])
        except (ValueError,OSError):pass
    def ident(f):
        p=f.get('properties',{});what='snowfall' if 'snowfall_in' in p else 'depth' if 'snow_depth_in' in p else 'precip'
        return (p.get('source'),p.get('station'),what,p.get('period_hours',0))
    combined={ident(f):f for f in prior if f.get('properties',{}).get('provider')!='NOAA Aviation Weather Center'}
    for f in new_features:
        key=ident(f);old=combined.get(key)
        if old and old.get('properties',{}).get('end_utc','')>f['properties'].get('end_utc',''):continue
        combined[key]=f
    return list(combined.values())

def atomic(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.parent.chmod(0o755)
    pending=path.with_suffix('.json.incoming')
    pending.write_text(json.dumps(data,separators=(',',':'),ensure_ascii=True)+'\n',encoding='utf8')
    pending.chmod(0o644)
    pending.replace(path)


def publish(path,host,destination,ready=False):
    if not re.fullmatch(r'[A-Za-z0-9_.@-]+',host) or not re.fullmatch(r'/[\w./-]+',destination):
        raise ValueError('Unsafe publication destination')
    target=destination.rstrip('/')+'/'+DEST+'/'+path.parent.name
    tmp='.'+path.name+'.incoming'
    with publish_transport.session():
        if not ready:publish_transport.run(['ssh',host,'mkdir -p '+target+' && chmod 755 '+target],check=True,timeout=90)
        publish_transport.run(['scp','-q',str(path),host+':'+target+'/'+tmp],check=True,timeout=90)
        publish_transport.run(['ssh',host,'chmod 644 '+target+'/'+tmp+' && mv '+target+'/'+tmp+' '+target+'/'+path.name],check=True,timeout=90)
    return True


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output-root',type=Path,default=Path('zarr'))
    p.add_argument('--lookback-days',type=int,default=3)
    p.add_argument('--metar-lookback-hours',type=int,default=6)
    p.add_argument('--start-hour',help='Historical case first UTC YYYYMMDDHH (requires --end-hour; max span 168 hours)')
    p.add_argument('--end-hour',help='Historical case final UTC YYYYMMDDHH (inclusive)')
    p.add_argument('--no-cocorahs',action='store_true')
    p.add_argument('--awc-metar',action='store_true',help='Legacy AWC CSV fallback; disabled by default')
    p.add_argument('--metar',action='store_true',help='Collect Synoptic METAR precip (token required)')
    p.add_argument('--metar-rights-confirmed',action='store_true',help='Affirm publication rights for Synoptic data')
    p.add_argument('--publish',action='store_true')
    p.add_argument('--publish-host',default='thultquist@rzdm.ncep.noaa.gov')
    p.add_argument('--publish-dir',default='/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data')
    p.add_argument('--dry-run',action='store_true')
    args=p.parse_args(argv)
    if not 1<=args.lookback_days<=7 or not 1<=args.metar_lookback_hours<=24:p.error('Invalid lookback')
    if args.metar and not os.getenv('SYNOPTIC_API_TOKEN'):p.error('SYNOPTIC_API_TOKEN required when --metar is set')
    if args.metar and args.publish and not args.metar_rights_confirmed:p.error('METAR publication requires --metar-rights-confirmed')
    today=dt.datetime.now(UTC).date();now=dt.datetime.now(UTC).replace(minute=0,second=0,microsecond=0)
    if bool(args.start_hour)!=bool(args.end_hour):p.error('--start-hour and --end-hour are required together')
    start_hour=end_hour=None
    if args.start_hour:
        try:
            start_hour=dt.datetime.strptime(args.start_hour,'%Y%m%d%H').replace(tzinfo=UTC)
            end_hour=dt.datetime.strptime(args.end_hour,'%Y%m%d%H').replace(tzinfo=UTC)
        except ValueError:p.error('--start-hour/--end-hour must be valid UTC YYYYMMDDHH')
        if end_hour<start_hour or end_hour-start_hour>dt.timedelta(hours=167):
            p.error('Historical observation windows must be ascending and at most 168 hours')
        if start_hour>now:p.error('Historical first hour cannot be in the future')
        end_hour=min(end_hour,now)
    if args.awc_metar and start_hour is not None:
        p.error('AWC bulk CSV is a recent-only legacy cache, not a historical time-window source')

    fails=0;total=0;ready={'daily':False,'hourly':False}
    with publish_transport.session() if args.publish and not args.dry_run else nullcontext():
        # CoCoRaHS is dated by station-local observation day. Include one
        # day on either side of a historical UTC window to capture offset
        # conversions without assigning a synthetic fixed 12Z timestamp.
        if start_hour is None:
            report_days=[today-dt.timedelta(days=i) for i in reversed(range(args.lookback_days))]
        else:
            first=start_hour.date()-dt.timedelta(days=1)
            last=end_hour.date()+dt.timedelta(days=1)
            report_days=[first+dt.timedelta(days=i) for i in range((last-first).days+1)]
        for day in report_days:

            if args.no_cocorahs:break
            path=args.output_root/DEST/'daily'/(day.strftime('%Y%m%d')+'.json')
            if args.dry_run:print('CoCoRaHS',day,'->',path);continue
            try:
                reports=get_cocorahs(day)
                data={'type':'FeatureCollection','schema':SCHEMA,'report_date':day.isoformat(),
                      'source':'CoCoRaHS CC BY 4.0','features':reports}
                atomic(path,data)
                if args.publish:ready['daily']=publish(path,args.publish_host,args.publish_dir,ready['daily'])
                print('CoCoRaHS',day,'reports',len(reports),flush=True);total+=1
            except Exception as e:
                # Today's CoCoRaHS reports may legitimately not have arrived
                # by the first UTC cron polls. Keep retrying without declaring
                # the otherwise successful hourly verification cron failed.
                if day==today and 'No usable CoCoRaHS reports' in str(e):
                    print('CoCoRaHS',day,'no reports published yet',flush=True)
                else:
                    print('CoCoRaHS',day,'failed:',str(e),file=sys.stderr);fails+=1
        if args.awc_metar:
            if args.dry_run:print('AWC METAR cache -> hourly report files')
            else:
                try:
                    grouped=parse_awc_metar_cache(request_awc_cache(),dt.datetime.now(UTC))
                    for hour,features in sorted(grouped.items()):
                        path=args.output_root/DEST/'hourly'/(hour+'.json')
                        value={'type':'FeatureCollection','schema':SCHEMA,'end_utc':hour+'00Z',
                            'source':'NOAA Aviation Weather Center METAR remarks','features':merge_hourly(path,features)}
                        atomic(path,value)
                        if args.publish:ready['hourly']=publish(path,args.publish_host,args.publish_dir,ready['hourly'])
                        total+=1
                    print('AWC METAR hours',len(grouped),'numeric reports',sum(map(len,grouped.values())),flush=True)
                except Exception as e:
                    print('AWC METAR failed:',str(e),file=sys.stderr);fails+=1
        if args.metar:
            if start_hour is None:
                report_hours=[now-dt.timedelta(hours=i) for i in reversed(range(args.metar_lookback_hours))]
            else:
                report_hours=[start_hour+dt.timedelta(hours=i) for i in range(int((end_hour-start_hour).total_seconds()//3600)+1)]
            for hour in report_hours:

                path=args.output_root/DEST/'hourly'/(hour.strftime('%Y%m%d%H')+'.json')
                if args.dry_run:print('METAR',hour,'->',path);continue
                try:
                    # Snow availability/entitlement is independent of derived
                    # precipitation; a failed snow endpoint must not suppress
                    # good precip observations (and vice versa).
                    reports=[];statuses={}
                    try:
                        rain=get_metar(hour,os.environ['SYNOPTIC_API_TOKEN'])
                        reports.extend(rain);statuses['precipitation']='ok'
                    except Exception as e:
                        statuses['precipitation']='failed'
                        print('Synoptic precipitation',hour,'failed:',str(e),file=sys.stderr)
                    try:
                        snow=get_synoptic_snow(hour,os.environ['SYNOPTIC_API_TOKEN'])
                        reports.extend(snow);statuses['snow']='ok'
                    except Exception as e:
                        statuses['snow']='failed'
                        print('Synoptic snow',hour,'not available:',str(e),file=sys.stderr)
                    if all(value=='failed' for value in statuses.values()):
                        raise RuntimeError('Both Synoptic quantitative endpoints unavailable')
                    data={'type':'FeatureCollection','schema':SCHEMA,
                         'end_utc':utc_label(hour),
                         'provider_status':statuses,
                         'source':'Synoptic Data ASOS/AWOS precipitation/snow',
                         'features':merge_hourly(path,reports)}
                    atomic(path,data)
                    if args.publish:ready['hourly']=publish(path,args.publish_host,args.publish_dir,ready['hourly'])
                    print('Synoptic METAR',hour,'amount/depth reports',len(reports),statuses,flush=True)
                    total+=1
                except Exception as e:
                    print('Synoptic METAR',hour,'failed:',str(e),file=sys.stderr);fails+=1
    print('Precipitation/snow report collection:',total,'completed,',fails,'failed',flush=True)
    return 1 if fails else 0

if __name__=='__main__':sys.exit(main())
