#!/usr/bin/env python3
"""Publish compact, *diagnostic* F000 MSLP low-center snapshots for overlay histories.

Read-only w.r.t. generated surface-weather files, original Zarr, and gettrk archives.
Produces separate hourly RAP and synoptic GFSv16 F000 center series; the viewer
links centers conservatively within a selected cycle. Not official GFDL tracks.
Python 3.6 compatible. Run AFTER surface_weather_analysis.py finishes.
"""
from __future__ import print_function
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import tempfile

UTC=dt.timezone.utc
SOURCES = {
 'rap_surface':(re.compile(r'^analysis_rap_surface_(\d{10})\.geojson$'),1),
 'gfs_v16':(re.compile(r'^gfs_v16_(\d{8})_(00|06|12|18)00_f000\.geojson$'),6),
}

def atomic_json(path, data):
    path.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.',suffix='.tmp',dir=str(path.parent))
    try:
        with os.fdopen(fd,'w') as f:
            json.dump(data,f,separators=(',',':'),allow_nan=False)
            f.write('\n')
            f.flush();os.fchmod(f.fileno(),0o644)
        os.replace(tmp,str(path))
    finally:
        if os.path.exists(tmp):os.unlink(tmp)

def build(root,out,days=10,now=None):
    now=now or dt.datetime.now(UTC)
    results=[]
    if not root.is_dir():raise ValueError('Surface-weather directory does not exist: '+str(root))
    for source,(pattern,cadence) in SOURCES.items():
        records={};skipped=0
        for path in root.iterdir():
            m=pattern.match(path.name)
            if not m or not path.is_file():continue
            stamp=''.join(m.groups())
            try:
                valid=dt.datetime.strptime(stamp,'%Y%m%d%H').replace(tzinfo=UTC)
                if not now-dt.timedelta(days=days)<=valid<=now:continue
                obj=json.loads(path.read_text(encoding='utf8'))
                meta=obj.get('metadata',{})
                if meta.get('schema')!='evu-surface-weather-1':raise ValueError('unexpected metadata schema')
                if meta.get('forecast_hour')!=0:raise ValueError('not an F000 snapshot')
                # Strictly require matching native analysis source / source cycle.
                want=('analysis_'+source if source=='rap_surface' else source)
                if meta.get('source_model')!=want:raise ValueError('wrong source_model')
                centers=[]
                for feature in obj.get('features',[]):
                    prop=feature.get('properties') or {}
                    if prop.get('type')!='low' or feature.get('geometry',{}).get('type')!='Point':continue
                    xy=feature['geometry'].get('coordinates',[])
                    if len(xy)!=2:continue
                    lon,lat=map(float,xy)
                    pressure=float(prop.get('pressure_hpa'))
                    prominence=float(prop.get('prominence_hpa',0))
                    if not (-180<=lon<=360 and -90<=lat<=90 and 900<pressure<1100):continue
                    centers.append({'lon':round(lon,4),'lat':round(lat,4),
                        'mslp_hpa':round(pressure,1),'prominence_hpa':round(prominence,2)})
                # An empty points array is positive evidence that this F000 was checked.
                records[valid.strftime('%Y-%m-%dT%H:%M:%SZ')]={'time':valid.strftime('%Y-%m-%dT%H:%M:%SZ'),
                    'points':centers,'source_file':path.name}
            except (OSError,ValueError,TypeError,KeyError,IndexError) as exc:
                skipped+=1
                print('WARNING: skipped {}: {}'.format(path.name,exc))
        # Atomic overwrite even with no records: browser must distinguish a
        # legitimately empty checked snapshot from no published F000 analysis.
        data={'schema':'omd-evu-f000-low-centers-1','source_kind':'analysis_f000',
           'source':source,'algorithm':'evu-surface-weather-synoptic-centers',
           'description':'Experimental center association; NOT official GFDL gettrk tracks or observations',
           'cadence_hours':cadence,'created_utc':now.strftime('%Y-%m-%dT%H:%M:%SZ'),
           'snapshots':[records[k] for k in sorted(records)]}
        dest=out/('analysis_f000_'+source+'.json')
        atomic_json(dest,data)
        results.append((source,len(records),sum(len(r['points']) for r in records.values()),skipped,str(dest)))
    return results

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--surface-weather-root',type=Path,required=True)
    p.add_argument('--output-root',type=Path,required=True,help='Zarr output root containing low_tracks/')
    p.add_argument('--days',type=int,default=10)
    a=p.parse_args()
    if not 2<=a.days<=60:p.error('--days must be 2..60')
    for row in build(a.surface_weather_root,a.output_root/'low_tracks',a.days):
        print('F000 snapshots source={} hours={} lows={} skipped={} file={}'.format(*row))
if __name__=='__main__':main()
