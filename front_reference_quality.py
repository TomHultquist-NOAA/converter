#!/usr/bin/env python3
"""Scientific geometry/coverage audit for NOAA frontal reference GeoJSON.

Read-only library/CLI; no inference of missing fronts outside analyzed coverage.
Python 3.6+ stdlib. Audits line geometry, labels and independently sampled
coverage, provides stable year-based development/validation/holdout partitions.
"""
from __future__ import print_function
import argparse
import collections
import json
import math
from pathlib import Path
from surface_front_benchmark import TYPES, km, sample, valid_lonlat

CONUS=(-125.0,24.0,-66.0,52.0)

def partition(year):
    """Fixed partitions; never tune thresholds on holdout 2022 cases."""
    y=int(year)
    if y<=2020:return 'development'
    if y==2021:return 'validation'
    return 'holdout'

def audit(data,spacing_km=25):
    counts=collections.Counter(); lengths=collections.Counter()
    warnings=collections.Counter(); boxes=[]; conus_km=0.0; total_km=0.0
    max_step=0.0; samples_in=0; samples_all=0
    for feature in data.get('features',[]):
        p=feature.get('properties') or {}; typ=p.get('type')
        g=feature.get('geometry') or {}
        if typ not in TYPES:
            warnings['unknown_type']+=1;continue
        if g.get('type')!='LineString':
            warnings['not_linestring']+=1;continue
        coords=g.get('coordinates') or []
        if len(coords)<2 or not all(valid_lonlat(q) for q in coords):
            warnings['invalid_geometry']+=1;continue
        if len(set((float(q[0]),float(q[1])) for q in coords))<2:
            warnings['degenerate_line']+=1;continue
        # NOAA polylines can legitimately be long. Flag jumps for inspection,
        # but don't silently remove them from reference data.
        jumps=[km(a,b) for a,b in zip(coords,coords[1:])]
        if jumps:
            max_step=max(max_step,max(jumps))
            if max(jumps)>1000:warnings['segment_over_1000km']+=1
        pts=sample(coords,spacing_km)
        length=sum(weight for _,weight in pts)
        inside=sum(weight for (lon,lat),weight in pts if CONUS[0]<=lon<=CONUS[2] and CONUS[1]<=lat<=CONUS[3])
        total_km+=length;conus_km+=inside
        samples_all+=len(pts)
        samples_in+=sum(1 for (lon,lat),w in pts if CONUS[0]<=lon<=CONUS[2] and CONUS[1]<=lat<=CONUS[3])
        counts[typ]+=1;lengths[typ]+=length
        boxes.extend((float(q[0]),float(q[1])) for q in coords)
    valid=data.get('metadata',{}).get('valid_time_utc')
    year=int(valid[:4]) if valid and len(valid)>=4 and valid[:4].isdigit() else None
    result={'schema':'evu-front-reference-quality-1','valid_time_utc':valid,
            'evaluation_partition':partition(year) if year else None,
            'feature_counts':dict(counts),
            'length_km_by_type':{k:round(v,1) for k,v in lengths.items()},
            'total_line_km':round(total_km,1),'conus_line_km':round(conus_km,1),
            'conus_length_fraction':round(conus_km/total_km,4) if total_km else None,
            'line_segments_over_1000km':warnings.get('segment_over_1000km',0),
            'max_vertex_step_km':round(max_step,1),
            'geometry_warnings':dict(warnings),
            'geographic_extent_lonlat':[round(min(x for x,y in boxes),2),round(min(y for x,y in boxes),2),
                                        round(max(x for x,y in boxes),2),round(max(y for x,y in boxes),2)] if boxes else None,
            'conus_sample_count':samples_in,'total_sample_count':samples_all}
    # This is an annotation, NOT a claim that all CONUS/USAD fronts are present.
    result['coverage_note']='Line footprint only; cannot infer analyzed-domain completeness from features'
    return result

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('files',nargs='+',help='Normalized reference GeoJSON files')
    ap.add_argument('--output',help='Optional report JSON file; never modifies sources')
    a=ap.parse_args()
    report=[]
    for f in a.files:
        report.append({'file':str(f),'audit':audit(json.loads(Path(f).read_text()))})
    output=json.dumps(report,indent=2,sort_keys=True)+'\n'
    if a.output:
        dest=Path(a.output).resolve()
        if dest in [Path(f).resolve() for f in a.files]:ap.error('output cannot overwrite input')
        dest.parent.mkdir(parents=True,exist_ok=True);dest.write_text(output)
    print(output)
if __name__=='__main__':main()
