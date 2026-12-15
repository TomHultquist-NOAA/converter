#!/usr/bin/env python3
"""Read-only objective-line benchmark: EVU vs human surface analysis GeoJSON.

No inputs are modified. Point samples are distance-weighted along lines; this is
not a full object-tracking metric or an assertion the human analysis is perfect.
Python >=3.6, stdlib only. Labels must be normalized to EVU type names.
"""
from __future__ import print_function
import argparse
import datetime
import json
import math
from pathlib import Path

TYPES=('cold_front','warm_front','stationary_front','occluded_front','dryline','trough')
ALIASES={'cold':'cold_front','warm':'warm_front','stationary':'stationary_front',
         'occluded':'occluded_front','dry':'dryline','dry_line':'dryline',
         'cold front':'cold_front','warm front':'warm_front',
         'stationary front':'stationary_front','occluded front':'occluded_front'}

def normalize_type(properties, key):
    val=properties.get(key)
    if val is None: return None
    val=str(val).strip().lower().replace('-','_')
    return ALIASES.get(val,val) if ALIASES.get(val,val) in TYPES else None

def coords_of(f):
    geom=f.get('geometry') or {}; typ=geom.get('type'); c=geom.get('coordinates') or []
    if typ=='LineString': return [c]
    if typ=='MultiLineString': return c
    return []

def valid_lonlat(point):
    try:
        lon,lat=float(point[0]),float(point[1]); return math.isfinite(lon) and math.isfinite(lat) and -90<=lat<=90 and -180<=lon<=180
    except (ValueError,TypeError,IndexError): return False

def km(a,b):
    x1,y1=math.radians(float(a[0])),math.radians(float(a[1])); x2,y2=math.radians(float(b[0])),math.radians(float(b[1]))
    dlat=y2-y1; dlon=(x2-x1+math.pi)%(2*math.pi)-math.pi
    h=math.sin(dlat/2)**2+math.cos(y1)*math.cos(y2)*math.sin(dlon/2)**2
    return 12742*math.asin(math.sqrt(max(0,min(1,h))))

def interpolate(a,b,t):
    lon1=float(a[0]); lon2=float(b[0]); dx=(lon2-lon1+180)%360-180
    lon=(lon1+dx*t+180)%360-180
    return (lon, float(a[1])+(float(b[1])-float(a[1]))*t)

def sample(line, spacing):
    out=[]
    for a,b in zip(line,line[1:]):
        if not valid_lonlat(a) or not valid_lonlat(b):continue
        distance=km(a,b)
        if distance<=0:continue
        steps=max(1,int(math.ceil(distance/spacing)))
        # Midpoint segments avoid overweighting vertices, and each weight sums to line length.
        for j in range(steps):out.append((interpolate(a,b,(j+.5)/steps),distance/steps))
    return out

def read_lines(path,key,spacing,bbox):
    data=json.loads(Path(path).read_text())
    result={t:[] for t in TYPES}; rejected=0; outside=0
    for f in data.get('features',[]):
        typ=normalize_type(f.get('properties') or {},key)
        if typ is None:
            rejected+=1;continue
        for line in coords_of(f):
            samples=sample(line,spacing)
            for point,w in samples:
                if bbox and not (bbox[0]<=point[0]<=bbox[2] and bbox[1]<=point[1]<=bbox[3]):
                    outside+=1;continue
                result[typ].append((point,w))
    return result,{'unrecognized_or_non_line_features':rejected,'samples_outside_bbox':outside,
                   'source_metadata':data.get('metadata',{})}

def nearest(point, other, maxdist):
    # Limited latitude/longitude prefilter avoids expensive haversine for far points.
    lat=point[1]; latcut=maxdist/110.0
    loncut=maxdist/(111.0*max(0.15,abs(math.cos(math.radians(lat)))))
    best=maxdist+1
    for p,w in other:
        if abs(lat-p[1])>latcut:continue
        if abs((point[0]-p[0]+180)%360-180)>loncut:continue
        d=km(point,p)
        if d<best:best=d
    return best

def match(a,b,radius):
    total=sum(w for _,w in a)
    found=0.; distances=[]
    for point,w in a:
        d=nearest(point,b,radius)
        if d<=radius:
            found+=w;distances.append((d,w))
    md=sum(d*w for d,w in distances)/sum(w for _,w in distances) if distances else None
    return {'total_km':round(total,1),'matched_km':round(found,1),
            'fraction':round(found/total,4) if total else None,
            'matched_mean_distance_km':round(md,1) if md is not None else None}

def evaluate(pred,ref,radius):
    result={}; overall_p=[];overall_r=[]
    for t in TYPES:
        p=match(pred[t],ref[t],radius);r=match(ref[t],pred[t],radius)
        if p['fraction'] is not None and r['fraction'] is not None and p['fraction']+r['fraction']>0:
            f1=2*p['fraction']*r['fraction']/(p['fraction']+r['fraction'])
        else:f1=None
        result[t]={'precision_length':p,'recall_length':r,'f1':round(f1,4) if f1 is not None else None}
        overall_p.extend(pred[t]);overall_r.extend(ref[t])
    # Pooled spatial detection ignores type and shows if classification is the problem.
    result['any_boundary']={'precision_length':match(overall_p,overall_r,radius),
                            'recall_length':match(overall_r,overall_p,radius)}
    return result

def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--candidate',required=True,help='EVU GeoJSON')
    ap.add_argument('--reference',required=True,help='WPC/OPC reference GeoJSON with normalized type field')
    ap.add_argument('--candidate-type-key',default='type')
    ap.add_argument('--reference-type-key',default='type')
    ap.add_argument('--radius-km',type=float,default=100)
    ap.add_argument('--sample-km',type=float,default=25)
    ap.add_argument('--bbox',nargs=4,type=float,metavar=('WEST','SOUTH','EAST','NORTH'))
    ap.add_argument('--output',help='Optional JSON report path (must differ from inputs)')
    ap.add_argument('--valid-time',help='UTC reference time, e.g. 2026-11-17T12:00Z; annotation only')
    a=ap.parse_args(argv)
    if not 5<=a.radius_km<=500 or not 2<=a.sample_km<=100:ap.error('invalid distance settings')
    if a.bbox and not (-180<=a.bbox[0]<a.bbox[2]<=180 and -90<=a.bbox[1]<a.bbox[3]<=90):ap.error('invalid bbox')
    candidate=Path(a.candidate).resolve();reference=Path(a.reference).resolve()
    if candidate==reference:ap.error('candidate and reference cannot be the same file')
    if a.output and Path(a.output).resolve() in (candidate,reference):ap.error('output cannot overwrite inputs')
    c,cm=read_lines(candidate,a.candidate_type_key,a.sample_km,a.bbox)
    r,rm=read_lines(reference,a.reference_type_key,a.sample_km,a.bbox)
    if not any(r.values()):ap.error('no recognized reference line features; normalize the type field first')
    if not any(c.values()):ap.error('no recognized candidate line features')
    report={'schema':'evu-front-benchmark-1','created_utc':datetime.datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
            'candidate':str(candidate),'reference':str(reference),'valid_time_utc':a.valid_time,
            'radius_km':a.radius_km,'sample_spacing_km':a.sample_km,'bbox':a.bbox,
            'candidate_info':cm,'reference_info':rm,'scores':evaluate(c,r,a.radius_km),
            'notes':['Length-weighted proximity is not object matching.',
                     'Reference and candidate MUST share the same UTC valid time and geographic domain.',
                     'Reference symbology and properties must be normalized before evaluation.',
                     'Do not tune parameters using held-out verification cases.']}
    text=json.dumps(report,indent=2,sort_keys=True)+'\n'
    if a.output:
        dest=Path(a.output);dest.parent.mkdir(parents=True,exist_ok=True);dest.write_text(text)
    print(text)
if __name__=='__main__':main()
