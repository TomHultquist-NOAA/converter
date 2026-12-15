#!/usr/bin/env python3
"""Compact and versioned severe-convection object extraction, tracking and scoring.

No gridded data are archived; fields are screened using their ORIGINAL native
units. All thresholds and downsampling choices are saved with each object.
Experimental research software, NOT an operational warning product.
"""
from __future__ import annotations
from array import array
from datetime import datetime
import hashlib
import math
import sys
from low_track_core import GridCoordinates, greatcircle_km, lon180, motion_at, relative_errors

ALGORITHM = 'evu-convective-objects-v1'
# A feature-schema revision, not a change to the detection/matching algorithm.
FEATURE_SCHEMA = 'evu-convective-object-features-v2'
TRACK_FEATURE_SCHEMA = 'evu-convective-track-features-v2'
# MRMS rotation field is stored as multiples of 0.001/s, NOT as model UH.
SPECS = {
    'forecast_reflectivity':dict(field='refc',threshold=35.0,units='dBZ',min_area_km2=64.0,reference='mrms_reflectivity'),
    'forecast_updraft_helicity':dict(field='mxuphl',threshold=50.0,units='m2 s-2',min_area_km2=20.0,reference='mrms_rotation_signature'),
    'mrms_reflectivity':dict(field='refc',threshold=35.0,units='dBZ',min_area_km2=64.0,reference=None),
    'mrms_rotation_signature':dict(field='rottrack_ml60',threshold=10.0,units='0.001 s-1',min_area_km2=20.0,reference=None),
}

def unpack(raw,nx,ny,dtype='<f4'):
    if dtype not in ('<f4','=f4','f4') or len(raw)!=nx*ny*4:
        raise ValueError('Expected little-endian f4 grid with exact dimensions')
    data=array('f');data.frombytes(raw)
    if sys.byteorder!='little':data.byteswap()
    return data

def _hull(points):
    pts=sorted(set(points))
    if len(pts)<3:return pts
    def cross(a,b,c):return (b[0]-a[0])*(c[1]-a[1])-(b[1]-a[1])*(c[0]-a[0])
    low=[];high=[]
    for p in pts:
        while len(low)>1 and cross(low[-2],low[-1],p)<=0:low.pop()
        low.append(p)
    for p in reversed(pts):
        while len(high)>1 and cross(high[-2],high[-1],p)<=0:high.pop()
        high.append(p)
    return low[:-1]+high[:-1]

def detect_objects(values,nx,ny,grid,signature,*,max_sample_cells=350000,max_objects=350):
    """8-connected threshold objects on an adaptive max-pooled grid.

    Max-pooling preserves narrow UH peaks at reduced resolution. Objects are
    explicitly approximate in area/shape; no full-resolution object masks are
    written to the persistent archive. Adjacent storm cores may merge.
    """
    spec=SPECS[signature];geo=GridCoordinates(grid,nx,ny)
    if len(values)!=nx*ny:raise ValueError('Native grid shape mismatch')
    stride=max(1,math.ceil(math.sqrt(nx*ny/max_sample_cells)),
               round(5/max(0.5,geo.resolution_km)))
    cw=(nx+stride-1)//stride;ch=(ny+stride-1)//stride
    active={}
    floor=float(spec['threshold'])
    for y in range(ch):
        for x in range(cw):
            best=-math.inf;peak=None
            for yy in range(y*stride,min(ny,(y+1)*stride)):
                for xx in range(x*stride,min(nx,(x+1)*stride)):
                    v=float(values[yy*nx+xx])
                    if math.isfinite(v) and floor<=v<1e8 and v>best:
                        best=v;peak=(xx,yy)
            if peak is not None:active[(x,y)]=(best,peak)
    remaining=set(active)
    objects=[]
    # Nested intensity thresholds are counted within each already-detected
    # component. No second field decode, detector, or Zarr archive is needed.
    core_thresholds = ([40.0, 50.0, 60.0] if 'reflectivity' in signature
                       else [75.0, 100.0, 150.0] if signature=='forecast_updraft_helicity'
                       else [20.0, 30.0])
    cell_area=geo.resolution_km**2*stride**2
    while remaining:
        start=remaining.pop();stack=[start];component=[start]
        while stack:
            x,y=stack.pop()
            for dy in (-1,0,1):
                for dx in (-1,0,1):
                    if not (dx or dy):continue
                    k=(x+dx,y+dy)
                    if k in remaining:
                        remaining.remove(k);stack.append(k);component.append(k)
        area=len(component)*cell_area
        if area<spec['min_area_km2']:continue
        weighted=[];maxima=[]
        for k in component:
            value,peak=active[k];weight=1+max(0,value-floor)
            weighted.append((peak[0],peak[1],weight))
            maxima.append((value,peak))
        mass=sum(p[2] for p in weighted)
        x=sum(p[0]*p[2] for p in weighted)/mass
        y=sum(p[1]*p[2] for p in weighted)/mass
        # Robust unweighted envelope on the actual projected grid; compact
        # convex hull has no expensive pixel masks or long coordinate arrays.
        outline=_hull([(i,j) for i,j in component])
        if len(outline)>24:
            outline=outline[::math.ceil(len(outline)/24)]
        outline_geo=[geo.at(min(nx-1,int((i+.5)*stride)),min(ny-1,int((j+.5)*stride))) for i,j in outline]
        peak_value,peak=max(maxima,key=lambda r:r[0]);lat,lon=geo.at(x,y)
        ordered_peaks=sorted(v for v,_ in maxima)
        p90=ordered_peaks[min(len(ordered_peaks)-1,int(.9*(len(ordered_peaks)-1)))]
        core_areas={('%g'%threshold):round(cell_area*sum(v>=threshold for v in ordered_peaks),1)
                    for threshold in core_thresholds}
        edge_touching=any(i==0 or j==0 or i==cw-1 or j==ch-1 for i,j in component)
        peak_lat,peak_lon=geo.at(*peak)
        objects.append({'lat':round(lat,5),'lon':round(lon,5),
            'peak_lat':round(peak_lat,5),'peak_lon':round(peak_lon,5),
            'peak':round(peak_value,3),'area_km2':round(area,1),
            'sampled_cells':len(component),'sampling_stride':stride,
            'peak_grid_xy':[int(peak[0]),int(peak[1])],
            'feature_schema':FEATURE_SCHEMA,
            'sampled_cell_max_mean':round(sum(ordered_peaks)/len(ordered_peaks),3),
            'sampled_cell_max_p90':round(p90,3),
            'nested_core_area_km2':core_areas,
            'touches_grid_edge':edge_touching,
            'hull_latlon':[[round(a,3),round(b,3)] for a,b in outline_geo],
            'bbox_grid':[min(i for i,j in component)*stride,min(j for i,j in component)*stride,
                         min(nx-1,(max(i for i,j in component)+1)*stride-1),
                         min(ny-1,(max(j for i,j in component)+1)*stride-1)]})
    objects.sort(key=lambda o:(-o['area_km2'],-o['peak']))
    n_candidates=len(objects)
    return objects[:max_objects],{'algorithm':ALGORITHM,'feature_schema':FEATURE_SCHEMA,
        'detected_objects_before_cap':n_candidates,'truncated_to_max_objects':n_candidates>max_objects,
        'nested_core_thresholds':core_thresholds,
        'core_area_method':'max-pooled sampled cells (approximate; not native-pixel area)',
        'sampled_cell_statistics':'statistics of cell maxima, not native-field pixel distribution','threshold':spec['threshold'],
        'units':spec['units'],'min_area_km2':spec['min_area_km2'],
        'stride':stride,'native_resolution_km':round(geo.resolution_km,2),
        'area_is_approximate':True,'max_objects':max_objects}

def link_objects(source,signature,by_time,max_gap_hours=3,max_speed_kmh=160):
    """One-to-one time-forward association, with stable IDs for stable first points."""
    tracks=[];active=[]
    for time in sorted(by_time):
        points=[dict(p,time=time) for p in by_time[time]]
        current=datetime.fromisoformat(time.replace('Z','+00:00'))
        edges=[]
        for i,track in enumerate(active):
            last=track['points'][-1]
            gap=(current-datetime.fromisoformat(last['time'].replace('Z','+00:00'))).total_seconds()/3600
            if gap<=0 or gap>max_gap_hours:continue
            for j,p in enumerate(points):
                km=greatcircle_km(last['lat'],last['lon'],p['lat'],p['lon'])
                if km<=50+max_speed_kmh*gap:
                    edges.append((km+min(50,abs(p['area_km2']-last['area_km2'])/max(1,last['area_km2'])*12),i,j))
        used_tracks=set();used_points=set()
        for _,i,j in sorted(edges):
            if i in used_tracks or j in used_points:continue
            active[i]['points'].append(points[j]);used_tracks.add(i);used_points.add(j)
        new=[]
        for j,p in enumerate(points):
            if j in used_points:continue
            digest=hashlib.sha256((source+'|'+signature+'|'+time+'|%.2f|%.2f'%(p['lat'],p['lon'])).encode()).hexdigest()[:14]
            t={'id':'C'+digest,'signature':signature,'points':[p]}
            tracks.append(t);new.append(t)
        active=[t for t in active if (current-datetime.fromisoformat(t['points'][-1]['time'].replace('Z','+00:00'))).total_seconds()/3600<=max_gap_hours]+new
    for track in tracks:
        track['start']=track['points'][0]['time'];track['end']=track['points'][-1]['time']
        track['point_count']=len(track['points']);track['peak']=max(p['peak'] for p in track['points'])
        steps=[];gaps=[]
        for a,b in zip(track['points'],track['points'][1:]):
            gap=(datetime.fromisoformat(b['time'].replace('Z','+00:00'))-
                 datetime.fromisoformat(a['time'].replace('Z','+00:00'))).total_seconds()/3600
            if gap>0:
                gaps.append(gap);steps.append(greatcircle_km(a['lat'],a['lon'],b['lat'],b['lon']))
        duration=(datetime.fromisoformat(track['end'].replace('Z','+00:00'))-
                  datetime.fromisoformat(track['start'].replace('Z','+00:00'))).total_seconds()/3600
        path=sum(steps)
        track.update({'feature_schema':TRACK_FEATURE_SCHEMA,
            'duration_hours':round(duration,3),
            'path_length_km':round(path,2),
            'net_displacement_km':round(greatcircle_km(track['points'][0]['lat'],track['points'][0]['lon'],
                       track['points'][-1]['lat'],track['points'][-1]['lon']),2),
            'mean_motion_kmh':round(path/duration,2) if duration>0 else None,
            'max_segment_speed_kmh':round(max((dist/gap for dist,gap in zip(steps,gaps)),default=0),2) if gaps else None,
            'largest_gap_hours':round(max(gaps),3) if gaps else None,
            'max_area_km2':max(p['area_km2'] for p in track['points']),
            'touches_grid_edge':any(p.get('touches_grid_edge',False) for p in track['points']),
            'singleton':len(track['points'])==1,
            'split_merge_resolved':False})
    return tracks

def one_to_one(forecasts,analysis,max_distance_km=110):
    edges=[]
    for i,f in enumerate(forecasts):
        for j,a in enumerate(analysis):
            km=greatcircle_km(f['lat'],f['lon'],a['lat'],a['lon'])
            if km<=max_distance_km:edges.append((km,i,j))
    result={};fi=set();aj=set()
    for dist,i,j in sorted(edges):
        if i in fi or j in aj:continue
        fi.add(i);aj.add(j);result[i]=(j,round(dist,2))
    return result
