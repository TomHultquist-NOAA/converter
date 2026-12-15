#!/usr/bin/env python3
"""Versioned, dependency-free surface-low detection, tracking and verification helpers.

Input pressure is native Zarr MSLP in Pa (or hPa); output pressure is hPa.
No dataset-specific/experimental model magic numbers. Detection spacing is
inferred from native grid geometry. A track is a pressure-feature trajectory,
not a tropical-cyclone identification or an official verification product.
"""
from __future__ import annotations
from array import array
from datetime import datetime
import hashlib
import math
import sys
import zlib

ALGORITHM = 'evu-mslp-low-v2-emc-informed'
EARTH_KM = 6371.0088

def lon180(lon):
    return (lon + 180.0) % 360.0 - 180.0

def greatcircle_km(lat1, lon1, lat2, lon2):
    r1, r2 = math.radians(lat1), math.radians(lat2)
    dlat = r2-r1
    dlon = math.radians(lon180(lon2-lon1))
    a = math.sin(dlat/2.0)**2 + math.cos(r1)*math.cos(r2)*math.sin(dlon/2.0)**2
    return 2*EARTH_KM*math.asin(min(1.0, math.sqrt(max(0.0, a))))

class GridCoordinates:
    def __init__(self, info, nx, ny):
        self.grid = info
        self.nx, self.ny = int(nx), int(ny)
        self.kind = str(info.get('GRIB_gridType', '')).lower()
        self.lon0 = float(info.get('GRIB_longitudeOfFirstGridPointInDegrees', info.get('longitude_min', 0)))
        self.lat0 = float(info.get('GRIB_latitudeOfFirstGridPointInDegrees', info.get('latitude_min', 0)))
        if self.kind in ('regular_ll', 'regular_gg', 'latlon'):
            self.dx = float(info.get('GRIB_DxInDegrees', (float(info.get('longitude_max', self.lon0+nx-1))-self.lon0)/(nx-1)))
            self.dy = float(info.get('GRIB_DyInDegrees', (float(info.get('latitude_max', self.lat0+ny-1))-self.lat0)/(ny-1)))
            self.resolution_km = max(2, 111.2*abs(self.dy))
        elif self.kind == 'lambert':
            self.dx = float(info['GRIB_DxInMetres'])
            self.dy = float(info['GRIB_DyInMetres'])
            self.resolution_km = max(2, 0.5*(self.dx+self.dy)/1000.0)
            d = math.pi/180.0
            lat1 = float(info['GRIB_Latin1InDegrees'])*d
            lat2 = float(info.get('GRIB_Latin2InDegrees', info['GRIB_Latin1InDegrees']))*d
            if abs(lat1-lat2) < 1e-9:
                n = math.sin(lat1)
            else:
                n = math.log(math.cos(lat1)/math.cos(lat2))/math.log(
                    math.tan(math.pi/4+lat2/2)/math.tan(math.pi/4+lat1/2))
            if not n or abs(n)<1e-8: raise ValueError('Invalid Lambert standard parallels')
            F = math.cos(lat1)*math.tan(math.pi/4+lat1/2)**n/n
            lat_origin = float(info.get('GRIB_LaDInDegrees', info['GRIB_Latin1InDegrees']))*d
            lov = float(info['GRIB_LoVInDegrees'])*d
            rho0 = (EARTH_KM*1000)*F/(math.tan(math.pi/4+lat_origin/2)**n)
            phi = self.lat0*d
            lam = self.lon0*d
            rho = (EARTH_KM*1000)*F/(math.tan(math.pi/4+phi/2)**n)
            self.n, self.F, self.lov, self.rho0 = n, F, lov, rho0
            self.x0 = rho*math.sin(n*(lam-lov))
            self.y0 = rho0-rho*math.cos(n*(lam-lov))
        else:
            raise ValueError('Low tracks do not support grid projection '+repr(self.kind))

    def at(self,x,y):
        if self.kind != 'lambert':
            return self.lat0+y*self.dy, lon180(self.lon0+x*self.dx)
        xx=self.x0+x*self.dx
        yy=self.rho0-(self.y0+y*self.dy)
        rho=math.hypot(xx,yy)
        if not rho: return 90.0, lon180(math.degrees(self.lov))
        phi=2*math.atan(((EARTH_KM*1000)*self.F/rho)**(1/self.n))-math.pi/2
        lon=self.lov+math.atan2(xx,yy)/self.n
        return math.degrees(phi), lon180(math.degrees(lon))

def unpack_mslp(raw, nx, ny, dtype='<f4'):
    if dtype not in ('<f4', '=f4', 'f4'):
        raise ValueError('Expected little-endian float32 MSLP; got '+str(dtype))
    if len(raw) != nx*ny*4:
        raise ValueError('Pressure chunk length does not match grid')
    numbers=array('f')
    numbers.frombytes(raw)
    if sys.byteorder != 'little': numbers.byteswap()
    # Pressure convention: all native model and analysis MSLP chunks are Pa;
    # make a clearly reported fallback for already-hPa data.
    candidates=[float(numbers[i]) for i in range(0,len(numbers),max(1,len(numbers)//1000))
                if math.isfinite(numbers[i]) and 700<numbers[i]<120000]
    if not candidates: raise ValueError('No plausible pressure values in chunk')
    candidates.sort()
    multiplier=0.01 if candidates[len(candidates)//2]>2000 else 1.0
    return numbers, multiplier

def _closed_isobar(smooth, width, height, x, y, level, periodic_x=False):
    """Test whether the sub-level component surrounding (x,y) is enclosed.

    Connectivity of cells below the integer-hPa contour is tested explicitly,
    rather than sampling a few radial points. A component touching a grid edge
    (other than a periodic global longitude seam) or missing data is open.
    Eight-neighbor connectivity deliberately rejects diagonal contour leaks.
    """
    from collections import deque
    seed = y * width + x
    if not math.isfinite(smooth[seed]) or smooth[seed] >= level:
        return False, 0
    queue=deque([seed]); visited={seed}
    while queue:
        at=queue.popleft(); yy,xx=divmod(at,width)
        if yy==0 or yy==height-1 or (not periodic_x and (xx==0 or xx==width-1)):
            return False,len(visited)
        for dy in (-1,0,1):
            for dx in (-1,0,1):
                if not dx and not dy:continue
                newy=yy+dy;newx=(xx+dx)%width if periodic_x else xx+dx
                if newy<0 or newy>=height or newx<0 or newx>=width:
                    return False,len(visited)
                i=newy*width+newx
                if i in visited:continue
                p=smooth[i]
                if not math.isfinite(p):
                    # Do not call a masked-data boundary a verified contour.
                    return False,len(visited)
                if p<level:
                    visited.add(i);queue.append(i)
    return True,len(visited)


def detect_lows(values, nx, ny, geo, *, unit_scale=0.01,
                min_separation_km=200, max_centers=100):
    """Locate native-MSLP minima enclosed by a 1-hPa-spaced isobar.

    EMC's published extratropical cyclone criteria track *MSLP alone* and
    require a closed 1-hPa isobar. This is an independent implementation of
    that published criterion, NOT a port of the operational tracker. Grids are
    antialias-sampled to roughly 20-25 km, checked for enclosed sub-level
    components, then centers are repositioned using unsmoothed native MSLP.
    Tracks' 24-hour confirmation is applied separately in link_tracks().
    """
    if len(values)!=nx*ny:raise ValueError('Grid size mismatch')
    step=max(1,round(22/max(1,geo.resolution_km)))
    sx=max(step,math.ceil(nx/1000));sy=max(step,math.ceil(ny/750))
    xs=list(range(0,nx,sx));ys=list(range(0,ny,sy))
    if xs[-1]!=nx-1:xs.append(nx-1)
    if ys[-1]!=ny-1:ys.append(ny-1)
    cx,cy=len(xs),len(ys)
    coarse=[float('nan')]*(cx*cy)
    def good(i):
        v=values[i]
        if not math.isfinite(v):return False
        return (70000<v<120000) if unit_scale==.01 else (700<v<1200)
    halo=max(1,min(sx,sy)//3)
    for j,y in enumerate(ys):
        for i,x in enumerate(xs):
            acc=0.;count=0
            for dy in (-halo,0,halo):
                yy=min(ny-1,max(0,y+dy))
                for dx in (-halo,0,halo):
                    xx=min(nx-1,max(0,x+dx));idx=yy*nx+xx
                    if good(idx):acc+=values[idx]*unit_scale;count+=1
            if count>=6:coarse[j*cx+i]=acc/count
    # Light one-pass weighted smoothing avoids spurious one-cell minima but
    # retains sub-synoptic low centers. Check closure on that same field.
    smooth=coarse[:]
    for j in range(1,cy-1):
        for i in range(1,cx-1):
            neighbors=[coarse[(j+dy)*cx+i+dx] for dy in (-1,0,1) for dx in (-1,0,1)]
            if all(math.isfinite(q) for q in neighbors):
                smooth[j*cx+i]=(4*neighbors[4]+2*(neighbors[1]+neighbors[3]+neighbors[5]+neighbors[7])+
                                 neighbors[0]+neighbors[2]+neighbors[6]+neighbors[8])/16.
    # Seam wrapping is valid only for genuinely global regular lon/lat fields.
    # The contour sampling mesh includes a separate last endpoint; at a
    # periodic longitude seam this endpoint is approximately the first point.
    # Closing across a global seam would require an exact periodic mesh, so
    # avoid false closures by treating seam-crossing basins as unresolved.
    # Interior North Pacific/Atlantic centers remain unaffected.
    candidates=[]
    for j in range(1,cy-1):
        for i in range(1,cx-1):
            center=smooth[j*cx+i]
            if not math.isfinite(center) or not (870<center<=1035):continue
            neighbors=[smooth[(j+dy)*cx+i+dx] for dy in (-1,0,1)
                       for dx in (-1,0,1) if dx or dy]
            if any(not math.isfinite(v) or v<center-1.e-6 for v in neighbors):continue
            # A uniform background isn't a low: a plateau would otherwise
            # generate thousands of expensive, meaningless contour searches.
            if max(v-center for v in neighbors)<0.02:continue
            # EMC's published requirement is an *isobar contour interval*
            # of 1 hPa, not a blanket >=1-hPa radial pressure-rise test.
            # Test the next enclosing integer-hPa isobar above the minimum.
            level=math.floor(center)+1
            enclosed,area=_closed_isobar(smooth,cx,cy,i,j,level,periodic_x=False)
            if not enclosed:continue
            x0,y0=xs[i],ys[j]
            best=None
            # Refine from the feature center, not the lowest point in its
            # much larger contour basin, so nearby separate lows stay distinct.
            for yy in range(max(0,y0-sy),min(ny,y0+sy+1)):
                for xx in range(max(0,x0-sx),min(nx,x0+sx+1)):
                    idx=yy*nx+xx
                    if good(idx) and (best is None or values[idx]<best[0]):
                        best=(values[idx],xx,yy)
            if best is None:continue
            lat,lon=geo.at(best[1],best[2])
            if not (-85<=lat<=85):continue
            candidates.append({'lat':round(lat,5),'lon':round(lon,5),
                               'mslp_hpa':round(best[0]*unit_scale,2),
                               'closed_contour_hpa':int(level),
                               'contour_enclosed_cells':area,
                               'grid_x':best[1],'grid_y':best[2]})
    accepted=[]
    # De-duplicate physically separated minima; shallower closed isobars are
    # retained when they are sufficiently distant from a deeper system.
    for item in sorted(candidates,key=lambda row:(row['mslp_hpa'],row['contour_enclosed_cells'])):
        if any(greatcircle_km(item['lat'],item['lon'],p['lat'],p['lon'])<min_separation_km for p in accepted):continue
        accepted.append(item)
        if len(accepted)>=max_centers:break
    return sorted(accepted,key=lambda q:(q['lon'],q['lat']))

def track_id(source,first):
    base='%s|%s|%.1f|%.1f'%(source,first['time'],first['lat'],first['lon'])
    return 'L'+hashlib.sha256(base.encode('utf-8')).hexdigest()[:11]

def link_tracks(source, observations, max_speed_kmh=155, max_gap_hours=7):
    """Many-to-many candidate pairing resolved to one-to-one by motion and pressure cost."""
    from datetime import datetime
    def timeparse(t):return datetime.fromisoformat(t.replace('Z','+00:00'))
    tracks=[];active=[]
    for time in sorted(observations):
        incoming=[dict(p,time=time) for p in observations[time]]
        stamp=timeparse(time)
        edges=[]
        for ti,track in enumerate(active):
            last=track['points'][-1]
            elapsed=(stamp-timeparse(last['time'])).total_seconds()/3600
            if elapsed<=0 or elapsed>max_gap_hours:continue
            prev=track['points'][-2] if len(track['points'])>1 else None
            predlat,predlon=last['lat'],last['lon']
            if prev:
                prior=(timeparse(last['time'])-timeparse(prev['time'])).total_seconds()/3600
                if prior>0:
                    factor=min(2,elapsed/prior)
                    predlat+=factor*(last['lat']-prev['lat'])
                    predlon=lon180(predlon+factor*lon180(last['lon']-prev['lon']))
            for pi,p in enumerate(incoming):
                dist=greatcircle_km(last['lat'],last['lon'],p['lat'],p['lon'])
                if dist>55+max_speed_kmh*elapsed:continue
                pred=greatcircle_km(predlat,predlon,p['lat'],p['lon'])
                pressure=abs(last['mslp_hpa']-p['mslp_hpa'])
                if pressure>10+7*elapsed:continue
                cost=0.6*pred+0.4*dist+3*pressure + max(0,elapsed-3)*10
                edges.append((cost,ti,pi))
        used_t=set();used_p=set()
        for cost,ti,pi in sorted(edges):
            if ti in used_t or pi in used_p:continue
            active[ti]['points'].append(incoming[pi]);used_t.add(ti);used_p.add(pi)
        new=[]
        for pi,p in enumerate(incoming):
            if pi in used_p:continue
            track={'id':track_id(source,p),'points':[p]}
            tracks.append(track);new.append(track)
        # An unextended track can still reconnect after a missing hourly field.
        active=[track for track in active if 0<=(stamp-timeparse(track['points'][-1]['time'])).total_seconds()/3600<=max_gap_hours]
        active.extend(new)
    for track in tracks:
        pts=track['points']
        track['start']=pts[0]['time'];track['end']=pts[-1]['time']
        track['min_mslp_hpa']=min(p['mslp_hpa'] for p in pts)
        track['point_count']=len(pts)
        duration=(timeparse(pts[-1]['time'])-timeparse(pts[0]['time'])).total_seconds()/3600.
        track['duration_hours']=round(duration,2)
        track['confirmed']=bool(duration>=24 and len(pts)>=5)
        track['classification']='confirmed_24h_closed_isobar' if track['confirmed'] else 'unconfirmed_candidate'
    return tracks

def match_centers(forecast,analysis,max_distance_km=400):
    candidates=[]
    for i,f in enumerate(forecast):
        for j,a in enumerate(analysis):
            distance=greatcircle_km(f['lat'],f['lon'],a['lat'],a['lon'])
            if distance<=max_distance_km:
                pressure=abs(f['mslp_hpa']-a['mslp_hpa'])
                candidates.append((distance+pressure*3,distance,i,j))
    paired=[];fi=set();aj=set()
    for _,distance,i,j in sorted(candidates):
        if i in fi or j in aj:continue
        fi.add(i);aj.add(j);paired.append((i,j,round(distance,2)))
    return paired

def motion_at(track,time,max_motion_hours=6,min_speed_kmh=5):
    """East/north unit motion of analyzed object track around valid time."""
    points=track['points']
    idx=next((i for i,p in enumerate(points) if p['time']==time),None)
    if idx is None or len(points)<2:return None
    here=datetime.fromisoformat(time.replace('Z','+00:00'))
    prev=next((p for p in reversed(points[:idx]) if 0<(here-datetime.fromisoformat(p['time'].replace('Z','+00:00'))).total_seconds()/3600<=max_motion_hours),None)
    nex=next((p for p in points[idx+1:] if 0<(datetime.fromisoformat(p['time'].replace('Z','+00:00'))-here).total_seconds()/3600<=max_motion_hours),None)
    if not (prev or nex):return None
    start=prev or points[idx];end=nex or points[idx]
    duration=(datetime.fromisoformat(end['time'].replace('Z','+00:00'))-datetime.fromisoformat(start['time'].replace('Z','+00:00'))).total_seconds()/3600
    if duration<=0:return None
    lat=(start['lat']+end['lat'])/2
    east=lon180(end['lon']-start['lon'])*111.195*math.cos(math.radians(lat))
    north=(end['lat']-start['lat'])*111.195
    length=math.hypot(east,north)
    if length/duration<min_speed_kmh:return None
    return east/length,north/length,length/duration

def relative_errors(forecast,analyzed,motion):
    if motion is None:return None,None
    ue,un,_=motion
    east=lon180(forecast['lon']-analyzed['lon'])*111.195*math.cos(math.radians(analyzed['lat']))
    north=(forecast['lat']-analyzed['lat'])*111.195
    # Positive ahead, positive LEFT of analyzed motion.
    return round(east*ue+north*un,2),round(-east*un+north*ue,2)
