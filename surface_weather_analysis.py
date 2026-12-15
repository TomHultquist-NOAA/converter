#!/usr/bin/env python3
"""Experimental NWP surface feature analysis -> compact GeoJSON.

Python 3.6.8+, standard library only. Reads pre-existing EVU Zarr v2 chunks,
without changing native fields or research archives.

Science: multiscale pressure extrema; thermal-ridge candidates retained only
where consecutive surface segments have meteorological support; optional 850/925
hPa wet-bulb potential temperature and 2m temporal changes assist in judging
fronts. No synthetic missing observations. Not an official WPC analysis.
"""
from __future__ import print_function
import argparse
from array import array
import datetime
import glob
import json
import logging
import math
import os
from pathlib import Path
import re
import struct
import sys
import tempfile
import time
import zlib

VERSION = 'evu-surface-weather-v0.6-motion-confidence-qc'
MAX_ANALYSIS_POINTS = 1500000  # safety guard; sampling also enforces ~35-km synoptic spacing
EARTH = 6371.229
FIELDS = ('mslp', 't2m', 'dpt2m', 'u10', 'v10')
# Additional low-tropospheric guidance is strictly optional: incomplete fields
# must never block an otherwise valid surface MSLP analysis.
ALOFT_LEVELS = (850, 925)
MODEL_RE = re.compile(r'^[a-z][a-z0-9_]*$')
STORE_RE = re.compile(r'^([a-z][a-z0-9_]*)_(\d{8})_(00|06|12|18)00\.zarr$')
ANALYSIS_RE = re.compile(r'^analysis_([a-z][a-z0-9_]*)_(\d{10})\.zarr$')


def good(x):
    return isinstance(x, (float, int)) and math.isfinite(x)


def distance_km(lon1, lat1, lon2, lat2):
    a1 = math.radians(lat1)
    a2 = math.radians(lat2)
    dlat = a2 - a1
    dlon = math.radians((lon2 - lon1 + 180.0) % 360.0 - 180.0)
    a = math.sin(dlat / 2.0) ** 2 + math.cos(a1) * math.cos(a2) * math.sin(dlon / 2.0) ** 2
    return 2 * EARTH * math.asin(min(1.0, math.sqrt(a)))


def normal_lon(lon):
    return ((lon + 180.0) % 360.0) - 180.0


class GeoGrid(object):
    def __init__(self, attrs, stride=1):
        self.attrs = attrs
        self.nx = int(attrs['GRIB_Nx'])
        self.ny = int(attrs['GRIB_Ny'])
        self.stride = int(stride)
        self.ix = list(range(0, self.nx, self.stride))
        self.iy = list(range(0, self.ny, self.stride))
        self.width = len(self.ix)
        self.height = len(self.iy)
        self.kind = attrs.get('GRIB_gridType')
        self._lambert = None
        if self.kind == 'lambert':
            g = attrs
            d = math.pi / 180.0
            p1 = float(g['GRIB_Latin1InDegrees']) * d
            p2 = float(g['GRIB_Latin2InDegrees']) * d
            if abs(p1 - p2) < 1e-10:
                n = math.sin(p1)
            else:
                n = math.log(math.cos(p1) / math.cos(p2)) / math.log(
                    math.tan(math.pi / 4 + p2 / 2) / math.tan(math.pi / 4 + p1 / 2))
            f = math.cos(p1) * math.tan(math.pi / 4 + p1 / 2) ** n / n
            r0 = EARTH * 1000.0 * f / math.tan(math.pi / 4 + float(g['GRIB_LaDInDegrees']) * d / 2) ** n
            l0 = float(g['GRIB_LoVInDegrees']) * d
            firstlat = float(g['GRIB_latitudeOfFirstGridPointInDegrees']) * d
            firstlon = float(g['GRIB_longitudeOfFirstGridPointInDegrees']) * d
            rho = EARTH * 1000.0 * f / math.tan(math.pi / 4 + firstlat / 2) ** n
            x0 = rho * math.sin(n * (firstlon - l0))
            y0 = r0 - rho * math.cos(n * (firstlon - l0))
            self._lambert = (n, f, r0, l0, x0, y0, float(g['GRIB_DxInMetres']), float(g['GRIB_DyInMetres']))
        elif self.kind not in ('regular_ll', 'latlon'):
            raise ValueError('Unsupported EVU grid ' + str(self.kind))
        self.coords = []
        for j in self.iy:
            for i in self.ix:
                self.coords.append(self.lonlat(i, j))
        self.dx = [0.0] * (self.width * self.height)
        self.dy = [0.0] * (self.width * self.height)
        for j in range(self.height):
            for i in range(self.width):
                k = j * self.width + i
                q = self.coords[k]
                r = self.coords[j * self.width + (i + 1 if i < self.width - 1 else i - 1)]
                s = self.coords[(j + 1 if j < self.height - 1 else j - 1) * self.width + i]
                self.dx[k] = max(1.0, distance_km(q[0], q[1], r[0], r[1]))
                self.dy[k] = max(1.0, distance_km(q[0], q[1], s[0], s[1]))

    def lonlat(self, i, j):
        if self._lambert:
            n, f, r0, l0, x0, y0, dx, dy = self._lambert
            xx = x0 + i * dx
            yy = r0 - (y0 + j * dy)
            rho = math.copysign(math.hypot(xx, yy), n)
            lat = (2 * math.atan((EARTH * 1000.0 * f / rho) ** (1 / n)) - math.pi / 2) * 180 / math.pi
            lon = (l0 + math.atan2(xx, yy) / n) * 180 / math.pi
        else:
            g = self.attrs
            lon0 = float(g.get('GRIB_longitudeOfFirstGridPointInDegrees', g.get('longitude_min', 0)))
            lat0 = float(g.get('GRIB_latitudeOfFirstGridPointInDegrees', g.get('latitude_min', 0)))
            dx = float(g.get('GRIB_DxInDegrees', (float(g['longitude_max']) - lon0) / (self.nx - 1) if 'longitude_max' in g else 0))
            dy = float(g.get('GRIB_DyInDegrees', (float(g['latitude_max']) - lat0) / (self.ny - 1) if 'latitude_max' in g else 0))
            lon = lon0 + i * dx
            lat = lat0 + j * dy
        return normal_lon(lon), lat

    def at(self, i, j):
        return self.coords[j * self.width + i]

    def interpolated(self, x, y):
        # Grid-to-geographic: bilinear interpolation sufficient at analyzed resolution.
        x = min(self.width - 1.000001, max(0.0, x))
        y = min(self.height - 1.000001, max(0.0, y))
        i = int(x); j = int(y)
        a, b = x - i, y - j
        coords = (self.at(i, j), self.at(i + 1, j), self.at(i, j + 1), self.at(i + 1, j + 1))
        lon0 = coords[0][0]
        ll = [lon0 + ((v[0] - lon0 + 180) % 360 - 180) for v in coords]
        lon = (1-a)*(1-b)*ll[0] + a*(1-b)*ll[1] + (1-a)*b*ll[2] + a*b*ll[3]
        lat = (1-a)*(1-b)*coords[0][1] + a*(1-b)*coords[1][1] + (1-a)*b*coords[2][1] + a*b*coords[3][1]
        return [round(normal_lon(lon), 5), round(lat, 5)]


def auto_stride(attrs, max_points=90000):
    nx, ny = int(attrs['GRIB_Nx']), int(attrs['GRIB_Ny'])
    # A synoptic analysis grid should not track 3-km thermal noise. Limit the
    # analysis grid to roughly 35-km spacing (regardless of model family),
    # while honoring the MAX_POINTS memory ceiling. This does not touch the
    # original Zarr grid or any viewer field.
    count_stride = max(1, int(math.ceil(math.sqrt(nx * ny / float(max_points)))))
    kind = attrs.get('GRIB_gridType')
    if kind == 'lambert':
        spacing = min(abs(float(attrs.get('GRIB_DxInMetres', 35000))),
                      abs(float(attrs.get('GRIB_DyInMetres', 35000)))) / 1000.0
    else:
        lat = float(attrs.get('GRIB_latitudeOfFirstGridPointInDegrees', attrs.get('latitude_min', 40)))
        spacing = min(abs(float(attrs.get('GRIB_DxInDegrees', 1))) * 111.0 * max(.3,math.cos(math.radians(lat))),
                      abs(float(attrs.get('GRIB_DyInDegrees', 1))) * 111.0)
    return max(count_stride, int(math.ceil(35.0/max(0.2,spacing))))


def read_field(store, field, hour, geom):
    root = Path(store) / field
    md = root / '.zarray'
    if not md.is_file():
        return None
    meta = json.loads(md.read_text())
    if meta.get('shape', [None, None, None])[1:] != [geom.ny, geom.nx]:
        raise ValueError('Unexpected Zarr grid shape for {}'.format(field))
    if meta.get('chunks') != [1, geom.ny, geom.nx] or meta.get('dtype') != '<f4' or meta.get('compressor', {}).get('id') != 'zlib':
        raise ValueError('Unsupported chunk encoding for {}'.format(field))
    file = root / ('{}.0.0'.format(hour))
    if not file.is_file():
        return None
    raw = zlib.decompress(file.read_bytes())
    if len(raw) != geom.nx * geom.ny * 4:
        raise ValueError('Unexpected byte count for ' + field)
    vals = array('f')
    vals.frombytes(raw)
    if sys.byteorder != 'little':
        vals.byteswap()
    return [float(vals[y * geom.nx + x]) if good(vals[y * geom.nx + x]) and abs(vals[y * geom.nx + x]) < 1e15 else float('nan')
            for y in geom.iy for x in geom.ix]


def smooth(values, width, height, passes=2):
    src = list(values)
    for unused in range(passes):
        out = [float('nan')] * len(src)
        for j in range(height):
            for i in range(width):
                count = 0.0; total = 0.0
                for dj, di, weight in ((0,0,4),(-1,0,2),(1,0,2),(0,-1,2),(0,1,2),(-1,-1,1),(1,-1,1),(-1,1,1),(1,1,1)):
                    jj, ii = j + dj, i + di
                    if 0 <= jj < height and 0 <= ii < width:
                        v = src[jj * width + ii]
                        if good(v):
                            total += weight * v; count += weight
                if count >= 8:
                    out[j * width + i] = total / count
        src = out
    return src


def derivatives(field, grid):
    nx, ny = grid.width, grid.height
    vx = [float('nan')] * (nx * ny)
    vy = [float('nan')] * (nx * ny)
    for j in range(1, ny - 1):
        for i in range(1, nx - 1):
            k = j * nx + i
            neighbors = [field[k-1], field[k+1], field[k-nx], field[k+nx]]
            if all(good(v) for v in neighbors):
                vx[k] = (neighbors[1] - neighbors[0]) / (grid.dx[k-1] + grid.dx[k])
                vy[k] = (neighbors[3] - neighbors[2]) / (grid.dy[k-nx] + grid.dy[k])
    return vx, vy


def norm(x, y):
    if not (good(x) and good(y)):
        return float('nan')
    return math.hypot(x, y)


def thermal_ridge(field, grid):
    xg, yg = derivatives(field, grid)
    magnitude = [norm(x, y) for x, y in zip(xg, yg)]
    mx, my = derivatives(magnitude, grid)
    tfp = []
    for a, b, x, y in zip(xg, yg, mx, my):
        mm = norm(a, b)
        tfp.append(-(x*a + y*b)/mm if mm and good(mm) and good(x) and good(y) else float('nan'))
    return magnitude, tfp, xg, yg


def _lerp(a, b, va, vb):
    t = va / (va - vb) if abs(va-vb)>1e-12 else 0.5
    return (a[0] + t * (b[0]-a[0]), a[1] + t * (b[1]-a[1]))


def contour_zero(values, strength, nx, ny, min_strength):
    """Marching squares at 0 with local magnitude gating; returned polylines are grid XY."""
    segments=[]
    corners=((0,0),(1,0),(1,1),(0,1))
    for j in range(1,ny-2):
        for i in range(1,nx-2):
            ids = (j*nx+i, j*nx+i+1, (j+1)*nx+i+1, (j+1)*nx+i)
            vv = [values[k] for k in ids]
            mm = [strength[k] for k in ids]
            if not all(good(v) for v in vv) or not all(good(v) for v in mm) or max(mm)<min_strength:
                continue
            cuts=[]
            for e in range(4):
                a=e; b=(e+1)%4
                if (vv[a] < 0 <= vv[b]) or (vv[b] < 0 <= vv[a]):
                    p1=(i+corners[a][0], j+corners[a][1]);p2=(i+corners[b][0],j+corners[b][1])
                    cuts.append(_lerp(p1,p2,vv[a],vv[b]))
            if len(cuts)==2:
                segments.append((cuts[0],cuts[1]))
            elif len(cuts)==4:
                segments.append((cuts[0],cuts[1]));segments.append((cuts[2],cuts[3]))
    return join_segments(segments)


def join_segments(segments):
    if not segments:
        return []
    nodes={}; neighbors={}
    def key(p): return (round(p[0],5),round(p[1],5))
    for a,b in segments:
        ka,kb=key(a),key(b)
        if ka==kb: continue
        nodes[ka]=a;nodes[kb]=b
        neighbors.setdefault(ka,[]).append(kb);neighbors.setdefault(kb,[]).append(ka)
    edges=set()
    def path(start):
        path_nodes=[start];last=None;current=start
        while True:
            choices=[n for n in neighbors.get(current,[]) if frozenset((current,n)) not in edges]
            if not choices:break
            nxt=choices[0]
            edges.add(frozenset((current,nxt)));path_nodes.append(nxt)
            last,current=current,nxt
            if len(neighbors.get(current,[]))!=2 or current==start:break
        return [nodes[k] for k in path_nodes]
    paths=[]
    for start in neighbors:
        if len(neighbors[start]) != 2:
            while any(frozenset((start,n)) not in edges for n in neighbors[start]):
                p=path(start)
                if len(p)>1: paths.append(p)
    for start in neighbors:
        while any(frozenset((start,n)) not in edges for n in neighbors[start]):
            p=path(start)
            if len(p)>1: paths.append(p)
    return paths


def length_km(path, grid):
    total=0.0
    for a,b in zip(path,path[1:]):
        q=grid.interpolated(*a);r=grid.interpolated(*b)
        total+=distance_km(q[0],q[1],r[0],r[1])
    return total


def xynearest(grid, xy):
    i=int(round(xy[0]));j=int(round(xy[1]));i=max(0,min(grid.width-1,i));j=max(0,min(grid.height-1,j))
    return j*grid.width+i


def _mean_valid(values):
    v=[x for x in values if good(x)]
    return sum(v)/len(v) if v else float('nan')


def wetbulb_potential_temperature(temperature, dewpoint=None, specific_humidity=None, pressure_hpa=850.0):
    """Low-tropospheric theta-w, following Bolton (1980)/Davies-Jones (2008).

    The formulation follows the thermodynamic approach published in Sansom's
    MIT-licensed front_id implementation, but is self-contained for the EVU
    Python 3.6-capable converter. Input temperature/dewpoint are K; q is kg/kg.
    Returns NaN rather than deriving values from unavailable moisture fields.
    """
    if not good(temperature) or not 185.0 < temperature < 340.0:
        return float('nan')
    if good(dewpoint) and 170.0 < dewpoint < 340.0:
        exponent=17.67*(dewpoint-273.15)/(dewpoint-29.65)
        e=6.112*math.exp(exponent)
    elif good(specific_humidity) and 0.0 < specific_humidity < .055:
        e=pressure_hpa*specific_humidity/(.622+.378*specific_humidity)
    else:
        return float('nan')
    if not .01 < e < .8*pressure_hpa:
        return float('nan')
    lr=math.log(e/6.112)
    td=273.15+243.5*lr/(17.67-lr)
    if td>temperature+3.0 or td<160.0:return float('nan')
    mix=.622*e/(pressure_hpa-e)
    tl=1.0/(1.0/(td-56.0)+math.log(temperature/td)/800.0)+56.0
    theta_l=temperature*(1000.0/(pressure_hpa-e))**(287.04/1005.7)*(temperature/tl)**(.28*mix)
    theta_e=theta_l*math.exp((3036.0/tl-1.78)*mix*(1+.448*mix))
    x=theta_e/273.15
    numerator=7.101574-20.68208*x+16.11182*x*x+2.574631*x*x*x-5.205688*x**4
    denominator=1-3.552497*x+3.781782*x*x-.6899655*x*x*x-.5929340*x**4
    if abs(denominator)<1.e-6:return float('nan')
    exponent=numerator/denominator
    if exponent<-50.0 or exponent>50.0:return float('nan')
    out=theta_e-math.exp(exponent)
    return out if 170.0 < out < 390.0 else float('nan')


def low_tropospheric_guidance(fields, grid):
    """Use highest available *complete* thermodynamic level, 850 preferred.

    A dry T profile is NOT substituted for theta-w: humidity is necessary.
    925-hPa fields may be terrain-masked. NaNs remain masked in the result.
    """
    psfc=fields.get('psfc')
    for level in ALOFT_LEVELS:
        t=fields.get('t{}'.format(level))
        td=fields.get('td{}'.format(level))
        q=fields.get('q{}'.format(level))
        if t is None or (td is None and q is None):continue
        vals=[]
        for i,x in enumerate(t):
            # Pressure-level fields below model terrain may be extrapolated.
            # Surface pressure is optional, but if supplied, strictly mask it.
            if psfc is not None and good(psfc[i]):
                p=psfc[i]/100. if psfc[i]>2000 else psfc[i]
                if p<level+3.0:
                    vals.append(float('nan'));continue
            vals.append(wetbulb_potential_temperature(x,td[i] if td is not None else None,
                                                     q[i] if q is not None else None,level))
        if sum(good(x) for x in vals)<max(25,int(.25*len(vals))):continue
        return smooth(vals,grid.width,grid.height,2),'{}-hPa theta-w'.format(level)
    return None,None


def center_features(grid, pressure, min_prominence=1.0, max_per_kind=35):
    """Conservative synoptic centers, distinct from the cyclone-track archive.

    Require a local extremum and surrounding MSLP contrast at a *synoptic*
    radius. A one-sided ridge, broad saddle, or 0.5-hPa thermally induced
    anomaly is not an independent H/L. Highs remain somewhat less demanding
    than lows because anticyclones are generally broad and flat.
    """
    nx,ny=grid.width,grid.height
    values=smooth(pressure,nx,ny,4)
    step=max(15.0,_mean_valid(grid.dx))
    local_r=max(2,int(round(105.0/step)))
    radii=sorted(set(max(local_r+2,int(round(k/step))) for k in (260.,430.,650.)))
    offsets=((-1,0),(1,0),(0,-1),(0,1),(-1,-1),(1,1),(-1,1),(1,-1))
    candidates=[]
    for j in range(local_r+1,ny-local_r-1):
        for i in range(local_r+1,nx-local_r-1):
            k=j*nx+i;p=values[k]
            if not good(p) or not 905.<p<1095.:continue
            nearby=[values[(j+dy*local_r)*nx+i+dx*local_r] for dy,dx in offsets]
            if sum(good(v) for v in nearby)<7:continue
            for kind in ('low','high'):
                sign=1 if kind=='high' else -1
                # A center must be the extremum in its immediate vicinity.
                if any(good(v) and sign*(p-v)<-.08 for v in nearby):continue
                threshold=max(min_prominence,1.9) if kind=='low' else max(.5,min_prominence*1.45)
                synoptic=[];nearby_support=False
                for r in radii:
                    sample=[]
                    for dy,dx in offsets:
                        ii=i+dx*r;jj=j+dy*r
                        if 0<=ii<nx and 0<=jj<ny:
                            v=values[jj*nx+ii]
                            if good(v):sample.append(sign*(p-v))
                    if len(sample)<7:continue
                    if r==radii[0]:
                        # Mid-scale ring verifies that the center is not just
                        # an infinitesimal impulse surrounded by a flat field.
                        nearby_support=sum(v>=.35 for v in sample)>=6
                        continue
                    supports=sum(v>=threshold for v in sample)
                    if supports>=7 and _mean_valid(sample)>=threshold:
                        synoptic.append((_mean_valid(sample),r,supports))
                if not nearby_support or not synoptic:continue
                strength,radius,coverage=max(synoptic)
                candidates.append((kind,p,i,j,strength,radius,coverage))
    out=[]
    for kind in ('low','high'):
        ranked=sorted((c for c in candidates if c[0]==kind),
                      key=lambda c:(-c[4],c[1] if kind=='low' else -c[1]))
        chosen=[]
        for c in ranked:
            i0,j0=c[2],c[3]
            samples=[(values[j*nx+i],i,j) for j in range(max(0,j0-1),min(ny,j0+2))
                     for i in range(max(0,i0-1),min(nx,i0+2)) if good(values[j*nx+i])]
            if not samples:continue
            _,i,j=(max(samples) if kind=='high' else min(samples))
            lon,lat=grid.at(i,j)
            # Same-kind features this close are typically local extrema
            # within the same broad synoptic high or low. Do not apply this
            # to opposite-kind systems or the independent research tracks.
            if any(distance_km(lon,lat,*f['geometry']['coordinates'])<480. for f in chosen):continue
            value=pressure[j*nx+i]
            if not good(value):value=values[j*nx+i]
            chosen.append({'type':'Feature','geometry':{'type':'Point','coordinates':[round(lon,4),round(lat,4)]},
                           'properties':{'type':kind,'pressure_hpa':round(value,1),
                                         'prominence_hpa':round(c[4],2),
                                         'synoptic_radius_km':round(c[5]*step),
                                         'radial_support_sectors':int(c[6]),
                                         'confidence':round(min(.95,.44+c[4]/13.0),2),
                                         'diagnostic':'synoptic-scale MSLP center; 7/8 radial closure and 480-km same-kind separation'}})
            if len(chosen)>=max_per_kind:break
        out.extend(chosen)
    return out


def _line_feature(grid,path,kind,score,side,length=None,other=None):
    p=[grid.interpolated(*xy) for xy in path]
    # Avoid making a dateline-spanning segment in geographic coordinates.
    for a,b in zip(p,p[1:]):
        if abs(b[0]-a[0])>180:
            return None
    props={'type':kind,'confidence':round(min(.94,max(.20,score)),2),'symbol_side':int(side),
           'length_km':round(length if length is not None else length_km(path,grid),1)}
    if other:props.update(other)
    return {'type':'Feature','geometry':{'type':'LineString','coordinates':p},'properties':props}


def _line_segments_evidence(path,grid,gx,gy,u,v,moisture=None):
    w=grid.width; speed=[]; warm=[]; normals=[]; dmd=[]
    for xy in path[::max(1,len(path)//24)]:
        k=xynearest(grid,xy)
        tx,ty=gx[k],gy[k]
        if not good(tx) or not good(ty) or math.hypot(tx,ty)<1e-8:continue
        normv=math.hypot(tx,ty)
        normals.append((tx/normv,ty/normv))
        if u is not None and v is not None and good(u[k]) and good(v[k]):
            # Positive cross-front wind points cold -> warm.
            speed.append((u[k]*tx + v[k]*ty)/normv)
        if moisture is not None and good(moisture[k]):dmd.append(moisture[k])
    if not normals:return None
    tangent=(path[-1][0]-path[0][0],path[-1][1]-path[0][1]);n0=normals[len(normals)//2]
    # Sign of the geographic 2D cross product (tangent x warm-side vector).
    cross = tangent[0]*n0[1]-tangent[1]*n0[0]
    side=1 if cross>0 else -1
    return _mean_valid(speed),side,_mean_valid(dmd)


def _sample_grid(values,grid,x,y):
    """NaN-safe bilinear field sampling at sub-grid positions."""
    if values is None or x<0 or y<0 or x>=grid.width-1 or y>=grid.height-1:return float('nan')
    i,j=int(x),int(y);a=x-i;b=y-j
    idx=j*grid.width+i
    v=(values[idx],values[idx+1],values[idx+grid.width],values[idx+grid.width+1])
    if not all(good(q) for q in v):return float('nan')
    return (1-a)*(1-b)*v[0]+a*(1-b)*v[1]+(1-a)*b*v[2]+a*b*v[3]


def _normal_east_north(grid,x,y,nx,ny):
    """Rotate the grid-relative thermal normal into physical east/north.

    Lambert grid i/j axes are not everywhere east/north. The original front
    classification projected native earth-relative U/V against unrotated
    grid derivatives, especially misleading over Canada/Alaska.
    """
    i=int(round(x));j=int(round(y))
    if i<=0 or j<=0 or i>=grid.width-1 or j>=grid.height-1:return nx,ny
    origin=grid.at(i,j)
    def bearing(other):
        east=((other[0]-origin[0]+180)%360-180)*111.0*math.cos(math.radians(origin[1]))
        north=(other[1]-origin[1])*111.0
        mag=math.hypot(east,north)
        return (east/mag,north/mag) if mag>1e-5 else (0,0)
    ei=bearing(grid.at(i+1,j));ej=bearing(grid.at(i,j+1))
    ex=nx*ei[0]+ny*ej[0];en=nx*ei[1]+ny*ej[1]
    mag=math.hypot(ex,en)
    return (ex/mag,en/mag) if mag>1e-5 else (nx,ny)


def _polyline_smooth(path):
    if len(path)<6:return path
    src=path
    for unused in range(2):
        src=[src[0]]+[((src[i-1][0]+2*src[i][0]+src[i+1][0])/4.0,
                         (src[i-1][1]+2*src[i][1]+src[i+1][1])/4.0)
                        for i in range(1,len(src)-1)]+[src[-1]]
    return src


# The viewer already includes a generalized coastline dataset. Bundle a copy
# with the converter so detection does NOT require a network/map server or the
# viewer's installation path. The coast is a *quality-control mask*, never a
# substituted thermal or pressure observation.
_COAST_INDEX=None
_COAST_NEAREST={}


def _coast_index():
    global _COAST_INDEX
    if _COAST_INDEX is not None:return _COAST_INDEX
    path=Path(__file__).with_name('surface_weather_coast.geojson')
    if not path.is_file():
        raise ValueError('Missing surface_weather_coast.geojson: install bundled coastline QC asset')
    source=json.loads(path.read_text())
    bins={}
    # Index short coastline segments in 2-degree geographic bins. A single
    # global asset works for CONUS, Alaska, Europe and ocean-facing regions.
    for feature in source.get('features',[]):
        geometry=feature.get('geometry',{})
        if geometry.get('type')!='LineString':continue
        points=geometry.get('coordinates',[])
        for a,b in zip(points,points[1:]):
            ax,ay=a[:2];bx,by=b[:2]
            if abs(bx-ax)>180 or not all(good(v) for v in (ax,ay,bx,by)):continue
            west,east=sorted((ax,bx));south,north=sorted((ay,by))
            ix0,ix1=int(math.floor(west/2.)),int(math.floor(east/2.))
            iy0,iy1=int(math.floor(south/2.)),int(math.floor(north/2.))
            if (ix1-ix0+1)*(iy1-iy0+1)>60:continue
            segment=(ax,ay,bx,by)
            for ix in range(ix0,ix1+1):
                for iy in range(iy0,iy1+1):bins.setdefault((ix,iy),[]).append(segment)
    _COAST_INDEX=bins
    return bins


def _near_coast(lon,lat):
    """Nearest coastal segment: (distance km, local east/north tangent).

    Returned distance is approximate within ~120 km, sufficient only for a
    conservative coast-following artifact test (not precise coastal mapping).
    """
    key=(round(lon,2),round(lat,2))
    hit=_COAST_NEAREST.get(key)
    if hit is not None:return hit
    bins=_coast_index()
    radius=118.
    coslat=max(.12,abs(math.cos(math.radians(lat))))
    ix=int(math.floor(lon/2.));iy=int(math.floor(lat/2.))
    rx=max(1,int(math.ceil(radius/(111.*coslat*2.)))+1)
    ry=2
    best=(float('inf'),0.,0.)
    seen=set()
    for bx in range(ix-rx,ix+rx+1):
        for by in range(iy-ry,iy+ry+1):
            for line in bins.get((bx,by),()):
                if line in seen:continue
                seen.add(line)
                x1=(line[0]-lon)*111.19*coslat;y1=(line[1]-lat)*111.19
                dx=(line[2]-line[0])*111.19*coslat
                dy=(line[3]-line[1])*111.19
                length2=dx*dx+dy*dy
                if length2<1e-7:continue
                t=max(0.,min(1.,-(x1*dx+y1*dy)/length2))
                distance=math.hypot(x1+t*dx,y1+t*dy)
                if distance<best[0]:
                    scale=math.sqrt(length2)
                    best=(distance,dx/scale,dy/scale)
    if len(_COAST_NEAREST)>180000:_COAST_NEAREST.clear()
    _COAST_NEAREST[key]=best
    return best


def _coast_aligned(grid,x,y,nex,nen):
    lon,lat=grid.at(int(round(x)),int(round(y)))
    dist,ex,ey=_near_coast(lon,lat)
    # A crossing synoptic front is not coast-following and must not be
    # excluded simply for touching land. The thermal normal must be nearly
    # perpendicular to the coastline tangent.
    return dist<=100. and abs(-ey*nex+ex*nen)>=.76


def _ridge_peak_evidence(x,y,grid,magnitude,gx,gy,min_strength):
    """Verify that a TFP zero contour is a *maximum* of gradient strength.

    Zero TFP also occurs at gradient minima and flat inflection regions. A
    plausible front/dryline needs a cross-normal gradient-strength peak.
    Sample at a fixed physical scale to avoid privileging fine model grids.
    This is a candidate QC step, not a substitute for dynamical evidence.
    """
    k=xynearest(grid,(x,y))
    a,b=gx[k],gy[k]
    if not all(good(z) for z in (a,b)) or math.hypot(a,b)<1.e-8:
        return None
    n=math.hypot(a,b);a/=n;b/=n
    step=max(8.,min(grid.dx[k],grid.dy[k]))
    offset=max(1.25,min(4.5,65./step))
    center=_sample_grid(magnitude,grid,x,y)
    left=_sample_grid(magnitude,grid,x-a*offset,y-b*offset)
    right=_sample_grid(magnitude,grid,x+a*offset,y+b*offset)
    if not all(good(z) for z in (center,left,right)):
        return None
    if center<min_strength:
        return None
    # Both flanks must weaken: excludes TFP crossings at gradient minima,
    # plateaus, and monotonic/coastal temperature ramps. A modest prominence
    # allows broad genuine synoptic fronts on ~35-km sampled grids.
    prominence=center-max(left,right)
    if prominence<max(.0015,.055*center):
        return None
    return {'ridge_prominence_k_100km':100.*prominence,
            'ridge_peak_gradient_k_100km':100.*center}


def _front_diagnostic(x,y,grid,temp,pressure,u,v,gx,gy,threshold,aloft=None,prior=None,lag_hours=None,magnitude=None):
    """At one location, independently assess the *surface* boundary segment.

    Derivatives are grid-axis quantities in K/km; vector dot products use
    rotated earth-relative normals. A valid thermal ridge only contributes
    when the pressure and/or wind field supplies frontal evidence.
    """
    k=xynearest(grid,(x,y));a,b=gx[k],gy[k]
    ridge=_ridge_peak_evidence(x,y,grid,magnitude,gx,gy,threshold) if magnitude is not None else None
    if magnitude is not None and ridge is None:return None
    if not good(a) or not good(b):return None
    magnitude=math.hypot(a,b)
    if magnitude<.5*threshold:return None
    a/=magnitude;b/=magnitude
    cell=max(8.0,min(grid.dx[k],grid.dy[k]))
    offset=max(1.5,min(6.0,95.0/cell))
    cold=(x-a*offset,y-b*offset);warm=(x+a*offset,y+b*offset)
    tc=_sample_grid(temp,grid,*cold);tw=_sample_grid(temp,grid,*warm)
    if not good(tc) or not good(tw):return None
    contrast=tw-tc
    if contrast<3.5:return None
    pc=_sample_grid(pressure,grid,x,y)
    p0=_sample_grid(pressure,grid,*cold);p1=_sample_grid(pressure,grid,*warm)
    depth=(p0+p1)*.5-pc if all(good(q) for q in (p0,p1,pc)) else 0.
    uc=_sample_grid(u,grid,*cold);vc=_sample_grid(v,grid,*cold)
    uw=_sample_grid(u,grid,*warm);vw=_sample_grid(v,grid,*warm)
    ue=_sample_grid(u,grid,x,y);ve=_sample_grid(v,grid,x,y)
    if not all(good(q) for q in (uc,vc,uw,vw,ue,ve)):return None
    nex,nen=_normal_east_north(grid,x,y,a,b)
    windshift=math.hypot(uw-uc,vw-vc)
    converg=(uc-uw)*nex+(vc-vw)*nen
    # Require *coupled* pressure/flow evidence, not a one-field wind shift.
    # For a front without a strong trough, wind shift AND convergence must
    # both be substantial. This reduces ordinary sea-breeze/diurnal edges.
    supported=(depth>=.50 and (windshift>=3.8 or converg>=1.6)) or (windshift>=6.0 and converg>=2.6)
    if not supported:return None
    above=float('nan')
    if aloft is not None:
        lower=_sample_grid(aloft,grid,*cold);upper=_sample_grid(aloft,grid,*warm)
        if good(lower) and good(upper):above=upper-lower
    if _coast_aligned(grid,x,y,nex,nen):
        # Land/water T2m gradients can follow the same coastline for hundreds
        # of kilometers, but their shallow thermal contrast is not proof of a
        # synoptic front. Demand coherent kinematic AND pressure evidence,
        # with lower-tropospheric baroclinicity helping when available.
        deep=depth>=1.0 and windshift>=4.5 and converg>=1.5
        vertical=good(above) and above>=2.0 and depth>=.50 and windshift>=5.0 and converg>=2.0
        if not (deep or vertical):return None
        if good(above) and above<1.2 and depth<1.5:return None
    displacement=float('nan')
    if prior is not None and lag_hours and lag_hours>0:
        before=_sample_grid(prior,grid,x,y);now=_sample_grid(temp,grid,x,y)
        if good(before) and good(now):
            displacement=-(now-before)*1000.0/(lag_hours*3600.0*magnitude)
            if abs(displacement)>35.0:displacement=float('nan')
    return {'ridge_prominence_k_100km':ridge['ridge_prominence_k_100km'] if ridge else float('nan'),
            'normal_wind':ue*nex+ve*nen,'wind_change':windshift,
            'pressure_trough':max(0.,depth),'temp_contrast':contrast,
            'aloft_contrast':above,'temporal_motion':displacement,
            'convergence':converg}


def _sections_from_checks(path, checks, grid, min_length=320):
    """Only emit connected pieces with repeatedly corroborated conditions."""
    supported=[c is not None for c in checks]
    # Bridge ONE missing vertex, not an unsampled 100+ km discontinuity.
    for k in range(1,len(supported)-1):
        if supported[k-1] and supported[k+1] and not supported[k]:supported[k]=True
    sections=[];begin=None
    for k,ok in enumerate(supported+[False]):
        if ok and begin is None:begin=k
        elif not ok and begin is not None:
            pathpart=path[begin:k]
            if len(pathpart)>=5 and length_km(pathpart,grid)>=min_length:
                evidence=[c for c in checks[begin:k] if c is not None]
                if len(evidence)>=4 and len(evidence)/float(len(pathpart))>=.75:
                    sections.append((pathpart,evidence))
            begin=None
    return sections


def _supported_front_sections(path,grid,temp,pressure,u,v,gx,gy,threshold,aloft=None,prior=None,lag_hours=None,magnitude=None):
    """Reject unsupported lengths of otherwise plausible thermal ridges."""
    checks=[_front_diagnostic(x,y,grid,temp,pressure,u,v,gx,gy,threshold,
                             aloft,prior,lag_hours,magnitude) for x,y in path]
    return _sections_from_checks(path,checks,grid,320)


def _median_valid(values):
    seq=sorted(v for v in values if good(v))
    if not seq:return float('nan')
    mid=len(seq)//2
    return seq[mid] if len(seq)%2 else (seq[mid-1]+seq[mid])/2.


def _classify_front(evidence,has_previous=False):
    """Conservative classification of an already dynamically supported front.

    A temperature-tendency estimate is *apparent* motion, not explicit object
    tracking. Surface normal wind is an even weaker proxy. Do not infer a
    stationary front just because the normal wind happens to be weak.
    """
    winds=[e['normal_wind'] for e in evidence if good(e.get('normal_wind'))]
    wind=_median_valid(winds)
    wind_consistency=(sum((v>=0)==(wind>=0) for v in winds)/float(len(winds)) if winds else 0.)
    motion=[e['temporal_motion'] for e in evidence if good(e.get('temporal_motion'))]
    coverage=len(motion)/float(max(1,len(evidence)))
    if has_previous and len(motion)>=5 and coverage>=.70:
        median=_median_valid(motion)
        # Sign coherence is meaningful only when the magnitude exceeds the
        # small-motion deadband. Near-zero values have arbitrary signs.
        moving=[v for v in motion if abs(v)>=1.8]
        coherence=(sum((v>=0)==(median>=0) for v in moving)/float(len(moving)) if moving else 0.)
        nearzero=sum(abs(v)<1.5 for v in motion)/float(len(motion))
        # Resist large apparent propagation due to diabatic T2m changes.
        if abs(median)>=2.0 and abs(median)<=20.0 and coherence>=.80 and len(moving)>=.65*len(motion):
            # Broad, coherent opposite normal flow is evidence that local
            # temperature tendencies may be diabatic rather than motion.
            if good(wind) and abs(wind)>=3.5 and wind_consistency>=.80 and wind*median<0:
                return (None,'temporal_wind_disagreement',median,coherence)
            return ('cold_front' if median>0 else 'warm_front',
                    'coherent_apparent_temporal_motion',median,coherence)
        if nearzero>=.80 and good(wind) and abs(wind)<2.0:
            return ('stationary_front','weak_apparent_motion_with_low_normal_flow',median,nearzero)
        # Where well-sampled temporal evidence is ambiguous, don't silently
        # replace it with a conflicting or physically unsupported wind label.
        return (None,'incoherent_temporal_motion',median,coherence)
    # No usable temporal information: require unusually coherent normal flow
    # AND actual synoptic pressure/convergence support. The line location was
    # already established independently by the thermal/dynamical ridge checks.
    trough=_median_valid([e.get('pressure_trough',float('nan')) for e in evidence])
    converge=_median_valid([e.get('convergence',float('nan')) for e in evidence])
    shift=_median_valid([e.get('wind_change',float('nan')) for e in evidence])
    strong_dynamics=((good(trough) and trough>=.8 and good(shift) and shift>=5.0) or
                     (good(converge) and converge>=3.0 and good(shift) and shift>=7.0))
    if strong_dynamics and good(wind) and abs(wind)>=4.0 and wind_consistency>=.84:
        return ('cold_front' if wind>0 else 'warm_front',
                'strong_dynamics_wind_proxy_unverified_motion',wind,wind_consistency)
    return (None,'insufficient_motion_evidence',float('nan'),0.)


def _line_quality(path,grid,temp,pressure,dewpoint,u,v,gx,gy,threshold,
                  aloft=None,prior=None,lag_hours=None,magnitude=None):
    samples=[_front_diagnostic(x,y,grid,temp,pressure,u,v,gx,gy,threshold,aloft,prior,lag_hours,magnitude)
             for x,y in path[::max(1,len(path)//70)]]
    valid=[v for v in samples if v is not None]
    if len(valid)<4 or len(valid)<.75*len(samples):return None
    avgwind=_mean_valid([p['normal_wind'] for p in valid])
    goodaloft=[p['aloft_contrast'] for p in valid if good(p['aloft_contrast'])]
    return {'support':len(valid)/float(len(samples)),'normal_wind':avgwind,
            'ridge_prominence_k_100km':_mean_valid([p['ridge_prominence_k_100km'] for p in valid]),
            'wind_change':_mean_valid([p['wind_change'] for p in valid]),
            'pressure_trough':_mean_valid([p['pressure_trough'] for p in valid]),
            'temp_contrast':_mean_valid([p['temp_contrast'] for p in valid]),
            'aloft_contrast':_mean_valid(goodaloft),
            'aloft_fraction':len(goodaloft)/float(len(valid)),
            'temporal_samples':sum(good(p['temporal_motion']) for p in valid),
            'evidence':valid}


def _duplicate_line(feature,prior,threshold_km=110):
    """Remove parallel/near-identical TFP branches from the same frontal zone."""
    coords=feature['geometry']['coordinates']
    if len(coords)<3:return False
    pts=coords[::max(1,len(coords)//15)]
    for existing in prior:
        old=existing['geometry']['coordinates'][::max(1,len(existing['geometry']['coordinates'])//30)]
        overlapping=sum(any(distance_km(p[0],p[1],q[0],q[1])<threshold_km for q in old) for p in pts)
        if overlapping>=.65*len(pts):return True
    return False


def boundary_features(grid,fields,kind='fronts',min_length=350):
    nx,ny=grid.width,grid.height
    T=fields.get('t2m');D=fields.get('dpt2m');U=fields.get('u10');V=fields.get('v10');P=fields.get('mslp')
    if T is None or U is None or V is None:return []
    if kind=='fronts' and P is None:return []
    if kind=='dryline' and D is None:return []
    tr=smooth(T if kind=='fronts' else D,nx,ny,3)
    magnitude,tfp,gx,gy=thermal_ridge(tr,grid)
    threshold=.037 if kind=='fronts' else .062
    lines=contour_zero(tfp,magnitude,nx,ny,threshold)
    features=[]
    temp=smooth(T,nx,ny,3)
    pressure=smooth(P,nx,ny,2) if P is not None else None
    moisture=smooth(D,nx,ny,3) if D is not None else None
    above=fields.get('_aloft_theta_w')
    prior=fields.get('_prior_t2m')
    lag=fields.get('_prior_lag_hours')
    tg=None
    if kind=='dryline':tg,unused,unused2,unused3=thermal_ridge(temp,grid)
    for fullpath in lines:
        length=length_km(fullpath,grid)
        if length<(400 if kind=='fronts' else 350):continue
        # No closed rings: these are often diurnal/terrain thermal pools.
        span=distance_km(*grid.interpolated(*fullpath[0]),*grid.interpolated(*fullpath[-1]))
        if length<1800 and span<.12*length:continue
        if length<1400 and span>0 and length/max(span,1)>3.2:continue
        if kind=='fronts':
            sections=_supported_front_sections(fullpath,grid,temp,pressure,U,V,gx,gy,
                                              threshold,above,prior,lag,magnitude)
            for path,checks in sections:
                km=length_km(path,grid)
                mid=grid.interpolated(*path[len(path)//2]); lon,lat=mid
                if not (15<lat<75):continue
                take=path[::max(1,len(path)//45)]
                gmean=_mean_valid([magnitude[xynearest(grid,p)] for p in take])
                if not good(gmean) or gmean<threshold*1.25:continue
                ev=_line_quality(path,grid,temp,pressure,moisture,U,V,gx,gy,threshold,
                                 above,prior,lag,magnitude)
                if ev is None:continue
                ftype,classification,speed,consistency=_classify_front(ev['evidence'],prior is not None)
                if ftype is None:continue
                side_ev=_line_segments_evidence(path,grid,gx,gy,U,V)
                if side_ev is None:continue
                # A coherent 850/925 hPa baroclinic zone helps confidence but
                # is not a mandatory positional match with a surface front.
                support_aloft=good(ev['aloft_contrast']) and ev['aloft_contrast']>=2.0
                score=min(.92,.38+.18*ev['support']+.012*ev['temp_contrast']
                          +.012*ev['wind_change']+.025*ev['pressure_trough']
                          +(.06 if support_aloft else 0))
                info={'thermal_gradient_k_100km':round(gmean*100,2),
                      'cross_front_temp_contrast_k':round(ev['temp_contrast'],2),
                      'ridge_prominence_k_100km':round(ev['ridge_prominence_k_100km'],2),
                      'kinematic_support_fraction':round(ev['support'],2),
                      'wind_change_mps':round(ev['wind_change'],2),
                      'pressure_trough_hpa':round(ev['pressure_trough'],2),
                      'classification':classification,
                      'classification_speed_mps':round(speed,2),
                      'classification_consistency':round(consistency,2),
                      'aloft_thermal_support':bool(support_aloft),
                      'diagnostic':'contiguous surface thermal boundary with coupled pressure/flow evidence and coastal QC'}
                if good(ev['aloft_contrast']):info['aloft_theta_w_contrast_k']=round(ev['aloft_contrast'],2)
                line=_line_feature(grid,_polyline_smooth(path),ftype,score,side_ev[1],km,info)
                if line:features.append(line)
        else:
            # For drylines require a contiguous Plains moisture discontinuity
            # with genuine cross-boundary wind change, evaluated in earth
            # coordinates, not a hard-coded Lambert-grid +i direction.
            checks=[]
            for x,y in fullpath:
                pos=grid.interpolated(x,y);lon,lat=pos
                if not (-112<lon<-92 and 23<lat<49):
                    checks.append(None);continue
                k=xynearest(grid,(x,y));a,b=gx[k],gy[k]
                if not good(a) or not good(b) or math.hypot(a,b)<threshold:
                    checks.append(None);continue
                peak=_ridge_peak_evidence(x,y,grid,magnitude,gx,gy,threshold)
                if peak is None:checks.append(None);continue
                mag=math.hypot(a,b);a/=mag;b/=mag
                east,north=_normal_east_north(grid,x,y,a,b)
                if east<.5:checks.append(None);continue
                offset=max(1.6,min(5.0,100.0/max(8.0,min(grid.dx[k],grid.dy[k]))))
                dry=(x-a*offset,y-b*offset);wet=(x+a*offset,y+b*offset)
                d_dry=_sample_grid(moisture,grid,*dry);d_wet=_sample_grid(moisture,grid,*wet)
                if not good(d_dry) or not good(d_wet) or d_wet-d_dry<7.0:
                    checks.append(None);continue
                tdry=_sample_grid(temp,grid,*dry);twet=_sample_grid(temp,grid,*wet)
                if good(tdry) and good(twet) and abs(twet-tdry)>7.0:
                    checks.append(None);continue
                udry=_sample_grid(U,grid,*dry);vdry=_sample_grid(V,grid,*dry)
                uwet=_sample_grid(U,grid,*wet);vwet=_sample_grid(V,grid,*wet)
                if not all(good(t) for t in (udry,vdry,uwet,vwet)):
                    checks.append(None);continue
                change=math.hypot(uwet-udry,vwet-vdry)
                convergence=(udry-uwet)*east+(vdry-vwet)*north
                # A dryline should be supported by moisture + a coherent
                # wind discontinuity, usually convergence or a distinct
                # dry-side/wet-side flow regime. A strong dewpoint gradient
                # alone frequently follows vegetation and terrain boundaries.
                wind_regime=(udry>=uwet+1.0 and vwet>=vdry+1.0)
                if change<3.5 or not (convergence>=1.2 or wind_regime):
                    checks.append(None);continue
                if tg and good(tg[k]) and tg[k]>.05:
                    checks.append(None);continue
                checks.append({'dewpoint_delta':d_wet-d_dry,'wind_change':change,
                               'convergence':convergence,'wind_regime':wind_regime,
                               'ridge_prominence':peak['ridge_prominence_k_100km']})
            for path,valid in _sections_from_checks(fullpath,checks,grid,300):
                sample_path=path[::max(1,len(path)//45)]
                gmean=_mean_valid([magnitude[xynearest(grid,p)] for p in sample_path])
                if not good(gmean) or gmean<threshold*1.15:continue
                km=length_km(path,grid)
                side=_line_segments_evidence(path,grid,gx,gy,U,V)
                change=_mean_valid([c['wind_change'] for c in valid])
                score=min(.88,.35+min(.25,gmean*2)+min(.23,change/25))
                line=_line_feature(grid,_polyline_smooth(path),'dryline',score,
                        side[1] if side else 1,km,{
                        'dewpoint_gradient_k_100km':round(gmean*100,2),
                        'moisture_contrast_k':round(_mean_valid([c['dewpoint_delta'] for c in valid]),2),
                        'wind_change_mps':round(change,2),
                        'cross_boundary_convergence_mps':round(_mean_valid([c['convergence'] for c in valid]),2),
                        'ridge_prominence_k_100km':round(_mean_valid([c['ridge_prominence'] for c in valid]),2),
                        'supported_fraction':round(len(valid)/float(len(path)),2),
                        'diagnostic':'dewpoint-gradient ridge with cross-boundary wind/convergence evidence'})
                if line:features.append(line)
    features.sort(key=lambda f:(-f['properties']['confidence']*min(1,f['properties']['length_km']/700),
                                -f['properties']['length_km']))
    result=[]
    for f in features:
        if not _duplicate_line(f,result):result.append(f)
        if len(result)>=(18 if kind=='fronts' else 6):break
    return result


def trough_features(grid,pressure,excluded_lines=None,min_length=360,u=None,v=None):
    # Pressure trough heuristic: spatially coherent relative pressure deficits
    # at an intermediate scale, requiring cross-axis minima and no near front.
    nx,ny=grid.width,grid.height
    pr=smooth(pressure,nx,ny,3)
    scores=[0.0]*(nx*ny)
    r=4
    for j in range(r,ny-r):
        for i in range(r,nx-r):
            k=j*nx+i;center=pr[k]
            if not good(center):continue
            diffs=[]
            for dj,di in ((0,r),(0,-r),(r,0),(-r,0)):
                val=pr[(j+dj)*nx+i+di]
                if good(val):diffs.append(val-center)
            if len(diffs)==4:
                horizontal=min(diffs[0],diffs[1]);vertical=min(diffs[2],diffs[3])
                score=max(horizontal,vertical)
                if score>1.15:scores[k]=score
    # Nonmaximum ridge score, then trace adjacent cells. This intentionally
    # prefers conservatism to decorating every small mesoscale pressure ripple.
    binary=set()
    for j in range(r+1,ny-r-1):
        for i in range(r+1,nx-r-1):
            k=j*nx+i;s=scores[k]
            if s<1.25:continue
            # Only accept ridge peaks along one of two cross-axis directions.
            if ((s>=scores[k-1] and s>scores[k+1]) or (s>=scores[k-nx] and s>scores[k+nx])):
                binary.add((i,j))
    # Trace graph of 8-connected ridge candidates. Degenerate junctions are split.
    adj={}
    for p in binary:
        neighbors=[]
        for dj,di in ((-1,0),(1,0),(0,-1),(0,1),(-1,-1),(-1,1),(1,-1),(1,1)):
            nxt=(p[0]+di,p[1]+dj)
            if nxt in binary: neighbors.append(nxt)
        adj[p]=neighbors
    seen=set();traces=[]
    for p in binary:
        if p in seen or len(adj[p])>2:continue
        if len(adj[p])==2:continue
        line=[p];seen.add(p);cur=p;prev=None
        while True:
            choices=[v for v in adj[cur] if v!=prev and v not in seen and len(adj[v])<=2]
            if not choices:break
            nxt=choices[0];line.append(nxt);seen.add(nxt);prev,cur=cur,nxt
        if len(line)>6:traces.append(line)
    out=[]
    excluded=excluded_lines or []
    for path in traces:
        km=length_km(path,grid)
        if km<min_length:continue
        q=grid.interpolated(*path[len(path)//2])
        # Skip boundaries overlapping front/dryline features.
        if any(any(distance_km(q[0],q[1],pt[0],pt[1])<80 for pt in feature['geometry']['coordinates'][::max(1,len(feature['geometry']['coordinates'])//15)]) for feature in excluded):
            continue
        # Where surface winds are available, a true trough should also have
        # a coherent directional or speed change across its axis. Merely
        # tracing MSLP contour indentations can invent troughs near lows.
        windshift=float('nan')
        if u is not None and v is not None:
            shifts=[];count=0
            for ix in range(2,len(path)-2,max(1,len(path)//35)):
                x,y=path[ix]
                tx=path[ix+2][0]-path[ix-2][0]
                ty=path[ix+2][1]-path[ix-2][1]
                mm=math.hypot(tx,ty)
                if mm<.01:continue
                a,b=-ty/mm,tx/mm
                off=max(1.7,min(4.,95./max(8.,min(grid.dx[xynearest(grid,(x,y))],grid.dy[xynearest(grid,(x,y))]))))
                p0=(x-a*off,y-b*off);p1=(x+a*off,y+b*off)
                vals=(_sample_grid(u,grid,*p0),_sample_grid(v,grid,*p0),
                      _sample_grid(u,grid,*p1),_sample_grid(v,grid,*p1))
                if all(good(z) for z in vals):
                    count+=1;shifts.append(math.hypot(vals[2]-vals[0],vals[3]-vals[1]))
            if count>=4:
                windshift=_median_valid(shifts)
                if windshift<2.5:continue
        depth=_mean_valid([scores[xynearest(grid,p)] for p in path])
        info={'relative_pressure_deficit_hpa':round(depth,2),
              'diagnostic':'elongated MSLP trough; cross-axis wind checked where available'}
        if good(windshift):info['cross_axis_wind_change_mps']=round(windshift,2)
        feat=_line_feature(grid,_polyline_smooth(path),'trough',min(.7,.3+depth/10),1,km,info)
        if feat:out.append(feat)
    out.sort(key=lambda p:-p['properties']['length_km'])
    return out[:10]


def detect(attrs, fields, model=None, init=None, hour=None, max_points=90000):
    """Public in-memory analysis API (same engine as the Zarr scan path)."""
    return detect_on_grid(GeoGrid(attrs,1),fields,model,init,hour)


def parse_store(store):
    name = Path(store).name
    hit = STORE_RE.match(name)
    if hit:
        model, date, cycle = hit.groups()
        return model, date + cycle, False
    hit = ANALYSIS_RE.match(name)
    if hit:
        return 'analysis_' + hit.group(1), hit.group(2), True
    raise ValueError('Unsupported EVU surface-weather Zarr store: ' + name)


def analyze_store(store, hour, max_points=90000):
    store = Path(store)
    model, stamp, is_analysis = parse_store(store)
    if is_analysis and hour != 0:
        raise ValueError('Single-valid-time analysis stores only support hour 0')
    attrs = json.loads((store/'.zattrs').read_text())
    grid_attrs = attrs.get('grid', attrs)
    stride = auto_stride(grid_attrs, max_points)
    geom = GeoGrid(grid_attrs, stride)
    fields={key:read_field(store,key,hour,geom) for key in FIELDS}
    if fields['mslp'] is None:raise ValueError('No MSLP chunk at F{:03d}'.format(hour))
    # 850/925 thermodynamics: valid only when the optional fields share the
    # store grid. Never fabricate missing upper-level dewpoint or humidity.
    if (store/'psfc'/'{}.0.0'.format(hour)).is_file():
        try:fields['psfc']=read_field(store,'psfc',hour,geom)
        except (ValueError,OSError,zlib.error):pass
    for level in ALOFT_LEVELS:
        tname='t{}'.format(level)
        if not (store/tname/'{}.0.0'.format(hour)).is_file():continue
        try:
            fields[tname]=read_field(store,tname,hour,geom)
            for mname in ('td{}'.format(level),'q{}'.format(level)):
                if not (store/mname/'{}.0.0'.format(hour)).is_file():continue
                fields[mname]=read_field(store,mname,hour,geom)
                if fields[mname] is not None:break
        except (ValueError,OSError,zlib.error) as exc:
            logging.info('Skipping optional %s thermodynamics: %s',tname,exc)
            fields.pop(tname,None)
            fields.pop('td{}'.format(level),None)
            fields.pop('q{}'.format(level),None)
        if fields.get(tname) is not None and (fields.get('td{}'.format(level)) is not None or fields.get('q{}'.format(level)) is not None):
            break  # prefer 850-hPa guidance; 925 is a fallback
    if not is_analysis and hour>=1 and fields.get('t2m') is not None:
        # Use the most recent available earlier forecast valid hour within six
        # hours, not a presumed F(h-3) that the model never published.
        for prev in range(hour-1,max(-1,hour-7),-1):
            if (store/'t2m'/'{}.0.0'.format(prev)).is_file():
                try:
                    fields['_prior_t2m']=read_field(store,'t2m',prev,geom)
                    fields['_prior_lag_hours']=hour-prev
                except (ValueError,OSError,zlib.error):pass
                break
    product=detect_on_grid(geom,fields,model,stamp,hour)
    product['metadata']['grid_stride'] = stride
    product['metadata']['native_grid_points'] = geom.nx * geom.ny
    product['metadata']['analyzed_grid_points'] = geom.width * geom.height
    product['metadata']['requested_max_points'] = max_points
    product['metadata']['source_store'] = store.name
    return product


def detect_on_grid(geom,fields,model=None,init=None,hour=None):
    # Reuse detection on a sampled grid without recomputing geo transforms.
    # This local routine mirrors detect() and uses the supplied native geometry.
    n=geom.width*geom.height
    pressure=fields.get('mslp')
    if pressure is None or len(pressure)!=n:raise ValueError('MSLP missing/mismatched')
    mvals=[v for v in pressure[::max(1,n//150)] if good(v)]
    if not mvals:raise ValueError('MSLP has no finite values')
    med=sorted(mvals)[len(mvals)//2]
    if 50000<med<120000:pressure=[x/100.0 if good(x) else float('nan') for x in pressure]
    elif not (900<med<1100):raise ValueError('MSLP outside expected atmospheric limits')
    other={key:values for key,values in fields.items() if key!='mslp' and values is not None}
    for key,values in other.items():
        if key=='_prior_lag_hours':continue
        if len(values)!=n:raise ValueError('Mismatched '+key)
    centers=center_features(geom,pressure)
    other['mslp']=pressure
    above,above_name=low_tropospheric_guidance(other,geom)
    if above is not None:other['_aloft_theta_w']=above
    boundaries=boundary_features(geom,other,'fronts')
    drylines=boundary_features(geom,other,'dryline')
    troughs=trough_features(geom,pressure,boundaries+drylines,u=other.get('u10'),v=other.get('v10'))
    result=centers+boundaries+drylines+troughs
    missing=[x for x in FIELDS if x!='mslp' and x not in other]
    for feature in result:
        feature['properties'].update({'algorithm':VERSION,'objective_analysis':True,'source_model':model,
                                      'source_init':init,'forecast_hour':hour})
    return {'type':'FeatureCollection','features':result,
            'metadata':{'schema':'evu-surface-weather-1','algorithm':VERSION,
                        'status':'experimental-conservative-synoptic-candidates-not-official-WPC-analysis',
                        'source_model':model,'source_init':init,'forecast_hour':hour,
                        'missing_inputs':missing,'aloft_thermal_guidance':above_name,
                        'temporal_lag_hours':other.get('_prior_lag_hours'),
                        'available_input_fields':sorted(k for k in fields if not k.startswith('_') and fields[k] is not None),
                        'available_types':['high','low','cold_front','warm_front','stationary_front','dryline','trough'],
                        'occluded_front_status':'not inferred without synoptic topological validation',
                        'coordinate_system':'EPSG:4326','source':'EVU native NWP Zarr surface fields',
                        'method':'synoptic radial MSLP centers; contiguous thermal ridges with coupled pressure/flow evidence; conservative temporal/front-type QC, coastline QC, optional 850/925-hPa theta-w',
                        'coastal_qc_asset':'surface_weather_coast.geojson',
                        'coastal_qc':'near-coast (<100 km) parallel thermal boundaries require joint kinematic and pressure support'}}


def write_atomic(path,obj):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    fd,name=tempfile.mkstemp(dir=str(path.parent),prefix='.'+path.name+'.',suffix='.tmp')
    try:
        with os.fdopen(fd,'w') as f:
            json.dump(obj,f,allow_nan=False,separators=(',',':'))
            f.flush()
            os.fchmod(f.fileno(),0o644)
        os.replace(name,str(path))
    finally:
        if os.path.exists(name):os.unlink(name)


def needs_regeneration(path,latest=0,overwrite=False,expected_stride=None):
    """Check source freshness *and* science method without reading huge files.

    Metadata is written last in our compact GeoJSON. Inspecting only the
    final 2 KiB avoids repeated whole-file reads on a shared filesystem.
    Files from the old v0.1 method must regenerate even if their source
    Zarr chunks are unchanged. If an updated point budget changes the effective
    synoptic grid stride, regenerate that product. An unchanged stride does not
    require a costly rebuild just because the user increased the soft budget.
    """
    path=Path(path)
    if overwrite or not path.is_file():return True
    try:
        if path.stat().st_mtime<latest:return True
        with path.open('rb') as f:
            f.seek(max(0,path.stat().st_size-2048))
            tail=f.read()
        valid_method = ('"algorithm":"'+VERSION+'"').encode('utf8') in tail
        valid_stride = (expected_stride is None or
                        ('"grid_stride":'+str(expected_stride)).encode('utf8') in tail)
        return not (valid_method and valid_stride)
    except OSError:
        return True


def generate(store,output_dir,hours,max_points=90000,overwrite=False,deadline=None,errors=None):
    store=Path(store)
    model,stamp,is_analysis=parse_store(store)
    output_dir=Path(output_dir)
    manifest=[]
    attrs=json.loads((store/'.zattrs').read_text())
    expected_stride=auto_stride(attrs.get('grid',attrs),max_points)
    for hour in hours:
        if deadline is not None and time.monotonic() >= deadline:
            break
        if is_analysis:
            path=output_dir / ('{}_{}.geojson'.format(model,stamp))
        else:
            path=output_dir / '{}_{}_{}00_f{:03d}.geojson'.format(model,stamp[:8],stamp[8:],hour)
        src=store/'mslp'/'{}.0.0'.format(hour)
        dependencies=[store/field/'{}.0.0'.format(hour) for field in FIELDS + ('t850','td850','q850','t925','td925','q925','psfc')] + ([store/'t2m'/'{}.0.0'.format(hour-1)] if hour>=1 else [])
        latest=max((f.stat().st_mtime for f in dependencies if f.is_file()), default=0)
        if not needs_regeneration(path,latest,overwrite,expected_stride):
            continue
        try:
            product=analyze_store(store,hour,max_points)
        except (ValueError, OSError, zlib.error) as exc:
            logging.warning('%s F%03d: %s',model,hour,exc)
            if errors is not None:
                errors.append({'store':store.name,'hour':hour,'error':str(exc)[:240]})
            continue
        write_atomic(path,product)
        manifest.append({'hour':hour,'path':path.name,'features':len(product['features']),
                         'missing_inputs':product['metadata']['missing_inputs']})
        logging.info('Surface weather %s F%03d: %s features (%s); grid stride=%s analyzed_points=%s native_points=%s max_points=%s',
                     model,hour,len(product['features']),path.name,
                     product['metadata']['grid_stride'],product['metadata']['analyzed_grid_points'],
                     product['metadata']['native_grid_points'],max_points)
    return manifest


def hours_available(store,mode='all'):
    store=Path(store)
    model,stamp,is_analysis=parse_store(store)
    if is_analysis:return [0]
    if mode != 'all':
        hours=set()
        for token in mode.split(','):
            if '-' in token:
                a,b=map(int,token.split('-',1))
                if b<a or b-a>400:raise ValueError('Bad hours range')
                hours.update(range(a,b+1))
            else: hours.add(int(token))
        return sorted(hours)
    path=store/'processed'/'0'
    if not path.is_file():
        # A converter creates the store before committing its processed flags.
        # Treat recent bootstraps as pending; do not hide persistent corruption.
        try:age=time.time()-store.stat().st_mtime
        except OSError:age=0
        if age<1800:return []
        raise ValueError('Missing processed hour chunk (store older than 30 minutes)')
    return [i for i,v in enumerate(zlib.decompress(path.read_bytes())) if v==1]


def _read_cursor(path):
    """Read the durable scan cursor; tolerate pre-v1.4.85 integer cursors."""
    try:
        value=json.loads(Path(path).read_text())
        if isinstance(value,int):return {'models':value,'analyses':value}
        if isinstance(value,dict):
            return {key:max(0,int(value.get(key,0))) for key in ('models','analyses')}
    except (OSError,ValueError,TypeError):pass
    return {'models':0,'analyses':0}


def choose_scan_stores(models,analyses,limit,cursor):
    """Newest-first freshness AND round-robin backfill over all retained stores.

    `limit` applies independently to model cycles and analysis valid times,
    retaining v0.2's selection budget. At least 75% of each group's scan
    window rotates over older stores. Their membership is NOT permanently
    confined to a newest-only cutoff. Interleaving also reserves opportunities
    for older work even when recent stores are continuously arriving.
    """
    queues={}
    next_cursor=dict(cursor)
    for key,items in (('models',models),('analyses',analyses)):
        if not items:
            queues[key+'-fresh']=[];queues[key+'-backfill']=[]
            continue
        fresh_count=max(1,min(len(items),limit//4))
        # With a one-store budget rotate all stores, including newest.
        if limit==1:fresh_count=0
        fresh=items[:fresh_count]
        pool=items[fresh_count:]
        slots=max(0,limit-len(fresh))
        if pool and slots:
            offset=cursor.get(key,0)%len(pool)
            backfill=[pool[(offset+i)%len(pool)] for i in range(min(slots,len(pool)))]
            # Advance by one per invocation, not by every *selected* store:
            # the hour budget may end before later selected stores are visited.
            next_cursor[key]=cursor.get(key,0)+1
        else:backfill=[]
        queues[key+'-fresh']=fresh
        queues[key+'-backfill']=backfill
    ordered=[]
    kinds=['models-fresh','models-backfill','analyses-fresh','analyses-backfill']
    for i in range(max([len(queues[key]) for key in kinds] or [0])):
        for key in kinds:
            if i<len(queues[key]):ordered.append(queues[key][i])
    return ordered,next_cursor


def cli(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    source=ap.add_mutually_exclusive_group(required=True)
    source.add_argument('--store',help='Existing EVU model/analysis Zarr directory')
    source.add_argument('--scan-root',help='Scan already-created EVU Zarr stores incrementally')
    ap.add_argument('--output-dir',required=True,help='Separate lightweight GeoJSON destination')
    ap.add_argument('--hours',default='all',help='Comma/range forecast hours or all processed hours')
    ap.add_argument('--max-points',type=int,default=90000,
                    help='Maximum sampled analysis points (2,000..1,500,000); a separate 35-km synoptic spacing floor remains')
    ap.add_argument('--max-stores',type=int,default=12,help='Newest stores per scan (max 100)')
    ap.add_argument('--max-new-hours',type=int,default=60,help='Budget of new/changed hours per scan')
    ap.add_argument('--max-hours-per-store',type=int,default=6,help='Fair-share budget per store to avoid starvation')
    ap.add_argument('--overwrite',action='store_true',help='Recompute existing products')
    ap.add_argument('--max-runtime-seconds',type=int,default=0,help='Graceful wall-clock budget (0=unlimited)')
    ap.add_argument('--status-json',help='Write last-run status JSON independently of published GeoJSON')
    args=ap.parse_args(argv)
    if not 2000<=args.max_points<=MAX_ANALYSIS_POINTS:
        ap.error('max-points must be 2000..{}'.format(MAX_ANALYSIS_POINTS))
    if not 1<=args.max_stores<=100:ap.error('max-stores must be 1..100')
    if not 1<=args.max_new_hours<=200:ap.error('max-new-hours must be 1..200')
    if not 1<=args.max_hours_per_store<=100:ap.error('max-hours-per-store must be 1..100')
    if not 0<=args.max_runtime_seconds<=3600:ap.error('max-runtime-seconds must be 0..3600')
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    start_time=time.monotonic()
    deadline=start_time+args.max_runtime_seconds if args.max_runtime_seconds else None
    next_cursor=None
    scan_cursor=None
    discovered_stores=0
    if args.store:
        stores=[Path(args.store)]
        discovered_stores=1
    else:
        root=Path(args.scan_root)
        stores=[]
        # Forecast stores are directly under zarr/, whereas analysis products
        # are under zarr/analysis/. Include both without descending into
        # unrelated archives, sounding stores or per-model work directories.
        for st in list(root.glob('*.zarr')) + list((root/'analysis').glob('analysis_*.zarr')):
            if not st.is_dir() or not (st/'mslp'/'.zarray').is_file():continue
            if st.name.startswith(('gfs_diff_', 'sounding_')):continue
            try:parse_store(st)
            except ValueError:continue
            stores.append(st)
        models=[st for st in stores if not st.name.startswith('analysis_')]
        analyses=[st for st in stores if st.name.startswith('analysis_')]
        # Most recently UPDATED sources first, but include older stores via
        # a rotating scan window so backfill cannot starve under new arrivals.
        models.sort(key=lambda st:st.stat().st_mtime,reverse=True)
        analyses.sort(key=lambda st:st.stat().st_mtime,reverse=True)
        discovered_stores=len(stores)
        scan_cursor=Path(args.output_dir)/'.surface_weather_scan_cursor'
        cursor=_read_cursor(scan_cursor)
        stores,next_cursor=choose_scan_stores(models,analyses,args.max_stores,cursor)
    # The stand-alone cron owns this persisted cursor; it is advanced even
    # when a high-priority store has failures so later stores are revisited.
    total=0;all_results=[];visited=0;pending_count=0;failed=[];deadline_hit=False;bootstrapping=0;missing_mslp=0
    for store in stores:
        if deadline is not None and time.monotonic() >= deadline:
            deadline_hit=True
            break
        visited+=1
        try:hours=hours_available(store,args.hours)
        except (ValueError,OSError,zlib.error) as exc:
            logging.warning('Skipping %s: %s',store,exc)
            failed.append({'store':store.name,'error':str(exc)[:240]})
            continue
        model,stamp,analysis=parse_store(store)
        if not analysis and not hours and not (store/'processed'/'0').is_file():bootstrapping+=1
        try:
            store_attrs=json.loads((store/'.zattrs').read_text())
            expected_stride=auto_stride(store_attrs.get('grid',store_attrs),args.max_points)
        except (OSError,ValueError,KeyError,TypeError,ZeroDivisionError) as exc:
            logging.warning('Could not read analysis grid metadata for %s: %s',store.name,exc)
            expected_stride=None
        pending=[]
        for h in sorted(hours,reverse=True):
            if analysis:path=Path(args.output_dir)/'{}_{}.geojson'.format(model,stamp)
            else:path=Path(args.output_dir)/'{}_{}_{}00_f{:03d}.geojson'.format(model,stamp[:8],stamp[8:],h)
            dependencies=[store/field/'{}.0.0'.format(h) for field in FIELDS + ('t850','td850','q850','t925','td925','q925','psfc')] + ([store/'t2m'/'{}.0.0'.format(h-1)] if h>=1 else [])
            latest=max((f.stat().st_mtime for f in dependencies if f.is_file()), default=0)
            if needs_regeneration(path,latest,args.overwrite,expected_stride):
                if not (store/'mslp'/f'{h}.0.0').is_file():
                    pending_count+=1;missing_mslp+=1;continue
                pending.append(h)
        pending_count+=len(pending)
        if not pending:continue
        quota=min(args.max_hours_per_store,args.max_new_hours-total)
        if quota<=0:break
        results=generate(store,args.output_dir,pending[:quota],args.max_points,args.overwrite,
                         deadline=deadline,errors=failed)
        all_results.extend(results);total+=len(results)
    if scan_cursor is not None and next_cursor is not None:
        # Keep durable cursor separate from the data and the research archive.
        # Atomic replacement protects against interrupted cron invocations.
        write_atomic(scan_cursor,next_cursor)
    status={'algorithm':VERSION,'requested_max_points':args.max_points,
            'minimum_synoptic_spacing_km':35,'discovered_stores':discovered_stores,
            'selected_stores':len(stores),'visited_stores':visited,
            'pending_hours_in_visited_stores':pending_count,
            'new_products':len(all_results),'failed_hours':len(failed),
            'bootstrapping_stores':bootstrapping,'pending_missing_mslp_hours':missing_mslp,
            'hour_budget':args.max_new_hours,'budget_exhausted':total>=args.max_new_hours,
            'runtime_limit_reached':deadline_hit,
            'elapsed_seconds':round(time.monotonic()-start_time,2),
            'utc_finished':datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'note':'pending_hours is scanned-only; unselected retained stores are revisited by rotating cursor'}
    if args.status_json:write_atomic(args.status_json,status)
    logging.info('SURFACE WEATHER BACKLOG %s',json.dumps(status,sort_keys=True))
    if failed:
        logging.warning('SURFACE WEATHER FAILURES %s',json.dumps(failed[:10]))
    print(json.dumps(dict(status,products=all_results),indent=2))
    return 0

if __name__=='__main__':sys.exit(cli())
