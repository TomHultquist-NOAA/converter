#!/usr/bin/env python3
"""Small native-grid aviation weather derivations. No external dependencies.

Input arrays always use the same valid time and source grid; never substitute
another forecast hour. No-ceiling/missing values remain NaN, not zero.
"""
from array import array
import math
import sys

PTYPE_NAMES=('crain','csnow','cfrzr','cicep')


def _little_floats(raw):
    values=array('f')
    values.frombytes(raw)
    if sys.byteorder != 'little':values.byteswap()
    return values


def _little_bytes(values):
    if sys.byteorder=='little':return values.tobytes()
    other=array('f',values);other.byteswap();return other.tobytes()


def ptype_from_float_arrays(fields):
    """Derive 0 none, 1 rain, 2 snow, 3 freezing, 4 sleet, 5 mixed."""
    vals=[fields[k] for k in PTYPE_NAMES]
    n=len(vals[0])
    if not all(len(x)==n for x in vals):raise ValueError('Ptype inputs must have identical grids')
    out=array('f')
    for row in zip(*vals):
        if not all(math.isfinite(x) and abs(x)<1e9 for x in row):
            out.append(float('nan'));continue
        hits=[i+1 for i,x in enumerate(row) if x>.5]
        out.append(0 if not hits else hits[0] if len(hits)==1 else 5)
    return out


def ptype_from_native_bytes(fields):
    return ptype_from_float_arrays({k:_little_floats(fields[k]) for k in PTYPE_NAMES})


def ceiling_agl(ceiling_asl,terrain_asl):
    if len(ceiling_asl)!=len(terrain_asl):raise ValueError('Cloud ceiling and terrain grids differ')
    out=array('f')
    for cloud,ground in zip(ceiling_asl,terrain_asl):
        if (not math.isfinite(cloud) or not math.isfinite(ground)
                or abs(cloud)>=1e9 or abs(ground)>=1e9 or cloud<ground-25):
            out.append(float('nan'))
        else:
            out.append(max(0.,cloud-ground))
    return out


def ceiling_agl_bytes(cloud_raw,ground_raw):
    return _little_bytes(ceiling_agl(_little_floats(cloud_raw),_little_floats(ground_raw)))


def validate_visibility_meters(values):
    return array('f',(v if math.isfinite(v) and 0<=v<1e6 else float('nan') for v in values))


def sanitize_native_meters(raw,field):
    """Replace GRIB missing/fill/sentinel lengths without creating false zeros."""
    if field not in ('vis','ceil'):raise ValueError('Unknown native aviation field '+field)
    high=1000000. if field=='vis' else 30000.
    vals=_little_floats(raw)
    return _little_bytes(array('f',(
        v if math.isfinite(v) and 0<=v<=high else float('nan') for v in vals)))


FLIGHT_CATEGORY_NAMES=('VLIFR','LIFR','IFR','MVFR','VFR')

def flight_category(visibility_m,ceiling_m):
    """Most restrictive conventional aviation category; metres in, float code out.

    Missing either input is permitted; both missing means unknown. Treat a
    reported visibility of 5 mi or ceiling of 3000 ft as MVFR, not VFR.
    """
    if len(visibility_m)!=len(ceiling_m):raise ValueError('Aviation fields must have identical native grids')
    out=array('f')
    for vis,ceil in zip(visibility_m,ceiling_m):
        vis_ok=math.isfinite(vis) and 0<=vis<1e6
        ceil_ok=math.isfinite(ceil) and 0<=ceil<30000
        if not vis_ok and not ceil_ok:
            out.append(float('nan'));continue
        code=4
        if vis_ok:
            miles=round(vis/1609.344,4)
            code=min(code,0 if miles<0.5 else 1 if miles<1 else 2 if miles<3 else 3 if miles<=5 else 4)
        if ceil_ok:
            feet=round(ceil*3.28084,2)
            code=min(code,0 if feet<200 else 1 if feet<500 else 2 if feet<1000 else 3 if feet<=3000 else 4)
        out.append(float(code))
    return out

def flight_category_bytes(visibility_raw,ceiling_raw):
    """Nullable byte inputs; preserve NaN when both are missing."""
    if visibility_raw is None and ceiling_raw is None:return None
    n=len(visibility_raw or ceiling_raw)//4
    if visibility_raw is not None and len(visibility_raw)!=n*4:raise ValueError('Visibility buffer mismatch')
    if ceiling_raw is not None and len(ceiling_raw)!=n*4:raise ValueError('Ceiling buffer mismatch')
    invalid=array('f',[float('nan')])*n
    v=_little_floats(visibility_raw) if visibility_raw is not None else invalid
    c=_little_floats(ceiling_raw) if ceiling_raw is not None else invalid
    return _little_bytes(flight_category(v,c))
