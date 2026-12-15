#!/usr/bin/env python3
"""Isobaric vertical motion conversion; no substitution across pressure levels.

Native VVEL/omega is pressure vertical velocity in Pa/s (negative ascent).
Native DZDT is geometric vertical speed in m/s (positive ascent). If a
model publishes only DZDT, approximate omega via hydrostatic density:
  omega = -(p_hPa*100)*g*w / (R_d*T_v), T_v = T*(1+0.61q).
Without colocated q, T_v=T is a documented dry-air approximation. Never
invent values without same-hour/same-grid native temperature and DZDT.
"""
from array import array
import math
import sys

R_D=287.05
G=9.80665

def omega_from_w(p_hpa, temp, w, q=None):
    if not (math.isfinite(p_hpa) and 100 <= p_hpa <= 1100):return math.nan
    if not (math.isfinite(temp) and 150 <= temp <= 360 and
            math.isfinite(w) and -100 <= w <= 100):return math.nan
    humid=(1+.61*q) if q is not None and math.isfinite(q) and 0 <= q < .1 else 1.0
    omega=-(p_hpa*100.0)*G*w/(R_D*temp*humid)
    return omega if math.isfinite(omega) and -100 <= omega <= 100 else math.nan

def _read(raw):
    a=array('f');a.frombytes(raw)
    if sys.byteorder!='little':a.byteswap()
    return a

def _bytes(a):
    if sys.byteorder=='little':return a.tobytes()
    a=array('f',a);a.byteswap();return a.tobytes()

def derive_omega_bytes(pressure_hpa,temp_bytes,w_bytes,q_bytes=None):
    t=_read(temp_bytes);w=_read(w_bytes);q=_read(q_bytes) if q_bytes is not None else None
    if len(t)!=len(w) or q is not None and len(q)!=len(t):
        raise ValueError('Vertical-motion inputs must have identical native grid shape')
    out=array('f',(omega_from_w(pressure_hpa,t[i],w[i],q[i] if q is not None else None) for i in range(len(w))))
    if not any(math.isfinite(x) for x in out):return None
    return _bytes(out)

def derive_stored_omega(store,h,pressure,compression,write_chunk,overwrite=False,before_write=None):
    """Fill missing omega only from same-hour native w and T, optional q."""
    import zlib
    suffix=str(h)+'.0.0'
    output=store/('omega%d'%pressure)/suffix
    if output.is_file() and not overwrite:return None
    wp=store/('w%d'%pressure)/suffix
    tp=store/('t%d'%pressure)/suffix
    if not wp.is_file() or not tp.is_file():return None
    qp=store/('q%d'%pressure)/suffix
    raw=derive_omega_bytes(pressure,zlib.decompress(tp.read_bytes()),
        zlib.decompress(wp.read_bytes()),zlib.decompress(qp.read_bytes()) if qp.is_file() else None)
    if raw is None:return None
    if before_write:before_write(pressure)
    write_chunk(output,raw,compression)
    return {'product':'derived','derivation':'hydrostatic_omega_from_DZDT_TMP'+('_SPFH' if qp.is_file() else '_dry_air'),
            'source_fields':['w%d'%pressure,'t%d'%pressure]+(['q%d'%pressure] if qp.is_file() else []),
            'units':'Pa s-1','native_source':'DZDT (m s-1)','derived':True}
