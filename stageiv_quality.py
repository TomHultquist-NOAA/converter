#!/usr/bin/env python3
"""Conservative native-grid Stage IV coverage QC; independent of rainfall amount.

Incomplete mosaics can have missing-valued holes. This cannot identify missing
radar coverage encoded as physically plausible zero precipitation, so the
initial acquisition delay remains an important complementary safeguard.
"""
from __future__ import print_function
import base64
from array import array
import datetime as dt
import json
import math
import re
import subprocess
import sys
import tempfile
import zlib
from pathlib import Path


def coverage_from_values(values, nx, ny, stride=8):
    if nx < 2 or ny < 2 or len(values) != nx*ny:
        raise ValueError('Stage IV native grid dimensions mismatch')
    sampled = []
    abnormal = 0
    for y in range(0, ny, stride):
        for x in range(0, nx, stride):
            v = values[y*nx+x]
            good = math.isfinite(v) and 0 <= v < 10000
            if math.isfinite(v) and (v < -1e-3 or v >= 10000):
                abnormal += 1
            sampled.append(good)
    size = len(sampled)
    payload = bytearray((size+7)//8)
    for i, good in enumerate(sampled):
        if good: payload[i//8] |= 1 << (i%8)
    return {'grid':[nx,ny], 'stride':stride, 'samples':size,
            'valid':sum(sampled), 'valid_fraction':round(sum(sampled)/float(size),6),
            'abnormal':abnormal,
            'mask':base64.b64encode(zlib.compress(bytes(payload))).decode('ascii')}


def count_lost_coverage(current, baseline):
    if any(current.get(k)!=baseline.get(k) for k in ('grid','stride','samples')):
        return None
    n = current['samples']
    a=zlib.decompress(base64.b64decode(current['mask']))
    b=zlib.decompress(base64.b64decode(baseline['mask']))
    if len(a)!=(n+7)//8 or len(b)!=(n+7)//8:
        raise ValueError('Stage IV QC mask length mismatch')
    lost=sum(((bv & (~av & 255)).bit_count() if hasattr(int,'bit_count') else bin(bv & (~av & 255)).count('1')) for av,bv in zip(a,b))
    return lost / float(max(1,baseline['valid']))


def inspect_native(wgrib2, path):
    grid=subprocess.run([wgrib2,str(path),'-d','1','-grid'],check=True,
                        stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True).stdout
    match=re.search(r'\((\d+)\s*x\s*(\d+)\)',grid)
    if not match: raise ValueError('Could not identify Stage IV native grid size')
    nx,ny=map(int,match.groups())
    if nx*ny>10000000:raise ValueError('Unexpected Stage IV grid size')
    with tempfile.TemporaryDirectory(prefix='evu-stageiv-qc-') as tmp:
        binary=Path(tmp)/'stageiv.ieee'
        subprocess.run([wgrib2,str(path),'-d','1','-no_header','-order','we:sn',
                        '-little_endian','-ieee',str(binary)],check=True,
                       stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        raw=binary.read_bytes()
    if len(raw)!=nx*ny*4:raise ValueError('Stage IV decoded value count mismatch')
    vals=array('f');vals.frombytes(raw)
    if sys.byteorder!='little':vals.byteswap()
    return coverage_from_values(vals,nx,ny)


def nearest_baseline(stage_root, product, time_utc, hours=24):
    """Use recently accepted *same product* QC masks; never compare wet pixels."""
    for delta in range(1,hours+1):
        old=time_utc-dt.timedelta(hours=delta)
        p=Path(stage_root)/product/old.strftime('%Y%m%d')/(product+'_'+old.strftime('%Y%m%d%H')+'.json')
        if not p.is_file():continue
        try:
            data=json.loads(p.read_text())
            if data.get('status')=='complete' and data.get('stageiv_quality',{}).get('mask'):
                return data['stageiv_quality'],old.strftime('%Y%m%d%H')
        except (ValueError,OSError,KeyError):continue
    return None,None


def validate(qc, baseline=None, *, minimum_valid_fraction=0.25, maximum_lost_fraction=0.12):
    if qc['valid_fraction']<minimum_valid_fraction:
        return False,'native valid fraction %.1f%% below %.1f%%'%(100*qc['valid_fraction'],100*minimum_valid_fraction)
    if qc['abnormal']:
        return False,'%d out-of-range native APCP samples'%qc['abnormal']
    if baseline is not None:
        lost=count_lost_coverage(qc,baseline)
        if lost is not None and lost>maximum_lost_fraction:
            return False,'%.1f%% of baseline valid grid points now missing (threshold %.1f%%)'%(100*lost,100*maximum_lost_fraction)
    return True,'native Stage IV coverage passed conservative QC'
