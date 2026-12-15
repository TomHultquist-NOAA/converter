#!/usr/bin/env python3
"""Bounded, opportunistic, compressed native GRIB2 message cache.

Shared by selective HTTP-range acquisition in regional, GFS, AI, and official
gettrk. It never stores decoded Zarr fields or synthesizes meteorological data.
Cache errors do not interrupt data conversion: the authoritative upstream GRIB
byte ranges are always a fallback. Local operational GRIB remains local.
"""
from __future__ import annotations
import fcntl
import hashlib
import logging
import os
from pathlib import Path
import tempfile
import time
import threading

LOG=logging.getLogger('grib-message-cache')
_CACHE_MAGIC=b'EVUGRIB2\x01'
_LAST_GC=0.0
_GC_LOCK=threading.Lock()


def enabled():
    return os.environ.get('EVU_GRIB_CACHE_ENABLED','0').lower() in ('1','yes','true')


def root_dir():
    base=os.environ.get('EVU_GRIB_CACHE_ROOT')
    if base:return Path(base)
    return Path(os.environ.get('EVU_BASE_DIR',str(Path(__file__).resolve().parent)))/'work'/'shared_grib_cache'


def _metric(name,n):
    try:
        import perf_monitor
        perf_monitor.add_metric(name,n)
    except ImportError:
        pass


def _is_tracker_field(row):
    """Store only messages potentially reusable by official gettrk."""
    v=str(row.get('short_name','')).upper().split()[0]
    t=str(row.get('text','')).lower()
    if v in ('MSLET','MSLMA','PRMSL') and ':mean sea level:' in t:return True
    if v in ('UGRD','VGRD'):
        return any(':'+level+':' in t for level in
                   ('10 m above ground','850 mb','700 mb','500 mb','200 mb'))
    if v=='HGT':return any(':'+lev+':' in t for lev in ('850 mb','700 mb','500 mb','200 mb'))
    if v=='ABSV':return ':850 mb:' in t or ':700 mb:' in t
    if v in ('TMP','SPFH','RH'):
        return any(':'+lev+':' in t for lev in
                   ('1000 mb','925 mb','850 mb','800 mb','750 mb','700 mb','650 mb','600 mb'))
    return (v=='VVEL' and ':500 mb:' in t) or (v=='LAND' and ':surface:' in t)


def _cache_key(url,row):
    raw='\n'.join((str(url),str(row['offset']),str(row['end']),str(row.get('text',''))))
    return hashlib.sha256(raw.encode('utf-8')).hexdigest()


def _entry(root,url,row):
    key=_cache_key(url,row)
    return root/'messages'/key[:2]/(key+'.bin')


def _valid_grib(msg):
    if len(msg)<20 or msg[:4]!=b'GRIB' or msg[-4:]!=b'7777':return False
    # Edition 2: octets 9-16 contain the entire encoded-message size.
    return msg[7]==2 and int.from_bytes(msg[8:16],'big')==len(msg)


def _read(path,size,ttl):
    try:
        st=path.stat()
        if st.st_size!=len(_CACHE_MAGIC)+32+size or time.time()-st.st_mtime>ttl:
            return None
        with path.open('rb') as f:
            header=f.read(len(_CACHE_MAGIC)+32)
            raw=f.read()
        if not header.startswith(_CACHE_MAGIC) or len(raw)!=size:
            return None
        if hashlib.sha256(raw).digest()!=header[len(_CACHE_MAGIC):]:
            return None
        if not _valid_grib(raw):return None
        return raw
    except (OSError,ValueError):
        return None


def _write(path,raw):
    if not _valid_grib(raw):return
    try:
        path.parent.mkdir(parents=True,exist_ok=True)
        with tempfile.NamedTemporaryFile(prefix='.evu_',dir=str(path.parent),delete=False) as f:
            temp=Path(f.name)
            f.write(_CACHE_MAGIC+hashlib.sha256(raw).digest()+raw)
        os.replace(temp,path)
        _metric('grib_cache_store_bytes',len(raw))
    except OSError as exc:
        LOG.debug('Nonfatal GRIB cache write failure %s: %s',path,exc)
    finally:
        if 'temp' in locals():temp.unlink(missing_ok=True)


def _gc(root,ttl,max_bytes):
    global _LAST_GC
    if time.time()-_LAST_GC<900:return
    if not _GC_LOCK.acquire(blocking=False):return
    try:
        if time.time()-_LAST_GC<900:return
        _LAST_GC=time.time()
        root.mkdir(parents=True,exist_ok=True)
        lock_path=root/'.gc.lock'
        with lock_path.open('a+b') as lk:
            try:fcntl.flock(lk,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:return
            stamp=root/'.gc_stamp'
            if stamp.exists() and time.time()-stamp.stat().st_mtime<900:return
            files=[];total=0;now=time.time()
            for f in (root/'messages').glob('*/*.bin'):
                try:s=f.stat()
                except FileNotFoundError:continue
                if now-s.st_mtime>ttl:
                    try:f.unlink()
                    except OSError:pass
                else:
                    files.append((s.st_mtime,s.st_size,f));total+=s.st_size
            if total>max_bytes:
                for _,size,f in sorted(files):
                    if total<=max_bytes:break
                    try:f.unlink();total-=size
                    except OSError:pass
            stamp.touch()
    except OSError as exc:
        LOG.debug('Nonfatal GRIB cache cleanup error: %s',exc)
    finally:
        _GC_LOCK.release()


def download_partial(client,url,present,output_path):
    """Write byte-for-byte same GRIB2 messages as bundled download_partial.

    Existing converters request different groups than gettrk; entries are keyed
    per original message, while contiguous cache misses are fetched in a single
    HTTP range. Returned data order is identical to the original caller's list.
    """
    items=[item['record'] for item in present]
    output_path=Path(output_path)
    if not items:
        output_path.write_bytes(b'');return
    if not enabled():
        _download_original(client,url,items,output_path)
        return
    root=root_dir()
    try:
        ttl=max(3600,int(float(os.environ.get('EVU_GRIB_CACHE_TTL_HOURS','36'))*3600))
        max_bytes=max(128*1024**2,int(float(os.environ.get('EVU_GRIB_CACHE_MAX_GIB','4'))*(1024**3)))
    except (ValueError, OverflowError):
        LOG.warning('Invalid temporary GRIB cache limit; bypassing cache')
        _download_original(client,url,items,output_path)
        return
    # Storage is best-effort; a missing/nonwritable cache directory must not
    # prevent use of the authoritative source.
    _gc(root,ttl,max_bytes)
    with output_path.open('wb') as dest:
        i=0
        while i<len(items):
            row=items[i]
            size=row['end']-row['offset']+1
            if size<=0:raise ValueError('Invalid remote GRIB byte range')
            path=_entry(root,url,row) if _is_tracker_field(row) else None
            data=_read(path,size,ttl) if path else None
            if data is not None:
                dest.write(data)
                _metric('grib_cache_hit_bytes',len(data))
                _metric('grib_cache_hits',1)
                i+=1
                continue
            group=[row];j=i+1
            # Fetch adjacent missing records together, avoiding per-record
            # HTTP requests and retaining source byte-exact output order.
            while j<len(items):
                nxt=items[j];prev=group[-1]
                if nxt['offset']!=prev['end']+1 or nxt['msg']!=prev['msg']+1:break
                nsize=nxt['end']-nxt['offset']+1
                nxt_path=_entry(root,url,nxt) if _is_tracker_field(nxt) else None
                if nxt_path and _read(nxt_path,nsize,ttl) is not None:break
                group.append(nxt);j+=1
            first=group[0]['offset'];last=group[-1]['end']
            raw=client.range_bytes(url,first,last)
            if len(raw)!=(last-first+1):raise IOError('Short GRIB range from upstream')
            _metric('grib_cache_remote_bytes',len(raw))
            for r in group:
                chunk=raw[r['offset']-first:r['end']-first+1]
                dest.write(chunk)
                if _is_tracker_field(r):
                    _metric('grib_cache_misses',1)
                    _write(_entry(root,url,r),chunk)
            i=j


def _download_original(client,url,rows,output_path):
    with output_path.open('wb') as dest:
        i=0
        while i<len(rows):
            last=i
            while (last+1<len(rows) and rows[last+1]['msg']==rows[last]['msg']+1):
                last+=1
            dest.write(client.range_bytes(url,rows[i]['offset'],rows[last]['end']))
            i=last+1

if __name__=='__main__':
    import argparse,json
    p=argparse.ArgumentParser(description='Inspect/prune the shared temporary GRIB2 cache')
    p.add_argument('--prune',action='store_true',help='Run TTL and size-cap cleanup')
    a=p.parse_args();root=root_dir()
    if a.prune:
        _gc(root,max(3600,int(float(os.environ.get('EVU_GRIB_CACHE_TTL_HOURS','36'))*3600)),
            int(float(os.environ.get('EVU_GRIB_CACHE_MAX_GIB','4'))*1024**3))
    records=0;used=0
    for f in (root/'messages').glob('*/*.bin'):
        try:s=f.stat()
        except OSError:continue
        records+=1;used+=s.st_size
    print(json.dumps({'enabled':enabled(),'root':str(root),'records':records,
                      'size_mib':round(used/1048576,2),'max_gib':os.environ.get('EVU_GRIB_CACHE_MAX_GIB','4'),
                      'ttl_hours':os.environ.get('EVU_GRIB_CACHE_TTL_HOURS','36')},indent=2))
