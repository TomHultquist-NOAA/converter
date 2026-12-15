#!/usr/bin/env python3
"""Independent, operator-selected, durable Zarr cycle capture queue.

Archives complete point-in-time copies outside operational retention. Never
writes to production Zarr, takes production locks, or downloads unavailable
historical GRIB. Missing sources remain queued for explicit source recovery.
"""
from __future__ import annotations
import argparse
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import uuid

UTC = dt.timezone.utc
CYCLE = re.compile(r'^\d{10}$')
MODEL = re.compile(r'^[a-z][a-z0-9_]{0,39}$')
KNOWN = frozenset(('rrfs','hrrr','refs_mean','refs_m001','refs_m002','refs_m003','refs_m004',
 'refs_m005','gfs_v16','gfs_v17','aigfs','aigefs_mean','hgefs_mean','gefs_mean',
 'gefs_mean_p25','nbm','nbm_prob','nbm_spread','ndfd','refs_prob','refs_spread',
 'eagle_member000','eagle_solo','eagle_ensemble'))

def now():
    return dt.datetime.now(UTC).isoformat()

def db_connect(root):
    root.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(root/'archive_queue.sqlite3', timeout=30)
    db.execute('PRAGMA busy_timeout=30000')
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('''CREATE TABLE IF NOT EXISTS requests (
      model TEXT NOT NULL, cycle TEXT NOT NULL, status TEXT NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0, created TEXT NOT NULL,
      updated TEXT NOT NULL, message TEXT NOT NULL DEFAULT '',
      PRIMARY KEY(model,cycle))''')
    db.commit()
    return db

def validate(model, cycle):
    if not MODEL.fullmatch(model) or model not in KNOWN:
        raise ValueError(f'Unsupported model {model!r}; use a known converter model ID')
    if not CYCLE.fullmatch(cycle):
        raise ValueError('Cycle must be YYYYMMDDHH')
    dt.datetime.strptime(cycle, '%Y%m%d%H')
    valid = ('01','07','13','19') if model in ('nbm','nbm_prob','nbm_spread','ndfd') else ('00','06','12','18')
    if cycle[-2:] not in valid:
        raise ValueError(f'Unsupported initialization hour for {model}: {cycle[-2:]}Z (expected {valid})')

def store_name(model, cycle):
    return f'{model}_{cycle[:8]}_{cycle[8:]}00.zarr'

def safe_roots(source, archive):
    src, arc = source.resolve(), archive.resolve()
    if src == arc or src in arc.parents or arc in src.parents:
        raise ValueError('Archive and operational Zarr roots must not be nested or identical')
    if not src.is_dir():
        raise ValueError(f'Operational Zarr directory missing: {src}')
    return src, arc

def inventory(root):
    """Return metadata for regular files; reject symlinks and special files."""
    entries = {}
    for base, dirs, files in os.walk(root, followlinks=False):
        for name in dirs:
            p = Path(base)/name
            if p.is_symlink():
                raise ValueError(f'Symlink directory in Zarr store: {p}')
        for name in files:
            p = Path(base)/name
            if p.is_symlink() or not p.is_file():
                raise ValueError(f'Unsafe file in Zarr store: {p}')
            st = p.stat()
            entries[str(p.relative_to(root))] = (st.st_size, st.st_mtime_ns)
    if not entries or not any(n in entries for n in ('.zgroup', 'zarr.json', '.zmetadata')):
        raise ValueError(f'Source is not a recognizable nonempty Zarr store: {root}')
    return entries

def copy_and_manifest(source, staging, model, cycle):
    before = inventory(source)
    staging.mkdir(parents=True,exist_ok=True)
    files = []
    for rel in sorted(before):
        src = source/rel
        dest = staging/rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        size = 0
        # Exclusive creation prevents directory-traversal overwrite from stale staging.
        with src.open('rb') as reader, dest.open('xb') as writer:
            while True:
                buf = reader.read(4*1024*1024)
                if not buf: break
                writer.write(buf)
                digest.update(buf)
                size += len(buf)
            writer.flush()
            os.fsync(writer.fileno())
        if size != before[rel][0]:
            raise RuntimeError(f'Source changed during capture: {rel}')
        files.append({'path':rel,'bytes':size,'sha256':digest.hexdigest()})
    after = inventory(source)
    if before != after:
        raise RuntimeError('Operational store changed during capture; retry after writer settles')
    manifest = {'schema':'omd-evu-cycle-archive-1','model':model,'cycle':cycle,
      'store':source.name,'captured_utc':now(),'files':files,
      'total_bytes':sum(item['bytes'] for item in files),
      'note':'Zarr snapshot; verifying analyses, overlays, and source GRIB are not included'}
    with (staging/'ARCHIVE_MANIFEST.json').open('x',encoding='utf-8') as f:
        json.dump(manifest,f,indent=2)
        f.flush(); os.fsync(f.fileno())
    return manifest

def verify(path):
    manifest=json.loads((path/'ARCHIVE_MANIFEST.json').read_text())
    if manifest.get('schema')!='omd-evu-cycle-archive-1':
        raise ValueError('Unsupported archive manifest')
    count=0
    for item in manifest['files']:
        rel=Path(item['path'])
        if rel.is_absolute() or '..' in rel.parts:
            raise ValueError('Unsafe relative path in manifest')
        p=path/rel
        if p.is_symlink() or not p.is_file():
            raise ValueError(f'Missing or unsafe archived file {rel}')
        digest=hashlib.sha256()
        with p.open('rb') as fh:
            for chunk in iter(lambda:fh.read(4*1024*1024),b''):
                digest.update(chunk)
        if digest.hexdigest()!=item['sha256'] or p.stat().st_size!=item['bytes']:
            raise ValueError(f'Archive checksum mismatch: {rel}')
        count+=1
    if len(inventory(path)) != count+1:
        raise ValueError('Archive contains unexpected or missing files')
    return count

def revision_paths(archive, model, cycle):
    # Immutable additional captures, lexically ordered by capture time.
    base=archive/'cycles'/model/cycle/'revisions'
    return sorted(p for p in base.glob('*/'+store_name(model,cycle)) if p.is_dir()) if base.is_dir() else []

def copy_archive_store(src, target, model, cycle, origin):
    # Never replace an archive: publish complete staging with atomic rename.
    target.parent.mkdir(parents=True,exist_ok=True)
    stage=Path(tempfile.mkdtemp(prefix='.capture-',dir=target.parent))
    try:
        result=copy_and_manifest(src,stage,model,cycle)
        stage.rename(target)
        return f'{len(result["files"])} files, {result["total_bytes"]} bytes; source={origin}; at {target}'
    finally:
        if stage.exists(): shutil.rmtree(stage)

def recapture(db,source,archive,model,cycle,recovered_root=None):
    # Explicitly add an immutable revision; never overwrite the first snapshot.
    name=store_name(model,cycle)
    src=source/name
    origin='operational'
    if not src.is_dir() and recovered_root is not None and (recovered_root/name).is_dir():
        src=recovered_root/name
        origin='externally_recovered'
    if not src.is_dir():
        raise ValueError('No current or externally staged Zarr source for recapture')
    # Unique, sortable, no ambiguity even if two invocations occur in a second.
    tag=dt.datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')+'-'+uuid.uuid4().hex[:8]
    target=archive/'cycles'/model/cycle/'revisions'/tag/name
    msg=copy_archive_store(src,target,model,cycle,origin)
    db.execute("""INSERT INTO requests(model,cycle,status,created,updated,attempts,message)
       VALUES(?,?,?,?,?,?,?) ON CONFLICT(model,cycle) DO UPDATE SET
       status='captured', updated=excluded.updated, attempts=requests.attempts+1,
       message=excluded.message""",(model,cycle,'captured',now(),now(),1,'Revision: '+msg))
    db.commit()
    print(f'{model} {cycle}: captured revision: {msg}',flush=True)

def restore_to_staging(archive,model,cycle,dest_root,revision='latest'):
    # Recover from permanent archive into isolated staging; never operational Zarr.
    original=archive/'cycles'/model/cycle/store_name(model,cycle)
    revisions=revision_paths(archive,model,cycle)
    if revision=='latest':
        src=revisions[-1] if revisions else original
    elif revision=='original':
        src=original
    else:
        raise ValueError('Revision selection must be latest or original')
    if not src.is_dir(): raise ValueError(f'No captured archive at {src}')
    # Confirm all checksums BEFORE exposing recovered source.
    verify(src)
    target=dest_root/store_name(model,cycle)
    if target.exists(): raise ValueError(f'Recovery destination already exists: {target}')
    dest_root.mkdir(parents=True,exist_ok=True)
    stage=Path(tempfile.mkdtemp(prefix='.recover-',dir=dest_root))
    try:
        for item in json.loads((src/'ARCHIVE_MANIFEST.json').read_text())['files']:
            rel=Path(item['path'])
            dest=stage/rel
            dest.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(src/rel,dest)
        shutil.copyfile(src/'ARCHIVE_MANIFEST.json',stage/'ARCHIVE_MANIFEST.json')
        verify(stage)
        stage.rename(target)
    finally:
        if stage.exists(): shutil.rmtree(stage)
    print(f'Recovered verified archive into isolated staging: {target}')

def capture(db,source,archive,model,cycle,recovered_root=None):
    name=store_name(model,cycle)
    src=source/name
    origin='operational'
    if not src.is_dir() and recovered_root is not None and (recovered_root/name).is_dir():
        src=recovered_root/name
        origin='externally_recovered'
    target=archive/'cycles'/model/cycle/name
    if target.exists():
        verify(target)
        status, msg='captured',f'Already archived; verified {target}'
    elif not src.is_dir():
        status,msg='needs_source',f'Operational Zarr store unavailable: {src}; historical source recovery required'
    else:
        status,msg='captured',copy_archive_store(src,target,model,cycle,origin)
    db.execute('UPDATE requests SET status=?, updated=?, attempts=attempts+1, message=? WHERE model=? AND cycle=?',
               (status,now(),msg,model,cycle))
    db.commit()
    print(f'{model} {cycle}: {status}: {msg}',flush=True)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output-root',type=Path,required=True,help='Operational Zarr directory (read-only)')
    p.add_argument('--archive-root',type=Path,required=True,help='Durable separate filesystem root')
    group=p.add_mutually_exclusive_group(required=True)
    group.add_argument('--request',nargs=2,metavar=('MODEL','YYYYMMDDHH'))
    group.add_argument('--run',action='store_true')
    group.add_argument('--status',action='store_true')
    group.add_argument('--verify',nargs=2,metavar=('MODEL','YYYYMMDDHH'))
    group.add_argument('--recapture',nargs=2,metavar=('MODEL','YYYYMMDDHH'),help='Add a versioned immutable snapshot without replacing the first')
    group.add_argument('--restore-to-staging',nargs=2,metavar=('MODEL','YYYYMMDDHH'),help='Restore a verified captured snapshot outside live Zarr')
    group.add_argument('--revisions',nargs=2,metavar=('MODEL','YYYYMMDDHH'))
    p.add_argument('--recovered-root',type=Path,help='Optional external recovered Zarr staging root; never writes operational Zarr')
    p.add_argument('--staging-root',type=Path,help='Separate recovery destination (required for --restore-to-staging)')
    p.add_argument('--revision',choices=('latest','original'),default='latest',help='Version to verify or recover; default latest')
    p.add_argument('--max-stores',type=int,default=2,help='Bound expensive archive copies per invocation')
    args=p.parse_args()
    if args.max_stores<1: p.error('--max-stores must be >= 1')
    try:
        source,archive=safe_roots(args.output_root,args.archive_root)
        recovered_root = None
        if args.recovered_root is not None:
            recovered_root=args.recovered_root.resolve()
            if recovered_root == archive or recovered_root in archive.parents or archive in recovered_root.parents or recovered_root == source or recovered_root in source.parents or source in recovered_root.parents:
                raise ValueError('Recovered input root must be separate from archive and operational roots')
            if not recovered_root.is_dir(): raise ValueError('Recovered input directory is missing')
        staging=None
        if args.staging_root is not None:
            staging=args.staging_root.resolve()
            if any(staging==root or staging in root.parents or root in staging.parents for root in (source,archive)):
                raise ValueError('Recovery destination must be outside archive and operational roots')
            if recovered_root is not None and (staging==recovered_root or staging in recovered_root.parents or recovered_root in staging.parents):
                raise ValueError('Recovery destination and recovered input root must be separate')
        db=db_connect(archive)
        if args.request:
            model,cycle=args.request
            validate(model,cycle)
            db.execute('''INSERT INTO requests(model,cycle,status,created,updated)
               VALUES(?,?,?,?,?) ON CONFLICT(model,cycle) DO NOTHING''',(model,cycle,'pending',now(),now()))
            db.commit()
            print(f'Request recorded: {model} {cycle}; run archive worker to capture')
        elif args.status:
            for row in db.execute('SELECT model,cycle,status,attempts,updated,message FROM requests ORDER BY created'):
                print(' | '.join(map(str,row)))
        elif args.revisions:
            model,cycle=args.revisions
            validate(model,cycle)
            original=archive/'cycles'/model/cycle/store_name(model,cycle)
            if original.is_dir(): print(f'original | {original}')
            for rev in revision_paths(archive,model,cycle): print(f'revision | {rev}')
        elif args.verify:
            model,cycle=args.verify
            validate(model,cycle)
            revisions=revision_paths(archive,model,cycle)
            original=archive/'cycles'/model/cycle/store_name(model,cycle)
            path=(revisions[-1] if revisions else original) if args.revision=='latest' else original
            print(f'Verified {verify(path)} archived files: {path}')
        elif args.recapture:
            model,cycle=args.recapture
            validate(model,cycle)
            with (archive/'.archive_worker.lock').open('a+') as lockfile:
                fcntl.flock(lockfile,fcntl.LOCK_EX)
                recapture(db,source,archive,model,cycle,recovered_root)
        elif args.restore_to_staging:
            model,cycle=args.restore_to_staging
            validate(model,cycle)
            if staging is None: raise ValueError('--staging-root is required for restoration')
            restore_to_staging(archive,model,cycle,staging,args.revision)
        else:
            # Independent archive lock only. No operational converter or case lock.
            lock=archive/'.archive_worker.lock'
            with lock.open('a+') as lockfile:
                try: fcntl.flock(lockfile,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError:
                    print('Another archive worker active; skipping'); return 0
                rows=db.execute('''SELECT model,cycle FROM requests
                  WHERE status IN ('pending','needs_source','retry')
                  ORDER BY CASE status WHEN 'pending' THEN 0 ELSE 1 END, created
                  LIMIT ?''',(args.max_stores,)).fetchall()
                for model,cycle in rows:
                    try: capture(db,source,archive,model,cycle,recovered_root)
                    except Exception as e:
                        db.execute('UPDATE requests SET status=?,updated=?,attempts=attempts+1,message=? WHERE model=? AND cycle=?',
                                   ('retry',now(),str(e)[:1000],model,cycle))
                        db.commit()
                        print(f'{model} {cycle}: retry: {e}',file=sys.stderr)
        db.close()
        return 0
    except (OSError,ValueError,sqlite3.Error) as e:
        print(f'Archive error: {e}',file=sys.stderr)
        return 2
if __name__=='__main__':
    sys.exit(main())
