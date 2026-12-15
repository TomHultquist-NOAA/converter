#!/usr/bin/env python3
"""Durable official gettrk ATCF ingestion and viewer publication.

Only reads output of the NOAA-GFDL v2026.01 executable. Does NOT implement a
cyclone detector. Data are independent of the short-lived model Zarr stores.
"""
from __future__ import annotations
import argparse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile

LOG=logging.getLogger('gettrk-archive')
ALG='ncep-gfdl-gettrk-v2026.01-midlat'
UTC=timezone.utc
MODELS=('rrfs','refs_m001','refs_m002','refs_m003','refs_m004','refs_m005',
        'refs_mean','hrrr','gfs_v16','gfs_v17','aigfs','aigefs_mean',
        'hgefs_mean','gefs_mean','eagle_solo','eagle_member000')
VALID_ID=re.compile(r'^(?:rrfs|refs_m00[1-5]|refs_mean|hrrr|gfs_v16|gfs_v17|aigfs|aigefs_mean|hgefs_mean|gefs_mean|eagle_solo|eagle_member000)_\d{8}_(?:00|06|12|18)00$')

def timestamp(init):
    if not re.fullmatch(r'\d{10}', init):raise ValueError('Invalid init '+repr(init))
    return datetime.strptime(init,'%Y%m%d%H').replace(tzinfo=UTC)

def iso(d):return d.strftime('%Y-%m-%dT%H:%M:%SZ')

def source_id(model,init):
    if model not in MODELS:raise ValueError('Unrecognized model '+repr(model))
    sid=f'{model}_{init[:8]}_{init[8:]}00'
    if not VALID_ID.fullmatch(sid):raise ValueError('Invalid model/cycle')
    return sid

def atomic_write(path,data):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name('.'+path.name+'.new-'+str(os.getpid()))
    with tmp.open('wb') as f:
        f.write(data);f.flush();os.fsync(f.fileno())
    os.chmod(tmp,0o644);os.replace(tmp,path)

def atomic_json(path,obj):
    atomic_write(path,(json.dumps(obj,indent=2,sort_keys=True,allow_nan=False)+'\n').encode())

def decode_coord(text,islat):
    # ATCF coordinates are integers in tenths of degrees followed by N/S/E/W.
    # The tracker does not always zero-pad near the Greenwich meridian or
    # Equator: e.g. '1W' is 0.1 W and '0N' is 0.0 N, both valid positions.
    text=text.strip().upper()
    m=re.fullmatch(r'(\d{1,5})([NSEW])',text)
    if not m:raise ValueError('Invalid ATCF coordinate '+repr(text))
    val=int(m[1])/10.; hemi=m[2]
    if islat and hemi not in 'NS' or not islat and hemi not in 'EW':raise ValueError('Wrong hemisphere '+text)
    if val>(90 if islat else 360):raise ValueError('Out-of-range coordinate '+text)
    return round((-val if hemi in 'SW' else val),3)

def atcf_tracks(path,init,attempted_hours=None,verified_empty=False):
    """Parse official ATCF-gen, retaining explicit row-level quality evidence.

    A very small fraction of malformed *fix* records can be excluded without
    inventing coordinates. Never reinterpret an E/W longitude as latitude,
    guess pressure, or relax source/lead/duplicate consistency checks.
    Only accept partial results when invalid rows are <=1% of all nonempty
    records AND <=10 rows; flag such results for downstream research users.
    """
    groups=defaultdict(dict);duplicates=0;valid_rows=0;found=set();genids={}
    bad=[];total_rows=0;missing_wind_rows=0;missing_wind_examples=[]
    for line_no,line in enumerate(Path(path).read_text(errors='replace').splitlines(),1):
        if not line.strip():continue
        total_rows+=1
        row=[x.strip() for x in line.split(',')]
        if len(row)<11:
            bad.append({'line':line_no,'reason':'Fewer than 11 ATCF fields',
                        'record':line[:200]})
            continue
        # Mismatched cycle, IDs or forecast lead are structural failures, not
        # tolerable isolated bad meteorological fixes.
        if row[3]!=init:
            raise ValueError(f'ATCF initialization mismatch at line {line_no}: {row[3]} != {init}')
        if not re.fullmatch(r'\d{1,4}',row[1]) or not re.fullmatch(r'\d{1,3}',row[6]):
            raise ValueError(f'Invalid ATCF track identifier or forecast hour at line {line_no}')
        tid=row[1].zfill(4);hour=int(row[6])
        try:
            lat=decode_coord(row[7],True)
            lon=decode_coord(row[8],False)
            # Map longitude to signed range consistent with viewer JSON.
            lon=round((lon+180.)%360.-180.,3)
            p=float(row[10])
            if not math.isfinite(p) or not 850<=p<=1100:
                raise ValueError('Out-of-range ATCF pressure')
            # gettrk may print *** in the 3-character ATCF Vmax slot when
            # that diagnostic is unavailable/overflows. Position and MSLP
            # are independently valid; never discard an MSLP fix for this.
            # Do not turn missing wind into a measured 0 kt.
            raw_wind=row[9].strip()
            if raw_wind in ('***', ''):
                v=None
            else:
                v=float(raw_wind)
                if not math.isfinite(v) or not 0<=v<=300:
                    raise ValueError('Out-of-range ATCF wind')
        except (ValueError,OverflowError) as exc:
            bad.append({'line':line_no,'reason':str(exc)[:140],
                        'track_id':tid,'forecast_hour':hour,'record':line[:200]})
            continue
        if v is None:
            missing_wind_rows+=1
            if len(missing_wind_examples)<10:
                missing_wind_examples.append({'line':line_no,'track_id':tid,
                   'forecast_hour':hour,'raw_vmax':raw_wind})
        prev=groups[tid].get(hour)
        point={'time':iso(timestamp(init)+timedelta(hours=hour)),
               'forecast_hour':hour,'lat':lat,'lon':lon,'mslp_hpa':p,'vmax_kt':v}
        if prev:
            if (prev['lat'],prev['lon'],prev['mslp_hpa'])!=(lat,lon,p):
                raise ValueError(f'Conflicting ATCF duplicate for {tid} F{hour} at line {line_no}')
            # Duplicate wind-radius records sometimes differ only in their
            # availability of Vmax. Prefer an explicitly numeric observation
            # over a missing value, without changing center/pressure.
            if prev['vmax_kt'] is None and v is not None:
                prev['vmax_kt']=v
            duplicates+=1
        else:groups[tid][hour]=point
        found.add(hour)
        genids.setdefault(tid,row[2]);valid_rows+=1
    # A few invalid meteorological fixes are not grounds to throw away every
    # valid track after a successful hour-long run. For small products, even
    # one missing fix is too large a fraction to accept automatically.
    limit=min(10,total_rows//100)
    if len(bad)>limit:
        first=bad[0]
        raise ValueError(f'ATCF contained {len(bad)}/{total_rows} malformed rows '
            f'(allowed {limit}); first at line {first["line"]}: '
            f'{first["reason"]}; record={first["record"]!r}')
    if not groups and not (verified_empty and attempted_hours and total_rows==0):
        raise ValueError('Empty ATCF needs verified successful full-lead tracker log')
    attempted=sorted(set(int(x) for x in (attempted_hours if attempted_hours is not None else found)))
    if any(h not in attempted for h in found):raise ValueError('ATCF fixes outside processed leads')
    result=[]
    for tid,points in sorted(groups.items()):
        ordered=[points[h] for h in sorted(points)]
        hours=ordered[-1]['forecast_hour']-ordered[0]['forecast_hour']
        confirmed=len(ordered)>=3 and hours>=24
        result.append({'id':tid,'origin_id':genids[tid], 'algorithm':ALG,
                       'start':ordered[0]['time'],'end':ordered[-1]['time'],
                       'duration_hours':hours,'confirmed':confirmed,'provisional':not confirmed,
                       'points':ordered})
    stats={'raw_atcf_rows':total_rows,'valid_atcf_rows':valid_rows,
           'skipped_atcf_rows':len(bad),'invalid_row_examples':bad[:10],
           'atcf_quality':('partial_invalid_fixes' if bad else
                           'complete_with_missing_wind' if missing_wind_rows else 'complete'),
           'missing_vmax_rows':missing_wind_rows,
           'missing_vmax_examples':missing_wind_examples,
           'wind_radius_duplicate_rows':duplicates,
           'unique_fixes':sum(len(t['points']) for t in result),
           'track_ids':len(result)}
    return result,attempted,stats

def init_db(db):
    db.executescript('''
    PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS runs (
      source_id TEXT PRIMARY KEY,model TEXT NOT NULL,init TEXT NOT NULL,
      algorithm TEXT NOT NULL,created_utc TEXT NOT NULL,sha256 TEXT NOT NULL,
      raw_relative_path TEXT NOT NULL,processed_hours_json TEXT NOT NULL,
      payload_json TEXT NOT NULL,input_provenance_json TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS fixes (
      source_id TEXT NOT NULL,track_id TEXT NOT NULL,forecast_hour INTEGER NOT NULL,
      valid_time TEXT NOT NULL,lat REAL NOT NULL,lon REAL NOT NULL,
      mslp_hpa REAL NOT NULL,vmax_kt REAL,
      PRIMARY KEY(source_id,track_id,forecast_hour));
    CREATE INDEX IF NOT EXISTS official_fixes_valid ON fixes(valid_time);
    CREATE TABLE IF NOT EXISTS verification (
      source_id TEXT NOT NULL,track_id TEXT NOT NULL,forecast_hour INTEGER NOT NULL,
      valid_time TEXT NOT NULL,analysis_source TEXT,analysis_lat REAL,
      analysis_lon REAL,analysis_mslp_hpa REAL,distance_km REAL,
      pressure_error_hpa REAL,matched INTEGER NOT NULL,
      reference_method TEXT NOT NULL,
      PRIMARY KEY(source_id,track_id,forecast_hour));
    ''')

def check_roots(archive,backup,output):
    archive=archive.resolve();backup=backup.resolve();output=output.resolve()
    if archive==output or output in archive.parents or archive in output.parents:
        raise ValueError('Official archive must be outside the rolling Zarr output root')
    if backup==archive or archive in backup.parents or backup in archive.parents or output in backup.parents:
        raise ValueError('Backup must be a separate directory outside archive and Zarr output root')

def copy_original(path,archive,backup,model,init,sha):
    """Never overwrite previous original ATCF outputs; copy to backup as well."""
    rel=Path('raw')/model/init/(sha+'.atcf_gen')
    data=Path(path).read_bytes()
    if hashlib.sha256(data).hexdigest()!=sha:raise ValueError('ATCF changed during acquisition')
    for root in (archive,backup):
        dest=root/rel
        if dest.is_file():
            if hashlib.sha256(dest.read_bytes()).hexdigest()!=sha:
                raise ValueError('Archived raw ATCF checksum mismatch: '+str(dest))
        else:atomic_write(dest,data)
    return str(rel)

def backup_db(db,archive,backup):
    backup.mkdir(parents=True,exist_ok=True)
    dest=backup/'official_gettrk.sqlite3';temp=backup/('.official_gettrk_'+str(os.getpid())+'.tmp')
    if temp.exists():temp.unlink()
    other=sqlite3.connect(temp)
    try:
        db.backup(other);other.commit()
        if other.execute('PRAGMA integrity_check').fetchone()[0]!='ok':raise IOError('Backup integrity check failed')
    finally:other.close()
    os.chmod(temp,0o600);os.replace(temp,dest)
    # First backup of each UTC calendar day is retained permanently as an
    # additional recovery point. Do not delete snapshots on Zarr cleanup.
    daily=backup/'snapshots'/datetime.now(UTC).strftime('%Y%m%d')/'official_gettrk.sqlite3'
    if not daily.is_file():
        daily.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(dest,daily)
        if hashlib.sha256(daily.read_bytes()).hexdigest()!=hashlib.sha256(dest.read_bytes()).hexdigest():
            raise IOError('Daily database snapshot checksum mismatch')
    atomic_json(backup/'backup_manifest.json',{'schema':'omd-gettrk-backup-v1',
       'created_utc':iso(datetime.now(UTC)),'database_sha256':hashlib.sha256(dest.read_bytes()).hexdigest(),
       'source_run_count':db.execute('SELECT COUNT(*) FROM runs').fetchone()[0]})

def reference_points(output,valid_time):
    p=output/'low_tracks'/'analysis_reference.json'
    if not p.is_file():return None,None
    try:
        data=json.loads(p.read_text());row=data.get('hours',{}).get(valid_time)
        if row:return row['source'],row['points']
    except (OSError,ValueError,TypeError,KeyError):pass
    return None,None

def distance_km(a,b):
    from math import radians,sin,cos,asin,sqrt
    phi1,phi2=radians(a['lat']),radians(b['lat'])
    dphi=phi2-phi1;dlon=radians((b['lon']-a['lon']+180)%360-180)
    return 2*6371.*asin(min(1.,sqrt(sin(dphi/2)**2+cos(phi1)*cos(phi2)*sin(dlon/2)**2)))

def update_verification(db,sid,tracks,output):
    """Provisional comparisons to legacy best-available analysis low centers.

    This is *not* official observed cyclone tracking. Use one-to-one nearest
    matching with explicit absence (missing reference != false alarm).
    """
    by_time=defaultdict(list)
    for t in tracks:
        for p in t['points']:by_time[p['time']].append((t['id'],p))
    db.execute('DELETE FROM verification WHERE source_id=?',(sid,))
    matched_total=0
    try:
        analysis_data=json.loads((output/'low_tracks'/'analysis_reference.json').read_text()).get('hours',{})
    except (OSError,ValueError,AttributeError):
        analysis_data={}
    for valid,forecast in by_time.items():
        reference=analysis_data.get(valid) if isinstance(analysis_data,dict) else None
        ref_name,refs=(reference.get('source'),reference.get('points')) if isinstance(reference,dict) else (None,None)
        if refs is None:continue
        candidates=sorted((distance_km(p,r),i,j) for i,(_,p) in enumerate(forecast)
                          for j,r in enumerate(refs) if distance_km(p,r)<=600.)
        used_f=set();used_r=set();matches={}
        for distance,i,j in candidates:
            if i not in used_f and j not in used_r:
                used_f.add(i);used_r.add(j);matches[i]=(distance,refs[j]);matched_total+=1
        for i,(tid,p) in enumerate(forecast):
            dist,r=matches.get(i,(None,None))
            db.execute('''INSERT INTO verification VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                (sid,tid,p['forecast_hour'],valid,ref_name,r['lat'] if r else None,
                 r['lon'] if r else None,r['mslp_hpa'] if r else None,
                 round(dist,2) if dist is not None else None,
                 round(p['mslp_hpa']-r['mslp_hpa'],2) if r else None,
                 int(r is not None),'experimental nearest-center to v2 analysis_reference'))
    return matched_total

def publish_json(out,db,sid,payload):
    folder=out/'low_tracks';folder.mkdir(parents=True,exist_ok=True)
    files=[]
    def write(name,obj):
        p=folder/name;atomic_json(p,obj);files.append(p)
    write(sid+'.json',payload)
    if payload['model']=='gefs_mean':
        alias=sid.replace('gefs_mean_','gefs_mean_p25_',1)
        write(alias+'.json',{**payload,'source_id':alias,'canonical_source_id':sid})
    # Merge existing published index; never hide older studies or the analysis reference.
    cat=folder/'catalog.json';old=[]
    if cat.is_file():
        try:old=json.loads(cat.read_text()).get('datasets',[])
        except (OSError,ValueError,AttributeError):pass
    index={row['source_id']:row for row in old if isinstance(row,dict) and row.get('source_id')}
    for row in db.execute('SELECT source_id,model,init,processed_hours_json FROM runs'):
        k,model,init,hours=row
        entry={'source_id':k,'model':model,'init_time':iso(timestamp(init)),
               'algorithm':ALG,'processed_hours':json.loads(hours)}
        index[k]=entry
        if model=='gefs_mean':
            alias=k.replace('gefs_mean_','gefs_mean_p25_',1)
            index[alias]={**entry,'source_id':alias,'canonical_source_id':k}
    write('catalog.json',{'schema':'omd-low-tracks-catalog-1','algorithm':'mixed-version-index',
        'datasets':sorted(index.values(),key=lambda r:(r.get('init_time') or '',r['source_id']),reverse=True),
        'analysis_reference':'analysis_reference.json'})
    return files

def ingest(path,model,init,attempted,archive,backup,output,provenance=None,publish=False,
           publish_host='',publish_dir='',verified_empty=False):
    check_roots(archive,backup,output)
    sid=source_id(model,init)
    # Preserve the exact original ATCF *before* parsing. A malformed record
    # must never erase an hour-long successful tracker execution's evidence.
    original_sha=hashlib.sha256(Path(path).read_bytes()).hexdigest()
    archive.mkdir(parents=True,exist_ok=True)
    raw_rel=copy_original(path,archive,backup,model,init,original_sha)
    try:
        tracks,hours,stats=atcf_tracks(path,init,attempted,verified_empty=verified_empty)
    except (ValueError,OverflowError) as exc:
        failure={'schema':'omd-gettrk-atcf-parse-failure-v1','source_id':sid,
                 'created_utc':iso(datetime.now(UTC)),'sha256':original_sha,
                 'raw_relative_path':raw_rel,'reason':str(exc)}
        for root in (archive,backup):
            atomic_json(root/'atcf_parse_failures'/model/init/(original_sha+'.json'),failure)
        raise ValueError(f'{sid}: ATCF validation failed; original preserved at '
            f'{archive/raw_rel}; {exc}') from exc
    if stats['missing_vmax_rows']:
        LOG.warning('%s ATCF has %d/%d rows with unavailable Vmax (*** or blank); '
                    'MSLP/position fixes retained with NULL wind; raw original at %s',
                    sid,stats['missing_vmax_rows'],stats['raw_atcf_rows'],archive/raw_rel)
    if stats['skipped_atcf_rows']:
        LOG.warning('%s ATCF PARTIAL: skipped %d malformed fix rows of %d; '
                    'first rejected row: %s; full original preserved at %s',
                    sid,stats['skipped_atcf_rows'],stats['raw_atcf_rows'],
                    stats['invalid_row_examples'][0],archive/raw_rel)
    db=sqlite3.connect(archive/'official_gettrk.sqlite3',timeout=120)
    try:
        init_db(db)
        existing=db.execute('SELECT processed_hours_json,sha256,payload_json FROM runs WHERE source_id=?',(sid,)).fetchone()
        if existing:
            prior_hours=json.loads(existing[0])
            if prior_hours and (not hours or max(hours)<max(prior_hours)):
                raise ValueError('Refusing to replace a more complete official track archive with fewer leads')
            prior_quality=json.loads(existing[2]).get('atcf_quality',{})
            if (not prior_quality or prior_quality.get('status')=='complete') and stats['skipped_atcf_rows']:
                raise ValueError('Refusing to replace an existing complete ATCF archive with partial invalid-fix data')
        payload={'schema':'omd-low-tracks-1','algorithm':ALG,'algorithm_family':'Official NCEP/GFDL gettrk midlat',
                 'not_official_emc_tracker':False, 'model':model,'source_id':sid,'source_kind':'forecast',
                 'init_time':iso(timestamp(init)),'processed_hours':hours,'processed_hour_count':len(hours),
                 'native_hour_step':min((b-a for a,b in zip(hours,hours[1:])),default=0),
                 'track_count':len(tracks),'point_count':stats['unique_fixes'],
                 'atcf_quality':{'status':stats['atcf_quality'],
                                 'raw_rows':stats['raw_atcf_rows'],
                                 'valid_rows':stats['valid_atcf_rows'],
                                 'skipped_rows':stats['skipped_atcf_rows'],
                                 'missing_vmax_rows':stats['missing_vmax_rows'],
                                 'missing_vmax_examples':stats['missing_vmax_examples'],
                                 'rejected_row_examples':stats['invalid_row_examples'],
                                 'original_sha256':original_sha},
                 'coverage_origin':'actual official tracker lead log' if verified_empty else 'ATCF records and declared attempted leads',
                 'confirmed_track_count':sum(bool(t['confirmed']) for t in tracks),
                 'provisional_track_count':sum(not t['confirmed'] for t in tracks),
                 'method':{'source':'model native GRIB2','version':ALG,
                           'minimum_confirmed_duration_hours':24,
                           'note':'Official gettrk candidate detection; confirmation is a duration label, not observational verification'},
                 'tracks':tracks}
        provenance=provenance or {}
        if isinstance(provenance,dict) and provenance.get('bounds_w_e_s_n'):
            payload['method']['tracking_domain_bounds_w_e_s_n']=provenance['bounds_w_e_s_n']
            payload['method']['tracking_domain_policy']=provenance.get('domain_policy','unspecified')
        with db:
            db.execute('INSERT OR REPLACE INTO runs VALUES (?,?,?,?,?,?,?,?,?,?)',
                (sid,model,init,ALG,iso(datetime.now(UTC)),original_sha,raw_rel,
                 json.dumps(hours),json.dumps(payload,sort_keys=True),json.dumps(provenance,sort_keys=True)))
            db.execute('DELETE FROM fixes WHERE source_id=?',(sid,))
            db.executemany('INSERT INTO fixes VALUES (?,?,?,?,?,?,?,?)',
                [(sid,t['id'],p['forecast_hour'],p['time'],p['lat'],p['lon'],p['mslp_hpa'],p['vmax_kt'])
                 for t in tracks for p in t['points']])
            matches=update_verification(db,sid,tracks,output)
        backup_db(db,archive,backup)
        files=publish_json(output,db,sid,payload)
        # Publication pending queue survives failed remote operations.
        pending=archive/'publish_pending.json';names=[]
        if pending.is_file():
            try:names=json.loads(pending.read_text()).get('filenames',[])
            except (ValueError,OSError,TypeError):pass
        names=sorted(set(names+[p.name for p in files]))
        atomic_json(pending,{'schema':'omd-gettrk-publication-queue-v1','filenames':names})
        if publish:
            # Imported lazily: reuse existing audited transport used by custom archive.
            from research_shared import publish as remote_publish
            selected=[output/'low_tracks'/n for n in names if (output/'low_tracks'/n).is_file()]
            if len(selected)!=len(names):raise RuntimeError('Pending low-track JSON missing locally')
            remote_publish(publish_host,publish_dir,selected,batched=len(selected)>10)
            pending.unlink(missing_ok=True)
        LOG.info('Ingested official %s: %d tracks, %d distinct fixes, %d duplicate radius rows, %d reference matches, %d rejected ATCF rows (%s)',
                 sid,len(tracks),stats['unique_fixes'],stats['wind_radius_duplicate_rows'],matches,
                 stats['skipped_atcf_rows'],stats['atcf_quality'])
        return payload
    finally:db.close()

def reconcile_committed(archive,backup,output):
    """Recover JSON/raw-backup publication after interrupted post-commit work.

    SQLite commit precedes web publication. On process interruption, never
    assume an already-committed cycle is fully published or safely backed up.
    This recovery only reconstructs from the verified original archive/DB;
    it never invents model tracks or re-runs a shortened forecast.
    """
    check_roots(archive,backup,output)
    database=archive/'official_gettrk.sqlite3'
    if not database.is_file():return {'recovered':0,'runs':0}
    backup.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(database,timeout=120)
    repaired=[];runs=0;last=None
    try:
        init_db(db)
        for sid,model,init,sha,rel,serialized in db.execute(
                'SELECT source_id,model,init,sha256,raw_relative_path,payload_json FROM runs'):
            runs+=1
            raw=archive/rel
            if not raw.is_file() or hashlib.sha256(raw.read_bytes()).hexdigest()!=sha:
                raise IOError('Cannot recover committed official track without valid raw ATCF: '+sid)
            raw_backup=backup/rel
            if not raw_backup.is_file():
                atomic_write(raw_backup,raw.read_bytes())
                repaired.append(raw_backup.name)
            elif hashlib.sha256(raw_backup.read_bytes()).hexdigest()!=sha:
                raise IOError('Refusing to overwrite corrupt backup copy: '+str(raw_backup))
            payload=json.loads(serialized)
            target=output/'low_tracks'/(sid+'.json')
            if not target.is_file() or target.is_file() and (
                    json.loads(target.read_text()).get('algorithm')!=ALG):
                atomic_json(target,payload);repaired.append(target.name)
            if model=='gefs_mean':
                alias=sid.replace('gefs_mean_','gefs_mean_p25_',1)
                alias_path=output/'low_tracks'/(alias+'.json')
                if not alias_path.is_file():
                    atomic_json(alias_path,{**payload,'source_id':alias,'canonical_source_id':sid})
                    repaired.append(alias_path.name)
            last=(sid,payload)
        backup_db(db,archive,backup)
        if repaired and last:
            files=publish_json(output,db,*last)
            # Publication retry includes any reconstructed official JSON and
            # the regenerated catalog, without discarding older pending names.
            pending=archive/'publish_pending.json'
            old=[]
            if pending.is_file():
                try:old=json.loads(pending.read_text()).get('filenames',[])
                except (OSError,ValueError,TypeError):pass
            names=sorted(set(old+[n for n in repaired if n.endswith('.json')]+[p.name for p in files]))
            atomic_json(pending,{'schema':'omd-gettrk-publication-queue-v1','filenames':names})
    finally:db.close()
    return {'recovered':len(repaired),'runs':runs}

def audit(archive,backup,output):
    check_roots(archive,backup,output)
    p=archive/'official_gettrk.sqlite3'
    if not p.is_file():return {'status':'uninitialized','runs':0,'database_present':False}
    db=sqlite3.connect('file:'+str(p)+'?mode=ro',uri=True)
    try:
        integrity=db.execute('PRAGMA integrity_check').fetchone()[0]
        missing=[];corrupt=[];missing_backup=[];unpublished=[]
        nfix=db.execute('SELECT COUNT(*) FROM fixes').fetchone()[0]
        for sid,sha,rel in db.execute('SELECT source_id,sha256,raw_relative_path FROM runs'):
            raw=archive/rel
            if not raw.is_file():missing.append(sid)
            elif hashlib.sha256(raw.read_bytes()).hexdigest()!=sha:corrupt.append(sid)
            b=backup/rel
            if not b.is_file() or hashlib.sha256(b.read_bytes()).hexdigest()!=sha:missing_backup.append(sid)
            published=output/'low_tracks'/(sid+'.json')
            if not published.is_file():unpublished.append(sid)
        manifest=backup/'backup_manifest.json';snap=backup/'official_gettrk.sqlite3'
        backup_ok=False
        if snap.is_file() and manifest.is_file():
            try:backup_ok=json.loads(manifest.read_text())['database_sha256']==hashlib.sha256(snap.read_bytes()).hexdigest()
            except (OSError,ValueError,KeyError):pass
        independent_device=archive.stat().st_dev!=backup.stat().st_dev
        # The backup policy may rely on a site's managed filesystem backups.
        # A separate mounted device is informative, not a prerequisite for a
        # complete, verified secondary copy in a distinct archive directory.
        # Path separation is enforced by check_roots(); data integrity is
        # verified independently for both the source and the backup copy.
        return {'status':'ok' if integrity=='ok' and not missing+corrupt+missing_backup and backup_ok else 'needs_attention',
            'backup_independent_filesystem':independent_device,
            'backup_layout':('separate_filesystem' if independent_device else 'separate_directory_same_filesystem'),
            'backup_note':('Backup uses a distinct mounted filesystem' if independent_device else
                'Verified second copy in a separate directory on the same filesystem; '
                'off-filesystem disaster recovery depends on site-managed backups and is not validated by this audit'),
            'runs':db.execute('SELECT COUNT(*) FROM runs').fetchone()[0], 'fixes':nfix,
            'integrity':integrity,'missing_raw':missing,'corrupt_raw':corrupt,
            'missing_backup_raw':missing_backup,'database_backup_ok':backup_ok,
            'missing_local_json':unpublished,'pending_publication':(archive/'publish_pending.json').is_file()}
    finally:db.close()

def cli(argv=None):
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument('--archive-root',type=Path,required=True)
    a.add_argument('--backup-root',type=Path,required=True)
    a.add_argument('--output-root',type=Path,required=True)
    a.add_argument('--audit',action='store_true')
    a.add_argument('--atcf',type=Path)
    a.add_argument('--model',choices=MODELS)
    a.add_argument('--init',help='YYYYMMDDHH')
    a.add_argument('--attempted-hours',default='',help='Comma-separated forecast lead hours')
    a.add_argument('--publish',action='store_true')
    a.add_argument('--publish-host',default='')
    a.add_argument('--publish-dir',default='')
    args=a.parse_args(argv)
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    if args.audit:
        print(json.dumps(audit(args.archive_root,args.backup_root,args.output_root),indent=2));return 0
    if not args.atcf or not args.model or not args.init:a.error('--atcf, --model, --init required unless --audit')
    hours=[int(s) for s in args.attempted_hours.split(',') if s] if args.attempted_hours else None
    ingest(args.atcf,args.model,args.init,hours,args.archive_root,args.backup_root,args.output_root,
           publish=args.publish,publish_host=args.publish_host,publish_dir=args.publish_dir)
    return 0

if __name__=='__main__':raise SystemExit(cli())
