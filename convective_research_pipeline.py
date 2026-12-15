#!/usr/bin/env python3
"""Cron-safe archive of convective objects and reproducible verification matches.

Reads existing local native Zarr only, publishes compact research JSON, and
never purges historical SQLite records. Python 3.10+ / standard library.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
from collections import defaultdict
from datetime import datetime,timedelta,timezone
import fcntl
import json
import logging
import math
import os
from pathlib import Path
import re
import shlex
import sqlite3
import subprocess
import sys
import zlib
from convective_research_core import (ALGORITHM,FEATURE_SCHEMA,SPECS,detect_objects,link_objects,
    motion_at,one_to_one,relative_errors,unpack)
from research_shared import atomic_json, stamp, iso

LOG=logging.getLogger('convective-research')
UTC=timezone.utc
MODEL_RE=re.compile(r'^(rrfs|refs_m00[1-5]|refs_mean|hrrr|gfs_v16|gfs_v17|aigfs|aigefs_mean|hgefs_mean|gefs_mean_p25|gefs_mean|eagle_solo)_(\d{8})_(\d{2})00$')
ANALYSIS_FIELDS={'mrms_refc':('refc','mrms_reflectivity'),
                 'mrms_rotation_ml60':('rottrack_ml60','mrms_rotation_signature')}

def initialize(db):
    db.executescript('''
      PRAGMA journal_mode=WAL;
      CREATE TABLE IF NOT EXISTS sources (
         source_id TEXT PRIMARY KEY, model TEXT NOT NULL, kind TEXT NOT NULL,
         init_time TEXT, product TEXT, algorithm TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS inputs (
         input_key TEXT PRIMARY KEY,source_id TEXT NOT NULL,signature TEXT NOT NULL,
         valid_time TEXT NOT NULL, forecast_hour INTEGER, fingerprint TEXT NOT NULL,
         config_json TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS conv_input_time ON inputs(valid_time);
      CREATE TABLE IF NOT EXISTS objects (
         source_id TEXT NOT NULL, signature TEXT NOT NULL, valid_time TEXT NOT NULL,
         objects_json TEXT NOT NULL, PRIMARY KEY(source_id,signature,valid_time));
      CREATE INDEX IF NOT EXISTS conv_object_time ON objects(valid_time);
      CREATE TABLE IF NOT EXISTS tracks (
         source_id TEXT NOT NULL,signature TEXT NOT NULL,track_id TEXT NOT NULL,
         data_json TEXT NOT NULL,PRIMARY KEY(source_id,signature,track_id));
      CREATE TABLE IF NOT EXISTS verification (
         source_id TEXT NOT NULL,signature TEXT NOT NULL,valid_time TEXT NOT NULL,
         forecast_hour INTEGER NOT NULL,forecast_object_id TEXT NOT NULL,
         forecast_track_id TEXT,reference_signature TEXT NOT NULL,
         reference_object_id TEXT,reference_track_id TEXT,
         forecast_lat REAL,forecast_lon REAL,reference_lat REAL,reference_lon REAL,
         distance_km REAL,along_track_km REAL,cross_track_km REAL,
         forecast_peak REAL,reference_peak REAL,matched INTEGER NOT NULL,
         algorithm TEXT NOT NULL,
         PRIMARY KEY(source_id,signature,valid_time,forecast_object_id));
      CREATE TABLE IF NOT EXISTS verification_periods (
         source_id TEXT NOT NULL,signature TEXT NOT NULL,valid_time TEXT NOT NULL,
         forecast_hour INTEGER NOT NULL,reference_signature TEXT NOT NULL,
         n_forecast INTEGER NOT NULL,n_reference INTEGER NOT NULL,n_matched INTEGER NOT NULL,
         PRIMARY KEY(source_id,signature,valid_time));
    ''')

def input_sources(output_root,family):
    if family in ('all','regional','gfs','ai'):
        for p in sorted(output_root.glob('*.zarr')):
            m=MODEL_RE.fullmatch(p.stem)
            if not m or not p.is_dir() or p.is_symlink():continue
            model,day,hour=m.groups()
            group='regional' if model.startswith(('rrfs','refs','hrrr')) else 'gfs' if model.startswith('gfs_') else 'ai'
            if family not in ('all',group):continue
            try:attrs=json.loads((p/'.zattrs').read_text())
            except (OSError,ValueError):continue
            init=stamp(attrs.get('init_time',f'{day[:4]}-{day[4:6]}-{day[6:8]}T{hour}:00:00Z'))
            for signature in ('forecast_reflectivity','forecast_updraft_helicity'):
                yield from field_inputs(p,p.stem,model,'forecast',None,iso(init),signature,attrs)
    if family in ('all','analysis'):
        base=output_root/'analysis'
        if not base.is_dir():return
        for p in sorted(base.glob('analysis_*.zarr')):
            if not p.is_dir() or p.is_symlink():continue
            conv=p/'.conversion.json'
            if not conv.is_file():continue
            try:
                metadata=json.loads(conv.read_text());product=metadata.get('product')
                if product not in ANALYSIS_FIELDS:continue
                attrs=json.loads((p/'.zattrs').read_text())
                signature=ANALYSIS_FIELDS[product][1]
                valid=iso(stamp(metadata['valid_time']))
                yield from field_inputs(p,'analysis_'+product,product,'analysis',product,None,signature,attrs,valid)
            except (KeyError,OSError,ValueError,TypeError) as exc:
                LOG.warning('Skip unsupported analysis %s: %s',p,exc)

def field_inputs(p,source_id,model,kind,product,init,signature,attrs,valid=None):
    field=SPECS[signature]['field'];directory=p/field
    zmeta=directory/'.zarray'
    if not zmeta.is_file():return
    try:
        meta=json.loads(zmeta.read_text());shape=meta['shape'];chunks=meta['chunks']
        if (len(shape)!=3 or chunks!=[1,shape[1],shape[2]] or
            meta.get('dtype') not in ('<f4','=f4','f4') or
            (meta.get('compressor') or {}).get('id')!='zlib'):
            LOG.warning('Unsupported field chunk shape %s/%s',p,field);return
        # Production GFS, RRFS/REFS/HRRR and AI stores write GRIB_* geometry
        # at the Zarr-root level. Analyses may additionally use nested grid.
        grid=attrs.get('grid') or {k:v for k,v in attrs.items() if k.startswith('GRIB_')}
        if not grid:LOG.warning('Missing native grid metadata for %s',p);return
        try:
            fattrs=json.loads((directory/'.zattrs').read_text())
        except (OSError,ValueError):
            fattrs={}
        provenance={k:fattrs[k] for k in ('GRIB_shortName','GRIB_level','units','long_name',
            'source_provenance','temporal_aggregation','height_reference','GRIB_preferred_shortName') if k in fattrs}
        for f in sorted(directory.glob('*.0.0')):
            match=re.fullmatch(r'(\d+)\.0\.0',f.name)
            if not match or not f.is_file():continue
            hour=int(match.group(1))
            if hour>=shape[0]:continue
            # 1-hour UH max at F000 is undefined, never create an object.
            if signature=='forecast_updraft_helicity' and hour==0:continue
            time=valid if kind=='analysis' else iso(stamp(init)+timedelta(hours=hour))
            yield {'input_key':p.name+'|'+field+'|'+str(hour),
                   'source_id':source_id,'model':model,'kind':kind,'init_time':init,
                   'product':product,'signature':signature,'valid_time':time,
                   'hour':hour if init else None,'path':f,'nx':shape[2],'ny':shape[1],
                   'dtype':meta['dtype'],'grid':grid,'field_provenance':provenance}
    except (KeyError,ValueError,TypeError,OSError) as exc:
        LOG.warning('Bad field metadata %s/%s: %s',p,field,exc)

def signature(item):
    st=item['path'].stat();s=SPECS[item['signature']]
    geo_hash=hashlib.sha256(json.dumps(item['grid'],sort_keys=True).encode()).hexdigest()[:12]
    return '%s:%s:%s:%s:%s:%s:%s'%(st.st_size,st.st_mtime_ns,ALGORITHM,FEATURE_SCHEMA,s['threshold'],s['min_area_km2'],geo_hash)

# A small, strictly collocated model environment snapshot, not a second grid
# archive. Every sample is taken at the exact native-grid peak index and time.
CONTEXT_FIELDS={'mlcape':'J kg-1','shear06':'m s-1','srh01':'m2 s-2'}
CONTEXT_RANGES={'mlcape':(0,15000),'shear06':(0,200),'srh01':(-1500,1500)}

def model_environment(item,objects):
    if item['kind']!='forecast' or not objects or os.environ.get('CONVECTIVE_RESEARCH_CONTEXT_ENABLED','1')=='0':
        return []
    store=item['path'].parent.parent
    used=[]
    for field,unit in CONTEXT_FIELDS.items():
        p=store/field/(str(item['hour'])+'.0.0')
        if not p.is_file():continue
        try:
            m=json.loads((store/field/'.zarray').read_text())
            if (m.get('dtype') not in ('<f4','=f4','f4') or m.get('shape',[None,None,None])[1:]!=[item['ny'],item['nx']] or
                (m.get('compressor') or {}).get('id')!='zlib'):
                continue
            values=unpack(zlib.decompress(p.read_bytes()),item['nx'],item['ny'],m['dtype'])
            for obj in objects:
                xy=obj.get('peak_grid_xy')
                if not xy:continue
                x,y=xy
                v=float(values[y*item['nx']+x])
                lo,hi=CONTEXT_RANGES[field]
                if math.isfinite(v) and lo<=v<=hi:
                    obj.setdefault('model_environment_at_peak',{})[field]=round(v,3)
            used.append(field)
        except (ValueError,OSError,IndexError,KeyError,zlib.error) as exc:
            LOG.warning('Unavailable supporting convective context %s %s: %s',item['source_id'],field,exc)
    return used

def process(item,db):
    zlib_bytes=item['path'].read_bytes()
    values=unpack(zlib.decompress(zlib_bytes),item['nx'],item['ny'],item['dtype'])
    obs,config=detect_objects(values,item['nx'],item['ny'],item['grid'],item['signature'])
    context=model_environment(item,obs)
    config.update({'native_grid':item['grid'],'grid_shape':[item['ny'],item['nx']],
                   'field':SPECS[item['signature']]['field'],'source_product':item['product'],
                   'source_field_provenance':item.get('field_provenance',{}),
                   'model_environment_fields':context,
                   'model_environment_units':{k:CONTEXT_FIELDS[k] for k in context},
                   'model_environment_sampling':'at native-grid signature peak, same valid hour; not undisturbed inflow',
                   'reference_kind':'radar-derived' if item['kind']=='analysis' else 'model forecast'})
    db.execute('INSERT OR REPLACE INTO sources VALUES (?,?,?,?,?,?)',(
        item['source_id'],item['model'],item['kind'],item['init_time'],item['product'],ALGORITHM))
    db.execute('INSERT OR REPLACE INTO inputs VALUES (?,?,?,?,?,?,?)',(
        item['input_key'],item['source_id'],item['signature'],item['valid_time'],item['hour'],
        item['fingerprint'],json.dumps(config,sort_keys=True)))
    db.execute('INSERT OR REPLACE INTO objects VALUES (?,?,?,?)',(
        item['source_id'],item['signature'],item['valid_time'],json.dumps(obs,sort_keys=True)))
    LOG.info('%s %s %s: %d objects',item['model'],item['signature'],item['valid_time'],len(obs))
    return len(obs)

def load_by_time(db,source_id,signature):
    return {t:json.loads(s) for t,s in db.execute(
       'SELECT valid_time,objects_json FROM objects WHERE source_id=? AND signature=? ORDER BY valid_time',
       (source_id,signature))}

def rebuild_tracks(db,source_id,signature):
    by_time=load_by_time(db,source_id,signature)
    # Six-hour AI/ensemble forecast cadence must not be broken into singletons
    # merely because the legacy association gap was hard-coded at 3 hours.
    six_hour_models=('aigfs_','aigefs_mean_','hgefs_mean_','gefs_mean_','gefs_mean_p25_','eagle_solo_')
    gap=6 if source_id.startswith(six_hour_models) else 3
    tracks=link_objects(source_id,signature,by_time,max_gap_hours=gap)
    db.execute('DELETE FROM tracks WHERE source_id=? AND signature=?',(source_id,signature))
    db.executemany('INSERT INTO tracks VALUES (?,?,?,?)',(
        (source_id,signature,t['id'],json.dumps(t,sort_keys=True)) for t in tracks))
    return tracks

def track_lookup(db,source_id,signature):
    by_time={};motion={};track_id={}
    rows=db.execute('SELECT data_json FROM tracks WHERE source_id=? AND signature=?',(source_id,signature))
    for (raw,) in rows:
        track=json.loads(raw)
        for p in track['points']:
            key=(p['time'],round(p['lat'],5),round(p['lon'],5))
            track_id[key]=track['id']
            m=motion_at(track,p['time'])
            if m is not None:motion[key]=m
    return track_id,motion

def replace_verification(db,source_id,signature):
    ref_signature=SPECS[signature]['reference']
    if ref_signature is None:return 0
    analysis_source='analysis_mrms_refc' if ref_signature=='mrms_reflectivity' else 'analysis_mrms_rotation_ml60'
    forecast_by_time=load_by_time(db,source_id,signature)
    reference_by_time=load_by_time(db,analysis_source,ref_signature)
    f_ids,_=track_lookup(db,source_id,signature)
    r_ids,r_motion=track_lookup(db,analysis_source,ref_signature)
    db.execute('DELETE FROM verification WHERE source_id=? AND signature=?',(source_id,signature))
    db.execute('DELETE FROM verification_periods WHERE source_id=? AND signature=?',(source_id,signature))
    matched_total=0
    # Inputs matter even when the forecast has no detected storms.
    valid_hours=db.execute('SELECT DISTINCT valid_time,forecast_hour FROM inputs WHERE source_id=? AND signature=?',
                           (source_id,signature)).fetchall()
    for time,hour in valid_hours:
        if time not in reference_by_time:continue # unknown, NOT a false alarm
        forecast=forecast_by_time.get(time,[]);reference=reference_by_time[time]
        pairs=one_to_one(forecast,reference)
        db.execute('INSERT INTO verification_periods VALUES (?,?,?,?,?,?,?,?)',(
            source_id,signature,time,hour,ref_signature,len(forecast),len(reference),len(pairs)))
        for i,f in enumerate(forecast):
            reference_index,distance=pairs.get(i,(None,None))
            r=reference[reference_index] if reference_index is not None else None
            fkey=(time,round(f['lat'],5),round(f['lon'],5))
            rkey=(time,round(r['lat'],5),round(r['lon'],5)) if r else None
            along,cross=relative_errors(f,r,r_motion.get(rkey)) if r else (None,None)
            digest='%s|%s|%.5f|%.5f'%(source_id,time,f['lat'],f['lon'])
            obj_id='O'+hashlib.sha256(digest.encode()).hexdigest()[:16]
            if r:
                rdigest='%s|%s|%.5f|%.5f'%(analysis_source,time,r['lat'],r['lon'])
                ref_id='O'+hashlib.sha256(rdigest.encode()).hexdigest()[:16]
            else:ref_id=None
            db.execute('INSERT INTO verification VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(
                source_id,signature,time,hour,obj_id,f_ids.get(fkey),ref_signature,ref_id,
                r_ids.get(rkey) if r else None,f['lat'],f['lon'],r['lat'] if r else None,
                r['lon'] if r else None,distance,along,cross,f['peak'],r['peak'] if r else None,
                int(r is not None),ALGORITHM))
            matched_total+=int(r is not None)
    return matched_total

def publish_files(host,remote_dir,paths):
    if not paths:return
    if not re.fullmatch(r'[\w.@-]+',host):raise ValueError('Invalid SSH host')
    if not remote_dir.startswith('/') or '\n' in remote_dir:raise ValueError('Invalid remote directory')
    dest=remote_dir.rstrip('/')+'/research'
    subprocess.run(['ssh',host,'mkdir -p -- '+shlex.quote(dest)+' && chmod 755 '+shlex.quote(dest)],check=True)
    for f in paths:
        tmp=dest+'/.upload_'+f.name+'_'+str(os.getpid())
        subprocess.run(['scp',str(f),host+':'+tmp],check=True)
        subprocess.run(['ssh',host,'mv -f -- '+shlex.quote(tmp)+' '+shlex.quote(dest+'/'+f.name)+
            ' && chmod 644 '+shlex.quote(dest+'/'+f.name)],check=True)


def export_verification_csv(db,archive):
    cols=['source_id','signature','valid_time','forecast_hour','forecast_object_id',
          'forecast_track_id','reference_signature','reference_object_id','reference_track_id',
          'forecast_lat','forecast_lon','reference_lat','reference_lon','distance_km',
          'along_track_km','cross_track_km','forecast_peak','reference_peak',
          'matched','algorithm']
    dest=archive/'verification_samples.csv';tmp=archive/'.verification_samples.tmp'
    with tmp.open('w',newline='',encoding='utf-8') as fp:
        writer=csv.writer(fp);writer.writerow(cols)
        for row in db.execute('SELECT '+','.join(cols)+' FROM verification ORDER BY valid_time,source_id'):
            writer.writerow(['' if v is None else v for v in row])
    os.replace(tmp,dest);os.chmod(dest,0o644)


def dashboard_feed(db,archive,low_root=None):
    def fmt(v):return round(v,2) if v is not None else None
    summary=[]
    for row in db.execute('''SELECT s.model,v.signature,v.forecast_hour,COUNT(*),
             SUM(v.n_forecast),SUM(v.n_reference),SUM(v.n_matched)
             FROM verification_periods v JOIN sources s ON s.source_id=v.source_id
             GROUP BY s.model,v.signature,v.forecast_hour ORDER BY s.model,v.signature,v.forecast_hour'''):
        model,signature,hour,n,nf,nr,nm=row
        errs=db.execute('''SELECT AVG(distance_km), AVG(along_track_km),AVG(cross_track_km),
             COUNT(distance_km),COUNT(along_track_km) FROM verification v
             JOIN sources s ON s.source_id=v.source_id
             WHERE s.model=? AND v.signature=? AND v.forecast_hour=?''',(model,signature,hour)).fetchone()
        summary.append({'model':model,'signature':signature,'forecast_hour':hour,'periods':n,
            'forecast_objects':nf,'observed_objects':nr,'matched_objects':nm,
            'mean_displacement_km':fmt(errs[0]),'mean_along_track_km':fmt(errs[1]),
            'mean_cross_track_km':fmt(errs[2]),'matched_position_samples':errs[3],
            'motion_defined_samples':errs[4],
            'precision':fmt(nm/nf) if nf else None,'detection_fraction':fmt(nm/nr) if nr else None})
    counts={k:v for k,v in db.execute('SELECT signature,COUNT(*) FROM objects GROUP BY signature')}
    low_summary=None
    if low_root is not None:
        source=Path(low_root)/'verification_summary.json'
        if source.is_file():
            try:
                low=json.loads(source.read_text())
                if low.get('schema')=='omd-low-track-verification-summary-1':
                    low_summary={'schema':low['schema'],'algorithm':low.get('algorithm'),
                      'by_model_forecast_hour':low.get('by_model_forecast_hour',[])}
            except (OSError,ValueError):pass
    feed={'schema':'omd-evu-research-dashboard-1','generated_at':None,
        'provisional':True,'algorithms':{'convective':ALGORITHM,
            'low_tracks':low_summary.get('algorithm') if low_summary else None},
        'definitions':{
            'cross_track':'positive is LEFT of observed motion; null if reference motion undefined',
            'along_track':'positive is AHEAD of observed motion; null if reference motion undefined',
            'reference_reflectivity':'MRMS composite reflectivity; 35 dBZ objects matched to same-threshold forecast reflectivity',
            'reference_rotation':'MRMS midlevel 60-minute rotation track; UH match is spatial correspondence, NOT a magnitude comparison',
            'sampling':'periods are model-cycle/lead-time instances; observations may repeat between cycles',
            'uncertainty':'No statistical uncertainty estimates or storm-identity adjudication yet.'},
        'convective':{'algorithm':ALGORITHM,'object_hours_by_signature':counts,
                      'by_model_signature_forecast_hour':summary},
        'low_tracks':low_summary}
    existing=archive/'research_dashboard.json'
    if existing.is_file():
        try:
            old=json.loads(existing.read_text())
            oldcontent={key:value for key,value in old.items() if key!='generated_at'}
            newcontent={key:value for key,value in feed.items() if key!='generated_at'}
            if oldcontent==newcontent:
                feed['generated_at']=old.get('generated_at')
        except (OSError,ValueError,TypeError):pass
    if feed['generated_at'] is None:
        feed['generated_at']=iso(datetime.now(UTC))
    atomic_json(existing,feed)
    return feed

def backup_database(db,archive,backup_root):
    """Atomic SQLite online backup; never copy a live WAL database with cp."""
    if not backup_root:return None
    a=archive.resolve();b=backup_root.resolve()
    if b==a or b.is_relative_to(a) or a.is_relative_to(b):
        raise ValueError('Convective backup must be a separate nonnested directory')
    backup_root.mkdir(parents=True,exist_ok=True)
    target=backup_root/'convective_research.sqlite3'
    temp=backup_root/('.convective_research.sqlite3.tmp.'+str(os.getpid()))
    try:
        with sqlite3.connect(str(temp)) as out:
            db.backup(out,pages=512,sleep=0.05)
            result=out.execute('PRAGMA integrity_check').fetchone()[0]
            if result!='ok':raise RuntimeError('Convective SQLite backup integrity failure: '+str(result))
        os.chmod(temp,0o644);os.replace(temp,target)
    finally:temp.unlink(missing_ok=True)
    return str(target)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output-root',type=Path,required=True)
    p.add_argument('--archive-root',type=Path,required=True)
    p.add_argument('--backup-root',type=Path,help='separate SQLite online-backup directory; same filesystem is allowed')
    p.add_argument('--low-track-archive-root',type=Path)
    p.add_argument('--family',choices=('all','regional','gfs','ai','analysis'),default='all')
    p.add_argument('--max-new-hours',type=int,default=24)
    p.add_argument('--publish-host',default='');p.add_argument('--publish-dir',default='')
    p.add_argument('--dashboard-publish-host',default='')
    p.add_argument('--dashboard-publish-dir',default='',
       help='Optional secondary publication root, e.g. Dashboard /data; creates research/ below')
    p.add_argument('--no-publish',action='store_true')
    p.add_argument('--publish-research-feed',action='store_true',
                   help='Explicit opt-in to publish compact research summaries to RZDM; research SQLite is never published')
    p.add_argument('--verbose',action='store_true')
    args=p.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    if args.max_new_hours<0:p.error('--max-new-hours must be >=0')
    if args.archive_root.resolve()==args.output_root.resolve() or args.archive_root.resolve().is_relative_to(args.output_root.resolve()):
        p.error('Research archive must be OUTSIDE Zarr retention root')
    if args.backup_root and args.backup_root.resolve().is_relative_to(args.output_root.resolve()):
        p.error('Research database backup must be OUTSIDE Zarr retention root')
    args.archive_root.mkdir(parents=True,exist_ok=True)
    with (args.archive_root/'.convective_research.lock').open('w') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            LOG.info('An earlier convective archive run is active; later cron will retry');return 0
        db=sqlite3.connect(str(args.archive_root/'convective_research.sqlite3'),timeout=60)
        try:
            initialize(db)
            jobs=[];checked=0;seen_kinds=defaultdict(int)
            for item in input_sources(args.output_root,args.family):
                checked+=1;seen_kinds[item['kind']]+=1
                item['fingerprint']=signature(item)
                old=db.execute('SELECT fingerprint FROM inputs WHERE input_key=?',(item['input_key'],)).fetchone()
                if not old or old[0]!=item['fingerprint']:jobs.append(item)
            jobs.sort(key=lambda x:x['valid_time'])
            if args.max_new_hours and len(jobs)>args.max_new_hours:
                older=args.max_new_hours//3
                newer=args.max_new_hours-older
                jobs=jobs[:older]+jobs[-newer:]
            changed=set();analysis_changed=False;errors=0
            LOG.info('Scanned %d convective Zarr field chunks (%d forecast, %d analysis); processing %d new/changed',
                     checked,seen_kinds['forecast'],seen_kinds['analysis'],len(jobs))
            if seen_kinds['forecast']==0 and args.family in ('all','gfs','ai','regional'):
                LOG.warning('No eligible forecast field chunks found. Run audit_convective_research.py '+
                            'to check model Zarr field availability and grid metadata; '+
                            'do not infer a zero-convection forecast.')
            for item in jobs:
                try:
                    process(item,db);db.commit();changed.add((item['source_id'],item['signature']))
                    analysis_changed|=item['kind']=='analysis'
                except (OSError,ValueError,zlib.error,OverflowError) as exc:
                    LOG.warning('Skip incomplete convective field %s: %s',item['path'],exc);errors+=1
            for source,field in sorted(changed):rebuild_tracks(db,source,field)
            db.commit()
            if changed:
                if analysis_changed:
                    forecast=db.execute("SELECT DISTINCT i.source_id,i.signature FROM inputs i JOIN sources s ON s.source_id=i.source_id WHERE s.kind='forecast'").fetchall()
                else:forecast=[pair for pair in changed if not pair[0].startswith('analysis_')]
                for source,field in forecast:replace_verification(db,source,field)
                db.commit()
                export_verification_csv(db,args.archive_root)
            feed=dashboard_feed(db,args.archive_root,args.low_track_archive_root)
            # The primary database is already committed before this consistent
            # snapshot. Keep the backup current after every successful update.
            if args.backup_root and (changed or not (args.backup_root/'convective_research.sqlite3').is_file()):
                LOG.info('Convective SQLite consistent backup: %s',
                         backup_database(db,args.archive_root,args.backup_root))
            # Backup occurs before any remote SSH/SCP publication can fail.
            pub=args.output_root/'research';pub.mkdir(parents=True,exist_ok=True)
            publish_paths=[]
            if atomic_json(pub/'dashboard_summary.json',feed):publish_paths.append(pub/'dashboard_summary.json')
            catalog={'schema':'omd-evu-research-catalog-1','feed':'dashboard_summary.json',
                     'convective_algorithm':ALGORITHM,
                     'available_signatures':{k:v for k,v in db.execute('SELECT signature,COUNT(*) FROM objects GROUP BY signature')},
                     'research_archive':'separate persistent SQLite (not published)',
                     'warning':'Provisional research signatures, not operational severe-weather verification'}
            if atomic_json(pub/'catalog.json',catalog):publish_paths.append(pub/'catalog.json')
            # Durable publication retry queue, safe when SSH is temporarily offline.
            pending=args.archive_root/'publish_pending.json'
            previous=[]
            if pending.is_file():
                try:previous=json.loads(pending.read_text()).get('filenames',[])
                except (OSError,ValueError,AttributeError):pass
            names=sorted(set(previous+[f.name for f in publish_paths]))
            if names:atomic_json(pending,{'filenames':names,'schema':'omd-convective-publish-queue-1'})
            if names and args.publish_research_feed and not args.no_publish:
                if not (args.publish_host and args.publish_dir):p.error('Publication host and directory required')
                paths=[pub/name for name in names if (pub/name).is_file()]
                publish_files(args.publish_host,args.publish_dir,paths)
                if args.dashboard_publish_host and args.dashboard_publish_dir:
                    publish_files(args.dashboard_publish_host,args.dashboard_publish_dir,paths)
                if len(paths)==len(names):pending.unlink(missing_ok=True)
            LOG.info('Convective archive: %d changed source/signatures, %d failed, local feed %s, remote feed %s',
                     len(changed),errors,pub,
                     'enabled' if (names and args.publish_research_feed and not args.no_publish) else 'disabled')
            return int(errors>0)
        finally:db.close()

if __name__=='__main__':sys.exit(main())
