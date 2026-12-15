#!/usr/bin/env python3
"""Recovery-safe v1.5.115 publisher. No remote historical deletions.

Local producers remain NO_PUBLISH=1. Single shared recovery lock serializes all
publication. Catalog commits preserve old entries and old advertised hours.
Existing forecast and analysis chunks are never replaced. Recent mutable overlays
may be refreshed after validation and a private backup.
"""
import argparse, datetime as dt, fcntl, hashlib, json, os, re, shlex, subprocess, sys, tarfile, tempfile, time, uuid
from pathlib import Path
# Validated forecast snapshot reader from the recovery pilot.
FORECAST_COMMON = r'''
import datetime, hashlib, json, os, re, struct, sys, tempfile, zlib
from pathlib import Path
FAMILIES = ('gfs_v16','gfs_v17','aigfs','aigefs_mean','gefs_mean','gefs_mean_p25','hgefs_mean','eagle_solo','eagle_member000','eagle_ensemble','refs_prob','refs_spread','nbm_prob','nbm_spread','nbm','ndfd','rrfs','hrrr','refs_mean','refs_m001','refs_m002','refs_m003','refs_m004','refs_m005')
NO_PROCESSED = ('refs_prob','refs_spread','nbm_prob','nbm_spread','nbm','ndfd')
SCHEMA = 'rrfs-zarr-viewer-1'
def require(ok,msg):
    if not ok: raise RuntimeError('STOP: '+msg)
def identity(name):
    m=re.fullmatch(r'([a-z0-9_]+)_(\d{8})_(\d{2})00\.zarr',name)
    require(m is not None and m.group(1) in FAMILIES,'unexpected store '+name)
    model=m.group(1); dt=datetime.datetime.strptime(m.group(2)+m.group(3),'%Y%m%d%H').replace(tzinfo=datetime.timezone.utc)
    return model, 'catalog_'+('gefs_mean' if model=='gefs_mean_p25' else model)+'.json',dt
CATALOGS=sorted(set('catalog_'+('gefs_mean' if m=='gefs_mean_p25' else m)+'.json' for m in FAMILIES))
def file_at(root,rel):
    p=root
    for part in Path(rel).parts:
        require(part not in ('.','..','/'),'unsafe path')
        p=p/part; require(not p.is_symlink(),'symlink '+str(p))
    require(p.is_file() and p.stat().st_size>0,'missing/empty '+str(p))
    return p
def read(p): return json.loads(p.read_text())
def catalog(root,name):
    require(name in CATALOGS,'unexpected catalog')
    p=root/name; require(not p.is_symlink(),'catalog symlink')
    raw=p.read_bytes() if p.is_file() else b''
    obj=json.loads(raw.decode('utf-8')) if raw else {'schema':SCHEMA,'datasets':[]}
    require(obj.get('schema')==SCHEMA and isinstance(obj.get('datasets'),list),'invalid catalog '+name)
    paths=[e['path'] for e in obj['datasets']]; require(len(paths)==len(set(paths)),'duplicate paths '+name)
    return raw,obj,paths

def validate(store,e,files):
    model,cat,dt=identity(store.name)
    require(store.is_dir() and not store.is_symlink(),'invalid store')
    require(e['path']==store.name and e['id']==store.stem and e['init_time']==dt.strftime('%Y-%m-%dT%H:%M:%SZ'),'identity mismatch')
    def ack(rel):
        if rel not in files: return False
        return file_at(store,rel).stat().st_size==files[rel]
    def aj(rel):
        require(ack(rel),'unacknowledged metadata '+rel); return read(file_at(store,rel))
    require(aj('.zgroup').get('zarr_format')==2,'Zarr version')
    a=aj('.zattrs'); require(a.get('model')==e['model'] and a.get('init_time')==e['init_time'] and a.get('domain')==e['domain'],'store attributes mismatch')
    grid=a.get('native_grid_metadata') if model in ('nbm','ndfd','nbm_prob','nbm_spread') else {k:v for k,v in a.items() if k.startswith('GRIB_')}
    require(grid==e['grid'],'grid mismatch')
    arrays={}
    coords=[('forecast_hour','<i2','h'),('valid_time','<i8','q')]
    if model not in NO_PROCESSED: coords.append(('processed','|u1','B'))
    for field,dtype,fmt in coords:
        md=aj(field+'/.zarray'); aj(field+'/.zattrs')
        require(md['dtype']==dtype and md['compressor']['id']=='zlib' and len(md['shape'])==1 and md['chunks']==md['shape'],'coordinate layout '+field)
        n=md['shape'][0]; require(0<n<=1000 and ack(field+'/0'),'coordinate not ready '+field)
        data=zlib.decompress(file_at(store,field+'/0').read_bytes()); require(len(data)==n*struct.calcsize('<'+fmt),'coordinate size')
        arrays[field]=struct.unpack('<'+str(n)+fmt,data)
    h=arrays['forecast_hour']; n=len(h); start=int(dt.timestamp())
    require(h==tuple(range(n)) and arrays['valid_time']==tuple(start+3600*x for x in h),'coordinate values mismatch')
    processed=arrays.get('processed'); require(processed is None or len(processed)==n,'processed size')
    kept=[]; checked=0; sampled=0; seen=set()
    for v in e['variables']:
        f=v['name']; require(re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*',f) is not None and f not in seen,'invalid field'); seen.add(f)
        if not all(ack(f+'/'+x) for x in ('.zarray','.zattrs')): continue
        md=aj(f+'/.zarray'); attrs=aj(f+'/.zattrs')
        if any(md.get(k)!=v.get(k) for k in ('shape','chunks','dtype','compressor')) or attrs!=v['attrs']: continue
        require(len(md['shape'])==3 and md['shape'][0]==n and md['chunks']==[1]+md['shape'][1:] and md['dtype'] in ('<f4','|u1') and md['compressor']['id']=='zlib','unsupported field layout '+f)
        avail=[]
        for hour in sorted(set(v['available_hours'])):
            require(type(hour) is int and 0<=hour<n,'invalid forecast hour')
            if processed is not None and processed[hour]!=1: continue
            rel=f+'/'+str(hour)+'.0.0'
            if ack(rel): avail.append(hour)
        if not avail: continue
        for hour in sorted(set([avail[0],avail[len(avail)//2],avail[-1]])):
            b=zlib.decompress(file_at(store,f+'/'+str(hour)+'.0.0').read_bytes())
            require(len(b)==md['shape'][1]*md['shape'][2]*(4 if md['dtype']=='<f4' else 1),'decoded chunk size '+f); sampled+=1
        checked+=len(avail); kept.append(dict(v,available_hours=avail))
    require(bool(kept),'no validated field hours')
    return dict(e,variables=kept),{'fields':len(kept),'chunk_paths_checked':checked,'chunks_decoded':sampled}
'''

# Self-contained remote program: compatible with RZDM Python 3.5.
REMOTE = FORECAST_COMMON + r'''
import shutil, tarfile, uuid, fcntl
PROFILE = re.compile(r'sounding_(?:rrfs|hrrr|refs_mean|refs_m00[1-5]|gfs_v1[67]|rap_analysis)_\d{8}_\d{2}00\.zarr')
ANALYSIS = re.compile(r'analysis/analysis_[a-z0-9_]+_\d{10}\.zarr')
CAT_NAMES = CATALOGS + ['catalog_profiles.json','catalog_analysis.json']

def read_catalog(root,cat):
    require(cat in CAT_NAMES,'unexpected catalog')
    path=root/cat; require(not path.is_symlink(),'catalog symlink')
    raw=path.read_bytes() if path.is_file() else b''
    schema='omd-evu-sounding-profile-1' if cat=='catalog_profiles.json' else SCHEMA
    obj=json.loads(raw.decode('utf-8')) if raw else {'schema':schema,'datasets':[]}
    require(obj.get('schema')==schema and isinstance(obj.get('datasets'),list),'catalog schema '+cat)
    paths=[e['path'] for e in obj['datasets']]; require(len(set(paths))==len(paths),'duplicate catalog paths')
    return raw,obj

def safe_path(root,rel):
    require(isinstance(rel,str) and re.fullmatch(r'[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*',rel) is not None,'invalid path')
    p=root
    for part in rel.split('/'):
        require(part not in ('.','..'),'unsafe path')
        p=p/part; require(not p.is_symlink(),'unsafe symlink '+str(p))
    return p

def atomic_bytes(path,data,mode=0o644):
    fd,tmp=tempfile.mkstemp(prefix='.evu-commit-',dir=str(path.parent))
    try:
        with os.fdopen(fd,'wb') as f:
            f.write(data); f.flush(); os.fsync(f.fileno())
        os.chmod(tmp,mode); os.replace(tmp,str(path))
    finally:
        if os.path.exists(tmp): os.unlink(tmp)

def sha256_file(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
    return h.hexdigest()

def json_bytes(obj): return (json.dumps(obj,separators=(',',':'))+'\n').encode('utf-8')
def same_file(a,b):
    if a.name in ('.zattrs','.zarray','.zgroup'):
        return read(a)==read(b)
    if a.name=='0' and a.parent.name in ('forecast_hour','valid_time','pressure_hpa'):
        return zlib.decompress(a.read_bytes())==zlib.decompress(b.read_bytes())
    if a.stat().st_size!=b.stat().st_size:return False
    with a.open('rb') as fa,b.open('rb') as fb:
        while True:
            ba=fa.read(1024*1024); bb=fb.read(1024*1024)
            if ba!=bb:return False
            if not ba:return True

def forecast_delta(old,new):
    if old is None:return new
    for key in ('path','id','model','domain','init_time','grid'):
        require(old.get(key)==new.get(key),'incompatible forecast identity '+key)
    fields={v['name']:v for v in old['variables']}
    for v in new['variables']:
        name=v['name']; previous=fields.get(name)
        if previous:
            require({k:x for k,x in previous.items() if k!='available_hours'}=={k:x for k,x in v.items() if k!='available_hours'},'field metadata changed '+name)
            fields[name]=dict(previous,available_hours=sorted(set(previous['available_hours'])|set(v['available_hours'])))
        else:fields[name]=v
    return dict(old,variables=list(fields.values()))

def check_array_chunk(store,field,h,rank):
    md=read(file_at(store,field+'/.zarray')); read(file_at(store,field+'/.zattrs'))
    shape=md['shape']; require(len(shape)==rank and md['chunks']==[1]+shape[1:] and md['dtype']=='<f4' and md['compressor']['id']=='zlib','profile array layout '+field)
    require(0<=h<shape[0],'profile forecast hour')
    p=file_at(store,field+'/'+str(h)+'.0'*(rank-1))
    # Verify decompressed length and checksum of zlib stream.
    raw=zlib.decompress(p.read_bytes()); n=4
    for x in shape[1:]: n*=x
    require(len(raw)==n,'profile chunk size '+field)

def profile_quality(model,stamp):
    if model not in ('gfs_v16','gfs_v17'):
        return stamp.get('quality')
    native=stamp.get('native_levels',{})
    if not isinstance(native,dict):return 'invalid'
    def count(v):return len(set(v)) if isinstance(v,list) else 0
    td=stamp.get('dewpoint_levels',native.get('q',[]))
    return 'complete' if count(native.get('t'))>=2 and count(td)>=1 and count(native.get('u'))>=2 and count(native.get('v'))>=2 else 'invalid'

def validate_profile(store,e):
    require(PROFILE.fullmatch(store.name) is not None and e['path']==store.name,'profile name')
    a=read(file_at(store,'.zattrs')); require(read(file_at(store,'.zgroup')).get('zarr_format')==2,'profile zarr version')
    require(a['model_id']==e['model'] and a['init_time']==e['init_time'] and a['grid_stride']==e['grid_stride'] and a['pressure_levels_hpa']==e['pressure_hpa'],'profile identity')
    require({k:a[k] for k in a['source_grid'] if k.startswith('GRIB_')}==e['grid'],'profile grid')
    hours=e['available_hours']; require(hours and len(set(hours))==len(hours),'profile hour list')
    for field,fmt,dtype,expected in [('forecast_hour','h','<i2',list(range(a['dimensions']['valid_time']))),('pressure_hpa','h','<i2',e['pressure_hpa']),('valid_time','q','<i8',[int(datetime.datetime.strptime(e['init_time'],'%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=datetime.timezone.utc).timestamp())+3600*h for h in range(a['dimensions']['valid_time'])])]:
        md=read(file_at(store,field+'/.zarray')); read(file_at(store,field+'/.zattrs'))
        require(md['dtype']==dtype and md['shape']==[len(expected)] and md['chunks']==md['shape'] and md['compressor']['id']=='zlib','profile coordinate metadata')
        require(list(struct.unpack('<'+str(len(expected))+fmt,zlib.decompress(file_at(store,field+'/0').read_bytes())))==expected,'profile coordinate mismatch')
    required=['t','td','u','v']+([] if e['model']=='refs_mean' else ['q'])
    for h in hours:
        require(type(h) is int,'profile hour type')
        stamp=read(file_at(store,'.hours/%03d.json'%h)); require(stamp['hour']==h and profile_quality(e['model'],stamp) in ('complete','partial'),'profile stamp invalid')
        require(stamp.get('omega_sources_by_pressure_hpa',{})==e.get('omega_provenance_by_hour',{}).get(str(h),{}),'profile provenance mismatch')
        for f in required:check_array_chunk(store,f,h,4)
        for f,hs in e.get('optional_available_hours',{}).items():
            require(f in ('omega','z'),'unknown optional profile field')
            if h in hs:check_array_chunk(store,f,h,4)
        for f in ('sp','t2m','td2m','u10','v10'):
            if (store/f/(str(h)+'.0.0')).is_file():check_array_chunk(store,f,h,3)
    return {'hours':len(hours)}

def merge_profile(old,new):
    if old is None:return new
    for k in ('path','model','init_time','grid_stride','grid','pressure_hpa','ensemble_method','dewpoint_source'):
        require(old.get(k)==new.get(k),'incompatible profile '+k)
    require(not set(old['available_hours'])&set(new['available_hours']),'profile hour already advertised')
    out=dict(old,available_hours=sorted(set(old['available_hours'])|set(new['available_hours'])))
    var={v['name']:v for v in old['variables']}
    for v in new['variables']:
        require(v['name'] not in var or var[v['name']]==v,'profile field metadata changed');var[v['name']]=v
    out['variables']=list(var.values())
    for k in ('optional_available_hours',):
        d=dict(old.get(k,{}))
        for field,hs in new.get(k,{}).items():d[field]=sorted(set(d.get(field,[]))|set(hs))
        out[k]=d
    out['omega_provenance_by_hour']=dict(old.get('omega_provenance_by_hour',{}),**new.get('omega_provenance_by_hour',{}))
    return out

def validate_analysis(store,e):
    require(ANALYSIS.fullmatch(e['path']) and e['path']=='analysis/'+store.name and e.get('native_analysis') is True,'analysis name')
    conv=read(file_at(store,'.conversion.json')); a=read(file_at(store,'.zattrs'))
    require(read(file_at(store,'.zgroup')).get('zarr_format')==2 and conv['name']==e['id'] and conv['valid_time']==e['init_time'] and conv['source_time']==e['source_time'] and conv['product']==e['product'] and a['grid']==e['grid'],'analysis identity')
    require(set(v['name'] for v in e['variables'])==set(conv['fields']) and e['variables'],'analysis field inventory')
    for v in e['variables']:
        f=v['name']; require(re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*',f) is not None,'analysis field name')
        md=read(file_at(store,f+'/.zarray')); require(all(md.get(k)==v.get(k) for k in ('shape','chunks','dtype','compressor')) and read(file_at(store,f+'/.zattrs'))==v['attrs'] and v['available_hours']==[0],'analysis metadata')
        file_at(store,f+'/0.0.0')
    return {'fields':len(e['variables'])}

def stage_path(root,token):
    require(re.fullmatch(r'[0-9a-f]{32}',token) is not None,'invalid token')
    return safe_path(root,'.evu-live-'+token)

def free_bytes(root):
    s=os.statvfs(str(root)); return s.f_bavail*s.f_frsize

def check_space(root,extra=0):
    require(free_bytes(root)>=500*1024**3+extra,'RZDM space below 500 GiB reserve')

# Fixed schema/filename allowlist; no arbitrary local files or private secrets.
ASSET_RULES = [
 ('spc_reports',r'\d{6}\.json','omd-evu-spc-lsr-1'),
 ('lightning',r'\d{10}\.json','omd-evu-glm-flashes-1'),
 ('precip_snow_reports/daily',r'\d{8}\.json','omd-evu-precip-snow-reports-1'),
 ('surface_weather',r'[a-z0-9_]+_\d{10}\.geojson|[a-z0-9_]+_\d{8}_\d{4}_f\d{3}\.geojson','evu-surface-weather-1'),
 ('ptype_observations',r'\d{10}\.json','omd-evu-ptype-observations-2'),
 ('precip_snow_reports/hourly',r'\d{10}\.json','omd-evu-precip-snow-reports-1'),
 ('marine_observations',r'\d{10}\.json','omd-evu-marine-observations-1'),
]
TRACK_ID=re.compile(r'[a-z0-9_]+_\d{8}_\d{4}')
def asset_rule(rel):
    for folder,pattern,schema in ASSET_RULES:
        if rel.startswith(folder+'/') and re.fullmatch(pattern,rel[len(folder)+1:]):return folder,schema
    raise RuntimeError('unapproved asset '+rel)

def validate_asset(rel,path):
    folder,schema=asset_rule(rel);obj=read(path)
    require(obj.get('type')=='FeatureCollection' and isinstance(obj.get('features'),list),'invalid GeoJSON '+rel)
    if folder=='surface_weather':require(obj.get('metadata',{}).get('schema')==schema,'surface weather schema')
    else:require(obj.get('schema')==schema,'observation schema')
    if folder=='precip_snow_reports/daily':require(obj.get('source')=='CoCoRaHS CC BY 4.0','daily source rights')

def track_catalog(root):
    path=safe_path(root,'low_tracks/catalog.json');raw=path.read_bytes() if path.is_file() else b''
    obj=json.loads(raw.decode('utf-8')) if raw else {'schema':'omd-low-tracks-catalog-1','algorithm':'mixed-version-index','datasets':[],'analysis_reference':'analysis_reference.json'}
    require(obj.get('schema')=='omd-low-tracks-catalog-1' and isinstance(obj.get('datasets'),list),'track catalog schema')
    ids=[r['source_id'] for r in obj['datasets']];require(len(ids)==len(set(ids)),'duplicate track IDs')
    return raw,obj

def asset_version(path):
    st=path.stat();return [st.st_size,st.st_mtime_ns]

def recent_asset(rel,now=None):
    folder,_=asset_rule(rel)
    name=Path(rel).stem
    now=now or datetime.datetime.now(datetime.timezone.utc)
    if folder=='spc_reports':fmt='%y%m%d';stamp=name
    elif folder=='precip_snow_reports/daily':fmt='%Y%m%d';stamp=name
    elif folder=='surface_weather':
        m=re.search(r'(\d{8})_?(\d{2})(?:00_f\d{3})?$',name)
        if not m:return False
        fmt='%Y%m%d%H';stamp=''.join(m.groups())
    else:fmt='%Y%m%d%H';stamp=name
    try:t=datetime.datetime.strptime(stamp,fmt).replace(tzinfo=datetime.timezone.utc)
    except ValueError:return False
    return -86400 <= (now-t).total_seconds() <= 48*3600

def validate_refresh(rel,old,new):
    folder,_=asset_rule(rel)
    before=read(old);after=read(new)
    # Compare stable identity, not collection timestamp. Schema check above
    # covers new content; a differently identified existing file is held.
    keys={'spc_reports':('spc_day','start_utc','end_utc'),
          'lightning':('valid_time','window_start','window_end'),
          'precip_snow_reports/daily':('report_date','source'),
          'precip_snow_reports/hourly':('end_utc','source'),
          'ptype_observations':('valid_time',),
          'marine_observations':('valid_time',)}
    if folder=='surface_weather':
        b=before.get('metadata',{});a=after.get('metadata',{})
        require(all(k in b and b[k]==a.get(k) for k in ('source_model','source_init','forecast_hour')),'surface weather identity changed '+rel)
        require(set(b.get('available_input_fields',[])).issubset(a.get('available_input_fields',[])),'surface weather inputs regressed '+rel)
    else:
        require(all(k in before and before[k]==after.get(k) for k in keys[folder]),'observation identity changed '+rel)
        require(not before.get('features') or after.get('features'),'refuse empty replacement of populated observation '+rel)
        for provider,status in before.get('provider_status',{}).items():
            require(status!='ok' or after.get('provider_status',{}).get(provider)=='ok','provider coverage regressed '+rel)
        if folder=='lightning':
            for satellite,count in before.get('source_file_counts',{}).items():
                require(after.get('source_file_counts',{}).get(satellite,0)>=count,'lightning coverage regressed '+rel)

def commit_assets(root,p):
    stage=stage_path(root,p['token']); archive=stage/'payload.tar'; src=stage/'assets';src.mkdir(mode=0o700)
    require(archive.is_file() and not archive.is_symlink(),'asset stage absent');check_space(root,archive.stat().st_size)
    files=p['files']; tracks=p['tracks'];allowed=set(files);require(len(allowed)<=100,'asset batch limit')
    with tarfile.open(str(archive),'r') as tar:
        seen=set()
        for member in tar:
            require(member.isfile() and member.name in allowed and member.name not in seen and member.size==files[member.name] and member.size>0,'invalid asset archive')
            seen.add(member.name);target=safe_path(src,member.name);target.parent.mkdir(parents=True,exist_ok=True)
            with tar.extractfile(member) as inp,target.open('xb') as out:shutil.copyfileobj(inp,out,1024*1024)
            os.chmod(str(target),0o644)
        require(seen==allowed,'asset archive missing files')
    track_names=set('low_tracks/'+sid+'.json' for sid in tracks)
    require(track_names.issubset(allowed),'missing track payload')
    raw,obj=track_catalog(root) if tracks else (None,None)
    if tracks:
        known=set(r['source_id'] for r in obj['datasets'])
        for sid,e in tracks.items():
            require(TRACK_ID.fullmatch(sid) and sid not in known,'existing track catalog entry')
            v=read(src/('low_tracks/'+sid+'.json'))
            require(v.get('schema')=='omd-low-tracks-1' and v.get('algorithm')=='ncep-gfdl-gettrk-v2026.01-midlat' and v.get('not_official_emc_tracker') is False and isinstance(v.get('tracks'),list),'invalid official track payload')
            require(all(v.get(k)==e.get(k) for k in ('source_id','model','init_time','algorithm','processed_hours')),'track identity mismatch')
    versions=p.get('versions',{}); replacements=p.get('replacements',{}); updates=set(); identical=set()
    require(set(replacements).issubset(allowed-track_names),'invalid replacement inventory')
    holds={};accepted=set()
    for rel in sorted(allowed):
        try:
            target=safe_path(root,rel)
            if rel not in track_names:validate_asset(rel,src/rel)
            if rel in versions:
                require(versions[rel][0]==files[rel],'invalid asset source size')
                os.utime(str(src/rel),ns=(versions[rel][1],versions[rel][1]))
            if target.exists():
                require(target.is_file(),'existing asset not file '+rel)
                if same_file(target,src/rel):identical.add(rel)
                else:
                    require(rel in replacements and recent_asset(rel),'existing asset differs '+rel)
                    require(asset_version(target)==replacements[rel],'asset changed since inventory '+rel)
                    require(rel in versions and versions[rel][1]>replacements[rel][1],'asset source is not newer '+rel)
                    validate_refresh(rel,target,src/rel)
                    updates.add(rel)
            else:require(rel not in replacements,'replacement target vanished '+rel)
            accepted.add(rel)
        except (OSError,ValueError,RuntimeError,KeyError,TypeError) as ex:
            if rel in track_names:raise
            holds[rel]=str(ex)[:240]
    # Preserve the old version privately before any replacement. No historical
    # forecast chunks, analyses, old observations or tracker files are replaced.
    if updates:
        backup=Path.home()/('evu_live_assets_'+p['token']);backup.mkdir(mode=0o700)
        for rel in sorted(updates):
            dest=safe_path(backup,rel);dest.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
            shutil.copy2(str(safe_path(root,rel)),str(dest));os.chmod(str(dest),0o600)
    created=0
    for rel in sorted(accepted):
        target=safe_path(root,rel);parent=target.parent;missing=[]
        while not parent.exists():missing.append(parent);parent=parent.parent
        for folder in reversed(missing):folder.mkdir(mode=0o755);os.chmod(str(folder),0o755)
        if rel in updates:
            require(asset_version(target)==replacements[rel],'asset changed before commit '+rel)
            os.replace(str(src/rel),str(target))
        elif not target.exists():os.link(str(src/rel),str(target));created+=1
        elif rel in identical and rel in replacements and rel in versions:
            # Same content needs no backup; acknowledge its newer source mtime
            # only if the target still matches the inventory.
            require(asset_version(target)==replacements[rel],'asset changed before acknowledge '+rel)
            os.utime(str(target),ns=(versions[rel][1],versions[rel][1]))
    if tracks:
        require(track_catalog(root)[0]==raw,'track catalog changed')
        if raw:
            b=Path.home()/('evu_live_tracks_'+p['token']+'.json')
            with os.fdopen(os.open(str(b),os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'wb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
        obj['datasets']+=list(tracks.values());obj['datasets'].sort(key=lambda r:(r.get('init_time') or '',r['source_id']),reverse=True)
        path=root/'low_tracks'/'catalog.json';atomic_bytes(path,json_bytes(obj),path.stat().st_mode&0o777 if path.exists() else 0o644)
    return {'SUCCESS':True,'new_assets':created,'updated_assets':len(updates),'unchanged_assets':len(identical),'new_track_entries':len(tracks),'held_assets':len(holds),'asset_holds':holds}

def inventory(root):
    out={}
    for cat in CAT_NAMES:
        raw,obj=read_catalog(root,cat); out[cat]=obj['datasets']
    existing=[p.name for p in root.glob('*.zarr')]+['analysis/'+p.name for p in (root/'analysis').glob('*.zarr')]
    assets=[];asset_versions={}
    for folder,pattern,schema in ASSET_RULES:
        path=safe_path(root,folder)
        if path.is_dir():
            for x in path.iterdir():
                if not re.fullmatch(pattern,x.name):continue
                rel=folder+'/'+x.name;assets.append(rel)
                if x.is_file() and not x.is_symlink() and recent_asset(rel):
                    try:asset_versions[rel]=asset_version(x)
                    except OSError:continue
    try:raw,tracks=track_catalog(root)
    except (OSError,ValueError,RuntimeError,KeyError):tracks={'datasets':[]};track_error=True
    else:track_error=False
    return {'track_error':track_error,'catalogs':out,'existing':existing,'free_bytes':free_bytes(root),'assets':assets,'asset_versions':asset_versions,'tracks':[r['source_id'] for r in tracks['datasets']], 'track_files':[x.stem for x in (root/'low_tracks').glob('*.json')]}

def commit(root,p):
    cat=p['catalog']; e=p['entry']; rel=e['path']; stage=stage_path(root,p['token']); archive=stage/'payload.tar'
    require(stage.is_dir() and not archive.is_symlink() and archive.is_file(),'missing stage')
    check_space(root,archive.stat().st_size)
    raw,obj=read_catalog(root,cat); old=next((x for x in obj['datasets'] if x['path']==rel),None)
    require(old==p['old'],'catalog entry changed during transfer')
    if cat=='catalog_profiles.json':require(PROFILE.fullmatch(rel),'invalid profile path')
    elif cat=='catalog_analysis.json':
        require(ANALYSIS.fullmatch(rel) and old is None,'analysis updates held')
        require(sha256_file(archive)==p.get('archive_sha256'),'analysis archive checksum mismatch')
    else:require(identity(rel)[1]==cat,'forecast catalog mismatch')
    dest=safe_path(root,rel); require(dest.exists()==(old is not None),'unowned or missing remote store; hold')
    src=stage/Path(rel).name; src.mkdir(mode=0o700)
    # No links, traversal, extra members, or executable payloads accepted.
    with tarfile.open(str(archive),'r') as tar:
        seen=set()
        for member in tar:
            require(member.isfile() and member.name in p['files'] and member.name not in seen and member.size==p['files'][member.name] and member.size>0,'invalid archive member')
            seen.add(member.name); target=safe_path(src,member.name);target.parent.mkdir(parents=True,exist_ok=True)
            with tar.extractfile(member) as inp,target.open('xb') as out:shutil.copyfileobj(inp,out,1024*1024)
            os.chmod(str(target),0o644)
        require(seen==set(p['files']),'archive member inventory mismatch')
    if cat=='catalog_profiles.json':summary=validate_profile(src,e); merged=merge_profile(old,e)
    elif cat=='catalog_analysis.json':summary=validate_analysis(src,e); merged=e
    else:
        ready,summary=validate(src,e,p['files']); require(ready==e,'forecast snapshot not fully validated');merged=forecast_delta(old,e)
    processed='processed/0' if (src/'processed'/'0').is_file() else None
    if processed:
        bits=zlib.decompress((src/processed).read_bytes()); selected=set(h for v in e['variables'] for h in v['available_hours'])
        prior=zlib.decompress(file_at(dest,processed).read_bytes()) if old else bytes(len(bits))
        require(len(prior)==len(bits) and all(x in (0,1) for x in prior+bits),'invalid processed flags')
        require(all(bits[h]==1 for h in selected),'forecast incomplete')
        flags=bytes(1 if prior[i] or i in selected else 0 for i in range(len(bits)))
    # Check EVERY existing file that would be touched before modifying anything.
    # Historical metadata/chunks are immutable; identical orphan chunks from
    # interrupted commits may be reused. Never infer ownership from a filename.
    if old is not None:
        require(dest.is_dir(),'existing store not a directory')
        for relfile in p['files']:
            target=safe_path(dest,relfile)
            if target.exists() and relfile!=processed:
                require(target.is_file() and same_file(src/relfile,target),'existing file differs: '+relfile)
            elif not target.exists() and relfile in ('.zgroup','.zattrs','forecast_hour/.zarray','forecast_hour/0','valid_time/.zarray','valid_time/0'):
                raise RuntimeError('existing store metadata missing: '+relfile)
        if processed:require((dest/processed).is_file(),'existing completion flags absent')
    require(read_catalog(root,cat)[0]==raw,'catalog changed before commit')
    # Back up the old catalog privately before any visible changes.
    if raw:
        b=Path.home()/('evu_live_'+cat[:-5]+'_'+p['token']+'.json')
        with os.fdopen(os.open(str(b),os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'wb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
    if old is None:
        if processed:atomic_bytes(src/processed,zlib.compress(flags))
        for folder in [src]+[x for x in src.rglob('*') if x.is_dir()]:os.chmod(str(folder),0o755)
        if not dest.parent.exists():
            dest.parent.mkdir(parents=True,exist_ok=True);os.chmod(str(dest.parent),0o755)
        require(not dest.exists(),'new destination appeared');os.rename(str(src),str(dest))
    else:
        for relfile in p['files']:
            if relfile==processed:continue
            target=safe_path(dest,relfile)
            if target.exists():continue
            if not target.parent.exists():
                target.parent.mkdir(parents=True,exist_ok=True);os.chmod(str(target.parent),0o755)
            os.link(str(src/relfile),str(target)) # atomic, fails if target exists
        if processed:atomic_bytes(dest/processed,zlib.compress(flags))
    require(read_catalog(root,cat)[0]==raw,'catalog changed after data installation; preserve data')
    obj['datasets']=[merged if x['path']==rel else x for x in obj['datasets']]
    if old is None:obj['datasets'].append(merged)
    obj['datasets'].sort(key=lambda x:(x.get('init_time',''),x['path']),reverse=True)
    obj['generated_utc']=datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    if cat=='catalog_analysis.json':obj['updated_at']=obj['generated_utc']
    target=root/cat;atomic_bytes(target,json_bytes(obj),target.stat().st_mode&0o777 if target.exists() else 0o644)
    return dict(summary,SUCCESS=True,path=rel,kind='APPEND' if old else 'NEW',entries=len(obj['datasets']))

def main():
    root=Path(sys.argv[1]); mode=sys.argv[2];p=json.load(sys.stdin)
    require(root.is_dir() and root.name=='data' and not root.is_symlink(),'invalid root')
    if mode=='inventory': print(json.dumps(inventory(root)));return
    if mode=='check':print(json.dumps({'free_bytes':free_bytes(root),'python':sys.version.split()[0]}));return
    stage=stage_path(root,p['token'])
    if mode=='stage':
        check_space(root,2*p['size']);stage.mkdir(mode=0o700);print(json.dumps({'stage':str(stage)}));return
    if mode=='cleanup':
        # Only our UUID-scoped private staging directory, never live data.
        if stage.is_dir() and not stage.is_symlink():shutil.rmtree(str(stage))
        print('{}');return
    require(mode in ('commit','assets'),'invalid mode')
    with (root/'.evu_live_catalog.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        print(json.dumps(commit(root,p) if mode=='commit' else commit_assets(root,p)))
if __name__=='__main__':main()
'''

# Shared remote validation functions also available to the local planner.
shared={'__name__':'evu_live_shared'}
exec(REMOTE,shared)
CAT_NAMES=shared['CAT_NAMES']
NO_PROCESSED=shared['NO_PROCESSED']
require=shared['require']


def remote(host,root,mode,p):
    command=' '.join(shlex.quote(x) for x in ['nice','-n','10','python3','-c',REMOTE,str(root),mode])
    try:
        r=subprocess.run(['ssh','-o','BatchMode=yes','-o','ConnectTimeout=20',host,command],input=json.dumps(p),text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=1200)
    except subprocess.TimeoutExpired:
        raise RuntimeError('remote '+mode+' timed out') from None
    if r.returncode:
        lines=[x.strip() for x in r.stderr.splitlines() if x.strip()]
        useful=[x for x in lines if re.match(r'(?:RuntimeError|KeyError|ValueError|OSError|FileNotFoundError|PermissionError|TypeError|MemoryError|AttributeError|zlib.error|struct.error|ssh:)',x)]
        raise RuntimeError('remote '+mode+' exit '+str(r.returncode)+': '+('; '.join(useful[-3:] or lines[-2:]))[:700])
    try:
        last=r.stdout.strip().splitlines()[-1]
        if not last.startswith('{'):last=last[last.index('{'):]
        return json.loads(last)
    except (IndexError,ValueError):raise RuntimeError('remote '+mode+' returned no valid JSON') from None


def delta(cat,e,old):
    if old is None:
        if cat=='catalog_analysis.json':return e
        # Bound bootstrap and append batches by forecast-hour count.
        if cat=='catalog_profiles.json':
            hours=sorted(e['available_hours'])[:2]
            return dict(e,available_hours=hours,variables=[v for v in e['variables'] if v['name'] not in ('omega','z') or set(e.get('optional_available_hours',{}).get(v['name'],[]))&set(hours)],optional_available_hours={k:[h for h in v if h in hours] for k,v in e.get('optional_available_hours',{}).items()},omega_provenance_by_hour={str(h):e.get('omega_provenance_by_hour',{}).get(str(h),{}) for h in hours})
        hours=set(sorted({h for v in e['variables'] for h in v['available_hours']})[:12])
        return dict(e,variables=[dict(v,available_hours=sorted(set(v['available_hours'])&hours)) for v in e['variables'] if set(v['available_hours'])&hours]) if hours else None
    if cat=='catalog_analysis.json':return None # immutable existing analysis pending separate reconciliation
    if cat=='catalog_profiles.json':
        hours=sorted(set(e['available_hours'])-set(old['available_hours']))[:2]
        if not hours:return None
        result=dict(e,available_hours=hours,variables=[v for v in e['variables'] if v['name'] not in ('omega','z') or set(e.get('optional_available_hours',{}).get(v['name'],[]))&set(hours)],optional_available_hours={k:[h for h in v if h in hours] for k,v in e.get('optional_available_hours',{}).items()},omega_provenance_by_hour={str(h):e.get('omega_provenance_by_hour',{}).get(str(h),{}) for h in hours})
        shared['merge_profile'](old,result);return result
    for k in ('path','id','model','domain','init_time','grid'):
        require(old.get(k)==e.get(k),'identity mismatch '+k)
    prev={v['name']:v for v in old['variables']}; fields=[]
    for v in e['variables']:
        o=prev.get(v['name'])
        if o and {k:x for k,x in o.items() if k!='available_hours'}!={k:x for k,x in v.items() if k!='available_hours'}:
            continue # don't reinterpret existing fields under a different metadata definition
        hours=sorted(set(v['available_hours'])-set(o['available_hours'] if o else []))
        if hours:fields.append(dict(v,available_hours=hours))
    hours=set(sorted({h for v in fields for h in v['available_hours']})[:12])
    return dict(e,variables=[dict(v,available_hours=sorted(set(v['available_hours'])&hours)) for v in fields if set(v['available_hours'])&hours]) if fields else None


def plan(output,inv,lane,now):
    # Freshest cycle per family first, then older cycles; bounded historical
    # lane only considers older cycles, never delays initial fresh selection.
    now=now or dt.datetime.now(dt.timezone.utc)
    from ai_reference_retention import cutoff as ai_cutoff, CCPA_PRODUCTS, retain_gfs_v16
    jobs=[]; existing=set(inv['existing']); since='2026-12-01T12:00:00Z'
    ai_since=ai_cutoff(now).strftime('%Y-%m-%dT%H:%M:%SZ')
    gfs_since=(now-dt.timedelta(days=int(os.environ.get('GFS_RETENTION_DAYS','8')))).strftime('%Y-%m-%dT%H:%M:%SZ')
    for cat in CAT_NAMES:
        path=output/cat
        if not path.is_file():continue
        try:
            local=json.loads(path.read_text());require(isinstance(local.get('datasets'),list),'invalid local catalog');prev={e['path']:e for e in inv['catalogs'][cat]}
        except (OSError,ValueError,RuntimeError,KeyError) as ex:
            print('HOLD local catalog',cat,str(ex),flush=True);continue
        groups={}
        for e in local['datasets']:
            # All EAGLE products may legitimately predate the production switch.
            # Keep the exception confined to EAGLE and the configured AI window.
            delayed_eagle = cat in ('catalog_eagle_solo.json','catalog_eagle_member000.json','catalog_eagle_ensemble.json')
            rel=e['path']
            ccpa_reference=cat=='catalog_analysis.json' and e.get('product') in CCPA_PRODUCTS
            gfs_reference=cat=='catalog_gfs_v16.json' and retain_gfs_v16(rel,now)
            entry_since=ai_since if delayed_eagle or ccpa_reference or gfs_reference else since
            if e.get('init_time','')<entry_since and not (delayed_eagle and e.get('is_case') is True):continue
            if gfs_reference and e.get('init_time','')<max(since,gfs_since):
                e=dict(e,variables=[dict(v,available_hours=[0]) for v in e['variables'] if 0 in v['available_hours']])
                if not e['variables']:continue
            if cat=='catalog_analysis.json':
                if not e.get('native_analysis') or not shared['ANALYSIS'].fullmatch(rel):continue
                group=e.get('product','analysis')
            elif cat=='catalog_profiles.json':group=e['model']
            else:group=shared['identity'](rel)[0]
            groups.setdefault(group,[]).append(e)
        for group,entries in groups.items():
            entries.sort(key=lambda e:e['init_time'],reverse=True)
            # Most recent two synoptic cycles, six RAP hours, 8 analysis hours.
            n=8 if cat=='catalog_analysis.json' else 6 if group=='rap_analysis' else 2
            for e in (entries[:n] if lane=='fast' else entries[n:]):
                rel=e['path']; old=prev.get(rel)
                if (rel in existing)!=(old is not None):
                    print('HOLD inconsistent remote inventory',rel,flush=True);continue
                if not (output/rel).is_dir() or (output/rel).is_symlink():continue
                try: d=delta(cat,e,old)
                except (ValueError,RuntimeError,KeyError) as ex:print('HOLD incompatible',rel,str(ex),flush=True);continue
                if d:jobs.append((cat,group,d,old))
    # Keep analysis, map and profile families rotating rather than queueing all
    # large forecasts ahead of a small new analysis or profile.
    groups={}
    for j in jobs:groups.setdefault((j[0],j[1]),[]).append(j)
    for js in groups.values():js.sort(key=lambda j:j[2]['init_time'],reverse=True)
    ordered=[]
    while groups:
        keys=sorted(groups,key=lambda k:groups[k][0][2]['init_time'],reverse=True)
        maps=[k for k in keys if k[0] not in ('catalog_analysis.json','catalog_profiles.json')]
        analyses=[k for k in keys if k[0]=='catalog_analysis.json']
        profiles=[k for k in keys if k[0]=='catalog_profiles.json']
        while maps or analyses or profiles:
            for category in (maps,analyses,profiles):
                if not category:continue
                k=category.pop(0);ordered.append(groups[k].pop(0))
                if not groups[k]:del groups[k]
    return ordered


def file_list(store,cat,e):
    files={'.zgroup','.zattrs'}
    def metadata(field):files.update([field+'/.zarray',field+'/.zattrs'])
    def coord(field):metadata(field);files.add(field+'/0')
    if cat=='catalog_analysis.json':
        # Analysis converter writes the marker after all fields. Include all
        # regular final files, not temporary files or symlinks.
        return {str(p.relative_to(store)) for p in store.rglob('*') if p.is_file() and not p.is_symlink() and not p.name.endswith(('.tmp','.partial','.incoming'))}
    coord('forecast_hour');coord('valid_time')
    if cat=='catalog_profiles.json':
        coord('pressure_hpa')
        for v in e['variables']:
            f=v['name']
            if f in ('sp','t2m','td2m','u10','v10'):metadata(f)
        for h in e['available_hours']:
            files.add('.hours/%03d.json'%h)
            for f in ('t','td','u','v')+(() if e['model']=='refs_mean' else ('q',)):
                metadata(f);files.add(f+'/'+str(h)+'.0.0.0')
            for f,hs in e.get('optional_available_hours',{}).items():
                if h in hs:metadata(f);files.add(f+'/'+str(h)+'.0.0.0')
            for v in e['variables']:
                f=v['name'];p=store/f/(str(h)+'.0.0')
                if p.is_file():metadata(f);files.add(str(p.relative_to(store)))
    else:
        if shared['identity'](e['path'])[0] not in NO_PROCESSED:coord('processed')
        for v in e['variables']:
            f=v['name'];metadata(f);files.update(f+'/'+str(h)+'.0.0' for h in v['available_hours'])
    return files


def stable_tar_add(tar,path,rel,expected):
    """Single read of a live immutable chunk; abort the whole tar on mutation."""
    import stat
    def identity(st):return (st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
    with path.open('rb') as source:
        before=os.fstat(source.fileno());link=path.lstat()
        require(stat.S_ISREG(link.st_mode) and identity(before)==identity(link) and [before.st_size,before.st_mtime_ns]==expected,'concurrent writer changed '+rel)
        info=tarfile.TarInfo(rel);info.size=before.st_size;info.mode=0o644;info.mtime=int(before.st_mtime)
        tar.addfile(info,source)
        require(identity(before)==identity(os.fstat(source.fileno()))==identity(path.lstat()),'concurrent writer changed '+rel)


def slice_entry(cat,e,hours):
    hours=set(hours)
    if cat=='catalog_profiles.json':
        opt={k:[h for h in v if h in hours] for k,v in e.get('optional_available_hours',{}).items()}
        return dict(e,available_hours=sorted(hours),variables=[v for v in e['variables'] if v['name'] not in ('omega','z') or opt.get(v['name'])],optional_available_hours=opt,omega_provenance_by_hour={str(h):e.get('omega_provenance_by_hour',{}).get(str(h),{}) for h in hours})
    return dict(e,variables=[dict(v,available_hours=sorted(set(v['available_hours'])&hours)) for v in e['variables'] if set(v['available_hours'])&hours])


def entry_hours(cat,e):
    return sorted(e['available_hours']) if cat=='catalog_profiles.json' else sorted({h for v in e['variables'] for h in v['available_hours']})


def bounded_entry(store,cat,e,max_bytes=2*1024**3):
    # Bound the time for a single large transfer to monopolize the shared
    # publisher. Never split an individual hour or a native analysis.
    if cat=='catalog_analysis.json':return e
    hours=entry_hours(cat,e)
    if len(hours)<=1:return e
    by_hour={h:0 for h in hours};meta=0
    for rel in file_list(store,cat,e):
        n=(store/rel).stat().st_size
        m=re.search(r'/(\d+)\.0\.0(?:\.0)?$',rel) or re.fullmatch(r'\.hours/(\d+)\.json',rel)
        if m and int(m.group(1)) in by_hour:by_hour[int(m.group(1))]+=n
        else:meta+=n
    selected=[];size=meta
    for h in hours:
        if selected and size+by_hour[h]>max_bytes:break
        selected.append(h);size+=by_hour[h]
    if len(selected)<len(hours):
        print('PUBLISH_BOUND path=%s hours=%d/%d bytes=%d'%(e['path'],len(selected),len(hours),size),flush=True)
        return slice_entry(cat,e,selected)
    return e


def make_tar(store,cat,e,archive):
    from multi_model_to_zarr_wcoss2 import _stage_stable_delta_entry
    files=file_list(store,cat,e); stats={}; identities={}
    for rel in files:
        p=shared['safe_path'](store,rel); st=p.stat();require(st.st_size>0,'empty file '+rel);stats[rel]=[st.st_size,st.st_mtime_ns];identities[rel]=(st.st_dev,st.st_ino,st.st_ctime_ns)
    with tarfile.open(str(archive),'w') as tar:
        for rel in sorted(files):
            if rel=='processed/0':
                # Other hours may complete while we stage. A stable completion
                # snapshot need only cover the selected, validated field-hours.
                for attempt in range(3):
                    st=(store/rel).stat();stats[rel]=[st.st_size,st.st_mtime_ns]
                    if _stage_stable_delta_entry(tar,store/rel,rel,stats[rel]):break
                else:raise RuntimeError('concurrent completion flags; retry next poll')
            else:stable_tar_add(tar,store/rel,rel,stats[rel])
    # Existing chunk/metadata mutations defer the snapshot. Additional
    # completion flags may arrive after the stable processed snapshot: the
    # remote validator only advertises selected hours whose flags were set.
    for rel,expected in stats.items():
        if rel=='processed/0':continue
        st=(store/rel).stat();require([st.st_size,st.st_mtime_ns]==expected and (st.st_dev,st.st_ino,st.st_ctime_ns)==identities[rel],'source changed while staging '+rel)
    return {k:v[0] for k,v in stats.items()}


def transfer(output,work,host,root,job):
    cat,group,e,old=job; token=uuid.uuid4().hex;store=output/e['path']
    e=bounded_entry(store,cat,e)
    if cat=='catalog_profiles.json':
        for h in e['available_hours']:
            stamp=shared['read'](store/'.hours'/('%03d.json'%h))
            require(shared['profile_quality'](e['model'],stamp) in ('complete','partial'),'invalid local profile quality F%03d'%h)
    with tempfile.TemporaryDirectory(prefix='evu-live-',dir=str(work)) as tmp:
        size=sum((store/rel).stat().st_size for rel in file_list(store,cat,e))
        stat=os.statvfs(str(work));require(stat.f_bavail*stat.f_frsize>=size+10*1024**3,'local staging space below 10 GiB reserve')
        archive=Path(tmp)/'payload.tar'
        try:files=make_tar(store,cat,e,archive)
        except (OSError,RuntimeError) as ex:
            if cat=='catalog_analysis.json' or len(entry_hours(cat,e))<=1:raise
            if not isinstance(ex,FileNotFoundError) and 'concurrent' not in str(ex) and 'source changed' not in str(ex):raise
            # Retry one stable leading hour; the first archive was never sent.
            e=slice_entry(cat,e,entry_hours(cat,e)[:1]);archive.unlink(missing_ok=True)
            print('PUBLISH_DEFER concurrent batch; retry first hour '+e['path'],flush=True)
            files=make_tar(store,cat,e,archive)
        p={'token':token,'catalog':cat,'entry':e,'old':old,'files':files,'size':archive.stat().st_size}
        if cat=='catalog_analysis.json':p['archive_sha256']=shared['sha256_file'](archive)
        print('PUBLISH_STAGE path=%s bytes=%d files=%d'%(e['path'],p['size'],len(files)),flush=True)
        stage=remote(host,root,'stage',p)['stage']
        require(stage==str(root).rstrip('/')+'/.evu-live-'+token,'unexpected stage path')
        try:
            subprocess.run(['scp','-p','-o','BatchMode=yes',str(archive),host+':'+stage+'/payload.tar'],check=True,timeout=1800)
            result=remote(host,root,'commit',p);print(json.dumps(result),flush=True)
        finally:
            try:remote(host,root,'cleanup',{'token':token})
            except Exception as ex:print('HOLD private staging cleanup',token,short_error(ex),flush=True)


def asset_plans(base,output,inv):
    known=set(inv.get('assets',[])); versions=inv.get('asset_versions',{}); candidates=[]; updates=[]
    licensed=os.environ.get('EVU_RECOVERY_LICENSED_OBS_PUBLISH')=='1'
    rights={'ptype_observations':'PTYPE_OBS_RIGHTS_CONFIRMED','precip_snow_reports/hourly':'METAR_PRECIP_RIGHTS_CONFIRMED','marine_observations':'MARINE_OBS_RIGHTS_CONFIRMED'}
    for folder,pattern,schema in shared['ASSET_RULES']:
        if folder in rights and not (licensed and os.environ.get(rights[folder])=='1'):continue
        root=Path(os.environ.get('SURFACE_WEATHER_OUTPUT_ROOT',str(base/'surface_weather'))) if folder=='surface_weather' else output/folder
        if not root.is_dir() or root.is_symlink():continue
        for p in root.iterdir():
            rel=folder+'/'+p.name
            if not re.fullmatch(pattern,p.name) or not p.is_file() or p.is_symlink():continue
            st=p.stat()
            marker=base/'recovery_20261202'/'live_asset_retry'/hashlib.sha256((rel+':'+str(st.st_mtime_ns)).encode()).hexdigest()
            if marker.is_file() and time.time()-marker.stat().st_mtime<600:continue
            if time.time()-st.st_mtime>48*3600:continue
            if rel in known:
                if rel in versions and st.st_mtime_ns>versions[rel][1] and shared['recent_asset'](rel):updates.append((st.st_mtime,rel,p))
            else:candidates.append((st.st_mtime,rel,p))
    candidates.sort(reverse=True);updates.sort(reverse=True)
    # Reserve up to ten slots for evolving files, without crowding out new files.
    chosen=candidates[:40-min(10,len(updates))]+updates[:min(10,len(updates))]
    if len(chosen)<40:chosen+=updates[min(10,len(updates)):min(10,len(updates))+40-len(chosen)]
    files={rel:p for _,rel,p in chosen}; tracks={}
    cat=output/'low_tracks'/'catalog.json'
    if not inv.get('track_error') and cat.is_file() and not cat.is_symlink():
        obj=json.loads(cat.read_text());known=set(inv.get('tracks',[]))|set(inv.get('track_files',[]))
        if obj.get('schema')=='omd-low-tracks-catalog-1':
            for e in sorted(obj['datasets'],key=lambda x:x.get('init_time',''),reverse=True):
                sid=e['source_id'];p=output/'low_tracks'/(sid+'.json')
                if (sid in known or not shared['TRACK_ID'].fullmatch(sid) or e.get('algorithm')!='ncep-gfdl-gettrk-v2026.01-midlat' or e.get('init_time','')<'2026-12-01T12:00:00Z' or not p.is_file() or p.is_symlink()):continue
                tracks[sid]=e;files['low_tracks/'+sid+'.json']=p
                if len(tracks)>=4:break
    return files,tracks


def transfer_assets(work,host,root,files,tracks,inventory):
    if not files:return
    from multi_model_to_zarr_wcoss2 import _stage_stable_delta_entry
    token=uuid.uuid4().hex
    with tempfile.TemporaryDirectory(prefix='evu-assets-',dir=str(work)) as tmp:
        archive=Path(tmp)/'payload.tar';sizes={};versions={}
        with tarfile.open(str(archive),'w') as tar:
            for rel,path in files.items():
                st=path.stat();require(_stage_stable_delta_entry(tar,path,rel,[st.st_size,st.st_mtime_ns]),'asset changed '+rel);sizes[rel]=st.st_size;versions[rel]=[st.st_size,st.st_mtime_ns]
        p={'token':token,'files':sizes,'tracks':tracks,'size':archive.stat().st_size,'versions':versions,'replacements':{rel:v for rel,v in inventory.get('asset_versions',{}).items() if rel in sizes}}
        stage=remote(host,root,'stage',p)['stage'];require(stage==str(root).rstrip('/')+'/.evu-live-'+token,'unexpected asset stage')
        try:
            subprocess.run(['scp','-p','-o','BatchMode=yes',str(archive),host+':'+stage+'/payload.tar'],check=True,timeout=300)
            result=remote(host,root,'assets',p);print(json.dumps(result),flush=True)
            retry=work/'live_asset_retry';retry.mkdir(mode=0o700,exist_ok=True)
            for rel in result.get('asset_holds',{}):
                if rel in versions:
                    (retry/hashlib.sha256((rel+':'+str(versions[rel][1])).encode()).hexdigest()).touch()
        finally:
            try:remote(host,root,'cleanup',{'token':token})
            except Exception as ex:print('HOLD private asset staging cleanup',token,short_error(ex),flush=True)

def short_error(ex):
    if isinstance(ex,subprocess.CalledProcessError):return 'subprocess exit %s'%ex.returncode
    if isinstance(ex,subprocess.TimeoutExpired):return 'subprocess timeout'
    return str(ex).replace('\n',' ')[:800]

def main():
    a=argparse.ArgumentParser(description=__doc__);a.add_argument('--version',action='version',version='EVU recovery-safe publisher 1.5.113');a.add_argument('--lane',choices=['fast','backfill'],default='fast');a.add_argument('--check',action='store_true');a.add_argument('--apply',action='store_true');a.add_argument('--limit',type=int,default=4);args=a.parse_args()
    require(1<=args.limit<=24,'invalid limit');require(not(args.check and args.apply),'choose check or apply')
    base=Path(os.environ['EVU_BASE_DIR']).resolve(); output=Path(os.environ.get('OUTPUT_ROOT',str(base/'zarr'))); work=base/'recovery_20261202';host=os.environ['PUBLISH_HOST'];root=os.environ['PUBLISH_DIR']
    require(host=='thultquist@rzdm.ncep.noaa.gov' and root=='/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data','unexpected deployment target')
    require(os.environ.get('NO_PUBLISH')=='1' and os.environ.get('EVU_ASYNC_PUBLISH_ENABLED')=='0','ordinary publication must remain off')
    require(work.is_dir() and output.is_dir(),'missing recovery/output root')
    with (work/'regional_recovery_batch.lock').open('a') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            if args.apply:print('Publisher busy; skip this invocation',flush=True);return
            print('Publisher busy; read-only inventory only',flush=True)
        inv=remote(host,root,'inventory',{});jobs=plan(output,inv,args.lane,dt.datetime.now(dt.timezone.utc));print('lane=%s free_GiB=%d eligible=%d selected=%d'%(args.lane,inv['free_bytes']//1024**3,len(jobs),min(args.limit,len(jobs))),flush=True)
        try:assets,tracks=asset_plans(base,output,inv) if args.lane=='fast' else ({},{})
        except (OSError,ValueError,RuntimeError,KeyError) as ex:
            assets,tracks={},{};print('HOLD ancillary inventory',str(ex),flush=True)
        print('eligible ancillary files=%d official tracks=%d'%(len(assets),len(tracks)),flush=True)
        if not args.apply:
            for cat,g,e,o in jobs[:args.limit]:print('APPEND' if o else 'NEW',cat,e['path'],flush=True)
            print('CHECK PASSED: no remote changes',flush=True);return
        require(os.environ.get('EVU_RECOVERY_PUBLISH_ENABLED')=='1','recovery mode not enabled')
        require(inv['free_bytes']>=500*1024**3,'remote free space below 500 GiB reserve')
        failed=[]
        retry=work/'live_retry';retry.mkdir(mode=0o700,exist_ok=True)
        def cooling(job):
            mark=retry/(hashlib.sha256(job[2]['path'].encode()).hexdigest()+'.retry')
            return mark.is_file() and time.time()-mark.stat().st_mtime<600
        # Guarantee occasional backfill within the existing shared lock. Reserve
        # one attempt in an ordinary fast batch every 15 minutes if work exists.
        # A separate scheduled backfill may also run, but only one store per poll.
        last_backfill=work/'live_backfill_turn'
        due=not last_backfill.exists() or time.time()-last_backfill.stat().st_mtime>=900
        reserved=None
        if args.lane=='fast' and due and args.limit>=2:
            reserved=next((j for j in plan(output,inv,'backfill',None) if not cooling(j)),None)
            if reserved:print('Reserved one bounded backfill turn after fresh jobs',flush=True)
        # Within the fast lane, preserve map/analysis/profile interleaving, but
        # move recently serviced families behind unserviced families. Do not
        # change selection of newest cycles or chronological leads per store.
        if args.lane=='fast':
            recent_dir=work/'live_family_turn';recent_dir.mkdir(mode=0o700,exist_ok=True)
            def group_mark(j):return recent_dir/hashlib.sha256((j[0]+':'+j[1]).encode()).hexdigest()
            def last(j):
                path=group_mark(j);return path.stat().st_mtime if path.exists() else 0
            # Keep existing category pattern; sort within each category by
            # least-recent attempt, then by original plan order (newest first).
            fresh=[j for j in jobs if not cooling(j)]
            def kind(j):return j[0] if j[0] in ('catalog_analysis.json','catalog_profiles.json') else 'map'
            buckets={k:sorted([j for j in fresh if kind(j)==k],key=last) for k in ('map','catalog_analysis.json','catalog_profiles.json')}
            ordered=[];seen=set()
            while any(buckets.values()):
                for k in buckets:
                    if buckets[k]:
                        # Give other families a turn before a second cycle of the same family.
                        idx=next((i for i,j in enumerate(buckets[k]) if (j[0],j[1]) not in seen),0)
                        j=buckets[k].pop(idx);ordered.append(j);seen.add((j[0],j[1]))
            jobs=ordered if reserved is None else ordered[:args.limit-1]+[reserved]
        if assets:
            try:transfer_assets(work,host,root,assets,tracks,inv)
            except Exception as ex:failed.append('ancillary');print('HOLD ancillary',short_error(ex),flush=True)
        attempted=0
        for job in jobs:
            if attempted>=args.limit:break
            mark=retry/(hashlib.sha256(job[2]['path'].encode()).hexdigest()+'.retry')
            if mark.is_file() and time.time()-mark.stat().st_mtime<600:continue
            attempted+=1
            if args.lane=='backfill' or job is reserved:
                last_backfill.touch()
            if args.lane=='fast' and job is not reserved:group_mark(job).touch()
            started=time.monotonic()
            try:
                transfer(output,work,host,root,job)
                if mark.exists():mark.unlink()
            except Exception as ex:
                mark.write_text(job[2]['path']+'\n');failed.append(job[2]['path']);print('HOLD',job[2]['path'],short_error(ex),flush=True)
            finally:print('PUBLISH_TIMING path=%s seconds=%.2f'%(job[2]['path'],time.monotonic()-started),flush=True)
        print('DONE attempted=%d held=%d'%(attempted,len(failed)),flush=True)
        if failed:sys.exit(1)
if __name__=='__main__':main()
