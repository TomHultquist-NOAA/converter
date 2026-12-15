#!/usr/bin/env python3
"""RZDM-only retained-data sweep worker. Invoked over SSH by the WCOSS2 driver.

Python 3.6 compatible; reads a validated base64 JSON policy from argv. Does not
look at, alter, or need access to WCOSS2 local Zarr or the Viewer application.
"""
import base64
import collections
import datetime as dt
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile

UTC = dt.timezone.utc
REGIONAL = ('rrfs','refs_mean','refs_m001','refs_m002','refs_m003','refs_m004','refs_m005','hrrr')
GFS = ('gfs_v16','gfs_v17')
CCPA = ('ccpa_1h','ccpa_3h','ccpa_6h','gfs_ccpa_1h','gfs_ccpa_3h','gfs_ccpa_6h')
AI = ('aigfs','aigefs_mean','hgefs_mean','gefs_mean','gefs_mean_p25','eagle_solo','eagle_member000','eagle_ensemble')
NBM = ('nbm','ndfd')
REFS_ENSEMBLE = ('refs_prob','refs_spread')
NBM_ENSEMBLE = ('nbm_prob','nbm_spread')
DIFFS = ('gfs_diff_v17_v16','gfs_diff_v16_analysis','gfs_diff_v17_analysis')
ALL_MODELS = REGIONAL + REFS_ENSEMBLE + GFS + AI + NBM + NBM_ENSEMBLE + DIFFS
MODEL_RE = re.compile(r'^('+'|'.join(ALL_MODELS)+r')_(\d{8})_(\d{2})00\.zarr$')
PROFILE_RE = re.compile(r'^sounding_('+'|'.join(REGIONAL+GFS+('rap_analysis',))+r')_(\d{8})_(\d{2})00\.zarr$')
HOUR_JSON_RE = re.compile(r'^(\d{10})\.json$')
DAY_JSON_RE = re.compile(r'^(\d{8})\.json$')
SPC_RE = re.compile(r'^(\d{6})\.json$')
CATALOG_RE = re.compile(r'^catalog(?:_(?:rrfs|refs_mean|refs_m00[1-5]|hrrr|gfs_v16|gfs_v17|aigfs|aigefs_mean|hgefs_mean|gefs_mean|gefs_mean_p25|eagle_solo|eagle_member000|eagle_ensemble|nbm|ndfd|refs_prob|refs_spread|nbm_prob|nbm_spread|analysis|aligned_analysis|profiles))?\.json$')


def parse_hour(d, h):
    try:
        return dt.datetime.strptime(d+h,'%Y%m%d%H').replace(tzinfo=UTC)
    except ValueError:
        return None


def parse_valid(hour):
    return parse_hour(hour[:8],hour[8:])


def parse_config(encoded):
    raw=base64.b64decode(encoded.encode('ascii'),validate=True)
    if len(raw)>250000:raise ValueError('Oversized retention policy')
    cfg=json.loads(raw.decode('utf-8'))
    if not isinstance(cfg,dict) or set(cfg)!=set(('retention','protected_models','protected_analysis','analysis_products','apply','max_removals','detail_limit')):
        raise ValueError('Unexpected retention policy keys')
    expected=('regional','gfs','ai','nbm','observations')
    ret=cfg['retention']
    if not isinstance(ret,dict) or set(ret)!=set(expected) or any(type(ret[x]) is not int or not 1<=ret[x]<=366 for x in expected):
        raise ValueError('Invalid retention days')
    if type(cfg['apply']) is not bool or type(cfg['max_removals']) is not int or not 1<=cfg['max_removals']<=500:
        raise ValueError('Invalid mode or bounded deletion limit')
    if type(cfg['detail_limit']) is not int or not 0<=cfg['detail_limit']<=100:
        raise ValueError('Invalid preview limit')
    prot=cfg['protected_models']
    if not isinstance(prot,list) or len(prot)!=len(set(prot)):
        raise ValueError('Invalid model protection list')
    for name in prot:
        if not isinstance(name,str) or not MODEL_RE.fullmatch(name) or name.startswith('gfs_diff_'):
            raise ValueError('Invalid protected model store')
    products=cfg['analysis_products']
    if not isinstance(products,list) or not products or len(products)!=len(set(products)) or any(not isinstance(p,str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,48}',p) for p in products):
        raise ValueError('Invalid analysis product definitions')
    rules=cfg['protected_analysis']
    if not isinstance(rules,list):raise ValueError('Invalid analysis protection list')
    for rule in rules:
        if not isinstance(rule,list) or len(rule)!=3:raise ValueError('Invalid analysis protection rule')
        a,b,prods=rule
        if not isinstance(a,str) or not isinstance(b,str) or not re.fullmatch(r'\d{10}',a) or not re.fullmatch(r'\d{10}',b) or parse_valid(a) is None or parse_valid(b) is None or a>b:
            raise ValueError('Invalid analysis protection hours')
        if not isinstance(prods,list) or not prods or any(p not in products for p in prods):
            raise ValueError('Invalid analysis protection products')
    return cfg


def run(root, cfg, now=None, output=print):
    root=Path(root)
    # Never allow the worker to run in HOME, user dirs, or an arbitrary 'data'.
    if not root.is_absolute() or root.name!='data' or root.parent.name!='dynamic_viewer' or '..' in root.parts or root.is_symlink() or not root.is_dir():
        raise ValueError('Unsafe RZDM viewer data root')
    now=now or dt.datetime.now(UTC)
    limits={name:now-dt.timedelta(days=days) for name,days in cfg['retention'].items()}
    protected=set(cfg['protected_models'])
    rules=cfg['protected_analysis']
    products=cfg['analysis_products']
    analysis_re=re.compile(r'^analysis_('+'|'.join(re.escape(p) for p in products)+r')_(\d{10})\.zarr$')

    def protects(product,hour):
        return any(start<=hour<=end and product in names for start,end,names in rules)
    def protects_obs_range(begin,end):
        # Half-open valid-time interval. Keep daily windows that overlap a saved case.
        return any(begin <= b and end > a for a,b,_ in rules)
    def scan_store(rel):
        name=rel.name
        if len(rel.parts)==1:
            m=MODEL_RE.fullmatch(name)
            if m:
                model,date,hour=m.groups()
                # Older 00/06/12/18 NBM/NDFD legacy stores are also eligible
                # for expiry, but an arbitrary hour is never a model cycle.
                if hour not in (('01','07','13','19','00','06','12','18') if model in NBM+NBM_ENSEMBLE else ('00','06','12','18')):
                    return None
                instant=parse_hour(date,hour)
                family='regional' if model in REGIONAL+REFS_ENSEMBLE else 'gfs' if model in GFS+DIFFS else 'ai' if model in AI else 'nbm'
                saved=(name in protected
                       or (model in DIFFS and any(g+'_'+date+'_'+hour+'00.zarr' in protected for g in GFS))
                       or (model in REFS_ENSEMBLE and any(g+'_'+date+'_'+hour+'00.zarr' in protected for g in REGIONAL if g.startswith('refs_')))
                       or (model in NBM_ENSEMBLE and any(g+'_'+date+'_'+hour+'00.zarr' in protected for g in NBM)))
                if instant and instant < (min(limits['gfs'],limits['ai']) if model=='gfs_v16' else limits[family]):return (instant,family,saved)
                return None
            m=PROFILE_RE.fullmatch(name)
            if m:
                model,date,hour=m.groups()
                if model!='rap_analysis' and hour not in ('00','06','12','18'):return None
                instant=parse_hour(date,hour)
                family='observations' if model=='rap_analysis' else 'gfs' if model in GFS else 'regional'
                saved=(protects('rap_pressure',date+hour) if model=='rap_analysis' else model+'_'+date+'_'+hour+'00.zarr' in protected)
                if instant and instant < limits[family]:return (instant,'sounding_'+family,saved)
                return None
        if len(rel.parts)==2 and rel.parts[0] in ('analysis','aligned'):
            m=analysis_re.fullmatch(name)
            if m:
                product,hour=m.groups(); instant=parse_valid(hour)
                if instant and instant < (min(limits['observations'],limits['ai']) if product in CCPA else limits['observations']):
                    return (instant,rel.parts[0]+'_analysis',protects(product,hour))
        return None

    def recognized_store(rel):
        """A syntactically valid, supported store regardless of whether expired.

        scan_store() intentionally returns None for current stores, so using it
        to identify unknown names incorrectly flagged all in-retention stores.
        """
        name=rel.name
        if len(rel.parts)==1:
            m=MODEL_RE.fullmatch(name)
            if m:
                model,date,hour=m.groups()
                cycles=('01','07','13','19','00','06','12','18') if model in NBM+NBM_ENSEMBLE else ('00','06','12','18')
                return hour in cycles and parse_hour(date,hour) is not None
            m=PROFILE_RE.fullmatch(name)
            if m:
                model,date,hour=m.groups()
                return (model=='rap_analysis' or hour in ('00','06','12','18')) and parse_hour(date,hour) is not None
        if len(rel.parts)==2 and rel.parts[0] in ('analysis','aligned'):
            m=analysis_re.fullmatch(name)
            return bool(m and parse_valid(m.group(2)) is not None)
        return False

    candidate=[]; protected_count=collections.Counter(); inspected=collections.Counter(); unknown=[]
    def add(rel,instant,category,saved,is_dir):
        inspected[category]+=1
        if saved:protected_count[category]+=1
        else:candidate.append((instant,category,str(rel),is_dir))

    for item in root.iterdir():
        if item.is_symlink():continue
        if item.is_dir() and item.name.endswith('.zarr'):
            result=scan_store(Path(item.name))
            if result:add(Path(item.name),*result,True)
            elif not recognized_store(Path(item.name)) and len(unknown)<20:unknown.append(item.name)
        elif item.is_dir() and item.name not in ('analysis','aligned','ptype_observations','marine_observations','spc_reports','lightning','precip_snow_reports'):
            if len(unknown)<20 and not item.name.startswith('.'):
                unknown.append(item.name)

    for section in ('analysis','aligned'):
        folder=root/section
        if not folder.is_dir() or folder.is_symlink():continue
        for item in folder.iterdir():
            if item.is_symlink() or not item.is_dir():continue
            result=scan_store(Path(section)/item.name)
            if result:add(Path(section)/item.name,*result,True)

    for foldername in ('ptype_observations','marine_observations','lightning'):
        folder=root/foldername
        if not folder.is_dir() or folder.is_symlink():continue
        for item in folder.iterdir():
            if item.is_symlink() or not item.is_file():continue
            m=HOUR_JSON_RE.fullmatch(item.name)
            if not m:continue
            instant=parse_valid(m.group(1))
            if instant and instant<limits['observations']:
                end=(instant+dt.timedelta(hours=1)).strftime('%Y%m%d%H')
                add(Path(foldername)/item.name,instant,foldername,protects_obs_range(m.group(1),end),False)

    folder=root/'spc_reports'
    if folder.is_dir() and not folder.is_symlink():
        for item in folder.iterdir():
            if item.is_symlink() or not item.is_file():continue
            m=SPC_RE.fullmatch(item.name)
            if not m:continue
            try:instant=dt.datetime.strptime(m.group(1),'%y%m%d').replace(hour=12,tzinfo=UTC)
            except ValueError:continue
            end=instant+dt.timedelta(days=1)
            if end<limits['observations']:
                add(Path('spc_reports')/item.name,instant,'spc_reports',protects_obs_range(instant.strftime('%Y%m%d%H'),end.strftime('%Y%m%d%H')),False)

    for sub,regex in (('daily',DAY_JSON_RE),('hourly',HOUR_JSON_RE)):
        if (root/'precip_snow_reports').is_symlink():continue
        folder=root/'precip_snow_reports'/sub
        if not folder.is_dir() or folder.is_symlink():continue
        for item in folder.iterdir():
            if item.is_symlink() or not item.is_file():continue
            m=regex.fullmatch(item.name)
            if not m:continue
            instant=parse_valid(m.group(1)+'00') if sub=='daily' else parse_valid(m.group(1))
            if instant is None:continue
            end=instant+dt.timedelta(days=1 if sub=='daily' else 1/24)
            if end<limits['observations']:
                beginstr=instant.strftime('%Y%m%d%H');endstr=end.strftime('%Y%m%d%H')
                add(Path('precip_snow_reports')/sub/item.name,instant,'precip_snow_'+sub,protects_obs_range(beginstr,endstr),False)

    candidate.sort(key=lambda item:(item[0],item[2]))
    total=len(candidate);selected=candidate[:cfg['max_removals']] if cfg['apply'] else candidate[:cfg['detail_limit']]
    # Preflight *all* recognized catalogs before ANY destructive operation.
    catalogs=[]
    for path in sorted(root.iterdir()):
        if not path.is_file() or path.is_symlink() or not CATALOG_RE.fullmatch(path.name):continue
        try:obj=json.loads(path.read_text(encoding='utf-8'))
        except Exception as exc:raise ValueError('Cannot safely inspect remote catalog '+path.name+': '+str(exc))
        if path.name=='catalog.json' and isinstance(obj,dict) and not isinstance(obj.get('datasets'),list):
            # Legacy viewer master catalog may have a different shape; leave it alone.
            continue
        if not isinstance(obj,dict) or not isinstance(obj.get('datasets'),list):
            raise ValueError('Invalid remote catalog: '+path.name)
        catalogs.append((path,obj))

    # An independent publisher may replace a catalog immediately after a
    # deletion, briefly resurrecting stale entries for files already removed.
    # Detect only recognized, expired, unprotected *missing* stores; never prune
    # current, unknown, or saved-case catalog entries.
    orphan_paths=set()
    missing_current=set()
    missing_protected=set()
    for path,obj in catalogs:
        for entry in obj['datasets']:
            raw=entry.get('path') if isinstance(entry,dict) else None
            if not isinstance(raw,str) or not raw or raw.startswith('/') or '..' in Path(raw).parts:
                continue
            rel=Path(raw)
            if not recognized_store(rel):continue
            if (root/rel).exists() or (root/rel).is_symlink():continue
            match=scan_store(rel)
            if match is None:
                # A current missing store may be mid-publish, so report it
                # without altering catalog visibility.
                missing_current.add(raw)
            elif match[2]:
                # Saved cases must never be pruned automatically, even when
                # manually removed remotely.
                missing_protected.add(raw)
            else:
                orphan_paths.add(raw)

    counts=collections.Counter(e[1] for e in candidate)
    output('RZDM RETENTION '+('APPLY' if cfg['apply'] else 'READ-ONLY PREVIEW')+' UTC '+now.isoformat())
    output('REMOTE ROOT '+str(root))
    output('RETENTION DAYS '+json.dumps(cfg['retention'],sort_keys=True))
    output('AI REFERENCE RETENTION: GFSv16 existing stores (whole-store safeguard), native/aligned CCPA; '+str(cfg['retention']['ai'])+' days minimum')
    output('PROTECTED model stores '+str(len(protected))+' analysis intervals '+str(len(rules)))
    for cat in sorted(counts):
        output('EXPIRED %-24s %5d protected_older=%d'%(cat,counts[cat],protected_count[cat]))
    for cat in sorted(protected_count):
        if cat not in counts:output('EXPIRED %-24s %5d protected_older=%d'%(cat,0,protected_count[cat]))
    output('TOTAL EXPIRED UNPROTECTED %d'%total)
    output('EXPIRED MISSING STORE CATALOG REFERENCES %d'%len(orphan_paths))
    output('CURRENT MISSING STORE CATALOG REFERENCES (report only) %d'%len(missing_current))
    output('PROTECTED MISSING STORE CATALOG REFERENCES (report only) %d'%len(missing_protected))
    if not protected and not rules:
        output('WARNING no protected model stores or analysis ranges in the loaded policy; confirm this is intentional before --apply')
    output('UNRECOGNIZED TOP-LEVEL DIRECTORIES (NEVER DELETED) '+repr(sorted(unknown)))
    for _,category,rel,_ in selected[:cfg['detail_limit']]:
        output(('REMOVE ' if cfg['apply'] else 'WOULD REMOVE ')+category+' '+rel)

    if not cfg['apply']:
        output('No changes made; rerun with --apply for a bounded RZDM-only cleanup.')
        return total,0

    selected_paths=set(c[2] for c in selected)
    # Prune catalog entries for the specific stores about to be removed.
    # Files still present but not selected because of --max-removals are
    # deliberately left cataloged until a later sweep.
    catalog_changes=[]
    for path,obj in catalogs:
        keep=[];pruned=0
        for entry in obj['datasets']:
            raw=entry.get('path') if isinstance(entry,dict) else None
            if isinstance(raw,str) and (raw in selected_paths or raw in orphan_paths):
                pruned+=1
            else:keep.append(entry)
        if pruned:catalog_changes.append((path,obj,keep,pruned))
    for path,obj,keep,pruned in catalog_changes:
        target=dict(obj,datasets=keep)
        fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.retention.',dir=str(root))
        try:
            with os.fdopen(fd,'w') as handle:
                json.dump(target,handle,separators=(',',':'))
                handle.write('\n');handle.flush();os.fsync(handle.fileno())
            os.chmod(tmp,0o644)
            os.replace(tmp,str(path))
        finally:
            if os.path.exists(tmp):os.unlink(tmp)
        output('PRUNED CATALOG '+path.name+' entries='+str(pruned))

    removed=0
    for _,category,rel,is_dir in selected:
        path=root/rel
        if path.is_symlink():
            raise RuntimeError('Refusing symlink removal '+str(path))
        # Revalidate the exact name in the current view before deletion.
        if is_dir:
            if not path.is_dir():continue
            if rel.endswith('.zarr'):
                if scan_store(Path(rel)) is None:
                    raise RuntimeError('Refusing reclassified store '+str(path))
            shutil.rmtree(str(path))
        else:
            if not path.is_file():continue
            path.unlink()
        removed+=1
    remaining=total-len(selected)
    output('RESULT removed=%d remaining=%d protected=%d catalog_updates=%d'%(removed,remaining,sum(protected_count.values()),len(catalog_changes)))
    return total,removed


def main(argv=None):
    argv=sys.argv[1:] if argv is None else argv
    if len(argv)!=2:raise SystemExit('Usage: python3 - <dynamic_viewer/data> <base64-json-policy>')
    cfg=parse_config(argv[1])
    run(argv[0],cfg)


if __name__=='__main__':main()
