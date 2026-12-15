#!/usr/bin/env python3
"""Bounded NBM native-grid probability and ensemble-spread ingestion.

Unlike REFS, NBM probability and spread messages reside alongside other
GRIB records inside the operational core (and sometimes QMD) products.
Only matching native messages are decoded. No percentiles, other accumulation
windows, other grids, or synthetic thresholds are substituted. Designed for
one independent, locked cron lane; operational NBM core is read-only.
"""
import argparse
from array import array
import datetime as dt
import fcntl
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import zlib

import nbm_ndfd_to_zarr as nbm
import multi_model_to_zarr_wcoss2 as regional
import wcoss2_local_sources as local

LOG=logging.getLogger('nbm-probs')
CORE=regional.core
PRODUCTS=('nbm_prob','nbm_spread')
QMD_CYCLES=frozenset(('00','06','12','18'))
CORE_DISPLAY_CYCLES=frozenset(('01','07','13','19'))
PROB_RE=re.compile(r'\bprob\s*(<=|>=|<|>)\s*(-?\d+(?:\.\d+)?)',re.I)
SCALE_RE=re.compile(r'\b(?:ens std dev|ensemble spread|ens spread|std dev)\b',re.I)
# Only numerical, directly published deterministic NBM fields. Derivative
# flags, directions and categories are excluded. Native period-specific
# accumulation messages may be used only with their exact GRIB interval.
ALLOWED=frozenset(k for k,v in nbm.FIELDS.items()
                  if k not in ('crain','csnow','cfrzr','cicep','wdir10','flightcat')
)
ACCUM_PREFIX={'apcp':'APCP','snow':'ASNOW','ice':'FICEAC'}
# Native GRIB2 4.201 PTYPE ranges published by NBM v5 core. The codes stay
# in provenance for exact matching; the weather names are for display only.
PTYPE_EVENT_NAMES={(1,):'Rain', (3,):'Freezing rain',
                   (5,6):'Snow or wet snow', (8,):'Ice pellets (sleet)'}

def _fields_for_record(parts,hour):
    if len(parts)<4:return []
    short=parts[1].strip().upper()
    level=' '.join(parts[2].strip().lower().split())
    tail=':'.join(parts[3:])
    keys=[]
    for key in sorted(ALLOWED):
        s=nbm.FIELDS[key]
        if short not in nbm.ALIASES.get(key,(s[0],)):continue
        expected=s[1].lower()
        if level!=expected and not (key=='gust' and level=='10 m above ground') and not (key=='ceil' and level in ('cloud base','cloud ceiling')):continue
        if key in nbm.ACCUM_INTERVALS and not nbm.record_matches_interval(tail,key,hour):continue
        # Do not assign an accumulation record to generic instantaneous key.
        if key not in nbm.ACCUM_INTERVALS and short in ('APCP','ASNOW','FICEAC'):
            continue
        keys.append(key)
    return keys

def parse_record(row,hour):
    """Native GRIB record -> (field, event metadata), retaining native bounds."""
    parts=row['text'].split(':')
    if len(parts)<4:return None
    keys=_fields_for_record(parts,hour)
    if not keys:return None
    text=':'.join(parts[3:]); prob=PROB_RE.search(text)
    if prob:
        op,threshold=prob.group(1),float(prob.group(2))
        if not math.isfinite(threshold):return None
        if not any(w in text.lower() for w in ('prob','probability')):return None
        second=re.search(r'(<=|>=|<|>)\s*(-?\d+(?:\.\d+)?)',text[prob.end():])
        key=keys[0]
        # Precipitation type is an encoded *category*, never a scalar
        # threshold. NBM publishes probabilities for bounded code ranges.
        # Only accept complete native integer bins (e.g. >=3 <4, >=5 <7).
        # Do not interpret a code as rain/snow/ice without a documented table.
        if key=='ptype':
            if not second or op!='>=' or second.group(1)!='<':return None
            high=float(second.group(2))
            if (not math.isfinite(high) or not threshold.is_integer() or
                not high.is_integer() or threshold<0 or high>256 or
                high<=threshold or high-threshold>32):return None
        duration=int(nbm.ACCUM_INTERVALS.get(key,0))
        nbh='neighborhood probability' in text.lower()
        slug=lambda x:format(x,'.9g').replace('-','m').replace('.','p')
        opkey={'<':'lt','<=':'le','>':'gt','>=':'ge'}
        bound={}
        if second:
            highop,high=second.group(1),float(second.group(2))
            if not math.isfinite(high) or op not in ('>','>=') or highop not in ('<','<=') or high<=threshold:
                return None
            name='prob_%s_%s_%s_%s_%s_%dh_%s'%(key,opkey[op],slug(threshold),
                opkey[highop],slug(high),duration,'neighborhood' if nbh else 'point')
            bound={'operator':'between','threshold_native_lower':threshold,
                   'threshold_native_upper':high,'lower_operator':op,'upper_operator':highop}
        else:
            name='prob_%s_%s_%s_%dh_%s'%(key,opkey[op],slug(threshold),duration,
                'neighborhood' if nbh else 'point')
            bound={'operator':op}
        category_attrs=({'native_category_codes':list(range(int(threshold),int(high))),
                         'native_code_table':'GRIB2 4.201',
                         'native_precipitation_type_label':PTYPE_EVENT_NAMES.get(tuple(range(int(threshold),int(high))),
                            'Unmapped native precipitation-type event'),
                         'verification_supported':False,
                         'verification_reason':'Categorical PTYPE code probabilities lack a directly comparable observational analysis'}
                        if key=='ptype' else {})
        return name,{'name':name,'base_field':key,**bound,**category_attrs,'threshold_native':threshold,
           'threshold_native_units':nbm.FIELDS[key][3], 'accumulation_hours':duration,
           'probability_definition':'neighborhood' if nbh else 'point',
           'neighborhood_probability':nbh,'neighborhood_radius_km':None,
           'source_product':'prob', 'GRIB_shortName':parts[1],
           'GRIB_level':parts[2], 'GRIB_inventory':row['text']}
    if SCALE_RE.search(text) and not ('percentile' in text.lower() or re.search(r'\b\d+(?:\.\d+)?\s*%\s*level',text,re.I)):
        key=keys[0]
        if key=='ptype':return None  # A categorical code has no scalar spread.
        return key,{'name':key,'base_field':key,'units':nbm.FIELDS[key][3],
           'accumulation_hours':nbm.ACCUM_INTERVALS.get(key,0),
           'source_product':'sprd','GRIB_shortName':parts[1],
           'GRIB_level':parts[2], 'GRIB_inventory':row['text']}
    return None

def select_records(rows,hour,product):
    selected={};conflicts=set()
    for row in rows:
        parsed=parse_record(row,hour)
        if parsed is None:continue
        name,meta=parsed
        if meta['source_product']!=('prob' if product=='nbm_prob' else 'sprd'):continue
        if name in conflicts:continue
        if name in selected:
            LOG.warning('Ambiguous duplicate NBM %s F%03d %s; skipping',product,hour,name)
            del selected[name];conflicts.add(name)
        else:selected[name]=(row,meta)
    return selected

def source_path(date,cycle,hour,kind):
    if kind=='core':return local.nbm(date,cycle,hour)
    return local.first_existing('blend', 'blend.'+date,cycle,'qmd',
                                'blend.t%sz.qmd.f%03d.co.grib2'%(cycle,hour))

def source_url(date,cycle,hour,kind,base=nbm.NBM_BASE):
    return '%s/blend.%s/%s/%s/blend.t%sz.%s.f%03d.co.grib2'%(base.rstrip('/'),date,cycle,kind,cycle,kind,hour)

def read_inventory(date,cycle,hour,kind,wgrib,enable_remote=False,base=nbm.NBM_BASE):
    path=source_path(date,cycle,hour,kind)
    if path:
        text,size=local.stable_index(path,wgrib)
        origin=str(path)
    elif enable_remote:
        origin=source_url(date,cycle,hour,kind,base)
        text,_=nbm.http_bytes(origin+'.idx',limit=25_000_000)
        text=text.decode('utf-8','replace')
        size=None
    else:
        raise FileNotFoundError('Missing local NBM %s GRIB F%03d'%(kind,hour))
    rows=nbm.idx_rows(text)
    if not rows:raise ValueError('Empty or malformed index '+origin)
    if rows[-1].get('end') is None:
        if size is None:
            import urllib.request
            req=urllib.request.Request(origin,method='HEAD')
            with urllib.request.urlopen(req,timeout=25) as response:size=int(response.headers['Content-Length'])
        rows[-1]['end']=size-1
    return path or origin,rows

def selected_grib(origin,row,work):
    path=Path(work)/'selected.grib2'
    if isinstance(origin,Path):
        local.selected_ranges(origin,[{'record':{'msg':row['number'],'offset':row['offset'],'end':row['end']}}],path)
    else:
        data,_=nbm.http_bytes(origin,limit=100_000_000,
             range_header='bytes=%d-%d'%(row['offset'],row['end']))
        if len(data)!=row['end']-row['offset']+1 or not data.startswith(b'GRIB'):
            raise IOError('Incomplete NBM byte-range selection')
        path.write_bytes(data)
    return path

def probability_percent(raw,scale):
    vals=array('f');vals.frombytes(raw)
    if sys.byteorder!='little':vals.byteswap()
    finite=[x for x in vals if math.isfinite(x) and abs(x)<1.e9]
    if not finite:raise ValueError('No finite probability samples')
    if min(finite)<-.001:raise ValueError('Negative probability')
    if scale=='auto' and max(finite)<=1.0001:
        raise ValueError('Ambiguous probability scale, explicitly select percent/fraction')
    factor=100 if scale=='fraction' else 1
    if max(finite)*factor>100.0001:raise ValueError('Probability exceeds 100%')
    if factor!=1:
        vals=array('f',(v*factor if math.isfinite(v) and abs(v)<1.e9 else math.nan for v in vals))
    if sys.byteorder!='little':vals.byteswap()
    return vals.tobytes()

def _new_store(output,model,slot,metadata,compression):
    store=Path(output)/('%s_%s_%s00.zarr'%(model,slot.strftime('%Y%m%d'),slot.strftime('%H')))
    nx,ny=metadata['GRIB_Nx'],metadata['GRIB_Ny'];length=nbm.HORIZON+1
    attrs={'model':'NBM Probabilities' if model=='nbm_prob' else 'NBM Spread',
       'model_id':model,'domain':'CONUS','init_time':nbm.iso(slot),
       'source':'NBM native operational core/QMD GRIB2 statistical records',
       'source_acquired_utc':None,'grid_order':'WE:SN', 'regridded':False,
       'native_grid':True,'native_grid_metadata':metadata,
       'dimensions':{'valid_time':length,'y':ny,'x':nx},**metadata}
    store.mkdir(parents=True,exist_ok=True)
    old=store/'.zattrs'
    if old.is_file():
        before=json.loads(old.read_text())
        for field in ('model_id','init_time','native_grid_metadata'):
            if before.get(field)!=attrs[field]:raise ValueError('Native grid or cycle mismatch for '+store.name)
    else:
        CORE.json_write(store/'.zgroup',{'zarr_format':2})
        CORE.json_write(old,attrs)
    for key,dtype,packed,unit in (
        ('forecast_hour','<i2',CORE.pack_int16_le(range(length)),'hours'),
        ('valid_time','<i8',CORE.pack_int64_le(int((slot+dt.timedelta(hours=x)).timestamp()) for x in range(length)),'seconds since 1970-01-01')):
        CORE.ensure_array(store,key,(length,),(length,),dtype,None,{'_ARRAY_DIMENSIONS':['valid_time'],'units':unit},compression)
        if not (store/key/'0').is_file():CORE.write_compressed_chunk(store/key/'0',packed,compression)
    return store

def commit_hour(output,model,slot,hour,name,meta,raw,grid,compression):
    store=_new_store(output,model,slot,grid,compression)
    nx,ny=grid['GRIB_Nx'],grid['GRIB_Ny']
    if len(raw)!=nx*ny*4:raise ValueError('Decoded byte count not matching native grid')
    label=meta.get('native_precipitation_type_label')
    attrs={**meta,'long_name':(('Probability of '+label.lower()) if label else
         'Probability of %s %s %s'%(meta['base_field'],meta['operator'],meta['threshold_native']))
         if model=='nbm_prob' else 'NBM ensemble spread of '+name,
         'units':'%' if model=='nbm_prob' else meta['units'],
         '_ARRAY_DIMENSIONS':['valid_time','y','x'],'spatial_processing':'native NBM grid; no interpolation'}
    CORE.ensure_array(store,name,(nbm.HORIZON+1,ny,nx),(1,ny,nx),'<f4','NaN',attrs,compression)
    CORE.write_compressed_chunk(store/name/('%d.0.0'%hour),raw,compression)
    return store

def derive_dominant_ptype(output,slot,max_new_hours=6):
    """Publish an optional *categorical* most-likely map in nbm_prob.

    Only four co-valid, exact native point-type probability events with the
    operational NBM 4.201 codes qualify. No regridding or new probabilities.
    The original individual probability fields remain available unchanged.
    """
    store=Path(output)/('nbm_prob_%s_%s00.zarr'%(slot.strftime('%Y%m%d'),slot.strftime('%H')))
    if not (store/'.zattrs').is_file():return 0
    groups={}
    for folder in store.iterdir():
        if not folder.is_dir() or not (folder/'.zattrs').is_file():continue
        try:attrs=json.loads((folder/'.zattrs').read_text())
        except (ValueError,OSError):continue
        if (attrs.get('source_product')!='prob' or attrs.get('base_field')!='ptype'
                or attrs.get('neighborhood_probability')):continue
        codes=tuple(attrs.get('native_category_codes') or ())
        if codes not in PTYPE_EVENT_NAMES or attrs.get('operator')!='between':continue
        if attrs.get('lower_operator')!='>=' or attrs.get('upper_operator')!='<':continue
        groups.setdefault(codes,[]).append(folder)
    needed=((1,),(5,6),(3,),(8,))  # rain, snow, freezing rain, sleet
    if not all(len(groups.get(c,()))==1 for c in needed):return 0
    paths=[groups[c][0] for c in needed]
    try:root=json.loads((store/'.zattrs').read_text())
    except (ValueError,OSError):return 0
    nx,ny=root['native_grid_metadata']['GRIB_Nx'],root['native_grid_metadata']['GRIB_Ny']
    n=nx*ny
    chunks=[{int(m.group(1)) for entry in folder.iterdir() if (m:=re.fullmatch(r'(\d+)\.0\.0',entry.name))}
            for folder in paths]
    hours=sorted(set.intersection(*chunks))
    created=0
    try:
        from ptype_probability import dominant_type
        import numpy as np
    except ImportError as exc:
        LOG.warning('NBM dominant PTYPE requires NumPy; deferring optional type derivation: %s',exc)
        return 0
    for hour in hours:
        if created>=max_new_hours:break
        dest=store/'ptype_dominant'/('%d.0.0'%hour)
        if dest.is_file():continue
        try:
            values=[np.frombuffer(zlib.decompress((folder/('%d.0.0'%hour)).read_bytes()),dtype='<f4')
                    for folder in paths]
            if any(x.size!=n for x in values):raise ValueError('Native PTYPE probabilities inconsistent grid size')
            result=dominant_type(*values).astype('<f4')
            attrs={'name':'ptype_dominant','base_field':'ptype','source_product':'ptype_dominant',
                   'derived_from_probability':True,'not_native_probability':True,
                   'native_code_table':'GRIB2 4.201',
                   'long_name':'Dominant precipitation type (highest NBM probability; tied types Mixed)',
                   'units':'category','_ARRAY_DIMENSIONS':['valid_time','y','x'],
                   'verification_supported':False,
                   'verification_reason':'Dominant categorical guidance has no defined probability score',
                   'derived_method':'maximum of four co-valid point probabilities: Rain, Snow/wet snow, Freezing rain, Sleet; equal positive maxima Mixed; zero maxima unknown',
                   'ptype_code_labels':['None','Rain','Snow','Freezing rain','Sleet','Mixed']}
            CORE.ensure_array(store,'ptype_dominant',(nbm.HORIZON+1,ny,nx),(1,ny,nx),'<f4','NaN',attrs,3)
            CORE.write_compressed_chunk(dest,result.tobytes(),3)
            created+=1
        except (OSError,ValueError,zlib.error) as exc:
            LOG.warning('NBM dominant PTYPE F%03d deferred: %s',hour,exc)
    if created:LOG.info('NBM dominant precipitation type derived for %d native valid hours',created)
    return created


def build_catalog(output,model,days,protected_stores=()):
    datasets=[];cutoff=dt.datetime.now(nbm.UTC)-dt.timedelta(days=days)
    for store in sorted(Path(output).glob(model+'_*.zarr'),reverse=True):
        try:
            attrs=json.loads((store/'.zattrs').read_text())
            instant=dt.datetime.strptime(attrs['init_time'],'%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=nbm.UTC)
            if instant<cutoff and store.name not in protected_stores:continue
            vars=[]
            for folder in store.iterdir():
                if not folder.is_dir() or folder.name in ('valid_time','forecast_hour') or not (folder/'.zarray').is_file():continue
                hours=sorted(int(m.group(1)) for part in folder.iterdir() if (m:=re.fullmatch(r'(\d+)\.0\.0',part.name)) and int(m.group(1))<=nbm.NBM_FORECAST_HORIZON)
                if hours:
                    md=json.loads((folder/'.zarray').read_text())
                    vars.append({'name':folder.name,'shape':md['shape'],'chunks':md['chunks'],
                       'dtype':md['dtype'],'compressor':md['compressor'],
                       'attrs':json.loads((folder/'.zattrs').read_text()),'available_hours':hours})
            if vars:
                datasets.append({'id':store.stem,'path':store.name,'model':attrs['model'],
                    'domain':'CONUS','init_time':attrs['init_time'],'model_id':model,
                    'product':'prob' if model=='nbm_prob' else 'sprd',
                    'grid':attrs['native_grid_metadata'],'variables':vars})
        except (OSError,ValueError,KeyError,zlib.error) as exc:
            LOG.warning('Skipping catalog dataset %s: %s',store.name,exc)
    cat=Path(output)/('catalog_'+model+'.json')
    CORE.json_write(cat,{'schema':'rrfs-zarr-viewer-1','generated_utc':dt.datetime.now(nbm.UTC).isoformat(timespec='seconds'),
        'datasets':datasets})
    return cat,datasets

def hour_order(hours,urgent_position=0,tail_position=0,max_hours=6,urgent_max=12):
    """Never starve tail leads behind repeatedly checked F001-F012.

    Reserve at most half of each invocation for early forecast hours and
    rotate BOTH lanes. Extended hours advance concurrently, including when
    early leads are still incomplete or absent.
    """
    early=[x for x in hours if x<=urgent_max]
    tail=[x for x in hours if x>urgent_max]
    rotate=lambda ary,pos:ary[pos%len(ary):]+ary[:pos%len(ary)] if ary else []
    early=rotate(early,urgent_position)
    tail=rotate(tail,tail_position)
    early_budget=min(len(early),max_hours if not tail else max(1,max_hours//3))
    return (early[:early_budget]+tail[:max_hours-early_budget]+
            early[early_budget:]+tail[max_hours-early_budget:])

def parse_nbm_hours(spec):
    """NBM-native lead parser; the shared regional parser hard-stops at F084.

    A retained private `NBM_PROB_HOURS=1-264` is safely truncated at F180
    instead of breaking the independent NBM probability cron lane. Bound
    each expansion before constructing a range to prevent huge allocations.
    """
    hours=set()
    for part in str(spec).split(','):
        part=part.strip()
        m=re.fullmatch(r'(\d+)(?:-(\d+))?',part)
        if not m:raise ValueError('Invalid NBM hour selector: '+part)
        start=int(m.group(1));end=int(m.group(2) or m.group(1))
        if end<start:raise ValueError('Invalid NBM forecast hour range: '+part)
        if start<=nbm.NBM_FORECAST_HORIZON:
            hours.update(range(max(1,start),min(end,nbm.NBM_FORECAST_HORIZON)+1))
    return sorted(hours)

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date',required=True,help='YYYYMMDD')
    p.add_argument('--cycle',required=True,choices=tuple(sorted(QMD_CYCLES|CORE_DISPLAY_CYCLES)))
    p.add_argument('--models',default=','.join(PRODUCTS))
    p.add_argument('--sources',default='core,qmd')
    p.add_argument('--hours',default='1-180')
    p.add_argument('--max-hours',type=int,default=6)
    p.add_argument('--max-fields',type=int,default=96,help='Maximum new native messages decoded per invocation')
    p.add_argument('--compression-level',type=int,default=3)
    p.add_argument('--input-probability-scale',choices=('percent','fraction','auto'),default='percent')
    p.add_argument('--output-root',default='zarr')
    p.add_argument('--work-root',default='work')
    p.add_argument('--wgrib2',default=shutil.which('wgrib2'))
    p.add_argument('--inventory-only',action='store_true')
    p.add_argument('--enable-remote',action='store_true')
    p.add_argument('--retention-days',type=int,default=7)
    p.add_argument('--protected-cycles-file',type=Path)
    p.add_argument('--publish',action='store_true')
    p.add_argument('--publish-host',default=os.environ.get('PUBLISH_HOST',''))
    p.add_argument('--publish-dir',default=os.environ.get('PUBLISH_DIR',''))
    args=p.parse_args(argv)
    if not args.wgrib2:p.error('wgrib2 is required')
    protected_stores=()
    if args.protected_cycles_file:
        from retention_policy import load_policy
        protected_stores=load_policy(args.protected_cycles_file).model_stores
    if not re.fullmatch(r'20\d{6}',args.date):p.error('Invalid date')
    if args.max_hours<=0 or args.max_fields<=0 or not (1<=args.compression_level<=9):p.error('Invalid bounded work settings')
    models=[x.strip() for x in args.models.split(',')]
    kinds=[x.strip() for x in args.sources.split(',')]
    if not models or any(x not in PRODUCTS for x in models):p.error('Invalid models')
    if not kinds or any(x not in ('core','qmd') for x in kinds):p.error('Invalid sources')
    # These are independently initialized operational products.  Never
    # assign records from an unavailable source family to a different run.
    if 'qmd' in kinds and args.cycle not in QMD_CYCLES:
        LOG.info('NBM QMD does not initialize at %sZ; omitting QMD',args.cycle)
        kinds=[kind for kind in kinds if kind!='qmd']
    if 'core' in kinds and args.cycle not in CORE_DISPLAY_CYCLES:
        LOG.info('NBM core display does not initialize at %sZ; omitting core',args.cycle)
        kinds=[kind for kind in kinds if kind!='core']
    if not kinds:p.error('No source family valid for selected cycle')
    if args.publish and (not args.publish_host or not args.publish_dir):p.error('Publish host and dir required')
    slot=dt.datetime.strptime(args.date+args.cycle,'%Y%m%d%H').replace(tzinfo=nbm.UTC)
    try:hours=parse_nbm_hours(args.hours)
    except ValueError as exc:p.error(str(exc))
    if not hours:p.error('No allowed forecast hours (NBM ends at F180)')
    output=Path(args.output_root);work=Path(args.work_root)
    if not args.inventory_only:output.mkdir(parents=True,exist_ok=True);work.mkdir(parents=True,exist_ok=True)
    total=0;spent=0;visited=[]
    cursor=work/('nbm_prob_cursor_%s_%s.json'%(args.date,args.cycle))
    try:
        cursors=json.loads(cursor.read_text());urgent_position=int(cursors.get('urgent_next',0));tail_position=int(cursors.get('tail_next',0))
    except (OSError,ValueError,KeyError,TypeError):urgent_position=tail_position=0
    order=hour_order(hours,urgent_position,tail_position,args.max_hours)
    try:
        for hour in order:
            if len(visited)>=args.max_hours or (spent>=args.max_fields and not args.inventory_only):break
            visited.append(hour)
            selections={}
            for kind in kinds:
                try:src,rows=read_inventory(args.date,args.cycle,hour,kind,args.wgrib2,args.enable_remote)
                except FileNotFoundError:continue
                except Exception as exc:
                    LOG.warning('Inventory %s F%03d unavailable: %s',kind,hour,exc);continue
                for model in models:
                    for name,(record,meta) in select_records(rows,hour,model).items():
                        # Core is authoritative when same native event appears in QMD.
                        selections.setdefault((model,name),(src,record,dict(meta,source_file_family=kind)))
            if args.inventory_only:
                for model in models:
                    relevant=[meta for (m,n),(src,rec,meta) in selections.items() if m==model]
                    print('%s F%03d: %d records (%s)'%(model,hour,len(relevant),', '.join(
                        '%s %s %s'%(meta['base_field'],meta.get('operator',''),meta.get('threshold_native','')) for meta in relevant)))
                total+=len(selections);continue
            with tempfile.TemporaryDirectory(prefix='evu_nbmprob_',dir=str(work)) as temp:
                scratch=Path(temp)
                for (model,name),(src,row,meta) in sorted(selections.items(),key=lambda item:(item[0][0]=='nbm_prob',item[0][1])):
                    store=output/('%s_%s_%s00.zarr'%(model,args.date,args.cycle))
                    if (store/name/('%d.0.0'%hour)).is_file():continue
                    if spent>=args.max_fields:break
                    part=selected_grib(src,row,scratch)
                    raw,metadata=nbm.decode_native_grid(args.wgrib2,part,scratch)
                    # Never combine two native projections or shifted grids.
                    valid=nbm.extract_nbm_valid_time(args.wgrib2,part)
                    if valid!=slot+dt.timedelta(hours=hour):
                        LOG.warning('Withheld NBM F%03d %s due to valid time %s',hour,name,valid);continue
                    if model=='nbm_prob':raw=probability_percent(raw,args.input_probability_scale)
                    commit_hour(output,model,slot,hour,name,meta,raw,metadata,args.compression_level)
                    spent+=1;total+=1
                LOG.info('NBM probability F%03d completed %d new messages, total %d',hour,len(selections),total)
        if not args.inventory_only:
            # Persist independent early/tail cursors: the new-cycle forecast
            # lane cannot be blocked indefinitely by missing early products.
            early=[x for x in hours if x<=12]
            tail=[x for x in hours if x>12]
            early_scanned=[x for x in visited if x<=12]
            tail_scanned=[x for x in visited if x>12]
            if early and early_scanned:urgent_position=(early.index(early_scanned[-1])+1)%len(early)
            if tail and tail_scanned:tail_position=(tail.index(tail_scanned[-1])+1)%len(tail)
            CORE.json_write(cursor,{'urgent_next':urgent_position,'tail_next':tail_position,
                'date':args.date,'cycle':args.cycle})
            # Derive only after all native per-type messages for a lead exist.
            if 'nbm_prob' in models and 'core' in kinds:derive_dominant_ptype(output,slot)
            for model in models:
                # Core (01/07/13/19Z) and QMD (00/06/12/18Z) use distinct
                # conversion locks, but both contribute to ONE model catalog.
                # Hold only a model-specific catalog/publication lock: never
                # block conversion of the newest deterministic NBM cycle.
                lock_path=work/('nbm_probability_catalog_'+model+'.lock')
                with lock_path.open('a+') as lock:
                    fcntl.flock(lock.fileno(),fcntl.LOCK_EX)
                    try:
                        cat,datasets=build_catalog(output,model,args.retention_days,protected_stores)
                        LOG.info('NBM %s catalog: %d cycles',model,len(datasets))
                        if args.publish and datasets:
                            store=output/('%s_%s_%s00.zarr'%(model,args.date,args.cycle))
                            if (store/'.zattrs').is_file():
                                regional.publish_one(store,cat,work/'nbm_prob_publisher',args.publish_host,args.publish_dir)
                    finally:
                        fcntl.flock(lock.fileno(),fcntl.LOCK_UN)
    except Exception:LOG.exception('NBM probabilistic conversion failed');raise
    print('NBM probabilistic products: %d field-hours %s'%(total,'inventoried' if args.inventory_only else 'committed'))
    return 0

def run_locked(argv=None):
    """Share per-cycle writer ownership with manual historical recovery."""
    import argparse as _argparse
    import sys as _sys
    from evu_lane_locks import cycle_lock
    _args = _sys.argv[1:] if argv is None else list(argv)
    _p = _argparse.ArgumentParser(add_help=False)
    _p.add_argument('--date')
    _p.add_argument('--cycle')
    _p.add_argument('--output-root', default='zarr')
    _options, _ = _p.parse_known_args(_args)
    if _options.date and _options.cycle:
        with cycle_lock(_options.output_root, 'nbm_prob', _options.date, _options.cycle):
            return main(argv)
    return main(argv)


if __name__=='__main__':
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    sys.exit(run_locked())
