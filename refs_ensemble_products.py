#!/usr/bin/env python3
"""Incremental REFS prob/sprd ingestion, native grid, exact GRIB event metadata.

Optional, independent lane: it does not compete for the RRFS/REFS mean worker
pool and never takes the regional converter's broad cycle lock. Source files are
read-only. The publisher is invoked separately, after successful local commit.

This converter deliberately does not create probabilistic fields absent from
native REFS GRIB inventory or conflate neighborhood with point probabilities.
"""
import argparse
from array import array
import datetime as dt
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

import multi_model_to_zarr_wcoss2 as regional
import wcoss2_local_sources as local

core = regional.core
SUPPORTED={
 'refc':('REFC','entire atmosphere'),
 'refd1km':('REFD','1000 m above ground'),
 't2m':('TMP','2 m above ground'),
 'dpt2m':('DPT','2 m above ground'),
 'vis':('VIS','surface'),
 'apcp':('APCP','surface'),
 'asnow':('ASNOW','surface'),
 'wspd10':('WIND','10 m above ground'),
 'wspd250':('WIND','250 mb'),
 'wspd850':('WIND','850 mb'),
 'mxuphl':('MXUPHL','5000-2000 m above ground'),
 'mlcape':('CAPE','180-0 mb above ground'),
 'mucape':('CAPE','90-0 mb above ground'),
 'sbcape':('CAPE','surface'),
 'ltng':('LTNG','entire atmosphere'),
 'srh03':('HLCY','3000-0 m above ground'),
 # Native REFS probability GRIB publishes one event for each 0/1 precip
 # flag. They are not generic PTYPE integer categories and must be labeled
 # by the source's actual categorical GRIB parameter.
 'crain':('CRAIN','surface'),
 'csnow':('CSNOW','surface'),
 'cfrzr':('CFRZR','surface'),
 'cicep':('CICEP','surface'),
 # REFS encodes ceiling probabilities AND spread as HGT at 'cloud ceiling'
 # (not CEIL, which NBM uses). Keep the semantic viewer field 'ceil'.
 # Match the existing RRFS/REFS shaded/contour variables exactly.  Extra
 # upstream GRIB levels (550-mb WIND, 80-m WIND, aviation CAT, etc.) are not
 # silently imported into a different displayed field.
 'refd4km':('REFD','4000 m above ground'),
 'prate':('PRATE','surface'),
 'rh2m':('RH','2 m above ground'),
 'gust':('GUST','surface'),
 'ceil':('HGT','cloud ceiling'),
 'srh01':('HLCY','1000-0 m above ground'),
 't250':('TMP','250 mb'),
 't300':('TMP','300 mb'),
 't500':('TMP','500 mb'),
 't700':('TMP','700 mb'),
 't850':('TMP','850 mb'),
 't925':('TMP','925 mb'),
 'td500':('DPT','500 mb'),
 'td700':('DPT','700 mb'),
 'td850':('DPT','850 mb'),
 'td925':('DPT','925 mb'),
 'q500':('SPFH','500 mb'),
 'q700':('SPFH','700 mb'),
 'q850':('SPFH','850 mb'),
 'q925':('SPFH','925 mb'),
 'h250':('HGT','250 mb'),
 'h300':('HGT','300 mb'),
 'h500':('HGT','500 mb'),
 'h700':('HGT','700 mb'),
 'h850':('HGT','850 mb'),
 'h925':('HGT','925 mb'),
 'wspd300':('WIND','300 mb'),
}
# Restrict to native mean-supported fields; not every REFS probabilistic
# product (e.g. icing, aviation CAT, or ensemble-only REFD) has a mean match.
SUPPORTED_MEAN={key for key in SUPPORTED if key in regional.FIELDS}
if 'u850' in regional.FIELDS and 'v850' in regional.FIELDS:SUPPORTED_MEAN.add('wspd850')
# WSPD300 is a native probability/spread counterpart to the viewer's
# 300-hPa shaded wind, which is derived from native 300-hPa U/V in the mean.
if 'u300' not in regional.FIELDS or 'v300' not in regional.FIELDS:
    SUPPORTED_MEAN.discard('wspd300')
NATIVE_UNITS={'wspd850':'m s-1','wspd300':'m s-1'}
# The ordinary REFS mean may have PMM reflectivity and precipitation; these
# represent the same physical event but not a probability. No mean verification
# statistics are computed in the new viewer set.
PRODUCTS={'refs_prob':'prob','refs_spread':'sprd'}
PROB_RE=re.compile(r'\bprob\s*(>=|<=|>|<)\s*(-?\d+(?:\.\d+)?)(?:\s*(>=|<=|>|<)\s*(-?\d+(?:\.\d+)?))?',re.I)
PERIOD_RE=re.compile(r'(\d+)\s*-\s*(\d+)\s*(?:hour|hr)\s+acc?',re.I)
SPREAD_RE=re.compile(r'\b(?:ens(?:emble)?\s+(?:spread|std\s+dev)|std\s+dev)\b',re.I)
PTYPE_FLAG_FIELDS=frozenset(('crain','csnow','cfrzr','cicep'))

def accumulation_field(field,period):
    """An exact native accumulation window, never a running total alias.

    An event over F009-F012 is a three-hour event ending F012; naming it
    'apcp' would invite verification against a 12-hour running accumulation.
    Other durations are retained with their actual native length, even if
    no independent matching analysis is available for scoring.
    """
    if field=='apcp':return 'apcp%dh'%period
    if field=='asnow':return 'snow%dh'%period
    return field

HOUR_RE=re.compile(r'\b(\d+)\s+hour\s+fcst',re.I)


def event_key(field,operator,threshold,period=0,neighborhood=False,upper_operator=None,upper=None):
    # Preserve both bounds of a native interval event.  Do not turn a band
    # probability into a one-sided exceedance by discarding the upper bound.
    op={'<':'lt','>':'gt','<=':'le','>=':'ge'}
    val=lambda x:format(float(x),'.9g').replace('-','m').replace('.','p')
    suffix=(op[operator]+'_'+val(threshold))
    if upper_operator is not None:suffix+='_'+op[upper_operator]+'_'+val(upper)
    return 'prob_%s_%s_%dh_%s' % (field,suffix,int(period),'neighborhood' if neighborhood else 'point')


def parse_event(row,fhr):
    """Return a native REFS probabilistic exceedance event, or None.

    GRIB two-bound categorical probabilities are not treated as simple
    exceedances. No derived probabilities are manufactured.
    """
    text=row['text'];match=PROB_RE.search(text)
    if not match:return None
    operator,threshold=match.group(1),float(match.group(2))
    if not math.isfinite(threshold):return None
    upper_operator=match.group(3)
    upper=float(match.group(4)) if upper_operator else None
    # The native REFS yes/no PTYPE flags are currently encoded in wgrib2
    # as `prob >=1 <0`; the invalid upper 0 is a GRIB missing-bound
    # placeholder, NOT a real interval [1,0). This exception is restricted
    # to the four documented yes/no source fields, checked below.
    native_missing_upper=upper_operator=='<' and upper==0 and operator=='>=' and threshold==1
    if upper_operator and not native_missing_upper and (operator not in ('>','>=') or upper_operator not in ('<','<=')
       or not math.isfinite(upper) or upper<=threshold):return None
    short=row['short_name'].split()[0].upper()
    tokens=[x.strip().lower() for x in text.split(':')]
    for field,(code,level) in SUPPORTED.items():
        if (field not in SUPPORTED_MEAN and field!='ltng') or short!=code:continue
        # Match a complete GRIB short-name/level pair rather than looking for
        # a level substring anywhere in the probability record.
        if not any(tokens[i]==code.lower() and tokens[i+1]==level.lower()
                   for i in range(len(tokens)-1)):continue
        # Exact pressure levels and interval semantics only.  REFS single-hour
        # probability of a 1h accumulation is not a running-total forecast.
        if field in ('apcp','asnow'):
            m=PERIOD_RE.search(text)
            if not m or int(m.group(2))!=fhr:continue
            period=int(m.group(2))-int(m.group(1))
            if period<=0:continue
        else:period=0
        # Reject malformed reversed scalar ranges; permit the specifically
        # documented upstream `>=1 <0` missing upper only for binary flags.
        if native_missing_upper and field not in PTYPE_FLAG_FIELDS:continue
        if field in PTYPE_FLAG_FIELDS:
            if operator not in ('>','>=') or threshold not in (0,1):continue
            if upper_operator and not native_missing_upper and (upper_operator!='<' or upper!=2):continue
        display_field=accumulation_field(field,period) if field in ('apcp','asnow') else field
        neighborhood='neighborhood probability' in text.lower()
        # Preserve GRIB inventory verbatim. The raw missing upper limit is
        # recorded in provenance, but must not become an impossible event.
        effective_upper=None if native_missing_upper else upper
        effective_upper_operator=None if native_missing_upper else upper_operator
        key=event_key(display_field,operator,threshold,period,neighborhood,effective_upper_operator,effective_upper)
        bounds=({'operator':'between','threshold_native_lower':threshold,
                 'threshold_native_upper':effective_upper,'lower_operator':operator,
                 'upper_operator':effective_upper_operator} if effective_upper_operator else {'operator':operator})
        return {'name':key,'base_field':display_field,'native_base_field':field,
            **bounds,**({'verification_supported':False,
                 'verification_reason':'No compatible native lightning verifying analysis is currently ingested'}
                 if field=='ltng' else {}),**({'categorical_event':'presence',
                 'native_binary_flag':True,'verification_supported':False,
                 'verification_reason':'Native binary precipitation-type event requires an independent categorical verifying analysis',
                 'GRIB_missing_upper_bound':0 if native_missing_upper else None}
                 if field in PTYPE_FLAG_FIELDS else {}),
            'threshold_native':threshold,'threshold_native_units':
             (NATIVE_UNITS.get(field) or regional.FIELDS[field]['units']),
            'accumulation_hours':period,
            'neighborhood_probability':neighborhood,
            'probability_definition':'neighborhood' if neighborhood else 'point',
            'neighborhood_radius_km':None,  # Not supplied by the short GRIB inventory
            'GRIB_shortName':code,'GRIB_level':level,'GRIB_inventory':text,
            'source_product':'prob'}
    return None


def select_events(rows,hour):
    selected={};conflicts=set()
    for row in rows:
        event=parse_event(row,hour)
        if event is None:continue
        key=event['name']
        if key in conflicts:continue
        if key in selected:
            logging.warning('Duplicate REFS event %s F%03d: withheld',key,hour)
            del selected[key]
            conflicts.add(key)
        else:selected[key]=(row,event)
    return selected


def select_spread(rows,hour):
    """Retain every distinct native accumulation interval (not just first).

    One field may have a 1h, 3h and 6h native spread message at a lead.
    Use the exact GRIB level, duration and valid hour; reject duplicates
    rather than arbitrarily selecting a different interval or estimator.
    """
    selected={};conflicts=set()
    for row in rows:
        if not SPREAD_RE.search(row['text']):continue
        short=row['short_name'].split()[0].upper()
        level_token=row['text'].split(':')[4].strip().lower() if len(row['text'].split(':'))>4 else ''
        for field,(code,level) in SUPPORTED.items():
            if field in PTYPE_FLAG_FIELDS or field not in SUPPORTED_MEAN or short!=code or level_token!=level.lower():continue
            if field in ('apcp','asnow'):
                match=PERIOD_RE.search(row['text'])
                if not match or int(match.group(2))!=hour:continue
                period=int(match.group(2))-int(match.group(1))
                if period<=0:continue
                name=accumulation_field(field,period)
            else:
                period=0;name=field
            if name in conflicts:continue
            if name in selected:
                logging.warning('Duplicate REFS spread %s F%03d: withheld',name,hour)
                del selected[name];conflicts.add(name)
                continue
            selected[name]=(row,{'name':name,'base_field':name,
                'native_base_field':field,'source_product':'sprd',
                'GRIB_shortName':code,'GRIB_level':level,
                'GRIB_inventory':row['text'],
                'units':(NATIVE_UNITS.get(field) or regional.FIELDS[field]['units']),
                'accumulation_hours':period})
    return selected


def source(model,date,cycle,hour):
    product=PRODUCTS[model]
    path=local.regional(model,date,cycle,hour,product)
    if path:return str(path),None,True
    url,idx=regional.file_urls('refs_mean',date,cycle,hour,product)
    return url,idx,False


def inventory(model,date,cycle,hour,wgrib2,client=None):
    src,idx,is_local=source(model,date,cycle,hour)
    if is_local:
        text,size=local.stable_index(src,wgrib2)
    else:
        if client is None:
            raise FileNotFoundError('REFS %s F%03d local product absent (remote disabled)' % (model,hour))
        text,size=client.text(idx),client.size(src)
    rows=core.parse_idx(text,size)
    return src,is_local,select_events(rows,hour) if model=='refs_prob' else select_spread(rows,hour)


def init_store(store,model,date,cycle,level):
    store.mkdir(parents=True,exist_ok=True)
    first=regional.iso_init(date,cycle)
    hours=61
    attrs={'model':'REFS Probabilities' if model=='refs_prob' else 'REFS Spread',
        'model_id':model,'init_time':first.strftime('%Y-%m-%dT%H:%M:%SZ'),
        'domain':'CONUS','dimensions':{'valid_time':hours,'y':core.NY,'x':core.NX},
        'grid_order':'WE:SN','grid_spacing_km':3,
        'source':'REFS operational ensemble products, native probability/spread GRIB',
        **core.GRID_ATTRS}
    if (store/'.zattrs').is_file():
        old=json.loads((store/'.zattrs').read_text())
        if old.get('init_time')!=attrs['init_time'] or old.get('model_id')!=model:
            raise ValueError('Conflicting Zarr store: '+str(store))
    else:
        core.json_write(store/'.zgroup',{'zarr_format':2})
        core.json_write(store/'.zattrs',attrs)
    for key,dtype,raw,unit in (
        ('forecast_hour','<i2',core.pack_int16_le(range(hours)),'hours'),
        ('valid_time','<i8',core.pack_int64_le(int((first+dt.timedelta(hours=i)).timestamp()) for i in range(hours)),'seconds since 1970-01-01 00:00:00 UTC')):
        core.ensure_array(store,key,(hours,),(hours,),dtype,None,{'_ARRAY_DIMENSIONS':['valid_time'],'units':unit},level)
        if not (store/key/'0').exists():core.write_compressed_chunk(store/key/'0',raw,level)


# GRIB packing can produce very small excursions above a physical 100%.
# This narrow bound covers the observed native 100.192% case without ever
# accepting percentage/fraction scaling mistakes or materially invalid data.
PROBABILITY_PACKING_TOLERANCE_PERCENT = 0.25


def probability_percent(raw,source_scale,context=''):
    """Validate native percentages, permitting only bounded packing overshoots.

    The source scale is never silently guessed for low-probability fields.
    When an otherwise valid field crosses 100% by <=0.25 percentage points,
    clamp the offending grid points and log the original extrema/count.
    All materially out-of-range values remain fatal for that native field.
    """
    values=array('f');values.frombytes(raw)
    if sys.byteorder!='little':values.byteswap()
    # Avoid allocating a second multi-million-element Python float list for
    # each REFS probability message.  REFS grids are roughly 1.9M points.
    lo=math.inf;hi=-math.inf;count=0
    for value in values:
        if math.isfinite(value) and abs(value)<1e9:
            if value<lo:lo=value
            if value>hi:hi=value
            count+=1
    if not count:raise ValueError('No finite probabilities decoded')
    if source_scale=='fraction':factor=100
    elif source_scale=='percent':factor=1
    else:
        # An all-low-probability tile is ambiguous: require explicit scale
        # instead of silently treating 0.9 percent as 90 percent.
        if hi<=1.0001:raise ValueError('Ambiguous probability encoding (maximum %.3g). Set --input-probability-scale fraction or percent.' % hi)
        factor=1
    lower=lo*factor;upper=hi*factor
    if lower < -1e-3:
        raise ValueError('Negative probability %g%s' % (lower,' '+context if context else ''))
    if upper>100+PROBABILITY_PACKING_TOLERANCE_PERCENT:
        raise ValueError('Out of range probability %g%s (allowed packing overshoot <=%.2f percentage points)' %
                         (upper,' '+context if context else '',PROBABILITY_PACKING_TOLERANCE_PERCENT))
    # Keep original IEEE/NaN behavior for the normal percent-encoded case;
    # only traverse a second time when a conversion or repair is necessary.
    adjusted=0
    if factor!=1 or upper>100:
        for index,value in enumerate(values):
            if not math.isfinite(value) or abs(value)>=1e9:
                if factor!=1:values[index]=math.nan
                continue
            scaled=value*factor
            if scaled>100:
                values[index]=100.0;adjusted+=1
            elif factor!=1:
                values[index]=scaled
        if adjusted:
            logging.warning('REFS probability packing adjustment event=%s original_max=%.6f%% corrected_points=%d tolerance=%.2fpp',
                            context or '(unspecified)',upper,adjusted,PROBABILITY_PACKING_TOLERANCE_PERCENT)
    if sys.byteorder!='little':values.byteswap()
    return values.tobytes()


def process_hour(args,model,hour,client):
    output=Path(args.output_root)
    store=output/(model+'_'+args.date+'_'+args.cycle+'00.zarr')
    src,is_local,selection=inventory(model,args.date,args.cycle,hour,args.wgrib2,client)
    if args.inventory_only:
        print('%s F%03d %s: %s' % (model,hour,'WCOSS2 local' if is_local else 'remote',
            ', '.join('%s %s %s' % (meta['base_field'],meta.get('operator',''),
            meta.get('threshold_native','')) for rec,meta in selection.values())))
        return len(selection),store
    selection={key:(rec,meta) for key,(rec,meta) in selection.items() if not (store/key/('%d.0.0'%hour)).exists()}
    if not selection:return 0,store
    # Keep each decode bounded.  A complete native F32 probability GRIB
    # contains >100 messages; decoding every message into one IEEE file
    # would require multi-GB temporary allocation on busy WCOSS2 nodes.
    rows=sorted(selection.values(),key=lambda item:item[0]['msg'])
    written=0
    with tempfile.TemporaryDirectory(prefix='evu_refsprob_',dir=args.work_root) as scratch:
        scratch=Path(scratch)
        for offset in range(0,len(rows),args.decode_batch):
            batch=rows[offset:offset+args.decode_batch]
            part=scratch/'selected.grib2'
            binary=scratch/'selected.ieee'
            if is_local:local.selected_ranges(Path(src),[{'record':rec} for rec,meta in batch],part)
            else:core.download_partial(client,src,[{'record':rec} for rec,meta in batch],part)
            regional.check_grid(args.wgrib2,part)
            core.decode_to_ieee(args.wgrib2,part,binary)
            if binary.stat().st_size!=len(batch)*core.FIELD_BYTES:
                raise ValueError('REFS probabilistic decoded grid/size mismatch')
            with binary.open('rb') as stream:
                for rec,meta in batch:
                    raw=stream.read(core.FIELD_BYTES)
                    field=meta['name']
                    if model=='refs_prob':
                        raw=probability_percent(raw,args.input_probability_scale,
                                                '%s F%03d msg=%s'%(field,hour,rec['msg']))
                    units='%' if model=='refs_prob' else meta['units']
                    attrs={**meta,'long_name':('Native probability of '+meta['base_field']+' '+
                        (str(meta['lower_operator'])+str(meta['threshold_native_lower'])+' to '+
                         str(meta['upper_operator'])+str(meta['threshold_native_upper'])
                         if meta['operator']=='between' else meta['operator']+str(meta['threshold_native']))
                        if model=='refs_prob' else 'Ensemble spread of '+field),
                        'units':units,'_ARRAY_DIMENSIONS':['valid_time','y','x']}
                    core.ensure_array(store,field,(61,core.NY,core.NX),(1,core.NY,core.NX),'<f4','NaN',attrs,args.compression_level)
                    core.write_compressed_chunk(store/field/('%d.0.0'%hour),raw,args.compression_level)
                    written+=1
            if part.exists():part.unlink()
            if binary.exists():binary.unlink()
    return written,store


def derive_dominant_ptype(store,compression_level=3,max_new_hours=6):
    """Categorical majority type from *native* REFS binary event probabilities.

    Four identical-hour point probability grids are required. Independent
    marginal probabilities are not normalized to 100%. Equal positive maxima
    are Mixed; no positive maximum or missing type means Unknown/No Data.
    """
    store=Path(store)
    if not (store/'.zattrs').is_file():return 0
    folders={}
    for path in store.iterdir():
        if not path.is_dir() or not (path/'.zattrs').is_file():continue
        try:attrs=json.loads((path/'.zattrs').read_text())
        except (ValueError,OSError):continue
        key=attrs.get('base_field')
        if (key not in PTYPE_FLAG_FIELDS or attrs.get('source_product')!='prob'
            or attrs.get('neighborhood_probability') or not attrs.get('native_binary_flag')
            or attrs.get('operator')!='>=' or attrs.get('threshold_native')!=1):continue
        folders.setdefault(key,[]).append(path)
    order=('crain','csnow','cfrzr','cicep')
    if not all(len(folders.get(k,()))==1 for k in order):return 0
    paths=[folders[k][0] for k in order]
    chunks=[{int(m.group(1)) for entry in folder.iterdir() if (m:=re.fullmatch(r'(\d+)\.0\.0',entry.name))}
            for folder in paths]
    valid=sorted(set.intersection(*chunks))
    try:
        from ptype_probability import dominant_type
        import numpy as np
    except ImportError as exc:
        logging.warning('REFS dominant PTYPE requires NumPy; deferring optional type derivation: %s',exc)
        return 0
    count=core.NX*core.NY
    created=0
    for hour in valid:
        if created>=max_new_hours:break
        dest=store/'ptype_dominant'/('%d.0.0'%hour)
        if dest.is_file():continue
        try:
            bins=[np.frombuffer(zlib.decompress((folder/('%d.0.0'%hour)).read_bytes()),dtype='<f4')
                  for folder in paths]
            if any(v.size!=count for v in bins):raise ValueError('REFS PTYPE probability grid size inconsistent')
            values=dominant_type(*bins).astype('<f4')
            attrs={'name':'ptype_dominant','base_field':'ptype','source_product':'ptype_dominant',
                   'derived_from_probability':True,'not_native_probability':True,
                   'long_name':'Dominant precipitation type (highest REFS probability; tied types Mixed)',
                   'units':'category','_ARRAY_DIMENSIONS':['valid_time','y','x'],
                   'verification_supported':False,
                   'verification_reason':'Dominant categorical guidance has no defined probability score',
                   'derived_method':'maximum of co-valid point event probabilities for native CRAIN, CSNOW, CFRZR, CICEP; equal positive maxima Mixed; zero maxima unknown',
                   'ptype_code_labels':['None','Rain','Snow','Freezing rain','Sleet','Mixed']}
            core.ensure_array(store,'ptype_dominant',(61,core.NY,core.NX),(1,core.NY,core.NX),'<f4','NaN',attrs,compression_level)
            core.write_compressed_chunk(dest,values.tobytes(),compression_level)
            created+=1
        except (OSError,ValueError,zlib.error) as exc:
            logging.warning('REFS dominant PTYPE F%03d deferred: %s',hour,exc)
    if created:logging.info('REFS dominant precipitation type derived for %d valid hours',created)
    return created


def build_catalog(output_root,model,retain_days=7,protected_stores=()):
    output_root=Path(output_root)
    cutoff=dt.datetime.now(dt.timezone.utc)-dt.timedelta(days=retain_days)
    datasets=[]
    for store in sorted(output_root.glob(model+'_*.zarr'),reverse=True):
        try:
            attrs=json.loads((store/'.zattrs').read_text())
            init=dt.datetime.strptime(attrs['init_time'],'%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=dt.timezone.utc)
            if init<cutoff and store.name not in protected_stores:continue
            variables=[]
            for directory in store.iterdir():
                if not directory.is_dir() or directory.name in ('valid_time','forecast_hour'):continue
                md=json.loads((directory/'.zarray').read_text())
                hours=[]
                for chunk in directory.iterdir():
                    if not chunk.is_file():continue
                    matched=re.fullmatch(r'(\d+)\.0\.0',chunk.name)
                    if matched:hours.append(int(matched.group(1)))
                hours.sort()
                if not hours:continue
                variables.append({'name':directory.name,'shape':md['shape'],'chunks':md['chunks'],
                   'dtype':md['dtype'],'compressor':md['compressor'],
                   'attrs':json.loads((directory/'.zattrs').read_text()),'available_hours':hours})
            if variables:
                datasets.append({'id':store.stem,'path':store.name,'model':attrs['model'],
                    'domain':'CONUS','init_time':attrs['init_time'],
                    'model_id':model,'product':'prob' if model=='refs_prob' else 'sprd',
                    'grid':{k:v for k,v in attrs.items() if k.startswith('GRIB_')},'variables':variables})
        except (OSError,ValueError,KeyError,zlib.error) as exc:
            logging.warning('%s skipped: %s',store,exc)
    cat=output_root/('catalog_'+model+'.json')
    core.json_write(cat,{'schema':'rrfs-zarr-viewer-1',
         'generated_utc':dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'),
         'datasets':datasets})
    return cat,datasets


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date',required=True,help='YYYYMMDD')
    p.add_argument('--cycle',required=True,choices=['00','06','12','18'])
    p.add_argument('--models',default='refs_prob,refs_spread')
    p.add_argument('--hours',default='1-60')
    p.add_argument('--output-root',default='zarr')
    p.add_argument('--work-root',default='work')
    p.add_argument('--wgrib2',default=shutil.which('wgrib2'))
    p.add_argument('--inventory-only',action='store_true')
    p.add_argument('--enable-remote',action='store_true')
    p.add_argument('--input-probability-scale',choices=['auto','fraction','percent'],default='percent',
                   help='NCEP probability inventory is in percent; use fraction only for an explicitly different upstream encoding')
    p.add_argument('--compression-level',type=int,default=3)
    p.add_argument('--max-hours',type=int,default=12,help='Bounded work per invocation, default 12')
    p.add_argument('--decode-batch',type=int,default=6,help='Maximum native grids decoded together (default 6)')
    p.add_argument('--retention-days',type=int,default=7)
    p.add_argument('--protected-cycles-file',type=Path)
    p.add_argument('--publish',action='store_true',help='Explicitly publish output and catalog')
    p.add_argument('--publish-host',default=os.environ.get('REFS_PROB_PUBLISH_HOST',''))
    p.add_argument('--publish-dir',default=os.environ.get('REFS_PROB_PUBLISH_DIR',''))
    a=p.parse_args(argv)
    if not a.wgrib2: p.error('wgrib2 is required')
    if a.decode_batch<1 or a.decode_batch>16 or a.max_hours<1:p.error('Invalid bounded work settings')
    if not re.fullmatch(r'20\d{6}',a.date):p.error('Invalid date')
    models=[v.strip() for v in a.models.split(',')]
    if not models or any(m not in PRODUCTS for m in models):p.error('Invalid --models')
    if a.publish and (not a.publish_host or not a.publish_dir):p.error('Specify publisher host and directory')
    Path(a.work_root).mkdir(parents=True,exist_ok=True)
    Path(a.output_root).mkdir(parents=True,exist_ok=True)
    hours=regional.core.parse_hours(a.hours)
    hours=[h for h in hours if 1<=h<=60]
    client=core.HTTPClient() if a.enable_remote else None
    total=0
    protected_stores=()
    if a.protected_cycles_file:
        from retention_policy import load_policy
        protected_stores=load_policy(a.protected_cycles_file).model_stores
    for model in models:
        store=Path(a.output_root)/(model+'_'+a.date+'_'+a.cycle+'00.zarr')
        if not a.inventory_only:init_store(store,model,a.date,a.cycle,a.compression_level)
        # Persist the next position so a bounded run eventually reaches F060.
        # A per-model/cycle cursor avoids starving distant leads behind F001.
        cursor=Path(a.work_root)/('refs_prob_cursor_%s_%s%s.json'%(model,a.date,a.cycle))
        try:position=int(json.loads(cursor.read_text()).get('next',0))%len(hours)
        except (OSError,ValueError,KeyError,TypeError,ZeroDivisionError):position=0
        ordered=hours[position:]+hours[:position]
        for hour in ordered[:a.max_hours]:
            try:
                added,_=process_hour(a,model,hour,client)
                total+=added
                logging.info('%s F%03d: %d fields committed',model,hour,added)
            except FileNotFoundError as exc:
                logging.info('Unavailable %s F%03d: %s',model,hour,exc)
            except Exception:
                logging.exception('%s F%03d failed; another pass may retry',model,hour)
                if a.publish:raise
        if hours and not a.inventory_only:
            core.json_write(cursor,{'next':(position+min(a.max_hours,len(hours)))%len(hours),
                'date':a.date,'cycle':a.cycle,'model':model})
        if not a.inventory_only:
            if model=='refs_prob':derive_dominant_ptype(store,a.compression_level)
            from evu_lane_locks import catalog_lock
            with catalog_lock(a.output_root, 'refs_prob'):
                cat,datasets=build_catalog(a.output_root,model,a.retention_days,protected_stores)
                logging.info('%s catalog: %d cycles',model,len(datasets))
                if a.publish and datasets:
                    regional.publish_one(store,cat,Path(a.work_root)/'refs_prob_publisher',a.publish_host,a.publish_dir)
    print('REFS probabilistic products: %d field hours %s' % (total,'inventoried' if a.inventory_only else 'processed'))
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
        with cycle_lock(_options.output_root, 'refs_prob', _options.date, _options.cycle):
            return main(argv)
    return main(argv)


if __name__=='__main__':
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    sys.exit(run_locked())
