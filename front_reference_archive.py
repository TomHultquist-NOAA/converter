#!/usr/bin/env python3
"""Independent, fail-closed NOAA frontal reference archive and EVU benchmark runner.

Does not publish to the viewer or change surface-weather detection. Stdlib Python 3.6+.
Raw and normalized files are retained outside rolling Zarr, with persistent provenance.
"""
from __future__ import print_function
import argparse
import collections
import datetime as dt
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import tarfile
import tempfile
import urllib.request
import xml.etree.ElementTree as ET

from surface_front_benchmark import TYPES, read_lines, evaluate
from front_reference_quality import audit as audit_reference

SOURCE_URL='https://zenodo.org/records/7505022/files/front_xmls.tar.gz?download=1'
SOURCE_MD5='bb94fa22af40af0a032e05dc06187f0d'
SOURCE_DOI='10.5281/zenodo.7505022'
TYPE_ALIASES={
    'cold':'cold_front','coldfront':'cold_front','cold_front':'cold_front','cf':'cold_front',
    'warm':'warm_front','warmfront':'warm_front','warm_front':'warm_front','wf':'warm_front',
    'stationary':'stationary_front','stationaryfront':'stationary_front','stationary_front':'stationary_front','sf':'stationary_front',
    'occluded':'occluded_front','occlusion':'occluded_front','occludedfront':'occluded_front','occluded_front':'occluded_front','of':'occluded_front',
    'dryline':'dryline','dry_line':'dryline','dry':'dryline','trough':'trough',
}
UTC_FORMAT='%Y-%m-%dT%H:%M:%SZ'
NORMALIZER_VERSION='noaa-pgen-v2'
# NOAA PGEN front code, including developing/dissipating variants.
PGEN_FRONT_TYPES={
    'COLD_FRONT':'cold_front','WARM_FRONT':'warm_front',
    'STATIONARY_FRONT':'stationary_front','OCCLUDED_FRONT':'occluded_front',
    'DRY_LINE':'dryline','DRYLINE':'dryline','TROF':'trough',
}


def now():return dt.datetime.utcnow().strftime(UTC_FORMAT)

def atomic_json(path,data):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.',dir=str(path.parent))
    try:
        with os.fdopen(fd,'w') as out:
            json.dump(data,out,sort_keys=True,indent=2)
            out.write('\n');out.flush();os.fsync(out.fileno())
        os.replace(tmp,str(path))
    finally:
        if os.path.exists(tmp):os.unlink(tmp)

def checksum(path,kind='md5'):
    digest=hashlib.new(kind)
    with open(str(path),'rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):digest.update(block)
    return digest.hexdigest()

def acquire(dest,allow_download,source_url=SOURCE_URL,expected_md5=None):
    if expected_md5 is None:expected_md5=SOURCE_MD5
    """Download once and verify bytes before replacing. No automatic repeated large downloads."""
    dest=Path(dest)
    if dest.exists() and checksum(dest)==expected_md5:return dest
    if dest.exists():raise RuntimeError('Existing archive checksum mismatch: '+str(dest))
    if not allow_download:return None
    dest.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(prefix='.front-download-',dir=str(dest.parent));os.close(fd)
    try:
        req=urllib.request.Request(source_url,headers={'User-Agent':'OMD-EVU-frontal-research/1.0'})
        with urllib.request.urlopen(req,timeout=90) as inp,open(tmp,'wb') as out:
            total=0
            while True:
                buf=inp.read(1024*1024)
                if not buf:break
                total+=len(buf)
                if total>250*1024*1024:raise ValueError('Reference archive exceeds 250 MiB cap')
                out.write(buf)
        if checksum(tmp)!=expected_md5:raise ValueError('NOAA Zenodo MD5 did not match expected archive')
        os.replace(tmp,str(dest))
        return dest
    finally:
        if os.path.exists(tmp):os.unlink(tmp)

def local(tag):return tag.rsplit('}',1)[-1].lower().replace('-','_')

def type_of(node):
    vals=[]
    for key,value in node.attrib.items():
        if local(key) in ('type','fronttype','front_type','category','name','classification','featuretype'):
            vals.append(value)
    # Only small scalar typed leaf children, never free-form comments or coordinates.
    for child in node:
        if local(child.tag) in ('type','fronttype','front_type','category','classification') and child.text and len(child.text)<80:
            vals.append(child.text)
    vals.append(local(node.tag))
    for value in vals:
        token=re.sub('[^a-z0-9]+','_',value.strip().lower()).strip('_')
        typ=TYPE_ALIASES.get(token)
        if typ:return typ
    return None

def parse_time(text):
    # Timestamp must be unambiguous; do not infer time from a year alone.
    options=[r'(?<!\d)((?:19|20)\d{2})([01]\d)([0-3]\d)[_T-]?([012]\d)(?:[0-5]\d)?(?!\d)',
             r'(?<!\d)((?:19|20)\d{2})-([01]\d)-([0-3]\d)[T_ -]([012]\d)(?::?00)?(?!\d)']
    for pat in options:
        match=re.search(pat,text)
        if match:
            try:
                value=dt.datetime(*map(int,match.groups()))
                if value.hour in (0,3,6,9,12,15,18,21):return value.strftime(UTC_FORMAT)
            except ValueError:pass
    return None

def points_from_node(node):
    points=[]
    for elem in node.iter():
        attrs={local(k):v for k,v in elem.attrib.items()}
        lat=attrs.get('lat',attrs.get('latitude'))
        lon=attrs.get('lon',attrs.get('longitude'))
        if lat is not None and lon is not None:
            try:points.append([float(lon),float(lat)])
            except ValueError:pass
    if len(points)>=2:return points
    # XML/GML coordinates are accepted only when explicitly marked coordinates,
    # not by guessing arbitrary numeric text within an XML file.
    for elem in node.iter():
        tag=local(elem.tag)
        if tag not in ('coordinates','poslist','pos_list'):continue
        values=(elem.text or '').strip()
        if not values:continue
        try:
            if tag=='coordinates':
                coords=[[float(pair.split(',')[0]),float(pair.split(',')[1])] for pair in values.split() if len(pair.split(','))>=2]
            else:
                numbers=[float(x) for x in values.split()]
                if len(numbers)%2:continue
                # GML posList axis order varies: do NOT assume lat/lon or lon/lat.
                continue
        except ValueError:continue
        if len(coords)>=2:return coords
    return []

def valid_line(coords):
    if len(coords)<2 or len(coords)>10000:return False
    for lon,lat in coords:
        if not (-180<=lon<=360 and -90<=lat<=90):return False
    return any(coords[i]!=coords[i-1] for i in range(1,len(coords)))

def normalize_xml(raw,name):
    """Strict NOAA PGEN parser plus conservative legacy typed-line support.

    The source XML has Products/Product/Layer/DrawableElement/Line with
    pgenCategory=Front, pgenType=COLD_FRONT etc and Point Lat/Lon children.
    Unknown PGEN kinds are not silently relabeled as meteorological fronts.
    """
    if len(raw)>5*1024*1024:raise ValueError('Oversized XML member')
    if b'<!DOCTYPE' in raw.upper() or b'<!ENTITY' in raw.upper():raise ValueError('DTD/entity not supported')
    root=ET.fromstring(raw)
    valid=parse_time(Path(name).name)
    product_times=[]
    for product in root.iter():
        if local(product.tag)=='product':
            for attr in ('name','type'):
                internal=parse_time(product.attrib.get(attr,''))
                if internal:product_times.append(internal)
    if product_times:
        if len(set(product_times))!=1:
            raise ValueError('Conflicting product valid times in PGEN source')
        if valid and valid!=product_times[0]:
            raise ValueError('Filename and NOAA product valid times disagree')
        valid=product_times[0]
    if not valid:
        for key,val in root.attrib.items():
            if local(key) in ('valid','validtime','valid_time','time','datetime'):
                valid=parse_time(val)
                if valid:break
    if not valid:raise ValueError('Missing unambiguous reference valid time')
    features=[]
    unknown_pgen=collections.Counter()
    for node in root.iter():
        if local(node.tag)=='line' and 'pgenType' in node.attrib:
            if node.attrib.get('pgenCategory','').strip().lower()!='front':
                continue
            code=node.attrib['pgenType'].strip().upper()
            qualifier=None
            base=code
            for suffix,meaning in (('_FORM','forming'),('_DISS','dissipating')):
                if code.endswith(suffix):
                    base=code[:-len(suffix)]
                    qualifier=meaning
                    break
            typ=PGEN_FRONT_TYPES.get(base)
            if not typ:
                unknown_pgen[code]+=1
                continue
            coords=points_from_node(node)
            if not valid_line(coords):continue
            coords=[[((lon+180)%360)-180,lat] for lon,lat in coords]
            props={'type':typ,'reference':'NOAA Unified Surface Analysis',
                   'pgen_type':code,'pgen_category':'Front'}
            if qualifier:props['status']=qualifier
            features.append({'type':'Feature','geometry':{'type':'LineString','coordinates':coords},
                             'properties':props})
            continue
        # The former generic typed-node support is retained for standalone
        # research fixtures, but PGEN Lines must only use the strict branch.
        if local(node.tag)=='line' and 'pgenType' in node.attrib:
            continue
        if any(local(k)=='pgentype' for k in node.attrib):
            continue
        typ=type_of(node)
        if not typ:continue
        coords=points_from_node(node)
        if not valid_line(coords):continue
        coords=[[((lon+180)%360)-180,lat] for lon,lat in coords]
        features.append({'type':'Feature','geometry':{'type':'LineString','coordinates':coords},
                         'properties':{'type':typ,'reference':'NOAA Unified Surface Analysis'}})
    if not features:raise ValueError('No typed polyline recognized; XML schema requires reviewed adapter')
    out={'type':'FeatureCollection','features':features,
         'metadata':{'schema':'evu-front-reference-1','source_doi':SOURCE_DOI,
                     'source_member':name,'valid_time_utc':valid,'normalizer':NORMALIZER_VERSION}}
    if unknown_pgen:out['metadata']['unmapped_pgen_types']=dict(unknown_pgen)
    return out

def member_valid_year(name):
    """Year of the analysis, never a parent directory name or archive generation year."""
    valid=parse_time(Path(name).name)
    return int(valid[:4]) if valid else None

def schema_fingerprint(raw, name):
    """Small privacy-safe structural report from an unrecognized NOAA XML member."""
    if len(raw)>5*1024*1024 or b'<!DOCTYPE' in raw.upper() or b'<!ENTITY' in raw.upper():
        raise ValueError('Unsafe XML member')
    root=ET.fromstring(raw)
    tags=collections.Counter(local(n.tag) for n in root.iter())
    attrs=collections.Counter(local(k) for n in root.iter() for k in n.attrib)
    examples=[]
    for n in root.iter():
        if len(examples)>=12:break
        if n.attrib:
            examples.append({'tag':local(n.tag),'attributes':sorted(local(k) for k in n.attrib),
                             'attribute_values':{local(k):str(v)[:100] for k,v in n.attrib.items()
                                                 if local(k) in ('type','name','code','symbol','class','category','feature')}})
    return {'member':name,'root_tag':local(root.tag),'tags':dict(tags.most_common(35)),
            'attributes':dict(attrs.most_common(35)),'nodes_with_attributes':examples,
            'xml_bytes':len(raw)}

def write_diagnostic(root, raw, name):
    """Save bounded reviewed samples and structural metadata; never publish as a front."""
    root=Path(root)
    samples=root/'schema_samples';samples.mkdir(parents=True,exist_ok=True)
    sample_id=hashlib.sha256(name.encode('utf8')).hexdigest()[:12]
    if len(raw)<=65536:
        target=samples/(sample_id+'.xml')
        if not target.exists():target.write_bytes(raw)
    report=samples/(sample_id+'.schema.json')
    if not report.exists():atomic_json(report,schema_fingerprint(raw,name))
    # Package is conveniently portable for a scientific adapter review.
    import zipfile
    pack=samples/'front_xml_schema_samples.zip'
    with zipfile.ZipFile(str(pack)+'.tmp','w',compression=zipfile.ZIP_DEFLATED) as zf:
        count=0
        for sample in sorted(samples.glob('*.xml')):
            if count>=4:break
            zf.write(str(sample),sample.name);count+=1
            diag=sample.with_suffix('.schema.json')
            if diag.exists():zf.write(str(diag),diag.name)
    os.replace(str(pack)+'.tmp',str(pack))

def read_status(path):
    if path.exists():
        try:return json.loads(path.read_text())
        except (ValueError,OSError):pass
    return {'schema':'evu-front-research-status-1','source_doi':SOURCE_DOI,'processed':{},'benchmarks':{},'errors':{},'cursor':0}

def source_members(archive):
    with tarfile.open(str(archive),'r:gz') as tf:
        for member in tf:
            if member.isfile() and member.name.lower().endswith('.xml') and member.size<=5*1024*1024:
                yield tf,member

def run_archive(root,download,limit,year_range):
    root=Path(root); raw=root/'sources'/'front_xmls.tar.gz';state_path=root/'status.json'
    state=read_status(state_path);state['updated_utc']=now()
    year_key=list(year_range) if year_range else 'all'
    # A reviewed source adapter must retry previously unsupported members.
    # Do not remove raw archives, normalized data, or existing benchmark records.
    if state.get('normalizer_version')!=NORMALIZER_VERSION:
        # Carry forward diagnostic samples from the old blocked adapter without
        # allowing stale files to crowd out a later schema diagnostic.
        old_samples=root/'schema_samples'
        if state.get('blocked_reason') and old_samples.exists() and not (old_samples/'front_xml_schema_samples.zip').exists():
            previous=old_samples/'previous_samples';previous.mkdir(parents=True,exist_ok=True)
            for existing in list(old_samples.glob('*.xml'))+list(old_samples.glob('*.schema.json')):
                target=previous/existing.name
                if not target.exists():existing.replace(target)
        state['cursor']=0
        state['archive_scan_complete']=False
        state.pop('blocked_reason',None)
        state['normalizer_version']=NORMALIZER_VERSION
        state['errors']={k:v for k,v in state.get('errors',{}).items()
                         if not k.lower().endswith('.xml')}
    if state.get('year_filter')!=year_key or state.get('member_year_filter_version')!=2:
        state['cursor']=0;state['archive_scan_complete']=False
        state['year_filter']=year_key
        state['member_year_filter_version']=2
        state['errors']={name:err for name,err in state.get('errors',{}).items()
                         if not year_range or (member_valid_year(name) is not None and
                                                year_range[0]<=member_valid_year(name)<=year_range[1])}
        state.pop('blocked_reason',None)
    archive=acquire(raw,download)
    # v1.5.22 could block before creating the promised sample ZIP if four older
    # XML samples were present. Preserve them, restart the selected-year sample
    # pass, and generate fresh diagnostics from current eligible members.
    samples=root/'schema_samples'
    pack=samples/'front_xml_schema_samples.zip'
    if state.get('blocked_reason') and not pack.exists():
        if samples.exists():
            previous=samples/'previous_samples'
            previous.mkdir(parents=True,exist_ok=True)
            for existing in list(samples.glob('*.xml'))+list(samples.glob('*.schema.json')):
                destination=previous/existing.name
                if not destination.exists():existing.replace(destination)
        state['cursor']=0
        state.pop('blocked_reason',None)
        logging.warning('Recovered missing frontal XML diagnostic ZIP; resampling selected years')
    if state.get('blocked_reason') and pack.exists():
        state['source_status']='verified' if archive else 'not_downloaded'
        state['last_run_processed']=0
        state['updated_utc']=now()
        atomic_json(state_path,state)
        return state
    if archive is None:
        state['source_status']='not_downloaded';atomic_json(state_path,state);return state
    state['source_status']='verified';state['source_md5']=SOURCE_MD5
    processed=0; eligible=0; consecutive_unknown=0
    # Advance by eligible XML entry index (not tar member index); bounded work each pass.
    for tf,member in source_members(archive):
        member_year=member_valid_year(member.name)
        if member_year is None or (year_range and not year_range[0]<=member_year<=year_range[1]):
            continue
        idx=eligible;eligible+=1
        if idx<state.get('cursor',0):continue
        if processed>=limit:break
        processed+=1
        try:
            data=normalize_xml(tf.extractfile(member).read(),member.name)
            valid=data['metadata']['valid_time_utc']
            digest=hashlib.sha256(member.name.encode('utf8')).hexdigest()[:12]
            name=valid.replace('-','').replace(':','').replace('T','_').replace('Z','')+'_'+digest+'.geojson'
            path=root/'reference_geojson'/valid[:4]/name
            if not path.exists():atomic_json(path,data)
            state['processed'][member.name]={'valid_time_utc':valid,'path':str(path.relative_to(root)),'features':len(data['features']),
                                            'quality':audit_reference(data)}
            state['errors'].pop(member.name,None)
            consecutive_unknown=0
        except (ValueError,ET.ParseError,UnicodeError) as err:
            state['errors'][member.name]=str(err)
            # Preserve a few raw examples for reviewed schema adaptation, not guessed decoding.
            if 'No typed polyline' in str(err):
                consecutive_unknown+=1
                samples=root/'schema_samples'
                if not samples.exists() or len(list(samples.glob('*.xml')))<4 or not (samples/'front_xml_schema_samples.zip').exists():
                    try:write_diagnostic(root,tf.extractfile(member).read(),member.name)
                    except (ValueError,ET.ParseError,OSError) as diag_err:
                        logging.warning('Schema diagnostic failed for %s: %s',member.name,diag_err)
        state['cursor']=idx+1
        if consecutive_unknown>=4:
            # A blocked result must never advertise a missing diagnostic artifact.
            if not (root/'schema_samples'/'front_xml_schema_samples.zip').exists():
                logging.error('XML schema blocked, but diagnostic bundle could not be created')
            state['blocked_reason']='Unrecognized NOAA XML schema; adapter review required. See schema_samples/front_xml_schema_samples.zip'
            break
    if state['cursor']>=eligible and processed<limit and not state.get('blocked_reason'):state['archive_scan_complete']=True
    if not consecutive_unknown:state.pop('blocked_reason',None)
    state['last_run_processed']=processed
    state['normalized_count']=len(state['processed'])
    # Compact persistent evidence of reference geometry and development/holdout coverage.
    # Audit older entries lazily so installing this upgrade does not rescan the tar.
    for key,rec in list(state['processed'].items()):
        if 'quality' not in rec and 'path' in rec:
            try:
                rec['quality']=audit_reference(json.loads((root/rec['path']).read_text()))
            except (OSError,ValueError,TypeError) as e:
                state['errors']['quality:'+key]=str(e)[:200]
    parts=collections.Counter(rec.get('quality',{}).get('evaluation_partition','unknown') for rec in state['processed'].values())
    quality_summary={'schema':'evu-front-reference-quality-summary-1','updated_utc':now(),
                     'normalized':len(state['processed']),'partitions':dict(parts),
                     'geometry_warnings':dict(sum((collections.Counter(rec.get('quality',{}).get('geometry_warnings',{}))
                                                     for rec in state['processed'].values()),collections.Counter())),
                     'note':'Geographic footprint measures lines, not completeness of the analyzed domain'}
    atomic_json(root/'quality_summary.json',quality_summary)
    state['unrecognized_count']=len(state['errors'])
    atomic_json(state_path,state)
    return state

def candidate_time(path):
    try:
        data=json.loads(path.read_text())
    except (OSError,ValueError):return None
    meta=data.get('metadata') or {}
    init=meta.get('source_init');hour=meta.get('forecast_hour',0)
    if init:
        try:
            stamp=re.sub(r'\D','',str(init))
            basis=dt.datetime.strptime(stamp[:10],'%Y%m%d%H')
            return (basis+dt.timedelta(hours=int(hour))).strftime(UTC_FORMAT)
        except (ValueError,TypeError):pass
    # Recognized analysis names: rap_surface_YYYYMMDDHH.geojson, gfs_v16_YYYYMMDDHH... etc.
    return parse_time(path.name)

def benchmark(root,candidates,limit=16,radius=100):
    root=Path(root);statepath=root/'status.json';state=read_status(statepath)
    bytime={}
    for rec in state.get('processed',{}).values():
        bytime.setdefault(rec['valid_time_utc'],[]).append(root/rec['path'])
    done=0
    for candidate in sorted(Path(candidates).glob('*.geojson'),reverse=True):
        valid=candidate_time(candidate)
        if not valid or valid not in bytime:continue
        for ref in bytime[valid]:
            key=hashlib.sha256((str(candidate.resolve())+'\n'+str(ref.resolve())).encode('utf8')).hexdigest()[:20]
            if key in state['benchmarks']:continue
            try:
                pred,pmeta=read_lines(candidate,'type',25,(-125,24,-66,52))
                obs,ometa=read_lines(ref,'type',25,(-125,24,-66,52))
                if not any(pred.values()) or not any(obs.values()):continue
                # Verify full provenance; no scoring for unmatched time.
                doc={'schema':'evu-front-benchmark-automated-1','created_utc':now(),'valid_time_utc':valid,
                     'candidate':str(candidate),'reference':str(ref),'radius_km':radius,
                     'region_bbox':[-125,24,-66,52],'scores':evaluate(pred,obs,radius),
                     'notes':['Length-weighted proximity benchmark, not proof of frontal correctness.',
                              'Only identical valid times matched; spatial coverage constrained to CONUS.']}
                output=root/'benchmarks'/valid[:4]/(key+'.json');atomic_json(output,doc)
                state['benchmarks'][key]={'valid_time_utc':valid,'report':str(output.relative_to(root))}
                done+=1
            except (ValueError,OSError,TypeError) as exc:
                state['errors']['benchmark:'+key]=str(exc)[:200]
            if done>=limit:break
        if done>=limit:break
    state['last_benchmarks_created']=done;state['updated_utc']=now();atomic_json(statepath,state)
    return state

def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive-root',required=True)
    parser.add_argument('--download',action='store_true',help='Permit once-only verified 148 MB Zenodo download')
    parser.add_argument('--max-xml-per-run',type=int,default=80)
    parser.add_argument('--years',default='2018:2022',help='Bounded pilot year range, e.g. 2018:2022 or all')
    parser.add_argument('--candidate-dir',help='Existing EVU GeoJSON directory, read only')
    parser.add_argument('--max-benchmarks',type=int,default=12)
    args=parser.parse_args(argv)
    if not 1<=args.max_xml_per_run<=1000:parser.error('invalid max-xml-per-run')
    if args.years=='all':years=None
    else:
        try:years=tuple(map(int,args.years.split(':')))
        except ValueError:parser.error('invalid --years')
        if len(years)!=2 or years[0]>years[1]:parser.error('invalid --years')
    state=run_archive(args.archive_root,args.download,args.max_xml_per_run,years)
    if args.candidate_dir and Path(args.candidate_dir).is_dir() and state.get('normalized_count'):
        state=benchmark(args.archive_root,args.candidate_dir,args.max_benchmarks)
    print(json.dumps({'source_status':state.get('source_status'),'normalized_count':state.get('normalized_count',0),
                      'unrecognized_count':state.get('unrecognized_count',0),'cursor':state.get('cursor'),
                      'last_run_processed':state.get('last_run_processed',0),
                      'last_benchmarks_created':state.get('last_benchmarks_created',0)},sort_keys=True))

if __name__=='__main__':main()
