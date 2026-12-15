#!/usr/bin/env python3
"""Read-only case/retention reconciliation. No deletion or policy modification."""
import argparse,datetime as dt,json,os,re,shlex,subprocess,sys
from pathlib import Path
from retention_policy import load_policy

REMOTE=r'''
import json,sys,os
from pathlib import Path
root=Path(sys.argv[1]);catalogs={};cases=[];errors=[]
for p in sorted(root.glob('catalog*.json')):
    try:
        d=json.loads(p.read_text());es=d.get('datasets')
        if not isinstance(es,list):continue
        paths=[e['path'] for e in es if isinstance(e,dict) and isinstance(e.get('path'),str)]
        catalogs[p.name]=paths
        cases.extend(e['path'] for e in es if isinstance(e,dict) and e.get('is_case') and isinstance(e.get('path'),str))
    except (OSError,ValueError,KeyError,TypeError) as ex:errors.append([p.name,str(ex)[:200]])
stores=[]
for section in ('','analysis','aligned'):
    folder=root/section
    if folder.is_dir() and not folder.is_symlink():
        stores.extend(str(p.relative_to(root)) for p in folder.glob('*.zarr') if p.is_dir() and not p.is_symlink())
s=os.statvfs(str(root));print(json.dumps(dict(catalogs=catalogs,cases=cases,stores=stores,errors=errors,free_bytes=s.f_bavail*s.f_frsize)))
'''

def main():
    a=argparse.ArgumentParser(description=__doc__);a.add_argument('--base',type=Path,default=Path(os.environ.get('EVU_BASE_DIR',os.getcwd())));a.add_argument('--baseline',type=Path,help='Directory containing one saved remote catalog snapshot (not local catalogs)');a.add_argument('--policy',type=Path,help='Candidate protected-case policy; never changed');args=a.parse_args()
    base=args.base.resolve();work=base/'recovery_20261202';host=os.environ.get('PUBLISH_HOST','');root=os.environ.get('PUBLISH_DIR','')
    if not re.fullmatch(r'[\w.-]+@[\w.-]+',host) or not re.fullmatch(r'/[\w./-]+/dynamic_viewer/data',root) or '..' in Path(root).parts:raise SystemExit('Source current converter config first')
    policy_path=args.policy or Path(os.environ.get('PROTECTED_CYCLES_FILE',str(base/'protected_cycles.json')))
    policy=load_policy(policy_path)
    r=subprocess.run(['ssh','-o','BatchMode=yes','-o','ConnectTimeout=20',host,'python3 - '+shlex.quote(root)],input=REMOTE,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=180)
    if r.returncode:raise SystemExit('Remote read-only inventory failed, exit '+str(r.returncode))
    d=json.loads(r.stdout.strip().splitlines()[-1]);paths={p for es in d['catalogs'].values() for p in es};stores=set(d['stores']);baseline={};missing=[];baseline_cases=[]
    if args.baseline:
        for p in sorted(args.baseline.glob('catalog*.json')):
            obj=json.loads(p.read_text());es=obj.get('datasets')
            if not isinstance(es,list):continue
            baseline[p.name]=[e['path'] for e in es if isinstance(e,dict) and isinstance(e.get('path'),str)]
            baseline_cases.extend(e['path'] for e in es if isinstance(e,dict) and e.get('is_case') and isinstance(e.get('path'),str))
        if not baseline:raise SystemExit('No catalog snapshots found in --baseline directory')
        missing=[dict(catalog=cat,path=p) for cat,es in baseline.items() for p in es if p not in set(d['catalogs'].get(cat,[]))]
    # Invoke the existing source-specific retention classifier strictly in preview.
    cmd=[sys.executable,str(base/'rzdm_retention.py'),'--base',str(base),'--protected-cycles-file',str(policy_path),'--publish-host',host,'--publish-dir',root,'--regional-days',os.environ.get('RRFS_RETENTION_DAYS',os.environ.get('RETENTION_DAYS','4')),'--gfs-days',os.environ.get('GFS_RETENTION_DAYS','8'),'--ai-days',os.environ.get('AI_RETENTION_DAYS','14'),'--nbm-days',os.environ.get('NBM_NDFD_RETENTION_DAYS','4'),'--obs-days',os.environ.get('OBS_RETENTION_DAYS','8'),'--details','100']
    preview=subprocess.run(cmd,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=300)
    report={'utc':dt.datetime.now(dt.timezone.utc).isoformat(),'remote_free_bytes':d['free_bytes'],'catalog_counts':{k:len(v) for k,v in d['catalogs'].items()},'inventory_errors':d['errors'],'current_catalog_paths_missing_store':sorted(p for p in paths-stores if p.endswith('.zarr')),'uncataloged_zarr_stores':sorted(stores-paths),'catalog_case_flags':sorted(set(d['cases'])|set(baseline_cases)),'policy_path':str(policy_path),'policy_model_stores':sorted(policy.model_stores),'policy_analysis_rules':list(policy.analysis_rules),'baseline_checked':str(args.baseline) if args.baseline else None,'baseline_missing_catalog_paths':missing,'retention_preview_exit':preview.returncode,'retention_preview':preview.stdout,'warning':'Policy completeness is NOT established by this inventory. Empty policy or absent baseline is not permission to delete. Uncataloged stores may be intentional or in flight. Size per store is not measured; no data deletion is authorized.'}
    os.umask(0o077);work.mkdir(exist_ok=True);path=work/('evu_retention_review_'+dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d_%H%M%SZ')+'.json');path.write_text(json.dumps(report,indent=2,sort_keys=True)+'\n');print('RETENTION REVIEW: '+str(path));print('Read-only preview; no retention enabled.');return 0 if not preview.returncode and not d['errors'] else 1
if __name__=='__main__':sys.exit(main())
