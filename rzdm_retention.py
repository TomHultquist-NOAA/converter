#!/usr/bin/env python3
"""WCOSS2 driver for read-only-by-default, source-specific RZDM retention.

Invoke with `--apply` only after inspecting the RZDM dry run. Local WCOSS2
Zarr, processing state, and catalog files are never written by this utility.
"""
import argparse
import base64
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys


def main(argv=None):
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument('--base',type=Path,required=True)
    a.add_argument('--protected-cycles-file',type=Path)
    a.add_argument('--publish-host',default=os.environ.get('PUBLISH_HOST','thultquist@rzdm.ncep.noaa.gov'))
    a.add_argument('--publish-dir',default=os.environ.get('PUBLISH_DIR','/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data'))
    a.add_argument('--regional-days',type=int,default=4)
    a.add_argument('--gfs-days',type=int,default=7)
    a.add_argument('--ai-days',type=int,default=int(os.environ.get('AI_RETENTION_DAYS','14')))
    a.add_argument('--nbm-days',type=int,default=4)
    a.add_argument('--obs-days',type=int,default=7)
    a.add_argument('--max-removals',type=int,default=120)
    a.add_argument('--details',type=int,default=40)
    a.add_argument('--apply',action='store_true',help='Opt-in: remove only audited expired remote objects')
    args=a.parse_args(argv)
    base=args.base.expanduser().resolve()
    remote=args.publish_dir
    if not re.fullmatch(r'[A-Za-z0-9_.-]+@[A-Za-z0-9_.-]+',args.publish_host):a.error('Unsafe SSH host')
    if not re.fullmatch(r'/[A-Za-z0-9_./-]+',remote) or '..' in Path(remote).parts or Path(remote).name!='data' or Path(remote).parent.name!='dynamic_viewer':
        a.error('Unsafe RZDM viewer directory')
    for v in (args.regional_days,args.gfs_days,args.ai_days,args.nbm_days,args.obs_days):
        if not 1<=v<=366:a.error('Retention windows must be 1..366 days')
    if not 1<=args.max_removals<=500 or not 0<=args.details<=100:a.error('Invalid limits')
    policyfile=args.protected_cycles_file or base/'protected_cycles.json'
    sys.path.insert(0,str(base))
    from retention_policy import load_policy, ALL_PRODUCTS
    policy=load_policy(policyfile)
    worker=base/'rzdm_remote_retention_worker.py'
    if not worker.is_file() or worker.is_symlink():a.error('Install accompanying remote worker: '+str(worker))
    payload={'retention':{'regional':args.regional_days,'gfs':args.gfs_days,'ai':args.ai_days,
                          'nbm':args.nbm_days,'observations':args.obs_days},
             'protected_models':sorted(policy.model_stores),
             'protected_analysis':[[start,end,list(names)] for start,end,names in policy.analysis_rules],
             'analysis_products':sorted(ALL_PRODUCTS),
             'apply':bool(args.apply),'max_removals':args.max_removals,'detail_limit':args.details}
    encoded=base64.b64encode(json.dumps(payload,separators=(',',':')).encode('utf-8')).decode('ascii')
    # Apply holds the existing profile lock so catalog merges and deletions do
    # not race. Preview is genuinely read-only and creates no remote lock file.
    prefix='flock -w 90 .evu_profiles_catalog.lock ' if args.apply else ''
    command=('cd '+shlex.quote(remote)+' && '+prefix+'python3 - '
        +shlex.quote(remote)+' '+shlex.quote(encoded))
    print('START RZDM-ONLY '+('APPLY' if args.apply else 'READ-ONLY PREVIEW'),flush=True)
    print('WCOSS2 source data will not be changed.',flush=True)
    with worker.open('r',encoding='utf-8') as source:
        result=subprocess.run(['ssh','-o','BatchMode=yes','-o','ConnectTimeout=20',args.publish_host,command],
                              stdin=source,check=False)
    return result.returncode


if __name__=='__main__':sys.exit(main())
