#!/usr/bin/env python3
"""Shared stdlib-only research archive JSON and atomic SSH publication helpers.

Contains no surface-low detection, gridded input reads, or scheduled processing.
Migrated from the legacy low_track_pipeline.py for official gettrk and
convection research archival compatibility.
"""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shlex
import subprocess

UTC=timezone.utc

def atomic_json(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    blob=(json.dumps(data,sort_keys=True,indent=2,allow_nan=False)+'\n').encode()
    if path.is_file() and path.read_bytes()==blob:return False
    tmp=path.with_name('.'+path.name+'.tmp.'+str(os.getpid()))
    tmp.write_bytes(blob)
    os.replace(tmp,path)
    os.chmod(path,0o644)
    return True

def stamp(value):
    return datetime.fromisoformat(str(value).replace('Z','+00:00')).astimezone(UTC)

def iso(value):return value.strftime('%Y-%m-%dT%H:%M:%SZ')

def publish(host,remote_root,localfiles,batched=False):
    if not localfiles:return
    if not re.fullmatch(r'[\w.@-]+',host):raise ValueError('Invalid SSH host')
    if not remote_root.startswith('/') or '\n' in remote_root:raise ValueError('Invalid remote path')
    remote=remote_root.rstrip('/')+'/low_tracks'
    subprocess.run(['ssh',host,'mkdir -p -- '+shlex.quote(remote)+' && chmod 755 '+shlex.quote(remote)],check=True)
    if batched:
        # One repair may republish hundreds of small per-cycle JSON files.
        # Upload into the same filesystem and atomically rename each file;
        # avoid two new SSH sessions *per JSON* in this manual recovery mode.
        if any(not re.fullmatch(r'[A-Za-z0-9_.-]+\.json',p.name) for p in localfiles):
            raise ValueError('Unexpected low-track publication filename')
        stage=remote+'/.incoming_low_tracks_'+str(os.getpid())
        subprocess.run(['ssh',host,'mkdir -p -- '+shlex.quote(stage)],check=True)
        for start in range(0,len(localfiles),120):
            group=localfiles[start:start+120]
            subprocess.run(['scp','-q']+[str(p) for p in group]+[host+':'+stage+'/'],check=True)
            # stage paths and remote are fully shell-quoted; only expected .json
            # files enter this dedicated, per-process staging directory.
            cmd=('set -e; for p in '+shlex.quote(stage)+'/*.json; do '
                 '[ -f "$p" ] || continue; name="${p##*/}"; '
                 'mv -f -- "$p" '+shlex.quote(remote)+'/"$name"; '
                 'chmod 644 -- '+shlex.quote(remote)+'/"$name"; done')
            subprocess.run(['ssh',host,cmd],check=True)
        subprocess.run(['ssh',host,'rmdir -- '+shlex.quote(stage)],check=True)
        return
    for path in localfiles:
        # Atomic remote publication of JSON so an active browser never sees a partial response.
        tmp=remote+'/.tmp_'+path.name+'_'+str(os.getpid())
        subprocess.run(['scp',str(path),host+':'+tmp],check=True)
        subprocess.run(['ssh',host,'mv -f -- '+shlex.quote(tmp)+' '+shlex.quote(remote+'/'+path.name)+
                        ' && chmod 644 '+shlex.quote(remote+'/'+path.name)],check=True)
