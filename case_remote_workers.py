#!/usr/bin/env python3
"""Optional, explicitly configured WCOSS2 shared-filesystem case decode hosts.

No provider tokens or publication rights are passed to remote machines.  This
module is deliberately unavailable to cron: only create_case imports it.
"""
from __future__ import annotations
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess

_HOST = re.compile(r'^[A-Za-z][A-Za-z0-9.-]{0,62}$')
_SCRIPTS = frozenset({'multi_model_to_zarr_wcoss2.py','gfs_to_zarr.py',
                      'ai_to_zarr.py','sounding_profiles.py'})
_BLOCKED_ARGS = frozenset({'--publish','--publish-only','--cleanup-only',
                           '--force-remote-cleanup','--remote-cleanup',
                           '--rights-confirmed','--secrets-file','--token'})

def validate_remote_hosts(raw: str):
    """Opt-in comma-separated short WCOSS2 hostname list; no shell metachars."""
    hosts = tuple(dict.fromkeys(h.strip() for h in (raw or '').split(',') if h.strip()))
    if len(hosts) > 12 or any(not _HOST.fullmatch(h) for h in hosts):
        raise ValueError('CASE_REMOTE_HOSTS must contain <=12 plain hostnames, no SSH options or user@host')
    return hosts


def _ssh(host, remote_script, *, timeout=20):
    return subprocess.run(['ssh','-n','-o','BatchMode=yes','-o','ConnectTimeout=7',
                           '-o','NumberOfPasswordPrompts=0',host, 'sh', '-c', shlex.quote(remote_script)],
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, timeout=timeout, text=True)


def preflight_remote_hosts(hosts, directory, output_root, work_root, policy, python):
    if not hosts: return
    if not shutil.which('ssh'):
        raise ValueError('Optional case remote workers require ssh on coordinator')
    for path in (directory, output_root, work_root, policy, python):
        if not Path(path).is_absolute():
            raise ValueError('Remote case paths must be absolute')
    script = ' && '.join('test '+('-d ' if index<3 else '-f ')+shlex.quote(str(path))
                       for index,path in enumerate((directory,output_root,work_root,policy)))
    script += ' && test -x '+shlex.quote(str(python))
    for host in hosts:
        response=_ssh(host,script)
        if response.returncode:
            raise RuntimeError(f'Case remote host {host} cannot see shared paths or python executable; '
                               f'stderr={response.stderr[-400:]}')


def remote_decode_command(args, host, priority=15):
    """Execute only authorized local-only conversion commands on selected host."""
    if not _HOST.fullmatch(host):
        raise ValueError('Unsafe remote host')
    if len(args)<3 or not Path(args[0]).is_absolute() or not Path(args[1]).is_absolute():
        raise ValueError('Remote worker requires absolute Python and script paths')
    if Path(args[1]).name not in _SCRIPTS or '--no-publish' not in args:
        raise ValueError('Remote workers are restricted to conversion-only native scripts')
    if any(a in _BLOCKED_ARGS for a in args) or any('token' in a.lower() or 'password' in a.lower() for a in args):
        raise ValueError('Unsafe arguments for optional remote conversion worker')
    if Path(args[1]).name in ('ai_to_zarr.py','gfs_to_zarr.py') and '--case-defer-catalog' not in args:
        raise ValueError('Remote AI/GFS conversion must defer catalog publication')
    # On remote jobs, run low priority even if SSH daemon does not inherit the
    # coordinator's nice.  The native per-cycle Zarr locks remain shared.
    command = ['nice', '-n', str(max(5,min(19,int(priority))))] + list(args)
    remote = 'exec '+shlex.join(command)
    return ['ssh','-n','-o','BatchMode=yes','-o','ConnectTimeout=7',
            '-o','NumberOfPasswordPrompts=0',host,'sh','-c',shlex.quote(remote)]
