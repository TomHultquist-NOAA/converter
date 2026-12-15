#!/usr/bin/env bash
# v1.5.74 operational evidence collector: read-only, bounded output, no credentials.
set -uo pipefail
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HOURS="${1:-24}"
if [[ ! "$HOURS" =~ ^[0-9]+$ ]] || (( HOURS < 1 || HOURS > 96 )); then
  echo 'Usage: collect_evu_performance.sh [hours 1..96] [output_file]' >&2; exit 2
fi
OUT="${2:-$BASE/evu_performance_$(date -u +%Y%m%d_%H%M%S).txt}"
python3 - "$BASE" "$HOURS" > "$OUT" <<'PY'
import datetime as dt,json,os,re,sys,glob,subprocess
from pathlib import Path
root=Path(sys.argv[1]); hours=int(sys.argv[2]); now=dt.datetime.now(dt.timezone.utc)
since=now-dt.timedelta(hours=hours)
log=root/'logs'
print('EVU operational audit UTC',now.isoformat(),'window_hours',hours,'base',root)
print('READ ONLY. Redact host/user paths if sharing outside your team.\n')
def recent(pattern,limit=200):
    result=[]
    for p in log.glob(pattern):
        try:
            m=dt.datetime.fromtimestamp(p.stat().st_mtime,dt.timezone.utc)
            if m>=since:result.append((m,p))
        except OSError:pass
    return [p for _,p in sorted(result,reverse=True)[:limit]]
def contents(path):
    try:
        with path.open('r',errors='replace') as f:return f.read()[-350_000:]
    except OSError:return ''
print('===== REGIONAL CYCLE/Fast launches =====')
regional=recent('model_incremental_*.log',160)
starts=[]; finishes=[]; retries=[]
for p in reversed(regional):
    txt=contents(p)
    for line in txt.splitlines():
        if 'PRIORITY FAST BEGIN' in line:starts.append(line[-220:])
        if 'PRIORITY FAST END' in line or 'INVOCATION END' in line:finishes.append(line[-220:])
        if 'already running' in line or 'watchdog' in line.lower():retries.append(line[-220:])
print('fast_begins',len(starts),'finished_events',len(finishes),'lock_watchdog_messages',len(retries))
for line in starts[-12:]+finishes[-10:]+retries[-8:]:print(line)
print('\n===== REGIONAL LATEST-CYCLE GRIB/ZARR coverage =====')
# Audit only recent 4 synoptic cycles; each reads small manifests, not GRIB data.
cycle=now.replace(minute=0,second=0,microsecond=0)
cycle=cycle-dt.timedelta(hours=cycle.hour%6)
for k in range(4):
    at=cycle-dt.timedelta(hours=6*k)
    command=[sys.executable,str(root/'audit_regional_horizon.py'),
             '--output-root',str(root/'zarr'),'--date',at.strftime('%Y%m%d'),
             '--cycle',at.strftime('%H'),'--threshold','-1']
    try:
        proc=subprocess.run(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=20)
        print(' '.join((at.strftime('%Y%m%d%H'),'rc='+str(proc.returncode))))
        print('\n'.join((proc.stdout or proc.stderr).splitlines()[:13]))
    except (OSError,subprocess.TimeoutExpired) as exc:print(type(exc).__name__,str(exc)[:120])
print('\n===== PUBLICATION (fast + backfill) =====')
for pattern in ['async_publish_fast_*.log','async_publish_backfill_*.log']:
    times=[]; batches=0; fails=0; scan=[]; done=[]
    for p in recent(pattern,100):
        t=contents(p)
        for line in t.splitlines():
            match=re.search(r'CATALOG DONE family=(\S+) elapsed_seconds=([\d.]+)',line)
            if match:times.append((float(match.group(2)),match.group(1),p.name))
            if 'PUBLISH RUN COMPLETE' in line:
                batches+=1;done.append(line[-180:]);fails+=int((re.search(r'failures=(\d+)',line) or [None,0])[1])
            if 'CATALOG BEGIN' in line and 'changed_stores=0' in line:scan.append(line[-180:])
    print(pattern,'completed_runs',batches,'reported_failures',fails,'zero_delta_catalog_operations',len(scan))
    print('slowest_catalogs',[(round(a,1),b,c) for a,b,c in sorted(times,reverse=True)[:8]])
    for line in done[:2]:print(' ',line)
    # v1.5.84: distinguish local catalog scan, remote install, and ACK timing.
    # A single aggregate elapsed value obscures remote filesystem/SSH stalls.
    phase_seconds={'profiles_local':[],'profiles_remote':[]}
    ack_families={}
    commit_families={}
    for p in recent(pattern,100):
        for line in contents(p).splitlines():
            for label,phrase in (('profiles_local','PROFILES CATALOG LOCAL'),
                                 ('profiles_remote','PROFILES CATALOG REMOTE')):
                if phrase in line:
                    m=re.search(r'elapsed_seconds=([\d.]+)',line)
                    if m:phase_seconds[label].append(float(m.group(1)))
            m=re.search(r'STORE ACK family=(\w+) store=',line)
            if m:ack_families[m.group(1)]=ack_families.get(m.group(1),0)+1
            m=re.search(r'CATALOG WORKER FINISH family=(\w+)',line)
            if m:commit_families[m.group(1)]=commit_families.get(m.group(1),0)+1
    for phase,values in phase_seconds.items():
        if values:
            print(phase,'count',len(values),'max_seconds',round(max(values),1),
                  'mean_seconds',round(sum(values)/len(values),1))
    if ack_families:print('store_ack_by_family',ack_families)
    if commit_families:print('catalog_worker_finishes_by_family',commit_families)
print('\n===== ALL-MODEL LOCAL FRESHNESS / CATALOG COVERAGE =====')
try:
    command=[sys.executable,str(root/'audit_operational_timeliness.py'),'--base',str(root),
             '--cycles','2','--nbm-cycles','2']
    proc=subprocess.run(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=45)
    print('rc',proc.returncode)
    print('\n'.join((proc.stdout or proc.stderr).splitlines()[:55]))
except (OSError,subprocess.TimeoutExpired) as exc:print(type(exc).__name__,str(exc)[:120])
print('\n===== GFS / AI / NBM PROB / VERIFICATION / OBSERVATION CRON RECENCY =====')
for family,pattern in (
    ('gfs','gfs_incremental_*.log'),('ai','ai_incremental_*.log'),
    ('nbm_probability','nbm_prob_*.log'),('refs_probability','refs_prob_*.log'),
    ('nbm_ndfd','nbm_ndfd_*.log'),('verification','multisource_*.log'),
    ('observation','*observations*.log')):
    paths=recent(pattern,160)
    ends=[];failed=[];locked=[];selected=[]
    for p in paths:
        lines=contents(p).splitlines()
        for line in lines:
            lower=line.lower()
            if any(x in lower for x in (' poll end','probs end',' done ',' invocation end','completed exit_status','publish run complete')):
                ends.append(line[-190:])
            if any(x in lower for x in ('traceback','fatal','error:',' error ','outcome=failed','exit_status=1')):
                failed.append((p.name,line[-190:]))
            if 'already running' in lower or 'skipped: prior' in lower:locked.append((p.name,line[-150:]))
            if family=='gfs' and ('selected ' in line or 'GFS task budget' in line):
                selected.append(line[-190:])
    newest=paths[0].name if paths else 'none'
    print('%-16s logs=%-4d newest=%s ends=%d possible_error_lines=%d lock_skips=%d'%(
        family,len(paths),newest,len(ends),len(failed),len(locked)))
    for item in (selected[:2]+ends[:1]):print('  ',item)
    for filename,msg in failed[:2]:print('  possible_error:',filename,msg)
    for filename,msg in locked[:2]:print('  lock:',filename,msg)
print('A missing log can mean an unscheduled/disabled lane or a different log naming pattern, not necessarily a failure.')
print('\n===== NBM/NDFD latest 2 key cycles =====')
slot=now.replace(minute=0,second=0,microsecond=0)
while slot.hour not in (1,7,13,19):slot-=dt.timedelta(hours=1)
try:
    command=[sys.executable,str(root/'audit_nbm_ndfd_status.py'),'--base',str(root),
             '--cycle',slot.strftime('%Y%m%d%H'),'--cycles','2']
    proc=subprocess.run(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=40)
    selected=[]
    for line in (proc.stdout or proc.stderr).splitlines():
        if any(k in line for k in ('=== Cycle',' NBM store',' NDFD store',' t2m ',' apcp3h ',' snow3h ',' ice3h ',
                                   ' apcp ',' ptype ',' u10 ',' v10 ',' snapshot',' acquisition_utc',' F002=')):
            selected.append(line[:190])
    print('rc',proc.returncode,'\n'.join(selected[:70]))
except (OSError,subprocess.TimeoutExpired) as exc:print(type(exc).__name__,str(exc)[:120])
print('\n===== EAGLE Member 000 low tracks (compact metadata only) =====')
for p in sorted((root/'zarr').glob('*eagle_member000*'))[-8:]:
    try:print(p.name,'updated_utc',dt.datetime.fromtimestamp(p.stat().st_mtime,dt.timezone.utc).isoformat())
    except OSError:pass
for p in recent('*track*.log',25):
    selected=[x for x in contents(p).splitlines() if 'eagle_member000' in x or 'E00T' in x]
    for line in selected[-2:]:print(p.name,line[-180:])
print('\n===== SOUNDINGS/RAP warnings =====')
warn=[]
for p in regional[:28]:
    for line in contents(p).splitlines():
        if ('rap_analysis' in line and 'incomplete pressure inventory' in line) or ('sounding' in line.lower() and 'ERROR' in line):warn.append(line[-205:])
print('recent_warnings',len(warn));print('\n'.join(warn[-8:]))
print('\n===== RESOURCE PROCESS SNAPSHOT =====')
try:
    ps=subprocess.run(['ps','-eo','pid,etime,stat,rss,pcpu,args'],stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=10)
    matches=[l for l in ps.stdout.splitlines() if any(q in l for q in ('multi_model_to_zarr_wcoss2.py','evu_async_publisher.py','nbm_ndfd_to_zarr.py','sounding_profiles.py','official_gettrk_pipeline.py','gfs_to_zarr.py','ai_to_zarr.py','nbm_ensemble_products.py')) and 'collect_evu_performance' not in l]
    print('\n'.join(matches[:35]) or '(none)')
except (OSError,subprocess.TimeoutExpired):print('unavailable')
PY
rc=$?
if (( rc != 0 ));then echo 'Audit failed' >&2;exit "$rc";fi
echo "Wrote $OUT"
