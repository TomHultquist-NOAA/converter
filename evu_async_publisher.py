#!/usr/bin/env python3
"""Independent, incremental EVU model publisher (v1.5.58).

Local converter jobs may write new hours while this process uploads previously
committed Zarr chunks. Every store upload uses the existing durable .published
ledger and a per-store advisory publication lock. Catalogs are committed only
AFTER confirmed uploads and are trimmed to acknowledged chunks.

Does not ingest, modify forecast arrays, alter retention, or touch analysis and
observational publication. Intended for separate fast and backfill cron lanes.
"""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
import json
import logging
import os
from pathlib import Path
import re
import sys
import time
import uuid

import multi_model_to_zarr_wcoss2 as regional
from evu_catalog_commit import publish_model_catalog
from evu_lane_locks import catalog_lock
import publish_transport
import perf_monitor

LOG = logging.getLogger('evu_async_publisher')
MODELS = ('rrfs','refs_mean','refs_m001','refs_m002','refs_m003','refs_m004',
          'refs_m005','hrrr','gfs_v16','gfs_v17','aigfs','aigefs_mean',
          'gefs_mean','gefs_mean_p25','hgefs_mean','eagle_solo','eagle_member000','eagle_ensemble',
          'nbm','ndfd')
PROFILE_MODELS = MODELS[:10] + ('rap_analysis',)
# The NBM comparison uses 01/07/13/19 UTC *reference* cycles; all other
# operational models retain 00/06/12/18. A shared synoptic-cycle regex here
# silently dropped every new NBM/NDFD store from asynchronous publication.
SYNOPTIC_CYCLES=('00','06','12','18')
NBM_REFERENCE_CYCLES=('01','07','13','19')
MODEL_RE = re.compile(r'^(?P<model>'+ '|'.join(MODELS) +
                      r')_(?P<date>\d{8})_(?P<cycle>\d{2})00\.zarr$')
PROFILE_RE = re.compile(r'^sounding_(?P<model>'+ '|'.join(PROFILE_MODELS) +
                        r')_(?P<date>\d{8})_(?P<cycle>\d{2})00\.zarr$')
DEFAULT_HOST='thultquist@rzdm.ncep.noaa.gov'
DEFAULT_DIR='/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data'
UTC = dt.timezone.utc


def family_for_model(model):
    if model in MODELS[:8]:return 'regional'
    if model in ('gfs_v16','gfs_v17'):return 'gfs'
    if model in ('nbm','ndfd'):return model
    return 'ai'


def discover(output, retention, protected=(), now=None):
    """Only local, existing model/sounding stores; never analysis/verification."""
    now = now or dt.datetime.now(UTC)
    protected=set(protected)
    jobs=[]
    for store in output.glob('*.zarr'):
        if not store.is_dir() or store.is_symlink():continue
        m=MODEL_RE.fullmatch(store.name)
        p=PROFILE_RE.fullmatch(store.name)
        if not (m or p):continue
        parsed=p or m
        model=parsed.group('model')
        date=parsed.group('date');cycle=parsed.group('cycle')
        # Reject unsupported cycles by model family BEFORE readiness/retention.
        # RAP F000 analyses have 24 distinct hourly reference times. Other
        # sounding families are synoptic, NBM/NDFD use offset references.
        allowed=(tuple(f'{hour:02d}' for hour in range(24))
                 if p and model == 'rap_analysis' else
                 NBM_REFERENCE_CYCLES if model in ('nbm','ndfd') else SYNOPTIC_CYCLES)
        if cycle not in allowed:continue
        family='profiles' if p else family_for_model(model)
        try:instant=dt.datetime.strptime(date+cycle,'%Y%m%d%H').replace(tzinfo=UTC)
        except ValueError:continue
        cutoff_days=retention.get('regional',4) if family=='profiles' and model in MODELS[:8] else retention.get(
            'gfs',7) if family=='profiles' else retention.get(family,7)
        saved=(store.name in protected or (p and store.name[9:] in protected))
        if not saved and instant < now-dt.timedelta(days=cutoff_days):continue
        # Do not transfer half-created stores or empty future reservations.
        if family=='profiles':
            ready=(store/'.hours').is_dir() and any((store/'.hours').glob('*.json'))
        elif family in ('nbm','ndfd'):
            ready=(store/'.zattrs').is_file() and any(
                field.is_dir() and any(field.glob('*.0.0'))
                for field in store.iterdir() if field.name in ('t2m','dpt2m','sky','wspd10','ceil','vis'))
        else:
            ready=(store/'processed'/'0').is_file() and (store/'.zattrs').is_file()
        if ready:jobs.append((family,model,instant,store))
    return jobs


def split_lanes(jobs,lane,latest_per_model=2):
    """Fast lane publishes newest two cycles per model, independently of backfill."""
    groups=defaultdict(list)
    for job in jobs:groups[(job[0],job[1])].append(job)
    chosen=[]
    for model_jobs in groups.values():
        ordered=sorted(model_jobs,key=lambda item:item[2],reverse=True)
        # Six RAP hourly analyses represent six hours, while two conventional
        # sounding cycles cover twelve hours. Keep RAP fresh without forcing
        # older recovery into a slow, low-capacity backfill lane immediately.
        fresh_count=max(latest_per_model,6) if ordered[0][1]=='rap_analysis' else latest_per_model
        chosen.extend(ordered[:fresh_count] if lane=='fast' else ordered[fresh_count:])
    priority={model:index for index,model in enumerate(MODELS)}
    return sorted(chosen,key=lambda item:(-item[2].timestamp(),priority.get(item[1],99),item[0]))


def select_jobs_for_lane(discovered,lane,only_rap_hour=None):
    """Keep cron's normal selection; optional manual RAP recovery is exact."""
    if only_rap_hour:
        if not re.fullmatch(r'\d{10}',only_rap_hour):
            raise ValueError('--only-rap-hour must be YYYYMMDDHH UTC')
        try: dt.datetime.strptime(only_rap_hour,'%Y%m%d%H')
        except ValueError as exc:raise ValueError('Invalid RAP UTC hour') from exc
        discovered=[job for job in discovered if job[1]=='rap_analysis' and
                    job[2].strftime('%Y%m%d%H')==only_rap_hour]
    return split_lanes(discovered,lane)


def is_pending(job,work):
    """O(number of Zarr field dirs), not O(number of Zarr data chunks)."""
    store=job[3]
    state=work/'.published'/(store.name+'.json')
    if not state.is_file():return True
    try:
        payload=json.loads(state.read_text())
        if (payload.get('schema')!=1 or payload.get('store')!=store.name
            or not isinstance(payload.get('files'),dict)):return True
        signature=regional._published_directory_signature_from_files(store,payload['files'])
        return signature is None or payload.get('directory_signature')!=signature
    except (OSError,ValueError,TypeError,AttributeError):return True


def retry_ready(job,work,interval):
    path=work/'.async_publisher_retries'/(job[3].name+'.json')
    if not path.is_file():return True
    try:
        obj=json.loads(path.read_text())
        return time.time()-float(obj['time'])>=interval
    except (ValueError,TypeError,KeyError,OSError):return True


def record_retry(job,work,failed):
    path=work/'.async_publisher_retries'/(job[3].name+'.json')
    if not failed:
        if path.is_file():path.unlink()
        return
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+'.%d.tmp'%os.getpid())
    tmp.write_text(json.dumps({'time':time.time(),'error_type':failed})+'\n')
    os.replace(str(tmp),str(path))


# v1.5.58: each transfer gets its own crash-recoverable catalog journal.
# The old <family>.flag markers are read for one-time legacy recovery, but new
# runs NEVER generate them: a bare flag provided no store identifiers and
# forced a full scan of every retained Zarr on each catalog retry.
# Unique filenames make registrations non-blocking across fast and backfill.
# Only an acknowledged/failed entry that was already terminal at the start of
# a successful catalog commit may be deleted. A concurrent new writer (or a
# writer that finishes during the commit) therefore cannot lose its retry.
CATALOG_FAMILIES=frozenset(('regional','gfs','ai','profiles','nbm','ndfd'))
# Reconcile viewer-critical model and sounding metadata before expensive GFS/AI
# catalogs. No per-family journal is dropped when a lock is busy.
CATALOG_PRIORITY=('regional','profiles','nbm','ndfd','ai','gfs')

class CatalogBusy(RuntimeError):
    """Another legitimate catalog owner is active; defer rather than block."""


def _journal_write(path,payload):
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    try:
        tmp.write_text(json.dumps(payload,separators=(',',':'))+'\n',encoding='utf-8')
        os.replace(str(tmp),str(path))
    finally:
        if tmp.is_file():tmp.unlink()


def register_catalog_retry(job,work):
    family,model,_,store=job
    if family not in CATALOG_FAMILIES or '/' in store.name or not store.name.endswith('.zarr'):
        raise ValueError('Invalid catalog journal family/store')
    token=uuid.uuid4().hex
    path=work/'.async_publisher_catalog_retry'/family/(store.name+'.'+token+'.json')
    payload={'schema':1,'family':family,'store':store.name,'token':token,
             'state':'started','registered_unix':time.time()}
    _journal_write(path,payload)
    return path


def finish_catalog_retry(path,state):
    if state not in ('ready','failed'):raise ValueError('Invalid journal terminal state')
    payload=json.loads(path.read_text(encoding='utf-8'))
    payload['state']=state
    _journal_write(path,payload)


def _journal_snapshot(work,family):
    folder=work/'.async_publisher_catalog_retry'/family
    result=[]
    for path in sorted(folder.glob('*.json')) if folder.is_dir() else ():
        if path.is_symlink():raise ValueError('Unsafe publication retry symlink: '+str(path))
        obj=json.loads(path.read_text(encoding='utf-8'))
        name=obj.get('store')
        parsed=PROFILE_RE.fullmatch(name) if isinstance(name,str) else None
        if parsed is None and isinstance(name,str):parsed=MODEL_RE.fullmatch(name)
        if parsed and name.startswith('sounding_') and parsed.group('model') != 'rap_analysis' \
                and parsed.group('cycle') not in SYNOPTIC_CYCLES:
            parsed = None
        expected='profiles' if parsed and name.startswith('sounding_') else (
            family_for_model(parsed.group('model')) if parsed else None)
        if (obj.get('schema')!=1 or obj.get('family')!=family or expected!=family
            or obj.get('state') not in ('started','ready','failed')
            or not isinstance(obj.get('token'),str) or len(obj['token'])!=32
            or not path.name.startswith(name+'.'+obj['token'])):
            raise ValueError('Invalid publication journal entry: '+str(path))
        result.append((path,obj))
    return result


def _catalog_journal_families(work):
    root=work/'.async_publisher_catalog_retry'
    result=set()
    for family in CATALOG_FAMILIES:
        if (root/(family+'.flag')).is_file():result.add(family)
        folder=root/family
        if folder.is_dir() and any(folder.glob('*.json')):result.add(family)
    return result


# An in-flight job can finish its upload/ledger ACK while a different
# publisher is committing the family's catalog. Do NOT delete its 'started'
# journal in that brief interval: the uploader still needs to mark it ready.
# Crash recovery may eventually clear an abandoned 'started' journal, but
# only after a conservative grace period and verified per-store ACK.
STARTED_JOURNAL_RECOVERY_SECONDS=6*3600


def _terminal_retry_safe_to_clear(obj,output,work):
    if obj['state'] in ('ready','failed'):return True
    if obj['state']!='started':return False
    try:age=time.time()-float(obj['registered_unix'])
    except (KeyError,TypeError,ValueError):return False
    if age<STARTED_JOURNAL_RECOVERY_SECONDS:return False
    # The original uploader should be gone by now. If it crashed after its
    # remote install and ledger ACK, catalog reconciliation may retire it.
    # Do not clear unacknowledged uploads or still-dirty stores.
    store=output/obj['store']
    if not store.exists():return True
    return not is_pending((obj['family'],None,None,store),work)


def reconcile_catalog_family(family,output,work,host,remote,retention,protected,
                             protected_file=None):
    """Exactly-once pending journal cleanup, while permitting parallel uploads.

    The outer cross-process lock is distinct from the normal family catalog
    lock inside commit_catalogs(). A competing publisher re-reads the journal
    AFTER taking this lock rather than committing an already-completed retry.
    """
    if family not in CATALOG_FAMILIES:raise ValueError('Invalid catalog family')
    root=work/'.async_publisher_catalog_retry'
    with catalog_lock(output,'async_retry_'+family,wait=False) as acquired:
        if not acquired:
            LOG.info('CATALOG DEFER family=%s busy=async_retry_%s (journal retained)',family,family)
            return False
        # Do not spend minutes rescanning a family for another process's
        # actively uploading 'started' records. They become actionable when
        # the uploader marks them ready/failed, or after conservative orphan
        # recovery. This also eliminates the ACK->journal race entirely.
        pending=[(path,obj) for path,obj in _journal_snapshot(work,family)
                 if obj['state'] in ('ready','failed') or
                 (obj['state']=='started' and
                  _terminal_retry_safe_to_clear(obj,output,work))]
        legacy=root/(family+'.flag')
        if not pending and not legacy.is_file():return False
        # A legacy v1.5.57 flag has no store identity. Reconcile once using
        # the old complete scan, then remove it. New journals always select
        # only the store names explicitly registered before transfer.
        targets=tuple(sorted({output/obj['store'] for _,obj in pending}))
        if legacy.is_file():targets=()
        LOG.info('CATALOG BEGIN family=%s changed_stores=%d recovery=%s',
                 family,len(targets),'legacy_full' if legacy.is_file() else 'targeted')
        begin=time.monotonic()
        commit_catalogs({family},output,work,host,remote,retention,protected,
                        protected_file,changed_stores=targets)
        # Commit succeeded. Remove only those terminal records seen before
        # scanning. In particular, a new ready record written DURING catalog
        # publication must survive for the next invocation.
        cleared=0
        for path,obj in pending:
            if not _terminal_retry_safe_to_clear(obj,output,work):continue
            try:current=json.loads(path.read_text(encoding='utf-8'))
            except FileNotFoundError:continue
            if current==obj:
                path.unlink()
                cleared+=1
        if legacy.is_file():legacy.unlink()
        LOG.info('CATALOG DONE family=%s elapsed_seconds=%.2f cleared_retries=%d',
                 family,time.monotonic()-begin,cleared)
        return True


@perf_monitor.timed_task('async_model_publish',lambda args,kwargs:args[0][3].name,include_metrics=False)
def publish_store(job,work,host,remote):
    family,model,init,store=job
    begin=time.monotonic()
    stamp=(store/'processed'/'0') if family not in ('profiles','nbm','ndfd') else store
    try:source_age=max(0.0,time.time()-stamp.stat().st_mtime)
    except OSError:source_age=None
    if family=='profiles':
        import sounding_profiles
        sounding_profiles.web_permissions(store)
    # Shared per-store lock and acknowledged-file ledger live in regional._publish_delta.
    regional._publish_delta(store,None,work,host,remote,publish_mode='async_incremental')
    elapsed=time.monotonic()-begin
    LOG.info('PUBLISHED store=%s elapsed_seconds=%.1f source_age_seconds=%s',
             store.name,elapsed,round(source_age,1) if source_age is not None else '-')
    perf_monitor.record_event('async_publish_store_result',model=model,store=store.name,
        family=family,elapsed_seconds=round(elapsed,3),source_age_seconds=source_age)
    return family


def _profile_catalog_with_acknowledged_hours(output,work,changed=None):
    """Filter sounding hours against the transferred files, not only local stamps."""
    import sounding_profiles
    # A UUID-scoped destination is required: simultaneous fast and backfill
    # publishers must never overwrite each other's pending profile snapshot.
    # The regular local catalog remains the atomic cache for unchanged stores.
    path=work/('evu_profiles_snapshot_'+uuid.uuid4().hex+'.json')
    refresh_opts={}
    if changed:
        refresh_opts['only_stores']=changed
    try:
        sounding_profiles.refresh_catalog(output,published_only=True,
            published_work=work,destination=path,isolated_snapshot=True,**refresh_opts)
        obj=json.loads(path.read_text())
    finally:
        path.unlink(missing_ok=True)
    filtered=[]
    # The remote profile publisher atomically merges changed entries into the
    # existing catalog. For a targeted ACK journal, avoid re-reading every
    # retained sounding ledger on each fast publication. Recovery and legacy
    # full scans still advertise the complete acknowledged inventory.
    changed_names=({Path(store).name for store in changed} if changed else None)
    for item in obj.get('datasets',[]):
        name=item['path']
        if changed_names is not None and name not in changed_names:
            continue
        profile_match = PROFILE_RE.fullmatch(name)
        if (not profile_match or (profile_match.group('model') != 'rap_analysis'
                                  and profile_match.group('cycle') not in SYNOPTIC_CYCLES)):
            continue
        state=work/'.published'/(name+'.json')
        try:files=json.loads(state.read_text())['files']
        except (OSError,ValueError,KeyError,TypeError):continue
        complete=[]
        for hour in item.get('available_hours',[]):
            if not isinstance(hour,int):continue
            if ('.hours/%03d.json'%hour not in files or
                any(field+'/%d.0.0.0'%hour not in files for field in ('t','td','u','v'))):
                continue
            complete.append(hour)
        if not complete:continue
        entry=dict(item,available_hours=complete)
        entry['optional_available_hours']={key:[h for h in hours if h in complete and
                                                 key+'/%d.0.0.0'%h in files]
                                           for key,hours in item.get('optional_available_hours',{}).items()}
        filtered.append(entry)
    obj['datasets']=filtered
    # Use an invocation-unique catalog, so direct converter publication cannot
    # overwrite this staging file while its transfer is underway.
    import tempfile
    fd,target=tempfile.mkstemp(prefix='evu_profiles_',suffix='.json',dir=str(work))
    with os.fdopen(fd,'w') as output_file:
        json.dump(obj,output_file,separators=(',',':'))
        output_file.write('\n')
    return Path(target)


def commit_catalogs(families,output,work,host,remote,retention,protected,protected_file=None,
                    changed_stores=()):
    """Commit catalog *after* successful per-store upload acknowledgement."""
    # Only the acknowledged stores from this invocation need costly hour scans.
    # An absent/damaged catalog cache triggers each family's existing full scan.
    changed_stores=tuple(changed_stores)
    if 'regional' in families:
        with catalog_lock(output,'regional',wait=False) as acquired:
            if not acquired: raise CatalogBusy('regional catalog owned by another writer')
            local_started=time.monotonic()
            catalogs=regional.scan_stores(output,retention_days=retention['regional'],
                                          protected_stores=protected,
                                          only_stores=changed_stores or None)
            LOG.info('REGIONAL CATALOG LOCAL elapsed_seconds=%.2f changed_stores=%d catalogs=%d',
                     time.monotonic()-local_started,len(changed_stores),len(catalogs))
            remote_started=time.monotonic()
            try:
                for catalog in catalogs.values():
                    publish_model_catalog(catalog,work,host,remote)
            finally:
                LOG.info('REGIONAL CATALOG REMOTE elapsed_seconds=%.2f catalogs=%d',
                         time.monotonic()-remote_started,len(catalogs))
    if 'gfs' in families:
        import gfs_to_zarr
        with catalog_lock(output,'gfs',wait=False) as acquired:
            if not acquired: raise CatalogBusy('gfs catalog owned by another writer')
            explicit=gfs_to_zarr.explicit_case_stores(protected_file) if protected_file else None
            gfs_to_zarr.scan_stores(output,protected,retention['gfs'],explicit,
                                    only_stores=changed_stores or None)
            gfs_to_zarr.publish_catalogs_only(output,work,host,remote)
    if 'ai' in families:
        import ai_to_zarr
        with catalog_lock(output,'ai',wait=False) as acquired:
            if not acquired: raise CatalogBusy('ai catalog owned by another writer')
            catalogs=ai_to_zarr.scan_stores(output,protected,retention['ai'],
                                             only_stores=changed_stores or None)
            for catalog in set(catalogs.values()):
                publish_model_catalog(catalog,work,host,remote)
    if 'nbm' in families or 'ndfd' in families:
        import nbm_ndfd_to_zarr
        for model in ('nbm','ndfd'):
            if model in families:
                nbm_ndfd_to_zarr.commit_catalog(output,work,model,host,remote)
    if 'profiles' in families:
        import profile_catalog_publish
        with catalog_lock(output,'profiles_async',wait=False) as acquired:
            if not acquired: raise CatalogBusy('profiles catalog owned by another writer')
            began=time.monotonic()
            catalog=_profile_catalog_with_acknowledged_hours(output,work,
                                                               changed=changed_stores or None)
            LOG.info('PROFILES CATALOG LOCAL elapsed_seconds=%.2f changed_stores=%d bytes=%d',
                     time.monotonic()-began,len(changed_stores),catalog.stat().st_size)
            began_remote=time.monotonic()
            try:
                profile_catalog_publish.publish(catalog,host,remote)
            finally:
                LOG.info('PROFILES CATALOG REMOTE elapsed_seconds=%.2f',
                         time.monotonic()-began_remote)
                catalog.unlink()


def run(args):
    output=Path(args.output_root).resolve();work=Path(args.work_root).resolve()
    if not output.is_dir() or output.is_symlink():raise ValueError('Missing or unsafe Zarr output root')
    if not work.is_dir() or work.is_symlink():raise ValueError('Missing or unsafe work root')
    if args.max_stores<1 or args.max_stores>128:raise ValueError('Invalid work budget')
    if args.workers<1 or args.workers>12:raise ValueError('Invalid publish workers')
    catalog_workers=getattr(args,'catalog_workers',4)
    if not 1 <= catalog_workers <= 6:raise ValueError('Invalid catalog worker count (1..6)')
    retention={'regional':args.rrfs_retention,'gfs':args.gfs_retention,
               'ai':args.ai_retention,'nbm':args.nbm_retention,'ndfd':args.nbm_retention}
    protected=()
    if args.protected_cycles_file.is_file():
        protected=regional.load_protected_cycles(args.protected_cycles_file)
    elif not args.dry_run:
        raise ValueError('Protected-cycle policy file unavailable: '+str(args.protected_cycles_file))
    discovery_started=time.monotonic()
    # Manual single-hour RAP recovery filters *before* fast/backfill partition;
    # normal cron calls use the unchanged all-model discovery path.
    candidates=select_jobs_for_lane(discover(output,retention,protected),args.lane,
                                    getattr(args,'only_rap_hour',None))
    discovery_elapsed=time.monotonic()-discovery_started
    pending=[job for job in candidates if is_pending(job,work) and retry_ready(job,work,args.retry_seconds)]
    signature_elapsed=time.monotonic()-discovery_started-discovery_elapsed
    selected=pending[:args.max_stores]
    LOG.info('lane=%s candidates=%d dirty=%d selected=%d threads=%d discover_seconds=%.2f signature_seconds=%.2f',
             args.lane,len(candidates),len(pending),len(selected),args.workers,
             discovery_elapsed,signature_elapsed)
    for family,model,instant,store in selected:
        LOG.info('%s %s %s', 'WOULD PUBLISH' if args.dry_run else 'PUBLISH', family,store.name)
    if args.dry_run:return 0
    if os.environ.get('NO_PUBLISH','0')=='1':
        LOG.warning('NO_PUBLISH=1: all remote publication disabled')
        return 0
    regional.validate_publisher(args.publish_host,args.publish_dir)
    failures=0
    # Register durable, independent per-store retry entries before uploads.
    # These entries survive process crashes and can be reconciled by another
    # publisher invocation without a global archive scan.
    journals={job:register_catalog_retry(job,work) for job in selected}
    remaining=defaultdict(int)
    for job in selected:remaining[job[0]]+=1
    early_families=frozenset(('regional','profiles','nbm','ndfd'))

    # Catalog commits can take minutes on a busy RZDM filesystem.  NEVER
    # perform one synchronously in the as_completed() upload ACK loop: it
    # prevents acknowledged, already-transferred chunks in unrelated model
    # families from becoming catalog-eligible until that slow commit returns.
    # Separate per-family catalog workers retain the existing cross-process
    # locks/journals, while uploads and their ACKs continue independently.
    def commit_family(family):
        started=time.monotonic()
        try:
            changed=reconcile_catalog_family(family,output,work,args.publish_host,
                         args.publish_dir,retention,protected,args.protected_cycles_file)
            LOG.info('CATALOG WORKER FINISH family=%s changed=%s elapsed_seconds=%.2f',
                     family,changed,time.monotonic()-started)
            return True
        except CatalogBusy as exc:
            LOG.info('CATALOG DEFER family=%s reason=%s elapsed_seconds=%.2f (journal retained)',
                     family,exc,time.monotonic()-started)
            return True
        except Exception:
            LOG.exception('Catalog publication failed for %s after %.1f seconds',
                          family,time.monotonic()-started)
            return False

    with publish_transport.session():
        with ThreadPoolExecutor(max_workers=catalog_workers) as catalogs:
            catalog_futures={}
            catalog_attempts=[]
            ack_generation=defaultdict(int)
            scheduled_generation=defaultdict(int)

            def schedule_catalog(family):
                # A family catalog may be running while more uploads finish.
                # Each new ACK remains in its durable journal until a later
                # pass; never start competing same-family commits here.
                previous=catalog_futures.get(family)
                if previous is not None and not previous.done():
                    return
                LOG.info('CATALOG SCHEDULE family=%s independent_of_upload_acks=1',family)
                task=catalogs.submit(commit_family,family)
                catalog_futures[family]=task
                scheduled_generation[family]=ack_generation[family]
                catalog_attempts.append((family,task))

            with ThreadPoolExecutor(max_workers=args.workers) as uploads:
                futures={uploads.submit(publish_store,job,work,args.publish_host,args.publish_dir):job
                         for job in selected}
                for future in as_completed(futures):
                    job=futures[future]
                    acknowledged=False
                    try:
                        future.result()
                        # ACK immediately, even if an unrelated family is
                        # stuck in SSH transport, a remote flock, or metadata.
                        finish_catalog_retry(journals[job],'ready')
                        record_retry(job,work,None)
                        LOG.info('STORE ACK family=%s store=%s',job[0],job[3].name)
                        acknowledged=True
                        ack_generation[job[0]]+=1
                    except Exception as exc:
                        failures+=1
                        LOG.exception('Store publication failed: %s',job[3].name)
                        try:finish_catalog_retry(journals[job],'failed')
                        except Exception:LOG.exception('Cannot finalize retry journal: %s',job[3].name)
                        record_retry(job,work,type(exc).__name__)
                    family=job[0]
                    remaining[family]-=1
                    # Publish the first ACK *before* waiting for every store
                    # in a family. Previously one slow REFS member upload
                    # could hold the RRFS/mean catalogs until the last member
                    # completed. Reconcile further ACKs as workers free up.
                    if acknowledged and family in early_families:
                        LOG.info('PROGRESSIVE CATALOG READY family=%s remaining=%d',
                                 family,remaining[family])
                        schedule_catalog(family)
            # Recovery journals and late families start as soon as uploads
            # finish, not after a possibly slow early catalog finishes.
            pending_families=_catalog_journal_families(work)
            for family in CATALOG_PRIORITY:
                if family in pending_families and family not in catalog_futures:
                    schedule_catalog(family)
            # Join previously scheduled commits before checking the journal:
            # ACKs recorded while a commit was scanning must receive a final
            # trailing pass. This is necessary even if the first commit
            # succeeded, because it may have snapshotted only one store.
            for family,task in tuple(catalog_attempts):
                if not task.result():
                    failures+=1
            trailing=[]
            for family in CATALOG_PRIORITY:
                # Only a newly ACKed store after the most recent catalog
                # task was scheduled requires a trailing pass. All existing
                # recovery journals were already considered above. Journals
                # from other processes remain crash-recoverable by the next
                # publisher poll, without repeatedly committing unchanged
                # catalogs in this invocation.
                if ack_generation[family]>scheduled_generation[family]:
                    LOG.info('TRAILING CATALOG RECONCILE family=%s',family)
                    trailing.append((family,catalogs.submit(commit_family,family)))
            for family,task in trailing:
                if not task.result():
                    failures+=1
    LOG.info('PUBLISH RUN COMPLETE lane=%s failures=%d elapsed_seconds=%.1f',
             args.lane,failures,time.monotonic()-discovery_started)
    return 1 if failures else 0


@perf_monitor.monitored('async_model_publisher')
def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--lane',choices=('fast','backfill'),required=True)
    p.add_argument('--output-root',type=Path,required=True)
    p.add_argument('--work-root',type=Path,required=True)
    p.add_argument('--publish-host',default=os.environ.get('PUBLISH_HOST',DEFAULT_HOST))
    p.add_argument('--publish-dir',default=os.environ.get('PUBLISH_DIR',DEFAULT_DIR))
    p.add_argument('--protected-cycles-file',type=Path,required=True)
    p.add_argument('--max-stores',type=int,default=24)
    p.add_argument('--workers',type=int,default=2)
    p.add_argument('--catalog-workers',type=int,default=4)
    p.add_argument('--retry-seconds',type=int,default=300)
    p.add_argument('--rrfs-retention',type=int,default=4)
    p.add_argument('--gfs-retention',type=int,default=7)
    p.add_argument('--ai-retention',type=int,default=int(os.environ.get('AI_RETENTION_DAYS','14')))
    p.add_argument('--nbm-retention',type=int,default=4)
    p.add_argument('--only-rap-hour',help='Target exactly one RAP F000 valid hour YYYYMMDDHH; default is all model stores')
    p.add_argument('--dry-run',action='store_true')
    a=p.parse_args(argv)
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    return run(a)

if __name__=='__main__':sys.exit(main())
