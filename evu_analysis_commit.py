"""Concurrent analysis publication: upload independent stores first; commit catalogs briefly.

Shared catalog locks are *never* held during GRIB conversion, Zarr transfer, or
remote inventory. The acknowledged state is merged under the matching lock,
so concurrent fresh and backfill passes cannot overwrite each other's records.
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
import hashlib
import json
import logging
import os
from pathlib import Path
import shlex
import tempfile

from evu_lane_locks import catalog_lock, item_lock
import publish_transport

LOG = logging.getLogger(__name__)


def _read_state(path):
    try:
        data = json.loads(Path(path).read_text(encoding='utf-8'))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _parallel_upload(jobs, fn, workers):
    """Return (successful jobs/results, failed (job,error)); failure is isolated."""
    good, bad = [], []
    with publish_transport.session():
        if workers <= 1 or len(jobs) < 2:
            for job in jobs:
                try: good.append(fn(job))
                except Exception as exc: bad.append((job, str(exc)))
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {pool.submit(fn, job): job for job in jobs}
                for fut in as_completed(futures):
                    try: good.append(fut.result())
                    except Exception as exc: bad.append((futures[fut], str(exc)))
    return good, bad


def native_commit(a, out, work, cutoff, policy, now, summary, publish_store):
    """Publish verifying analyses from either time lane, never blocking other uploads."""
    import verification_pipeline as v
    out, work = Path(out), Path(work)
    with catalog_lock(out, 'analysis'):
        v.convert.build_catalog(out)
    if a.no_publish:
        LOG.info('Native analysis catalog refreshed locally (publication disabled)')
        return 1 if summary['failed'] else 0
    try:
        remote = v.remote_analysis_inventory(a.publish_host, a.publish_dir)
    except Exception as exc:
        summary['publish_failed'] += 1
        LOG.error('Remote analysis inventory failed; skipping publication: %s', exc)
        return 1
    state_path = out / '.analysis_publish_state.json'
    before = _read_state(state_path)
    catalog = json.loads((out / 'catalog_analysis.json').read_text(encoding='utf-8'))
    entries = v.publishable_analysis_datasets(catalog['datasets'], cutoff, policy.analysis_rules)
    jobs = []
    for entry in entries:
        store = out / entry['path']
        match = v.STORE_RE.fullmatch(store.name)
        if not match or not v.completed_store(store):
            continue
        valid = dt.datetime.strptime(match.group(2), '%Y%m%d%H').replace(tzinfo=dt.timezone.utc)
        # Only upload products owned by this lane. Catalog commits still merge
        # all previously acknowledged stores, including those from the other lane.
        if a.start_hour:
            if not (a.start_hour <= match.group(2) <= a.end_hour):
                continue
        else:
            age = (now - valid).total_seconds() / 3600.0
            maximum = max(a.lookback_hours, a.nohrsc_lookback_hours,
                          a.stageiv_lookback_hours, a.ccpa_lookback_hours)
            if age < a.exclude_recent_hours or age >= maximum:
                continue
        digest = v.checksum(store / '.conversion.json')
        if a.force_publish or before.get(entry['id']) != digest or store.name not in remote:
            jobs.append((entry['id'], store, digest))

    def send(job):
        key, store, digest = job
        # A direct case or a boundary-crossing backfill can request the same
        # store; the tar archive name is shared, so serialize just that store.
        with item_lock(out, 'send_' + store.stem, wait=True):
            publish_store(store, None, work, a.publish_host, a.publish_dir,
                          a.keep_publish_archive, store_arcname='analysis/' + store.name)
        return key, store, digest

    uploaded, failures = _parallel_upload(jobs, send, a.publish_workers)
    # Latency here is relative to the verified valid time, not upstream
    # availability; don't mislabel it as source-to-publication latency.
    published_at = dt.datetime.now(dt.timezone.utc)
    for key, store, digest in uploaded:
        match = v.STORE_RE.fullmatch(store.name)
        if match:
            valid = dt.datetime.strptime(match.group(2), '%Y%m%d%H').replace(tzinfo=dt.timezone.utc)
            LOG.info('NATIVE_PUBLISH_LATENCY store=%s valid=%s acknowledged=%s minutes_after_valid=%.1f',
                     store.name, valid.isoformat(), published_at.isoformat(),
                     (published_at-valid).total_seconds()/60.0)
    summary['published'] += len(uploaded)
    summary['publish_failed'] += len(failures)
    for job, reason in failures:
        LOG.error('Analysis upload failed %s: %s', job[0], reason)

    # Only this phase needs a shared catalog lock. Re-read state, so a fresh
    # completion from another process is not lost to an older backfill pass.
    with catalog_lock(out, 'analysis'):
        state = _read_state(state_path)
        for key, store, digest in uploaded:
            if v.completed_store(store) and v.checksum(store / '.conversion.json') == digest:
                state[key] = digest
        v.atomic_state(state_path, state)  # acknowledgement persists even if catalog SCP fails
        v.convert.build_catalog(out)
        catalog = json.loads((out / 'catalog_analysis.json').read_text(encoding='utf-8'))
        publishable = v.publishable_analysis_datasets(catalog['datasets'], cutoff, policy.analysis_rules)
        ready = []
        for entry in publishable:
            store = out / entry['path']
            if (v.completed_store(store) and
                    state.get(entry['id']) == v.checksum(store / '.conversion.json') and
                    (store.name in remote or entry['id'] in {row[0] for row in uploaded} or
                     entry['id'] not in before)):
                ready.append(entry)
        with tempfile.TemporaryDirectory(prefix='evu-analysis-commit-', dir=str(work)) as tmp:
            staged = Path(tmp) / 'catalog_analysis.json'
            staged.write_text(json.dumps({**catalog, 'datasets': ready}, separators=(',', ':')) + '\n', encoding='utf-8')
            try:
                v.publish_catalog(staged, a.publish_host, a.publish_dir, a.retention_days,
                                  cutoff=now - dt.timedelta(days=a.retention_days),
                                  analysis_rules=policy.analysis_rules, clean_remote=False)
            except Exception as exc:
                summary['publish_failed'] += 1
                LOG.error('Native analysis catalog commit failed: %s', exc)
            else:
                LOG.info('Native analysis catalog committed: %d acknowledged stores (%d transferred)', len(ready), len(uploaded))
    # Expensive retention is owned by the slower backfill lane, independent
    # of the catalog lock. Fresh analysis never waits on remote Zarr deletion.
    if getattr(a, 'exclude_recent_hours', 0) > 0:
        try:
            v.cleanup_remote_analysis(a.publish_host, a.publish_dir, a.retention_days,
                                      now, policy.analysis_rules)
        except Exception as exc:
            summary['publish_failed'] += 1
            LOG.warning('Background remote analysis cleanup failed: %s', exc)
    LOG.info('Verification summary %s', summary)
    return 1 if summary['failed'] or summary['publish_failed'] else 0


def _aligned_fingerprint(store):
    data = sorted((d.name, (d/'0.0.0').stat().st_size, (d/'0.0.0').stat().st_mtime_ns)
                  for d in store.iterdir() if d.is_dir() and (d/'0.0.0').is_file())
    return hashlib.sha256(json.dumps(data).encode('utf-8')).hexdigest()


def aligned_commit(a, root, work, policy):
    """Upload separate aligned valid hours, then merge/commit acknowledged catalog."""
    import aligned_analysis as align
    root, work = Path(root), Path(work)
    with catalog_lock(root, 'aligned'):
        index = align.catalog(root, a.retention_days, policy.analysis_rules)
    if a.no_publish:
        return
    align.validate_publisher(a.publish_host, a.publish_dir)
    state_path = root / '.aligned_publish_state.json'
    state = _read_state(state_path)
    entries = align.readjson(index)['datasets']
    jobs = []
    for entry in entries:
        store = root / entry['path']
        match = align.PATTERN.fullmatch(store.name)
        if not match or (a.since and match.group(2) < a.since) or (a.until and match.group(2) > a.until):
            continue
        try: digest = _aligned_fingerprint(store)
        except OSError: continue
        if state.get(store.name) != digest: jobs.append((store, digest))

    def send(job):
        store, digest = job
        with item_lock(root, 'send_' + store.stem, wait=True):
            # Publish data only; shared catalog is committed below.
            align.publish_stores([store], root, work, a.publish_host, a.publish_dir, 1,
                                 commit_catalog=False)
        return store, digest

    uploaded, failed = _parallel_upload(jobs, send, a.publish_workers)
    for job, exc in failed: LOG.error('Aligned upload failed %s: %s', job[0], exc)
    with catalog_lock(root, 'aligned'):
        latest = _read_state(state_path)
        for store, digest in uploaded:
            try:
                if _aligned_fingerprint(store) == digest: latest[store.name] = digest
            except OSError: pass
        align.atomic_json(state_path, latest)
        index = align.catalog(root, a.retention_days, policy.analysis_rules)
        obj = align.readjson(index)
        ready = []
        for entry in obj['datasets']:
            store = root / entry['path']
            try:
                if latest.get(store.name) == _aligned_fingerprint(store): ready.append(entry)
            except OSError: pass
        with tempfile.TemporaryDirectory(prefix='evu-aligned-commit-', dir=str(work)) as tmp:
            staged = Path(tmp)/'catalog_aligned_analysis.json'
            staged.write_text(json.dumps({**obj, 'datasets': ready}, separators=(',', ':'))+'\n', encoding='utf-8')
            incoming = a.publish_dir + '/.catalog_aligned_analysis.' + str(os.getpid()) + '.incoming'
            publish_transport.run(['scp', str(staged), a.publish_host + ':' + incoming], check=True)
            script = 'set -eu; mv -f ' + shlex.quote(incoming) + ' ' + shlex.quote(a.publish_dir + '/catalog_aligned_analysis.json')
            publish_transport.run(['ssh', a.publish_host, script], check=True)
        LOG.info('Aligned catalog committed: %d acknowledged stores (%d transferred, %d failed)',len(ready),len(uploaded),len(failed))
    if getattr(a, 'until', None):
        try:
            cleanup_aligned_remote(a, root, policy)
        except Exception as exc:
            LOG.warning('Aligned remote retention failed; will retry: %s', exc)
    if failed:
        raise RuntimeError('Aligned upload failures: ' + ', '.join(s.name for (s,_),_ in failed))


def cleanup_aligned_remote(a, root, policy):
    """Backfill-only remote retention; never holds a shared catalog lock."""
    import aligned_analysis as align
    from ai_reference_retention import cutoff as ai_cutoff
    import subprocess
    cutoff = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=a.retention_days)).strftime('%Y%m%d%H%M%S')
    pins = [store.name for store in (Path(root)/'aligned').glob('analysis_*.zarr')
            if store.is_dir() and align.protects_analysis(store.name, policy.analysis_rules)]
    script = r'''
import datetime as d,json,pathlib,re,shutil,sys
root=pathlib.Path(sys.argv[1]);cut=d.datetime.strptime(sys.argv[2],'%Y%m%d%H%M%S').replace(tzinfo=d.timezone.utc)
pins=set(json.loads(sys.argv[3]));products=set(json.loads(sys.argv[4]));ccpa_cut=d.datetime.strptime(sys.argv[5],'%Y%m%d%H%M%S').replace(tzinfo=d.timezone.utc)
if not root.is_absolute() or root.name!='data' or root.is_symlink() or not root.is_dir():
 raise SystemExit('Unsafe remote root')
folder=root/'aligned'
if folder.is_symlink() or not folder.is_dir():raise SystemExit(0)
for x in folder.glob('analysis_*.zarr'):
 m=re.fullmatch(r'analysis_([a-z0-9_]+)_(\d{10})\.zarr',x.name)
 if not m or m.group(1) not in products or x.is_symlink() or not x.is_dir():continue
 t=d.datetime.strptime(m.group(2),'%Y%m%d%H').replace(tzinfo=d.timezone.utc)
 if t<(min(cut,ccpa_cut) if m.group(1) in ('ccpa_1h','ccpa_3h','ccpa_6h') else cut) and x.name not in pins:shutil.rmtree(str(x))
'''
    cmd = ('python3 - ' + shlex.quote(a.publish_dir) + ' ' + shlex.quote(cutoff) + ' ' +
           shlex.quote(json.dumps(pins)) + ' ' + shlex.quote(json.dumps(list(align.PRODUCTS))) + ' ' + shlex.quote(ai_cutoff().strftime('%Y%m%d%H%M%S')))
    subprocess.run(['ssh', a.publish_host, cmd], input=script, text=True, check=True)
