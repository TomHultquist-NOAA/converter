"""Local single-writer catalog commits after independent Zarr transfers.

Only files acknowledged by the transactional .published snapshot are advertised
for stores with a publication state. This prevents the backfill catalog scan
from including chunks still being decoded by the concurrent operational lane.
Legacy stores without snapshots remain cataloged for backward compatibility.
"""
from pathlib import Path
import json
import os
import shlex
import tempfile
import logging

import publish_transport

LOG = logging.getLogger(__name__)


def remote_ready_catalog(catalog, work_root):
    """Produce a private catalog with only acknowledged chunk hours."""
    catalog = Path(catalog)
    root = Path(work_root)
    obj = json.loads(catalog.read_text(encoding='utf-8'))
    ready=[]
    for dataset in obj.get('datasets',[]):
        name=dataset.get('path','')
        if not isinstance(name,str) or '/' in name or not name.endswith('.zarr'):
            # Preserve other catalog shapes, e.g. analysis/aligned metadata.
            ready.append(dataset)
            continue
        state=root/'.published'/(name+'.json')
        if not state.is_file():
            # A genuine legacy store predates the opt-in lane cutover and may
            # already exist on the viewer server without a local upload ledger.
            # An active/new store without a successful upload acknowledgement
            # must NOT be advertised by a concurrent catalog scan.
            cutover = catalog.parent / '.evu_locks' / 'catalog_cutover_v1513.stamp'
            local_store = catalog.parent / name
            if cutover.is_file() and local_store.is_dir():
                try:
                    if local_store.stat().st_mtime_ns >= cutover.stat().st_mtime_ns:
                        LOG.info('Deferring unpublished new store from catalog: %s', name)
                        continue
                except OSError:
                    continue
            ready.append(dataset)
            continue
        try:
            published=json.loads(state.read_text(encoding='utf-8'))
            if published.get('schema')!=1 or published.get('store')!=name:
                raise ValueError('Invalid publication-state schema')
            files=published['files']
            if not isinstance(files,dict):raise ValueError('Invalid files')
        except (OSError,ValueError,TypeError,KeyError) as exc:
            LOG.warning('Ignoring unusable publication state for %s: %s',name,exc)
            # Safer to omit an uncertain entry than advertise uncommitted chunks.
            continue
        fields=[]
        for variable in dataset.get('variables',[]):
            field=variable.get('name')
            if not isinstance(field,str):continue
            hours=[h for h in variable.get('available_hours',[])
                   if isinstance(h,int) and field+'/'+str(h)+'.0.0' in files]
            if hours:fields.append(dict(variable,available_hours=hours))
        if fields:ready.append(dict(dataset,variables=fields))
    obj['datasets']=ready
    return obj


def publish_model_catalog(catalog, work_root, host, remote_dir):
    """Atomically replace one remote viewer catalog after verified store uploads.

    Caller owns the matching family catalog flock from scanning until commit.
    """
    catalog=Path(catalog)
    with tempfile.TemporaryDirectory(prefix='evu-catalog-',dir=str(work_root)) as tmp:
        staged=Path(tmp)/catalog.name
        staged.write_text(json.dumps(remote_ready_catalog(catalog,work_root),
                                     separators=(',',':'))+'\n',encoding='utf-8')
        target='.'+catalog.name+'.'+str(os.getpid())+'.incoming'
        # Catalog JSONs are small; a stalled remote or stale SSH master must
        # not monopolize the publisher for 20 minutes. Failure leaves the
        # per-store journal intact for the next retry; remote installation is
        # a single atomic rename and never publishes a partial JSON file.
        publish_transport.run(['scp',str(staged),host+':'+remote_dir+'/'+target],
                              check=True,timeout=120,retries=2)
        publish_transport.run(['ssh',host,'cd '+shlex.quote(remote_dir)+' && mv -f '+
                               shlex.quote(target)+' '+shlex.quote(catalog.name)],
                              check=True,timeout=120,retries=2)
