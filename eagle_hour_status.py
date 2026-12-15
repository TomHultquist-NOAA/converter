#!/usr/bin/env python3
"""Read-only per-cycle EAGLE manifest summary. No network requests or data writes.

Status does not claim that absent hours are upstream-unavailable unless the
converter actually checked them. Source availability diagnostics can be
correlated with source fingerprints in the AI conversion log.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path

HOURS = tuple(range(0, 385, 6))

def summarize(model, date, cycle, output_root, work_root):
    store_name = '{}_{}_{}00.zarr'.format(model, date, cycle)
    manifest_file = Path(work_root) / 'ai_manifests' / (store_name + '.json')
    records = json.loads(manifest_file.read_text()).get('hours', {}) if manifest_file.is_file() else {}
    counts = Counter()
    rows = []
    for h in HOURS:
        row = records.get(str(h), {})
        status = row.get('status', 'not_checked')
        # Do not conflate remote source missing, failed conversion, and not checked.
        if status not in ('complete','partial','unavailable'):
            status = 'not_checked' if not row else 'other'
        counts[status] += 1
        rows.append({'hour':h,'status':status,'checked_utc':row.get('checked_utc'),
                     'fields':len(row.get('fields',[])),
                     'parts':row.get('parts',{})})
    return {'schema':'evu-eagle-hour-status-1', 'generated_utc':datetime.now(timezone.utc).isoformat(),
            'model':model,'date':date,'cycle':cycle,'total_native_leads':len(HOURS),
            'counts':dict(counts),'f384':rows[-1], 'hours':rows,
            'manifest_found':manifest_file.is_file()}

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--model',choices=('eagle_solo','eagle_member000','eagle_ensemble'),required=True)
    p.add_argument('--date',required=True)
    p.add_argument('--cycle',required=True)
    p.add_argument('--output-root',type=Path,required=True)
    p.add_argument('--work-root',type=Path,required=True)
    a=p.parse_args()
    result=summarize(a.model,a.date,a.cycle,a.output_root,a.work_root)
    output=a.work_root/'eagle_diagnostics'/('{}_{}_{}.json'.format(a.model,a.date,a.cycle))
    output.parent.mkdir(parents=True,exist_ok=True)
    tmp=output.with_name(output.name+'.tmp')
    tmp.write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')
    tmp.replace(output)
    print('EAGLE STATUS {} {} {} complete={} partial={} unavailable={} not_checked={} F384={}'.format(
        a.model,a.date,a.cycle,*[result['counts'].get(k,0) for k in ('complete','partial','unavailable','not_checked')],result['f384']['status']))
if __name__=='__main__':main()
