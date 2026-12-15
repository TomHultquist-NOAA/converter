#!/usr/bin/env python3
"""Read-only evidence inventory for selected historical model cycles.

This checks actual local files and published-catalog eligibility, not just a
whitelist. A present forecast store may still lack leads or variables; the
report deliberately never labels an unverified full forecast as complete.
Remote RZDM publication and scientific/GRIB completeness require separate
checks on the operational site. Nothing is automatically filled in or assumed.
"""
from __future__ import annotations
import datetime as dt
import json
from pathlib import Path
import re
import tempfile
import os

UTC=dt.timezone.utc
_HOUR=dt.timedelta(hours=1)
_META={'forecast_hour','valid_time','lat','lon','latitude','longitude'}


def _hour_keys(store: Path):
    """Inventory actual chunks, excluding metadata/time coordinates."""
    fields={}
    if (not store.is_dir() or store.is_symlink() or
        not (store/'.zattrs').is_file() or not (store/'.zgroup').is_file()):
        return fields
    for variable in store.iterdir():
        if variable.name in _META or not variable.is_dir() or variable.is_symlink():
            continue
        if not (variable/'.zarray').is_file():
            continue
        hours=set()
        for item in variable.iterdir():
            if not item.is_file() or item.is_symlink():
                continue
            match=re.fullmatch(r'(\d+)\.0(?:\.0)?',item.name)
            if match:
                hours.add(int(match.group(1)))
        if hours: fields[variable.name]=sorted(hours)
    return fields


def _catalog_has(store: Path, root: Path, model: str):
    catalog=root/('catalog_'+model+'.json')
    if not catalog.is_file():return False
    try:
        datasets=json.loads(catalog.read_text(encoding='utf-8')).get('datasets',[])
        return any(entry.get('path')==store.name for entry in datasets if isinstance(entry,dict))
    except (OSError,ValueError,AttributeError):return False


def _store_report(root,model,cycle):
    store=root/f'{model}_{cycle:%Y%m%d_%H}00.zarr'
    fields=_hour_keys(store)
    return {'model':model,'cycle':cycle.strftime('%Y%m%d%H'),
            'store':store.name,'status':'data_present' if fields else 'missing_or_empty',
            'variable_count':len(fields),'forecast_hours_with_chunks':len(set(
                h for hours in fields.values() for h in hours)),
            'first_last_hour':[min((h for hrs in fields.values() for h in hrs),default=None),
                               max((h for hrs in fields.values() for h in hrs),default=None)],
            'variables':{k:len(v) for k,v in sorted(fields.items())},
            'cataloged_locally':_catalog_has(store,root,model)}


def build_report(output_root, selected_by_cycle, now=None, *,
                 analysis_enabled=True, observations_enabled=True,
                 glm_enabled=False, amount_reports_enabled=True, stage_errors=(),
                 glm_warnings=()):
    from retention_policy import SOURCE_PRODUCTS,protected_valid_horizon
    output_root=Path(output_root)
    now=now or dt.datetime.now(UTC)
    model_rows=[]
    valid_hours=set()
    for cycle,models in sorted(selected_by_cycle.items()):
        for model in models:model_rows.append(_store_report(output_root,model,cycle))
        end=min(now.replace(minute=0,second=0,microsecond=0),
                cycle+dt.timedelta(hours=protected_valid_horizon(models)))
        t=cycle
        while t<=end:
            valid_hours.add(t.strftime('%Y%m%d%H'))
            t+=_HOUR
    sorted_hours=sorted(valid_hours)
    analysis={}
    if analysis_enabled:
        for group,products in SOURCE_PRODUCTS.items():
            present={}
            for product in products:
                count=sum(1 for h in sorted_hours if
                          (output_root/'analysis'/f'analysis_{product}_{h}.zarr').is_dir())
                if count:present[product]=count
            analysis[group]={'available_product_hours':present,
                             'requested_valid_hours':len(sorted_hours),
                             'no_products_found':not present}
    observations={}
    if observations_enabled:
        for folder in ('ptype_observations','lightning','spc_reports'):
            count=0
            path=output_root/folder
            if path.is_dir():
                if folder=='spc_reports':
                    # SPC files describe the 12Z–12Z valid-day interval.
                    requested_dates=set((dt.datetime.strptime(h,'%Y%m%d%H')-
                           dt.timedelta(hours=12)).strftime('%y%m%d') for h in sorted_hours)
                    count=sum((path/(day+'.json')).is_file() for day in requested_dates)
                else: count=sum((path/(h+'.json')).is_file() for h in sorted_hours)
            observations[folder]={'files_found':count}
        if amount_reports_enabled:
            for sub in ('hourly','daily'):
                path=output_root/'precip_snow_reports'/sub
                if sub=='daily':
                    keys={h[:8] for h in sorted_hours}
                else:keys=set(sorted_hours)
                observations['precip_snow_reports/'+sub]={'files_found':sum(
                    (path/(key+'.json')).is_file() for key in keys)}
    missing=[m['store'] for m in model_rows if m['status']!='data_present']
    missing_analysis=[group for group,summary in analysis.items()
                      if summary['no_products_found']]
    any_analysis=any(not summary['no_products_found'] for summary in analysis.values())
    uncataloged=[m['store'] for m in model_rows if m['status']=='data_present'
                and not m['cataloged_locally']]
    return {'schema':'omd-evu-case-audit-1','generated_utc':now.isoformat(),
            'scope':'local Zarr and JSON only; no RZDM or raw-GRIB guarantee',
            'status':('stage_failures' if stage_errors else
                      'missing_forecasts' if missing else
                      'missing_all_analysis' if analysis_enabled and sorted_hours and not any_analysis else
                      'catalog_incomplete' if uncataloged else 'data_present_not_scientifically_verified'),
            'model_stores':model_rows, 'missing_or_empty_stores':missing,
            'present_but_uncataloged':uncataloged,
            'analysis_observed':analysis if analysis_enabled else 'skipped',
            'missing_analysis_groups':missing_analysis,
            'glm_stage_warnings':list(glm_warnings),
            'observation_files':observations if observations_enabled else 'skipped',
            'requested_valid_hours':{'count':len(sorted_hours),
                'first':sorted_hours[0] if sorted_hours else None,
                'last':sorted_hours[-1] if sorted_hours else None},
            'stage_errors':list(stage_errors),
            'caveats':['A populated Zarr is not proof all expected leads/fields exist',
                       'Historical NDFD snapshots cannot be reconstructed from the current live feed',
                       'Missing observation source files may be unrecoverable or not published under provider rights',
                       'RZDM/catalog/overlay publication must be checked independently',
                       'No absent scientific product is silently replaced by another source']}


def save_report(report,output_root,cycles):
    root=Path(output_root)/'case_reports'
    root.mkdir(parents=True,exist_ok=True)
    tag=cycles[0].strftime('%Y%m%d%H')+'_'+cycles[-1].strftime('%Y%m%d%H')
    path=root/f'case_{tag}.json'
    fd,tmp=tempfile.mkstemp(prefix='.case-report-',dir=root)
    try:
        with os.fdopen(fd,'w',encoding='utf-8') as stream:
            json.dump(report,stream,indent=2,sort_keys=True)
            stream.write('\n')
            stream.flush();os.fsync(stream.fileno())
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp):os.unlink(tmp)
    return path
