#!/usr/bin/env python3
"""Bounded, fair selection of older forecast cycles; no writes to data stores.

The caller supplies the same cycle clock as realtime and its existing catch-up
window. Core map chunks are a priority hint, not a completeness certificate.
Every third poll retains ordinary historical rotation, even with a partial run.
"""
import argparse
import sys
from pathlib import Path

HORIZONS = {
    'gfs_v16': tuple(range(0,241,3))+tuple(range(246,385,6)),
    'gfs_v17': tuple(range(0,241,3)),
    **{m:tuple(range(0,end+1,6)) for m,end in
       {'aigfs':384,'aigefs_mean':384,'hgefs_mean':240,'gefs_mean':384,
        'gefs_mean_p25':240,'eagle_solo':384,'eagle_member000':384,'eagle_ensemble':384}.items()},
    'rrfs':tuple(range(85)), 'hrrr':tuple(range(49)),
    'refs_mean':tuple(range(1,61)),
    **{f'refs_m{i:03d}':tuple(range(61)) for i in range(1,6)},
}
FAMILIES = {'gfs':('gfs_v16','gfs_v17'),
            'ai':('aigfs','aigefs_mean','hgefs_mean','gefs_mean','gefs_mean_p25'),
            'regional':('rrfs','refs_mean','refs_m001','refs_m002','refs_m003','refs_m004','refs_m005','hrrr')}

def models_for(family, models):
    if models in ('all','all-with-development'):
        return FAMILIES[family]+(('eagle_solo','eagle_member000','eagle_ensemble') if family=='ai' and models=='all-with-development' else ())
    result=tuple(m.strip() for m in models.split(','))
    if family=='ai' and 'gefs_mean' in result and 'gefs_mean_p25' not in result:
        result+=('gefs_mean_p25',)
    return tuple(m for m in result if m in HORIZONS)

def partial_maps(root, family, models, cycle):
    date, hour=cycle.split()
    hints=[]
    for model in models_for(family,models):
        store=root/f'{model}_{date}_{hour}00.zarr'
        hours=HORIZONS[model]
        # All forecast stores use one spatial chunk per forecast hour for t2m.
        # A partial run has demonstrated some source readiness. Completely
        # absent models (e.g. delayed experiments) still get historical turns.
        fields=('t2m','mslp','refc') if model=='gfs_v16' else ('t2m',)
        if not store.is_dir():
            continue
        missing=[h for h in hours if any(not (store/field/f'{h}.0.0').is_file() for field in fields)]
        present=len(hours)-len(missing)
        if model=='gfs_v16' and missing:
            # Source availability is a hint only; never suppress remote fallback.
            # Inspect just until one exact native GRIB is present.
            import wcoss2_local_sources as native
            ready=any(native.gfs_v16(date,hour,h) is not None for h in missing)
            if ready:
                hints.append(f'{model}={present}/{len(hours)} (local missing lead ready)')
                continue
        if 0<present<len(hours):
            hints.append(f'{model}={present}/{len(hours)}')
    return hints

def choose(root,family,models,cycles,cursor,last_prior=None):
    if not cycles: raise ValueError('empty older-cycle list')
    hints=partial_maps(root,family,models,cycles[0])
    # On every third poll reserve an older-cycle turn. Its rotation advances
    # independently of the two recent-priority turns (no modulo aliasing).
    if hints and last_prior is not None and last_prior!=cycles[0]:
        return 0, 'first recent handoff: '+', '.join(hints)
    if hints and (len(cycles)==1 or cursor%3!=2):
        return 0, 'recent partial core-map coverage: '+', '.join(hints)
    if hints and len(cycles)>1:
        return 1+(cursor//3)%(len(cycles)-1),'reserved historical turn'
    return cursor%len(cycles),'ordinary rotation (no partial recent core-map hint)'

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output-root',type=Path,required=True)
    p.add_argument('--family',choices=FAMILIES,required=True)
    p.add_argument('--models',required=True)
    p.add_argument('--cursor',type=int,required=True)
    p.add_argument('--last-prior',default=None)
    p.add_argument('cycles',nargs='+')
    a=p.parse_args()
    idx,reason=choose(a.output_root,a.family,a.models,a.cycles,a.cursor,a.last_prior)
    print(f'RECENT BACKFILL: {reason}; chosen={a.cycles[idx]}',file=sys.stderr)
    print(idx)

if __name__=='__main__': main()
