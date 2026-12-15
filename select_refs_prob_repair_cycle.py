#!/usr/bin/env python3
"""Choose one source-ready, recent REFS probability cycle for opportunistic repair.

Read-only except a tiny atomic round-robin cursor under the work directory.
Invoked AFTER the newest probability run has committed zero new fields;
never starts older backfill ahead of the latest operational cycle.
"""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import tempfile


def eligible_cycles(date, cycle, previous, available):
    base=dt.datetime.strptime(date+cycle,'%Y%m%d%H').replace(tzinfo=dt.timezone.utc)
    candidates=[]
    for step in range(1,previous+1):
        when=base-dt.timedelta(hours=6*step)
        day=when.strftime('%Y%m%d');cc=when.strftime('%H')
        if available(day,cc):candidates.append((day,cc))
    return candidates


def choose_recent_cycle(date,cycle,previous,work,available):
    if not 1<=previous<=3:raise ValueError('Limit previous cycles to 1–3')
    options=eligible_cycles(date,cycle,previous,available)
    if not options:return None
    path=Path(work)/'refs_prob_repair_round_robin.json'
    try:position=int(json.loads(path.read_text()).get('position',0))
    except (OSError,ValueError,TypeError,KeyError):position=0
    selected=options[position%len(options)]
    path.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(prefix='.refs_prob_repair_',suffix='.json',dir=str(path.parent))
    try:
        with os.fdopen(fd,'w',encoding='utf-8') as stream:
            json.dump({'position':position+1,'source_cycle':date+cycle},stream)
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp):os.unlink(tmp)
    return selected


def main():
    import wcoss2_local_sources as local
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--date',required=True);ap.add_argument('--cycle',required=True)
    ap.add_argument('--max-previous',type=int,default=3)
    ap.add_argument('--work-root',required=True)
    args=ap.parse_args()
    def available(day,cc):
        return bool(local.regional('refs_prob',day,cc,1,'prob') and
                    local.regional('refs_spread',day,cc,1,'sprd'))
    choice=choose_recent_cycle(args.date,args.cycle,args.max_previous,args.work_root,available)
    if choice:print(*choice)

if __name__=='__main__':main()
