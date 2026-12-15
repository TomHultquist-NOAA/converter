#!/usr/bin/env python3
"""Prepare a copy of the live shell config; only change four explicit settings."""
import argparse
from pathlib import Path
import re

SETTINGS = {'AI_RETENTION_DAYS': '14', 'AI_EAGLE_SOLO_CATCHUP_CYCLES': '56',
            'AI_EAGLE_MEMBER000_CATCHUP_CYCLES': '56', 'AI_EAGLE_ENSEMBLE_CATCHUP_CYCLES': '56'}


def update(text):
    for name, value in SETTINGS.items():
        pat = re.compile(r'^([ \t]*(?:export[ \t]+)?)'+name+r'=[ \t]*([0-9]+|"[0-9]+"|\x27[0-9]+\x27)([ \t]*(?:#.*)?)$',re.M)
        rows = list(pat.finditer(text))
        # A complicated assignment, or multiple assignments, is not guessed at.
        assignments = re.findall(r'^[ \t]*(?:export[ \t]+)?'+name+r'=',text,re.M)
        if len(rows)!=len(assignments) or len(rows)>1:
            raise ValueError('Review nonliteral or duplicate setting: '+name)
        if rows:
            text=pat.sub(lambda m:'export '+name+'='+value+m.group(3),text)
        else:
            text=text.rstrip('\n')+'\nexport '+name+'='+value+'\n'
    return text

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('source',type=Path);p.add_argument('target',type=Path)
    a=p.parse_args()
    if a.source.resolve()==a.target.resolve():p.error('Use a separate staged destination')
    try:a.target.write_text(update(a.source.read_text()))
    except (ValueError,OSError) as e:p.error(str(e))
