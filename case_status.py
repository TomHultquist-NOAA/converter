#!/usr/bin/env python3
"""Read-only, bounded-I/O status of an OMD EVU historical case run.

A successful subprocess stage means only that its command exited zero.  It
must never be reported as scientific completion of forecast or verification
coverage.  All field/hour figures below are *observed log evidence*, not an
exhaustive inventory of Zarr products or RZDM publication.
"""
from __future__ import annotations

import argparse
from collections import Counter
import datetime as dt
import json
from pathlib import Path
import re
import sys

STAMP = re.compile(r'^\[(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)\]')
START = re.compile(r'^\[[^\]]+\]\s+START\s+(\S+)')
FINISH = re.compile(r'^\[[^\]]+\]\s+(DONE|FAIL|SKIP)\s+(\S+)')
TOTAL = re.compile(r'Executing\s+(\d+)\s+stage\(s\).*?(?:stage logs in\s+([^\)]+))?\)')
HEARTBEAT = re.compile(r'CASE HEARTBEAT:\s+(\d+)/(\d+)\s+stages finished;\s+(\d+)\s+active;\s+(\d+)\s+pending;\s+admission=(\d+)/(\d+)')
FIELDS_GFS = re.compile(r'\b(gfs_v1[67])\s+F(\d{3}):\s+(\d+)\s+fields written\b')
FIELDS_REGIONAL = re.compile(r'\b(rrfs|hrrr|refs_mean|refs_m00[1-5])\s+F(\d{3})\s+complete\s+\((\d+)\s+fields\)')
V17_ARCHIVE = re.compile(r'\bgfs_v17\s+(\d{10})\s+F(\d{3})\s+input=EVS_archive\b')
V17_REALTIME = re.compile(r'\bgfs_v17\s+(\d{10})\s+F(\d{3})\s+input=realtime\b', re.I)
UNAVAILABLE = re.compile(r'\b(gfs_v1[67]|rrfs|hrrr|refs_mean|refs_m00[1-5])\s+F(\d{3})\s+unavailable\b')
PROFILE_DONE = re.compile(r'\b(rrfs|hrrr|refs_mean|gfs_v1[67])\s+(\d{10})\s+F(\d{3}):\s+(\d+)\s+native records\s+\([^)]*\)\s+quality=complete')
SELECTED_ZERO = re.compile(r'\b([a-zA-Z0-9_]+)\s+(?:\d{10}|\d{8}\s+\d{2})\s+selected\s+0(?:/|\s+of\s+)\d+\s+(?:forecast|6-hourly)\s+leads')
PROCESSING_FAILED = re.compile(r'\b(gfs_v1[67]|rrfs|hrrr|refs_mean|refs_m00[1-5])\s+F\d{3}\s+processing failed\b')
MAX_STAGE_BYTES = 131072  # At most 64 KiB from each end of each log.


def _time(value):
    try:
        return dt.datetime.strptime(value, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=dt.timezone.utc)
    except (TypeError, ValueError):
        return None


def family(name):
    if name.startswith('forecast_profiles_') or name.startswith('rap_profiles_'):
        return 'soundings'
    for prefix, label in (('forecast_regional_', 'regional'), ('forecast_gfs_', 'GFS'),
                          ('forecast_ai_', 'AI'), ('native_analysis_', 'analysis'),
                          ('aligned_analysis_', 'analysis')):
        if name.startswith(prefix):
            return label
    if any(name.startswith(prefix) for prefix in ('observations_', 'glm_', 'spc_', 'quantitative_')):
        return 'observations'
    return 'other'


def _log_lines(path):
    """Read bounded portions only, avoiding huge wgrib2 logs/shared FS scans."""
    try:
        size = path.stat().st_size
        with path.open('rb') as stream:
            if size <= MAX_STAGE_BYTES:
                chunks = [stream.read(MAX_STAGE_BYTES)]
            else:
                chunks = [stream.read(MAX_STAGE_BYTES // 2)]
                stream.seek(-MAX_STAGE_BYTES // 2, 2)
                chunks.append(stream.read(MAX_STAGE_BYTES // 2))
        # Do not combine end of the first chunk with start of the tail.
        return [line for chunk in chunks for line in chunk.decode('utf-8', 'replace').splitlines()]
    except OSError:
        return []


def stage_evidence(stage_dir, names):
    evidence = {'stage_logs_examined': 0, 'stage_logs_missing': 0,
                'gfs_v17_archived_source_leads': [], 'gfs_v17_realtime_source_leads': [],
                'written_forecast_hours': [], 'reported_field_writes': 0,
                'completed_native_profile_hours': [], 'unavailable_forecast_hours': [],
                'zero_lead_selection_messages': 0, 'processing_failure_messages': 0,
                'scope': 'bounded first/last 64 KiB per finished stage log; log evidence only'}
    archived, realtime, writes, profiles, unavailable = set(), set(), {}, set(), set()
    for name in sorted(names):
        path = stage_dir / (re.sub(r'[^A-Za-z0-9_.-]', '_', name) + '.log')
        if not path.is_file():
            evidence['stage_logs_missing'] += 1
            continue
        evidence['stage_logs_examined'] += 1
        # Cycle in stage name is the reliable key for gfs/regional field logs.
        match = re.search(r'_(\d{8})_(\d{2})(?:_batch_\d+)?$', name)
        cycle = (match.group(1) + match.group(2)) if match else ''
        for line in _log_lines(path):
            m = V17_ARCHIVE.search(line)
            if m:
                archived.add((m.group(1), int(m.group(2))))
            m = V17_REALTIME.search(line)
            if m:
                realtime.add((m.group(1), int(m.group(2))))
            for pattern in (FIELDS_GFS, FIELDS_REGIONAL):
                m = pattern.search(line)
                if m:
                    key = (m.group(1), cycle, int(m.group(2)))
                    # Repeated log text is not counted twice; an additional
                    # batch may really write more to that hour, so count only
                    # the largest single observed event, not an invented sum.
                    writes[key] = max(writes.get(key, 0), int(m.group(3)))
                    break
            m = PROFILE_DONE.search(line)
            if m:
                profiles.add((m.group(1), m.group(2), int(m.group(3))))
            m = UNAVAILABLE.search(line)
            if m:
                unavailable.add((m.group(1), cycle, int(m.group(2))))
            if SELECTED_ZERO.search(line):
                evidence['zero_lead_selection_messages'] += 1
            if PROCESSING_FAILED.search(line):
                evidence['processing_failure_messages'] += 1
    evidence['gfs_v17_archived_source_leads'] = [{'cycle': c, 'hour': h} for c, h in sorted(archived)]
    evidence['gfs_v17_realtime_source_leads'] = [{'cycle': c, 'hour': h} for c, h in sorted(realtime)]
    evidence['written_forecast_hours'] = [{'model': m, 'cycle': c, 'hour': h, 'fields_in_log': n}
                                           for (m, c, h), n in sorted(writes.items())]
    evidence['reported_field_writes'] = sum(writes.values())
    evidence['completed_native_profile_hours'] = [{'model': m, 'cycle': c, 'hour': h}
                                                   for m, c, h in sorted(profiles)]
    evidence['unavailable_forecast_hours'] = [{'model': m, 'cycle': c, 'hour': h}
                                              for m, c, h in sorted(unavailable)]
    return evidence


def inspect_case(log_path, *, now=None, include_evidence=True):
    """Inspect one saved main log. No lock, network request, or file mutation."""
    log_path = Path(log_path).expanduser().resolve()
    lines = log_path.read_text(encoding='utf-8', errors='replace').splitlines()
    started, finished, active = {}, {}, {}
    expected = None
    stage_dir = None
    latest_heartbeat = None
    first_stamp, last_stamp = None, None
    for line in lines:
        m = STAMP.match(line)
        if m:
            stamp = _time(m.group(1))
            first_stamp = first_stamp or stamp
            last_stamp = stamp
        m = TOTAL.search(line)
        if m:
            expected = int(m.group(1))
            if m.group(2):
                stage_dir = Path(m.group(2).strip()).expanduser()
        m = START.search(line)
        if m:
            name = m.group(1)
            started[name] = stamp if (stamp := _time(STAMP.match(line).group(1))) else None
            active[name] = started[name]
        m = FINISH.search(line)
        if m:
            status, name = m.groups()
            finished[name] = status.lower()
            active.pop(name, None)
        m = HEARTBEAT.search(line)
        if m:
            latest_heartbeat = {'finished': int(m.group(1)), 'total': int(m.group(2)),
                                'active': int(m.group(3)), 'pending': int(m.group(4)),
                                'admission': int(m.group(5)), 'stage_limit': int(m.group(6))}
    now = now or dt.datetime.now(dt.timezone.utc)
    results = {'schema': 'omd-evu-case-status-1', 'run_log': str(log_path),
               'started_utc': first_stamp.isoformat() if first_stamp else None,
               'last_log_utc': last_stamp.isoformat() if last_stamp else None,
               'planned_stages': expected, 'finished_stages': len(finished),
               'outcomes': dict(Counter(finished.values())),
               'running': [{'stage': name, 'family': family(name),
                            'elapsed_seconds': max(0, round((now - when).total_seconds())) if when else None}
                           for name, when in sorted(active.items())],
               'stage_family_outcomes': {}, 'stage_log_directory': str(stage_dir) if stage_dir else None,
               'last_heartbeat': latest_heartbeat,
               'caveat': 'DONE = subprocess exit 0, not recovered data; log counts are lower bounds, not completeness or RZDM evidence.'}
    families = {}
    for name, status in finished.items():
        families.setdefault(family(name), Counter())[status] += 1
    results['stage_family_outcomes'] = {key: dict(value) for key, value in sorted(families.items())}
    if include_evidence and stage_dir and stage_dir.is_dir():
        results['evidence'] = stage_evidence(stage_dir,
                                              [name for name, status in finished.items()
                                               if status in ('done', 'fail')])
    else:
        results['evidence'] = None
    return results


def format_status(report):
    out = [f"Case: {report['run_log']}",
           f"Latest log: {report['last_log_utc'] or 'unknown'}",
           f"Stages finished: {report['finished_stages']}/{report['planned_stages'] or '?'} "
           f"(DONE {report['outcomes'].get('done', 0)}, FAIL {report['outcomes'].get('fail', 0)}, "
           f"SKIP {report['outcomes'].get('skip', 0)})"]
    if report['stage_family_outcomes']:
        out.append('Finished by family: ' + ', '.join(f'{name}={sum(counts.values())}'
                    for name, counts in report['stage_family_outcomes'].items()))
    if report['running']:
        out.append('Active:')
        for item in report['running']:
            duration = (f"{item['elapsed_seconds']}s" if item['elapsed_seconds'] is not None else '?')
            out.append(f"  {item['stage']} ({item['family']}; running {duration})")
    else:
        out.append('Active: none visible in saved log')
    hb = report.get('last_heartbeat')
    if hb:
        out.append(f"Last heartbeat: {hb['pending']} pending; admission {hb['admission']}/{hb['stage_limit']}")
    ev = report['evidence']
    if ev:
        out.append(f"Stage logs scanned: {ev['stage_logs_examined']} "
                   f"({ev['stage_logs_missing']} missing; bounded reads)")
        out.append(f"Observed GFS v17 EVS_archive source leads: {len(ev['gfs_v17_archived_source_leads'])}")
        out.append(f"Unique forecast hours with field-write evidence: {len(ev['written_forecast_hours'])} "
                   f"({ev['reported_field_writes']} fields reported at minimum)")
        out.append(f"Observed native-profile hours complete: {len(ev['completed_native_profile_hours'])}")
        out.append(f"Observed unavailable forecast-hour reports: {len(ev['unavailable_forecast_hours'])}")
        out.append(f"Zero-lead selection messages: {ev['zero_lead_selection_messages']} "
                   '(not proof of already-complete data)')
        if ev['processing_failure_messages']:
            out.append(f"Processing-failure log messages: {ev['processing_failure_messages']}")
    out.append('NOTE: DONE is not evidence of completed forecasts or RZDM publication. '
               'Use the local case completeness inventory and published catalogs separately.')
    return '\n'.join(out)


def main(argv=None):
    parser = argparse.ArgumentParser(description='Read-only historical case status; no GRIB scan or network access')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--log', type=Path, help='Specific WORK_ROOT/case_logs/case_*.log file')
    group.add_argument('--latest', action='store_true', help='Latest local case run (default)')
    parser.add_argument('--work-root', type=Path, default=Path(__file__).resolve().parent/'work',
                        help='Case WORK_ROOT, default: converter directory/work')
    parser.add_argument('--json', action='store_true', help='Machine-readable status')
    parser.add_argument('--no-evidence', action='store_true', help='Read only main case log, never stage logs')
    args = parser.parse_args(argv)
    if args.log:
        path = args.log
    else:
        files = sorted((args.work_root/'case_logs').glob('case_*.log'), key=lambda p: p.stat().st_mtime, reverse=True)
        if not files:
            parser.error('No case logs found; use --log or --work-root')
        path = files[0]
    try:
        report = inspect_case(path, include_evidence=not args.no_evidence)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(format_status(report))
    return 0


if __name__ == '__main__':
    sys.exit(main())
