#!/usr/bin/env python3
"""Create or extend preserved multi-model case studies.

Dry-run by default. Recovers models and verifying analyses/observations in
small, family-aware batches without reserving global operational cron locks.
Requires no new Python packages beyond the existing converter.
"""
from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, nullcontext
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from dataclasses import dataclass
from typing import Callable
import re
import threading
import shutil

from case_run_logging import CaseRunLogging, run_streaming_subprocess
from retention_policy import (MODELS, GFS_MODELS, AI_MODELS, ALL_PROTECTED_MODELS,
                              LEGACY_PROTECTED_MODELS, REFS_ENSEMBLE_MODELS, NBM_MODELS,
                              valid_model_cycle, protected_valid_horizon, load_policy, policy_from_data)
import publish_transport
import perf_monitor
from case_resource_governor import CaseResourceGovernor

UTC = dt.timezone.utc
FORMAT = '%Y%m%d%H'
# Forecast horizon depends on the selected model families, not on the regional RRFS.
# Keep in sync with gfs_to_zarr.HOURS / ai_to_zarr.MAX_HOUR.
AI_CASE_MAX_HOUR = {'aigfs': 384, 'aigefs_mean': 384, 'hgefs_mean': 240,
                    'gefs_mean': 384, 'gefs_mean_p25': 240, 'eagle_solo': 384, 'eagle_member000': 384, 'eagle_ensemble': 384}
GLOBAL_CASE_DEFAULTS = GFS_MODELS + tuple(m for m in AI_MODELS if m not in ('eagle_solo','eagle_member000','eagle_ensemble'))

MAX_CYCLES = 124       # 31 days of 6-hour initialization cycles
MAX_WINDOW_HOURS = 6    # Small, resumable hourly backfill units yield to real-time work.

# For historical cases, explicitly supplied CLI flags override the local
# incremental configuration.  CASE_* variables can tune a case without
# increasing the load of the recurring cron workflow.  The other names are
# shared with the two cron wrappers.
CASE_WORKER_DEFAULTS = {
    # Do not inherit production INCREMENTAL_WORKERS/PUBLISH_WORKERS: it is
    # unsafe to let an operational tuning change turn archival work into an
    # equally aggressive producer. An explicit CASE_* setting/CLI may opt in.
    'workers': (4, ('CASE_WORKERS',)),
    'aligned_workers': (1, ('CASE_ALIGNED_WORKERS',)),
    'sounding_workers': (2, ('CASE_SOUNDING_WORKERS',)),
    'stage_workers': (4, ('CASE_STAGE_WORKERS',)),
    'publish_workers': (1, ('CASE_PUBLISH_WORKERS',)),
}



def default_converter_config(directory: Path) -> Path:
    """Resolve the shared config, preferring the converter-wide filename."""
    override = os.environ.get('CONVERTER_CONFIG_FILE')
    if override:
        return Path(override).expanduser()
    legacy_override = os.environ.get('INCREMENTAL_CONFIG_FILE')
    if legacy_override:
        return Path(legacy_override).expanduser()
    current = directory / 'converter_config.sh'
    legacy = directory / 'incremental_model_config.sh'
    return current if current.exists() or not legacy.exists() else legacy


def read_worker_config(config_path: Path) -> dict[str, str]:
    """Load shared operational settings in an isolated shell subprocess.

    The operators' configuration can contain shell constructs, so use Bash's
    source semantics rather than an incomplete shell-assignment parser.  Run
    in a child process, never import credentials or apply configuration
    side-effects to the caller, and never echo source-file contents.
    """
    names = tuple(dict.fromkeys([name for _, aliases in CASE_WORKER_DEFAULTS.values()
                                  for name in aliases] + [
        'RETENTION_DAYS', 'CASE_RETENTION_DAYS', 'NO_PUBLISH', 'MODELS',
        'PUBLISH_HOST', 'PUBLISH_DIR', 'PROTECTED_CYCLES_FILE',
        'OUTPUT_ROOT', 'WORK_ROOT', 'PTYPE_OBS_SECRETS_FILE',
        'GLM_ENABLED', 'GLM_CASE_ENABLED', 'GLM_LOOKBACK_HOURS',
        'GLM_WORKERS', 'GLM_PUBLISH', 'EVU_PERF_ENABLED',
        'EVU_PERF_SAMPLE_SECONDS', 'EVU_PERF_RETENTION_DAYS', 'EVU_PERF_LOG_DIR',
        'GFS_V17_BASE_DIR', 'GFS_V17_ARCHIVE_DIR', 'AI_SOURCE_MODE', 'AI_NOMADS_FALLBACK',
        'SURFACE_WEATHER_OUTPUT_ROOT', 'SURFACE_WEATHER_MAX_POINTS',
        'OFFICIAL_GETTRK_ROOT', 'OFFICIAL_TRACK_ARCHIVE_ROOT',
        'OFFICIAL_TRACK_BACKUP_ROOT', 'OFFICIAL_TRACK_WORK_ROOT',
        'OFFICIAL_TRACK_STAGE_WORKERS', 'OFFICIAL_TRACK_STAGE_TOTAL_WORKERS',
        'WGRIB2_BIN', 'METAR_AMOUNT_SOURCE', 'METAR_PRECIP_ENABLED',
        'METAR_PRECIP_RIGHTS_CONFIRMED', 'PRECIP_SNOW_REPORT_PUBLISH',
        'COCORAHS_ENABLED', 'EVU_CASE_YIELD_ENABLED',
        'EVU_CASE_YIELD_COOLDOWN_SECONDS', 'EVU_PRIORITY_REQUEST_TTL_SECONDS',
        'NBM_NDFD_ENABLED', 'REFS_PROB_PUBLISH', 'NBM_PROB_PUBLISH',
        'EVU_CONCURRENT_LANES', 'EVU_CASE_NICE', 'EVU_CASE_POLL_SECONDS',
        'CASE_PROFILE_STAGE_LIMIT', 'CASE_PUBLISH_STAGE_LIMIT',
        'CASE_REMOTE_HOSTS', 'CASE_HOST_SLOTS', 'CASE_ADAPTIVE_THROTTLE']))
    if not config_path.exists():
        return {name: os.environ[name] for name in names if os.environ.get(name)}
    if not config_path.is_file():
        raise ValueError(f'Worker configuration is not a regular file: {config_path}')
    shell = (
        'set -a; source "$1" >/dev/null || exit 1; shift; '
        'for key in "$@"; do printf "%s=%s\\0" "$key" "${!key-}"; done'
    )
    # Bash printf interprets \0 as a NUL separator.  stdout is deliberately
    # restricted to our allowlist; stderr is not copied into user-facing logs.
    result = subprocess.run(['bash', '-c', shell, 'case-worker-config',
                             str(config_path), *names], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, check=False)
    if result.returncode:
        raise ValueError(f'Unable to source worker configuration: {config_path}')
    parsed = {}
    for item in result.stdout.split(b'\0'):
        if not item: continue
        key, sep, value = item.partition(b'=')
        if not sep: continue
        name = key.decode('ascii', errors='replace')
        if name in names and value:
            parsed[name] = value.decode('utf-8')
    return parsed


def resolve_worker_settings(args: argparse.Namespace, settings: dict[str, str]) -> dict[str, str]:
    """CLI > explicit CASE_* setting > deliberately small built-in default."""
    sources = {}
    for arg_name, (fallback, aliases) in CASE_WORKER_DEFAULTS.items():
        if getattr(args, arg_name, None) is not None:
            sources[arg_name] = 'CLI'
            continue
        for name in aliases:
            if name in settings:
                raw = settings[name].strip()
                try:
                    value = int(raw)
                except ValueError as exc:
                    raise ValueError(f'Invalid integer {name}={raw!r} in worker configuration') from exc
                # Older installed configs often still contain CASE_WORKERS=18
                # and CASE_STAGE_WORKERS=4. Cap those inherited values to the
                # safe low-priority defaults; deliberate CLI overrides retain
                # control of higher concurrency for an offline machine.
                bounded = min(value, fallback)
                setattr(args, arg_name, bounded)
                sources[arg_name] = (name if bounded == value else
                                     f'{name} capped {value}->{bounded}')
                break
        else:
            setattr(args, arg_name, fallback)
            sources[arg_name] = 'built-in'
    return sources


def resolve_glm_settings(args: argparse.Namespace, settings: dict[str, str]) -> None:
    """Read optional GLM settings from the same shared converter/case config."""
    def flag(name: str, default: int) -> int:
        raw = str(settings.get(name, default)).strip()
        if raw not in ('0', '1'):
            raise ValueError(f'{name} must be 0 or 1, not {raw!r}')
        return int(raw)

    args.glm_enabled = bool(flag('GLM_ENABLED', 0))
    # A manual case explicitly requests matching observations. GLM_CASE_ENABLED
    # remains a legacy toggle for scheduled backfill, not case completeness.
    args.glm_case_enabled = True
    args.glm_publish = flag('GLM_PUBLISH', 1)
    try:
        args.glm_workers = int(str(settings.get('GLM_WORKERS', '4')).strip())
    except ValueError as exc:
        raise ValueError('GLM_WORKERS must be a positive integer') from exc
    if args.glm_workers < 1:
        raise ValueError('GLM_WORKERS must be a positive integer')
    args.glm_workers = min(args.glm_workers, 1)  # Historical GLM is serial.



def parse_cycle(value: str) -> dt.datetime:
    if not isinstance(value, str) or len(value) != 10 or not value.isdigit():
        raise ValueError('Cycle must be YYYYMMDDHH in UTC')
    try:
        timestamp = dt.datetime.strptime(value, FORMAT).replace(tzinfo=UTC)
    except ValueError as exc:
        raise ValueError('Invalid UTC date/cycle: ' + value) from exc
    if timestamp.hour not in (0, 1, 6, 7, 12, 13, 18, 19):
        raise ValueError('Supported model cycles initialize at 00/06/12/18 or 01/07/13/19 UTC')
    return timestamp


def selected_cycles(value: str) -> list[dt.datetime]:
    """Comma-separated exact initialization times; duplicates forbidden."""
    raw = [part.strip() for part in value.split(',')]
    if not raw or len(raw) > MAX_CYCLES or len(set(raw)) != len(raw):
        raise ValueError('Supply 1–124 distinct cycles in --cycles')
    return sorted(parse_cycle(part) for part in raw)


# These IDs are the actual viewer model-set identifiers, including the
# dynamically added REFS/NBM probability panels. No extra or unrelated
# probability products are pulled into a selected set.
VIEWER_MODEL_SETS = {
    'rrfs-refs': MODELS,
    'gfs-versions': GFS_MODELS,
    'ai-models': ('aigfs','aigefs_mean','hgefs_mean','gefs_mean',
                  'gefs_mean_p25','gfs_v16','eagle_solo','eagle_ensemble','eagle_member000'),
    'refs-probs': ('refs_prob','refs_mean','refs_spread'),
    'nbm-ndfd': ('nbm','ndfd'),
    'nbm-probs': ('nbm_prob','nbm','nbm_spread'),
}


def model_set_ids(value: str) -> tuple[str, ...]:
    keys = [v.strip() for v in value.split(',')]
    if not keys or any(key not in VIEWER_MODEL_SETS for key in keys):
        raise ValueError('Invalid --model-sets; choose ' + ', '.join(VIEWER_MODEL_SETS))
    return tuple(dict.fromkeys(m for key in keys for m in VIEWER_MODEL_SETS[key]))


def models_for_cycles(cycles, selected):
    """Select only genuine initialization hours; reject entirely unused IDs."""
    mapping = {cyc: tuple(m for m in selected if valid_model_cycle(m, cyc.strftime('%H')))
               for cyc in cycles}
    if any(not models for models in mapping.values()):
        raise ValueError('Selected cycle has no compatible model set; use 00/06/12/18 for regional/GFS/AI, 01/07/13/19 for NBM')
    unused = set(selected) - {m for models in mapping.values() for m in models}
    if unused:
        raise ValueError('Selected cycle hours cannot initialize requested models: ' + ', '.join(sorted(unused)))
    return mapping

def cycles_between(begin: dt.datetime, end: dt.datetime) -> list[dt.datetime]:
    if begin > end or (end-begin) > dt.timedelta(hours=6*(MAX_CYCLES-1)):
        raise ValueError('Cycle range must be ascending and contain no more than 124 cycles')
    result = []
    current = begin
    while current <= end:
        result.append(current)
        current += dt.timedelta(hours=6)
    return result


def chunk_hours(begin: dt.datetime, end: dt.datetime):
    """Split inclusive hourly valid-time range into API-safe 168-hour batches."""
    current = begin
    while current <= end:
        last = min(end, current+dt.timedelta(hours=MAX_WINDOW_HOURS-1))
        yield current, last
        current = last+dt.timedelta(hours=1)


def model_ids(value: str) -> tuple[str, ...]:
    """Resolve explicit model families without changing legacy `all` semantics.

    `all` continues to mean all REGIONAL models so existing case commands
    never unexpectedly download multiple 15-day global cycles.
    """
    groups = {
        'all': MODELS, 'regional': MODELS, 'gfs': GFS_MODELS,
        'ai': tuple(m for m in AI_MODELS if m not in ('eagle_solo','eagle_member000','eagle_ensemble')),
        'global': GLOBAL_CASE_DEFAULTS,
        'all-operational': MODELS + GLOBAL_CASE_DEFAULTS,
        'all-supported': ALL_PROTECTED_MODELS,
        **VIEWER_MODEL_SETS,
    }
    selected = groups.get(value)
    if selected is None:
        selected = tuple(dict.fromkeys(x.strip() for x in value.split(',')))
    if not selected or any(x not in ALL_PROTECTED_MODELS for x in selected):
        raise ValueError('Invalid --models; use regional/gfs/ai/global/all-operational or explicit model IDs')
    return tuple(selected)


def model_case_horizon(models: tuple[str, ...]) -> int:
    """Highest available lead for case verification and derived observations."""
    return protected_valid_horizon(models)


def case_valid_windows(selected_by_cycle, cutoff):
    """Inclusive union of requested verification hours; do not backfill gaps."""
    spans = sorted((cyc, min(cyc+dt.timedelta(hours=model_case_horizon(models)),cutoff))
                   for cyc,models in selected_by_cycle.items() if cyc<=cutoff)
    merged = []
    for begin,end in spans:
        if not merged or begin>merged[-1][1]+dt.timedelta(hours=1):
            merged.append((begin,end))
        else:
            merged[-1]=(merged[-1][0],max(end,merged[-1][1]))
    return merged


def case_window_batches(windows):
    for begin,end in windows:
        yield from chunk_hours(begin,end)


def model_families(models):
    return (tuple(m for m in models if m in MODELS),
            tuple(m for m in models if m in GFS_MODELS),
            tuple(m for m in models if m in AI_MODELS))


def updated_policy(data: dict, cycles: list[dt.datetime], models: tuple[str, ...],
                   selected_by_cycle=None) -> dict:
    """Preserve every old pin/rule and merge model coverage without duplicates."""
    if not isinstance(data, dict) or data.get('schema') != 'omd-evu-protected-cycles-1':
        raise ValueError('Unexpected protected-cycles schema')
    current = data.get('protected_cycles')
    if not isinstance(current, list):
        raise ValueError('Missing protected_cycles array')
    target = {c.strftime('%Y%m%d_%H'): tuple(selected_by_cycle[c] if selected_by_cycle else models)
              for c in cycles}
    merged = []
    found = set()
    for entry in current:
        if isinstance(entry, str):
            key = entry
            current_models = set(LEGACY_PROTECTED_MODELS)
        else:
            key = entry['date'] + '_' + entry['cycle']
            current_models = set(entry.get('models', LEGACY_PROTECTED_MODELS))
        if key in target:
            found.add(key)
            combined = current_models | set(target[key])
            if isinstance(entry, str):
                merged.append(entry if combined == current_models else
                              { 'date': key[:8], 'cycle': key[-2:],
                                'models': [x for x in ALL_PROTECTED_MODELS if x in combined]})
            elif combined == set(LEGACY_PROTECTED_MODELS):
                merged.append(entry if combined == current_models else key)
            elif combined == current_models:
                merged.append(entry)  # Preserve existing model ordering/idempotence.
            else:
                merged.append({**entry, 'models': [x for x in ALL_PROTECTED_MODELS if x in combined]})
        else:
            merged.append(entry)
    for key in sorted(target):
        if key in found:
            continue
        case_models = target[key]
        if set(case_models) == set(LEGACY_PROTECTED_MODELS):
            merged.append(key)
        else:
            date, hour = key.split('_')
            merged.append({'date': date, 'cycle': hour, 'models': list(case_models)})
    return {**data, 'protected_cycles': merged}


def save_protection(path: Path, modified: dict):
    """Back up and atomically replace only a validated operational JSON file."""
    if path.is_symlink() or not path.is_file():
        raise ValueError('Operational protected_cycles.json must already exist (not a symlink)')
    original = path.read_bytes()
    if json.loads(original) == modified:
        return False
    # Timestamped backups preserve the immediately preceding operational list
    # on every edit, not merely the first invocation of the case utility.
    backup = path.with_name(path.name + '.case-backup-' +
        dt.datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ'))
    fd, temporary = tempfile.mkstemp(prefix='.protected-backup-', dir=str(path.parent))
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(original)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, backup)
    finally:
        if os.path.exists(temporary): os.unlink(temporary)
    fd, temporary = tempfile.mkstemp(prefix='.protected-case-', dir=str(path.parent))
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            json.dump(modified, stream, indent=2)
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary): os.unlink(temporary)
    load_policy(path)  # Check updated file before any model/analysis operations.
    return True



def _protected_entry_key(entry):
    if isinstance(entry, str):
        return entry
    return entry['date'] + '_' + entry['cycle']


def _retirement_plan(data: dict, cycles):
    """Compute an exact no-deletion policy diff, honoring shared reference stores."""
    current = policy_from_data(data)
    targets = {cyc.strftime('%Y%m%d_%H') for cyc in cycles}
    matches = [entry for entry in data['protected_cycles']
               if _protected_entry_key(entry) in targets]
    found = {_protected_entry_key(e) for e in matches}
    missing = sorted(targets - found)
    remaining = [e for e in data['protected_cycles']
                 if _protected_entry_key(e) not in targets]
    future = {**data, 'protected_cycles': remaining}
    after = policy_from_data(future)
    # Full-store keys genuinely losing protection. Some GFSv16 F000
    # reference cycles are shared by other case windows and must remain pinned.
    removed_stores = sorted(current.model_stores - after.model_stores)
    shared_stores = sorted((current.model_stores & after.model_stores))
    protected_keys = {_protected_entry_key(e) for e in remaining}
    released_keys = sorted(found)
    windows = []
    for e in matches:
        key = _protected_entry_key(e)
        models = e.get('models', list(LEGACY_PROTECTED_MODELS)) if isinstance(e, dict) else list(LEGACY_PROTECTED_MODELS)
        start = dt.datetime.strptime(key, '%Y%m%d_%H').replace(tzinfo=UTC)
        last = start + dt.timedelta(hours=protected_valid_horizon(models))
        windows.append((key, models, start, last))
    return dict(changed=future, found=released_keys, missing=missing,
                windows=windows, removed_stores=removed_stores,
                shared_stores=shared_stores, protected_keys=protected_keys,
                independent_analysis=len(data.get('protected_analysis', [])),
                before=current, after=after)


def retire_cases(args, cycles, script_directory):
    """Preview/release only protection. The existing retention jobs do all purging."""
    protected = args.protected_cycles_file
    if protected.is_symlink() or not protected.is_file():
        raise ValueError('Missing or unsafe operational protected_cycles.json')

    def display(plan):
        print('CASE RETIREMENT (no files are deleted, no RZDM connections)')
        print('Operational policy: ' + str(protected))
        for key, models, start, last in plan['windows']:
            print(f'  RELEASE {key} UTC: {len(models)} model(s): {",".join(models)}')
            print(f'    Verification protection window: {start:%Y%m%d%H}..{last:%Y%m%d%H} UTC')
        if plan['missing']:
            print('  NOT FOUND (no change): ' + ', '.join(plan['missing']))
        print(f'  Forecast/sounding model-store keys losing explicit protection: {len(plan["removed_stores"])}')
        for store in plan['removed_stores'][:24]: print('    ' + store)
        if len(plan['removed_stores']) > 24: print(f'    ... and {len(plan["removed_stores"])-24} more')
        print(f'  Remaining explicit protected cycles: {len(plan["protected_keys"])}')
        print(f'  Independent protected-analysis rules unchanged: {plan["independent_analysis"]}')
        print('  Shared GFS reference stores and overlapping analysis windows retain protection where required.')
        print('  Other case windows and analysis protections are not removed or shortened.')
        print('  Unprotected data become eligible for normal LOCAL and RZDM retention when age limits are exceeded.')
        print('  No immediate deletion occurs. Separate research archives are untouched.')

    # Preview never writes a lock or any operational file.
    if not args.confirm_retire:
        load_policy(protected)
        data = json.loads(protected.read_text(encoding='utf-8'))
        plan = _retirement_plan(data, cycles)
        display(plan)
        print('PREVIEW ONLY: to remove protection, repeat with --confirm-retire (after active case jobs finish).')
        return 0

    lock_dir = case_lock_directory(args, script_directory)
    # Fail fast, rather than waiting indefinitely while the hours-long case
    # recovery holds the same case-instance lock. This does not block cron.
    with open(lock_dir/'.historical_case_instance.lock', 'a+') as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError('Historical case recovery is active; finish it before retiring cycles') from exc
        load_policy(protected)
        data = json.loads(protected.read_text(encoding='utf-8'))
        plan = _retirement_plan(data, cycles)
        display(plan)
        if plan['missing']:
            raise ValueError('Refusing partial retirement: some requested cycles were not protected: '+', '.join(plan['missing']))
        if not plan['found']:
            print('No protected cycles matched; no files changed.')
            return 0
        updated = save_protection(protected, plan['changed'])
        print('RETIREMENT COMPLETE: protection updated with timestamped JSON backup.' if updated
              else 'No change: all requested cycles already retired.')
        print('Normal local and remote retention will clean up eligible expired Viewer products; research archives unaffected.')
        return 0


def utc_now():
    return dt.datetime.now(UTC)


_case_governor = None

def _clear_case_governor():
    global _case_governor
    _case_governor = None


def command(args: list[str], *, dry_run: bool, env: dict | None = None) -> int:
    log_path = getattr(_stage_log, 'path', None)
    stage_name = getattr(_stage_log, 'stage_name', '') or ''
    if log_path is None:
        print('  $ ' + ' '.join(args), flush=True)
    if dry_run:
        return 0
    # Check admission before EVERY actual converter invocation, not merely
    # before a stage that may run many bounded forecast-hour jobs.
    guard = (_case_governor.slot(stage_name, args) if _case_governor else nullcontext())
    host = getattr(_stage_log, 'host', 'local')
    if host != 'local':
        # Never send any credentials, publication, metadata reconciliation,
        # analysis, observations or arbitrary commands to remote workers.
        from case_remote_workers import remote_decode_command
        executable = remote_decode_command(args, host, getattr(_stage_log, 'case_nice', 15))
    else:
        executable = args
    with guard:
        if log_path is None:
            return run_streaming_subprocess(executable, env=env, stage_name=stage_name)
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, 'O_NOFOLLOW', 0)
        with os.fdopen(os.open(log_path, flags, 0o600), 'a', encoding='utf-8') as stream:
            stream.write('  $ ' + ' '.join(args) + (f' [host={host}]' if host != 'local' else '') + '\n')
            stream.flush()
            return subprocess.run(executable, check=False, env=env,
                                  stdout=stream, stderr=subprocess.STDOUT).returncode


def run_case_batches(jobs: list[list[str]]) -> int:
    """Proceed from the last successful native chunk on every rerun."""
    for job in jobs:
        result = command(job, dry_run=False)
        if result:
            return result
    return 0


def group_forecast_hours(first: int, last: int, width: int, step: int = 1):
    """Nonoverlapping lead groups for bounded historical decoder stages."""
    hours = list(range(first, last + 1, step))
    for pos in range(0, len(hours), width):
        batch = hours[pos:pos+width]
        yield f'{batch[0]}-{batch[-1]}'


def zarr_chunk_count(store: Path) -> int:
    """Cheap progress metric used only to stop idle NBM recovery repeats."""
    if not store.is_dir():
        return 0
    total = 0
    for directory in store.iterdir():
        if directory.is_dir() and not directory.is_symlink():
            total += sum(bool(re.fullmatch(r'\d+\.0(?:\.0)?', child.name))
                         for child in directory.iterdir() if child.is_file())
    return total


def run_bounded_nbm(job: list[str], stores: list[Path], max_passes: int = 100) -> int:
    """Iterative NBM/NDFD/probability repair; stop on 3 no-progress passes.

    Native retry ledgers and Zarr chunks make every pass idempotent. A dry
    spell must not result in dozens of repeated remote probes; unresolved
    fields remain explicitly incomplete in the case report.
    """
    dry = 0
    for iteration in range(max_passes):
        before = sum(zarr_chunk_count(store) for store in stores)
        rc = command(job, dry_run=False)
        if rc:
            return rc
        after = sum(zarr_chunk_count(store) for store in stores)
        if after > before:
            dry = 0
        else:
            dry += 1
        if dry >= 3:
            print('  NBM case: no additional chunks in 3 passes; '
                  'unavailable source fields remain retryable.', flush=True)
            return 0
    print(f'  NBM case: stopped at bounded {max_passes}-pass safety limit; '
          'rerun to resume remaining fields.', flush=True)
    return 0


def collect_observations(args, start, end, python, script_path):
    secrets = args.secrets_file
    st = secrets.stat()
    if secrets.is_symlink() or not stat.S_ISREG(st.st_mode) or stat.S_IMODE(st.st_mode) != 0o600:
        raise ValueError(f'Observation secret file must be a regular mode-0600 file: {secrets}')
    if not os.access(secrets, os.R_OK):
        raise ValueError('Cannot read observation secrets')
    obs = [python, str(script_path), '--start', start.strftime(FORMAT), '--end', end.strftime(FORMAT),
           '--output-root', str(args.output_root), '--publish-host', args.publish_host,
           '--publish-dir', args.publish_dir]
    if not args.no_publish:
        obs += ['--publish', '--rights-confirmed']
    # Trusted on-disk shell config is sourced inside a child; never print tokens.
    cmd = ['bash', '-c', 'set -e; set -a; source "$1"; shift; exec "$@"', 'case-secrets',
           str(secrets), *obs]
    print(f'  Observation valid hours {start:%Y%m%d%H}..{end:%Y%m%d%H} (private credentials loaded locally)', flush=True)
    return command(cmd, dry_run=False)


def collect_amounts(args, start, end, python, script_path):
    """Historical UTC-bounded CoCoRaHS + authorized Synoptic quantitative reports.

    Never invoke the old AWC bulk CSV. Separate rights flags apply to
    quantitative Synoptic data; Ptype permissions are not sufficient.
    """
    job=[python,str(script_path),'--start-hour',start.strftime(FORMAT),
         '--end-hour',end.strftime(FORMAT),'--output-root',str(args.output_root),
         '--publish-host',args.publish_host,'--publish-dir',args.publish_dir]
    if not args.cocorahs_enabled: job.append('--no-cocorahs')
    if args.amount_source == 'synoptic' and args.metar_precip_enabled:
        if not args.secrets_file.is_file() or args.secrets_file.is_symlink() or stat.S_IMODE(args.secrets_file.stat().st_mode)!=0o600:
            raise ValueError('Historical Synoptic quantitative reports require safe mode-600 credentials')
        if not args.no_publish and not args.metar_precip_rights_confirmed:
            raise ValueError('Quantitative Synoptic publication rights are not confirmed')
        job.append('--metar')
        if args.metar_precip_rights_confirmed:job.append('--metar-rights-confirmed')
    if not args.no_publish and args.precip_snow_publish:job.append('--publish')
    if '--metar' in job:
        shell=['bash','-c','set -e; set -a; source "$1"; shift; exec "$@"',
               'case-secrets',str(args.secrets_file),*job]
        return command(shell,dry_run=False)
    return command(job,dry_run=False)


def profile_common_args(args, profile_script):
    """Shared profile configuration; no external credentials are passed."""
    common = [args.python, str(profile_script), '--output-root', str(args.output_root),
              '--work-root', str(args.work_root), '--protected-cycles-file',
              str(args.protected_cycles_file), '--publish-host', args.publish_host,
              '--publish-dir', args.publish_dir,
              '--publish-workers', str(getattr(args, 'publish_workers', 3)),
              '--hour-workers', str(getattr(args, 'sounding_workers', 2)),
              '--missing-retry-hours', '0']
    if args.wgrib2:
        common += ['--wgrib2', args.wgrib2]
    if args.no_publish:
        common.append('--no-publish')
    if args.mode == 'all' or getattr(args, 'reprocess_soundings', False):
        common.append('--reprocess-hours')
    return common


def forecast_profile_job(args, profile_script, cyc, selected):
    """All available processed forecast hours, not the utility's four-hour default."""
    return [*profile_common_args(args, profile_script),
            '--date', cyc.strftime('%Y%m%d'), '--cycle', cyc.strftime('%H'),
            '--models', ','.join(selected), '--max-hours-per-model', '12']


def rap_profile_job(args, profile_script, begin, end):
    """One subprocess handles an inclusive batch of native hourly RAP profiles."""
    return [*profile_common_args(args, profile_script),
            '--date', begin.strftime('%Y%m%d'), '--cycle', begin.strftime('%H'),
            '--models', 'rap_analysis', '--start-hour', begin.strftime(FORMAT),
            '--end-hour', end.strftime(FORMAT),
            '--max-hours-per-model', '6']


@dataclass(frozen=True)
class Stage:
    """A subprocess stage with completion dependencies (not just launch order)."""
    name: str
    requires: tuple[str, ...]
    run: Callable[[], int]
    remote_eligible: bool = False


# No historical-case process inherits an operational execution gate.
# Every converter retains its OWN per-cycle/per-item writer locks.


def append_chunked_forecast_stages(stages, prefix, jobs, predecessor=None):
    """One stage per bounded native command, with an ordered final checkpoint.

    Stage completion and log heartbeat now show real forecast-hour progress;
    a single AI stage no longer hides hours of internal work. Dependencies
    prevent same-family publication overlap and make an interrupted run safe
    to restart from the native missing-field manifests.
    """
    previous = predecessor
    for index, job in enumerate(jobs, start=1):
        name = f'{prefix}_batch_{index:03d}'
        stages.append(Stage(name, (previous,) if previous else (),
                            lambda job=job: command(job, dry_run=False),
                            remote_eligible='--no-publish' in job))
        previous = name
    return previous

# Each subprocess receives a separate log when stages run concurrently.
# No SSH credentials, authorization flags, or environment secrets are logged.
_stage_log = threading.local()


def stage_resource(name: str) -> str:
    """Bound heavyweight sounding and remote publisher work separately."""
    if name.startswith('forecast_profiles_') and '_batch_' not in name and '_reconcile_' not in name:
        return 'publish'
    if name.startswith(('forecast_profiles_', 'rap_profiles_')) and not name.endswith('_publish'):
        return 'profile'
    if name.startswith(('forecast_regional_', 'forecast_gfs_', 'forecast_ai_')):
        return 'forecast' if '_batch_' in name else 'publish'
    if name.endswith('_publish'):
        return 'publish'
    if name.startswith(('native_analysis_', 'aligned_analysis_')):
        return 'analysis'
    if name.startswith(('observations_', 'quantitative_reports_', 'spc_', 'glm_lightning_')):
        return 'observations'
    return 'other'


def stage_last_progress(path: Path | None) -> str:
    """Extract the latest actual completed/selected hour from a bounded file tail.

    Main case logs remain readable even with stdout of several heavy wgrib2
    decoders isolated in per-stage logs.
    """
    if path is None or not path.is_file():
        return ''
    try:
        with path.open('rb') as source:
            source.seek(0, os.SEEK_END)
            size = source.tell()
            source.seek(max(0, size - 32768))
            sample = source.read().decode('utf-8', errors='replace')
        for line in reversed(sample.splitlines()):
            if re.search(r'\b(F\d{3} complete|F\d{3}: \d+ native records|sounding hours queued=|selected \d+ of \d+|forecast.hour tasks|summary: converted hours=)', line, re.I):
                return line.strip()[-175:]
        return ''
    except OSError:
        return ''


def run_stages(stages: list[Stage], max_workers: int, logs_dir: Path | None = None,
               case_priority=None, governor=None, *, profile_limit=2,
               publish_limit=1, hosts=(), host_slots=1, case_nice=15,
               adaptive=True) -> list[str]:
    """Run independent model stages concurrently with bounded resource classes.

    Per-cycle Zarr locks remain in the native writers. A single heavy sounding
    model uses `sounding_workers` threads; at most `profile_limit` such model
    stages run together. Remote workers are strictly opt-in, and only receive
    local-only forecast/sounding conversion (no RZDM or tokens).
    """
    from collections import Counter
    if max_workers < 1 or profile_limit < 1 or publish_limit < 1 or host_slots < 1:
        raise ValueError('Stage and resource limits must be positive')
    ordered = {stage.name: stage for stage in stages}
    if len(ordered) != len(stages):
        raise ValueError('Duplicate workflow stage name')
    seen = set()
    for stage in stages:
        if any(req not in seen for req in stage.requires):
            raise ValueError('Stages must appear after dependencies: ' + stage.name)
        seen.add(stage.name)
    pending = dict(ordered)
    results: dict[str, int] = {}
    running: dict = {}
    running_meta: dict[str, tuple[str, str]] = {}
    running_since: dict[str, float] = {}
    failures = []
    host_pool = ('local', *hosts)
    host_cursor = 0
    limits = {'profile':profile_limit, 'publish':publish_limit,
              'analysis':1, 'observations':1}

    def invoke(stage, queued_at, host):
        stage_started = time.monotonic()
        perf_monitor.record_event('stage_queue', stage=stage.name,
            queue_wait_seconds=round(max(0., stage_started-queued_at), 4))
        log_path = None
        if logs_dir is not None:
            logs_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            log_path = logs_dir/(re.sub(r'[^A-Za-z0-9_.-]', '_', stage.name)+'.log')
        _stage_log.path = log_path
        _stage_log.stage_name = stage.name
        _stage_log.host = host
        _stage_log.case_nice = case_nice
        status = 'failed'
        try:
            perf_monitor.record_event('stage_start', stage='case_stage:' + stage.name, host=host)
            rc = int(stage.run() or 0)
            status = 'complete' if rc == 0 else 'failed'
            return rc
        finally:
            elapsed = round(time.monotonic() - stage_started, 4)
            perf_monitor.record_event('stage_end', stage='case_stage:' + stage.name,
                                      elapsed_seconds=elapsed, status=status, host=host)
            perf_monitor.record_event('case_stage_result', stage=stage.name,
                                      elapsed_seconds=elapsed, status=status, host=host)
            _stage_log.path = None
            _stage_log.stage_name = None
            _stage_log.host = 'local'

    def collect(finished):
        for future in finished:
            name = running.pop(future)
            running_meta.pop(name, None)
            running_since.pop(name, None)
            try:
                rc = future.result()
            except Exception as exc:
                rc = 1
                print(f'  FAIL {name}: {exc}', flush=True)
            results[name] = rc
            if rc:
                failures.append(f'{name}: exited with status {rc}')
                print(f'  FAIL {name}: status {rc}', flush=True)
            else:
                print(f'  DONE {name} ({len(results)}/{len(stages)})', flush=True)

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        while pending or running:
            for name, stage in list(pending.items()):
                if any(results.get(dep) not in (None, 0) for dep in stage.requires):
                    failures.append(f'{name}: skipped because a prerequisite failed')
                    results[name] = -1
                    del pending[name]
                    print(f'  SKIP {name}: failed dependency', flush=True)
            effective = max_workers
            if adaptive and governor is not None:
                effective = governor.recommended_stage_limit(max_workers)
            counts = Counter(category for category, _host in running_meta.values())
            occupied_hosts = Counter(host for _category, host in running_meta.values())
            blocked = {}
            for name, stage in list(pending.items()):
                if len(running) >= effective:
                    break
                if not all(dep in results and results[dep] == 0 for dep in stage.requires):
                    continue
                category = stage_resource(name)
                if counts[category] >= limits.get(category, max_workers):
                    continue
                reasons = governor.blockers(name) if governor is not None else ()
                if reasons:
                    blocked[name] = reasons
                    continue
                host = 'local'
                if hosts and stage.remote_eligible:
                    free = [host_pool[(host_cursor + off) % len(host_pool)]
                            for off in range(len(host_pool))
                            if occupied_hosts[host_pool[(host_cursor + off) % len(host_pool)]] <
                            (host_slots if host_pool[(host_cursor + off) % len(host_pool)] != 'local' else max_workers)]
                    if not free:
                        continue
                    host = free[0]
                    host_cursor = (host_pool.index(host) + 1) % len(host_pool)
                del pending[name]
                counts[category] += 1
                occupied_hosts[host] += 1
                print(f'  START {name}' + (f' [host={host}]' if hosts else ''), flush=True)
                running[pool.submit(invoke, stage, time.monotonic(), host)] = name
                running_meta[name] = (category, host)
                running_since[name] = time.monotonic()
            if not running:
                if pending and blocked:
                    candidate, reasons = next(iter(blocked.items()))
                    if governor is not None:
                        governor._announce('stage '+candidate+' yielding to matching writer: '+', '.join(reasons[:4]))
                        governor.sleep(governor.poll)
                    continue
                if pending:
                    raise RuntimeError('Workflow has an unresolved dependency or resource limit')
                break
            finished, _ = wait(tuple(running), timeout=60, return_when=FIRST_COMPLETED)
            if not finished:
                print('  CASE HEARTBEAT: ' + str(len(results)) + '/' + str(len(stages))+
                      f' stages finished; {len(running)} active; '+str(len(pending))+' pending; '
                      f'admission={effective}/{max_workers}', flush=True)
                for name in list(running.values())[:5]:
                    category, host = running_meta[name]
                    path = (logs_dir/(re.sub(r'[^A-Za-z0-9_.-]', '_', name)+'.log')
                            if logs_dir is not None else None)
                    latest = stage_last_progress(path)
                    elapsed = int(max(0, time.monotonic() - running_since.get(name, time.monotonic())))
                    print(f'    ACTIVE {name} [{category}@{host}; elapsed={elapsed}s]'
                          + (': '+latest if latest else ''), flush=True)
            else:
                collect(finished)
    return failures


def collect_job_result(*commands):
    """Run dependent commands in order, stopping before unsafe publication."""
    for job in commands:
        status = command(job, dry_run=False)
        if status:
            return status
    return 0


def run_optional_glm_job(job, warning_callback=None):
    """Run one optional GLM case batch without failing the primary case.

    The GLM collector writes each successful hour atomically and does not write
    a valid-looking file for incomplete hours. Returning success here allows
    later GLM batches to run; a subsequent create_case.py execution retries
    any hours that still lack a complete local GeoJSON file.
    """
    start = end = 'unknown'
    try:
        if '--start' in job:
            start = job[job.index('--start') + 1]
        if '--end' in job:
            end = job[job.index('--end') + 1]
        status = command(job, dry_run=False)
        if not status:
            return 0
        detail = f'exited with status {status}'
    except Exception as exc:
        detail = f'could not complete ({type(exc).__name__}: {exc})'

    warning = (f'GLM case batch {start}..{end} {detail}. This optional observation '
               'batch will not fail the case; missing/incomplete hours will be '
               'retried the next time this case is executed. Check the GLM stage '
               'log for details when parallel stage logging is enabled.')
    print('WARNING: ' + warning, flush=True)
    if warning_callback is not None:
        warning_callback(warning)
    return 0


def declared_cron_base(script_directory: Path) -> Path | None:
    """Read the installed wrappers' canonical lock root without executing them.

    Cron shells take locks under BASE_DIR.  Importantly, BASE_DIR may not be
    the directory containing this case script when a release is staged or
    launched through a symlink.  Never silently take an unrelated set of
    lock files in that situation.
    """
    declared = []
    for wrapper in ('run_model_incremental_cron.sh', 'run_multimodel_cron.sh'):
        source = script_directory / wrapper
        if not source.is_file():
            raise ValueError(f'Missing cron lock participant {wrapper}; install the complete converter package')
        match = re.search(r'^BASE_DIR=["\'](/[^"\']+)["\']\s*$',
                          source.read_text(encoding='utf-8'), flags=re.MULTILINE)
        if match is None:
            raise ValueError(f'Cannot confirm canonical BASE_DIR in {wrapper}; refusing uncoordinated case work')
        declared.append(Path(match.group(1)).resolve())
    if len(set(declared)) != 1:
        raise ValueError('Cron wrappers disagree about BASE_DIR; fix their installation before running a case')
    return declared[0]


def case_lock_directory(args, script_directory: Path) -> Path:
    """Select the same lock inode directory used by the active cron wrappers.

    The authoritative default is the directory containing the operational
    protected-cycle whitelist, *not* the case script directory.  Users with
    customized layouts can explicitly pass --lock-dir.  Fail closed if the
    installed cron wrappers point at an existing different base directory.
    """
    configured = getattr(args, 'lock_dir', None)
    lock_dir = (Path(configured) if configured is not None else
                Path(args.protected_cycles_file).parent).expanduser().resolve()
    expected = declared_cron_base(script_directory)
    if expected != lock_dir and expected.is_dir():
        raise ValueError(
            'Unsafe case/cron lock mismatch: case would lock '
            f'{lock_dir}, but cron wrappers configure BASE_DIR={expected}. '
            'Use the operational protected-cycles file and --lock-dir pointing '
            'to the cron BASE_DIR, or correct the cron wrapper installation. '
            'No processing has started.')
    if not lock_dir.is_dir():
        raise ValueError(f'Case/cron lock directory does not exist: {lock_dir}')
    return lock_dir


def refresh_surface_case(args, models, date, hour, script):
    """Recompute existing Zarr hours; missing stores are reported, not invented.

    The normal surface-weather cron remains the ONLY publisher and retention
    owner of ephemeral GeoJSON. This command never prunes research or Zarr.
    """
    root = args.surface_weather_output_root
    failed=[]
    for model in models:
        store=args.output_root / f'{model}_{date}_{hour}00.zarr'
        if not store.is_dir() or not (store/'mslp'/'.zarray').is_file():
            print(f'  Surface weather: {store.name} has no accessible MSLP store; skipped',flush=True)
            continue
        job=[args.python,str(script),'--store',str(store),
             '--output-dir',str(root),'--hours','all','--max-points',
             str(args.surface_weather_max_points)]
        if args.mode=='all':job.append('--overwrite')
        if command(job,dry_run=False): failed.append(store.name)
    if failed:
        print('Surface-weather regeneration failed for: '+', '.join(failed),flush=True)
        return 1
    return 0


def refresh_track_case(args, model, date, hour, script):
    """Explicit native-GRIB research refresh, never a Zarr-derived tracker."""
    if model == 'gefs_mean_p25':
        return 0  # high-resolution companion belongs to the GEFS mean track
    job=[args.python,str(script),'--date',date,'--cycle',hour,'--model',model,
         '--max-cycles','1','--output-root',str(args.output_root),
         '--archive-root',str(args.track_archive_root),
         '--backup-root',str(args.track_backup_root),
         '--work-root',str(args.track_work_root),
         '--tracker-root',str(args.tracker_root),
         '--wgrib2',str(args.wgrib2),'--workers','1',
         '--stage-workers',str(args.track_stage_workers),
         '--stage-total-workers',str(args.track_stage_total_workers),
         '--publish-host',args.publish_host,'--publish-dir',args.publish_dir]
    if args.no_publish:job.append('--no-publish')
    return command(job,dry_run=False)


def execute(args, cycles, selected, now=None):
    now = now or utc_now()
    directory = Path(__file__).resolve().parent
    converter = directory/'multi_model_to_zarr_wcoss2.py'
    verifier = directory/'verification_pipeline.py'  # executed through converter's --verification-only
    aligner = directory/'aligned_analysis.py'
    collector = directory/'ptype_observations.py'
    spc_collector = directory/'spc_lsr.py'
    glm_collector = directory/'glm_lightning.py'
    profile_script = directory/'sounding_profiles.py'
    shear_only = getattr(args,'lowlevel_shear_only',False)
    selected_by_cycle = models_for_cycles(cycles, selected)
    regional_models, gfs_models, ai_models = model_families(selected)
    if shear_only and not regional_models:
        raise ValueError('--lowlevel-shear-only requires RRFS/REFS models')
    if shear_only:
        args.skip_analysis=True
        args.skip_observations=True
        args.skip_glm=True
    skip_soundings = shear_only or getattr(args, 'skip_soundings', False)
    run_glm = (bool(getattr(args, 'glm_enabled', False)) and
               bool(getattr(args, 'glm_case_enabled', False)) and
               not getattr(args, 'skip_glm', False) and
               not getattr(args, 'skip_observations', False))
    needed = [converter,verifier,aligner] + ([] if args.skip_observations else [collector,spc_collector])
    if run_glm:
        needed.append(glm_collector)
    if not skip_soundings and regional_models:
        needed.append(profile_script)
    if gfs_models:
        needed.append(directory/'gfs_to_zarr.py')
    if ai_models:
        needed.append(directory/'ai_to_zarr.py')
    if getattr(args,'refresh_surface_weather',False):
        needed.append(directory/'surface_weather_analysis.py')
    if getattr(args,'include_amount_reports',False):
        needed.append(directory/'precip_snow_reports.py')
    if any(m in selected for m in REFS_ENSEMBLE_MODELS):
        needed.append(directory/'refs_ensemble_products.py')
    if any(m in selected for m in NBM_MODELS):
        needed.append(directory/'nbm_ensemble_products.py')
        needed.append(directory/'nbm_ndfd_to_zarr.py')
    if getattr(args,'refresh_official_tracks',False):
        needed.append(directory/'official_gettrk_pipeline.py')
    if any(not f.is_file() for f in needed):
        raise ValueError('Missing converter component; deploy the complete package')
    protected = args.protected_cycles_file
    if args.execute or protected.exists() or protected.is_symlink():
        if protected.is_symlink() or not protected.is_file():
            raise ValueError('Missing or unsafe operational protected_cycles.json')
        load_policy(protected)  # No changes or network work on an invalid whitelist.
        policy_data = json.loads(protected.read_text(encoding='utf-8'))
    else:
        # A dry-run plan can be shown before first-time site setup.
        policy_data = {'schema':'omd-evu-protected-cycles-1','protected_cycles':[], 'protected_analysis':[]}
    future = [c for c in cycles if c>now]
    if future:
        raise ValueError('Case cycle cannot be in the future: ' + future[0].strftime(FORMAT))
    changed = updated_policy(policy_data, cycles, selected, selected_by_cycle)
    start = cycles[0]
    end = max(c + dt.timedelta(hours=model_case_horizon(models))
              for c, models in selected_by_cycle.items())
    latest_finished = (now - dt.timedelta(minutes=31)).replace(minute=0,second=0,microsecond=0)
    available_end = min(end, latest_finished)
    available_windows = case_valid_windows(selected_by_cycle, latest_finished)
    # The fresh-only verification/observation lane retains control of the most
    # recent 24 valid hours, even for a manually preserved cycle. A subsequent
    # case pass can recover those hours after they age beyond this guard.
    recovery_cutoff = min(latest_finished, (now-dt.timedelta(hours=24)).replace(
        minute=0, second=0, microsecond=0))
    recovery_windows = case_valid_windows(selected_by_cycle, recovery_cutoff)
    print(f'Case: {cycles[0]:%Y%m%d%H}..{cycles[-1]:%Y%m%d%H} UTC; '
          f'{len(cycles)} cycle(s); models: {",".join(selected)}')
    for cyc, models in selected_by_cycle.items():
        print(f'  {cyc:%Y%m%d%H}: {",".join(models)}')
    print(f'Verification valid-time coverage: {start:%Y%m%d%H}..{end:%Y%m%d%H} UTC '
          f'(available through {available_end:%Y%m%d%H} at run time)')
    print(f'Included verification windows: '+', '.join(
        f'{a:%Y%m%d%H}..{b:%Y%m%d%H}' for a,b in available_windows))
    print(f'Historical analysis/observation recovery through {recovery_cutoff:%Y%m%d%H} UTC; '
          'recent 24 valid hours belong to the operational fresh lane. '
          'Re-run later to recover any outstanding recent hours.')
    print(f'Mode: {"lowlevel-shear-only" if shear_only else args.mode}; publish: {not args.no_publish}; '
          f'analyses: {not args.skip_analysis}; soundings: {not skip_soundings}; '
          f'observations: {not args.skip_observations}; GLM case backfill: {run_glm}; '
          f'publication workers: {getattr(args, "publish_workers", 3)}; '
          f'stage workers: {getattr(args, "stage_workers", 1)}; '
          f'sounding-hour workers: {getattr(args, "sounding_workers", 2)}')
    print(f'Protected cycles: {len(changed["protected_cycles"])} total after merge '
          f'(previously {len(policy_data["protected_cycles"])})')
    if end > available_end:
        print('NOTE: Future/incomplete valid times will need a subsequent --execute run.')
    if not args.execute:
        print('DRY RUN: no files changed, downloads made, or remote transfers performed.')
        return 0
    if getattr(args,'include_amount_reports',False) and args.amount_source == 'awc' and args.metar_precip_enabled:
        print('NOTE: historical case quantitative reports will use CoCoRaHS only; old AWC CSV cannot backfill exact hours.',flush=True)
    if getattr(args,'refresh_official_tracks',False):
        if not args.wgrib2 or not shutil.which(str(args.wgrib2)) and not Path(str(args.wgrib2)).is_file():
            raise ValueError('--refresh-official-tracks requires an available --wgrib2')
        if not args.tracker_root.is_dir():
            raise ValueError('--refresh-official-tracks requires the installed gettrk --tracker-root directory')
    if not args.skip_observations:
        if not args.secrets_file.is_file() or args.secrets_file.is_symlink():
            raise ValueError('Missing safe ptype_obs_secrets.sh; or use --skip-observations')
        if stat.S_IMODE(args.secrets_file.stat().st_mode) != 0o600:
            raise ValueError('ptype_obs_secrets.sh must have permissions 600')
        if not args.no_publish and not args.rights_confirmed:
            raise ValueError('Publishing Synoptic/mPING reports requires --rights-confirmed')
    args.output_root.mkdir(parents=True, exist_ok=True)
    args.work_root.mkdir(parents=True, exist_ok=True)
    errors = []
    glm_warnings = []
    glm_warning_lock = threading.Lock()

    def record_glm_warning(message):
        with glm_warning_lock:
            glm_warnings.append(message)

    lock_dir = case_lock_directory(args, directory)
    print(f'Case/cron lock directory: {lock_dir} (cron participant BASE_DIR); '
          f'case script directory: {directory}', flush=True)
    # Serialise historical CASES only. Do not hold .case_startup,
    # .case_cron_gate, .model_incremental, .multisource_cron, or a family cron
    # lock for the lifetime of this case. Otherwise fresh cron runs skip.
    # Normal converters still share per-cycle ownership with live producers.
    with ExitStack() as stack:
        case_instance = stack.enter_context(open(lock_dir/'.historical_case_instance.lock', 'a+'))
        try:
            fcntl.flock(case_instance.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print('Waiting for another historical case (normal crons are unaffected).', flush=True)
            fcntl.flock(case_instance.fileno(), fcntl.LOCK_EX)
        global _case_governor
        _case_governor = CaseResourceGovernor(
            lock_dir, args.output_root, work_root=args.work_root,
            concurrent_lanes=bool(getattr(args, 'concurrent_lanes', False)),
            poll_seconds=getattr(args, 'case_poll_seconds', 12),
            priority_request_ttl=getattr(args,'priority_request_ttl', 1800))
        stack.callback(_clear_case_governor)
        print('Historical-case instance lock acquired; realtime cron admission remains OPEN.', flush=True)
        print('CASE CONCURRENT FORECAST POLICY: operational family locks indicate activity, '
              'not a reason to block different-cycle historical writes. Same-cycle Zarr '
              'and shared-catalog flocks still serialize; legacy shared writers retain guards.',
              flush=True)
        # The protection file might have been updated by another case while
        # this one was waiting. Re-read and merge under the exclusive gate.
        load_policy(protected)
        live_policy = json.loads(protected.read_text(encoding='utf-8'))
        changed = updated_policy(live_policy, cycles, selected, selected_by_cycle)
        # One private control socket for the entire manual case. Each child
        # converter/observation publisher inherits this path, so nearby
        # sequential SSH/SCP stages can reuse the connection as well as
        # concurrent stores within each stage. Cron workflows are unaffected.
        if not args.no_publish:
            stack.enter_context(publish_transport.session())
        if save_protection(protected, changed):
            print(f'Updated protected cycles: {protected} (timestamped backup saved alongside the file)')
        else:
            print('Case cycles already protected; existing whitelist unchanged')
        common = ['--publish-workers',str(getattr(args,'publish_workers',3)),
                  '--output-root',str(args.output_root), '--work-root',str(args.work_root),
                  '--protected-cycles-file',str(protected), '--publish-host',args.publish_host,
                  '--publish-dir',args.publish_dir, '--no-local-cleanup',
                  '--retention-days',str(getattr(args,'retention_days',7) or 7)]
        if args.wgrib2: common += ['--wgrib2',args.wgrib2]
        stages = []
        # Families are independent. A regional lock must not hold AI/GFS
        # or verification behind an unrelated cycle's prerequisite.
        previous_family = {}
        prev_profile = None
        shear_models=tuple(m for m in regional_models if m=='rrfs' or
                                 m in ('refs_m001','refs_m002','refs_m003','refs_m004','refs_m005'))
        if shear_only and not shear_models:
            raise ValueError('Low-level shear repair requires RRFS and/or REFS member model selection')
        for cyc in cycles:
            cycle_models = selected_by_cycle[cyc]
            cycle_forecast_stages = []
            regional_models, gfs_models, ai_models = model_families(cycle_models)
            forecast_selected=tuple(m for m in regional_models if m in shear_models) if shear_only else regional_models
            date, hour = cyc.strftime('%Y%m%d'), cyc.strftime('%H')
            regional_stage = None
            if forecast_selected:
                regional_stage = f'forecast_regional_{date}_{hour}'
                model_job = [args.python,str(converter),'--date',date,'--cycle',hour,
                             '--models',','.join(forecast_selected), '--workers',str(args.workers),
                             '--no-remote-cleanup',*common,'--no-publish']
                if shear_only:
                    model_job += ['--repair-lowlevel-shear']
                elif args.mode == 'all':
                    model_job += ['--overwrite-hours']
                else:
                    model_job += ['--incremental','--lookahead-hours','84',
                                  '--max-hour-jobs','0','--force-missing-check']
                publish_job = ([args.python,str(converter),'--date',date,'--cycle',hour,
                                '--models',','.join(forecast_selected),'--publish-only',
                                '--no-remote-cleanup',*common] if not args.no_publish else None)
                regional_jobs = ([model_job] if shear_only else
                    [model_job + ['--hours', hours] for hours in
                     group_forecast_hours(0, 84, 6)])
                prev_regional = append_chunked_forecast_stages(
                    stages, regional_stage, regional_jobs, previous_family.get('regional'))
                # Publish once, after all bounded conversion batches. With
                # --no-publish the checkpoint still closes the family chain.
                stages.append(Stage(regional_stage, (prev_regional,) if prev_regional else (),
                                    lambda job=publish_job: command(job,dry_run=False)
                                    if job else 0))
                previous_family['regional'] = regional_stage
                cycle_forecast_stages.append(regional_stage)
            if gfs_models:
                gfs_name = f'forecast_gfs_{date}_{hour}'
                gfs_job = [args.python, str(directory/'gfs_to_zarr.py'),
                           '--date',date,'--cycle',hour,'--models',','.join(gfs_models),
                           '--workers',str(args.workers),
                           '--max-hour-jobs','0','--output-root',str(args.output_root),
                           '--work-root',str(args.work_root),'--protected-cycles-file',str(protected),
                           '--publish-host',args.publish_host,'--publish-dir',args.publish_dir,
                           '--retention-days',str(args.retention_days),'--no-remote-cleanup']
                if args.no_publish: gfs_job.append('--no-publish')
                if args.wgrib2: gfs_job += ['--wgrib2',args.wgrib2]
                if args.mode == 'all': gfs_job.append('--force-hours')
                else: gfs_job.append('--reconcile-missing')
                if getattr(args,'gfs_v17_base_dir',None):
                    gfs_job += ['--v17-base-dir',str(args.gfs_v17_base_dir)]
                if getattr(args,'gfs_v17_archive_dir',None):
                    gfs_job += ['--v17-archive-dir',str(args.gfs_v17_archive_dir)]
                gfs_job += ['--no-local-cleanup', '--case-defer-catalog']
                gfs_jobs = [gfs_job + ([] if '--no-publish' in gfs_job else ['--no-publish']) + ['--hours', hours] for hours in
                            group_forecast_hours(0, 240, 5, 3)]
                prev_gfs = append_chunked_forecast_stages(
                    stages, gfs_name, gfs_jobs, previous_family.get('gfs'))
                gfs_finish = [x for x in gfs_job if x != '--case-defer-catalog'] + [
                    '--cleanup-only', '--skip-marine', '--case-publish-existing']
                stages.append(Stage(gfs_name,(prev_gfs,) if prev_gfs else (),
                                    lambda job=gfs_finish: command(job, dry_run=False)))
                previous_family['gfs'] = gfs_name
                cycle_forecast_stages.append(gfs_name)
            if ai_models:
                ai_name = f'forecast_ai_{date}_{hour}'
                ai_job = [args.python, str(directory/'ai_to_zarr.py'),
                          '--date',date,'--cycle',hour,'--models',','.join(ai_models),
                          '--workers',str(args.workers),'--max-hour-jobs','0',
                          '--output-root',str(args.output_root),'--work-root',str(args.work_root),
                          '--protected-cycles-file',str(protected),
                          '--publish-host',args.publish_host,'--publish-dir',args.publish_dir,
                          '--retention-days',str(args.retention_days),'--no-remote-cleanup',
                          '--no-local-cleanup', '--case-defer-catalog',
                          '--ai-source',getattr(args,'ai_source','local')]
                if args.no_publish: ai_job.append('--no-publish')
                if args.wgrib2: ai_job += ['--wgrib2',args.wgrib2]
                if args.mode == 'all': ai_job.append('--force-hours')
                else: ai_job.append('--reconcile-missing')
                # A historical request explicitly asks to recover a purged
                # cycle: probe public archives when WCOSS2 local AI files are gone.
                if getattr(args,'ai_nomads_fallback',True): ai_job.append('--nomads-fallback')
                # Each AI model has its own supported terminal lead; never
                # submit HGEFS F384 simply because GEFS/AIGFS offer it.
                ai_jobs = []
                for model in ai_models:
                    if model == 'gefs_mean_p25' and 'gefs_mean' in ai_models:
                        continue  # GEFS converter already includes companion.
                    model_job = list(ai_job)
                    model_job[model_job.index('--models')+1] = model
                    for hours in group_forecast_hours(0, AI_CASE_MAX_HOUR[model], 5, 6):
                        ai_jobs.append(model_job + ([] if '--no-publish' in model_job else ['--no-publish']) + ['--hours', hours])
                prev_ai = append_chunked_forecast_stages(
                    stages, ai_name, ai_jobs, previous_family.get('ai'))
                ai_finish = [x for x in ai_job if x != '--case-defer-catalog'] + [
                    '--cleanup-only', '--case-publish-existing']
                stages.append(Stage(ai_name,(prev_ai,) if prev_ai else (),
                                    lambda job=ai_finish: command(job,dry_run=False)))
                previous_family['ai'] = ai_name
                cycle_forecast_stages.append(ai_name)
            # REFS probability/spread use independent native GRIB conversion,
            # not the regional deterministic converter. Check all F001–F060
            # (no rolling 3-cycle restriction in an explicitly requested case).
            refs_products = tuple(m for m in cycle_models if m in REFS_ENSEMBLE_MODELS)
            if refs_products:
                refs_name = f'forecast_refs_prob_{date}_{hour}'
                refs_job = [args.python, str(directory/'refs_ensemble_products.py'),
                            '--date', date, '--cycle', hour, '--models', ','.join(refs_products),
                            '--max-hours', '6', '--decode-batch', '2',
                            '--output-root', str(args.output_root),
                            '--work-root', str(args.work_root),
                            '--retention-days', str(args.retention_days),
                            '--protected-cycles-file', str(protected),
                            '--enable-remote', '--publish-host', args.publish_host,
                            '--publish-dir', args.publish_dir]
                if args.wgrib2: refs_job += ['--wgrib2', args.wgrib2]
                if not args.no_publish: refs_job += ['--publish']
                refs_jobs = [refs_job + ['--hours', hours] for hours in
                             group_forecast_hours(1, 60, 6)]
                stages.append(Stage(refs_name, (previous_family['refs_prob'],) if 'refs_prob' in previous_family else (),
                                    lambda jobs=refs_jobs: run_case_batches(jobs)))
                previous_family['refs_prob'] = refs_name
                cycle_forecast_stages.append(refs_name)
            # NBM/NDFD are separate 01/07/13/19Z cycles; a historical
            # NDFD snapshot is immutable and MUST NOT be replaced by the
            # present live NDFD feed. Existing snapshot only, else report.
            nbm_core = tuple(m for m in cycle_models if m in ('nbm','ndfd'))
            if nbm_core:
                nbm_name = f'forecast_nbm_{date}_{hour}'
                mode = 'both' if len(nbm_core) == 2 else nbm_core[0]
                nbm_job = [args.python, str(directory/'nbm_ndfd_to_zarr.py'),
                           '--cycle', cyc.strftime(FORMAT), '--mode', mode,
                           '--max-nbm-hours', '6', '--max-ndfd-fields', '36',
                           '--retry-minutes', '45',
                           '--output-root', str(args.output_root), '--work-root', str(args.work_root),
                           '--retention-days', str(min(30, args.retention_days)),
                           '--protected-cycles-file', str(protected), '--no-cleanup',
                           '--publish-host', args.publish_host, '--publish-dir', args.publish_dir]
                if args.wgrib2: nbm_job += ['--wgrib2', args.wgrib2]
                if args.no_publish: nbm_job += ['--no-publish']
                nbm_stores=[args.output_root/(model+'_'+date+'_'+hour+'00.zarr')
                            for model in nbm_core]
                stages.append(Stage(nbm_name, (previous_family['nbm_ndfd'],) if 'nbm_ndfd' in previous_family else (),
                                    lambda job=nbm_job,stores=nbm_stores:
                                        run_bounded_nbm(job,stores)))
                previous_family['nbm_ndfd'] = nbm_name
                cycle_forecast_stages.append(nbm_name)
            nbm_products = tuple(m for m in cycle_models if m in ('nbm_prob','nbm_spread'))
            if nbm_products:
                nbm_prob_name = f'forecast_nbm_prob_{date}_{hour}'
                kind = 'core' if hour in ('01','07','13','19') else 'qmd'
                prob_job = [args.python, str(directory/'nbm_ensemble_products.py'),
                            '--date', date, '--cycle', hour,
                            '--models', ','.join(nbm_products), '--sources', kind,
                            '--hours', '1-180', '--max-hours', '6',
                            '--max-fields', '48', '--enable-remote',
                            '--output-root', str(args.output_root), '--work-root', str(args.work_root),
                            '--retention-days', str(args.retention_days),
                            '--protected-cycles-file', str(protected),
                            '--publish-host', args.publish_host, '--publish-dir', args.publish_dir]
                if args.wgrib2: prob_job += ['--wgrib2', args.wgrib2]
                if not args.no_publish: prob_job += ['--publish']
                prob_stores=[args.output_root/(model+'_'+date+'_'+hour+'00.zarr')
                             for model in nbm_products]
                stages.append(Stage(nbm_prob_name, (previous_family['nbm_prob'],) if 'nbm_prob' in previous_family else (),
                                    lambda job=prob_job,stores=prob_stores:
                                        run_bounded_nbm(job,stores)))
                previous_family['nbm_prob'] = nbm_prob_name
                cycle_forecast_stages.append(nbm_prob_name)
            if not skip_soundings and forecast_selected:
                # Independent model stores can decode concurrently.  Each
                # model's lead batches remain sequential so the same profile
                # Zarr metadata and stamps never have competing writers.
                # Publication/catalog merging occurs once per cycle locally.
                profile_name = f'forecast_profiles_{date}_{hour}'
                profile_tails = []
                for model in forecast_selected:
                    base = forecast_profile_job(args,profile_script,cyc,(model,))
                    if '--no-publish' not in base: base.append('--no-publish')
                    base[base.index('--max-hours-per-model') + 1] = '12'
                    first = append_chunked_forecast_stages(
                        stages, f'{profile_name}_{model}',
                        [base + ['--hours', hours] for hours in group_forecast_hours(0,84,12)])
                    # The retry pass must see the complete regional map store,
                    # or it can miss hours discovered after the first pass.
                    retry = list(base)
                    if '--reprocess-hours' in retry: retry.remove('--reprocess-hours')
                    retry[retry.index('--missing-retry-hours')+1] = '6'
                    prev = first
                    for index, hours in enumerate(group_forecast_hours(0,84,12),1):
                        name = f'{profile_name}_reconcile_{model}_batch_{index:03d}'
                        job = retry + ['--hours',hours]
                        dependencies = tuple(filter(None,(prev, regional_stage if index == 1 else None)))
                        stages.append(Stage(name,dependencies,
                                            lambda job=job:command(job,dry_run=False),
                                            remote_eligible=True))
                        prev = name
                    profile_tails.append(prev)
                # Only the coordinator publishes profile stores and catalog;
                # never allow remote workers to SSH/SCP to RZDM.
                publish_profiles = forecast_profile_job(args,profile_script,cyc,forecast_selected)
                publish_profiles += ['--publish-only']
                stages.append(Stage(profile_name,tuple(profile_tails),
                                    (lambda job=publish_profiles:command(job,dry_run=False))
                                    if not args.no_publish else (lambda: 0)))
                cycle_forecast_stages.append(profile_name)
            if getattr(args,'refresh_surface_weather',False) and not shear_only:
                surface_name=f'surface_weather_{date}_{hour}'
                surface_models=list(cycle_models)
                if 'gefs_mean' in surface_models and 'gefs_mean_p25' not in surface_models:
                    surface_models.append('gefs_mean_p25')
                surface_root=getattr(args,'surface_weather_output_root',None) or directory/'surface_weather'
                stages.append(Stage(surface_name,tuple(cycle_forecast_stages),
                                    lambda models=tuple(surface_models),d=date,h=hour:
                                    refresh_surface_case(args,models,d,h,directory/'surface_weather_analysis.py')))
            if getattr(args,'refresh_official_tracks',False) and not shear_only:
                for model in cycle_models:
                    if model == 'gefs_mean_p25':
                        continue
                    track_name=f'official_track_{model}_{date}_{hour}'
                    # Track extraction for this model needs its own native source,
                    # not all unrelated forecast families. Existing writers
                    # are still serialized by the official track family lock.
                    model_family = ('regional' if model in regional_models else
                                    'gfs' if model in gfs_models else
                                    'ai' if model in ai_models else None)
                    prerequisite = previous_family.get(model_family) if model_family else None
                    stages.append(Stage(track_name,(prerequisite,) if prerequisite else (),
                                        lambda m=model,d=date,h=hour:
                                        refresh_track_case(args,m,d,h,directory/'official_gettrk_pipeline.py')))
        # The global viewer's same-valid-time analysis uses GFSv16 F000
        # alongside observational stores. Protecting these F000 cycles is not
        # enough: the historical case must actually reconstruct them when the
        # GRIB archive is available, just as the retired GFS-only tool did.
        if (any(m in GFS_MODELS + AI_MODELS for m in selected)) and not getattr(args,'skip_verification_f000',False):
            prev_f000=None
            selected_v16_inits={c.strftime(FORMAT) for c in cycles if 'gfs_v16' in selected_by_cycle[c]}
            required_reference_times = set()
            for cyc, models in selected_by_cycle.items():
                if not any(m in GFS_MODELS + AI_MODELS for m in models):
                    continue
                end_time=min(cyc+dt.timedelta(hours=model_case_horizon(models)),available_end)
                t=cyc
                while t <= end_time:
                    if t.hour in (0,6,12,18): required_reference_times.add(t)
                    t+=dt.timedelta(hours=6)
            for valid in sorted(required_reference_times):
                if valid.strftime(FORMAT) not in selected_v16_inits:
                    name=f'gfs_v16_reference_f000_{valid:%Y%m%d%H}'
                    job=[args.python,str(directory/'gfs_to_zarr.py'),
                         '--date',valid.strftime('%Y%m%d'),'--cycle',valid.strftime('%H'),
                         '--models','gfs_v16','--hours','0','--workers','1',
                         '--max-hour-jobs','1',
                         '--output-root',str(args.output_root),'--work-root',str(args.work_root),
                         '--protected-cycles-file',str(protected),
                         '--publish-host',args.publish_host,'--publish-dir',args.publish_dir,
                         '--no-remote-cleanup','--retention-days',str(args.retention_days)]
                    if args.no_publish:job.append('--no-publish')
                    if args.wgrib2:job += ['--wgrib2',args.wgrib2]
                    stages.append(Stage(name,(prev_f000,) if prev_f000 else (),
                                        lambda cmd=job: command(cmd,dry_run=False)))
                    prev_f000=name
        prev_analysis = None
        prev_aligned = None
        if not args.skip_analysis and recovery_windows:
            for window_start,window_end in case_window_batches(recovery_windows):
                tag = f'{window_start:%Y%m%d%H}_{window_end:%Y%m%d%H}'
                analysis_name = f'native_analysis_{tag}'
                analysis_job = [args.python,str(converter),'--verification-only',*common,
                                '--source','all','--start-hour',window_start.strftime(FORMAT),
                                '--end-hour',window_end.strftime(FORMAT)]
                if args.mode == 'all' or getattr(args,'reprocess_analysis',False):
                    analysis_job += ['--force']
                if args.no_publish:
                    analysis_job += ['--no-publish']
                stages.append(Stage(analysis_name,
                                    (prev_analysis,) if prev_analysis else (),
                                    lambda job=analysis_job: command(job,dry_run=False)))
                prev_analysis = analysis_name
                # Alignment may start as soon as THIS analysis batch succeeds;
                # it need not wait for subsequent analysis windows. Align jobs
                # are serialized with each other to protect their catalog.
                align_name = f'aligned_analysis_{tag}'
                align_job = [args.python,str(aligner),'--output-root',str(args.output_root),
                             '--work-root',str(args.work_root),
                             '--protected-cycles-file',str(protected),
                             '--publish-host',args.publish_host,'--publish-dir',args.publish_dir,
                             '--since',window_start.strftime(FORMAT),
                             '--until',window_end.strftime(FORMAT),
                             '--max-new-hours',str(args.max_aligned_stores),
                             '--workers',str(getattr(args,'aligned_workers',2)),
                             '--publish-workers',str(getattr(args,'publish_workers',3))]
                if args.no_publish:
                    align_job += ['--no-publish']
                stages.append(Stage(align_name,
                                    tuple(x for x in (analysis_name,prev_aligned) if x),
                                    lambda job=align_job: command(job,dry_run=False)))
                prev_aligned = align_name
            if not skip_soundings:
                for window_start,window_end in case_window_batches(recovery_windows):
                    tag = f'{window_start:%Y%m%d%H}_{window_end:%Y%m%d%H}'
                    name = f'rap_profiles_{tag}'
                    rap_job = rap_profile_job(args,profile_script,window_start,window_end)
                    stages.append(Stage(name, (prev_profile,) if prev_profile else (),
                                        lambda job=rap_job: command(job,dry_run=False)))
                    prev_profile = name
        if not args.skip_observations and recovery_windows:
            prev_obs = None
            for window_start,window_end in case_window_batches(recovery_windows):
                name = f'observations_{window_start:%Y%m%d%H}_{window_end:%Y%m%d%H}'
                stages.append(Stage(name,(prev_obs,) if prev_obs else (),
                                    lambda a=window_start,b=window_end:
                                    collect_observations(args,a,b,args.python,collector)))
                prev_obs = name
            days=set()
            for first_hour,last_hour in recovery_windows:
                day=(first_hour-dt.timedelta(hours=12)).replace(hour=0,minute=0,second=0,microsecond=0)
                last_day=(last_hour-dt.timedelta(hours=12)).replace(hour=0,minute=0,second=0,microsecond=0)
                while day <= last_day:
                    days.add(day)
                    day += dt.timedelta(days=1)
            prev_spc = None
            # Keep each independent archived 12Z-day as a separate job. A
            # sparse two-cycle request does not download hundreds of days.
            for first_spc_day in sorted(days):
                last_batch=first_spc_day
                name=f'spc_{first_spc_day:%y%m%d}_{last_batch:%y%m%d}'
                spc_job=[args.python,str(spc_collector),
                         '--start-day',first_spc_day.strftime('%y%m%d'),
                         '--end-day',last_batch.strftime('%y%m%d'),
                         '--output-root',str(args.output_root),'--publish-host',args.publish_host,
                         '--publish-dir',args.publish_dir]
                if not args.no_publish:
                    spc_job += ['--publish']
                stages.append(Stage(name,(prev_spc,) if prev_spc else (),
                                    lambda job=spc_job: command(job,dry_run=False)))
                prev_spc=name
        if getattr(args,'include_amount_reports',False) and not args.skip_observations and recovery_windows:
            prev_amount=None
            for window_start,window_end in case_window_batches(recovery_windows):
                name=f'quantitative_reports_{window_start:%Y%m%d%H}_{window_end:%Y%m%d%H}'
                stages.append(Stage(name,(prev_amount,) if prev_amount else (),
                                    lambda a=window_start,b=window_end:
                                    collect_amounts(args,a,b,args.python,directory/'precip_snow_reports.py')))
                prev_amount=name
        if run_glm and not args.skip_observations and recovery_windows:
            prev_glm = None
            for window_start, window_end in case_window_batches(recovery_windows):
                name = f'glm_lightning_{window_start:%Y%m%d%H}_{window_end:%Y%m%d%H}'
                glm_job = [args.python, str(glm_collector),
                           '--start', window_start.strftime(FORMAT),
                           '--end', window_end.strftime(FORMAT),
                           '--output-root', str(args.output_root),
                           '--workers', str(getattr(args, 'glm_workers', 4)),
                           '--publish-host', args.publish_host,
                           '--publish-dir', args.publish_dir]
                if not args.no_publish and getattr(args, 'glm_publish', 1) == 1:
                    glm_job += ['--publish']
                stages.append(Stage(name, (prev_glm,) if prev_glm else (),
                                    lambda job=glm_job: run_optional_glm_job(
                                        job, warning_callback=record_glm_warning)))
                prev_glm = name
        stage_workers = getattr(args,'stage_workers',4)
        from case_remote_workers import validate_remote_hosts, preflight_remote_hosts
        remote_hosts = validate_remote_hosts(getattr(args,'case_hosts', ''))
        if remote_hosts:
            preflight_remote_hosts(remote_hosts, directory, args.output_root,
                                   args.work_root, protected, args.python)
        print(f'CASE RESOURCE CAPS: stages={stage_workers}, model-hour workers={args.workers}, '
              f'profile stages={args.profile_stage_limit}, sounding-hour workers={args.sounding_workers}, '
              f'publish stages={args.publish_stage_limit}; remote_hosts={remote_hosts or "none"}',flush=True)
        # Main case log always streams live to terminal and a timestamped file.
        # Separate stage logs remain optional when parallel stages are requested.
        run_logs = (args.work_root/'case_stage_logs'/
                    (cycles[0].strftime(FORMAT)+'_'+utc_now().strftime('%Y%m%dT%H%M%S%fZ'))
                    if stage_workers > 1 else None)
        print(f'Executing {len(stages)} stage(s), at most {stage_workers} concurrent '
              f'({"stage logs in " + str(run_logs) if run_logs else "streaming logs"})', flush=True)
        # Do not run urgent cron wrappers AS CHILDREN of this low-nice/I-O
        # historical process. They would inherit its reduced priority.
        # Instead honor pending requests in the governor and let the normal
        # high-priority cron schedule retry independently.
        errors = run_stages(stages,stage_workers,logs_dir=run_logs,
                            case_priority=None, governor=_case_governor,
                            profile_limit=args.profile_stage_limit,
                            publish_limit=args.publish_stage_limit,
                            hosts=remote_hosts, host_slots=args.case_host_slots,
                            case_nice=args.case_nice, adaptive=args.case_adaptive_throttle)
    from case_archive_report import build_report, save_report
    report=build_report(args.output_root,selected_by_cycle,
        analysis_enabled=not args.skip_analysis,
        observations_enabled=not args.skip_observations,
        glm_enabled=run_glm, amount_reports_enabled=args.include_amount_reports,
        stage_errors=errors, glm_warnings=glm_warnings)
    path=save_report(report,args.output_root,cycles)
    print('CASE LOCAL COMPLETENESS INVENTORY: '+str(path), flush=True)
    print('  '+str(len(report['model_stores']))+' requested stores; '+
          str(len(report['missing_or_empty_stores']))+' missing/empty; '+
          str(len(report['present_but_uncataloged']))+' present but uncataloged',flush=True)
    if report['missing_or_empty_stores']:
        print('  MISSING/EMPTY: '+', '.join(report['missing_or_empty_stores']),flush=True)
    if report['present_but_uncataloged']:
        print('  UNCATALOGED: '+', '.join(report['present_but_uncataloged']),flush=True)
    if report.get('missing_analysis_groups'):
        print('  ANALYSIS NOT FOUND IN LOCAL ZARR: '+', '.join(report['missing_analysis_groups']),flush=True)
    if errors:
        print('\nCASE FINISHED WITH ERRORS:',flush=True)
        for error in errors: print('  '+error,flush=True)
        return 1
    if glm_warnings:
        print('\nCASE PASS COMPLETE WITH OPTIONAL GLM WARNINGS: primary forecast, analysis, '
              'sounding and requested observation stages completed. '
              f'{len(glm_warnings)} GLM batch(es) need another attempt.', flush=True)
        print('GLM hours with no complete cached GeoJSON will be retried on the next '
              'execution of this case.', flush=True)
    else:
        print('\nCASE STAGES FINISHED: checking actual local forecast, analysis and observation evidence.',flush=True)
    if report['missing_or_empty_stores'] or report['present_but_uncataloged'] or glm_warnings or report['status']=='missing_all_analysis':
        print('CASE INCOMPLETE: missing/uncataloged data require source recovery or a later retry.',flush=True)
        return 3
    return 0


def main(argv=None):
    directory=Path(__file__).resolve().parent
    parser=argparse.ArgumentParser(description=__doc__,formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    mutually=parser.add_mutually_exclusive_group(required=True)
    mutually.add_argument('--cycle',help='Single model initialization YYYYMMDDHH UTC')
    mutually.add_argument('--cycles',help='Comma-separated individual UTC initializations, including mixed 00/01 UTC families')
    mutually.add_argument('--start-cycle',help='First initialization YYYYMMDDHH UTC (requires --end-cycle)')
    mutually.add_argument('--retire-cycles',help='Comma-separated protected UTC cycle initializations to release (preview only unless --confirm-retire)')
    parser.add_argument('--confirm-retire',action='store_true',
                        help='Explicitly remove --retire-cycles from protection; BACKUP JSON first, NEVER delete data')
    parser.add_argument('--end-cycle',help='Last initialization YYYYMMDDHH UTC (inclusive, every 6 hours)')
    parser.add_argument('--model-sets',help='Comma-separated viewer set IDs: '+', '.join(VIEWER_MODEL_SETS))
    parser.add_argument('--models',default=None,help='all (regional legacy), regional, gfs, ai, global, all-operational, all-supported or comma-separated IDs')
    parser.add_argument('--mode',choices=['missing','all'],default='missing',
                        help='missing recovers absent fields; all overwrites existing model/analysis records')
    parser.add_argument('--execute',action='store_true',help='Low-priority recovery: yield before small jobs without blocking real-time cron admission; otherwise preview only')
    parser.add_argument('--lowlevel-shear-only',action='store_true',
                        help='Only repair previously processed RRFS/REFS-member 0-1 km shear; skip soundings, analyses, observations')
    parser.add_argument('--no-publish',action='store_true',help='Store data locally only')
    parser.add_argument('--refresh-official-tracks',action='store_true',
                        help='Re-run official gettrk on available native GRIB for selected cycles; needs gettrk executable and preserved GRIB sources')
    parser.add_argument('--tracker-root',type=Path,default=None,
                        help='Installed NOAA GFDL vortex tracker directory')
    parser.add_argument('--track-archive-root',type=Path,default=None,
                        help='Existing durable official ATCF/SQLite archive outside Zarr')
    parser.add_argument('--track-backup-root',type=Path,default=None,
                        help='Existing official tracker backup directory, distinct from archive')
    parser.add_argument('--track-work-root',type=Path,default=None,
                        help='Official tracker scratch/work directory')
    parser.add_argument('--refresh-surface-weather',action='store_true',
                        help='Rebuild available surface-weather GeoJSON for selected case cycles; products remain on the independent short-lived overlay retention policy')
    parser.add_argument('--surface-weather-output-root',type=Path,default=None,
                        help='Same local GeoJSON directory used by the standalone surface-weather cron')
    parser.add_argument('--gfs-v17-base-dir',default=None,
                        help='Optional preferred real-time GFSv17 GRIB root')
    parser.add_argument('--gfs-v17-archive-dir',default=None,
                        help='Optional fallback GFSv17 EVS_archive GRIB root')
    parser.add_argument('--ai-source',choices=('local','remote'),default=None,
                        help='AI/GEFS source mode (defaults to current configuration or local)')
    parser.add_argument('--ai-nomads-fallback',action='store_true',default=True,
                        help='Use historical remote fallback if WCOSS2 AI source is missing (default on for cases)')
    parser.add_argument('--no-ai-remote-fallback',dest='ai_nomads_fallback',action='store_false',
                        help='Opt out of remote AI source recovery')
    parser.add_argument('--skip-verification-f000',action='store_true',
                        help='Skip reconstructing time-matched GFSv16 F000 reference stores for global cases; protected for later retry')
    parser.add_argument('--skip-analysis',action='store_true',help='Do not collect/regrid verification analyses or RAP soundings')
    parser.add_argument('--skip-soundings',action='store_true',help='Do not create or publish forecast/RAP sounding profiles')
    parser.add_argument('--reprocess-soundings',action='store_true',help='Refresh existing sounding hours from native fields even in --mode missing')
    parser.add_argument('--reprocess-analysis',action='store_true',help='Force native verification/analysis reprocessing even in --mode missing; aligned fields will refresh')
    parser.add_argument('--include-amount-reports',dest='include_amount_reports',action='store_true',default=True,
                        help='Backfill CoCoRaHS and authorized Synoptic quantitative precipitation/snow reports (default on)')
    parser.add_argument('--skip-amount-reports',dest='include_amount_reports',action='store_false',
                        help='Opt out of historical quantitative observation retrieval')
    parser.add_argument('--skip-observations',action='store_true',help='Do not retrieve Synoptic or mPING reports')
    parser.add_argument('--skip-glm',action='store_true',help='Do not collect GLM lightning even when GLM_ENABLED=1 in the shared configuration')
    parser.add_argument('--rights-confirmed',action='store_true',help='Confirm authority to publish Synoptic and mPING reports to the restricted viewer')
    parser.add_argument('--retention-days',type=int,default=None,
                        help='Native analysis retention (1–366 days); defaults to CASE_RETENTION_DAYS / RETENTION_DAYS / 7')
    parser.add_argument('--config-file',type=Path,
                        default=default_converter_config(directory),
                        help='Trusted shared cron/case configuration file (auto-loaded when present)')
    parser.add_argument('--workers',type=int,default=None,
                        help='Historical model workers; defaults to CASE_WORKERS or 2, independently of production workers')
    parser.add_argument('--max-aligned-stores',type=int,default=2500,
                        help='Maximum updated alignment stores per 6-hour case batch')
    parser.add_argument('--aligned-workers',type=int,default=None,
                        help='Analysis alignment workers (any positive integer); overrides CASE_ALIGNED_WORKERS / ALIGNED_WORKERS')
    parser.add_argument('--sounding-workers',type=int,default=None,
                        help='Sounding-hour decodes (any positive integer); overrides CASE_SOUNDING_WORKERS / SOUNDING_PROFILE_HOUR_WORKERS')
    parser.add_argument('--stage-workers',type=int,default=None,
                        help='Independent historical stages (v1.5.105 default 4; CLI overrides old CASE_STAGE_WORKERS)')
    parser.add_argument('--profile-stage-limit',type=int,default=None,
                        help='Maximum concurrent sounding model stages (default 2)')
    parser.add_argument('--publish-stage-limit',type=int,default=None,
                        help='Maximum simultaneous case publication stages (default 1)')
    parser.add_argument('--case-hosts',default=None,
                        help='Optional pre-authorized shared-filesystem SSH workers, comma-separated; local always participates')
    parser.add_argument('--case-host-slots',type=int,default=None,
                        help='Maximum decode subprocesses assigned to each remote host (default 1)')
    parser.add_argument('--no-case-adaptive-throttle',dest='case_adaptive_throttle',action='store_false',
                        help='Disable conservative new-stage throttling on multiple live forecast locks')
    parser.set_defaults(case_adaptive_throttle=True)
    parser.add_argument('--publish-workers',type=int,default=None,
                        help='SSH/SCP publishers (any positive integer); overrides CASE_PUBLISH_WORKERS / PUBLISH_WORKERS')
    parser.add_argument('--case-nice',type=int,default=None,
                        help='Historical CPU nice level (5..19; default 15)')
    parser.add_argument('--case-poll-seconds',type=int,default=None,
                        help='Seconds to wait between idle/admission checks (2..60; default 12)')
    parser.add_argument('--lock-dir',type=Path,default=None,
                        help='Canonical cron BASE_DIR for all case/cron lock files (defaults to protected-cycles directory)')
    parser.add_argument('--output-root',type=Path,default=None)
    parser.add_argument('--work-root',type=Path,default=None)
    parser.add_argument('--protected-cycles-file',type=Path,default=None)
    parser.add_argument('--secrets-file',type=Path,default=None)
    parser.add_argument('--publish-host',default=None)
    parser.add_argument('--publish-dir',default=None)
    parser.add_argument('--wgrib2',default=None,help='Explicit installed wgrib2 executable (if needed)')
    parser.add_argument('--python',default=sys.executable,help='Python executable from the configured processing environment')
    args=parser.parse_args(argv)
    try:
        supplied_args = argv if argv is not None else sys.argv[1:]
        explicit_config = any(x == '--config-file' or x.startswith('--config-file=')
                              for x in supplied_args)
        if explicit_config and not args.config_file.is_file():
            raise ValueError(f'Explicit --config-file not found: {args.config_file}')
        config = read_worker_config(args.config_file.expanduser().absolute())
        # Retirement is metadata-only; bypass worker/rights/download initialization.
        # In particular, never run the recovery --execute path or set cron/resource state.
        if args.retire_cycles is not None:
            # Whitelist retirement flags rather than trying to enumerate every
            # future recovery option: no accidental download/publish side effects.
            permitted = {'--retire-cycles', '--confirm-retire', '--config-file',
                         '--protected-cycles-file', '--lock-dir'}
            unknown = [part.split('=', 1)[0] for part in supplied_args
                       if part.startswith('--') and part.split('=', 1)[0] not in permitted]
            if unknown:
                raise ValueError('Retirement cannot be combined with recovery flags: '
                                 + ', '.join(sorted(set(unknown))))
            if args.protected_cycles_file is None:
                args.protected_cycles_file = Path(config.get('PROTECTED_CYCLES_FILE',
                    str(directory/'protected_cycles.json'))).expanduser()
            # Verify only the live operational file, not any neighboring backup or local test file.
            args.protected_cycles_file = args.protected_cycles_file.expanduser().absolute()
            return retire_cases(args, selected_cycles(args.retire_cycles), directory)
        if args.confirm_retire:
            raise ValueError('--confirm-retire requires --retire-cycles')
        worker_sources = resolve_worker_settings(args, config)
        resolve_glm_settings(args, config)
        if args.model_sets and args.models is not None:
            raise ValueError('Use --model-sets or --models, not both')
        if args.models is None and not args.model_sets:
            args.models = config.get('MODELS', 'all')
        if args.ai_source is None:
            args.ai_source = config.get('AI_SOURCE_MODE','local').strip().lower()
        if args.ai_source not in ('local','remote'):
            raise ValueError('AI_SOURCE_MODE must be local or remote')
        case_base=args.protected_cycles_file.parent if args.protected_cycles_file else directory
        if args.tracker_root is None:
            args.tracker_root=Path(config.get('OFFICIAL_GETTRK_ROOT',
                '/lfs/h2/emc/vpppg/noscrub/thomas.hultquist/gettrk_test/GFDL-VortexTracker')).expanduser()
        if args.track_archive_root is None:
            args.track_archive_root=Path(config.get('OFFICIAL_TRACK_ARCHIVE_ROOT',
                str(case_base/'low_track_research_archive'/'official_gettrk'))).expanduser()
        if args.track_backup_root is None:
            args.track_backup_root=Path(config.get('OFFICIAL_TRACK_BACKUP_ROOT',
                str(case_base/'low_track_research_backup'/'official_gettrk'))).expanduser()
        if args.track_work_root is None:
            args.track_work_root=Path(config.get('OFFICIAL_TRACK_WORK_ROOT',
                str(case_base/'work'/'official_gettrk'))).expanduser()
        args.track_stage_workers=min(1,int(config.get('OFFICIAL_TRACK_STAGE_WORKERS','1')))
        args.track_stage_total_workers=min(2,int(config.get('OFFICIAL_TRACK_STAGE_TOTAL_WORKERS','2')))
        if args.wgrib2 is None:
            args.wgrib2=config.get('WGRIB2_BIN')
        args.amount_source=config.get('METAR_AMOUNT_SOURCE','synoptic').strip().lower()
        args.metar_precip_enabled=config.get('METAR_PRECIP_ENABLED','0') == '1'
        args.metar_precip_rights_confirmed=config.get('METAR_PRECIP_RIGHTS_CONFIRMED','0') == '1'
        args.cocorahs_enabled=config.get('COCORAHS_ENABLED','1') == '1'
        args.precip_snow_publish=config.get('PRECIP_SNOW_REPORT_PUBLISH','1') == '1'
        if args.amount_source not in ('synoptic','awc','none'):
            raise ValueError('METAR_AMOUNT_SOURCE must be synoptic, awc, or none')
        if args.gfs_v17_base_dir is None:
            args.gfs_v17_base_dir = config.get('GFS_V17_BASE_DIR')
        if args.gfs_v17_archive_dir is None:
            args.gfs_v17_archive_dir = config.get('GFS_V17_ARCHIVE_DIR')
        if args.surface_weather_output_root is None:
            args.surface_weather_output_root = Path(config.get('SURFACE_WEATHER_OUTPUT_ROOT',str(directory/'surface_weather'))).expanduser()
        try:
            args.surface_weather_max_points = int(config.get('SURFACE_WEATHER_MAX_POINTS','90000'))
        except ValueError as exc:
            raise ValueError('SURFACE_WEATHER_MAX_POINTS must be an integer') from exc
        if not 2000 <= args.surface_weather_max_points <= 1500000:
            raise ValueError('SURFACE_WEATHER_MAX_POINTS must be 2000..1500000')
        if args.protected_cycles_file is None:
            args.protected_cycles_file = Path(config.get('PROTECTED_CYCLES_FILE',
                                                         str(directory/'protected_cycles.json'))).expanduser()
        if args.secrets_file is None:
            args.secrets_file = Path(config.get('PTYPE_OBS_SECRETS_FILE',
                                                str(directory/'ptype_obs_secrets.sh'))).expanduser()
        if args.output_root is None:
            args.output_root = Path(config.get('OUTPUT_ROOT', str(directory/'zarr'))).expanduser()
        if args.work_root is None:
            args.work_root = Path(config.get('WORK_ROOT', str(directory/'work'))).expanduser()
        if args.publish_host is None:
            args.publish_host = config.get('PUBLISH_HOST', 'thultquist@rzdm.ncep.noaa.gov')
        if args.publish_dir is None:
            args.publish_dir = config.get('PUBLISH_DIR',
                '/home/people/emc/www/htdocs/users/verification_restricted/test/trh/dynamic_viewer/data')
        no_publish_config = config.get('NO_PUBLISH', '0').strip()
        if no_publish_config not in ('0', '1'):
            raise ValueError(f'NO_PUBLISH must be 0 or 1, not {no_publish_config!r}')
        if no_publish_config == '1':
            args.no_publish = True
        if args.retention_days is None:
            raw_retention = config.get('CASE_RETENTION_DAYS', config.get('RETENTION_DAYS','7'))
            try:
                args.retention_days = int(raw_retention)
            except ValueError as exc:
                raise ValueError(f'Invalid configured retention days {raw_retention!r}') from exc
        if not 1 <= args.retention_days <= 366:
            raise ValueError('--retention-days must be in 1–366')
        # Match cron's one-thread-per-native-decoder policy.  Bounded process
        # pools cannot respect a CPU budget if each decoder spawns many BLAS
        # or OpenMP threads.  These assignments affect only this case run and
        # its subprocesses, not the parent shell or cron configuration.
        # Explicit case recovery is lower priority; yield at safe stage boundaries
        # to live cron runs unless the operator specifically disables it.
        args.case_yield_enabled = config.get('EVU_CASE_YIELD_ENABLED', '1') == '1'
        if config.get('EVU_CASE_YIELD_ENABLED', '1') not in ('0','1'):
            raise ValueError('EVU_CASE_YIELD_ENABLED must be 0 or 1')
        args.case_yield_cooldown = int(config.get('EVU_CASE_YIELD_COOLDOWN_SECONDS','600'))
        args.priority_request_ttl = int(config.get('EVU_PRIORITY_REQUEST_TTL_SECONDS','1800'))
        if not 60 <= args.case_yield_cooldown <= 3600 or not 60 <= args.priority_request_ttl <= 7200:
            raise ValueError('Invalid historical-case priority yield cooldown/TTL')
        args.concurrent_lanes = config.get('EVU_CONCURRENT_LANES','0') == '1'
        if config.get('EVU_CONCURRENT_LANES','0') not in ('0','1'):
            raise ValueError('EVU_CONCURRENT_LANES must be 0 or 1')
        args.profile_stage_limit = int(args.profile_stage_limit if args.profile_stage_limit is not None
                                       else config.get('CASE_PROFILE_STAGE_LIMIT','2'))
        args.publish_stage_limit = int(args.publish_stage_limit if args.publish_stage_limit is not None
                                       else config.get('CASE_PUBLISH_STAGE_LIMIT','1'))
        args.case_host_slots = int(args.case_host_slots if args.case_host_slots is not None
                                   else config.get('CASE_HOST_SLOTS','1'))
        args.case_hosts = (args.case_hosts if args.case_hosts is not None
                           else config.get('CASE_REMOTE_HOSTS',''))
        if config.get('CASE_ADAPTIVE_THROTTLE','1') not in ('0','1'):
            raise ValueError('CASE_ADAPTIVE_THROTTLE must be 0 or 1')
        if '--no-case-adaptive-throttle' not in supplied_args:
            args.case_adaptive_throttle = config.get('CASE_ADAPTIVE_THROTTLE','1') == '1'
        if not 1 <= args.profile_stage_limit <= 4:
            raise ValueError('--profile-stage-limit must be 1..4')
        if not 1 <= args.publish_stage_limit <= 2:
            raise ValueError('--publish-stage-limit must be 1..2')
        if not 1 <= args.case_host_slots <= 4:
            raise ValueError('--case-host-slots must be 1..4')
        if args.case_nice is None:
            args.case_nice = int(config.get('EVU_CASE_NICE','15'))
        if not 5 <= args.case_nice <= 19:
            raise ValueError('--case-nice must be 5..19')
        if args.case_poll_seconds is None:
            args.case_poll_seconds = int(config.get('EVU_CASE_POLL_SECONDS','12'))
        if not 2 <= args.case_poll_seconds <= 60:
            raise ValueError('--case-poll-seconds must be 2..60')
        if args.execute:
            # Adjust only THIS Python process and its descendants; production
            # cron processes are never modified.
            try:
                current_nice = os.nice(0)
                os.nice(max(0, args.case_nice-current_nice))
            except OSError as exc:
                print('WARNING: historical CPU nice adjustment unavailable: '+str(exc),flush=True)
            ionice = shutil.which('ionice')
            if ionice:
                result = subprocess.run([ionice,'-c','3','-p',str(os.getpid())],
                                        check=False, stdout=subprocess.DEVNULL,
                                        stderr=subprocess.DEVNULL)
                if result.returncode:
                    print('WARNING: idle-class ionice unavailable; using CPU nice + worker limits',flush=True)
            for name in ('OMP_NUM_THREADS', 'OMP_THREAD_LIMIT', 'MKL_NUM_THREADS',
                         'OPENBLAS_NUM_THREADS', 'NUMEXPR_NUM_THREADS'):
                os.environ[name] = '1'
        print(f'Case resource policy: nice={args.case_nice}, idle I/O class where supported, '
              f'poll={args.case_poll_seconds}s, concurrent_lanes={args.concurrent_lanes}; '
              'live cron admission unchanged', flush=True)
        print('Case worker settings: ' + ', '.join(
            f'{key}={getattr(args, key)} ({worker_sources[key]})'
            for key in CASE_WORKER_DEFAULTS), flush=True)
        if args.cycle:
            if args.end_cycle: parser.error('--end-cycle is only valid with --start-cycle')
            cycles=[parse_cycle(args.cycle)]
        elif args.cycles:
            if args.end_cycle: parser.error('--end-cycle is only valid with --start-cycle')
            cycles=selected_cycles(args.cycles)
        else:
            if not args.end_cycle: parser.error('--start-cycle requires --end-cycle')
            first,last=parse_cycle(args.start_cycle),parse_cycle(args.end_cycle)
            if first.hour not in (0,6,12,18) or last.hour not in (0,6,12,18):
                raise ValueError('Range cycles are 6-hourly 00/06/12/18; use --cycles for NBM slots')
            cycles=cycles_between(first,last)
        selected=model_set_ids(args.model_sets) if args.model_sets else model_ids(args.models)
        models_for_cycles(cycles, selected)
        if not 1 <= args.workers <= 8:parser.error('--workers must be 1..8 for historical recovery')
        if not 1 <= args.max_aligned_stores <= 5000:parser.error('--max-aligned-stores must be 1–5000')
        if args.aligned_workers < 1:parser.error('--aligned-workers must be positive')
        if not 1 <= args.stage_workers <= 8:parser.error('--stage-workers must be 1..8 for historical recovery')
        if not 1 <= args.sounding_workers <= 4:parser.error('--sounding-workers must be 1..4 for historical recovery')
        if args.publish_workers < 1:parser.error('--publish-workers must be positive')
        if args.workers * args.stage_workers > 32:
            parser.error('historical decode upper bound --workers * --stage-workers must be <= 32')
        args.output_root=args.output_root.expanduser().resolve()
        args.work_root=args.work_root.expanduser().resolve()
        args.protected_cycles_file=args.protected_cycles_file.expanduser().absolute()
        args.secrets_file=args.secrets_file.expanduser().absolute()
        perf_enabled = config.get('EVU_PERF_ENABLED', os.environ.get('EVU_PERF_ENABLED', '0'))
        if perf_enabled not in ('0', '1'):
            raise ValueError('EVU_PERF_ENABLED must be 0 or 1')
        os.environ['EVU_PERF_ENABLED'] = perf_enabled
        os.environ['EVU_PERF_SAMPLE_SECONDS'] = config.get('EVU_PERF_SAMPLE_SECONDS',
            os.environ.get('EVU_PERF_SAMPLE_SECONDS', '5'))
        os.environ['EVU_PERF_RETENTION_DAYS'] = config.get('EVU_PERF_RETENTION_DAYS',
            os.environ.get('EVU_PERF_RETENTION_DAYS', '14'))
        perf_dir = config.get('EVU_PERF_LOG_DIR', os.environ.get('EVU_PERF_LOG_DIR'))
        if not perf_dir:
            perf_base = args.lock_dir if args.lock_dir is not None else args.protected_cycles_file.parent
            perf_dir = str(perf_base / 'logs' / 'performance')
        os.environ['EVU_PERF_LOG_DIR'] = perf_dir
        # Persistent case log begins before planning, regardless of stage count.
        # No changes to operational cron log destinations or worker pools.
        with CaseRunLogging(args.work_root, cycles) as case_log:
          print('CASE LOG: '+str(case_log.path), flush=True)
          with perf_monitor.PerformanceMonitor('historical_case', perf_dir,
                float(os.environ['EVU_PERF_SAMPLE_SECONDS']),
                int(os.environ['EVU_PERF_RETENTION_DAYS'])) as monitor:
              monitor.set_command('create_case.py ' + ' '.join(supplied_args))
              perf_monitor.record_event('run_config', workflow='historical_case',
                  cycles=len(cycles), models=list(selected), model_workers=args.workers,
                  stage_workers=args.stage_workers, sounding_workers=args.sounding_workers,
                  aligned_workers=args.aligned_workers, publish_workers=args.publish_workers,
                  glm_enabled=bool(args.glm_enabled and args.glm_case_enabled and not args.skip_glm))
              case_status = execute(args,cycles,selected)
              monitor.set_exit_status(case_status)
              return case_status
    except (ValueError,RuntimeError,OSError) as exc:
        parser.error(str(exc))


if __name__=='__main__':
    sys.exit(main())
