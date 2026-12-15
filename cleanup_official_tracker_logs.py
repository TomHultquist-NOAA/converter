#!/usr/bin/env python3
"""Prune only transient official gettrk diagnostics and abandoned scratch.

The raw ATCF, archive DB, verifier/provenance data, parameter fixes, and compact
performance benchmarks are research records and are NEVER deleted here.
Uses a strict path/filename allow-list; intended to run under the official
tracker's exclusive flock at the beginning of each cron poll.
"""
from __future__ import annotations
import argparse
import datetime as dt
import os
from pathlib import Path
import re
import shutil
import sys

MODELS = r'(?:rrfs|refs_m00[1-5]|refs_mean|hrrr|gfs_v16|gfs_v17|aigfs|aigefs_mean|hgefs_mean|gefs_mean|eagle_solo)'
DIAGNOSTIC_DIR = re.compile(r'^' + MODELS + r'/\d{10}/[0-9a-f]{64}/gettrk\.log\.gz$')
FAILURE_DIR = re.compile(r'^' + MODELS + r'/\d{10}/\d{8}T\d{6}Z_\d+/gettrk\.log\.gz$')
SCRATCH_DIR = re.compile(r'^' + MODELS + r'_\d{8}_(?:00|06|12|18)00_[a-z0-9_]{8}$')
PERF_FILE = re.compile(r'^evu_perf_[A-Za-z0-9_.-]+_(?:samples|events)\.jsonl$|^evu_perf_[A-Za-z0-9_.-]+_summary\.(?:json|txt)$')


def age_cutoff(days: int, now: dt.datetime | None = None) -> float:
    if not 1 <= days <= 366:
        raise ValueError('retention-days must be 1..366')
    now = now or dt.datetime.now(dt.timezone.utc)
    if now.tzinfo is None:
        raise ValueError('now must be timezone-aware')
    return now.timestamp() - days * 86400


def ordinary_log_cleanup(root: Path, retention_days: int, now=None, dry_run=False):
    """Archive duplicate verbose logs only; preserve all compact research data."""
    cutoff = age_cutoff(retention_days, now)
    result = {'files': 0, 'bytes': 0}
    if not root.exists():
        return result
    if root.is_symlink() or not root.is_dir() or root.name != 'official_gettrk':
        raise ValueError('Refusing unsafe research archive root: ' + str(root))
    for subdir, pattern in (('diagnostics', DIAGNOSTIC_DIR), ('failures', FAILURE_DIR)):
        base = root / subdir
        if not base.exists():
            continue
        if base.is_symlink() or not base.is_dir():
            raise ValueError('Refusing symlinked archive diagnostic directory: ' + str(base))
        for p in base.rglob('gettrk.log.gz'):
            rel = p.relative_to(base).as_posix()
            if not pattern.fullmatch(rel) or p.is_symlink() or not p.is_file():
                continue
            st = p.stat()
            if st.st_mtime >= cutoff:
                continue
            if dry_run:
                print('WOULD REMOVE ' + str(p))
            else:
                p.unlink()
            result['files'] += 1
            result['bytes'] += st.st_size
    return result


def perf_cleanup(directory: Path, retention_days: int, now=None, dry_run=False):
    cutoff = age_cutoff(retention_days, now)
    result = {'files': 0, 'bytes': 0}
    if not directory.exists():
        return result
    if directory.is_symlink() or directory.name != 'performance' or not directory.is_dir():
        raise ValueError('Refusing unsafe performance log directory: ' + str(directory))
    for p in directory.iterdir():
        if not PERF_FILE.fullmatch(p.name) or p.is_symlink() or not p.is_file():
            continue
        st = p.stat()
        if st.st_mtime >= cutoff:
            continue
        if dry_run:
            print('WOULD REMOVE ' + str(p))
        else:
            p.unlink()
        result['files'] += 1
        result['bytes'] += st.st_size
    return result


def latest_tree_mtime(path: Path, cutoff: float):
    """Return True if any member has been modified recently; never follow links."""
    if path.stat().st_mtime >= cutoff:
        return True
    for parent, dirs, files in os.walk(path, followlinks=False):
        # A symlink inside an abandoned run may point outside; never traverse it.
        dirs[:] = [d for d in dirs if not (Path(parent) / d).is_symlink()]
        for name in files:
            p = Path(parent) / name
            try:
                if not p.is_symlink() and p.stat().st_mtime >= cutoff:
                    return True
            except OSError:
                return True
    return False


def scratch_cleanup(root: Path, retention_days: int, now=None, dry_run=False):
    """Remove only stale tempfile-created job dirs, never live/symlinked runs.

    This must be invoked while the exclusive official cron flock is held.
    Also skip directories with any recently modified member, in case a manual
    standalone pipeline was started outside the cron locking protocol.
    """
    cutoff = age_cutoff(retention_days, now)
    result = {'directories': 0}
    if not root.exists():
        return result
    if root.is_symlink() or root.name != 'official_gettrk' or not root.is_dir():
        raise ValueError('Refusing unsafe official gettrk scratch root: ' + str(root))
    for p in root.iterdir():
        if not SCRATCH_DIR.fullmatch(p.name) or p.is_symlink() or not p.is_dir():
            continue
        if latest_tree_mtime(p, cutoff):
            continue
        if dry_run:
            print('WOULD REMOVE abandoned scratch ' + str(p))
        else:
            shutil.rmtree(p)
        result['directories'] += 1
    return result


def capture_cap(path: Path, mib: int, dry_run=False):
    """Prevent a fixed append-only cron redirection file growing without bound."""
    if not 1 <= mib <= 1024:
        raise ValueError('capture-max-mib must be 1..1024')
    if path.name != 'low_tracks_cron.log' or path.is_symlink() or not path.is_file():
        return False
    if path.stat().st_size <= mib * 1048576:
        return False
    if dry_run:
        print('WOULD TRUNCATE oversized cron capture ' + str(path))
    else:
        # The independent timestamped run log is authoritative. A fixed
        # redirection file is an auxiliary safety net for early startup errors.
        with path.open('wb'):
            pass
    return True


def run(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--archive-root', type=Path, required=True)
    p.add_argument('--backup-root', type=Path, required=True)
    p.add_argument('--work-root', type=Path, required=True)
    p.add_argument('--performance-dir', type=Path, required=True)
    p.add_argument('--cron-capture', type=Path, required=True)
    p.add_argument('--retention-days', type=int, default=7)
    p.add_argument('--perf-retention-days', type=int, default=7)
    p.add_argument('--orphan-work-days', type=int, default=7)
    p.add_argument('--capture-max-mib', type=int, default=8)
    p.add_argument('--dry-run', action='store_true')
    a = p.parse_args(argv)
    if a.archive_root.resolve() == a.backup_root.resolve():
        p.error('Primary and backup archive paths must differ')
    counts = {}
    counts['primary'] = ordinary_log_cleanup(a.archive_root, a.retention_days, dry_run=a.dry_run)
    counts['backup'] = ordinary_log_cleanup(a.backup_root, a.retention_days, dry_run=a.dry_run)
    counts['performance'] = perf_cleanup(a.performance_dir, a.perf_retention_days, dry_run=a.dry_run)
    counts['orphan_scratch'] = scratch_cleanup(a.work_root, a.orphan_work_days, dry_run=a.dry_run)
    counts['capture_capped'] = capture_cap(a.cron_capture, a.capture_max_mib, dry_run=a.dry_run)
    print('Official tracker log cleanup: ' + str(counts), flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(run())
