#!/usr/bin/env python3
"""Bounded concurrent admission for low-priority historical recovery.

A running operational forecast is not a resource-exhaustion signal. Let distinct
forecast cycles share spare capacity: native converters own per-family/per-cycle
Zarr locks and catalog locks; the case owns just one small low-nice worker.
Legacy shared observation/probability writer gates remain exclusive until their
writers gain the same fine-grained protection. Never unlink flock files.
"""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import re
import threading
import time


class CaseResourceGovernor:
    def __init__(self, lock_root, output_root, *, work_root=None, concurrent_lanes=False,
                 poll_seconds=12, priority_request_ttl=1800,
                 clock=None, sleeper=None):
        self.root = Path(lock_root)
        self.output_root = Path(output_root)
        self.work_root = Path(work_root) if work_root is not None else self.root/'work'
        self.concurrent = bool(concurrent_lanes)
        self.poll = float(poll_seconds)
        self.ttl = float(priority_request_ttl)
        self.clock = clock or time.monotonic
        self.sleep = sleeper or time.sleep
        self._log_lock = threading.Lock()
        self._last_message = 0

    @staticmethod
    def _busy(path):
        """Probe an existing flock inode without changing/unlinking it."""
        path = Path(path)
        if not path.is_file() or path.is_symlink():
            return False
        fd = None
        try:
            fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
        except (BlockingIOError, PermissionError):
            return True  # Fail safely if ownership cannot be determined.
        except FileNotFoundError:
            return False
        finally:
            if fd is not None:
                os.close(fd)

    @staticmethod
    def family(stage_name):
        if stage_name.startswith(('forecast_regional_', 'forecast_profiles_')):
            return 'regional'
        if stage_name.startswith(('forecast_gfs_', 'gfs_v16_reference_f000_')):
            return 'gfs'
        if stage_name.startswith('forecast_ai_'):
            return 'ai'
        if stage_name.startswith('forecast_refs_prob_'):
            return 'refs_prob'
        if stage_name.startswith('forecast_nbm_prob_'):
            return 'nbm_prob'
        if stage_name.startswith('forecast_nbm_'):
            return 'nbm_ndfd'
        if stage_name.startswith(('native_analysis_', 'aligned_analysis_', 'rap_profiles_')):
            return 'analysis'
        if stage_name.startswith(('observations_', 'quantitative_reports_',
                                  'spc_', 'glm_lightning_')):
            return 'obs'
        if stage_name.startswith('official_track_'):
            return 'tracks'
        if stage_name.startswith('surface_weather_'):
            return 'surface'
        return 'other'

    def _family_locks(self, stage_name, command_args=()):
        family = self.family(stage_name)
        if family == 'refs_prob':
            return (self.root/'work'/'refs_prob_cron.lock',)
        if family == 'nbm_prob':
            slot = re.search(r'_\d{8}_(\d\d)$', stage_name)
            kind = 'nbm_qmd_prob_cron.lock' if slot and slot.group(1) in ('00','06','12','18') else 'nbm_prob_cron.lock'
            return (self.root/'work'/kind,)
        if family == 'nbm_ndfd':
            cmd = list(command_args)
            mode = cmd[cmd.index('--mode')+1] if '--mode' in cmd else 'both'
            if mode not in ('nbm', 'ndfd', 'both'):
                raise ValueError('Unexpected NBM/NDFD source mode: ' + mode)
            names = ('nbm','ndfd') if mode == 'both' else (mode,)
            return tuple(self.root/('.nbm_ndfd_'+name+'_cron.lock') for name in names)
        if stage_name.startswith('native_analysis_'):
            return (self.root/('.evu_analysis_backfill.lock' if self.concurrent
                               else '.multisource_cron.lock'),)
        if stage_name.startswith('rap_profiles_'):
            return (self.work_root/'.rap_profile_fast.lock',)
        if family == 'tracks':
            return (self.root/'.official_gettrk.lock',)
        if family == 'surface':
            return (self.root/'work'/'surface_weather.lock',)
        return ()

    def _operational_paths(self, stage_name):
        """Only legacy shared writers require a global operational exclusion.

        In particular do NOT gate a different historical forecast cycle on
        .evu_ai_operational_*.lock, .evu_gfs_operational_*.lock, or regional
        wrapper locks. The native per-cycle locks protect same-cycle writes and
        the catalog locks serialize shared metadata commits. One historical
        process remains low-nice and strictly worker-capped.
        """
        family = self.family(stage_name)
        if family in ('regional', 'gfs', 'ai'):
            return
        if family in ('analysis','obs'):
            yield self.root/('.evu_analysis_fresh.lock' if self.concurrent
                            else '.multisource_cron.lock')
            return
        # Legacy REFS/NBM/surface/tracks writer serialization remains intact.

    def recommended_stage_limit(self, requested: int) -> int:
        """Throttle *admission* modestly during multiple active forecast lanes.

        Never stop a running converter or use a lock-file's existence as load
        evidence.  The native family flock probe checks actual occupancy.
        This is an intentionally conservative proxy until WCOSS2 metrics can
        quantify shared metadata and I/O saturation across all nodes.
        """
        count = 0
        for pattern in ('.evu_ai_operational_*.lock',
                        '.evu_gfs_operational_*.lock',
                        '.evu_regional_operational_*.lock'):
            for path in self.root.glob(pattern):
                if self._busy(path):
                    count += 1
        if count >= 3: return max(1, requested - 2)
        if count >= 2: return max(1, requested - 1)
        return requested

    def _pending(self, stage_name):
        family = self.family(stage_name)
        # Pending polls signal priority, NOT exclusive occupancy. For the
        # forecast families the process nice/I-O/worker caps do the yielding.
        # Legacy analysis/observation writers are still gated for integrity.
        kind = {'analysis':'obs','obs':'obs'}.get(family)
        if not kind:
            return ()
        path = self.root/('.priority_request_'+kind)
        try:
            stamp = int(path.read_text(encoding='ascii').strip())
        except (OSError, ValueError):
            return ()
        return ('pending_'+kind+'_realtime',) if 0 <= time.time()-stamp <= self.ttl else ()

    def blockers(self, stage_name, command_args=()):
        """Nonblocking scheduler preflight, rechecked under locks at launch."""
        paths = list(self._operational_paths(stage_name))
        paths.extend(self._family_locks(stage_name, command_args))
        result = [path.name for path in paths if self._busy(path)]
        return tuple(dict.fromkeys(result + list(self._pending(stage_name))))

    def active_operational(self, stage_name='', command_args=()):
        """Compatibility alias with family-scoped meaning."""
        return list(self.blockers(stage_name, command_args))

    def _try_locks(self, paths):
        held = []
        try:
            for path in paths:
                path.parent.mkdir(parents=True, exist_ok=True)
                if path.is_symlink():
                    raise ValueError(f'Unsafe symlink case writer lock: {path}')
                fd = os.open(path, os.O_CREAT | os.O_APPEND | os.O_RDWR |
                             getattr(os, 'O_NOFOLLOW', 0), 0o644)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BaseException:
                    os.close(fd)
                    raise
                held.append(fd)
            return held
        except BlockingIOError:
            for fd in reversed(held):
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)
            return None
        except BaseException:
            for fd in reversed(held):
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)
            raise

    def _announce(self, message):
        now = self.clock()
        with self._log_lock:
            if now-self._last_message >= 60 or self._last_message == 0:
                print('CASE LOW PRIORITY: '+message, flush=True)
                self._last_message = now

    @contextmanager
    def slot(self, stage_name='', command_args=()):
        """Hold a matching legacy writer lock for just ONE native command."""
        paths = self._family_locks(stage_name, command_args)
        while True:
            busy = self.blockers(stage_name, command_args)
            if busy:
                self._announce('waiting on '+self.family(stage_name)+' for '+stage_name+': '+', '.join(busy[:5]))
                self.sleep(self.poll)
                continue
            locks = self._try_locks(paths)
            if locks is not None:
                # Recheck operational-only paths AFTER acquiring family lock.
                # Our own family locks necessarily appear busy during this probe.
                active = [p.name for p in self._operational_paths(stage_name) if self._busy(p)]
                active += list(self._pending(stage_name))
                if not active:
                    break
                for fd in reversed(locks):
                    fcntl.flock(fd, fcntl.LOCK_UN)
                    os.close(fd)
                self._announce('yielding '+self.family(stage_name)+' before command: '+', '.join(active[:5]))
            else:
                self._announce('waiting for matching family writer: '+stage_name)
            self.sleep(self.poll)
        try:
            yield
        finally:
            for fd in reversed(locks):
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)
