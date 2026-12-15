#!/usr/bin/env python3
"""Cooperative safe-stage admission for current-cycle forecast and observation jobs.

No active historical stage is interrupted.  The case retains its exclusive
admission lock while temporarily releasing the execution and per-store locks;
only explicitly enabled urgent polls can enter during that window.
"""
import fcntl
from pathlib import Path
import subprocess
import time

KINDS = ('regional', 'obs', 'gfs', 'ai')
COMMANDS = {
    'regional': ('run_model_incremental_cron.sh', '--fast-only'),
    'obs': ('run_multimodel_cron.sh', '--fresh-only'),
    'gfs': ('run_gfs_incremental_cron.sh', '--fast-only'),
    'ai': ('run_ai_incremental_cron.sh', '--fast-only'),
}


class PriorityCaseYield:
    def __init__(self, directory, script_directory, lock_files, *, enabled=False,
                 cooldown_seconds=600, ttl_seconds=1800, runner=None, clock=None):
        self.directory = Path(directory)
        self.scripts = Path(script_directory)
        self.locks = lock_files  # startup, execution, regional writer, analysis writer
        self.enabled = enabled
        self.cooldown = cooldown_seconds
        self.ttl = ttl_seconds
        self.clock = clock or time.time
        self.runner = runner or subprocess.run
        self.last_yield = 0.0

    def requested(self):
        if not self.enabled or self.clock() - self.last_yield < self.cooldown:
            return ()
        now = self.clock()
        result = []
        for kind in KINDS:
            path = self.directory / ('.priority_request_' + kind)
            try:
                data = path.read_text(encoding='ascii').strip()
                stamp = int(data) if data.isdigit() else -1
                if 0 <= now - stamp <= self.ttl:
                    result.append(kind)
            except (OSError, ValueError):
                pass
        return tuple(result)

    def yield_to_priority(self):
        requests = self.requested()
        if not requests:
            return False
        # Acknowledge the exact request observed; a later request remains queued.
        for kind in requests:
            path = self.directory / ('.priority_request_' + kind)
            try:
                stamp = path.read_text(encoding='ascii').strip()
                if stamp.isdigit() and 0 <= self.clock() - int(stamp) <= self.ttl:
                    path.unlink()
            except OSError:
                pass
        self.last_yield = self.clock()
        print('CASE PRIORITY YIELD BEGIN for ' + ','.join(requests), flush=True)
        # The caller checks that ALL stage futures finished before this method.
        # Startup gate stays exclusive to prevent a different historical case
        # from taking ownership during the short urgent polling interval.
        for lock in reversed(self.locks[1:]):
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        try:
            for kind in requests:
                script, arg = COMMANDS[kind]
                script = self.scripts / script
                try:
                    completed = self.runner(['bash', str(script), arg], check=False)
                    rc = completed.returncode
                except OSError as exc:
                    rc = 127
                    print('CASE PRIORITY YIELD ERROR ' + kind + ': ' + str(exc), flush=True)
                print('CASE PRIORITY YIELD RESULT ' + kind + ' rc=' + str(rc), flush=True)
        finally:
            # Case reacquires the original ordering, waiting for any urgent
            # writer still active.  Locks must NEVER be deleted or replaced.
            for lock in self.locks[1:]:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            print('CASE PRIORITY YIELD END; all historical locks restored', flush=True)
        return True
