#!/usr/bin/env python3
"""Persistent, private and live progress logging for manual historical cases."""
from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys
import threading

UTC = timezone.utc


class _Tee:
    def __init__(self, terminal, logfile, lock):
        self.terminal = terminal
        self.logfile = logfile
        self.lock = lock
        self.at_line_start = True

    def write(self, message):
        if not message:
            return 0
        with self.lock:
            self.terminal.write(message)
            for fragment in message.splitlines(keepends=True):
                if self.at_line_start:
                    self.logfile.write(datetime.now(UTC).strftime('[%Y-%m-%dT%H:%M:%SZ] '))
                self.logfile.write(fragment)
                self.at_line_start = fragment.endswith(('\n', '\r'))
            self.logfile.flush()
            self.terminal.flush()
        return len(message)

    def flush(self):
        with self.lock:
            self.logfile.flush()
            self.terminal.flush()

    def isatty(self):
        return self.terminal.isatty()

    @property
    def encoding(self):
        return self.terminal.encoding


class CaseRunLogging:
    """Save stdout/stderr and streaming child output to work/case_logs."""
    def __init__(self, work_root, cycles):
        self.root = Path(work_root)/'case_logs'
        self.cycles = cycles
        self.path = None
        self._handle = None

    def __enter__(self):
        if self.root.is_symlink():
            raise ValueError('Unsafe case logging directory: symlink')
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        tag = self.cycles[0].strftime('%Y%m%d%H') + '_' + self.cycles[-1].strftime('%Y%m%d%H')
        stamp = datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')
        self.path = self.root/('case_'+tag+'_'+stamp+'.log')
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0)
        self._handle = os.fdopen(os.open(self.path, flags, 0o600), 'w', encoding='utf-8', buffering=1)
        self._stdout = sys.stdout
        self._stderr = sys.stderr
        self._tee = _Tee(self._stdout, self._handle, threading.RLock())
        sys.stdout = sys.stderr = self._tee
        return self

    def __exit__(self, exc_type, exc, tb):
        sys.stdout, sys.stderr = self._stdout, self._stderr
        self._handle.flush()
        self._handle.close()
        return False


def run_streaming_subprocess(args, *, env=None, stage_name=''):
    """Stream child output to terminal/log and emit heartbeat if child is silent."""
    environment = os.environ.copy() if env is None else dict(env)
    environment['PYTHONUNBUFFERED'] = '1'
    with subprocess.Popen(args, env=environment, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True,
                          encoding='utf-8', errors='replace', bufsize=1) as child:
        def pump():
            for line in child.stdout:
                sys.stdout.write(line)
        thread = threading.Thread(target=pump, daemon=True,
                                  name='case-child-output')
        thread.start()
        while True:
            try:
                rc = child.wait(timeout=60)
                break
            except subprocess.TimeoutExpired:
                print('  CASE HEARTBEAT: '+(stage_name or Path(args[1]).name)+
                      ' still running (pid='+str(child.pid)+')', flush=True)
        thread.join()
        return rc
