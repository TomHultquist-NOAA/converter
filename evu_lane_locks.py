"""Advisory cross-process locks for OMD EVU cycle writers and shared catalogs.

Each forecast family/cycle owns different Zarr stores. An operational cycle and an
older backfill cycle may run simultaneously, while a historical-case invocation
attempting the SAME cycle waits for the owner. Locks are held by the Python
process (not a parent shell) and survive across local/remote child stages.
Never unlink lock files; flock releases automatically when a process exits.
"""
from contextlib import contextmanager
from pathlib import Path
import fcntl
import re

_NAME = re.compile(r'^[a-z][a-z0-9_]*$')
_DATE = re.compile(r'^\d{8}$')
_CYCLE = re.compile(r'^(00|01|06|07|12|13|18|19)$')


def _lockdir(output_root):
    root = Path(output_root).expanduser().resolve()
    path = root / '.evu_locks'
    path.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise RuntimeError('Refusing symlink cycle-lock directory')
    # Mark the first concurrent release run so pre-existing published Zarrs
    # remain visible, but newly created stores without upload acknowledgments
    # cannot leak into a catalog assembled by a different cycle.
    marker = path / 'catalog_cutover_v1513.stamp'
    try:
        with marker.open('x') as f:
            f.write('First concurrent cycle-lock initialization\n')
    except FileExistsError:
        pass
    return path


@contextmanager
def cycle_lock(output_root, family, date, cycle):
    if not _NAME.fullmatch(str(family)) or not _DATE.fullmatch(str(date)) or not _CYCLE.fullmatch(str(cycle)):
        raise ValueError('Invalid cycle-lock family/date/cycle')
    path = _lockdir(output_root) / ('cycle_%s_%s_%s.lock' % (family, date, cycle))
    with path.open('a+') as fd:
        fcntl.flock(fd.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fd.fileno(), fcntl.LOCK_UN)


@contextmanager
def catalog_lock(output_root, family, wait=True):
    """A family catalog lock; optionally defer without waiting for other writers.

    Non-blocking acquisition yields False while another converter/publisher owns
    the lock. The caller must leave the durable retry journal intact and retry
    later. Existing ``with catalog_lock(...):`` users retain blocking behavior.
    """
    if not _NAME.fullmatch(str(family)):
        raise ValueError('Invalid catalog-lock family')
    path = _lockdir(output_root) / ('catalog_%s.lock' % family)
    with path.open('a+') as fd:
        try:
            fcntl.flock(fd.fileno(), fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        except BlockingIOError:
            if wait:
                raise
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(fd.fileno(), fcntl.LOCK_UN)

@contextmanager
def item_lock(output_root, key, wait=False):
    """Lock one valid-hour/analysis product. Return False rather than clobbering busy data.

    Callers must retry skipped products in their next reconciliation pass.
    """
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,110}', str(key)):
        raise ValueError('Invalid per-product lock key')
    path = _lockdir(output_root) / ('item_%s.lock' % key)
    with path.open('a+') as fd:
        try:
            fcntl.flock(fd.fileno(), fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(fd.fileno(), fcntl.LOCK_UN)
