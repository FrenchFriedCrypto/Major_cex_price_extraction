"""Explicit, process-bound leases for a selected runtime/mode's OS lock."""

import os
from pathlib import Path
import threading


class RuntimeBusy(RuntimeError):
    """An independent runtime owner could not acquire the selected mode lock."""


class InstanceLock:
    def __init__(self, path):
        path = Path(path)
        self.file = open(path, 'a+b')
        try:
            self.file.seek(0)
            if os.name == 'nt':
                import msvcrt
                if path.stat().st_size == 0:
                    self.file.write(b'0')
                    self.file.flush()
                    self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException as exc:
            self.file.close()
            if isinstance(exc, OSError):
                raise RuntimeBusy('This mode already has a running dashboard coordinator.') from exc
            raise

    def close(self):
        self.file.close()


class RuntimeOwnership:
    """A lease can be shared explicitly; an unrelated Store must acquire anew.

    Only the directory and lock sentinel are created before ownership. No Store,
    migration, evidence, log, or control file is created before the OS lock.
    """

    def __init__(self, root, mode):
        if mode not in ('demo', 'real'):
            raise ValueError('explicit demo or real mode required')
        self.root, self.mode = Path(root).resolve(), mode
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = InstanceLock(self.root / (mode + '.lock'))
        self._state = {'count': 1, 'pid': os.getpid(), 'guard': threading.RLock()}
        self.closed = False

    def check(self, root=None, mode=None):
        if (self.closed or self._state['pid'] != os.getpid() or self._lock.file.closed
                or (root is not None and Path(root).resolve() != self.root)
                or (mode is not None and mode != self.mode)):
            raise RuntimeError('Runtime ownership is closed, foreign, or belongs to another process.')

    def retain(self, root, mode):
        with self._state['guard']:
            self.check(root, mode)
            lease = object.__new__(type(self))
            lease.root, lease.mode = self.root, self.mode
            lease._lock, lease._state, lease.closed = self._lock, self._state, False
            self._state['count'] += 1
            return lease

    def close(self):
        if self.closed:
            return
        with self._state['guard']:
            if not self.closed:
                self.closed = True
                self._state['count'] -= 1
                if self._state['count'] == 0:
                    self._lock.close()

    def __enter__(self):
        self.check()
        return self

    def __exit__(self, *exc):
        self.close()

    def __del__(self):
        if hasattr(self, '_state'):
            self.close()
