"""OS exclusive ownership of one analytical storage root.

Acquire the lock before mutation, hold it until explicit close or process
exit, and never unlink or recreate a held lock file. Ownership ambiguity
fails closed. The owner quote/order loop must not wait on this lock.
"""

from __future__ import annotations

import fcntl
import os
import threading
from pathlib import Path


class OwnershipError(RuntimeError):
    """Storage-root ownership could not be established or verified."""


class RootLock:
    """Process-lifetime exclusive flock for one resolved storage root."""

    def __init__(self, root: Path) -> None:
        self._root = Path(root)
        self._lock_path = self._root / ".writer.lock"
        self._fd: int | None = None
        self._held = False

    @property
    def root(self) -> Path:
        return self._root

    @property
    def lock_path(self) -> Path:
        return self._lock_path

    @property
    def held(self) -> bool:
        return self._held

    def acquire(self) -> None:
        if self._held:
            raise OwnershipError("storage root lock already held by this object")
        # Creating the root directory is required to place the lock file.
        # All dataset, manifest, catalog, and recovery mutations happen after
        # the exclusive flock is held.
        self._root.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(str(self._lock_path), os.O_RDWR | os.O_CREAT, 0o644)
        except OSError as exc:
            raise OwnershipError("storage root lock file could not be opened") from exc
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise OwnershipError(
                "storage root is already exclusively owned; second process or constructor denied"
            ) from exc
        except OSError as exc:
            os.close(fd)
            raise OwnershipError("storage root lock acquisition is ambiguous") from exc
        self._fd = fd
        self._held = True

    def release(self) -> None:
        """Release the flock without unlinking the lock file."""
        if not self._held or self._fd is None:
            raise OwnershipError("storage root lock is not held")
        try:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        except OSError as exc:
            raise OwnershipError("storage root lock release is ambiguous") from exc
        finally:
            os.close(self._fd)
            self._fd = None
            self._held = False


_REGISTRY_LOCK = threading.Lock()
_LIVE_LOCKS: dict[str, RootLock] = {}


def storage_root_key(root: Path) -> str:
    return str(Path(root).resolve())


def acquire_root_ownership(root: Path) -> RootLock:
    """Fail closed if this process already owns the resolved root."""
    key = storage_root_key(root)
    with _REGISTRY_LOCK:
        live = _LIVE_LOCKS.get(key)
        if live is not None and live.held:
            raise OwnershipError(
                "in-process singleton writer already owns this storage root"
            )
        lock = RootLock(Path(root))
        lock.acquire()
        _LIVE_LOCKS[key] = lock
        return lock


def release_root_ownership(lock: RootLock) -> None:
    key = storage_root_key(lock.root)
    with _REGISTRY_LOCK:
        current = _LIVE_LOCKS.get(key)
        if current is not lock:
            raise OwnershipError("storage root lock registry mismatch")
        lock.release()
        _LIVE_LOCKS.pop(key, None)


def owner_holds(root: Path) -> bool:
    key = storage_root_key(root)
    with _REGISTRY_LOCK:
        live = _LIVE_LOCKS.get(key)
        return live is not None and live.held


def recover_dead_holder(root: Path) -> RootLock:
    """Explicit recovery after a dead holder. Verifies this process can take the lock.

    A live holder still denies acquisition. The lock file is never unlinked.
    """
    return acquire_root_ownership(root)
