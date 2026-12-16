"""Process-local serialized writer authority for one analytical storage root.

Background seal/catalog/manifest/Parquet commits for the same root share one
reentrant lock. Nested acquires from the same thread are allowed. The owner
quote/order loop must never acquire this fence.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


class WriterAuthority:
    """Reentrant lock plus concurrent-thread evidence for one storage root."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self._guard = threading.Lock()
        self._holders: dict[int, int] = {}
        self._threads_inside = 0
        self.max_occupancy = 0

    def enter(self) -> None:
        self.lock.acquire()
        ident = threading.get_ident()
        with self._guard:
            nest = self._holders.get(ident, 0)
            self._holders[ident] = nest + 1
            if nest == 0:
                self._threads_inside += 1
                if self._threads_inside > self.max_occupancy:
                    self.max_occupancy = self._threads_inside

    def exit(self) -> None:
        ident = threading.get_ident()
        with self._guard:
            nest = self._holders.get(ident, 0) - 1
            if nest <= 0:
                self._holders.pop(ident, None)
                self._threads_inside = max(0, self._threads_inside - 1)
            else:
                self._holders[ident] = nest
        self.lock.release()

    @property
    def occupancy(self) -> int:
        with self._guard:
            return self._threads_inside


_REGISTRY_LOCK = threading.Lock()
_AUTHORITIES: dict[str, WriterAuthority] = {}


def storage_root_key(root: Path) -> str:
    return str(Path(root).resolve())


def authority_for(root: Path) -> WriterAuthority:
    key = storage_root_key(root)
    with _REGISTRY_LOCK:
        authority = _AUTHORITIES.get(key)
        if authority is None:
            authority = WriterAuthority()
            _AUTHORITIES[key] = authority
        return authority


@contextmanager
def hold_writer(root: Path) -> Iterator[WriterAuthority]:
    """Serialize background writes for ``root``. Never call from the owner loop."""
    authority = authority_for(root)
    authority.enter()
    try:
        yield authority
    finally:
        authority.exit()
