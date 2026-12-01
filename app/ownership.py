"""Prefix-level ownership coordination for the POSIX shared-memory slots.

The slot segments live in the Linux shared-memory filesystem (``/dev/shm``)
and are addressed by a operator-chosen ``MASK_SHM_PREFIX``.  A prefix is the
identity of one *service instance* in the shared memory namespace: two API
processes started with the same prefix (for example the original service on
port 8000 and a second one the duty operator started on another port) must not
both own the same segment names.

The coordination has three pieces:

1. **Advisory ownership lock.**  An exclusive non-blocking ``flock(2)`` on
   ``/dev/shm/<prefix>.owner.lock`` is held for the whole lifetime of the
   :class:`PrefixLease`.  ``flock`` locks are released by the kernel when the
   holding process exits for any reason -- including ``SIGKILL`` or a crash --
   so a restart never waits on a dead owner.  A second live owner fails the
   lock immediately and :class:`PrefixInUseError` is raised *before* any
   segment is created or unlinked, so the running service's slots are left
   exactly as they were.

2. **Takeover sweep.**  Once the lock is acquired the caller is the unique
   owner (any previous holder is dead).  Every leftover segment carrying this
   prefix -- both the legacy fixed names ``<prefix>-<index>`` and the
   generation names ``<prefix>-g<generation>-<index>`` -- is unlinked as
   residual garbage.  This is what lets a restart with the original prefix
   clear crashed-instance slots even if the old process never ran its
   ``close()``.

3. **Generation-stamped segment names.**  Each lease mints a random
   ``generation`` and names its segments ``<prefix>-g<generation>-<index>``.
   Names are therefore unique per startup.  A late cleanup from the dead
   instance's resource tracker (or a delayed ``shm_unlink`` from its shutdown
   path) can only address the *old* generation's names; it can never unlink a
   segment of the newly published generation.  The reviewer opens the exact
   ``shm_name`` returned by the claim, so the new mask stays readable and its
   digest keeps verifying.

The lock file itself is never unlinked: unlinking a lock path while a peer is
starting would create a window in which two different inodes (and therefore
two independent ``flock`` domains) back the same path.  The file is a few
hundred bytes of metadata on tmpfs.
"""

from __future__ import annotations

import errno
import fcntl
import json
import os
import re
import socket
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

SHM_DIR = "/dev/shm"
LOCK_SUFFIX = ".owner.lock"
#: Stable marker emitted in conflict messages and startup logs so operators
#: and automation can grep the exact failure reason.
CONFLICT_MARKER = "[SHM_PREFIX_CONFLICT]"


class PrefixInUseError(RuntimeError):
    """Another live service already owns the shared-memory prefix.

    Raised by :meth:`PrefixLease.acquire` when the prefix lock is held.  The
    failing process must log the message and exit non-zero; it has not touched
    any existing slot segment.
    """

    def __init__(self, prefix: str, message: str, owner: Optional[dict] = None) -> None:
        super().__init__(message)
        self.prefix = prefix
        self.owner = owner or {}


def shm_directory() -> str:
    """Return the POSIX shared-memory directory used by ``shm_open``."""
    if os.path.isdir(SHM_DIR):
        return SHM_DIR
    # Non-Linux / stripped environments: fall back to the temp directory so
    # the coordination code is still importable and testable.  The production
    # deployment target is Linux where /dev/shm is always present.
    import tempfile

    return tempfile.gettempdir()


def safe_prefix(prefix: str) -> str:
    """Make an operator-supplied prefix safe to use as a shm name component.

    ``shm_open`` resolves names under the shm filesystem and rejects path
    separators; replace every character outside a conservative allow-list.
    """
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "_", str(prefix))
    cleaned = cleaned.strip("._-")
    return cleaned or f"gsb-{os.getpid()}"


def lock_path_for(prefix: str) -> str:
    return os.path.join(shm_directory(), f"{safe_prefix(prefix)}{LOCK_SUFFIX}")


def prefix_segment_pattern(prefix: str) -> "re.Pattern[str]":
    """Match this prefix's slot segments, both naming generations.

    * current generation: ``<prefix>-g<hex>-<index>``
    * legacy fixed names:  ``<prefix>-<index>``
    """
    base = re.escape(safe_prefix(prefix))
    return re.compile(rf"^{base}-(?:g[0-9a-f]+-)?[0-9]+$")


def list_prefix_segments(prefix: str) -> list[str]:
    """List bare ``/dev/shm`` entry names that belong to ``prefix``."""
    directory = shm_directory()
    pattern = prefix_segment_pattern(prefix)
    try:
        entries = os.listdir(directory)
    except FileNotFoundError:
        return []
    return sorted(name for name in entries if pattern.match(name))


def unlink_shm_entry(name: str) -> bool:
    """Unlink a shared-memory entry by bare name.

    Returns ``True`` when an entry was removed, ``False`` when it was already
    gone.  Uses a direct ``/dev/shm`` unlink first and falls back to the
    POSIX ``shm_unlink`` for the shm namespace name.
    """
    bare = name.lstrip("/")
    path = os.path.join(shm_directory(), bare)
    try:
        os.unlink(path)
        return True
    except FileNotFoundError:
        return False
    except OSError:
        try:
            from _posixshmem import shm_unlink

            shm_unlink("/" + bare)
            return True
        except FileNotFoundError:
            return False
        except OSError:
            return False


@dataclass
class OwnerInfo:
    prefix: str
    generation: str
    pid: int
    started_at: float
    host: str
    segment_names: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "prefix": self.prefix,
            "generation": self.generation,
            "pid": self.pid,
            "started_at": self.started_at,
            "host": self.host,
            "segment_names": list(self.segment_names),
        }


class PrefixLease:
    """Exclusive ownership of one shm prefix for the lifetime of a process."""

    def __init__(
        self,
        prefix: str,
        fd: int,
        path: str,
        generation: str,
        started_at: float,
        removed: list[str],
        capacity: int,
    ) -> None:
        self.prefix = prefix
        self.path = path
        self.generation = generation
        self.started_at = started_at
        self.removed_residual = list(removed)
        self.capacity = capacity
        self._fd: Optional[int] = fd
        self._released = False

    # -- construction --------------------------------------------------
    @classmethod
    def acquire(
        cls,
        prefix: str,
        *,
        capacity: int = 2,
        sweep_residual: bool = True,
    ) -> "PrefixLease":
        owner_prefix = safe_prefix(prefix)
        path = lock_path_for(owner_prefix)

        try:
            fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        except OSError as exc:
            # EACCES/EROFS etc. mean we cannot coordinate in this namespace;
            # treat it as a startup conflict/environment failure.
            raise PrefixInUseError(
                owner_prefix,
                f"{CONFLICT_MARKER} cannot open prefix lock {path!r}: {exc}; "
                "another service may own the shared-memory namespace or the "
                "lock file is not writable",
            ) from exc

        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES, errno.EPERM):
                    raise
                owner = cls._read_owner_metadata(fd)
                os.close(fd)
                detail = (
                    f"owned by pid={owner.get('pid')} generation={owner.get('generation')} "
                    f"host={owner.get('host')} segment_names={owner.get('segment_names')}"
                    if owner
                    else "the lock file is held by a live process"
                )
                raise PrefixInUseError(
                    owner_prefix,
                    f"{CONFLICT_MARKER} shared-memory prefix {owner_prefix!r} is already "
                    f"in use by a running service ({detail}). Refusing to start a second "
                    f"service on the same prefix; the existing slots are untouched. "
                    f"Stop the owning service first or set a different MASK_SHM_PREFIX "
                    f"(and point the reviewer at the matching API).",
                    owner=owner,
                ) from exc

            # The lock is ours: every previous holder has exited (flock is
            # released by the kernel on process death).  Clear residual slots
            # from crashed/abnormal runs before minting our generation.
            removed: list[str] = []
            if sweep_residual:
                for name in list_prefix_segments(owner_prefix):
                    if unlink_shm_entry(name):
                        removed.append(name)

            generation = uuid.uuid4().hex[:12]
            started_at = time.time()
            lease = cls(
                prefix=owner_prefix,
                fd=fd,
                path=path,
                generation=generation,
                started_at=started_at,
                removed=removed,
                capacity=capacity,
            )
            lease._write_owner_metadata()
            return lease
        except PrefixInUseError:
            raise
        except Exception:
            # Any failure after opening the fd must not leak the lock.
            try:
                os.close(fd)
            except OSError:
                pass
            raise

    # -- naming --------------------------------------------------------
    def segment_name(self, index: int) -> str:
        """Bare shm name for slot ``index`` in this lease's generation."""
        return f"{self.prefix}-g{self.generation}-{index}"

    def segment_names(self) -> list[str]:
        return [self.segment_name(i) for i in range(self.capacity)]

    def owner_info(self) -> OwnerInfo:
        return OwnerInfo(
            prefix=self.prefix,
            generation=self.generation,
            pid=os.getpid(),
            started_at=self.started_at,
            host=socket.gethostname(),
            segment_names=self.segment_names(),
        )

    # -- metadata (advisory; the flock is the authoritative ownership) --
    def _write_owner_metadata(self) -> None:
        if self._fd is None:
            return
        payload = json.dumps(self.owner_info().to_dict(), ensure_ascii=False).encode("utf-8")
        try:
            os.ftruncate(self._fd, 0)
            os.lseek(self._fd, 0, os.SEEK_SET)
            os.write(self._fd, payload)
        except OSError:
            # Metadata is only diagnostic; the lock still works.
            pass

    @staticmethod
    def _read_owner_metadata(fd: int) -> Optional[dict]:
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            raw = os.read(fd, 8192)
            if not raw:
                return None
            data = json.loads(raw.decode("utf-8", errors="replace"))
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    # -- lifecycle -----------------------------------------------------
    def release(self) -> None:
        """Release the ownership lock (idempotent).

        The lock file is intentionally left in place: it is the stable inode
        that future contenders lock, and a zero-byte/JSON tmpfs file costs
        nothing.  The kernel releases the lock automatically if this process
        dies without calling us.
        """
        if self._fd is None or self._released:
            return
        self._released = True
        try:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(self._fd)
        except OSError:
            pass
        self._fd = None

    def close(self) -> None:
        self.release()

    def __enter__(self) -> "PrefixLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()
