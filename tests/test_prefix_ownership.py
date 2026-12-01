"""Tests for same-prefix ownership coordination and late-cleanup safety."""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import numpy as np
import pytest
from multiprocessing import shared_memory

from app.ownership import (
    CONFLICT_MARKER,
    PrefixInUseError,
    PrefixLease,
    list_prefix_segments,
    unlink_shm_entry,
)
from app.slots import SlotManager


def mask(fill: int, height: int = 4, width: int = 8) -> np.ndarray:
    return np.full((height, width), fill, dtype=np.uint8)


@pytest.fixture
def prefix() -> str:
    return f"own-{uuid.uuid4().hex[:10]}"


def _read_path(name: str, size: int) -> bytes | None:
    path = os.path.join("/dev/shm", name.lstrip("/"))
    if not os.path.exists(path):
        return None
    fd = os.open(path, os.O_RDONLY)
    try:
        import mmap

        mm = mmap.mmap(fd, size, access=mmap.ACCESS_READ)
        try:
            return bytes(mm[:size])
        finally:
            mm.close()
    finally:
        os.close(fd)


def test_same_prefix_second_manager_is_refused(prefix):
    first = SlotManager(width=8, height=4, capacity=2, prefix=prefix)
    try:
        pub = first.publish(mask(7), ttl_seconds=10, stats={})
        claim = first.claim(pub.result_id)
        assert first.read_chunk(pub.result_id, claim.claim_token, 0, 32) == b"\x07" * 32

        with pytest.raises(PrefixInUseError) as exc_info:
            SlotManager(width=8, height=4, capacity=2, prefix=prefix)
        err = exc_info.value
        assert err.prefix == prefix
        assert CONFLICT_MARKER in str(err)
        assert "already in use" in str(err)
        # The original service keeps working.
        assert first.snapshot()["free"] == 1
        assert first.ownership()["generation"]
    finally:
        first.close()


def test_loser_leaves_owner_segments_byte_for_byte_untouched(prefix):
    owner = SlotManager(width=8, height=4, capacity=2, prefix=prefix)
    try:
        pub = owner.publish(mask(21), ttl_seconds=60, stats={})
        claim = owner.claim(pub.result_id)
        names = owner.ownership()["shm_names"]
        target = names[pub.slot_index]
        path = os.path.join("/dev/shm", target)
        inode_before = os.stat(path).st_ino
        bytes_before = _read_path(target, 32)
        assert hashlib.sha256(bytes_before or b"").hexdigest() == pub.digest

        with pytest.raises(PrefixInUseError):
            SlotManager(width=8, height=4, capacity=2, prefix=prefix)

        # The failed start created nothing and unlinked nothing.
        assert os.stat(path).st_ino == inode_before
        assert _read_path(target, 32) == bytes_before
        assert hashlib.sha256(_read_path(target, 32) or b"").hexdigest() == pub.digest

        # The running owner can still take new orders on its free slot.
        second = owner.publish(mask(99), ttl_seconds=60, stats={})
        c2 = owner.claim(second.result_id)
        assert owner.read_chunk(second.result_id, c2.claim_token, 0, 32) == b"\x63" * 32
        owner.release(pub.result_id, claim.claim_token)
    finally:
        owner.close()


def test_different_prefixes_coexist(prefix):
    other = f"{prefix}-other-{uuid.uuid4().hex[:6]}"
    a = SlotManager(width=8, height=4, capacity=1, prefix=prefix)
    b = SlotManager(width=8, height=4, capacity=1, prefix=other)
    try:
        pa = a.publish(mask(1), ttl_seconds=10, stats={})
        pb = b.publish(mask(2), ttl_seconds=10, stats={})
        ca = a.claim(pa.result_id)
        cb = b.claim(pb.result_id)
        assert a.read_chunk(pa.result_id, ca.claim_token, 0, 32) == b"\x01" * 32
        assert b.read_chunk(pb.result_id, cb.claim_token, 0, 32) == b"\x02" * 32
    finally:
        a.close()
        b.close()


def test_takeover_sweeps_legacy_and_generation_residuals(prefix):
    # Simulate residual files left by a crashed older/other generation:
    # a legacy fixed name and an old generation name, both plain shm entries.
    residuals = [f"{prefix}-0", f"{prefix}-gdeadbeefcafe-0", f"{prefix}-1"]
    for name in residuals:
        path = os.path.join("/dev/shm", name)
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.ftruncate(fd, 32)
            os.write(fd, b"\xaa" * 32)
        finally:
            os.close(fd)

    mgr = SlotManager(width=8, height=4, capacity=2, prefix=prefix)
    try:
        removed = mgr.ownership()["residual_removed_on_start"]
        assert set(residuals) <= set(removed)
        # Fresh generation names exist and differ from every residual name.
        names = mgr.ownership()["shm_names"]
        assert all(n not in residuals for n in names)
        assert all(n.startswith(f"{prefix}-g") for n in names)
        assert list_prefix_segments(prefix) == names
        pub = mgr.publish(mask(5), ttl_seconds=10, stats={})
        claim = mgr.claim(pub.result_id)
        assert mgr.read_chunk(pub.result_id, claim.claim_token, 0, 32) == b"\x05" * 32
    finally:
        mgr.close()


def test_closed_lease_can_be_taken_again(prefix):
    first = SlotManager(width=8, height=4, capacity=1, prefix=prefix)
    first.close()
    second = SlotManager(width=8, height=4, capacity=1, prefix=prefix)
    try:
        pub = second.publish(mask(3), ttl_seconds=10, stats={})
        claim = second.claim(pub.result_id)
        assert second.read_chunk(pub.result_id, claim.claim_token, 0, 32) == b"\x03" * 32
    finally:
        second.close()


def test_late_unlink_of_old_generation_spares_new_generation(prefix):
    """A delayed cleanup addressing the dead generation's names must not
    touch the restarted generation's segments."""
    old = SlotManager(width=8, height=4, capacity=2, prefix=prefix)
    old_pub = old.publish(mask(11), ttl_seconds=60, stats={})
    old_names = list(old.ownership()["shm_names"])
    old_gen = old.ownership()["generation"]
    assert all(f"-g{old_gen}-" in n for n in old_names)

    # Simulate abnormal process death: release the flock the way kernel does
    # on exit (close the lock fd) but do NOT run SlotManager.close(), so the
    # old generation's segments remain in /dev/shm.
    lease = old._lease
    assert lease is not None and lease._fd is not None
    os.close(lease._fd)
    lease._fd = None
    lease._released = True
    old._lease = None  # prevent old.close() from touching anything

    try:
        # Restart with the same prefix: takeover sweep + new generation.
        new = SlotManager(width=8, height=4, capacity=2, prefix=prefix)
        try:
            new_pub = new.publish(mask(222), ttl_seconds=60, stats={})
            new_names = new.ownership()["shm_names"]
            assert set(new_names).isdisjoint(set(old_names))
            target = new_names[new_pub.slot_index]

            # The old instance's cleanup arrives late: its resource tracker
            # would shm_unlink exactly the OLD generation name strings.
            for old_name in old_names:
                unlink_shm_entry(old_name)
                # Idempotent second arrival (double cleanup) must be harmless.
                unlink_shm_entry(old_name)

            data = _read_path(target, 32)
            assert data is not None
            assert hashlib.sha256(data).hexdigest() == new_pub.digest
            claim = new.claim(new_pub.result_id)
            assert new.read_chunk(new_pub.result_id, claim.claim_token, 0, 32) == b"\xde" * 32
        finally:
            new.close()
    finally:
        # Best-effort removal of the abandoned old-generation entries.
        for name in old_names:
            unlink_shm_entry(name)


_HELPER = r"""
import os, sys, time
sys.path.insert(0, %r)
from app.slots import SlotManager
mgr = SlotManager(width=8, height=4, capacity=2, prefix=%r)
pub = mgr.publish(__import__("numpy").full((4, 8), 7, dtype="uint8"),
                  ttl_seconds=120, stats={})
state = mgr.ownership()
print("READY", state["generation"], ",".join(state["shm_names"]), pub.digest, flush=True)
while True:
    time.sleep(3600)
""" % ("/workspace", None)  # prefix substituted below


def test_crashed_subprocess_restart_with_late_cleanup(tmp_path: Path):
    """Full process-level crash (SIGKILL) -> immediate same-prefix restart ->
    late old cleanup -> new mask still verifiable through /dev/shm."""
    prefix = f"crash-{uuid.uuid4().hex[:10]}"
    helper_code = _HELPER.replace("None", repr(prefix), 1)
    ready_file = tmp_path / "ready.txt"
    log_file = tmp_path / "helper.log"
    log_f = open(log_file, "wb")
    proc = subprocess.Popen(
        [sys.executable, "-c", helper_code],
        cwd="/workspace",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env={**os.environ, "PYTHONPATH": "/workspace"},
        start_new_session=True,
    )
    old_names: list[str] = []
    old_digest = ""
    try:
        deadline = time.time() + 20
        line = ""
        while time.time() < deadline:
            line = proc.stdout.readline().decode(errors="replace").strip()  # type: ignore[union-attr]
            if line.startswith("READY"):
                parts = line.split()
                old_names = parts[2].split(",")
                old_digest = parts[3]
                break
            if proc.poll() is not None:
                break
        assert old_names, f"helper never became ready; log:\n{log_file.read_text(errors='replace')}"

        # Abnormal exit: SIGKILL the whole process group.  No close() runs.
        os.killpg(os.getpgid(proc.pid), 9)
        proc.wait(timeout=10)

        # Restart immediately with the same prefix (lock is kernel-released).
        restarted = SlotManager(width=8, height=4, capacity=2, prefix=prefix)
        try:
            new_pub = restarted.publish(mask(123), ttl_seconds=120, stats={})
            new_names = restarted.ownership()["shm_names"]
            assert set(new_names).isdisjoint(set(old_names))

            # Late cleanup from the dead instance's tracker/shutdown path.
            for name in old_names:
                unlink_shm_entry(name)

            target = new_names[new_pub.slot_index]
            data = _read_path(target, 32)
            assert data is not None
            assert hashlib.sha256(data).hexdigest() == new_pub.digest
            assert new_pub.digest != old_digest
        finally:
            restarted.close()
    finally:
        try:
            os.killpg(os.getpgid(proc.pid), 9)
        except ProcessLookupError:
            pass
        log_f.close()
        for name in old_names:
            unlink_shm_entry(name)
        for name in list_prefix_segments(prefix):
            unlink_shm_entry(name)
