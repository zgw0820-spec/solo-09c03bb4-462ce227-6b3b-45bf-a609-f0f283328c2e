"""End-to-end verification for the same-prefix shared-memory conflict fix.

Runs REAL uvicorn processes (not in-process TestClient) that share the host
``/dev/shm`` namespace, and drives the real ``app.reviewer`` process.  Two
scenarios are exercised exactly as the duty-room incident describes:

1. **Startup conflict** -- service A owns ``MASK_SHM_PREFIX`` on port A; a
   second service B starts with the *same prefix* on a different port.
   B must log ``[SHM_PREFIX_CONFLICT]`` and exit non-zero *without* touching
   A's segments; A keeps serving, its mask bytes/inode stay unchanged, and the
   local reviewer still verifies masks with matching digests.

2. **Abnormal exit + restart + late cleanup** -- A is killed with SIGKILL
   (no ``close()``); a replacement C restarts immediately with the same prefix
   and clears residual slots.  After C publishes a fresh mask, the old
   instance's cleanup is replayed late (``shm_unlink`` of the OLD generation
   names, the same call a dead resource tracker would make).  The new mask
   must still be readable from ``/dev/shm`` and pass SHA-256 verification,
   including through the real reviewer process.

Usage (from the repo root, with project deps installed)::

    .venv/bin/python scripts/verify_startup_conflict.py
    # optional: VERIFY_PREFIX=gsbverify VERIFY_PORT_A=8211 \
    #           .venv/bin/python scripts/verify_startup_conflict.py --json-out /tmp/v.json

Exit code 0 only when every critical check passes.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import mmap
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

import httpx  # noqa: E402
import numpy as np  # noqa: E402
from PIL import Image  # noqa: E402

from app.ownership import (  # noqa: E402
    CONFLICT_MARKER,
    list_prefix_segments,
    lock_path_for,
    unlink_shm_entry,
)

LOG_DIR = Path(os.environ.get("VERIFY_LOG_DIR", "/tmp/gsb-verify-logs"))
LOG_DIR.mkdir(parents=True, exist_ok=True)
PYTHON = sys.executable


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------

def png_bytes(seed: int) -> bytes:
    """A deterministic 64x64 mode-L PNG with strong defect pixels."""
    rng = np.random.default_rng(seed)
    pixels = rng.integers(80, 110, size=(64, 64), dtype=np.uint8)
    pixels[20:24, 20:24] = 245
    pixels[44:47, 30:33] = 5
    buf = io.BytesIO()
    Image.fromarray(pixels, mode="L").save(buf, format="PNG")
    return buf.getvalue()


def read_shm_digest(name: str, size: int = 4096) -> tuple[str, int | None]:
    """Read a shm segment by bare name the way app.reviewer does per chunk."""
    path = os.path.join("/dev/shm", name.lstrip("/"))
    if not os.path.exists(path):
        return "", None
    st_ino = os.stat(path).st_ino
    fd = os.open(path, os.O_RDONLY)
    try:
        mm = mmap.mmap(fd, size, access=mmap.ACCESS_READ)
        try:
            data = bytes(mm[:size])
        finally:
            mm.close()
    finally:
        os.close(fd)
    return hashlib.sha256(data).hexdigest(), st_ino


def wait_health(port: int, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    with httpx.Client(timeout=1.5) as client:
        while time.time() < deadline:
            try:
                if client.get(f"http://127.0.0.1:{port}/health").status_code == 200:
                    return True
            except httpx.HTTPError:
                pass
            time.sleep(0.15)
    return False


def health_ok(port: int) -> bool:
    try:
        with httpx.Client(timeout=1.5) as client:
            return client.get(f"http://127.0.0.1:{port}/health").status_code == 200
    except httpx.HTTPError:
        return False


@dataclass
class Server:
    name: str
    port: int
    prefix: str
    extra_env: dict[str, str] = field(default_factory=dict)
    proc: subprocess.Popen | None = None
    log_handle = None
    log_path: Path = field(init=False)

    def __post_init__(self) -> None:
        self.log_path = LOG_DIR / f"{self.name}.log"

    def start(self) -> "Server":
        self.log_handle = open(self.log_path, "wb")
        env = os.environ.copy()
        env.update(
            {
                "MASK_SHM_PREFIX": self.prefix,
                "MASK_WIDTH": "64",
                "MASK_HEIGHT": "64",
                "MASK_TTL_SECONDS": "120",
                "MASK_SLOT_CAPACITY": "2",
                "SLOT_SWEEP_INTERVAL": "0.25",
                "CLAIM_IDLE_TIMEOUT_SECONDS": "300",
            }
        )
        env.update(self.extra_env)
        self.proc = subprocess.Popen(
            [
                PYTHON, "-m", "uvicorn", "app.main:app",
                "--host", "127.0.0.1", "--port", str(self.port),
                "--log-level", "info",
            ],
            cwd=str(REPO),
            env=env,
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        return self

    def poll(self) -> int | None:
        return None if self.proc is None else self.proc.poll()

    def wait_exit(self, timeout: float = 25.0) -> int:
        assert self.proc is not None
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return None  # type: ignore[return-value]

    def kill_group(self, sig: int = signal.SIGTERM) -> None:
        if self.proc is None or self.proc.poll() is not None:
            return
        try:
            os.killpg(os.getpgid(self.proc.pid), sig)
        except ProcessLookupError:
            pass

    def stop_graceful(self, timeout: float = 15.0) -> int | None:
        self.kill_group(signal.SIGTERM)
        rc = self.wait_exit(timeout)
        if rc is None:
            self.kill_group(signal.SIGKILL)
            rc = self.wait_exit(timeout=5)
        if self.log_handle is not None:
            self.log_handle.close()
        return rc

    def kill9(self) -> None:
        self.kill_group(signal.SIGKILL)
        if self.proc is not None:
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass
        if self.log_handle is not None:
            self.log_handle.close()

    def log_text(self) -> str:
        try:
            return self.log_path.read_text(errors="replace")
        except OSError:
            return ""


def upload(port: int, seed: int) -> dict:
    with httpx.Client(timeout=30) as client:
        resp = client.post(
            f"http://127.0.0.1:{port}/api/inspect",
            files={"file": ("in.png", png_bytes(seed), "image/png")},
        )
        resp.raise_for_status()
        return resp.json()


def run_reviewer(port: int, *, chunk: int = 512, delay_ms: int = 0,
                 timeout: float = 90.0) -> tuple[int, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    proc = subprocess.run(
        [
            PYTHON, "-m", "app.reviewer",
            "--base-url", f"http://127.0.0.1:{port}",
            "--chunk", str(chunk), "--delay-ms", str(delay_ms), "--once",
        ],
        cwd=str(REPO), env=env, capture_output=True, text=True, timeout=timeout,
    )
    return proc.returncode, (proc.stdout or "") + (proc.stderr or "")


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.details: dict = {}

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
        return bool(ok)

    def all_ok(self) -> bool:
        return all(c["ok"] for c in self.checks)


def clean_prefix(prefix: str) -> None:
    for name in list_prefix_segments(prefix):
        unlink_shm_entry(name)
    try:
        os.unlink(lock_path_for(prefix))
    except FileNotFoundError:
        pass


# --------------------------------------------------------------------------
# scenarios
# --------------------------------------------------------------------------

def scenario_conflict(prefix: str, port_a: int, port_b: int, rep: Report) -> Server:
    print("\n=== Scenario 1: same-prefix startup conflict ===")
    clean_prefix(prefix)

    a = Server("A-original", port_a, prefix).start()
    try:
        rep.check("A becomes healthy on its original port", wait_health(port_a),
                  f"pid={a.proc.pid if a.proc else '?'} port={port_a}")

        # A serves and the real reviewer verifies the first mask.
        pub1 = upload(port_a, seed=101)
        rc, out = run_reviewer(port_a, delay_ms=0)
        rep.details["reviewer_first"] = out.strip().splitlines()[-3:]
        rep.check("reviewer reviews A's first mask with matching digest",
                  rc == 0 and "OK bytes=4096" in out and "DIGEST-MISMATCH" not in out,
                  "reviewer rc=%s; %s" % (rc, [l for l in out.splitlines() if "[reviewer]" in l][-2:]))

        # Keep a second published result HELD by a driver claim so we can watch
        # the exact segment inode/bytes through the conflict attempt.
        pub2 = upload(port_a, seed=102)
        with httpx.Client(timeout=10) as client:
            claim2 = client.post(
                f"http://127.0.0.1:{port_a}/api/results/{pub2['result_id']}/claim"
            ).json()
        hold_name = claim2["shm_name"]
        hold_digest = pub2["digest"]
        hold_size = pub2["size"]
        digest_before, inode_before = read_shm_digest(hold_name, hold_size)
        rep.check("A's held mask is readable before conflict",
                  digest_before == hold_digest and inode_before is not None,
                  f"name={hold_name} inode={inode_before} digest={digest_before[:12]}")

        state_before = httpx.get(f"http://127.0.0.1:{port_a}/api/state", timeout=10).json()
        gen_before = state_before["generation"]
        names_before = list(state_before["shm_names"])

        # The duty operator starts a second service on a NEW port, same prefix.
        b = Server("B-second-same-prefix", port_b, prefix).start()
        try:
            b_rc = b.wait_exit(timeout=25)
            b_log = b.log_text()
            rep.details["B_log_tail"] = b_log[-2000:]
            b_exited = b_rc is not None and b_rc != 0
            rep.check("second same-prefix instance reports conflict and exits non-zero",
                      b_exited and CONFLICT_MARKER in b_log and "PrefixInUseError" in b_log,
                      f"B rc={b_rc} (uvicorn STARTUP_FAILURE=3 expected); "
                      f"marker={'yes' if CONFLICT_MARKER in b_log else 'no'}")
            rep.check("B never served its port",
                      not health_ok(port_b), f"port {port_b} health after exit={health_ok(port_b)}")

            # The original service and its slots are untouched.
            rep.check("A still healthy after the failed startup", health_ok(port_a))
            digest_after, inode_after = read_shm_digest(hold_name, hold_size)
            rep.check("original slot segment keeps same inode and exact mask bytes",
                      inode_after == inode_before and digest_after == hold_digest,
                      f"inode {inode_before}->{inode_after}; "
                      f"digest match={digest_after == hold_digest}")
            state_after = httpx.get(f"http://127.0.0.1:{port_a}/api/state", timeout=10).json()
            rep.check("A keeps its generation and segment names",
                      state_after["generation"] == gen_before
                      and list(state_after["shm_names"]) == names_before,
                      f"gen={state_after['generation']} names={state_after['shm_names']}")

            # A still takes new orders and the reviewer still verifies them.
            pub3 = upload(port_a, seed=103)
            rc3, out3 = run_reviewer(port_a, chunk=512, delay_ms=60)
            rep.details["reviewer_after_conflict"] = out3.strip().splitlines()[-4:]
            rep.check("A still accepts uploads and reviewer verifies after conflict",
                      bool(pub3["digest"]) and rc3 == 0 and "OK bytes=4096" in out3
                      and "DIGEST-MISMATCH" not in out3,
                      "reviewer rc=%s; %s"
                      % (rc3, [l for l in out3.splitlines() if "[reviewer]" in l][-2:]))

            # Release the driver-held claim so A is tidy before the crash scenario.
            with httpx.Client(timeout=10) as client:
                rel = client.post(
                    f"http://127.0.0.1:{port_a}/api/results/{pub2['result_id']}/release",
                    json={"claim_token": claim2["claim_token"]},
                ).json()
            rep.check("driver claim released on A", rel.get("released") is True, str(rel))

            rep.details["A_state_before_crash"] = {
                "generation": gen_before, "shm_names": names_before,
            }
            return a
        finally:
            # The loser must already have exited; this only reaps/cleans logs.
            if b.poll() is None:
                b.stop_graceful(timeout=5)
            elif b.log_handle is not None:
                b.log_handle.close()
    except Exception:
        a.stop_graceful()
        raise


def scenario_restart_late_cleanup(prefix: str, port_a: int, rep: Report,
                                  a: Server) -> None:
    print("\n=== Scenario 2: SIGKILL exit -> immediate restart -> late cleanup ===")
    old = rep.details.get("A_state_before_crash", {})
    old_names = list(old.get("shm_names", []))
    old_gen = old.get("generation")
    rep.check("captured old generation names before crash", bool(old_names),
              f"gen={old_gen} names={old_names}")

    # Abnormal exit: SIGKILL, no SlotManager.close() / unlink.
    a.kill9()
    deadline = time.time() + 10
    while time.time() < deadline and health_ok(port_a):
        time.sleep(0.1)
    rep.check("old instance is dead and its port closed", not health_ok(port_a))

    # Restart with the ORIGINAL prefix immediately, while old cleanup may be
    # pending (the dead process's resource tracker / delayed unlinks).
    c = Server("C-restart", port_a, prefix).start()
    try:
        rep.check("restart with same prefix becomes healthy (takeover)",
                  wait_health(port_a, timeout=25), f"pid={c.proc.pid if c.proc else '?'}")
        state_c = httpx.get(f"http://127.0.0.1:{port_a}/api/state", timeout=10).json()
        new_gen = state_c["generation"]
        new_names = list(state_c["shm_names"])
        removed = list(state_c.get("residual_removed_on_start", []))
        rep.details["C_state"] = {"generation": new_gen, "shm_names": new_names,
                                  "residual_removed": removed}
        rep.check("restart mints a new generation with disjoint segment names",
                  bool(new_gen) and new_gen != old_gen and set(new_names).isdisjoint(old_names),
                  f"old_gen={old_gen} new_gen={new_gen}")
        rep.check("restart cleared residual prefix slots (sweep or prior tracker)",
                  all(not os.path.exists(os.path.join("/dev/shm", n)) for n in old_names),
                  f"C sweep removed={removed}")

        # New service publishes a fresh mask.
        pub_c = upload(port_a, seed=201)
        target = new_names[pub_c["slot"]]
        digest_new, inode_new = read_shm_digest(target, pub_c["size"])
        rep.check("newly published mask is readable from shm before late cleanup",
                  digest_new == pub_c["digest"] and inode_new is not None,
                  f"name={target} digest={digest_new[:12]}")

        # Replay the OLD instance's late cleanup: the exact shm_unlink calls
        # its resource tracker/shutdown path would issue for the old names.
        late_results = []
        for old_name in old_names:
            late_results.append((old_name, unlink_shm_entry(old_name)))
            # A duplicated/late second arrival must also be harmless.
            unlink_shm_entry(old_name)
        rep.details["late_cleanup_unlinks"] = late_results
        time.sleep(0.5)

        rep.check("new generation segment survives the late old cleanup",
                  os.path.exists(os.path.join("/dev/shm", target))
                  and read_shm_digest(target, pub_c["size"])[0] == pub_c["digest"],
                  f"target={target} still present and digest matches")

        # The real local reviewer reads the NEW mask after the late cleanup and
        # verifies the digest end-to-end.
        rc, out = run_reviewer(port_a, chunk=512, delay_ms=120)
        rep.details["reviewer_after_late_cleanup"] = out.strip().splitlines()[-6:]
        review_lines = [l for l in out.splitlines() if "[reviewer]" in l]
        rep.check("reviewer reads new mask after late cleanup and digest verifies",
                  rc == 0 and any("OK bytes=4096" in l for l in review_lines)
                  and not any("DIGEST-MISMATCH" in l for l in review_lines),
                  "reviewer rc=%s; %s" % (rc, review_lines[-2:]))

        # One more order on the restarted service to prove it keeps taking work.
        pub_c2 = upload(port_a, seed=202)
        rc2, out2 = run_reviewer(port_a, chunk=1024, delay_ms=0)
        rep.check("restarted service keeps accepting and reviewing orders",
                  pub_c2["result_id"] and rc2 == 0 and "OK bytes=4096" in out2,
                  f"reviewer rc={rc2}")
    finally:
        rc_c = c.stop_graceful(timeout=15)
        rep.details["C_exit_rc"] = rc_c


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefix", default=os.environ.get("VERIFY_PREFIX", "gsbverify"))
    parser.add_argument("--port-a", type=int, default=int(os.environ.get("VERIFY_PORT_A", "8211")))
    parser.add_argument("--port-b", type=int, default=int(os.environ.get("VERIFY_PORT_B", "8212")))
    parser.add_argument("--json-out", default="")
    args = parser.parse_args()

    rep = Report()
    print(f"repo={REPO} python={PYTHON} prefix={args.prefix} "
          f"ports A={args.port_a} B={args.port_b} logs={LOG_DIR}")

    a_server: Server | None = None
    try:
        a_server = scenario_conflict(args.prefix, args.port_a, args.port_b, rep)
        scenario_restart_late_cleanup(args.prefix, args.port_a, rep, a_server)
    except Exception as exc:
        import traceback

        traceback.print_exc()
        rep.check("scenario execution without unexpected exception", False, repr(exc))
        if a_server is not None:
            a_server.kill9()
    finally:
        # Harness-only cleanup of the fixed-prefix verify namespace.
        clean_prefix(args.prefix)
        for stale in list_prefix_segments(args.prefix):
            unlink_shm_entry(stale)

    summary = {
        "prefix": args.prefix,
        "passed": sum(1 for c in rep.checks if c["ok"]),
        "failed": sum(1 for c in rep.checks if not c["ok"]),
        "checks": rep.checks,
        "details": rep.details,
    }
    print("\n=== SUMMARY ===")
    print(json.dumps({k: v for k, v in summary.items() if k != "checks"}, indent=2,
                     ensure_ascii=False, default=str))
    print("\nCHECKS:")
    for c in rep.checks:
        print(f"  [{'PASS' if c['ok'] else 'FAIL'}] {c['name']}")
    ok = rep.all_ok()
    print("\nVERIFY:", "PASS" if ok else "FAIL")
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(summary, indent=2, ensure_ascii=False, default=str))
        print(f"json written to {args.json_out}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
