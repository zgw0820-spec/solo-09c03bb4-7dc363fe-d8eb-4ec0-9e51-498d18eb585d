#!/usr/bin/env python3
"""WAL restart-recovery check for a real DB process.

1. boot MQ + old DB on scratch ports/dirs;
2. apply a few changes through ``/db/apply`` (WAL is written durably);
3. stop the DB, append: one uncommitted 3-segment move + a torn half frame;
4. restart the DB -> startup recovery must truncate the torn bytes, discard the
   uncommitted move, report the retained last change number, stay alive and be
   consistent on a second restart;
5. additionally trigger in-page recovery twice via ``POST /admin/recover``.

Run: python3 -I scripts/recovery_check.py
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable
sys.path.insert(0, ROOT)

from services.db.recovery import wal_append, wal_encode  # noqa: E402

MQ_PORT = int(os.environ.get("REC_PORT_MQ", "19300"))
DB_PORT = int(os.environ.get("REC_PORT_DB", "19301"))
FAILS: list[str] = []


def req(method: str, url: str, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method,
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "{}")


def check(name: str, cond: bool, detail="") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        FAILS.append(name)


def wait(url: str, timeout: float = 30) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st, b = req("GET", url + "/health", timeout=2)
            if st == 200 and b.get("ok"):
                return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def launch(module: str, env: dict, log_path: str) -> subprocess.Popen:
    lf = open(log_path, "ab")
    return subprocess.Popen([PY, "-m", module], cwd=ROOT, env=env,
                            stdout=lf, stderr=subprocess.STDOUT,
                            start_new_session=True)


def stop(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="gsb-recovery-", dir="/tmp")
    mq_url = f"http://127.0.0.1:{MQ_PORT}"
    db_url = f"http://127.0.0.1:{DB_PORT}"
    base_env = dict(os.environ, PYTHONPATH=ROOT, HTTP_ACCESS_LOG="0")
    mq_dir = os.path.join(tmp, "mq")
    db_dir = os.path.join(tmp, "db")
    mq = launch("services.mq.server", dict(
        base_env, MQ_PORT=str(MQ_PORT), MQ_HOST="127.0.0.1",
        MQ_DATA_DIR=mq_dir, OLDDB_URL=db_url, NEWDB_URL=db_url),
        os.path.join(tmp, "mq.log"))
    db_env = dict(base_env, DB_PORT=str(DB_PORT), DB_HOST="127.0.0.1",
                  DB_ROLE="old", DB_DATA_DIR=db_dir, MQ_URL=mq_url)
    db = launch("services.db.server", db_env, os.path.join(tmp, "db.log"))
    try:
        check("mq healthy", wait(mq_url))
        check("db healthy", wait(db_url))

        seqs = []
        for i, (kind, vid, ls, n) in enumerate([
            ("alloc", 1, 1000, 2),
            ("alloc", 1, 1004, 2),
            ("free", 1, 1000, 1),
            ("alloc", 2, 2000, 4),
        ]):
            st, b = req("POST", db_url + "/db/apply", {
                "req_id": f"rec-{i}", "params_key": f"k{i}",
                "cmd": {"kind": kind, "volume_id": vid,
                        "logical_start": ls, "length": n}})
            if st == 200 and b.get("ok"):
                seqs.append(int(b["change_seq"]))
        check("applied changes get monotonic seqs",
              len(seqs) == 4 and seqs == sorted(seqs), seqs)
        st, state_before = req("GET", db_url + "/state")
        wal_status = req("GET", db_url + "/wal/status")[1]
        check("wal written before crash", wal_status["wal_size"] > 0,
              wal_status["wal_size"])
        check("wal last recovery is startup baseline",
              wal_status["last_recovery"]["trigger"] == "startup",
              wal_status["last_recovery"].get("trigger"))

        # --- crash, then inject an uncommitted move transaction + torn tail ---
        stop(db)
        wal_path = os.path.join(db_dir, "wal.bin")
        with open(wal_path, "ab") as fh:
            tail = b"".join(wal_encode(r) for r in [
                {"type": "begin", "txn": 99, "idx": 0},
                {"type": "compact_move", "txn": 99, "idx": 0,
                 "volume_id": 1, "ls": 32, "len": 8,
                 "from_ps": 64, "to_ps": 200},
                {"type": "compact_move", "txn": 99, "idx": 1,
                 "volume_id": 1, "ls": 48, "len": 16,
                 "from_ps": 80, "to_ps": 208},
                {"type": "compact_move", "txn": 99, "idx": 2,
                 "volume_id": 2, "ls": 0, "len": 32,
                 "from_ps": 128, "to_ps": 216},
            ]) + wal_encode({"type": "commit", "txn": 100,
                             "applied_seq": 999})[:11]
            fh.write(tail)
            fh.flush()
            os.fsync(fh.fileno())

        db = launch("services.db.server", db_env, os.path.join(tmp, "db.log"))
        check("db healthy after restart", wait(db_url))
        st, rec = req("GET", db_url + "/wal/status")
        rc = rec.get("last_recovery") or {}
        check("restart recovery truncated torn frame",
              rc.get("trigger") == "startup" and rc.get("truncated_bytes") == 11,
              {"trigger": rc.get("trigger"), "truncated": rc.get("truncated_bytes")})
        check("restart recovery discarded uncommitted moves",
              99 in rc.get("discarded_uncommitted_txns", [])
              and rc.get("discarded_moves") == 3, rc)
        check("restart recovery retained last committed seq",
              rc.get("retained_seq") == seqs[-1],
              {"retained": rc.get("retained_seq"), "expected": seqs[-1]})
        st, state_after = req("GET", db_url + "/state")
        check("state identical after crash recovery",
              state_after.get("volumes") == state_before.get("volumes")
              and state_after.get("applied_seq") == state_before.get("applied_seq"),
              {"applied_before": state_before.get("applied_seq"),
               "applied_after": state_after.get("applied_seq")})
        fp1 = rec.get("fingerprint")

        # --- second restart: zero truncation, same fingerprint ---
        stop(db)
        db = launch("services.db.server", db_env, os.path.join(tmp, "db.log"))
        check("db healthy after second restart", wait(db_url))
        st, rec2 = req("GET", db_url + "/wal/status")
        rc2 = rec2.get("last_recovery") or {}
        check("second restart truncates nothing",
              rc2.get("truncated_bytes") == 0, rc2.get("truncated_bytes"))
        check("second restart keeps retained seq",
              rc2.get("retained_seq") == rc.get("retained_seq"),
              (rc.get("retained_seq"), rc2.get("retained_seq")))
        check("second restart state fingerprint identical",
              rec2.get("fingerprint") == fp1,
              (fp1, rec2.get("fingerprint")))

        # --- in-page recovery twice ---
        st1, p1 = req("POST", db_url + "/admin/recover", {})
        st2, p2 = req("POST", db_url + "/admin/recover", {})
        check("page-triggered recovery twice alive and consistent",
              st1 == 200 and st2 == 200
              and p1.get("trigger") == "page" and p2.get("trigger") == "page"
              and p1.get("fingerprint") == p2.get("fingerprint") == fp1
              and p1.get("truncated_bytes") == 0 and p2.get("truncated_bytes") == 0,
              {"fp1": p1.get("fingerprint"), "fp2": p2.get("fingerprint")})
        st, health = req("GET", db_url + "/health")
        check("service alive after repeated recovery",
              st == 200 and health.get("ok"), health)
    finally:
        for p in (db, mq):
            try:
                stop(p)
            except Exception:
                pass
        print(f"[recovery] artifacts under {tmp}")

    print("\nRECOVERY CHECK:", "ALL PASS ✅" if not FAILS else f"FAILURES {FAILS}")
    return 0 if not FAILS else 1


if __name__ == "__main__":
    raise SystemExit(main())
