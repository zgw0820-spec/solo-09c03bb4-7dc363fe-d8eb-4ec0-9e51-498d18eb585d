#!/usr/bin/env python3
"""Local end-to-end harness: launches the six Compose roles as plain Python
processes on 127.0.0.1 ports, triggers the client scenario over HTTP and
validates the machine-readable report.  No Docker required.

Run:  python3 scripts/local_e2e.py
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable

PORTS = {
    "mq": int(os.environ.get("E2E_PORT_MQ", "19100")),
    "old": int(os.environ.get("E2E_PORT_OLD", "19101")),
    "new": int(os.environ.get("E2E_PORT_NEW", "19102")),
    "gw1": int(os.environ.get("E2E_PORT_GW1", "19103")),
    "gw2": int(os.environ.get("E2E_PORT_GW2", "19104")),
    "client": int(os.environ.get("E2E_PORT_CLIENT", "19105")),
}
OPS = os.environ.get("E2E_OPS", "160")
WORKERS = os.environ.get("E2E_WORKERS", "8")


def http(method: str, url: str, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:  # type: ignore[name-defined]
        return e.code, json.loads(e.read().decode() or "{}")


def wait_health(url: str, name: str, deadline_s: float = 60) -> bool:
    t0 = time.time()
    while time.time() - t0 < deadline_s:
        try:
            st, body = http("GET", url + "/health", timeout=3)
            if st == 200 and body.get("ok"):
                print(f"[e2e] {name} healthy after {time.time()-t0:.1f}s")
                return True
        except Exception:
            pass
        time.sleep(0.4)
    print(f"[e2e] {name} NOT healthy: {url}")
    return False


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="gsb-e2e-", dir="/tmp")
    log_dir = os.path.join(tmp, "logs")
    os.makedirs(log_dir, exist_ok=True)
    print(f"[e2e] workdir={tmp}")

    base_env = dict(os.environ)
    base_env["PYTHONPATH"] = ROOT + os.pathsep + base_env.get("PYTHONPATH", "")
    base_env["HTTP_ACCESS_LOG"] = "0"

    def env_for(**kw):
        e = dict(base_env)
        e.update(kw)
        return e

    procs = []
    log_files = {}

    def launch(name: str, module: str, env: dict):
        log_path = os.path.join(log_dir, name + ".log")
        lf = open(log_path, "wb")
        log_files[name] = lf
        p = subprocess.Popen([PY, "-m", module], cwd=ROOT, env=env,
                             stdout=lf, stderr=subprocess.STDOUT,
                             start_new_session=True)
        procs.append((name, p))
        print(f"[e2e] launched {name} pid={p.pid} log={log_path}")
        return p

    mq_url = f"http://127.0.0.1:{PORTS['mq']}"
    old_url = f"http://127.0.0.1:{PORTS['old']}"
    new_url = f"http://127.0.0.1:{PORTS['new']}"
    gw1_url = f"http://127.0.0.1:{PORTS['gw1']}"
    gw2_url = f"http://127.0.0.1:{PORTS['gw2']}"
    client_url = f"http://127.0.0.1:{PORTS['client']}"

    launch("mq", "services.mq.server", env_for(
        MQ_HOST="127.0.0.1", MQ_PORT=str(PORTS["mq"]),
        MQ_DATA_DIR=os.path.join(tmp, "mq"),
        OLDDB_URL=old_url, NEWDB_URL=new_url,
        SWITCH_DRAIN_TIMEOUT="30"))
    launch("olddb", "services.db.server", env_for(
        DB_HOST="127.0.0.1", DB_PORT=str(PORTS["old"]), DB_ROLE="old",
        DB_DATA_DIR=os.path.join(tmp, "old"), MQ_URL=mq_url))
    launch("newdb", "services.db.server", env_for(
        DB_HOST="127.0.0.1", DB_PORT=str(PORTS["new"]), DB_ROLE="new",
        DB_DATA_DIR=os.path.join(tmp, "new"), MQ_URL=mq_url))
    launch("gw1", "services.gateway.server", env_for(
        GW_HOST="127.0.0.1", GW_PORT=str(PORTS["gw1"]), GW_ID="gw1",
        MQ_URL=mq_url, OLDDB_URL=old_url, NEWDB_URL=new_url,
        CLIENT_URL=client_url))
    launch("gw2", "services.gateway.server", env_for(
        GW_HOST="127.0.0.1", GW_PORT=str(PORTS["gw2"]), GW_ID="gw2",
        MQ_URL=mq_url, OLDDB_URL=old_url, NEWDB_URL=new_url,
        CLIENT_URL=client_url))
    launch("client", "services.client.main", env_for(
        CLIENT_HOST="127.0.0.1", CLIENT_PORT=str(PORTS["client"]),
        AUTO_RUN=os.environ.get("E2E_AUTO", "0"),
        REPORT_PATH=os.path.join(tmp, "client", "report.json"),
        GW_URLS=f"{gw1_url},{gw2_url}", MQ_URL=mq_url,
        OLDDB_URL=old_url, NEWDB_URL=new_url,
        SCENARIO_OPS=OPS, SCENARIO_WORKERS=WORKERS))

    try:
        health_ok = all([
            wait_health(mq_url, "mq"),
            wait_health(old_url, "olddb"),
            wait_health(new_url, "newdb"),
            wait_health(gw1_url, "gw1"),
            wait_health(gw2_url, "gw2"),
            wait_health(client_url, "client"),
        ])
        if not health_ok:
            _dump_logs(log_dir)
            return 2

        # Wait until gateways see all downstreams.
        t0 = time.time()
        while time.time() - t0 < 30:
            st, b = http("GET", gw1_url + "/api/health", timeout=3)
            if st == 200 and all(b.get("downstream", {}).values()):
                print("[e2e] gw1 downstream topology fully up:", b["downstream"])
                break
            time.sleep(0.5)

        auto_mode = os.environ.get("E2E_AUTO", "0") == "1"
        if auto_mode:
            print("[e2e] E2E_AUTO=1: waiting for the client container's automatic run")
        else:
            st, body = http("POST", client_url + "/run", {}, timeout=10)
            print(f"[e2e] POST /run -> {st} {body}")
            if st != 200:
                print("[e2e] failed to start scenario")
                _dump_logs(log_dir)
                return 3

        # Poll status (wait for the worker thread to actually flip running).
        deadline = time.time() + 300
        saw_running = False
        while time.time() < deadline:
            st, status = http("GET", client_url + "/status", timeout=5)
            if status.get("running"):
                saw_running = True
            elif saw_running:
                print(f"[e2e] scenario finished: {status}")
                break
            if int(time.time()) % 10 == 0:
                print(f"[e2e] running progress={status.get('progress')}")
            time.sleep(1.0)
        else:
            print("[e2e] scenario timed out")
            _dump_logs(log_dir)
            return 4

        st, report = http("GET", client_url + "/report", timeout=10)
        report_copy = "/tmp/gsb_last_e2e_report.json"
        with open(report_copy, "w", encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=2)
        print(f"[e2e] report saved -> {report_copy}")

        checks = report.get("checks", [])
        failed = [c for c in checks if not c.get("pass")]
        print("\n===== CHECKS =====")
        for c in checks:
            print(f"[{'PASS' if c.get('pass') else 'FAIL'}] {c.get('name')} :: {c.get('detail')}")
        print("\n===== COUNTERS =====")
        print(json.dumps(report.get("counters", {}), ensure_ascii=False, indent=2))
        print("RECON:", json.dumps(report.get("reconcile", {}), ensure_ascii=False))
        print("SWITCHES:", json.dumps(report.get("switches", []), ensure_ascii=False, indent=2))

        if report.get("ok") and not failed:
            print("\n[E2E] SCENARIO REPORT OK ✅")
        else:
            print(f"\n[E2E] SCENARIO REPORT FAILED: {len(failed)} failing checks; "
                  f"logs in {log_dir}")
            _dump_logs(log_dir)
            return 1

        # Optional second run against the evolved (already migrated) stack —
        # mirrors pressing "重新运行压测" in the web console.
        if os.environ.get("E2E_RERUN") == "1":
            print("\n[e2e] ---- second scenario run (rerun on evolved stack) ----")
            st, body = http("POST", client_url + "/run", {}, timeout=10)
            print(f"[e2e] second POST /run -> {st} {body}")
            deadline = time.time() + 300
            saw_running = False
            while time.time() < deadline:
                st, status = http("GET", client_url + "/status", timeout=5)
                if status.get("running"):
                    saw_running = True
                elif saw_running:
                    break
                time.sleep(0.5)
            st, report2 = http("GET", client_url + "/report", timeout=10)
            with open("/tmp/gsb_last_e2e_report_rerun.json", "w", encoding="utf-8") as fh:
                json.dump(report2, fh, ensure_ascii=False, indent=2)
            failed2 = [c for c in report2.get("checks", []) if not c.get("pass")]
            print(f"[e2e] rerun ok={report2.get('ok')} fresh="
                  f"{report2.get('config', {}).get('fresh_baseline')} "
                  f"failed={[c['name'] for c in failed2]}")
            for c in report2.get("checks", []):
                if not c.get("pass"):
                    print(f"[FAIL] {c.get('name')} :: {c.get('detail')}")
            if not report2.get("ok") or failed2 or report2.get("config", {}).get("fresh_baseline"):
                _dump_logs(log_dir)
                return 5
            print("[e2e] RERUN REPORT OK ✅ (non-fresh drill skip + full invariants)")
        return 0
    finally:
        for name, p in procs:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        time.sleep(1)
        for name, p in procs:
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        for lf in log_files.values():
            lf.close()
        print(f"[e2e] processes stopped; artifacts under {tmp}")


def _dump_logs(log_dir: str, tail: int = 60) -> None:
    for name in ("mq", "olddb", "newdb", "gw1", "gw2", "client"):
        path = os.path.join(log_dir, name + ".log")
        if not os.path.exists(path):
            continue
        print(f"\n----- tail {name}.log -----")
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()
            print("".join(lines[-tail:]))
        except OSError as exc:
            print(f"cannot read {path}: {exc}")


if __name__ == "__main__":
    raise SystemExit(main())
