#!/usr/bin/env python3
"""Boot the six roles locally and smoke-test the web console + dashboard API
+ gateway admin/stress proxy wiring (no long scenario run)."""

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
P = {"mq": 19200, "old": 19201, "new": 19202, "gw1": 19203, "gw2": 19204, "client": 19205}
FAILS: list[str] = []


def req(method, url, body=None, timeout=15, raw=False):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    r = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw_bytes = resp.read()
            status = resp.status
    except urllib.error.HTTPError as e:  # noqa: F821
        raw_bytes = e.read()
        status = e.code
    if raw:
        return status, raw_bytes.decode("utf-8", "replace")
    try:
        return status, json.loads(raw_bytes.decode())
    except Exception:
        return status, {"_raw": raw_bytes.decode("utf-8", "replace")[:500]}


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        FAILS.append(name)


def wait(url, path="/health", timeout=40):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st, b = req("GET", url + path, timeout=3)
            if st == 200 and isinstance(b, dict) and b.get("ok"):
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="gsb-ui-", dir="/tmp")
    env = dict(os.environ, PYTHONPATH=ROOT, HTTP_ACCESS_LOG="0")
    procs = []

    def launch(name, mod, extra):
        e = dict(env)
        e.update(extra)
        lf = open(os.path.join(tmp, name + ".log"), "wb")
        p = subprocess.Popen([PY, "-m", mod], cwd=ROOT, env=e, stdout=lf,
                            stderr=subprocess.STDOUT, start_new_session=True)
        procs.append((name, p, lf))

    mq, old, new = (f"http://127.0.0.1:{P['mq']}", f"http://127.0.0.1:{P['old']}",
                    f"http://127.0.0.1:{P['new']}")
    gw1, gw2, cli = (f"http://127.0.0.1:{P['gw1']}", f"http://127.0.0.1:{P['gw2']}",
                     f"http://127.0.0.1:{P['client']}")
    launch("mq", "services.mq.server", {"MQ_PORT": str(P["mq"]), "MQ_DATA_DIR": tmp + "/mq",
                                        "OLDDB_URL": old, "NEWDB_URL": new})
    launch("olddb", "services.db.server", {"DB_PORT": str(P["old"]), "DB_ROLE": "old",
                                           "DB_DATA_DIR": tmp + "/old", "MQ_URL": mq})
    launch("newdb", "services.db.server", {"DB_PORT": str(P["new"]), "DB_ROLE": "new",
                                          "DB_DATA_DIR": tmp + "/new", "MQ_URL": mq})
    launch("gw1", "services.gateway.server", {"GW_PORT": str(P["gw1"]), "GW_ID": "gw1",
                                              "MQ_URL": mq, "OLDDB_URL": old,
                                              "NEWDB_URL": new, "CLIENT_URL": cli})
    launch("gw2", "services.gateway.server", {"GW_PORT": str(P["gw2"]), "GW_ID": "gw2",
                                              "MQ_URL": mq, "OLDDB_URL": old,
                                              "NEWDB_URL": new, "CLIENT_URL": cli})
    launch("client", "services.client.main", {"CLIENT_PORT": str(P["client"]), "AUTO_RUN": "0",
                                              "REPORT_PATH": tmp + "/r.json",
                                              "GW_URLS": f"{gw1},{gw2}", "MQ_URL": mq,
                                              "OLDDB_URL": old, "NEWDB_URL": new})
    try:
        for name, u in (("mq", mq), ("old", old), ("new", new), ("gw1", gw1),
                        ("gw2", gw2), ("client", cli)):
            check(f"health {name}", wait(u))

        st, html = req("GET", gw1 + "/", raw=True)
        check("gw1 serves console HTML", st == 200 and "精简逻辑卷区段迁移控制台" in html,
              f"status={st} bytes={len(html)}")
        st, html2 = req("GET", gw2 + "/", raw=True)
        check("gw2 serves console HTML", st == 200 and "block-map" in html2)

        st, dash = req("GET", gw1 + "/api/dashboard")
        check("dashboard 200", st == 200 and dash.get("ok"), st)
        check("dashboard mode old", dash.get("mode", {}).get("primary") == "old", dash.get("mode"))
        check("dashboard primary volumes",
              set(dash.get("primary", {}).get("volumes", {}).keys()) == {"1", "2", "3", "4"})
        rec = dash.get("reconcile", {}).get("primary", {})
        check("dashboard reconcile diff 0 on baseline", rec.get("diff") == 0 and rec.get("ok"),
              {k: rec.get(k) for k in ("diff", "segments_equal", "overlap_count")})
        check("dashboard health all up", all(v.get("ok") for v in dash.get("health", {}).values()),
              dash.get("health"))
        check("dashboard stats present", "requests_total" in dash.get("stats", {}))

        # Manual write through the public console API (unique request id).
        rid = f"ui-smoke-{int(time.time())}"
        st, op = req("POST", gw1 + "/api/ops",
                     {"request_id": rid, "kind": "alloc", "volume_id": 1,
                      "logical_start": 5000, "length": 2})
        check("manual alloc via gw1", st == 200 and op.get("ok") and op.get("change_seq") == 43,
              {k: op.get(k) for k in ("ok", "code", "change_seq", "physical_start")})
        # Retry same request via gw2 -> original.
        st, op2 = req("POST", gw2 + "/api/ops",
                      {"request_id": rid, "kind": "alloc", "volume_id": 1,
                       "logical_start": 5000, "length": 2})
        check("manual retry via gw2 idempotent",
              st == 200 and op2.get("change_seq") == 43 and op2.get("idempotent_replay") is True,
              {k: op2.get(k) for k in ("change_seq", "idempotent_replay")})
        # Invalid manual op -> business rejection counted, no seq.
        st, bad = req("POST", gw1 + "/api/ops",
                      {"request_id": rid + "-bad", "kind": "alloc", "volume_id": 1,
                       "logical_start": 0, "length": 1})
        check("manual overlap rejected", st == 200 and bad.get("ok") is False
              and bad.get("code") == "LOGICAL_OCCUPIED", bad.get("code"))

        # --- Snapshot / compaction / WAL UI paths ---
        # Note: each of these consumes a global change number when effective,
        # so the expected seqs of the later writes are derived dynamically.
        def next_seq_after_ops() -> int:
            st, q = req("GET", mq + "/health")
            return int(q.get("seq_next", 43))

        sid = f"ui-snap-{int(time.time())}"
        st, snap = req("POST", gw1 + "/api/snapshot", {"snapshot_id": sid})
        check("create snapshot via gw1", st == 200 and snap.get("ok")
              and snap.get("snapshot_id") == sid and snap.get("change_seq"),
              {k: snap.get(k) for k in ("ok", "snapshot_id", "change_seq")})
        st, snaps = req("GET", gw2 + "/api/snapshots")
        check("snapshot visible on gw2", st == 200 and snap.get("ok")
              and sid in (snaps.get("snapshots") or {}), list((snaps.get("snapshots") or {}).keys()))
        st, comp = req("POST", gw2 + "/api/compact", {})
        check("compact via gw2 returns moves/free extents", st == 200 and comp.get("ok")
              and "free_extents" in comp and "changed" in comp,
              {k: comp.get(k) for k in ("changed", "change_seq", "move_count")})
        st, rel = req("POST", gw1 + "/api/snapshot/release", {"snapshot_id": sid})
        check("release snapshot via gw1", st == 200 and rel.get("ok")
              and rel.get("remaining_snapshots") == [],
              {k: rel.get(k) for k in ("change_seq", "remaining_snapshots")})
        st, unk = req("POST", gw2 + "/api/snapshot/release", {"snapshot_id": "ui-missing"})
        check("unknown snapshot release errors", st == 404 and unk.get("code") == "SNAPSHOT_UNKNOWN",
              {k: unk.get(k) for k in ("code", "message")})
        st, lab = req("GET", gw1 + "/api/recovery/lab", timeout=30)
        check("recovery lab via gateway", st == 200 and lab.get("ok")
              and lab.get("consistent_repeated_recovery") is True,
              {"truncated": (lab.get("first_recovery") or {}).get("truncated_bytes"),
               "discarded_moves": (lab.get("first_recovery") or {}).get("discarded_moves")})
        st, wal = req("GET", gw2 + "/api/wal/primary")
        check("wal status via gateway", st == 200 and wal.get("ok")
              and wal.get("last_recovery") is not None, wal.get("last_recovery"))
        expected_after_cut = next_seq_after_ops()

        # Cutover through the gateway admin proxy.
        st, co = req("POST", gw1 + "/api/admin/cutover", {})
        check("gateway-proxied cutover", st == 200 and co.get("ok")
              and co.get("mode", {}).get("primary") == "new",
              {k: co.get(k) for k in ("ok", "error", "mode", "duration_ms")})
        st, dash = req("GET", gw2 + "/api/dashboard")
        check("dashboard reflects new primary", dash.get("primary_role") == "new",
              dash.get("mode"))
        recn = dash.get("reconcile", {}).get("new", {})
        check("new db reconcile after cutover diff 0", recn.get("diff") == 0 and recn.get("ok"),
              recn.get("diff"))

        # Write after cutover lands on new.
        st, op3 = req("POST", gw1 + "/api/ops",
                      {"request_id": rid + "-after", "kind": "alloc", "volume_id": 2,
                       "logical_start": 6000, "length": 1})
        check("write after cutover routed new",
              op3.get("ok") and op3.get("routed_primary") == "new"
              and op3.get("change_seq") == expected_after_cut,
              {k: op3.get(k) for k in ("change_seq", "routed_primary")})
        expected_after_rollback = expected_after_cut + 1

        # Rollback via gw2.
        st, rb = req("POST", gw2 + "/api/admin/rollback", {})
        check("gateway-proxied rollback", st == 200 and rb.get("ok")
              and rb.get("mode", {}).get("primary") == "old", rb.get("error"))
        st, op4 = req("POST", gw2 + "/api/ops",
                      {"request_id": rid + "-rb", "kind": "free", "volume_id": 2,
                       "logical_start": 6000, "length": 1})
        check("write after rollback served by old",
              op4.get("ok") and op4.get("routed_primary") == "old"
              and op4.get("change_seq") == expected_after_rollback,
              {k: op4.get(k) for k in ("change_seq", "routed_primary", "code")})

        # Stress proxy wiring (client idle, no report yet because AUTO_RUN=0).
        st, rep = req("GET", gw1 + "/api/stress/report")
        check("stress report proxy returns 404 NO_REPORT before run",
              st == 404 and rep.get("code") == "NO_REPORT", st)
        st, sst = req("GET", gw1 + "/api/stress/status")
        check("stress status proxy", st == 200 and sst.get("ok") and sst.get("running") is False, sst)

        # Full browser-button path: start a short scenario THROUGH the gateway
        # proxy, poll status through the gateway, then fetch the report.
        st, started = req("POST", gw1 + "/api/stress/start",
                          {"ops": 40, "workers": 4}, timeout=10)
        check("stress start via gateway proxy", st == 200 and started.get("started"),
              {k: started.get(k) for k in ("started", "code", "run_id", "ops")})
        t0 = time.time()
        running_seen = False
        while time.time() - t0 < 240:
            st, sst = req("GET", gw2 + "/api/stress/status", timeout=5)
            if sst.get("running"):
                running_seen = True
            elif running_seen:
                break
            time.sleep(1.0)
        check("stress run observed running via proxy", running_seen)
        st, srep = req("GET", gw1 + "/api/stress/report", timeout=10)
        check("stress report via gateway proxy ok",
              st == 200 and srep.get("ok") is True,
              {"ok": srep.get("ok"), "failed": [c["name"] for c in srep.get("checks", []) if not c.get("pass")]})
        check("web-triggered scenario zero switch errors",
              srep.get("counters", {}).get("switch_window_errors") == 0
              and srep.get("counters", {}).get("system_errors") == 0,
              srep.get("counters"))
        check("web-triggered scenario reconcile diff 0",
              (srep.get("reconcile") or {}).get("diff") == 0, srep.get("reconcile"))

        st, docs = req("GET", gw1 + "/api")
        check("api manifest", st == 200 and "/api/ops" in json.dumps(docs, ensure_ascii=False))

        print("\nUI SMOKE:", "ALL PASS ✅" if not FAILS else f"FAILURES {FAILS}")
        return 0 if not FAILS else 1
    finally:
        for name, p, lf in procs:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        time.sleep(0.8)
        for name, p, lf in procs:
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            lf.close()
        print(f"[ui-smoke] logs under {tmp}")


if __name__ == "__main__":
    raise SystemExit(main())
