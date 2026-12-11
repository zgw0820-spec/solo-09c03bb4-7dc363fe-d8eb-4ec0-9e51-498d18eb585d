"""Concurrent-client container entry point.

Serves a tiny control/report HTTP API and automatically executes the full
migration scenario once on startup (``AUTO_RUN=1``).  The web console's
"压测" button calls ``POST /run`` (via the gateway proxy) to start another
run; ``GET /report`` returns the latest machine-readable report.
"""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlparse

from common.http_util import JsonHandler, start_server
from services.client.scenario import ScenarioRunner

CLIENT_HOST = os.environ.get("CLIENT_HOST", "0.0.0.0")
CLIENT_PORT = int(os.environ.get("CLIENT_PORT", "8200"))
AUTO_RUN = os.environ.get("AUTO_RUN", "1") == "1"
REPORT_PATH = os.environ.get("REPORT_PATH", "/data/client/report.json")

RUNNER = ScenarioRunner(report_path=REPORT_PATH)
RUN_LOCK = threading.Lock()
LAST_STARTED = None


def _load_persisted_report():
    if RUNNER.report is not None:
        return RUNNER.report
    for path in (REPORT_PATH, "/data/report.json"):
        try:
            if os.path.exists(path):
                with open(path, "r", encoding="utf-8") as fh:
                    return json.load(fh)
        except (OSError, json.JSONDecodeError):
            pass
    return None


def start_run_async(overrides: dict | None = None) -> dict:
    global LAST_STARTED
    with RUN_LOCK:
        if RUNNER.running:
            return {"started": False, "code": "RUNNING",
                    "run_id": RUNNER.run_id,
                    "progress": RUNNER.progress}
        ops = (overrides or {}).get("ops")
        workers = (overrides or {}).get("workers")
        LAST_STARTED = time.time()

        def _job():
            try:
                RUNNER.run(ops=int(ops) if ops else None,
                           workers=int(workers) if workers else None)
            except Exception as exc:  # noqa: BLE001
                print(f"[client] run thread error: {exc}", flush=True)

        threading.Thread(target=_job, name="scenario-run", daemon=True).start()
    return {"started": True, "run_id": RUNNER.run_id,
            "auto": AUTO_RUN, "ops": RUNNER.ops, "workers": RUNNER.workers}


class ClientHandler(JsonHandler):
    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        try:
            if path == "/health":
                self.send_json({"ok": True, "role": "client",
                                "running": RUNNER.running,
                                "run_id": RUNNER.run_id})
            elif path == "/status":
                self.send_json({"ok": True, "running": RUNNER.running,
                                "run_id": RUNNER.run_id,
                                "progress": RUNNER.progress,
                                "has_report": _load_persisted_report() is not None})
            elif path == "/report":
                report = _load_persisted_report()
                if report is None:
                    self.send_json({"ok": False, "code": "NO_REPORT",
                                    "message": "scenario has not run yet"}, 404)
                else:
                    self.send_json(report)
            elif path == "/" or path == "/index.html":
                report = _load_persisted_report()
                self.send_text(render_html(report), 200, "text/html; charset=utf-8")
            else:
                self.send_json({"ok": False, "code": "NOT_FOUND", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"ok": False, "code": "INTERNAL_ERROR",
                            "message": str(exc)}, 500)

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/")
        try:
            if path == "/run":
                try:
                    body = self.read_json()
                except Exception:  # noqa: BLE001
                    body = {}
                result = start_run_async(body if isinstance(body, dict) else {})
                self.send_json(result, 200 if result.get("started") else 409)
            else:
                self.send_json({"ok": False, "code": "NOT_FOUND", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"ok": False, "code": "INTERNAL_ERROR",
                            "message": str(exc)}, 500)


def render_html(report: dict | None) -> str:
    if not report:
        return ("<!doctype html><meta charset='utf-8'><body style='font-family:sans-serif;"
                "background:#0b1020;color:#e6ecff;padding:40px'>"
                "<h2>并发客户端</h2><p>场景尚未运行，等待自动执行或通过控制台触发。</p>"
                "<p><a href='/report' style='color:#8ab4ff'>/report JSON</a></p></body>")
    checks = "".join(
        f"<li style='color:{'#22c55e' if c['pass'] else '#ef4444'}'>"
        f"{'✅' if c['pass'] else '❌'} {c['name']} — {c.get('detail','')}</li>"
        for c in report.get("checks", []))
    c = report.get("counters", {})
    return f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8">
<title>压测场景报告</title>
<body style="font-family:system-ui,sans-serif;background:#0b1020;color:#e6ecff;padding:32px;max-width:1100px;margin:auto">
<h1>并发混发迁移场景报告</h1>
<p>run={report.get('run_id')} · seed={report.get('seed')} ·
<b style="color:{'#22c55e' if report.get('ok') else '#ef4444'}">
{'全部不变量通过' if report.get('ok') else '存在失败'}</b> ·
耗时 {report.get('duration_ms','-')} ms</p>
<pre style="background:#131a2e;padding:14px;border-radius:10px;overflow:auto;font-size:12px">
{json.dumps(c, ensure_ascii=False, indent=2)}
对账: {json.dumps(report.get('reconcile', {}), ensure_ascii=False, indent=2)}</pre>
<ul style="line-height:1.7">{checks}</ul>
<p><a href="/report" style="color:#8ab4ff">查看完整 JSON</a> ·
<a href="http://localhost:8080/" style="color:#8ab4ff">打开运维控制台 (gw1)</a> ·
<a href="http://localhost:8081/" style="color:#8ab4ff">gw2 控制台</a></p>
</body></html>"""


def auto_run_job() -> None:
    # Give the compose dependency chain a moment; run() itself waits for health.
    time.sleep(2)
    print("[client] auto scenario run scheduled", flush=True)
    RUNNER.run()


def main() -> None:
    server = start_server(ClientHandler, CLIENT_HOST, CLIENT_PORT)
    print(f"[client] report server listening on http://{CLIENT_HOST}:{CLIENT_PORT} "
          f"report={REPORT_PATH} auto_run={AUTO_RUN}", flush=True)
    if AUTO_RUN:
        threading.Thread(target=auto_run_job, name="auto-scenario", daemon=True).start()
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
