"""Dual gateway process (runs as ``gw1`` or ``gw2``).

The gateway is the only public write entry point used by the web page and the
concurrent client.  It is deliberately thin:

* validates the four acceptance fields (volume id, non-negative logical start,
  positive block count, request id);
* checks the shared idempotency registry in the MQ coordinator so
  ``(request_id, params)`` retries always return the original result even
  across a cutover / a different gateway;
* routes each command to the current primary database;
* transparently waits for a cutover/rollback fence and reroutes the request,
  so a switch never surfaces a failure to the client;
* serves the single-page operations console and aggregates the dashboard /
  reconciliation view from MQ + both databases + queue replay.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from urllib.parse import parse_qs, urlparse

from common.config import (CLIENT_URL, MQ_URL, NEWDB_URL, OLDDB_URL,
                           build_baseline_state)
from common.engine import full_reconcile
from common.http_util import JsonHandler, http_json, start_server

GW_ID = os.environ.get("GW_ID", "gw1")
GW_HOST = os.environ.get("GW_HOST", "0.0.0.0")
GW_PORT = int(os.environ.get("GW_PORT", "8080"))
WEB_DIR = os.environ.get(
    "WEB_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
)
DISPATCH_DEADLINE = float(os.environ.get("GW_DISPATCH_DEADLINE", "25"))


# ---------------------------------------------------------------------------
# Upstream helpers
# ---------------------------------------------------------------------------

def mq_get(path: str, timeout: float = 5):
    return http_json("GET", f"{MQ_URL}{path}", timeout=timeout)


def mq_post(path: str, body: dict, timeout: float = 10):
    return http_json("POST", f"{MQ_URL}{path}", body=body, timeout=timeout)


def db_url_for(primary: str) -> str:
    return OLDDB_URL if primary == "old" else NEWDB_URL


def safe_json(fn, default, timeout: float = 5):
    try:
        status, obj = fn(timeout)
        if status == 200 and obj is not None:
            return obj
    except Exception:  # noqa: BLE001 - dashboard must render during blips
        pass
    return default


def get_mode() -> dict:
    try:
        _, obj = mq_get("/control/mode", timeout=3)
        return obj.get("mode", {"primary": "old", "epoch": 0, "phase": "serving"})
    except Exception:
        return {"primary": "old", "epoch": 0, "phase": "unknown"}


def wait_mode_flip(old_mode: dict, deadline: float) -> dict:
    """Wait until a switch completes and the routing epoch advances."""
    while time.monotonic() < deadline:
        mode = get_mode()
        if (mode.get("phase") == "serving"
                and (int(mode.get("epoch", 0)) > int(old_mode.get("epoch", 0))
                     or mode.get("primary") != old_mode.get("primary"))):
            return mode
        time.sleep(0.05)
    return get_mode()


def stats_inc(metric: str, n: int = 1) -> None:
    try:
        mq_post("/stats/inc", {"metric": metric, "n": n}, timeout=2)
    except Exception:  # noqa: BLE001 - metrics must never break a write
        pass


def params_key_of(cmd: dict) -> str:
    canonical = json.dumps(
        {"kind": cmd["kind"], "volume_id": int(cmd["volume_id"]),
         "logical_start": int(cmd["logical_start"]), "length": int(cmd["length"])},
        sort_keys=True, separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def as_int(value, name: str, *, minimum=None, positive=False) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} 必须是整数，不能是布尔值")
    if isinstance(value, int):
        iv = value
    elif isinstance(value, float) and value.is_integer():
        iv = int(value)
    elif isinstance(value, str) and value.strip().lstrip("-").isdigit():
        iv = int(value.strip())
    else:
        raise ValueError(f"{name} 必须是整数")
    if minimum is not None and iv < minimum:
        raise ValueError(f"{name} 必须 >= {minimum}")
    if positive and iv <= 0:
        raise ValueError(f"{name} 必须为正整数")
    return iv


# ---------------------------------------------------------------------------
# Operation dispatch
# ---------------------------------------------------------------------------

def dispatch_operation(body: dict) -> tuple[int, dict]:
    """Validate + idempotency + route with switch reroute. Returns HTTP tuple."""
    raw_req_id = str(body.get("request_id") or body.get("req_id") or "").strip()
    req_id = raw_req_id or f"web-{GW_ID}-{uuid.uuid4().hex[:10]}"

    kind = body.get("kind") or body.get("action")
    if kind not in ("alloc", "free"):
        stats_inc("rejected_total")
        return 400, {"ok": False, "code": "BAD_REQUEST",
                      "message": "kind/action 必须是 alloc 或 free",
                      "request_id": req_id}
    try:
        vid = as_int(body.get("volume_id", body.get("vol")), "volume_id",
                     minimum=1)
        ls = as_int(body.get("logical_start", body.get("ls")), "logical_start",
                    minimum=0)
        n = as_int(body.get("length", body.get("len", body.get("blocks"))),
                   "length", positive=True)
    except ValueError as exc:
        stats_inc("rejected_total")
        return 400, {"ok": False, "code": "BAD_REQUEST", "message": str(exc),
                     "request_id": req_id}

    cmd = {"kind": kind, "volume_id": vid, "logical_start": ls, "length": n}
    pkey = params_key_of(cmd)
    stats_inc("requests_total")

    # Global idempotency registry (shared by both gateways and both DB eras).
    try:
        _, idem = mq_post("/idem/check", {"req_id": req_id, "params_key": pkey},
                          timeout=5)
    except Exception as exc:  # noqa: BLE001
        stats_inc("error_total")
        return 502, {"ok": False, "code": "IDEM_STORE_UNAVAILABLE",
                     "message": str(exc), "request_id": req_id}

    state = idem.get("state")
    if state == "done" and isinstance(idem.get("response"), dict):
        resp = dict(idem["response"])
        resp["idempotent_replay"] = True
        stats_inc("idem_replays")
        if resp.get("ok"):
            stats_inc("ok_total")
        else:
            stats_inc("rejected_total")
        return 200, resp
    if state == "conflict":
        stats_inc("rejected_total")
        return 409, {"ok": False, "code": "REQUEST_ID_CONFLICT",
                     "message": f"请求号 {req_id} 已以不同参数受理",
                     "request_id": req_id}

    # Route to the current primary, transparently crossing a fence/switch.
    deadline = time.monotonic() + DISPATCH_DEADLINE
    mode = get_mode()
    last_error = None
    while True:
        base = db_url_for(mode.get("primary", "old"))
        try:
            status, db = http_json(
                "POST", f"{base}/db/apply",
                {"req_id": req_id, "params_key": pkey, "cmd": cmd},
                timeout=15,
            )
        except Exception as exc:  # noqa: BLE001 - upstream blip / switch restart
            last_error = f"{type(exc).__name__}: {exc}"
            stats_inc("error_total")
            if time.monotonic() >= deadline:
                return 502, {"ok": False, "code": "DB_UNAVAILABLE",
                             "message": last_error, "request_id": req_id,
                             "routed_primary": mode.get("primary")}
            time.sleep(0.1)
            mode = get_mode()
            continue

        if status == 409 and isinstance(db, dict) and db.get("code") == "FENCED_PRIMARY":
            mode = wait_mode_flip(mode, deadline)
            continue

        if status >= 500:
            last_error = f"db {status}: {db}"
            stats_inc("error_total")
            if time.monotonic() >= deadline:
                return 502, {"ok": False, "code": "DB_ERROR",
                             "message": last_error, "request_id": req_id}
            time.sleep(0.1)
            continue

        if status >= 400:
            # Business/backstop rejection (including REQUEST_ID_CONFLICT).
            resp = dict(db) if isinstance(db, dict) else {
                "ok": False, "code": "BAD_RESPONSE", "message": str(db)}
            resp.setdefault("request_id", req_id)
            resp["routed_primary"] = mode.get("primary")
            resp["epoch"] = mode.get("epoch")
            resp["idempotent_replay"] = False
            stats_inc("rejected_total")
            _save_idem(req_id, pkey, resp)
            return status, resp

        resp = dict(db) if isinstance(db, dict) else {
            "ok": False, "code": "BAD_RESPONSE", "message": str(db)}
        resp.setdefault("request_id", req_id)
        resp["routed_primary"] = mode.get("primary")
        resp["epoch"] = mode.get("epoch")
        resp["idempotent_replay"] = False
        if resp.get("ok"):
            stats_inc("ok_total")
        else:
            stats_inc("rejected_total")
        _save_idem(req_id, pkey, resp)
        return 200, resp


def _save_idem(req_id: str, pkey: str, resp: dict) -> None:
    try:
        mq_post("/idem/save", {"req_id": req_id, "params_key": pkey,
                               "response": resp}, timeout=3)
    except Exception:  # noqa: BLE001
        pass


def route_to_primary(path: str, payload: dict, req_id: str,
                     pkey: str) -> tuple[int, dict]:
    """POST a control-plane command to the current primary across a switch.

    The MQ idempotency registry is checked first so both gateways and both DB
    eras return the original response for a same-number same-parameter retry.
    """
    try:
        _, idem = mq_post("/idem/check", {"req_id": req_id, "params_key": pkey},
                          timeout=5)
    except Exception as exc:  # noqa: BLE001
        stats_inc("error_total")
        return 502, {"ok": False, "code": "IDEM_STORE_UNAVAILABLE",
                     "message": str(exc), "request_id": req_id}
    state = idem.get("state")
    if state == "done" and isinstance(idem.get("response"), dict):
        resp = dict(idem["response"])
        resp["idempotent_replay"] = True
        stats_inc("idem_replays")
        return 200, resp
    if state == "conflict":
        stats_inc("rejected_total")
        return 409, {"ok": False, "code": "REQUEST_ID_CONFLICT",
                     "message": f"请求号 {req_id} 已以不同参数受理",
                     "request_id": req_id}

    stats_inc("requests_total")
    deadline = time.monotonic() + DISPATCH_DEADLINE
    mode = get_mode()
    last_error = None
    while True:
        base = db_url_for(mode.get("primary", "old"))
        try:
            status, db = http_json("POST", f"{base}{path}", payload, timeout=15)
        except Exception as exc:  # noqa: BLE001
            last_error = f"{type(exc).__name__}: {exc}"
            stats_inc("error_total")
            if time.monotonic() >= deadline:
                return 502, {"ok": False, "code": "DB_UNAVAILABLE",
                             "message": last_error, "request_id": req_id}
            time.sleep(0.1)
            mode = get_mode()
            continue
        if status == 409 and isinstance(db, dict) and db.get("code") == "FENCED_PRIMARY":
            mode = wait_mode_flip(mode, deadline)
            continue
        resp = dict(db) if isinstance(db, dict) else {
            "ok": False, "code": "BAD_RESPONSE", "message": str(db)}
        resp.setdefault("request_id", req_id)
        resp["routed_primary"] = mode.get("primary")
        resp["epoch"] = mode.get("epoch")
        resp["idempotent_replay"] = False
        if resp.get("ok"):
            stats_inc("ok_total")
        else:
            stats_inc("rejected_total")
        if status < 500:
            _save_idem(req_id, pkey, resp)
        return status, resp


def dispatch_snapshot(body: dict) -> tuple[int, dict]:
    raw_req_id = str(body.get("request_id") or body.get("req_id") or "").strip()
    req_id = raw_req_id or f"web-{GW_ID}-snap-{uuid.uuid4().hex[:10]}"
    snapshot_id = str(body.get("snapshot_id") or body.get("id") or "").strip()
    if not snapshot_id:
        snapshot_id = f"snap-{int(time.time())}-{uuid.uuid4().hex[:6]}"
    pkey = hashlib.sha256(
        json.dumps({"op": "snapshot", "snapshot_id": snapshot_id},
                   sort_keys=True).encode()
    ).hexdigest()
    return route_to_primary("/db/snapshot",
                            {"snapshot_id": snapshot_id, "req_id": req_id},
                            req_id, pkey)


def dispatch_release(body: dict) -> tuple[int, dict]:
    snapshot_id = str(body.get("snapshot_id") or body.get("id") or "").strip()
    if not snapshot_id:
        return 400, {"ok": False, "code": "BAD_REQUEST",
                     "message": "snapshot_id is required"}
    raw_req_id = str(body.get("request_id") or body.get("req_id") or "").strip()
    req_id = raw_req_id or f"web-{GW_ID}-rel-{uuid.uuid4().hex[:10]}"
    pkey = hashlib.sha256(
        json.dumps({"op": "release_snapshot", "snapshot_id": snapshot_id},
                   sort_keys=True).encode()
    ).hexdigest()
    return route_to_primary("/db/snapshot/release",
                            {"snapshot_id": snapshot_id, "req_id": req_id},
                            req_id, pkey)


def dispatch_compact(body: dict) -> tuple[int, dict]:
    raw_req_id = str(body.get("request_id") or body.get("req_id") or "").strip()
    req_id = raw_req_id or f"web-{GW_ID}-cmp-{uuid.uuid4().hex[:10]}"
    pkey = hashlib.sha256(b'{"op":"compact"}').hexdigest()
    return route_to_primary("/db/compact", {"req_id": req_id}, req_id, pkey)


# ---------------------------------------------------------------------------
# Dashboard aggregation
# ---------------------------------------------------------------------------

def probe(url: str) -> dict:
    try:
        status, obj = http_json("GET", url + "/health", timeout=2)
        return {"ok": status == 200 and bool(obj.get("ok")), "body": obj}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": str(exc)}


def build_dashboard() -> dict:
    mode_obj = safe_json(lambda t: mq_get("/control/mode", timeout=t),
                        {"mode": {"primary": "old", "epoch": 0, "phase": "unknown"}})
    mode = mode_obj.get("mode", {})
    stats_obj = safe_json(lambda t: mq_get("/stats", timeout=t), {"stats": {}})
    queue_obj = safe_json(lambda t: mq_get("/queue/all", timeout=t),
                          {"messages": [], "queue_len": 0, "max_seq": 42})
    old_state = safe_json(lambda t: http_json("GET", f"{OLDDB_URL}/state", timeout=t),
                          None)
    new_state = safe_json(lambda t: http_json("GET", f"{NEWDB_URL}/state", timeout=t),
                          None)

    messages = queue_obj.get("messages", []) if isinstance(queue_obj, dict) else []
    baseline = build_baseline_state()
    primary_role = mode.get("primary", "old")
    primary_state = old_state if primary_role == "old" else new_state

    recon_primary = None
    if isinstance(primary_state, dict) and primary_state.get("volumes"):
        recon_primary = full_reconcile(baseline, messages, primary_state)
    recon_old = None
    if isinstance(old_state, dict) and old_state.get("volumes"):
        recon_old = full_reconcile(baseline, messages, old_state)
    recon_new = None
    if isinstance(new_state, dict) and new_state.get("volumes"):
        recon_new = full_reconcile(baseline, messages, new_state)

    return {
        "ok": True,
        "gateway": GW_ID,
        "server_time": time.time(),
        "mode": mode,
        "stats": stats_obj.get("stats", {}),
        "queue": {"count": len(messages),
                  "max_seq": queue_obj.get("max_seq", max(
                      (int(e["seq"]) for e in messages), default=42))},
        "health": {
            "mq": probe(MQ_URL),
            "olddb": probe(OLDDB_URL),
            "newdb": probe(NEWDB_URL),
            "client": probe(CLIENT_URL),
        },
        "primary_role": primary_role,
        "primary": _public_db_view(primary_state),
        "olddb": _public_db_view(old_state, full=False),
        "newdb": _public_db_view(new_state, full=False),
        "snapshots": (primary_state or {}).get("snapshots", {})
        if isinstance(primary_state, dict) else {},
        "isolated_extents": (primary_state or {}).get("isolated_extents", [])
        if isinstance(primary_state, dict) else [],
        "reconcile": {
            "primary": recon_primary,
            "old": recon_old,
            "new": recon_new,
        },
        "baseline": {
            "capacity": baseline["capacity"],
            "history_max_seq": baseline["history_max_seq"],
            "volumes": baseline["volumes"],
            "history_changes": baseline["history_changes"],
        },
    }


def _public_db_view(state, full: bool = True) -> dict | None:
    if not isinstance(state, dict):
        return None
    view = {
        "role": state.get("role"),
        "fenced": state.get("fenced"),
        "applied_seq": state.get("applied_seq"),
        "changes_count": state.get("changes_count"),
        "idem_count": state.get("idem_count"),
        "capacity": state.get("capacity"),
        "used_blocks": state.get("used_blocks"),
        "free_blocks": state.get("free_blocks"),
        "allocatable_free_blocks": state.get("allocatable_free_blocks"),
        "isolated_blocks": state.get("isolated_blocks"),
        "isolated_extents": state.get("isolated_extents"),
        "snapshot_count": state.get("snapshot_count"),
        "free_extents": state.get("free_extents"),
        "overlap_count": state.get("overlap_count"),
    }
    if full:
        view["volumes"] = state.get("volumes")
        view["history_changes"] = state.get("history_changes")
        view["history_max_seq"] = state.get("history_max_seq")
    return view


# ---------------------------------------------------------------------------
# HTTP handler
# ---------------------------------------------------------------------------

class GatewayHandler(JsonHandler):
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)
        try:
            if path in ("/", "/index.html"):
                self._serve_index()
            elif path in ("/api/health", "/health"):
                self.send_json({
                    "ok": True, "gateway": GW_ID, "time": time.time(),
                    "downstream": {
                        "mq": probe(MQ_URL)["ok"],
                        "olddb": probe(OLDDB_URL)["ok"],
                        "newdb": probe(NEWDB_URL)["ok"],
                        "client": probe(CLIENT_URL)["ok"],
                    },
                })
            elif path == "/api/dashboard":
                self.send_json(build_dashboard())
            elif path == "/api/snapshots":
                mode = get_mode()
                base = db_url_for(mode.get("primary", "old"))
                try:
                    status, obj = http_json("GET", f"{base}/snapshots", timeout=8)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "DB_UNAVAILABLE",
                                    "message": str(exc)}, 502)
            elif path.startswith("/api/wal/"):
                role = path[len("/api/wal/"):] or "primary"
                if role == "primary":
                    role = get_mode().get("primary", "old")
                base = db_url_for(role)
                try:
                    status, obj = http_json("GET", f"{base}/wal/status", timeout=8)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "DB_UNAVAILABLE",
                                    "message": str(exc)}, 502)
            elif path == "/api/recovery/lab":
                mode = get_mode()
                base = db_url_for(mode.get("primary", "old"))
                try:
                    status, obj = http_json("GET", f"{base}/recovery/lab", timeout=30)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "DB_UNAVAILABLE",
                                    "message": str(exc)}, 502)
            elif path == "/api/reconcile":
                dash = build_dashboard()
                self.send_json({"ok": True, "reconcile": dash["reconcile"]})
            elif path == "/api/state":
                role = qs.get("role", ["primary"])[0]
                if role == "primary":
                    mode = get_mode()
                    role = mode.get("primary", "old")
                base = OLDDB_URL if role == "old" else NEWDB_URL
                try:
                    status, obj = http_json("GET", f"{base}/state", timeout=8)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "DB_UNAVAILABLE",
                                    "message": str(exc)}, 502)
            elif path == "/api/stress/report":
                try:
                    status, obj = http_json("GET", f"{CLIENT_URL}/report", timeout=10)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "CLIENT_UNAVAILABLE",
                                    "message": str(exc)}, 502)
            elif path == "/api/stress/status":
                try:
                    status, obj = http_json("GET", f"{CLIENT_URL}/status", timeout=5)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "CLIENT_UNAVAILABLE",
                                    "message": str(exc)}, 502)
            elif path == "/api":
                self.send_json({
                    "service": f"gsb-gateway-{GW_ID}",
                    "api": [
                        "GET  /api/health",
                        "GET  /api/dashboard",
                        "GET  /api/reconcile",
                        "GET  /api/state?role=primary|old|new",
                        "GET  /api/snapshots",
                        "POST /api/ops  {request_id?, kind:alloc|free, "
                        "volume_id, logical_start, length}",
                        "POST /api/snapshot  {snapshot_id?}",
                        "POST /api/snapshot/release  {snapshot_id}",
                        "POST /api/compact  {request_id?}",
                        "GET  /api/wal/primary|old|new",
                        "GET  /api/recovery/lab",
                        "POST /api/admin/cutover",
                        "POST /api/admin/rollback",
                        "POST /api/stress/start",
                        "GET  /api/stress/status",
                        "GET  /api/stress/report",
                    ],
                })
            else:
                self.send_json({"ok": False, "code": "NOT_FOUND", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"ok": False, "code": "INTERNAL_ERROR",
                            "message": str(exc)}, 500)

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        try:
            if path == "/api/ops":
                body = self.read_json()
                status, resp = dispatch_operation(body if isinstance(body, dict) else {})
                self.send_json(resp, status)
            elif path == "/api/snapshot":
                body = self.read_json()
                status, resp = dispatch_snapshot(
                    body if isinstance(body, dict) else {})
                self.send_json(resp, status)
            elif path == "/api/snapshot/release":
                body = self.read_json()
                status, resp = dispatch_release(
                    body if isinstance(body, dict) else {})
                self.send_json(resp, status)
            elif path == "/api/compact":
                body = {}
                try:
                    body = self.read_json()
                except Exception:  # noqa: BLE001
                    body = {}
                status, resp = dispatch_compact(
                    body if isinstance(body, dict) else {})
                self.send_json(resp, status)
            elif path == "/api/admin/cutover":
                try:
                    status, obj = mq_post("/control/cutover", {}, timeout=60)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "CUTOVER_FAILED",
                                    "message": str(exc)}, 502)
            elif path == "/api/admin/rollback":
                try:
                    status, obj = mq_post("/control/rollback", {}, timeout=60)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "ROLLBACK_FAILED",
                                    "message": str(exc)}, 502)
            elif path == "/api/stress/start":
                body = {}
                try:
                    body = self.read_json()
                except Exception:  # noqa: BLE001
                    body = {}
                try:
                    status, obj = http_json("POST", f"{CLIENT_URL}/run",
                                            body=body if isinstance(body, dict) else {},
                                            timeout=10)
                    self.send_json(obj, status)
                except Exception as exc:  # noqa: BLE001
                    self.send_json({"ok": False, "code": "CLIENT_UNAVAILABLE",
                                    "message": str(exc)}, 502)
            else:
                self.send_json({"ok": False, "code": "NOT_FOUND", "path": path}, 404)
        except json.JSONDecodeError:
            self.send_json({"ok": False, "code": "BAD_JSON"}, 400)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"ok": False, "code": "INTERNAL_ERROR",
                            "message": str(exc)}, 500)

    def _serve_index(self) -> None:
        index_path = os.path.join(WEB_DIR, "index.html")
        try:
            with open(index_path, "r", encoding="utf-8") as fh:
                html = fh.read()
            self.send_text(html, 200, "text/html; charset=utf-8")
        except OSError as exc:
            self.send_text(f"web ui missing: {exc}", 500)


def main() -> None:
    server = start_server(GatewayHandler, GW_HOST, GW_PORT)
    print(f"[gateway:{GW_ID}] listening on http://{GW_HOST}:{GW_PORT} "
          f"mq={MQ_URL} old={OLDDB_URL} new={NEWDB_URL} client={CLIENT_URL}",
          flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
