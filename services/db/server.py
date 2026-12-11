"""Database container service (runs as role ``old`` or ``new``).

Each database owns a real, durable copy of the storage metadata:

* ``db_state.json``  - engine snapshot, applied change high-water mark,
                        seq dedup set, idempotency records, queue offset;
* ``changes.jsonl``  - every effective change directly committed by this DB.

The service exposes:
* ``POST /db/apply``      - gateway entry: validate + execute + sequence +
                            commit + publish to the queue (idempotent by
                            ``request_id``);
* ``GET  /state``         - full mapping / pool / history snapshot;
* ``GET  /health``;
* ``GET  /admin/sync``    - replication progress;
* ``POST /admin/fence``   - stop accepting new direct writes after in-flight
                            work drains (cutover protocol);
* ``POST /admin/unfence``;
* ``GET  /changes``       - local change log.

A background consumer continuously replays queue events (dedup by seq), so the
standby database converges through the queue exactly as the reconciliation
contract requires.
"""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlparse

from common.config import HISTORY_MAX_SEQ, MQ_URL, build_baseline_state, resolve_data_dir
from common.engine import StorageEngine
from common.http_util import JsonHandler, http_json, start_server
from services.db.recovery import (recover, run_lab, state_fingerprint,
                                  wal_append)

DB_ROLE = os.environ.get("DB_ROLE", "old")
DB_HOST = os.environ.get("DB_HOST", "0.0.0.0")
DB_PORT = int(os.environ.get("DB_PORT", "8101"))
DATA_DIR = resolve_data_dir("DB_DATA_DIR", "db")
CONSUME_INTERVAL = float(os.environ.get("DB_CONSUME_INTERVAL", "0.05"))


def atomic_json(path: str, obj: dict) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


class DbStore:
    def __init__(self, role: str, data_dir: str):
        self.role = role
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.state_path = os.path.join(data_dir, "db_state.json")
        self.changes_path = os.path.join(data_dir, "changes.jsonl")
        self.wal_path = os.path.join(data_dir, "wal.bin")

        self.lock = threading.RLock()
        self._lab_lock = threading.Lock()
        self.fenced = False
        self.engine = StorageEngine()
        self.applied_seq = HISTORY_MAX_SEQ
        self.seen_seqs: set[int] = set()
        self.idem: dict[str, dict] = {}
        self.queue_offset = 0
        self.changes_count = 0
        self.wal_offset = 0
        self.wal_txn = 0
        self.recovery_log: list[dict] = []
        self.last_recovery: dict | None = None
        self._load()
        self._count_changes()
        if not self.recovery_log:
            # A freshly seeded DB has an empty WAL; still record one recovery
            # pass so the "repeated recovery is consistent" contract always has
            # a baseline report to compare against.
            try:
                self._recover("startup")
            except Exception as exc:  # noqa: BLE001
                print(f"[db:{self.role}] initial recovery skipped: {exc}", flush=True)

    # -- persistence ---------------------------------------------------------

    def _load(self) -> None:
        baseline = build_baseline_state()
        if not os.path.exists(self.state_path):
            self.engine = StorageEngine(baseline["capacity"], baseline["volumes"])
            self.applied_seq = int(baseline["history_max_seq"])
            self._persist()
            self.wal_offset = os.path.getsize(self.wal_path) \
                if os.path.exists(self.wal_path) else 0
            print(f"[db:{self.role}] initialized preset baseline "
                  f"capacity={self.engine.capacity} history_max={self.applied_seq}",
                  flush=True)
            return
        try:
            with open(self.state_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except (json.JSONDecodeError, OSError) as exc:
            print(f"[db:{self.role}] state load failed ({exc}); reseeding baseline",
                  flush=True)
            self.engine = StorageEngine(baseline["capacity"], baseline["volumes"])
            self.applied_seq = HISTORY_MAX_SEQ
            self._persist()
            self.recovery_log.append({"trigger": "startup",
                                      "error": f"state load failed: {exc}"})
            return

        self.engine = StorageEngine(
            int(data.get("capacity", baseline["capacity"])),
            data.get("volumes", baseline["volumes"]),
            data.get("snapshots") or {},
        )
        self.applied_seq = int(data.get("applied_seq", HISTORY_MAX_SEQ))
        self.seen_seqs = set(int(s) for s in data.get("seen_seqs", []))
        self.idem = data.get("idem", {}) or {}
        self.queue_offset = int(data.get("queue_offset", 0))
        self.fenced = bool(data.get("fenced", False))
        print(f"[db:{self.role}] restored state applied_seq={self.applied_seq} "
              f"seen={len(self.seen_seqs)} idem={len(self.idem)} "
              f"offset={self.queue_offset} fenced={self.fenced}", flush=True)
        self._recover("startup")

    def _recover(self, trigger: str) -> dict:
        """Replay the WAL tail over the checkpoint; truncate torn leftovers."""
        base = {
            "capacity": self.engine.capacity,
            "volumes": {str(v): [dict(s) for s in segs]
                        for v, segs in self.engine.volumes.items()},
            "snapshots": {sid: {"id": sid, "created_seq": snap["created_seq"],
                                "volumes": snap.get("volumes", {})}
                          for sid, snap in self.engine.snapshots.items()},
            "applied_seq": self.applied_seq,
            "wal_offset": self.wal_offset,
        }
        out = recover(base, self.wal_path)
        self.engine = out["engine"]
        self.applied_seq = max(self.applied_seq, int(out["applied_seq"]))
        self.wal_offset = int(out["wal_offset"])
        report = dict(out["report"])
        report["trigger"] = trigger
        report["role"] = self.role
        self.last_recovery = report
        self.recovery_log.append(report)
        self.recovery_log = self.recovery_log[-20:]
        print(f"[db:{self.role}] WAL recovery trigger={trigger} "
              f"truncated={report['truncated_bytes']}B "
              f"discarded_txns={report['discarded_uncommitted_txns']} "
              f"discarded_moves={report['discarded_moves']} "
              f"retained_seq={report['retained_seq']} "
              f"fp={report['fingerprint'][:12]}", flush=True)
        # Rebase the checkpoint on the recovered state so the next restart
        # replays nothing and reports zero truncated bytes.
        self._persist()
        return report

    def _count_changes(self) -> None:
        if os.path.exists(self.changes_path):
            with open(self.changes_path, "rb") as fh:
                self.changes_count = sum(1 for line in fh if line.strip())

    def _persist(self) -> None:
        snap = self.engine.snapshot()
        self.wal_offset = os.path.getsize(self.wal_path) \
            if os.path.exists(self.wal_path) else 0
        atomic_json(self.state_path, {
            "role": self.role,
            "capacity": self.engine.capacity,
            "volumes": snap["volumes"],
            "snapshots": snap["snapshots"],
            "applied_seq": self.applied_seq,
            "seen_seqs": sorted(self.seen_seqs),
            "idem": self.idem,
            "queue_offset": self.queue_offset,
            "fenced": self.fenced,
            "wal_offset": self.wal_offset,
        })

    def _wal_commit(self, records: list[dict], applied_seq: int,
                    volumes_after: dict | None = None) -> int:
        """Durably append a transaction (data records + commit frame)."""
        self.wal_txn += 1
        txn = self.wal_txn
        frames = [{"type": "begin", "txn": txn, "idx": 0}]
        for i, rec in enumerate(records):
            frames.append({**rec, "txn": txn, "idx": i})
        commit = {"type": "commit", "txn": txn, "applied_seq": int(applied_seq)}
        if volumes_after is not None:
            commit["volumes_after"] = volumes_after
        frames.append(commit)
        self.wal_offset = wal_append(self.wal_path, frames)
        return txn

    def append_change_log(self, event: dict) -> None:
        with open(self.changes_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        self.changes_count += 1

    # -- snapshots -----------------------------------------------------------

    def wal_recovery_info(self) -> dict:
        with self.lock:
            return {
                "ok": True,
                "role": self.role,
                "wal_path": self.wal_path,
                "wal_offset": self.wal_offset,
                "wal_size": os.path.getsize(self.wal_path)
                if os.path.exists(self.wal_path) else 0,
                "wal_txn": self.wal_txn,
                "last_recovery": self.last_recovery,
                "recovery_log": self.recovery_log,
                "applied_seq": self.applied_seq,
                "fingerprint": state_fingerprint(self.engine, self.applied_seq),
            }

    def trigger_recovery(self) -> dict:
        with self.lock:
            return self._recover("page")

    def run_recovery_lab(self) -> dict:
        with self._lab_lock:
            return run_lab(self.data_dir)

    def state_snapshot(self) -> dict:
        with self.lock:
            snap = self.engine.snapshot()
            pool = self.engine.pool_summary()
            baseline = build_baseline_state()
            return {
                "ok": True,
                "role": self.role,
                "fenced": self.fenced,
                "capacity": self.engine.capacity,
                "block_size_bytes": baseline["block_size_bytes"],
                "history_max_seq": HISTORY_MAX_SEQ,
                "history_changes": baseline["history_changes"],
                "applied_seq": self.applied_seq,
                "queue_offset": self.queue_offset,
                "changes_count": self.changes_count,
                "idem_count": len(self.idem),
                "wal_offset": self.wal_offset,
                "snapshots": snap["snapshots"],
                "snapshot_count": len(self.engine.snapshots),
                "isolated_extents": pool["isolated_extents"],
                "isolated_blocks": pool["isolated_blocks"],
                "volumes": snap["volumes"],
                "pool": pool,
                "used_blocks": pool["used_blocks"],
                "free_blocks": pool["free_blocks"],
                "allocatable_free_blocks": pool["allocatable_free_blocks"],
                "free_extents": pool["free_extents"],
                "overlap_count": pool["overlap_count"],
            }

    def sync_info(self) -> dict:
        with self.lock:
            return {"ok": True, "role": self.role, "fenced": self.fenced,
                    "applied_seq": self.applied_seq,
                    "queue_offset": self.queue_offset,
                    "seen_count": len(self.seen_seqs),
                    "changes_count": self.changes_count,
                    "snapshot_count": len(self.engine.snapshots),
                    "wal_offset": self.wal_offset}

    # -- write path ----------------------------------------------------------

    def apply(self, payload: dict) -> tuple[int, dict]:
        req_id = str(payload.get("req_id", ""))
        params_key = str(payload.get("params_key", ""))
        cmd = payload.get("cmd") or {}
        if not req_id or not isinstance(cmd, dict):
            return 400, {"ok": False, "code": "BAD_REQUEST",
                         "message": "req_id and cmd are required"}

        with self.lock:
            if self.fenced:
                return 409, {"ok": False, "code": "FENCED_PRIMARY",
                             "message": f"数据库 {self.role} 已被切流栅栏冻结",
                             "role": self.role, "applied_seq": self.applied_seq}

            # Idempotency backstop (also protects concurrent duplicate calls that
            # both passed the gateway-level registry).
            prior = self.idem.get(req_id)
            if prior is not None:
                if prior.get("params_key") == params_key:
                    resp = dict(prior.get("response", {}))
                    resp["idempotent"] = True
                    # Best-effort repair of a queue publish that may have failed.
                    ev = prior.get("event")
                    if ev is not None:
                        self._publish_event(ev, retries=2)
                    return 200, resp
                return 409, {"ok": False, "code": "REQUEST_ID_CONFLICT",
                             "message": "同一请求号携带了不同参数",
                             "req_id": req_id}

            outcome = self.engine.execute(cmd)
            if not outcome.get("ok"):
                resp = {"ok": False, "code": outcome["code"],
                        "message": outcome["message"],
                        "request_id": req_id, "role": self.role,
                        "idempotent": False}
                for k in ("conflict_segment", "requested", "free_extents",
                          "logical_coverage", "available_volumes",
                          "requested_length", "isolated_extents",
                          "snapshot_count", "free_blocks"):
                    if k in outcome:
                        resp[k] = outcome[k]
                self.idem[req_id] = {"params_key": params_key, "response": resp}
                self._persist()
                return 200, resp

            # Effective change: allocate the global sequence number.
            try:
                status, seq_body = http_json("POST", f"{MQ_URL}/seq/next",
                                             body={}, timeout=5)
            except Exception as exc:  # noqa: BLE001
                return 502, {"ok": False, "code": "SEQUENCER_UNAVAILABLE",
                             "message": str(exc)}
            if status != 200 or not seq_body.get("ok"):
                return 502, {"ok": False, "code": "SEQUENCER_BAD_RESPONSE",
                             "message": str(seq_body)}
            seq = int(seq_body["seq"])
            if seq <= HISTORY_MAX_SEQ or seq <= self.applied_seq:
                # Defensive: the central allocator must never hand out a
                # non-monotonic / history-colliding number.
                return 500, {"ok": False, "code": "SEQ_REGRESSION",
                             "message": f"seq={seq} applied={self.applied_seq} "
                                       f"history_max={HISTORY_MAX_SEQ}"}

            vid = int(outcome["volume_id"])
            resp = dict(outcome)
            resp.update({
                "ok": True,
                "change_seq": seq,
                "request_id": req_id,
                "role": self.role,
                "idempotent": False,
            })
            event = {
                "seq": seq,
                "req_id": req_id,
                "params_key": params_key,
                "ts": time.time(),
                "origin_role": self.role,
                "kind": cmd.get("kind") or cmd.get("action"),
                "volume_id": vid,
                "params": {
                    "kind": cmd.get("kind") or cmd.get("action"),
                    "volume_id": vid,
                    "logical_start": int(cmd["logical_start"]),
                    "length": int(cmd["length"]),
                },
                "response": resp,
                "volume_after": outcome["segments_after"],
            }

            self.seen_seqs.add(seq)
            self.applied_seq = seq
            self.idem[req_id] = {"params_key": params_key,
                                 "response": resp, "event": event}
            # Write-ahead: the change must be durable before the reply.
            self._wal_commit([{"type": "change", "seq": seq, "event": event}],
                             seq)
            self.append_change_log(event)
            self._persist()

            pub_ok = self._publish_event(event, retries=5)
            if not pub_ok:
                # Committed locally; the idempotent retry path republishes.
                print(f"[db:{self.role}] WARNING publish seq={seq} failed; "
                      f"will repair on retry", flush=True)
            return 200, resp

    def _publish_event(self, event: dict, retries: int = 5) -> bool:
        for attempt in range(max(1, retries)):
            try:
                status, obj = http_json("POST", f"{MQ_URL}/queue/publish",
                                        body=event, timeout=5)
                if status == 200 and isinstance(obj, dict) and obj.get("ok"):
                    return True
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.03 * (attempt + 1))
        return False

    # -- snapshot / compaction control plane --------------------------------

    def _next_seq(self) -> int:
        status, seq_body = http_json("POST", f"{MQ_URL}/seq/next",
                                     body={}, timeout=5)
        if status != 200 or not seq_body.get("ok"):
            raise RuntimeError(f"sequencer failed: {status} {seq_body}")
        seq = int(seq_body["seq"])
        if seq <= HISTORY_MAX_SEQ or seq <= self.applied_seq:
            raise RuntimeError(f"seq regression: {seq} applied={self.applied_seq}")
        return seq

    def create_snapshot(self, payload: dict) -> tuple[int, dict]:
        """Freeze the current change number + per-volume segments."""
        snapshot_id = str(payload.get("snapshot_id") or "").strip()
        req_id = str(payload.get("req_id") or snapshot_id)
        if not snapshot_id:
            return 400, {"ok": False, "code": "BAD_REQUEST",
                         "message": "snapshot_id is required"}
        params_key = f"snapshot:{snapshot_id}"
        with self.lock:
            if self.fenced:
                return 409, {"ok": False, "code": "FENCED_PRIMARY",
                             "message": f"数据库 {self.role} 已被切流栅栏冻结",
                             "role": self.role, "applied_seq": self.applied_seq}
            prior = self.idem.get(req_id)
            if prior is not None:
                if prior.get("params_key") == params_key:
                    resp = dict(prior.get("response", {}))
                    resp["idempotent"] = True
                    ev = prior.get("event")
                    if ev is not None:
                        self._publish_event(ev, retries=2)
                    return 200, resp
                return 409, {"ok": False, "code": "REQUEST_ID_CONFLICT",
                             "message": "同一请求号携带了不同参数",
                             "req_id": req_id}
            if snapshot_id in self.engine.snapshots:
                return 409, {"ok": False, "code": "SNAPSHOT_EXISTS",
                             "message": f"快照 {snapshot_id} 已存在",
                             "snapshot_id": snapshot_id}
            try:
                seq = self._next_seq()
            except Exception as exc:  # noqa: BLE001
                return 502, {"ok": False, "code": "SEQUENCER_UNAVAILABLE",
                             "message": str(exc)}
            view = self.engine.create_snapshot(snapshot_id, seq, time.time())
            resp = {
                "ok": True, "code": "OK", "kind": "snapshot",
                "change_seq": seq, "request_id": req_id, "role": self.role,
                "idempotent": False,
                "snapshot_id": snapshot_id,
                "snapshot": view,
                "isolated_extents": view["isolated_extents"],
                "segments_after": [],
            }
            event = {
                "seq": seq, "req_id": req_id, "params_key": params_key,
                "ts": time.time(), "origin_role": self.role,
                "kind": "snapshot", "snapshot_id": snapshot_id,
                "volume_id": 0,
                "snapshot": {
                    "id": snapshot_id, "created_seq": seq,
                    "created_at": view["created_at"],
                    "volumes": view["volumes"],
                },
                "response": resp,
            }
            self.seen_seqs.add(seq)
            self.applied_seq = seq
            self.idem[req_id] = {"params_key": params_key,
                                 "response": resp, "event": event}
            self._wal_commit([{"type": "snapshot", "snapshot_id": snapshot_id,
                               "snapshot": event["snapshot"]}], seq)
            self.append_change_log(event)
            self._persist()
            self._publish_event(event, retries=5)
            return 200, resp

    def release_snapshot(self, payload: dict) -> tuple[int, dict]:
        snapshot_id = str(payload.get("snapshot_id") or "").strip()
        req_id = str(payload.get("req_id") or f"release-{snapshot_id}")
        if not snapshot_id:
            return 400, {"ok": False, "code": "BAD_REQUEST",
                         "message": "snapshot_id is required"}
        params_key = f"release_snapshot:{snapshot_id}"
        with self.lock:
            if self.fenced:
                return 409, {"ok": False, "code": "FENCED_PRIMARY",
                             "message": f"数据库 {self.role} 已被切流栅栏冻结",
                             "role": self.role, "applied_seq": self.applied_seq}
            prior = self.idem.get(req_id)
            if prior is not None:
                if prior.get("params_key") == params_key:
                    resp = dict(prior.get("response", {}))
                    resp["idempotent"] = True
                    ev = prior.get("event")
                    if ev is not None:
                        self._publish_event(ev, retries=2)
                    return 200, resp
                return 409, {"ok": False, "code": "REQUEST_ID_CONFLICT",
                             "message": "同一请求号携带了不同参数",
                             "req_id": req_id}
            if snapshot_id not in self.engine.snapshots:
                return 404, {"ok": False, "code": "SNAPSHOT_UNKNOWN",
                             "message": f"未知快照 {snapshot_id}",
                             "snapshot_id": snapshot_id,
                             "known_snapshots": sorted(self.engine.snapshots)}
            released = self.engine.release_snapshot(snapshot_id)
            resp = {
                "ok": True, "code": "OK", "kind": "release_snapshot",
                "snapshot_id": snapshot_id, "request_id": req_id,
                "role": self.role, "idempotent": False,
                "released_blocks": released["volumes"] and sum(
                    int(s["len"]) for segs in released["volumes"].values()
                    for s in segs) or 0,
                "remaining_snapshots": sorted(self.engine.snapshots),
                "isolated_extents": self.engine.isolated_extents(),
                "free_extents": self.engine.free_extents(),
                "segments_after": [],
            }
            event = {
                "seq": 0, "req_id": req_id, "params_key": params_key,
                "ts": time.time(), "origin_role": self.role,
                "kind": "release_snapshot", "snapshot_id": snapshot_id,
                "volume_id": 0, "response": resp,
            }
            # Releasing is a physical-layout change (isolated blocks return to
            # the allocatable pool), so it always gets a monotonic seq.
            try:
                seq = self._next_seq()
            except Exception as exc:  # noqa: BLE001
                self.engine.add_snapshot(released, snapshot_id=snapshot_id)
                return 502, {"ok": False, "code": "SEQUENCER_UNAVAILABLE",
                             "message": str(exc)}
            event["seq"] = seq
            resp["change_seq"] = seq
            self.seen_seqs.add(seq)
            self.applied_seq = seq
            self.idem[req_id] = {"params_key": params_key,
                                 "response": resp, "event": event}
            self._wal_commit([{"type": "release_snapshot",
                               "snapshot_id": snapshot_id}], seq)
            self.append_change_log(event)
            self._persist()
            self._publish_event(event, retries=5)
            return 200, resp

    def compact(self, payload: dict) -> tuple[int, dict]:
        """Compact fragmented free space; emit a seq only on physical change."""
        req_id = str(payload.get("req_id") or
                     f"compact-{self.role}-{self.wal_txn}")
        params_key = "compact"
        with self.lock:
            if self.fenced:
                return 409, {"ok": False, "code": "FENCED_PRIMARY",
                             "message": f"数据库 {self.role} 已被切流栅栏冻结",
                             "role": self.role, "applied_seq": self.applied_seq}
            prior = self.idem.get(req_id)
            if prior is not None:
                if prior.get("params_key") == params_key:
                    resp = dict(prior.get("response", {}))
                    resp["idempotent"] = True
                    ev = prior.get("event")
                    if ev is not None:
                        self._publish_event(ev, retries=2)
                    return 200, resp
                return 409, {"ok": False, "code": "REQUEST_ID_CONFLICT",
                             "message": "同一请求号携带了不同参数",
                             "req_id": req_id}

            outcome = self.engine.compact()
            volumes_after = {
                str(vid): [dict(s) for s in segs]
                for vid, segs in sorted(self.engine.volumes.items())
            }
            resp = {
                "ok": True, "code": "OK", "kind": "compact",
                "changed": outcome["changed"],
                "request_id": req_id, "role": self.role,
                "idempotent": False,
                "move_count": outcome["move_count"],
                "moves": outcome["moves"],
                "fixed_segments": outcome["fixed_segments"],
                "pinned_blocks": outcome["pinned_blocks"],
                "merge_count": outcome["merge_count"],
                "merged": outcome["merges"],
                "volumes_after": volumes_after,
                "free_extents": outcome["free_extents"],
                "isolated_extents": outcome["pool"]["isolated_extents"],
                "pool": outcome["pool"],
                "segments_after": [],
            }
            if not outcome["changed"]:
                # No physical change: no seq, no queue event.
                self.idem[req_id] = {"params_key": params_key, "response": resp}
                self._persist()
                return 200, resp

            try:
                seq = self._next_seq()
            except Exception as exc:  # noqa: BLE001
                return 502, {"ok": False, "code": "SEQUENCER_UNAVAILABLE",
                             "message": str(exc)}
            resp["change_seq"] = seq
            event = {
                "seq": seq, "req_id": req_id, "params_key": params_key,
                "ts": time.time(), "origin_role": self.role,
                "kind": "compact", "volume_id": 0,
                "volumes_after": volumes_after,
                "response": resp,
            }
            self.seen_seqs.add(seq)
            self.applied_seq = seq
            self.idem[req_id] = {"params_key": params_key,
                                 "response": resp, "event": event}
            move_records = [{"type": "compact_move", **m}
                            for m in outcome["moves"]]
            self._wal_commit(move_records, seq, volumes_after=volumes_after)
            self.append_change_log(event)
            self._persist()
            self._publish_event(event, retries=5)
            return 200, resp

    # -- queue replication consumer -----------------------------------------

    def consume_loop(self) -> None:
        print(f"[db:{self.role}] queue consumer started offset={self.queue_offset}",
              flush=True)
        while True:
            try:
                status, obj = http_json(
                    "GET",
                    f"{MQ_URL}/queue/messages?since={self.queue_offset}",
                    timeout=10,
                )
                if status == 200 and obj.get("ok", True) is not None:
                    messages = obj.get("messages", [])
                    if messages:
                        self._apply_replayed(messages, int(obj.get("next_offset",
                                                                   self.queue_offset)))
                else:
                    time.sleep(0.2)
            except Exception as exc:  # noqa: BLE001
                print(f"[db:{self.role}] consumer poll error: {exc}", flush=True)
                time.sleep(0.2)
            time.sleep(CONSUME_INTERVAL)

    def _apply_replayed(self, messages: list[dict], next_offset: int) -> None:
        persisted = False
        with self.lock:
            for ev in messages:
                seq = int(ev["seq"])
                if seq in self.seen_seqs:
                    continue
                kind = ev.get("kind")
                if kind == "snapshot":
                    snap = ev.get("snapshot") or {}
                    self.engine.add_snapshot(snap,
                                             snapshot_id=ev.get("snapshot_id"))
                    self._wal_commit([{"type": "snapshot",
                                       "snapshot_id": ev.get("snapshot_id"),
                                       "snapshot": snap}], seq)
                elif kind == "release_snapshot":
                    sid = str(ev.get("snapshot_id") or "")
                    if sid in self.engine.snapshots:
                        self.engine.release_snapshot(sid)
                        self._wal_commit([{"type": "release_snapshot",
                                           "snapshot_id": sid}], seq)
                elif kind == "compact":
                    volumes_after = ev.get("volumes_after") or {}
                    before = {
                        str(vid): [dict(s) for s in segs]
                        for vid, segs in self.engine.volumes.items()
                    }
                    for vid_s, segs in volumes_after.items():
                        vid = int(vid_s)
                        self.engine.volumes[vid] = [dict(s) for s in segs]
                        self.engine._normalize(vid)
                    moves: list[dict] = []
                    for vid_s, segs in before.items():
                        vid = int(vid_s)
                        for old in segs:
                            match = next(
                                (s for s in self.engine.volumes.get(vid, [])
                                 if s["ls"] == old["ls"]
                                 and s["len"] == old["len"]
                                 and s["ps"] != old["ps"]), None)
                            if match is not None:
                                moves.append({"type": "compact_move",
                                              "volume_id": vid,
                                              "ls": old["ls"], "len": old["len"],
                                              "from_ps": old["ps"],
                                              "to_ps": match["ps"]})
                    self._wal_commit(moves, seq, volumes_after=volumes_after)
                else:
                    vid = int(ev["volume_id"])
                    after = ev.get("volume_after")
                    if isinstance(after, list):
                        self.engine.volumes[vid] = [dict(s) for s in after]
                        self.engine._normalize(vid)
                    else:
                        # Fallback: re-execute the recorded command.
                        outcome = self.engine.execute(ev.get("params", {}))
                        if not outcome.get("ok"):
                            print(f"[db:{self.role}] replay seq={seq} rejected: "
                                  f"{outcome.get('code')}", flush=True)
                    self._wal_commit([{"type": "change", "seq": seq,
                                       "event": ev}], seq)
                self.seen_seqs.add(seq)
                if seq > self.applied_seq:
                    self.applied_seq = seq
                req_id = ev.get("req_id")
                if req_id and req_id not in self.idem:
                    self.idem[req_id] = {
                        "params_key": ev.get("params_key", ""),
                        "response": ev.get("response",
                                           {"ok": True, "change_seq": seq}),
                    }
                persisted = True
            self.queue_offset = next_offset
            if persisted or messages:
                self._persist()


STORE = DbStore(DB_ROLE, DATA_DIR)


class DbHandler(JsonHandler):
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            if path == "/health":
                info = STORE.sync_info()
                info.update({"ok": True, "service": f"db-{DB_ROLE}"})
                self.send_json(info)
            elif path == "/state":
                self.send_json(STORE.state_snapshot())
            elif path == "/snapshots":
                state = STORE.state_snapshot()
                self.send_json({"ok": True, "role": DB_ROLE,
                                "snapshots": state["snapshots"],
                                "snapshot_count": state["snapshot_count"],
                                "isolated_extents": state["isolated_extents"]})
            elif path == "/wal/status":
                self.send_json(STORE.wal_recovery_info())
            elif path == "/recovery/lab":
                self.send_json(STORE.run_recovery_lab())
            elif path == "/admin/sync":
                self.send_json(STORE.sync_info())
            elif path == "/changes":
                limit = int(self.headers.get("X-Limit") or "200")
                events = []
                if os.path.exists(STORE.changes_path):
                    with open(STORE.changes_path, "r", encoding="utf-8") as fh:
                        lines = fh.readlines()[-limit:]
                    for line in lines:
                        try:
                            events.append(json.loads(line))
                        except json.JSONDecodeError:
                            pass
                self.send_json({"ok": True, "role": DB_ROLE, "events": events,
                                "count": STORE.changes_count})
            elif path == "/" or path == "/api":
                self.send_json({
                    "service": f"gsb-db-{DB_ROLE}",
                    "endpoints": ["GET /health", "GET /state", "GET /changes",
                                  "GET /admin/sync", "POST /db/apply",
                                  "POST /admin/fence", "POST /admin/unfence"],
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
            if path == "/db/apply":
                payload = self.read_json()
                status, body = STORE.apply(payload)
                self.send_json(body, status)
            elif path == "/db/snapshot":
                payload = self.read_json()
                status, body = STORE.create_snapshot(
                    payload if isinstance(payload, dict) else {})
                self.send_json(body, status)
            elif path == "/db/snapshot/release":
                payload = self.read_json()
                status, body = STORE.release_snapshot(
                    payload if isinstance(payload, dict) else {})
                self.send_json(body, status)
            elif path == "/db/compact":
                payload = self.read_json()
                status, body = STORE.compact(
                    payload if isinstance(payload, dict) else {})
                self.send_json(body, status)
            elif path == "/admin/recover":
                self.send_json(STORE.trigger_recovery())
            elif path == "/admin/fence":
                with STORE.lock:
                    STORE.fenced = True
                    STORE._persist()
                    info = STORE.sync_info()
                self.send_json({"ok": True, "fenced": True, **info})
            elif path == "/admin/unfence":
                with STORE.lock:
                    STORE.fenced = False
                    STORE._persist()
                    info = STORE.sync_info()
                self.send_json({"ok": True, "fenced": False, **info})
            else:
                self.send_json({"ok": False, "code": "NOT_FOUND", "path": path}, 404)
        except json.JSONDecodeError:
            self.send_json({"ok": False, "code": "BAD_JSON"}, 400)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"ok": False, "code": "INTERNAL_ERROR",
                            "message": str(exc)}, 500)


def main() -> None:
    consumer = threading.Thread(target=STORE.consume_loop,
                               name=f"consumer-{DB_ROLE}", daemon=True)
    consumer.start()
    server = start_server(DbHandler, DB_HOST, DB_PORT)
    print(f"[db:{DB_ROLE}] listening on http://{DB_HOST}:{DB_PORT} "
          f"mq={MQ_URL} data={DATA_DIR}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
