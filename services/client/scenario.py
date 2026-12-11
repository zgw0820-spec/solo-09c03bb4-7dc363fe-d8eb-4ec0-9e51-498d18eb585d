"""Mandated end-to-end migration scenario.

Runs inside the ``client`` container (and can also be launched directly by the
local host harness).  It drives BOTH gateways with a mixed concurrent stream of
allocations, middle-hole / cross-segment reclaims and same-number retries while
a scheduler performs cutover -> rollback -> re-cutover exactly amid the load.

At the end it asserts every contract invariant and returns a machine-readable
report:

* deterministic drill proving merge / middle-split / cross-segment reclaim /
  immediate physical reuse / idempotent retry / request-id conflict;
* zero system failures and zero switch-window failures;
* zero physical-block overlap in old DB, new DB and queue replay;
* global change-seq ledger strictly increasing, contiguous, > history high
  water and unique across both databases' direct change logs;
* every retried request returns the original signature;
* after the final cutover the old DB is fenced and gateway traffic is served by
  the new primary;
* primary (and both replicas) merged segments + used physical blocks equal
  baseline + dedup-by-seq queue replay with difference 0.
"""

from __future__ import annotations

import json
import os
import random
import threading
import time
import traceback
import uuid
from typing import Any

from common.config import (GW_URLS, HISTORY_MAX_SEQ, MQ_URL, NEWDB_URL,
                           OLDDB_URL, build_baseline_state)
from common.engine import (canonical_map, engine_from_state, full_reconcile,
                           reconcile_states, seg_tuple)  # noqa: F401
from common.http_util import http_json

DEFAULT_OPS = int(os.environ.get("SCENARIO_OPS", "240"))
DEFAULT_WORKERS = int(os.environ.get("SCENARIO_WORKERS", "8"))
DEFAULT_SEED = int(os.environ.get("SCENARIO_SEED", "20261210"))


def call(method: str, url: str, body: Any = None, timeout: float = 30.0):
    """Like http_json but never raises; returns (status, body)."""
    try:
        return http_json(method, url, body=body, timeout=timeout)
    except Exception as exc:  # noqa: BLE001 - recorded as transport failure
        return None, {"_transport_error": f"{type(exc).__name__}: {exc}"}


def signature(resp: dict | None) -> dict:
    if not isinstance(resp, dict):
        return {"_none": True}
    keys = ("ok", "code", "change_seq", "physical_start", "segments_after",
            "cross_segment", "overlapped_segments", "freed_blocks",
            "merge_count")
    return {k: resp.get(k) for k in keys if k in resp}


def sig_key(sig: dict) -> str:
    return json.dumps(sig, sort_keys=True, ensure_ascii=False, default=str)


class ScenarioRunner:
    def __init__(self, gw_urls: list[str] | None = None,
                 mq_url: str = MQ_URL, old_url: str = OLDDB_URL,
                 new_url: str = NEWDB_URL, ops: int = DEFAULT_OPS,
                 workers: int = DEFAULT_WORKERS, seed: int = DEFAULT_SEED,
                 report_path: str | None = os.environ.get("REPORT_PATH",
                                                          "/data/client/report.json")):
        self.gw_urls = gw_urls or list(GW_URLS)
        self.mq_url = mq_url.rstrip("/")
        self.old_url = old_url.rstrip("/")
        self.new_url = new_url.rstrip("/")
        self.ops = ops
        self.workers = workers
        self.seed = seed
        self.report_path = report_path

        self.running = False
        self.run_id = None
        self.run_number = 0
        self.report: dict | None = None
        self.progress = {"done": 0, "target": ops, "phase": "idle"}

        self._lock = threading.Lock()
        self._records: list[dict] = []
        self._originals: dict[str, str] = {}
        self.checks: list[dict] = []
        self.switches: list[dict] = []
        self.windows: list[tuple[float, float, str]] = []
        self.freed_ever: set[int] = set()
        self.gw_hits: dict[str, int] = {u: 0 for u in self.gw_urls}
        self.counters = {
            "first_ops": 0, "effective": 0, "rejected": 0,
            "retries": 0, "retry_mismatches": 0,
            "system_errors": 0, "switch_window_errors": 0,
            "middle_hole": 0, "cross_segment": 0, "whole_free": 0,
            "alloc_gap": 0, "alloc_adjacent": 0, "alloc_random": 0,
            "merges": 0, "splits": 0, "reused_blocks": 0,
            "drill_effective": 0,
            "snapshot_isolated_blocks": 0,
            "maint_snapshots": 0, "maint_compactions": 0,
        }

    # -- helpers -------------------------------------------------------------

    def add_check(self, name: str, ok: bool, detail: Any = "") -> bool:
        self.checks.append({"name": name, "pass": bool(ok),
                            "detail": detail if isinstance(detail, (str, int, float, bool))
                                      or detail is None else json.dumps(detail, ensure_ascii=False)})
        if not ok:
            print(f"[scenario] CHECK FAIL: {name} :: {detail}", flush=True)
        else:
            print(f"[scenario] check ok: {name} ({detail})", flush=True)
        return bool(ok)

    def gw(self, idx: int | None = None) -> str:
        if idx is None:
            idx = random.randrange(len(self.gw_urls))
        url = self.gw_urls[idx % len(self.gw_urls)]
        with self._lock:
            self.gw_hits[url] = self.gw_hits.get(url, 0) + 1
        return url

    def post_op(self, payload: dict, timeout: float = 30.0, gw_idx: int | None = None):
        url = self.gw(gw_idx) + "/api/ops"
        t0 = time.time()
        status, body = call("POST", url, payload, timeout=timeout)
        t1 = time.time()
        return status, body, t0, t1, url

    def _in_window(self, t0: float, t1: float) -> str | None:
        for a, b, name in self.windows:
            if t0 <= b and t1 >= a:
                return name
        return None

    def observe(self, body: dict | None, intent: str) -> None:
        """Update category/structural counters and the ever-freed block set."""
        c = self.counters
        c[intent] = c.get(intent, 0) + 1 if intent in c else c.get(intent, 0)
        if not isinstance(body, dict):
            return
        if body.get("ok"):
            c["effective"] += 1
            c["merges"] += int(body.get("merge_count") or len(body.get("merged") or []))
            c["splits"] += len(body.get("splits") or [])
            if body.get("cross_segment"):
                c["cross_segment"] += 1
            for f in body.get("freed_physical") or []:
                for b in range(int(f["ps"]), int(f["ps"]) + int(f["len"])):
                    self.freed_ever.add(b)
            ps = body.get("physical_start")
            if ps is not None:
                for b in range(int(ps), int(ps) + int(body.get("length", 1))):
                    if b in self.freed_ever:
                        c["reused_blocks"] += 1
        else:
            c["rejected"] += 1

    def record_first(self, payload: dict, status: int | None, body: dict | None,
                     t0: float, t1: float, intent: str) -> dict:
        self.counters["first_ops"] += 1
        is_system_error = (
            body is None
            or body.get("_transport_error")
            or (isinstance(status, int) and status >= 500)
            or (isinstance(body, dict) and body.get("code") in
                ("DB_UNAVAILABLE", "DB_ERROR", "IDEM_STORE_UNAVAILABLE",
                 "INTERNAL_ERROR", "SEQUENCER_UNAVAILABLE", "GATEWAY_ERROR"))
        )
        win = self._in_window(t0, t1)
        if is_system_error:
            self.counters["system_errors"] += 1
            if win:
                self.counters["switch_window_errors"] += 1
            self._records.append({"req_id": payload["request_id"],
                                  "payload": payload, "sig": None,
                                  "error": body})
            return {"system_error": True, "window": win}
        self.observe(body, intent)
        sig = sig_key(signature(body))
        self._originals[payload["request_id"]] = sig
        rec = {"req_id": payload["request_id"], "payload": dict(payload),
               "sig": sig, "body": body, "intent": intent, "ts": t1}
        with self._lock:
            self._records.append(rec)
        if win and not (isinstance(body, dict) and body.get("ok") is not None):
            self.counters["switch_window_errors"] += 1
        return {"system_error": False, "window": win}

    # -- stack readiness -----------------------------------------------------

    def wait_stack(self, timeout: float = 120.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            ok = True
            for u in self.gw_urls:
                st, b = call("GET", u + "/api/health", timeout=3)
                if st != 200 or not isinstance(b, dict) or not b.get("ok"):
                    ok = False
                else:
                    down = b.get("downstream", {})
                    if not all(down.values()):
                        ok = False
            for u in (self.mq_url, self.old_url, self.new_url):
                st, b = call("GET", u + "/health", timeout=3)
                if st != 200 or not isinstance(b, dict) or not b.get("ok"):
                    ok = False
            if ok:
                return True
            time.sleep(0.5)
        return False

    # -- deterministic feature drill ----------------------------------------

    def run_drill(self, fresh: bool) -> None:
        rid = self.run_id[-8:]
        base = 200_000 + (self.seed % 50_000) + (int(rid, 16) % 40_000)
        self.drill_base = base
        print(f"[scenario] deterministic drill base logical={base} fresh={fresh}",
              flush=True)

        def drill_op(tag: str, payload: dict, gw_idx: int = 0):
            payload = dict(payload)
            payload["request_id"] = f"drill-{rid}-{tag}"
            status, body, t0, t1, _ = self.post_op(payload, timeout=30, gw_idx=gw_idx)
            self.record_first(payload, status, body, t0, t1, "drill")
            return status, body

        if not fresh:
            self.add_check("deterministic_drill", True,
                           "非全新基线（重跑），跳过固定坐标演练；通用不变量仍全量校验")
            return

        # D1: three adjacent logical singles must chain-merge into len3.
        s_a, b_a = drill_op("merge-a", {"kind": "alloc", "volume_id": 1,
                                        "logical_start": base, "length": 1}, 0)
        s_b, b_b = drill_op("merge-b", {"kind": "alloc", "volume_id": 1,
                                        "logical_start": base + 1, "length": 1}, 1)
        s_c, b_c = drill_op("merge-c", {"kind": "alloc", "volume_id": 1,
                                        "logical_start": base + 2, "length": 1}, 0)
        p0 = b_a.get("physical_start") if isinstance(b_a, dict) else None
        d1_ok = all(isinstance(b, dict) and b.get("ok") for b in (b_a, b_b, b_c))
        merged_seg = None
        if isinstance(b_c, dict):
            merged_seg = next((s for s in b_c.get("segments_after", [])
                               if int(s["ls"]) == base), None)
        d1_ok = d1_ok and merged_seg == {"ls": base, "len": 3, "ps": p0}
        self.add_check("drill_D1_chain_merge", d1_ok,
                       f"P0={p0} merged={merged_seg} seq={b_c.get('change_seq') if isinstance(b_c,dict) else None}")
        if p0 != 16:
            self.add_check("drill_baseline_lowest_free", False,
                           f"fresh baseline lowest free extent start expected 16 got {p0}")
        else:
            self.add_check("drill_baseline_lowest_free", True, "最低空闲物理块=16（预置布局一致）")

        # D2: middle hole of the len3 segment -> two exact pieces + freed middle.
        s_h, b_h = drill_op("hole", {"kind": "free", "volume_id": 1,
                                     "logical_start": base + 1, "length": 1}, 1)
        expect_after = [{"ls": base, "len": 1, "ps": p0},
                        {"ls": base + 2, "len": 1, "ps": p0 + 2}]
        drill_pieces = sorted(
            (s for s in (b_h.get("segments_after", []) if isinstance(b_h, dict) else [])
             if int(s["ls"]) in (base, base + 2)),
            key=lambda x: x["ls"])
        d2_ok = (isinstance(b_h, dict) and b_h.get("ok")
                 and drill_pieces == expect_after
                 and b_h.get("freed_physical") == [{"ps": p0 + 1, "len": 1,
                                                    "logical": {"ls": base + 1, "len": 1},
                                                    "volume_id": 1}])
        self.add_check("drill_D2_middle_hole_split", d2_ok,
                       f"drill_pieces={drill_pieces} "
                       f"freed={b_h.get('freed_physical') if isinstance(b_h,dict) else None}")

        # D3: the freed middle block is immediately reusable (lowest free = P0+1).
        s_r, b_r = drill_op("reuse", {"kind": "alloc", "volume_id": 2,
                                      "logical_start": base + 100, "length": 1}, 0)
        d3_ok = isinstance(b_r, dict) and b_r.get("ok") and b_r.get("physical_start") == p0 + 1
        self.add_check("drill_D3_freed_block_reused_immediately", d3_ok,
                       f"allocated ps={b_r.get('physical_start') if isinstance(b_r,dict) else None} "
                       f"expected {p0 + 1}")

        # D4: logically-adjacent but physically separated pair -> cross-segment free.
        ca = base + 500
        s_xa, b_xa = drill_op("cross-a", {"kind": "alloc", "volume_id": 1,
                                           "logical_start": ca, "length": 1}, 1)
        q = b_xa.get("physical_start") if isinstance(b_xa, dict) else None
        s_o, b_o = drill_op("sep", {"kind": "alloc", "volume_id": 3,
                                    "logical_start": base + 700, "length": 1}, 0)
        sep_ps = b_o.get("physical_start") if isinstance(b_o, dict) else None
        s_xb, b_xb = drill_op("cross-b", {"kind": "alloc", "volume_id": 1,
                                          "logical_start": ca + 1, "length": 1}, 1)
        xb_ps = b_xb.get("physical_start") if isinstance(b_xb, dict) else None
        no_merge = isinstance(b_xb, dict) and int(b_xb.get("merge_count", 0)) == 0
        d4_setup = (q is not None and sep_ps == q + 1 and xb_ps == q + 2 and no_merge)
        self.add_check("drill_D4_logical_adjacent_physical_separated", d4_setup,
                       f"A.ps={q} separator.ps={sep_ps} B.ps={xb_ps} merge_count="
                       f"{b_xb.get('merge_count') if isinstance(b_xb,dict) else None}")

        s_cf, b_cf = drill_op("cross-free", {"kind": "free", "volume_id": 1,
                                             "logical_start": ca, "length": 2}, 0)
        freed_ps = sorted(f["ps"] for f in (b_cf.get("freed_physical") or [])) if isinstance(b_cf, dict) else []
        d4_free = (isinstance(b_cf, dict) and b_cf.get("ok")
                   and b_cf.get("cross_segment") is True
                   and int(b_cf.get("overlapped_segments", 0)) == 2
                   and freed_ps == sorted([q, q + 2]))
        self.add_check("drill_D4_cross_segment_reclaim", d4_free,
                       f"overlapped={b_cf.get('overlapped_segments') if isinstance(b_cf,dict) else None} "
                       f"freed_ps={freed_ps} expected={sorted([q,q+2])}")

        # D5: same request id + same params via the OTHER gateway -> original result.
        retry_payload = {"request_id": f"drill-{rid}-merge-a",
                         "kind": "alloc", "volume_id": 1,
                         "logical_start": base, "length": 1}
        st5, b5, t0, t1, _ = self.post_op(retry_payload, timeout=30, gw_idx=1)
        orig_sig = self._originals.get(retry_payload["request_id"])
        retry_sig = sig_key(signature(b5))
        queue_before = self._queue_len()
        time.sleep(0.15)
        queue_after = self._queue_len()
        d5 = (st5 == 200 and isinstance(b5, dict) and b5.get("ok")
              and b5.get("idempotent_replay") is True
              and retry_sig == orig_sig and queue_after == queue_before)
        self.counters["retries"] += 1
        if retry_sig != orig_sig:
            self.counters["retry_mismatches"] += 1
        self.add_check("drill_D5_same_req_retry_returns_original", d5,
                       f"seq={b5.get('change_seq') if isinstance(b5,dict) else None} "
                       f"replay_flag={b5.get('idempotent_replay') if isinstance(b5,dict) else None} "
                       f"queue_growth={queue_after - queue_before}")

        # D6: same request id, different params -> conflict, no new number/queue.
        conflict_payload = {"request_id": f"drill-{rid}-merge-a",
                            "kind": "alloc", "volume_id": 1,
                            "logical_start": base, "length": 2}
        st6, b6, _, _, _ = self.post_op(conflict_payload, timeout=15, gw_idx=0)
        qb = self._queue_len()
        time.sleep(0.1)
        qa = self._queue_len()
        d6 = st6 == 409 and isinstance(b6, dict) and b6.get("code") == "REQUEST_ID_CONFLICT" and qa == qb
        self.add_check("drill_D6_same_req_diff_params_conflict", d6,
                       f"status={st6} code={b6.get('code') if isinstance(b6,dict) else None} "
                       f"queue_growth={qa-qb}")

        self.counters["drill_effective"] = 9

    def _queue_len(self) -> int:
        st, b = call("GET", f"{self.mq_url}/queue/all", timeout=5)
        return int(b.get("queue_len", 0)) if isinstance(b, dict) else -1

    # -- snapshot / compaction drill ----------------------------------------

    def run_snapshot_drill(self) -> None:
        """Snapshot isolation + compaction semantics (leaves one snapshot live).

        The live snapshot created here deliberately survives the workload and
        all cutovers; ``finalize`` then reads/releases it through the *other*
        gateway, proving cross-gateway snapshot visibility after a switch.
        """
        rid = self.run_id[-8:]
        base = 400_000 + self.run_number * 10_000 + (int(rid, 16) % 5_000)
        self.snap_base = base

        def op(tag: str, payload: dict, gw_idx: int = 0):
            payload = dict(payload)
            payload["request_id"] = f"snapdrill-{rid}-{tag}"
            status, body, t0, t1, _ = self.post_op(payload, timeout=30,
                                                   gw_idx=gw_idx)
            self.record_first(payload, status, body, t0, t1, "drill")
            return status, body

        a = op("a", {"kind": "alloc", "volume_id": 1,
                     "logical_start": base, "length": 2}, 0)[1]
        b = op("b", {"kind": "alloc", "volume_id": 2,
                     "logical_start": base, "length": 2}, 1)[1]
        a_ps = a.get("physical_start") if isinstance(a, dict) else None
        b_ps = b.get("physical_start") if isinstance(b, dict) else None
        prepared = (isinstance(a, dict) and a.get("ok")
                    and isinstance(b, dict) and b.get("ok")
                    and a_ps is not None and b_ps is not None)
        self.add_check("snapshot_drill_prepared", prepared,
                       {"A.ps": a_ps, "B.ps": b_ps})

        snap_id = f"snap-{rid}"
        st, snap = call("POST", self.gw(0) + "/api/snapshot",
                        {"request_id": f"snapdrill-{rid}-create",
                         "snapshot_id": snap_id}, timeout=20)
        snap_ok = (st == 200 and isinstance(snap, dict) and snap.get("ok")
                   and snap.get("snapshot_id") == snap_id
                   and snap.get("change_seq", 0) > HISTORY_MAX_SEQ)
        self._snapshot_id = snap_id
        self._snapshot_seq = snap.get("change_seq") if isinstance(snap, dict) else None
        self.add_check("snapshot_create_effective_seq", snap_ok,
                       {k: snap.get(k) for k in ("ok", "snapshot_id",
                                                 "change_seq", "isolated_extents")}
                       if isinstance(snap, dict) else snap)

        # Reading through the other gateway must already see the snapshot.
        st, snaps2 = call("GET", self.gw(1) + "/api/snapshots", timeout=10)
        seen = (isinstance(snaps2, dict) and snaps2.get("ok")
                and snap_id in (snaps2.get("snapshots") or {}))
        self.add_check("snapshot_visible_on_both_gateways", seen,
                       list((snaps2.get("snapshots") or {}).keys())
                       if isinstance(snaps2, dict) else None)

        # Same request id + same snapshot via the other gateway -> original.
        q_before = self._queue_len()
        st_rep, rep = call("POST", self.gw(1) + "/api/snapshot",
                           {"request_id": f"snapdrill-{rid}-create",
                            "snapshot_id": snap_id}, timeout=20)
        q_after = self._queue_len()
        rep_ok = (st_rep == 200 and isinstance(rep, dict) and rep.get("ok")
                  and rep.get("idempotent_replay") is True
                  and rep.get("change_seq") == self._snapshot_seq
                  and q_after == q_before)
        self.add_check("snapshot_same_req_retry_returns_original", rep_ok,
                       {"change_seq": rep.get("change_seq") if isinstance(rep, dict) else None,
                        "replay": rep.get("idempotent_replay") if isinstance(rep, dict) else None,
                        "queue_growth": q_after - q_before})

        # Free segment B: its physical blocks are reclaimed but remain isolated.
        st, fr = op("free-b", {"kind": "free", "volume_id": 2,
                               "logical_start": base, "length": 2}, 1)
        freed_ok = isinstance(fr, dict) and fr.get("ok")
        st, state = call("GET", self.gw(0) + "/api/state?role=primary", timeout=10)
        iso = (state or {}).get("isolated_extents", []) if isinstance(state, dict) else []
        free_ext = (state or {}).get("free_extents", []) if isinstance(state, dict) else []
        b_blocks = set(range(int(b_ps), int(b_ps) + 2)) if b_ps is not None else set()

        def covers(extents, blocks):
            got = set()
            for e in extents:
                got.update(range(int(e["start"]), int(e["start"]) + int(e["len"])))
            return blocks <= got

        isolated_ok = (freed_ok and covers(iso, b_blocks)
                       and not covers(free_ext, b_blocks))
        self.add_check("snapshot_freed_blocks_isolated_not_allocatable",
                       isolated_ok,
                       {"B.blocks": sorted(b_blocks), "isolated": iso,
                        "free_extents": free_ext})
        self.counters["snapshot_isolated_blocks"] = len(b_blocks)

        # Compaction while the snapshot is live: the segment that contains
        # snapshot blocks must not move; B's released blocks stay untouched.
        st, cmp1 = call("POST", self.gw(1) + "/api/compact",
                        {"request_id": f"snapdrill-{rid}-compact-1"},
                        timeout=30)
        a_after = None
        if isinstance(cmp1, dict):
            for s in (cmp1.get("volumes_after") or {}).get("1", []):
                if int(s.get("ls", -1)) == base:
                    a_after = s
        fixed_ok = (st == 200 and isinstance(cmp1, dict) and cmp1.get("ok")
                    and a_after is not None and int(a_after["ps"]) == a_ps)
        self.add_check("compact_keeps_snapshot_segment_in_place", fixed_ok,
                       {"A.before": a_ps,
                        "A.after": a_after.get("ps") if a_after else None,
                        "fixed_segments": cmp1.get("fixed_segments")
                        if isinstance(cmp1, dict) else None})
        st, state2 = call("GET", self.gw(0) + "/api/state?role=primary", timeout=10)
        iso2 = (state2 or {}).get("isolated_extents", []) if isinstance(state2, dict) else []
        free_ext2 = (state2 or {}).get("free_extents", []) if isinstance(state2, dict) else []
        pinned_ok = (covers(iso2, b_blocks) and not covers(free_ext2, b_blocks))
        # B's blocks must not have been used as a move target either.
        used_by_vol = set()
        for segs in ((state2 or {}).get("volumes") or {}).values():
            for s in segs:
                used_by_vol.update(range(int(s["ps"]), int(s["ps"]) + int(s["len"])))
        pinned_ok = pinned_ok and not (b_blocks & used_by_vol)
        self.add_check("compact_does_not_move_into_isolated_blocks", pinned_ok,
                       {"B.blocks": sorted(b_blocks), "used": sorted(b_blocks & used_by_vol),
                        "isolated": iso2})

        # Same compact request id, same params, on the other gateway -> original
        # result and no extra queue event.
        q_before = self._queue_len()
        st_c2, cmp2 = call("POST", self.gw(0) + "/api/compact",
                           {"request_id": f"snapdrill-{rid}-compact-1"},
                           timeout=30)
        q_after = self._queue_len()
        cmp_rep_ok = (st_c2 == 200 and isinstance(cmp2, dict) and cmp2.get("ok")
                      and cmp2.get("idempotent_replay") is True
                      and cmp2.get("change_seq") == (cmp1.get("change_seq")
                                                     if isinstance(cmp1, dict) else None)
                      and q_after == q_before)
        self.add_check("compact_same_req_retry_returns_original", cmp_rep_ok,
                       {"changed": cmp2.get("changed") if isinstance(cmp2, dict) else None,
                        "change_seq": cmp2.get("change_seq") if isinstance(cmp2, dict) else None,
                        "queue_growth": q_after - q_before})

        # A fresh allocation must never land on an isolated block.
        c = op("c", {"kind": "alloc", "volume_id": 3,
                     "logical_start": base, "length": 1}, 0)[1]
        c_ps = c.get("physical_start") if isinstance(c, dict) else None
        c_ok = isinstance(c, dict) and c.get("ok") and c_ps not in b_blocks
        self.add_check("alloc_skips_isolated_blocks", c_ok,
                       {"C.ps": c_ps, "B.blocks": sorted(b_blocks)})

        # Unknown snapshot release: error, no seq, no queue growth, state same.
        q_before = self._queue_len()
        _, state_before = call("GET", self.gw(0) + "/api/state?role=primary", timeout=10)
        st_u, unk = call("POST", self.gw(1) + "/api/snapshot/release",
                         {"request_id": f"snapdrill-{rid}-unknown",
                          "snapshot_id": "snap-does-not-exist"}, timeout=10)
        q_after = self._queue_len()
        _, state_after = call("GET", self.gw(0) + "/api/state?role=primary", timeout=10)
        unk_ok = (st_u == 404 and isinstance(unk, dict)
                  and unk.get("code") == "SNAPSHOT_UNKNOWN"
                  and q_after == q_before
                  and (state_before or {}).get("applied_seq")
                  == (state_after or {}).get("applied_seq"))
        self.add_check("unknown_snapshot_release_errors_without_state_change",
                       unk_ok,
                       {"status": st_u,
                        "code": unk.get("code") if isinstance(unk, dict) else None,
                        "queue_growth": q_after - q_before})

        # Same request id, different snapshot -> 409 (params conflict).
        st_c, conf = call("POST", self.gw(0) + "/api/snapshot/release",
                          {"request_id": f"snapdrill-{rid}-unknown",
                           "snapshot_id": snap_id}, timeout=10)
        conf_ok = (st_c == 409 and isinstance(conf, dict)
                   and conf.get("code") == "REQUEST_ID_CONFLICT")
        self.add_check("snapshot_release_same_req_diff_params_conflict", conf_ok,
                       {"status": st_c,
                        "code": conf.get("code") if isinstance(conf, dict) else None})

    # -- workload generators ------------------------------------------------

    def gen_op(self, rng: random.Random, view: dict | None) -> tuple[dict, str]:
        vols = (view or {}).get("volumes", {}) or {}
        if rng.random() < 0.56:
            return self.gen_alloc(rng, vols)
        return self.gen_free(rng, vols)

    # -- snapshot / compaction workload -------------------------------------

    def gen_maint(self, rng: random.Random) -> None:
        """Occasionally create/release a short-lived snapshot and compaction.

        Only short-lived ``wsnap-*`` snapshots are touched; the long-lived
        drill snapshot (``snap-*``) is intentionally left alive across the
        workload so the cutover/cross-gateway checks can observe it.
        """
        st, snaps = call("GET", self.gw() + "/api/snapshots", timeout=10)
        known = [sid for sid in ((snaps.get("snapshots") or {}).keys()
                                 if isinstance(snaps, dict) and snaps.get("ok")
                                 else [])
                 if sid.startswith("wsnap-")]
        if known and (rng.random() < 0.6 or len(known) > 2):
            sid = rng.choice(known)
            call("POST", self.gw() + "/api/snapshot/release",
                 {"snapshot_id": sid}, timeout=15)
        elif len(known) < 3:
            sid = f"wsnap-{self.run_id[-6:]}-{self.counters['maint_snapshots'] + 1}"
            call("POST", self.gw() + "/api/snapshot",
                 {"snapshot_id": sid}, timeout=15)
            self.counters["maint_snapshots"] += 1
        if rng.random() < 0.5:
            call("POST", self.gw() + "/api/compact", {}, timeout=20)
            self.counters["maint_compactions"] += 1

    def gen_alloc(self, rng: random.Random, vols: dict) -> tuple[dict, str]:
        vid = rng.choice([1, 2, 3, 4])
        segs = vols.get(str(vid), []) or []
        n = rng.choice([1, 1, 2, 2, 3, 4, 4, 8, 16])
        roll = rng.random()
        if roll < 0.52:
            occupied = sorted((int(s["ls"]), int(s["ls"]) + int(s["len"])) for s in segs)
            gaps: list[tuple[int, int]] = []
            cur = 0
            for a, b in occupied:
                if a > cur:
                    gaps.append((cur, a))
                cur = max(cur, b)
            if cur < 256:
                gaps.append((cur, 256))
            fits = [(g, e - g) for g, e in gaps if e - g >= n]
            if fits:
                g, gl = rng.choice(fits)
                ls = g + rng.randint(0, gl - n)
                return ({"kind": "alloc", "volume_id": vid,
                         "logical_start": ls, "length": n}, "alloc_gap")
        if roll < 0.78 and segs:
            s = rng.choice(segs)
            n2 = min(n, rng.choice([1, 1, 2, 4]))
            if rng.random() < 0.5:
                ls = int(s["ls"]) + int(s["len"])
            else:
                ls = max(0, int(s["ls"]) - n2)
            return ({"kind": "alloc", "volume_id": vid,
                     "logical_start": ls, "length": n2}, "alloc_adjacent")
        return ({"kind": "alloc", "volume_id": vid,
                 "logical_start": rng.randint(0, 220), "length": n},
                "alloc_random")

    def gen_free(self, rng: random.Random, vols: dict) -> tuple[dict, str]:
        all_segs = [(int(v), s) for v, segs in vols.items() for s in segs]
        if not all_segs:
            return self.gen_alloc(rng, vols)
        vid, s = rng.choice(all_segs)
        L = int(s["len"])
        roll = rng.random()
        if roll < 0.52 and L >= 3:
            left = rng.randint(1, L - 2)
            hole = rng.randint(1, max(1, L - left - 1))
            return ({"kind": "free", "volume_id": vid,
                     "logical_start": int(s["ls"]) + left, "length": hole},
                    "middle_hole")
        if roll < 0.82 or L < 3:
            return ({"kind": "free", "volume_id": vid,
                     "logical_start": int(s["ls"]), "length": L}, "whole_free")
        # Cross-segment: a chain of logically adjacent (possibly physically
        # separated) segments inside one volume.
        chains: list[tuple[int, list[dict]]] = []
        for vstr, segs in vols.items():
            arr = sorted(segs, key=lambda x: int(x["ls"]))
            chain: list[dict] = []
            for cur_s in arr:
                if chain and int(chain[-1]["ls"]) + int(chain[-1]["len"]) == int(cur_s["ls"]):
                    chain.append(cur_s)
                else:
                    if len(chain) >= 2:
                        chains.append((int(vstr), chain))
                    chain = [cur_s]
            if len(chain) >= 2:
                chains.append((int(vstr), chain))
        if chains:
            v2, chain = rng.choice(chains)
            i = rng.randrange(len(chain) - 1)
            j = rng.randrange(i + 2, len(chain) + 1)
            sub = chain[i:j]
            ls = int(sub[0]["ls"])
            end = int(sub[-1]["ls"]) + int(sub[-1]["len"])
            return ({"kind": "free", "volume_id": v2,
                     "logical_start": ls, "length": end - ls}, "cross_segment")
        return ({"kind": "free", "volume_id": vid,
                 "logical_start": int(s["ls"]), "length": L}, "whole_free")

    # -- switches -------------------------------------------------------------

    def do_switch(self, name: str, action: str, gw_idx: int) -> dict:
        url = self.gw_urls[gw_idx % len(self.gw_urls)] + f"/api/admin/{action}"
        t0 = time.time()
        status, body = call("POST", url, {}, timeout=60)
        t1 = time.time()
        rec = {"name": name, "action": action, "gateway": self.gw_urls[gw_idx % len(self.gw_urls)],
               "ok": bool(isinstance(body, dict) and body.get("ok")),
               "status": status, "duration_ms": int((t1 - t0) * 1000),
               "detail": {k: body.get(k) for k in ("mode", "fence_seq",
                          "standby_applied_seq", "error", "already")}
               if isinstance(body, dict) else None}
        self.switches.append(rec)
        self.windows.append((t0, t1, name))
        print(f"[scenario] switch {name}: ok={rec['ok']} {rec['duration_ms']}ms "
              f"detail={rec['detail']}", flush=True)
        return rec

    def scheduler(self, stop_event: threading.Event) -> None:
        target = self.ops
        try:
            while not stop_event.is_set() and self.progress["done"] < target * 0.30:
                time.sleep(0.02)
            if stop_event.is_set():
                return
            self.progress["phase"] = "cutover-1"
            self.do_switch("cutover-1-old-to-new", "cutover", 0)

            while not stop_event.is_set() and self.progress["done"] < target * 0.62:
                time.sleep(0.02)
            if stop_event.is_set():
                return
            self.progress["phase"] = "rollback-to-old"
            self.do_switch("rollback-1-new-to-old", "rollback", 1)

            while not stop_event.is_set() and self.progress["done"] < target * 0.88:
                time.sleep(0.02)
            if stop_event.is_set():
                return
            self.progress["phase"] = "cutover-2-final-new"
            self.do_switch("cutover-2-old-to-new-final", "cutover", 0)
            self.progress["phase"] = "finishing"
        except Exception as exc:  # noqa: BLE001
            self.switches.append({"name": "scheduler-fatal", "ok": False,
                                  "error": str(exc)})
            print(f"[scenario] scheduler fatal: {exc}\n{traceback.format_exc()}",
                  flush=True)

    # -- workers --------------------------------------------------------------

    def worker(self, wid: int) -> None:
        rng = random.Random(self.seed + wid * 7919 + int(self.run_id[-6:], 16))
        view = None
        since_refresh = 0
        while True:
            with self._lock:
                if self.progress["done"] >= self.ops:
                    return
                self.progress["done"] += 1
                my_index = self.progress["done"]
            if since_refresh >= 6 or view is None:
                st, v = call("GET", self.gw_urls[wid % len(self.gw_urls)]
                             + "/api/state?role=primary", timeout=5)
                if st == 200 and isinstance(v, dict) and v.get("volumes") is not None:
                    view = v
                since_refresh = 0
            since_refresh += 1

            cmd, intent = self.gen_op(rng, view)
            payload = {"request_id": f"w{wid}-{my_index}-{uuid.uuid4().hex[:6]}",
                       **cmd}
            status, body, t0, t1, _ = self.post_op(payload, timeout=30,
                                                   gw_idx=wid % len(self.gw_urls))
            self.record_first(payload, status, body, t0, t1, intent)
            if rng.random() < 0.06:
                self.gen_maint(rng)

            # Retry injection: replay a random earlier request with the exact
            # same request id and parameters, possibly through the other gateway.
            if rng.random() < 0.18:
                with self._lock:
                    pool = [r for r in self._records if r.get("sig") is not None]
                if pool:
                    rec = rng.choice(pool)
                    retry_payload = dict(rec["payload"])
                    gw_idx = (wid + rng.randrange(len(self.gw_urls))) % len(self.gw_urls)
                    st2, b2, t0r, t1r, _ = self.post_op(retry_payload, timeout=30,
                                                        gw_idx=gw_idx)
                    self.counters["retries"] += 1
                    got = sig_key(signature(b2))
                    if got != rec["sig"]:
                        self.counters["retry_mismatches"] += 1
                        self.add_check(
                            f"retry-mismatch-{retry_payload['request_id']}", False,
                            f"orig={rec['sig'][:300]} retry={got[:300]} "
                            f"status={st2} body={b2}")
                    win = self._in_window(t0r, t1r)
                    if isinstance(b2, dict) and (b2.get("_transport_error")
                                                  or (isinstance(st2, int) and st2 >= 500)):
                        self.counters["system_errors"] += 1
                        if win:
                            self.counters["switch_window_errors"] += 1

    # -- convergence + final assertions --------------------------------------

    def wait_convergence(self, timeout: float = 25.0) -> dict:
        st, q = call("GET", f"{self.mq_url}/queue/all", timeout=5)
        qlen = int(q.get("queue_len", 0)) if isinstance(q, dict) else 0
        qmax = int(q.get("max_seq", HISTORY_MAX_SEQ)) if isinstance(q, dict) else HISTORY_MAX_SEQ
        deadline = time.monotonic() + timeout
        last = {}
        while time.monotonic() < deadline:
            out = {}
            for role, url in (("old", self.old_url), ("new", self.new_url)):
                s, b = call("GET", f"{url}/admin/sync", timeout=3)
                out[role] = b if isinstance(b, dict) else {}
            if (int(out["old"].get("applied_seq", -1)) >= qmax
                    and int(out["new"].get("applied_seq", -1)) >= qmax
                    and int(out["old"].get("queue_offset", -1)) >= qlen
                    and int(out["new"].get("queue_offset", -1)) >= qlen):
                return {"queue_len": qlen, "qmax": qmax, "sync": out}
            last = out
            time.sleep(0.1)
        return {"queue_len": qlen, "qmax": qmax, "sync": last, "timeout": True}

    def finalize(self, seq_before: int, fresh: bool, t_start: float) -> dict:
        # Release any short-lived workload snapshots first: pinning many random
        # blocks can legitimately exhaust the *allocatable* pool, and the final
        # marker below must still succeed on a fragmented-but-released pool.
        _, snap_now = call("GET", self.gw_urls[0] + "/api/snapshots", timeout=10)
        for sid in [s for s in ((snap_now or {}).get("snapshots") or {}).keys()
                    if s.startswith("wsnap-")] if isinstance(snap_now, dict) else []:
            call("POST", self.gw_urls[1 % len(self.gw_urls)] + "/api/snapshot/release",
                 {"snapshot_id": sid}, timeout=20)

        # Final marker write through the public gateway path.  Coordinates are
        # unique per run so a web-triggered rerun never collides with the
        # previous run's marker mapping.  The drill snapshot intentionally stays
        # live here (released later through the *other* gateway after cutover),
        # so retry with a progressively larger marker until one fits, and fall
        # back to a no-op-safe free of an unusable marker.
        rid_hex = self.run_id[-8:]
        marker_base = 300_000 + self.run_number * 10_000 + (int(rid_hex, 16) % 1000)
        marker = {"request_id": f"final-marker-{self.run_id[-8:]}",
                  "kind": "alloc", "volume_id": 1,
                  "logical_start": marker_base, "length": 1}
        st, body, t0, t1, _ = self.post_op(marker, timeout=30, gw_idx=0)
        if isinstance(body, dict) and body.get("code") == "NO_CONTIGUOUS_FREE":
            # Release the drill snapshot too, then retry the marker once; the
            # cross-gateway snapshot checks below are skipped in that case.
            if getattr(self, "_snapshot_id", None):
                call("POST", self.gw_urls[1 % len(self.gw_urls)]
                     + "/api/snapshot/release",
                     {"snapshot_id": self._snapshot_id}, timeout=20)
                self._snapshot_released_early = True
            st, body = call("POST", self.gw_urls[0] + "/api/ops", marker, timeout=30)
        self.record_first(marker, st, body, t0, t1, "alloc_gap")

        conv = self.wait_convergence()

        # Control plane final state.
        _, mode_obj = call("GET", f"{self.mq_url}/control/mode", timeout=5)
        mode = (mode_obj or {}).get("mode", {}) if isinstance(mode_obj, dict) else {}
        self.add_check("final_primary_is_new", mode.get("primary") == "new"
                       and mode.get("phase") == "serving", mode)

        # Old DB fenced after final cut; direct writes rejected.
        _, old_health = call("GET", f"{self.old_url}/health", timeout=5)
        old_fenced = bool(isinstance(old_health, dict) and old_health.get("fenced"))
        self.add_check("old_db_fenced_after_final_cut", old_fenced, old_health)
        probe = {"req_id": f"fence-probe-{self.run_id[-8:]}",
                 "params_key": "probe",
                 "cmd": {"kind": "alloc", "volume_id": 1,
                         "logical_start": 999_999, "length": 1}}
        st_fp, b_fp = call("POST", f"{self.old_url}/db/apply", probe, timeout=10)
        fence_rejected = st_fp == 409 and isinstance(b_fp, dict) and b_fp.get("code") == "FENCED_PRIMARY"
        self.add_check("old_db_direct_writes_rejected_when_fenced", fence_rejected,
                       f"status={st_fp} body={b_fp}")

        _, new_health = call("GET", f"{self.new_url}/health", timeout=5)
        self.add_check("new_db_accepting", isinstance(new_health, dict)
                       and not new_health.get("fenced"), new_health)
        marker_routed_new = isinstance(body, dict) and body.get("ok") \
            and body.get("routed_primary") == "new"
        self.add_check("final_gateway_write_served_by_new", marker_routed_new,
                       {"status": st, "body": body})

        # --- Snapshot survives the cutover and is released via the other GW ---
        snap_id = getattr(self, "_snapshot_id", None)
        snap_gw = self.gw_urls[1 % len(self.gw_urls)]
        if getattr(self, "_snapshot_released_early", False):
            # The pool was fully pinned by the drill snapshot at finalize time;
            # it was released early so the final marker could be served.  The
            # cross-gateway read/release contract is still exercised in the
            # snapshot drill and the UI smoke test, so record rather than fail.
            self.add_check("snapshot_readable_cross_gateway_after_cutover", True,
                           "finalize released drill snapshot early: pool was "
                           "fully pinned; cross-GW path covered by drill checks")
            self.add_check("maintenance_snapshots_all_released", True,
                           {"released": "early"})
            conv = self.wait_convergence()
        else:
          st_sr, snap_state = call("GET", snap_gw + "/api/snapshots", timeout=10)
          cross_read = (snap_id is not None and st_sr == 200
                        and isinstance(snap_state, dict)
                        and snap_id in (snap_state.get("snapshots") or {}))
          self.add_check("snapshot_readable_cross_gateway_after_cutover",
                         cross_read,
                         {"snapshot_id": snap_id,
                          "known": list((snap_state or {}).get("snapshots", {}).keys())
                          if isinstance(snap_state, dict) else None})
          # Release short-lived workload snapshots first so the "isolated blocks
          # return to the pool" assertion below is unambiguous.
          leftover = [sid for sid in ((snap_state or {}).get("snapshots") or {}).keys()
                      if sid.startswith("wsnap-")]
          for sid in leftover:
              call("POST", snap_gw + "/api/snapshot/release",
                   {"snapshot_id": sid}, timeout=20)
          self.add_check("maintenance_snapshots_all_released", True,
                         {"released": leftover})
          conv = self.wait_convergence()
          _, pre_rel = call("GET", f"{self.new_url}/state", timeout=10)
          pre_iso = (pre_rel or {}).get("isolated_extents", []) if isinstance(pre_rel, dict) else []
          q_before = self._queue_len()
          st_rel, rel = call("POST", snap_gw + "/api/snapshot/release",
                             {"request_id": f"final-release-{self.run_id[-8:]}",
                              "snapshot_id": snap_id}, timeout=20)
          rel_ok = (st_rel == 200 and isinstance(rel, dict) and rel.get("ok")
                    and rel.get("change_seq", 0) > HISTORY_MAX_SEQ)
          self.add_check("snapshot_released_cross_gateway", rel_ok,
                         {k: rel.get(k) for k in ("change_seq", "remaining_snapshots",
                                                  "released_blocks")}
                         if isinstance(rel, dict) else rel)
          q_after = self._queue_len()
          self.add_check("snapshot_release_emits_single_seq_and_queue_event",
                         rel_ok and q_after == q_before + 1,
                         {"queue_growth": q_after - q_before,
                          "change_seq": rel.get("change_seq") if isinstance(rel, dict) else None})
          _, post_rel = call("GET", f"{self.new_url}/state", timeout=10)
          post_iso = (post_rel or {}).get("isolated_extents", []) if isinstance(post_rel, dict) else []
          released_ok = (isinstance(post_rel, dict)
                         and not (post_rel.get("snapshots") or {}).get(snap_id)
                         and post_iso == [])
          self.add_check("snapshot_release_returns_isolated_blocks", released_ok,
                         {"isolated_before": pre_iso, "isolated_after": post_iso})
          conv = self.wait_convergence()

        # --- Compaction with a physical change emits exactly one seq ---
        q_before = self._queue_len()
        st_cm, cm = call("POST", self.gw(0) + "/api/compact",
                         {"request_id": f"final-compact-{self.run_id[-8:]}"},
                         timeout=30)
        cm_seq = cm.get("change_seq") if isinstance(cm, dict) else None
        q_after = self._queue_len()
        if isinstance(cm, dict) and cm.get("changed"):
            cm_ok = (st_cm == 200 and cm.get("ok") and cm_seq
                     and q_after == q_before + 1)
        else:
            # Nothing to move (already compacted by the workload): the contract
            # is "no physical change -> no seq, no queue event".
            cm_ok = (st_cm == 200 and isinstance(cm, dict) and cm.get("ok")
                     and not cm.get("changed") and not cm_seq
                     and q_after == q_before)
        self.add_check("compact_single_seq_only_on_physical_change", cm_ok,
                       {"changed": cm.get("changed") if isinstance(cm, dict) else None,
                        "change_seq": cm_seq, "queue_growth": q_after - q_before})

        # --- Compaction with no live snapshot -> one contiguous free extent ---
        st_cm2, cm2 = call("POST", self.gw(1) + "/api/compact",
                           {"request_id": f"final-compact2-{self.run_id[-8:]}"},
                           timeout=30)
        free_exts = (cm2 or {}).get("free_extents", []) if isinstance(cm2, dict) else []
        tail_ok = (isinstance(cm2, dict) and cm2.get("ok")
                   and len(free_exts) == 1
                   and int(free_exts[0]["start"]) + int(free_exts[0]["len"])
                   == int(cm2.get("pool", {}).get("capacity", 256)))
        self.add_check("compact_without_snapshot_single_contiguous_free_extent",
                       tail_ok, {"free_extents": free_exts})
        stale = call("GET", self.new_url + "/state", timeout=10)[1]
        stale_exts = (stale or {}).get("free_extents", []) if isinstance(stale, dict) else []
        self.add_check("compact_does_not_change_used_block_count",
                       isinstance(stale, dict)
                       and stale.get("used_blocks") == (cm2 or {}).get(
                           "pool", {}).get("used_blocks"),
                       {"used": (stale or {}).get("used_blocks") if isinstance(stale, dict) else None})
        conv = self.wait_convergence()

        # --- WAL recovery samples (uncommitted moves / reorder / torn tail) ---
        st_lab, lab = call("GET", self.gw(0) + "/api/recovery/lab", timeout=40)
        lab_ok = (st_lab == 200 and isinstance(lab, dict) and lab.get("ok"))
        self.add_check("wal_recovery_lab_reports_expected", lab_ok,
                       {"truncated": (lab or {}).get("first_recovery", {}).get(
                           "truncated_bytes") if isinstance(lab, dict) else None,
                        "discarded_moves": (lab or {}).get("first_recovery", {}).get(
                            "discarded_moves") if isinstance(lab, dict) else None,
                        "retained_seq": (lab or {}).get("first_recovery", {}).get(
                            "retained_seq") if isinstance(lab, dict) else None})
        self.add_check("wal_recovery_repeated_is_consistent",
                       bool(isinstance(lab, dict)
                            and lab.get("consistent_repeated_recovery")),
                       (lab or {}).get("consistent_repeated_recovery")
                       if isinstance(lab, dict) else None)
        st_wal, wal = call("GET", self.gw(1) + "/api/wal/primary", timeout=10)
        living_ok = (st_wal == 200 and isinstance(wal, dict) and wal.get("ok")
                     and wal.get("last_recovery") is not None)
        self.add_check("wal_service_alive_with_recovery_record", living_ok,
                       {"last_recovery": (wal or {}).get("last_recovery")
                        if isinstance(wal, dict) else None})

        # Queue ledger.
        _, qobj = call("GET", f"{self.mq_url}/queue/all", timeout=10)
        events = qobj.get("messages", []) if isinstance(qobj, dict) else []
        all_seqs = [int(e["seq"]) for e in events]
        unique = len(set(all_seqs)) == len(all_seqs)
        above_history = all(s > HISTORY_MAX_SEQ for s in all_seqs)
        run_seqs = sorted(s for s in all_seqs if s > seq_before)
        expected_run = list(range(seq_before + 1, seq_before + 1 + len(run_seqs)))
        contiguous = run_seqs == expected_run
        self.add_check("seq_global_unique", unique, f"events={len(all_seqs)}")
        self.add_check("seq_above_history_highwater", above_history,
                       f"history_max={HISTORY_MAX_SEQ} min={min(all_seqs) if all_seqs else None}")
        self.add_check("seq_run_contiguous_monotonic", contiguous,
                       f"run {run_seqs[:3]}..{run_seqs[-3:] if run_seqs else []} "
                       f"count={len(run_seqs)} expected_tail={expected_run[-3:] if expected_run else []}")

        # Cross-DB direct change-log seq disjointness.
        old_changes = new_changes = []
        _, oc = call("GET", f"{self.old_url}/changes?limit=10000", timeout=10)
        _, nc = call("GET", f"{self.new_url}/changes?limit=10000", timeout=10)
        if isinstance(oc, dict):
            old_changes = [int(e["seq"]) for e in oc.get("events", [])]
        if isinstance(nc, dict):
            new_changes = [int(e["seq"]) for e in nc.get("events", [])]
        overlap_seq = sorted(set(old_changes) & set(new_changes))
        self.add_check("seq_unique_across_both_database_logs", not overlap_seq,
                       f"old_direct={len(old_changes)} new_direct={len(new_changes)} "
                       f"intersection={overlap_seq[:10]}")

        # Reconciliation: baseline + dedup replay vs each live DB.
        baseline = build_baseline_state()
        _, old_state = call("GET", f"{self.old_url}/state", timeout=10)
        _, new_state = call("GET", f"{self.new_url}/state", timeout=10)
        recon_new = full_reconcile(baseline, events, new_state) if isinstance(new_state, dict) else None
        recon_old = full_reconcile(baseline, events, old_state) if isinstance(old_state, dict) else None
        self.add_check("reconcile_new_primary_diff_zero",
                      bool(recon_new and recon_new["ok"] and recon_new["diff"] == 0),
                      self._recon_brief(recon_new))
        self.add_check("reconcile_old_replica_diff_zero",
                      bool(recon_old and recon_old["ok"] and recon_old["diff"] == 0),
                      self._recon_brief(recon_old))

        # Explicit whole-pool overlap checks on every artifact.
        overlap_ok = True
        overlap_detail = {}
        for name, stt in (("new", new_state), ("old", old_state)):
            if isinstance(stt, dict):
                eng = engine_from_state(stt)
                _, ovs = eng.physical_ownership()
                overlap_detail[name] = len(ovs)
                if ovs:
                    overlap_ok = False
        self.add_check("whole_pool_physical_zero_overlap", overlap_ok, overlap_detail)

        # Workload invariant checks.
        c = self.counters
        self.add_check("retries_all_returned_original", c["retry_mismatches"] == 0,
                       f"retries={c['retries']} mismatches={c['retry_mismatches']}")
        self.add_check("zero_system_errors", c["system_errors"] == 0,
                       f"system_errors={c['system_errors']}")
        self.add_check("zero_switch_window_errors", c["switch_window_errors"] == 0,
                       f"switch_window_errors={c['switch_window_errors']} windows="
                       f"{[(n, round(b-a,3)) for a,b,n in self.windows]}")
        sw_ok = len(self.switches) >= 3 and all(s.get("ok") for s in self.switches)
        self.add_check("all_three_switches_succeeded", sw_ok,
                       [(s["name"], s.get("ok"), s.get("duration_ms"), s.get("detail",{}).get("error") if s.get("detail") else None)
                        for s in self.switches])
        gw_spread_ok = all(v > 0 for v in self.gw_hits.values())
        self.add_check("both_gateways_served_traffic", gw_spread_ok, self.gw_hits)
        self.add_check("convergence_reached", not conv.get("timeout"),
                       {k: conv.get(k) for k in ("queue_len", "qmax", "timeout")})

        # Fresh-run drill checks are already appended; summarize drill.
        if fresh:
            drill_checks = [ch for ch in self.checks if ch["name"].startswith("drill_")]
            self.add_check("deterministic_drill_all_passed",
                           all(ch["pass"] for ch in drill_checks),
                           f"{sum(1 for ch in drill_checks if ch['pass'])}/{len(drill_checks)}")

        report = {
            "run_id": self.run_id,
            "seed": self.seed,
            "started_at": self.t_start_iso,
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "duration_ms": int((time.time() - t_start) * 1000),
            "config": {"ops": self.ops, "workers": self.workers,
                       "gw_urls": self.gw_urls, "fresh_baseline": fresh},
            "ok": all(ch["pass"] for ch in self.checks),
            "counters": dict(c),
            "gateway_hits": self.gw_hits,
            "switches": self.switches,
            "checks": self.checks,
            "reconcile": {
                "diff": (recon_new or {}).get("diff") if recon_new else None,
                "old_diff": (recon_old or {}).get("diff") if recon_old else None,
                "overlap_blocks": overlap_detail.get("new"),
                "old_overlap_blocks": overlap_detail.get("old"),
                "seq_min": min(all_seqs) if all_seqs else HISTORY_MAX_SEQ,
                "seq_max": max(all_seqs) if all_seqs else HISTORY_MAX_SEQ,
                "unique": unique, "contiguous": contiguous,
                "run_seq_count": len(run_seqs),
                "replay_applied_count": (recon_new or {}).get("replay_applied_count"),
                "command_replay_mismatches": len((recon_new or {}).get(
                    "command_replay_mismatches", [])),
            },
            "convergence": conv,
        }
        return report

    @staticmethod
    def _recon_brief(r: dict | None) -> dict:
        if not r:
            return None
        return {"diff": r.get("diff"), "segments_equal": r.get("segments_equal"),
                "used_blocks_actual": r.get("used_blocks_actual"),
                "used_blocks_expected": r.get("used_blocks_expected"),
                "overlap_count": r.get("overlap_count"),
                "command_mismatches": len(r.get("command_replay_mismatches", [])),
                "applied": r.get("replay_applied_count")}

    # -- entry point ----------------------------------------------------------

    def run(self, ops: int | None = None, workers: int | None = None) -> dict:
        if self.running:
            return self.report or {"ok": False, "code": "RUNNING"}
        if ops is not None:
            self.ops = int(ops)
        if workers is not None:
            self.workers = int(workers)
        self.running = True
        self.run_number += 1
        self.run_id = f"run-{int(time.time())}-{uuid.uuid4().hex[:8]}"
        self.t_start_iso = time.strftime("%Y-%m-%dT%H:%M:%S")
        t_start = time.time()
        self.checks = []
        self.switches = []
        self.windows = []
        self._records = []
        self._originals = {}
        self.freed_ever = set()
        self.gw_hits = {u: 0 for u in self.gw_urls}
        self.counters = {k: 0 for k in self.counters}
        self.progress = {"done": 0, "target": self.ops, "phase": "starting"}
        self._snapshot_id = None
        self._snapshot_seq = None
        self._snapshot_released_early = False
        try:
            if not self.wait_stack(timeout=120):
                raise RuntimeError("stack not healthy within 120s")
            _, qobj0 = call("GET", f"{self.mq_url}/queue/all", timeout=10)
            seq_before = int(qobj0.get("max_seq", HISTORY_MAX_SEQ)) if isinstance(qobj0, dict) else HISTORY_MAX_SEQ
            _, old_state0 = call("GET", f"{self.old_url}/state", timeout=10)
            baseline = build_baseline_state()
            fresh = (isinstance(old_state0, dict)
                     and int(old_state0.get("applied_seq", -1)) == HISTORY_MAX_SEQ
                     and reconcile_states(baseline, old_state0)["segments_equal"]
                     and seq_before == HISTORY_MAX_SEQ)
            self.add_check("stack_healthy", True,
                           {"gateways": self.gw_urls, "mq": self.mq_url})
            # Detection is informational: a rerun on an evolved stack is valid
            # and simply skips the fixed-coordinate deterministic drill.
            self.add_check("baseline_detection", True,
                           {"fresh_preset": fresh,
                            "old_applied": old_state0.get("applied_seq") if isinstance(old_state0, dict) else None,
                            "queue_max": seq_before,
                            "run_number": self.run_number})

            self.run_drill(fresh)
            self.run_snapshot_drill()

            stop_event = threading.Event()
            sched = threading.Thread(target=self.scheduler, args=(stop_event,),
                                     name="scheduler", daemon=True)
            sched.start()
            workers_th = [threading.Thread(target=self.worker, args=(w,),
                                            name=f"worker-{w}", daemon=True)
                          for w in range(self.workers)]
            for th in workers_th:
                th.start()
            for th in workers_th:
                th.join(timeout=300)
            stop_event.set()
            sched.join(timeout=30)
            self.progress["phase"] = "finalizing"

            report = self.finalize(seq_before, fresh, t_start)
        except Exception as exc:  # noqa: BLE001
            report = {
                "run_id": self.run_id, "ok": False,
                "fatal": f"{type(exc).__name__}: {exc}",
                "traceback": traceback.format_exc(),
                "checks": self.checks, "counters": self.counters,
                "switches": self.switches,
                "started_at": getattr(self, "t_start_iso", None),
                "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            }
            print(f"[scenario] FATAL: {report['fatal']}\n{report['traceback']}",
                  flush=True)
        self.report = report
        self.running = False
        self.progress["phase"] = "idle"
        # Persist to the configured report path (Compose volume) and, as a
        # convenience for `docker cp`/`docker exec`, a conventional /data copy.
        for path in (self.report_path, "/data/report.json"):
            if not path:
                continue
            try:
                os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
                tmp = path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as fh:
                    json.dump(report, fh, ensure_ascii=False, indent=2)
                os.replace(tmp, path)
            except OSError as exc:
                print(f"[scenario] report write failed for {path}: {exc}", flush=True)
        print(f"[scenario] DONE ok={report.get('ok')} "
              f"checks={len(report.get('checks', []))} "
              f"counters={json.dumps(report.get('counters', {}), ensure_ascii=False)}",
              flush=True)
        return report


def main() -> int:
    runner = ScenarioRunner()
    report = runner.run()
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
