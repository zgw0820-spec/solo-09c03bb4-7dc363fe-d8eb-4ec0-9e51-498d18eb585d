"""Deterministic thin-provisioning segment engine.

This module is the single source of truth for the mapping semantics used by
the database services (authoritative writes), the queue replay / reconciliation
and the local self-tests.  It uses only the Python standard library.

Mapping model
-------------
* The pool has ``capacity`` physical blocks numbered ``0..capacity-1``.
* A volume owns a sorted list of merged segments
  ``{"ls": logical start, "len": count, "ps": physical start}``.
* A segment maps logical blocks ``[ls, ls+len)`` 1:1 and linearly to physical
  blocks ``[ps, ps+len)``.
* Allocation requires the whole logical range to be unoccupied in that volume
  and a single contiguous free physical extent of at least ``length`` blocks;
  first-fit places the segment at the start of the lowest fitting extent.
* After allocation (and after reclamation) segments that are adjacent BOTH in
  logical and physical space are merged automatically.
* Reclamation must be fully contained in the mapped logical union; it may span
  several segments and may punch a middle hole, splitting segments.  Freed
  physical blocks are returned to the free pool immediately.
"""

from __future__ import annotations

import copy
from typing import Any, Iterable

from .config import POOL_CAPACITY, build_baseline_state


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def seg_tuple(s: dict) -> tuple[int, int, int]:
    return (int(s["ls"]), int(s["len"]), int(s["ps"]))


def intervals_overlap(a0: int, a1: int, b0: int, b1: int) -> bool:
    """Half-open intervals overlap."""
    return max(a0, b0) < min(a1, b1)


def ranges_of_blocks(blocks: Iterable[int]) -> list[dict[str, int]]:
    """Collapse a block set into sorted half-open ``{start, len}`` extents."""
    ordered = sorted({int(b) for b in blocks})
    out: list[dict[str, int]] = []
    for b in ordered:
        if out and out[-1]["start"] + out[-1]["len"] == b:
            out[-1]["len"] += 1
        else:
            out.append({"start": b, "len": 1})
    return out


def first_fit_start(used: set[int], length: int, capacity: int) -> int | None:
    """Lowest physical start of a free run of ``length`` blocks."""
    if length <= 0 or length > capacity:
        return None
    run_start: int | None = None
    run_len = 0
    for b in range(capacity):
        if b in used:
            run_start = None
            run_len = 0
            continue
        if run_start is None:
            run_start = b
        run_len += 1
        if run_len >= length:
            return run_start
    return None


def reject(code: str, message: str, **extra: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"ok": False, "code": code, "message": message}
    out.update(extra)
    return out


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------

class StorageEngine:
    """In-memory mutable mapping state with a re-entrant lock friendly API."""

    def __init__(self, capacity: int = POOL_CAPACITY,
                 volumes: dict[int, list[dict]] | None = None,
                 snapshots: dict[str, dict] | None = None):
        self.capacity = int(capacity)
        self.volumes: dict[int, list[dict[str, int]]] = {}
        if volumes:
            for vid, segs in volumes.items():
                self.volumes[int(vid)] = sorted(
                    (dict(s) for s in segs), key=lambda s: (s["ls"], s["ps"])
                )
        self.snapshots: dict[str, dict[str, Any]] = {}
        if snapshots:
            for sid, snap in snapshots.items():
                self.add_snapshot(snap, snapshot_id=str(sid))

    # -- snapshots / queries -------------------------------------------------

    def snapshot(self) -> dict[str, Any]:
        return {
            "capacity": self.capacity,
            "volumes": {
                str(vid): [dict(s) for s in segs]
                for vid, segs in sorted(self.volumes.items())
            },
            "snapshots": {
                sid: self.snapshot_view(sid)
                for sid in sorted(self.snapshots)
            },
        }

    def volume_snapshot(self, vid: int) -> list[dict[str, int]]:
        return [dict(s) for s in self.volumes.get(int(vid), [])]

    # -- snapshot isolation --------------------------------------------------

    def add_snapshot(self, snap: dict[str, Any],
                     snapshot_id: str | None = None) -> dict[str, Any]:
        """Register (or replay) a frozen copy of every volume's segments."""
        sid = str(snapshot_id or snap.get("id") or "")
        if not sid:
            raise ValueError("snapshot id is required")
        vols: dict[str, list[dict[str, int]]] = {}
        for vid, segs in (snap.get("volumes") or {}).items():
            vols[str(int(vid))] = [
                {"ls": int(s["ls"]), "len": int(s["len"]), "ps": int(s["ps"])}
                for s in segs
            ]
        record = {
            "id": sid,
            "created_seq": int(snap.get("created_seq", 0)),
            "created_at": snap.get("created_at"),
            "volumes": vols,
        }
        self.snapshots[sid] = record
        return self.snapshot_view(sid)

    def create_snapshot(self, snapshot_id: str, created_seq: int,
                        created_at: float | None = None) -> dict[str, Any]:
        """Freeze the current change number and per-volume segment mapping."""
        snap = {
            "id": snapshot_id,
            "created_seq": int(created_seq),
            "created_at": created_at,
            "volumes": {
                str(vid): [dict(s) for s in segs]
                for vid, segs in sorted(self.volumes.items())
            },
        }
        return self.add_snapshot(snap, snapshot_id=snapshot_id)

    def release_snapshot(self, snapshot_id: str) -> dict[str, Any] | None:
        return self.snapshots.pop(str(snapshot_id), None)

    def pinned_blocks(self) -> set[int]:
        """Physical blocks still frozen by at least one live snapshot."""
        out: set[int] = set()
        for snap in self.snapshots.values():
            for segs in snap.get("volumes", {}).values():
                for s in segs:
                    out.update(range(int(s["ps"]), int(s["ps"]) + int(s["len"])))
        return out

    def isolated_extents(self) -> list[dict[str, int]]:
        """Frozen blocks that are currently *free* (not mapped by any volume)."""
        return ranges_of_blocks(self.pinned_blocks() - self.used_blocks())

    def snapshot_view(self, sid: str) -> dict[str, Any]:
        snap = self.snapshots[sid]
        pinned = set()
        for segs in snap.get("volumes", {}).values():
            for s in segs:
                pinned.update(range(int(s["ps"]), int(s["ps"]) + int(s["len"])))
        used = self.used_blocks()
        return {
            "id": snap["id"],
            "created_seq": snap["created_seq"],
            "created_at": snap.get("created_at"),
            "segments": sum(len(v) for v in snap.get("volumes", {}).values()),
            "blocks": len(pinned),
            "isolated_blocks": len(pinned - used),
            "isolated_extents": ranges_of_blocks(pinned - used),
            "volumes": {
                str(vid): [dict(s) for s in segs]
                for vid, segs in sorted(snap.get("volumes", {}).items())
            },
        }

    def snapshot_views(self) -> list[dict[str, Any]]:
        return [self.snapshot_view(sid) for sid in
                sorted(self.snapshots, key=lambda s: (self.snapshots[s]["created_seq"], s))]

    def physical_ownership(self) -> tuple[dict[int, int], list[dict]]:
        """Return block -> volume owner and any overlap collisions."""
        owner: dict[int, int] = {}
        overlaps: list[dict] = []
        for vid, segs in self.volumes.items():
            for s in segs:
                for b in range(int(s["ps"]), int(s["ps"]) + int(s["len"])):
                    if b in owner:
                        overlaps.append({
                            "block": b,
                            "owner_a": owner[b],
                            "owner_b": vid,
                            "segment_a": None,
                            "segment_b": seg_tuple(s),
                        })
                    else:
                        owner[b] = vid
        return owner, overlaps

    def used_blocks(self) -> set[int]:
        owner, _ = self.physical_ownership()
        return set(owner)

    def free_extents(self) -> list[dict[str, int]]:
        """Allocatable free runs: unused blocks that no snapshot still pins."""
        blocked = self.used_blocks() | self.pinned_blocks()
        extents: list[dict[str, int]] = []
        i = 0
        while i < self.capacity:
            if i in blocked:
                i += 1
                continue
            j = i
            while j < self.capacity and j not in blocked:
                j += 1
            extents.append({"start": i, "len": j - i})
            i = j
        return extents

    def pool_summary(self) -> dict[str, Any]:
        owner, overlaps = self.physical_ownership()
        extents = self.free_extents()
        isolated = self.isolated_extents()
        pinned = self.pinned_blocks()
        return {
            "capacity": self.capacity,
            "used_blocks": len(owner),
            "free_blocks": self.capacity - len(owner),
            "free_extents": extents,
            "allocatable_free_blocks": sum(e["len"] for e in extents),
            "isolated_blocks": len(pinned - set(owner)),
            "isolated_extents": isolated,
            "snapshot_count": len(self.snapshots),
            "overlap_count": len(overlaps),
            "overlaps": overlaps[:20],
        }

    def logical_coverage(self, vid: int) -> list[tuple[int, int]]:
        return sorted(
            (int(s["ls"]), int(s["ls"]) + int(s["len"]))
            for s in self.volumes.get(int(vid), [])
        )

    # -- pool compaction -----------------------------------------------------

    def compact(self) -> dict[str, Any]:
        """Consolidate the physical layout without changing logical ranges.

        * segments that contain blocks pinned by a live snapshot stay put;
        * every other segment keeps its ``(ls, len)`` and is relocated
          first-fit so that same-volume logically-adjacent segments also land
          physically adjacent (and therefore merge);
        * with no live snapshot at all, every movable block is packed from
          physical block 0 upward, leaving one contiguous free extent at the
          tail of the pool.
        """
        before = {
            vid: sorted(seg_tuple(s) for s in segs)
            for vid, segs in self.volumes.items()
        }
        pinned = self.pinned_blocks()

        fixed_blocks: set[int] = set()
        fixed_segs: list[tuple[int, dict[str, int]]] = []
        movable: dict[int, list[dict[str, int]]] = {}
        blocked: set[int] = set(pinned)
        for vid, segs in self.volumes.items():
            for s in sorted(segs, key=lambda x: (x["ls"], x["ps"])):
                blocks = set(range(int(s["ps"]), int(s["ps"]) + int(s["len"])))
                if blocks & pinned:
                    fixed_segs.append((vid, dict(s)))
                    fixed_blocks |= blocks
                else:
                    movable.setdefault(vid, []).append(dict(s))
        blocked |= fixed_blocks

        # Group logically-adjacent movable segments so they are placed as one
        # physical run and merge afterwards.
        groups: list[dict[str, Any]] = []
        for vid in sorted(movable):
            arr = sorted(movable[vid], key=lambda s: s["ls"])
            cur: list[dict[str, int]] = []
            for s in arr:
                if cur and cur[-1]["ls"] + cur[-1]["len"] == s["ls"]:
                    cur.append(s)
                else:
                    if cur:
                        groups.append({"volume_id": vid, "segments": cur})
                    cur = [s]
            if cur:
                groups.append({"volume_id": vid, "segments": cur})

        placed: list[dict[str, int]] = []
        moves: list[dict[str, Any]] = []
        for group in groups:
            vid = int(group["volume_id"])
            total = sum(int(s["len"]) for s in group["segments"])
            start = first_fit_start(blocked, total, self.capacity)
            if start is None:  # pragma: no cover - cannot happen by construction
                raise RuntimeError(
                    f"compaction cannot place volume {vid} run of {total} blocks"
                )
            pos = start
            for s in group["segments"]:
                if pos != int(s["ps"]):
                    moves.append({
                        "volume_id": vid,
                        "ls": int(s["ls"]),
                        "len": int(s["len"]),
                        "from_ps": int(s["ps"]),
                        "to_ps": pos,
                    })
                placed.append({"ls": int(s["ls"]), "len": int(s["len"]),
                               "ps": pos})
                blocked |= set(range(pos, pos + int(s["len"])))
                pos += int(s["len"])

        new_volumes: dict[int, list[dict[str, int]]] = {
            vid: [dict(s) for v, s in fixed_segs if v == vid]
            for vid in self.volumes
        }
        idx = 0
        for g in groups:
            vid = int(g["volume_id"])
            for _ in g["segments"]:
                new_volumes.setdefault(vid, []).append(dict(placed[idx]))
                idx += 1
        for vid in list(new_volumes):
            new_volumes[vid] = sorted(new_volumes[vid], key=lambda s: (s["ls"], s["ps"]))

        # A physical move may also unlock a double-adjacency merge, so compare
        # canonical mappings (after the merge pass) to decide "physical change".
        merges: list[dict] = []
        current = {
            vid: sorted(seg_tuple(s) for s in segs)
            for vid, segs in self.volumes.items()
        }
        candidate = {
            vid: sorted(seg_tuple(s) for s in segs)
            for vid, segs in new_volumes.items()
        }
        changed = candidate != current
        if changed:
            self.volumes = new_volumes
            for vid in sorted(self.volumes):
                merges.extend(self._normalize(vid))
            after = {
                vid: sorted(seg_tuple(s) for s in segs)
                for vid, segs in self.volumes.items()
            }
            changed = after != before

        return {
            "ok": True,
            "code": "OK",
            "kind": "compact",
            "changed": changed,
            "moves": moves,
            "move_count": len(moves),
            "fixed_segments": len(fixed_segs),
            "pinned_blocks": len(pinned),
            "merges": merges,
            "merge_count": len(merges),
            "volumes_before": before,
            "volumes_after": {
                str(vid): [dict(s) for s in segs]
                for vid, segs in sorted(self.volumes.items())
            },
            "free_extents": self.free_extents(),
            "pool": self.pool_summary(),
        }

    # -- canonical merge pass ------------------------------------------------

    def _normalize(self, vid: int) -> list[dict]:
        """Merge every chain of segments adjacent in BOTH spaces.

        Returns the list of merge events performed.  The result is canonical:
        no two segments of one volume are adjacent in both dimensions.
        """
        segs = sorted(self.volumes[vid], key=lambda s: (s["ls"], s["ps"]))
        merges: list[dict] = []
        changed = True
        while changed:
            changed = False
            merged_list: list[dict[str, int]] = []
            i = 0
            while i < len(segs):
                cur = dict(segs[i])
                j = i + 1
                while j < len(segs):
                    nxt = segs[j]
                    log_adj = cur["ls"] + cur["len"] == nxt["ls"]
                    phy_adj = cur["ps"] + cur["len"] == nxt["ps"]
                    if log_adj and phy_adj:
                        event = {
                            "volume_id": vid,
                            "left": seg_tuple(cur),
                            "right": seg_tuple(nxt),
                            "into": {
                                "ls": cur["ls"],
                                "len": cur["len"] + nxt["len"],
                                "ps": cur["ps"],
                            },
                        }
                        merges.append(event)
                        cur = {
                            "ls": cur["ls"],
                            "len": cur["len"] + nxt["len"],
                            "ps": cur["ps"],
                        }
                        j += 1
                        changed = True
                    else:
                        break
                merged_list.append(cur)
                i = j
            segs = merged_list
        self.volumes[vid] = segs
        return merges

    # -- command execution ---------------------------------------------------

    def execute(self, cmd: dict[str, Any]) -> dict[str, Any]:
        kind = cmd.get("kind") or cmd.get("action")
        if kind == "compact":
            return self.compact()
        if kind in ("snapshot", "release_snapshot"):
            return reject("UNKNOWN_KIND",
                          "快照命令需通过数据库层 create/release 接口执行")
        try:
            vid = int(cmd["volume_id"])
            ls = int(cmd["logical_start"])
            n = int(cmd["length"])
        except (KeyError, TypeError, ValueError):
            return reject("BAD_COMMAND", "命令缺少合法的 volume_id/logical_start/length")
        if kind == "alloc":
            return self._alloc(vid, ls, n)
        if kind == "free":
            return self._free(vid, ls, n)
        return reject("UNKNOWN_KIND", f"未知操作类型: {kind!r}（应为 alloc/free/compact）")

    def _alloc(self, vid: int, ls: int, n: int) -> dict[str, Any]:
        if vid not in self.volumes:
            return reject("UNKNOWN_VOLUME", f"卷号 {vid} 未预置",
                          available_volumes=sorted(self.volumes))
        if ls < 0:
            return reject("BAD_LOGICAL_START", "逻辑起始块必须非负")
        if n <= 0:
            return reject("BAD_LENGTH", "块数必须为正整数")

        # Logical range must be completely unoccupied in this volume.
        for s in self.volumes[vid]:
            if intervals_overlap(ls, ls + n, s["ls"], s["ls"] + s["len"]):
                return reject(
                    "LOGICAL_OCCUPIED",
                    f"卷 {vid} 逻辑区间 [{ls},{ls + n}) 与已映射区段 "
                    f"[{s['ls']},{s['ls'] + s['len']})->物理[{s['ps']},{s['ps'] + s['len']}) 重叠",
                    conflict_segment=dict(s),
                    requested={"ls": ls, "len": n},
                )

        # Pool needs one contiguous free physical run of length n (first-fit),
        # skipping blocks still isolated by a live snapshot.
        extents = self.free_extents()
        fit = next((e for e in extents if e["len"] >= n), None)
        if fit is None:
            return reject(
                "NO_CONTIGUOUS_FREE",
                f"池内不存在长度 {n} 的连续空闲物理块",
                requested_length=n, free_extents=extents,
                isolated_extents=self.isolated_extents(),
                free_blocks=sum(e["len"] for e in extents),
                snapshot_count=len(self.snapshots),
            )
        ps = int(fit["start"])
        new_seg = {"ls": ls, "len": n, "ps": ps}
        self.volumes[vid].append(new_seg)
        merges = self._normalize(vid)

        return {
            "ok": True,
            "code": "OK",
            "kind": "alloc",
            "volume_id": vid,
            "logical_start": ls,
            "length": n,
            "physical_start": ps,
            "segment": dict(new_seg),
            "merged": merges,
            "merge_count": len(merges),
            "segments_after": self.volume_snapshot(vid),
            "pool": self.pool_summary(),
        }

    def _free(self, vid: int, ls: int, n: int) -> dict[str, Any]:
        if vid not in self.volumes:
            return reject("UNKNOWN_VOLUME", f"卷号 {vid} 未预置",
                          available_volumes=sorted(self.volumes))
        if ls < 0:
            return reject("BAD_LOGICAL_START", "逻辑起始块必须非负")
        if n <= 0:
            return reject("BAD_LENGTH", "块数必须为正整数")

        target_a, target_b = ls, ls + n
        segs = self.volumes[vid]

        overlaps: list[tuple[dict, int, int]] = []
        for s in segs:
            a = max(ls, s["ls"])
            b = min(ls + n, s["ls"] + s["len"])
            if a < b:
                overlaps.append((dict(s), a, b))

        if not overlaps:
            return reject(
                "NOT_FULLY_MAPPED",
                f"回收区间 [{ls},{ls + n}) 不在卷 {vid} 的任何已映射范围内",
                requested={"ls": ls, "len": n},
                logical_coverage=self.logical_coverage(vid),
            )

        # The whole requested interval must be covered by mapped segments.
        ivs = sorted((a, b) for _, a, b in overlaps)
        cur_a, cur_b = ivs[0]
        if cur_a != target_a:
            return reject("NOT_FULLY_MAPPED",
                          f"回收区间起点 {ls} 处存在未映射空洞",
                          requested={"ls": ls, "len": n},
                          logical_coverage=self.logical_coverage(vid))
        for a, b in ivs[1:]:
            if a > cur_b:
                return reject("NOT_FULLY_MAPPED",
                              f"回收区间 [{ls},{ls + n}) 内部存在未映射空洞 "
                              f"（缺口 [{cur_b},{a})）",
                              requested={"ls": ls, "len": n},
                              logical_coverage=self.logical_coverage(vid))
            cur_b = max(cur_b, b)
        if cur_b != target_b:
            return reject("NOT_FULLY_MAPPED",
                          f"回收区间终点 {ls + n} 超出已映射范围",
                          requested={"ls": ls, "len": n},
                          logical_coverage=self.logical_coverage(vid))

        new_segs: list[dict[str, int]] = []
        freed_physical: list[dict] = []
        split_events: list[dict] = []
        removed: list[dict] = []

        for s, a, b in sorted(overlaps, key=lambda x: x[1]):
            orig = dict(s)
            removed.append(orig)
            left_len = a - s["ls"]
            right_len = (s["ls"] + s["len"]) - b
            freed_ps = s["ps"] + (a - s["ls"])
            freed_len = b - a
            freed_physical.append({
                "ps": freed_ps,
                "len": freed_len,
                "logical": {"ls": a, "len": freed_len},
                "volume_id": vid,
            })
            pieces: list[dict[str, int]] = []
            if left_len > 0:
                left = {"ls": s["ls"], "len": left_len, "ps": s["ps"]}
                new_segs.append(left)
                pieces.append(left)
            if right_len > 0:
                right = {
                    "ls": b,
                    "len": right_len,
                    "ps": s["ps"] + (b - s["ls"]),
                }
                new_segs.append(right)
                pieces.append(right)
            if left_len > 0 and right_len > 0:
                split_events.append({
                    "type": "middle_hole_split",
                    "original": seg_tuple(orig),
                    "hole_logical": {"ls": a, "len": freed_len},
                    "retained": [seg_tuple(p) for p in pieces],
                })
            elif left_len > 0 or right_len > 0:
                split_events.append({
                    "type": "edge_trim",
                    "original": seg_tuple(orig),
                    "retained": [seg_tuple(p) for p in pieces],
                })

        # Keep untouched segments too.
        overlap_ids = {id(s) for s, _, _ in overlaps}
        # NOTE: overlaps stores copies; match by tuple instead.
        overlap_tuples = {seg_tuple(s) for s, _, _ in overlaps}
        for s in segs:
            if seg_tuple(s) not in overlap_tuples:
                new_segs.append(dict(s))

        self.volumes[vid] = sorted(new_segs, key=lambda s: (s["ls"], s["ps"]))
        merges = self._normalize(vid)

        return {
            "ok": True,
            "code": "OK",
            "kind": "free",
            "volume_id": vid,
            "logical_start": ls,
            "length": n,
            "overlapped_segments": len(overlaps),
            "cross_segment": len(overlaps) >= 2,
            "freed_physical": freed_physical,
            "freed_blocks": sum(f["len"] for f in freed_physical),
            "removed_segments": removed,
            "splits": split_events,
            "merged": merges,
            "merge_count": len(merges),
            "segments_after": self.volume_snapshot(vid),
            "pool": self.pool_summary(),
        }


# ---------------------------------------------------------------------------
# Baseline / replay / reconciliation
# ---------------------------------------------------------------------------

def engine_from_state(state: dict[str, Any]) -> StorageEngine:
    vols = {int(v): segs for v, segs in state.get("volumes", {}).items()}
    return StorageEngine(int(state.get("capacity", POOL_CAPACITY)), vols,
                         state.get("snapshots") or {})


def canonical_map(state: dict[str, Any]) -> dict[int, list[tuple[int, int, int]]]:
    return {
        int(v): sorted(seg_tuple(s) for s in segs)
        for v, segs in state.get("volumes", {}).items()
    }


def snapshot_segments(snap: dict[str, Any]) -> dict[int, list[tuple[int, int, int]]]:
    return {
        int(v): sorted(seg_tuple(s) for s in segs)
        for v, segs in (snap.get("volumes") or {}).items()
    }


def dedup_events(events: Iterable[dict]) -> list[dict]:
    """Sort by seq and drop duplicate seq numbers (idempotent replay)."""
    best: dict[int, dict] = {}
    for ev in events:
        seq = int(ev["seq"])
        # First occurrence wins; duplicates are redeliveries of the same change.
        best.setdefault(seq, ev)
    return [best[seq] for seq in sorted(best)]


def replay_queue(baseline: dict[str, Any], events: list[dict],
                 method: str = "snapshot") -> dict[str, Any]:
    """Replay queue events onto the preset baseline, deduplicating by seq.

    method="snapshot": each event carries the authoritative ``volume_after``
    aggregate state and that is applied directly (event sourcing).
    method="commands": the embedded command is re-executed through the same
    deterministic engine; any divergence from ``volume_after`` is reported.

    Events may also carry snapshot lifecycle records (``kind`` =
    ``snapshot`` / ``release_snapshot``) which are replayed in seq order so
    the frozen-block isolation set is reproduced exactly.
    """
    base_floor = int(baseline.get("history_max_seq", 0))
    eng = engine_from_state(baseline)
    command_mismatches: list[dict] = []
    applied: list[int] = []
    for ev in dedup_events(events):
        seq = int(ev["seq"])
        if seq <= base_floor:
            continue  # already inside the preset baseline
        kind = ev.get("kind")
        applied.append(seq)
        if kind == "snapshot":
            eng.add_snapshot(ev.get("snapshot") or {}, snapshot_id=ev.get("snapshot_id"))
            continue
        if kind == "release_snapshot":
            sid = str(ev.get("snapshot_id") or "")
            if sid not in eng.snapshots:
                raise ValueError(f"event {seq} releases unknown snapshot {sid!r}")
            eng.release_snapshot(sid)
            continue
        if kind == "compact":
            expected = {
                str(int(vid_s)): sorted(seg_tuple(s) for s in segs)
                for vid_s, segs in (ev.get("volumes_after") or {}).items()
            }
            if method == "snapshot":
                for vid_s, segs in (ev.get("volumes_after") or {}).items():
                    vid_i = int(vid_s)
                    eng.volumes[vid_i] = [dict(s) for s in segs]
                    eng._normalize(vid_i)
            else:
                outcome = eng.compact()
                actual = {
                    str(vid): sorted(seg_tuple(s) for s in segs)
                    for vid, segs in sorted(eng.volumes.items())
                    if str(vid) in expected
                }
                if actual != expected:
                    command_mismatches.append({
                        "seq": seq, "reason": "compact_divergence",
                        "changed": outcome.get("changed"),
                        "expected": expected, "actual": actual,
                    })
            continue
        vid = int(ev["volume_id"])
        if method in ("snapshot", "both"):
            after = ev.get("volume_after")
            if after is None:
                raise ValueError(f"event {seq} missing volume_after")
            eng.volumes[vid] = [dict(s) for s in after]
            eng._normalize(vid)
        if method in ("commands", "both"):
            outcome = eng.execute(dict(ev.get("params", {})))
            if not outcome.get("ok"):
                command_mismatches.append({
                    "seq": seq, "reason": "replay_command_rejected",
                    "outcome": outcome,
                })
            else:
                expected = sorted(seg_tuple(s) for s in ev.get("volume_after", []))
                actual = sorted(seg_tuple(s) for s in outcome["segments_after"])
                if expected != actual:
                    command_mismatches.append({
                        "seq": seq,
                        "reason": "segment_divergence",
                        "expected": expected,
                        "actual": actual,
                    })
    return {
        "state": eng.snapshot(),
        "applied_seqs": applied,
        "command_mismatches": command_mismatches,
    }


def reconcile_states(expected: dict[str, Any], actual: dict[str, Any]) -> dict[str, Any]:
    """Compare canonical merged segments and physical block usage."""
    exp_eng = engine_from_state(expected)
    act_eng = engine_from_state(actual)
    exp_canon = canonical_map(expected)
    act_canon = canonical_map(actual)

    exp_tuples: set[tuple[int, int, int]] = set()
    act_tuples: set[tuple[int, int, int]] = set()
    for vid, tuples in exp_canon.items():
        for t in tuples:
            exp_tuples.add((vid, *t))
    for vid, tuples in act_canon.items():
        for t in tuples:
            act_tuples.add((vid, *t))

    exp_used, exp_ov = exp_eng.physical_ownership()
    act_used, act_ov = act_eng.physical_ownership()
    exp_used_set = set(exp_used)
    act_used_set = set(act_used)

    missing_segments = sorted(exp_tuples - act_tuples)
    extra_segments = sorted(act_tuples - exp_tuples)
    missing_blocks = sorted(exp_used_set - act_used_set)
    extra_blocks = sorted(act_used_set - exp_used_set)

    # Snapshot isolation must also agree between baseline+replay and live DB.
    exp_snaps = {
        sid: {"created_seq": snap["created_seq"],
              "volumes": snapshot_segments(snap)}
        for sid, snap in exp_eng.snapshots.items()
    }
    act_snaps = {
        sid: {"created_seq": snap["created_seq"],
              "volumes": snapshot_segments(snap)}
        for sid, snap in act_eng.snapshots.items()
    }
    missing_snapshots = sorted(set(exp_snaps) - set(act_snaps))
    extra_snapshots = sorted(set(act_snaps) - set(exp_snaps))
    snapshot_mismatches = sorted(
        sid for sid in set(exp_snaps) & set(act_snaps)
        if exp_snaps[sid] != act_snaps[sid]
    )
    exp_isolated = exp_eng.pinned_blocks() - set(exp_used)
    act_isolated = act_eng.pinned_blocks() - set(act_used)
    isolated_symdiff = exp_isolated ^ act_isolated

    segment_count_expected = sum(len(v) for v in exp_canon.values())
    segment_count_actual = sum(len(v) for v in act_canon.values())

    diff = (
        len(missing_segments) + len(extra_segments)
        + len(missing_blocks) + len(extra_blocks)
        + len(act_ov)
        + len(missing_snapshots) + len(extra_snapshots)
        + len(snapshot_mismatches) + len(isolated_symdiff)
    )
    return {
        "segments_equal": exp_canon == act_canon,
        "segment_count_expected": segment_count_expected,
        "segment_count_actual": segment_count_actual,
        "segment_count_diff": segment_count_actual - segment_count_expected,
        "missing_segments": [list(t) for t in missing_segments[:20]],
        "extra_segments": [list(t) for t in extra_segments[:20]],
        "used_blocks_expected": len(exp_used_set),
        "used_blocks_actual": len(act_used_set),
        "used_blocks_diff": len(act_used_set ^ exp_used_set),
        "missing_physical_blocks": missing_blocks[:20],
        "extra_physical_blocks": extra_blocks[:20],
        "snapshots_equal": not (missing_snapshots or extra_snapshots
                                or snapshot_mismatches),
        "snapshot_count_expected": len(exp_snaps),
        "snapshot_count_actual": len(act_snaps),
        "missing_snapshots": missing_snapshots[:20],
        "extra_snapshots": extra_snapshots[:20],
        "snapshot_mismatches": snapshot_mismatches[:20],
        "isolated_blocks_expected": len(exp_isolated),
        "isolated_blocks_actual": len(act_isolated),
        "isolated_blocks_diff": len(isolated_symdiff),
        "overlap_count": len(act_ov),
        "overlaps": act_ov[:20],
        "replay_overlap_count": len(exp_ov),
        "diff": diff,
        "match": diff == 0 and not act_ov and not exp_ov,
    }


def full_reconcile(baseline: dict[str, Any], events: list[dict],
                   actual_state: dict[str, Any]) -> dict[str, Any]:
    """The mandated check: primary vs baseline+queue dedup replay."""
    snap_replay = replay_queue(baseline, events, method="snapshot")
    cmd_replay = replay_queue(baseline, events, method="commands")
    recon = reconcile_states(snap_replay["state"], actual_state)
    recon["command_replay_mismatches"] = cmd_replay["command_mismatches"]
    recon["replay_applied_count"] = len(snap_replay["applied_seqs"])
    recon["replay_applied_seqs"] = snap_replay["applied_seqs"]
    recon["queue_event_count"] = len(dedup_events(events))
    recon["ok"] = bool(
        recon["match"] and not cmd_replay["command_mismatches"]
    )
    return recon


def preset_reconcile_against(state: dict[str, Any]) -> dict[str, Any]:
    """Compare a live DB state directly with the untouched preset baseline."""
    return reconcile_states(build_baseline_state(), state)


def clone_state(state: dict[str, Any]) -> dict[str, Any]:
    return copy.deepcopy(state)
