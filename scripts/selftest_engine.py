#!/usr/bin/env python3
"""Pure-logic self-tests for the segment engine (no network / Docker needed).

Run:  python3 -I scripts/selftest_engine.py
"""

from __future__ import annotations

import random
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.config import POOL_CAPACITY, build_baseline_state  # noqa: E402
from common.engine import (StorageEngine, canonical_map, dedup_events,
                           full_reconcile, reconcile_states, replay_queue)  # noqa: E402

FAILURES: list[str] = []


def check(name: str, cond: bool, detail="") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        FAILURES.append(name)


def fresh_engine() -> StorageEngine:
    b = build_baseline_state()
    return StorageEngine(b["capacity"], b["volumes"])


def test_baseline() -> None:
    eng = fresh_engine()
    pool = eng.pool_summary()
    check("baseline capacity", pool["capacity"] == 256)
    check("baseline used blocks = 108", pool["used_blocks"] == 108, pool["used_blocks"])
    check("baseline free blocks = 148", pool["free_blocks"] == 148, pool["free_blocks"])
    check("baseline no overlap", pool["overlap_count"] == 0, pool["overlaps"])
    check("baseline free extents",
          [e["start"] for e in pool["free_extents"]] == [16, 72, 96, 160, 208, 232, 252],
          pool["free_extents"])
    base = build_baseline_state()
    r = reconcile_states(base, base)
    check("baseline reconciles against itself diff 0", r["match"] and r["diff"] == 0, r["diff"])


def test_alloc_merge() -> None:
    eng = fresh_engine()
    # Alloc vol1 logical 16 len8 -> first fit physical 16, both adjacency -> merge.
    out = eng.execute({"kind": "alloc", "volume_id": 1, "logical_start": 16, "length": 8})
    check("alloc adjacent merge ok", out["ok"], out.get("code"))
    check("merged segment [0,24)->[0,24)",
          out["segments_after"][0] == {"ls": 0, "len": 24, "ps": 0},
          out["segments_after"])
    check("merge event recorded", out["merge_count"] == 1)

    # Logical overlap must be rejected even if physical is free.
    out2 = eng.execute({"kind": "alloc", "volume_id": 1, "logical_start": 20, "length": 4})
    check("logical overlap rejected", (not out2["ok"]) and out2["code"] == "LOGICAL_OCCUPIED",
          out2.get("code"))

    # Contiguous physical shortage on a tiny pool.
    tiny = StorageEngine(4, {1: [{"ls": 0, "len": 4, "ps": 0}]})
    out3 = tiny.execute({"kind": "alloc", "volume_id": 1, "logical_start": 10, "length": 2})
    check("no contiguous free rejected", (not out3["ok"]) and out3["code"] == "NO_CONTIGUOUS_FREE",
          out3.get("code"))
    out4 = tiny.execute({"kind": "alloc", "volume_id": 2, "logical_start": 0, "length": 1})
    check("unknown volume rejected", (not out4["ok"]) and out4["code"] == "UNKNOWN_VOLUME")


def test_middle_split_and_reuse() -> None:
    eng = fresh_engine()
    # Build a len3 merged segment at high logical coordinate.
    for i in range(3):
        out = eng.execute({"kind": "alloc", "volume_id": 1, "logical_start": 500 + i, "length": 1})
        assert out["ok"], out
    seg = next(s for s in eng.volumes[1] if s["ls"] == 500)
    p0 = seg["ps"]
    check("three singles merged len3", seg == {"ls": 500, "len": 3, "ps": p0}, seg)

    hole = eng.execute({"kind": "free", "volume_id": 1, "logical_start": 501, "length": 1})
    check("middle hole ok", hole["ok"], hole.get("code"))
    after = sorted(hole["segments_after"], key=lambda s: s["ls"])
    check("middle split pieces exact",
          after[-2:] == [{"ls": 500, "len": 1, "ps": p0},
                         {"ls": 502, "len": 1, "ps": p0 + 2}], after)
    check("freed middle physical",
          hole["freed_physical"] == [{"ps": p0 + 1, "len": 1,
                                      "logical": {"ls": 501, "len": 1}, "volume_id": 1}],
          hole["freed_physical"])

    # Immediate reuse: lowest free block globally is p0+1 (p0 / p0+2 still owned).
    reuse = eng.execute({"kind": "alloc", "volume_id": 2, "logical_start": 900, "length": 1})
    check("freed block reused first-fit", reuse["ok"] and reuse["physical_start"] == p0 + 1,
          reuse.get("physical_start"))
    owner, overlaps = eng.physical_ownership()
    check("no overlap after split+reuse", not overlaps, overlaps[:3])


def test_cross_segment() -> None:
    eng = fresh_engine()
    # Construct logically adjacent but physically separated pair on vol1.
    a = eng.execute({"kind": "alloc", "volume_id": 1, "logical_start": 700, "length": 1})
    q = a["physical_start"]
    o = eng.execute({"kind": "alloc", "volume_id": 3, "logical_start": 800, "length": 1})
    check("separator occupies q+1", o["physical_start"] == q + 1, (q, o["physical_start"]))
    b = eng.execute({"kind": "alloc", "volume_id": 1, "logical_start": 701, "length": 1})
    check("pair physically separated no merge",
          b["ok"] and b["merge_count"] == 0 and b["physical_start"] == q + 2,
          (b.get("physical_start"), b.get("merge_count")))
    cf = eng.execute({"kind": "free", "volume_id": 1, "logical_start": 700, "length": 2})
    check("cross-segment reclaim covers 2",
          cf["ok"] and cf["cross_segment"] and cf["overlapped_segments"] == 2,
          {k: cf.get(k) for k in ("code", "overlapped_segments", "freed_physical")})
    check("cross frees q and q+2",
          sorted(f["ps"] for f in cf["freed_physical"]) == sorted([q, q + 2]),
          cf["freed_physical"])

    # Reclaim spanning an unmapped hole must be rejected.
    bad = eng.execute({"kind": "free", "volume_id": 1, "logical_start": 0, "length": 40})
    # vol1 has [0,16) and [32,40) mapped with hole [16,32) -> span 0..40 fails.
    check("cross-hole reclaim rejected", (not bad["ok"]) and bad["code"] == "NOT_FULLY_MAPPED",
          bad.get("code"))
    # Reclaim outside everything.
    bad2 = eng.execute({"kind": "free", "volume_id": 4, "logical_start": 5000, "length": 3})
    check("outside reclaim rejected", (not bad2["ok"]) and bad2["code"] == "NOT_FULLY_MAPPED")
    # Negative / zero validation.
    check("negative start rejected",
          eng.execute({"kind": "alloc", "volume_id": 1, "logical_start": -1, "length": 1})["code"]
          == "BAD_LOGICAL_START")
    check("zero length rejected",
          eng.execute({"kind": "free", "volume_id": 1, "logical_start": 0, "length": 0})["code"]
          == "BAD_LENGTH")


def test_randomized_invariants_and_replay() -> None:
    rng = random.Random(424242)
    eng = fresh_engine()
    baseline = build_baseline_state()
    events = []
    seq = 42
    ever_freed = set()

    def free_blocks_of(out):
        for f in out.get("freed_physical", []):
            yield from range(f["ps"], f["ps"] + f["len"])

    for i in range(400):
        vols = eng.snapshot()["volumes"]
        if rng.random() < 0.55:
            vid = rng.choice([1, 2, 3, 4])
            n = rng.choice([1, 1, 2, 3, 4, 8])
            segs = vols[str(vid)]
            if rng.random() < 0.6 and segs:
                s = rng.choice(segs)
                ls = int(s["ls"]) + int(s["len"]) if rng.random() < 0.5 else max(0, int(s["ls"]) - n)
            else:
                ls = rng.randint(0, 240)
            cmd = {"kind": "alloc", "volume_id": vid, "logical_start": ls, "length": n}
        else:
            all_segs = [(int(v), s) for v, ss in vols.items() for s in ss]
            if not all_segs:
                continue
            vid, s = rng.choice(all_segs)
            L = int(s["len"])
            if L >= 3 and rng.random() < 0.5:
                left = rng.randint(1, L - 2)
                hole = rng.randint(1, max(1, L - left - 1))
                cmd = {"kind": "free", "volume_id": vid,
                       "logical_start": int(s["ls"]) + left, "length": hole}
            else:
                cmd = {"kind": "free", "volume_id": vid,
                       "logical_start": int(s["ls"]), "length": L}
        out = eng.execute(cmd)
        if out["ok"]:
            seq += 1
            if cmd["kind"] == "free":
                ever_freed.update(free_blocks_of(out))
            events.append({"seq": seq, "req_id": f"r{i}", "volume_id": cmd["volume_id"],
                           "params": cmd, "volume_after": out["segments_after"]})
        # Invariant after every accepted op: no overlap.
        _, overlaps = eng.physical_ownership()
        assert not overlaps, f"overlap after op {i}: {overlaps[:3]}"

    # Dedup replay (snapshot + command) must equal the live engine state.
    live = eng.snapshot()
    live_with_cap = {"capacity": 256, "volumes": live["volumes"]}
    rep_snap = replay_queue(baseline, events, method="snapshot")
    check("snapshot replay canonical equals live",
          canonical_map(rep_snap["state"]) == canonical_map(live_with_cap))
    rep_cmd = replay_queue(baseline, events, method="commands")
    check("command replay has zero divergence",
          rep_cmd["command_mismatches"] == [], rep_cmd["command_mismatches"][:2])
    recon = full_reconcile(baseline, events, live_with_cap)
    check("full reconcile diff 0 after 400 random ops", recon["ok"] and recon["diff"] == 0,
          {k: recon.get(k) for k in ("diff", "segments_equal", "overlap_count",
                                     "command_replay_mismatches")})
    # Duplicate events must be deduped by seq.
    dup_events = events + [dict(events[10]), dict(events[10]), events[-1]]
    deduped = dedup_events(dup_events)
    check("dedup by seq keeps unique ordered", [e["seq"] for e in deduped] ==
          sorted(set(e["seq"] for e in events)))


def test_snapshot_isolation() -> None:
    eng = fresh_engine()
    a = eng.execute({"kind": "alloc", "volume_id": 1, "logical_start": 1000, "length": 2})
    b = eng.execute({"kind": "alloc", "volume_id": 2, "logical_start": 1000, "length": 2})
    a_ps, b_ps = a["physical_start"], b["physical_start"]
    view = eng.create_snapshot("s1", 100)
    check("snapshot created with seq", view["created_seq"] == 100)
    check("snapshot covers all segments",
          sum(len(v) for v in view["volumes"].values()) ==
          sum(len(v) for v in eng.volumes.values()))
    # Free volume 2 -> physical blocks reclaimed but pinned by the snapshot.
    fr = eng.execute({"kind": "free", "volume_id": 2, "logical_start": 1000, "length": 2})
    check("free while snapshot live ok", fr["ok"])
    iso = eng.isolated_extents()
    covered = set()
    for e in iso:
        covered.update(range(e["start"], e["start"] + e["len"]))
    check("freed blocks isolated", set(range(b_ps, b_ps + 2)) <= covered, iso)
    free = eng.free_extents()
    free_covered = set()
    for e in free:
        free_covered.update(range(e["start"], e["start"] + e["len"]))
    check("isolated blocks not allocatable", not (set(range(b_ps, b_ps + 2)) & free_covered))
    check("snapshot segment still in place",
          any(s["ps"] == a_ps for s in eng.volumes[1]), eng.volumes[1])

    # Compaction must not move the snapshot's segment nor use isolated blocks.
    cmp = eng.compact()
    moved_a = any(m["volume_id"] == 1 and m["ls"] == 1000 for m in cmp["moves"])
    check("compact keeps snapshot segment fixed", not moved_a, cmp["moves"])
    used = eng.used_blocks()
    check("compact never allocates isolated blocks", not (used & set(range(b_ps, b_ps + 2))))
    check("compact reports pinned blocks", cmp["pinned_blocks"] >= 4, cmp["pinned_blocks"])

    # Release: isolated blocks return to the free pool, snapshot gone.
    released = eng.release_snapshot("s1")
    check("release returns snapshot record", released is not None)
    check("no isolated extents after release", eng.isolated_extents() == [])
    check("released blocks allocatable",
          any(e["start"] <= b_ps < e["start"] + e["len"] for e in eng.free_extents()))
    check("unknown snapshot release is None", eng.release_snapshot("nope") is None)

    # Replay reproduces snapshot lifecycle exactly.
    baseline = build_baseline_state()
    events = [
        {"seq": 43, "volume_id": 1, "params": {"kind": "alloc", "volume_id": 1,
                                               "logical_start": 1000, "length": 2},
         "volume_after": a["segments_after"]},
        {"seq": 44, "volume_id": 1, "kind": "snapshot", "snapshot_id": "s1",
         "snapshot": {"id": "s1", "created_seq": 44, "volumes": view["volumes"]}},
        {"seq": 45, "volume_id": 1, "kind": "release_snapshot", "snapshot_id": "s1"},
    ]
    rep = replay_queue(baseline, events, method="snapshot")
    check("replay snapshot lifecycle equals live",
          canonical_map(rep["state"]) == canonical_map(
              {"volumes": {str(v): s for v, s in eng.volumes.items()}}))
    bad = events[:2] + [{"seq": 46, "volume_id": 0, "kind": "release_snapshot",
                         "snapshot_id": "missing"}]
    try:
        replay_queue(baseline, bad)
        check("replay unknown snapshot raises", False)
    except ValueError:
        check("replay unknown snapshot raises", True)


def test_compaction() -> None:
    eng = fresh_engine()
    # Fragment the pool: allocate then punch holes so free space is scattered.
    for i in range(20):
        eng.execute({"kind": "alloc", "volume_id": 1, "logical_start": 1000 + i * 4,
                     "length": 2})
    for i in range(0, 20, 2):
        eng.execute({"kind": "free", "volume_id": 1,
                     "logical_start": 1000 + i * 4, "length": 2})
    before_used = eng.used_blocks()
    before_free = eng.free_extents()
    cmp = eng.compact()
    check("compaction changes fragmented pool", cmp["changed"], cmp["move_count"])
    check("compaction preserves used block count",
          len(eng.used_blocks()) == len(before_used),
          (len(before_used), len(eng.used_blocks())))
    after_free = eng.free_extents()
    check("compaction yields single contiguous free extent",
          len(after_free) == 1 and after_free[0]["start"] + after_free[0]["len"] == 256,
          after_free)
    check("compaction improved contiguity", len(after_free) < len(before_free))
    # Logical ranges must never change.
    lc_before = {v: eng.logical_coverage(v) for v in eng.volumes}
    eng.compact()
    check("idempotent compaction reports no change", eng.compact()["changed"] is False)
    check("logical coverage unchanged",
          {v: eng.logical_coverage(v) for v in eng.volumes} == lc_before)


def main() -> int:
    test_baseline()
    test_alloc_merge()
    test_middle_split_and_reuse()
    test_cross_segment()
    test_snapshot_isolation()
    test_compaction()
    test_randomized_invariants_and_replay()
    print("\n" + ("=" * 60))
    if FAILURES:
        print(f"ENGINE SELF-TEST FAILED: {len(FAILURES)} -> {FAILURES}")
        return 1
    print("ENGINE SELF-TEST ALL PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
