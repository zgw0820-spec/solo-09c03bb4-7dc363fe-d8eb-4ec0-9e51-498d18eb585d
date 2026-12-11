"""Write-ahead-log framing, recovery and the built-in recovery samples.

The database service persists every state-mutating operation to ``wal.bin``
*before* replying and only then checkpoints the materialised engine snapshot.
A crash can therefore leave:

* a **torn tail frame** (the last record was half written) -> truncate it;
* an **uncommitted multi-segment move** transaction (a compaction whose commit
  record never made it to disk) -> discard every record of that transaction;
* records that were appended **out of order** (a commit may appear before its
  data records, retries may interleave) -> group by transaction id and apply
  the data records sorted by their in-transaction index.

Recovery is deterministic and idempotent: a second run over the already
truncated log reports zero truncated bytes, the same retained last change
number and the same state fingerprint.

This module also builds the self-contained sample log used by the web console
("恢复演练" button): one uncommitted 3-segment move, one torn tail frame and
committed transactions whose records are physically out of order.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import struct
import zlib
from typing import Any

from common.config import build_baseline_state
from common.engine import StorageEngine, canonical_map, engine_from_state, seg_tuple

WAL_MAGIC = b"GSBW"
WAL_HEADER = struct.Struct(">4sII")


# ---------------------------------------------------------------------------
# Framing
# ---------------------------------------------------------------------------

def wal_encode(record: dict) -> bytes:
    payload = json.dumps(record, ensure_ascii=False,
                         separators=(",", ":")).encode("utf-8")
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return WAL_HEADER.pack(WAL_MAGIC, len(payload), crc) + payload


def wal_scan(path: str) -> dict[str, Any]:
    """Parse frames until the first incomplete / corrupt one.

    Every returned record carries ``pos`` (its frame start offset) so callers
    can skip records already covered by a checkpoint.
    """
    if not os.path.exists(path):
        return {"records": [], "valid_bytes": 0, "truncated_bytes": 0,
                "torn": False, "exists": False, "size": 0}
    with open(path, "rb") as fh:
        raw = fh.read()
    records: list[dict] = []
    off = 0
    total = len(raw)
    while off < total:
        if total - off < WAL_HEADER.size:
            break
        magic, length, crc = WAL_HEADER.unpack_from(raw, off)
        if magic != WAL_MAGIC:
            break
        end = off + WAL_HEADER.size + length
        if end > total:
            break
        payload = raw[off + WAL_HEADER.size:end]
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            break
        try:
            rec = json.loads(payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            break
        rec["pos"] = off
        records.append(rec)
        off = end
    return {"records": records, "valid_bytes": off,
            "truncated_bytes": total - off, "torn": off < total,
            "exists": True, "size": total}


def wal_truncate(path: str, valid_bytes: int) -> None:
    with open(path, "r+b") as fh:
        fh.truncate(valid_bytes)
        fh.flush()
        os.fsync(fh.fileno())


def wal_append(path: str, records: list[dict]) -> int:
    """Append frames durably and return the new valid byte length."""
    blob = b"".join(wal_encode(r) for r in records)
    with open(path, "ab") as fh:
        fh.write(blob)
        fh.flush()
        os.fsync(fh.fileno())
    return os.path.getsize(path)


# ---------------------------------------------------------------------------
# Transaction application
# ---------------------------------------------------------------------------

def _apply_record(engine: StorageEngine, rec: dict) -> None:
    kind = rec.get("type")
    if kind == "change":
        event = rec.get("event") or {}
        vid = int(event["volume_id"])
        after = event.get("volume_after")
        if after is None:
            outcome = engine.execute(dict(event.get("params", {})))
            if not outcome.get("ok"):
                raise ValueError(
                    f"WAL change seq={event.get('seq')} replay rejected: "
                    f"{outcome.get('code')}"
                )
        else:
            engine.volumes[vid] = [dict(s) for s in after]
            engine._normalize(vid)
    elif kind == "snapshot":
        engine.add_snapshot(rec.get("snapshot") or {},
                            snapshot_id=rec.get("snapshot_id"))
    elif kind == "release_snapshot":
        sid = str(rec.get("snapshot_id") or "")
        if sid not in engine.snapshots:
            raise ValueError(f"WAL releases unknown snapshot {sid!r}")
        engine.release_snapshot(sid)
    elif kind == "compact_move":
        vid = int(rec["volume_id"])
        moved = False
        for seg in engine.volumes.get(vid, []):
            if (int(seg["ls"]) == int(rec["ls"])
                    and int(seg["len"]) == int(rec["len"])
                    and int(seg["ps"]) == int(rec["from_ps"])):
                seg["ps"] = int(rec["to_ps"])
                moved = True
                break
        if not moved:
            raise ValueError(f"WAL move target missing: {rec}")
    elif kind in ("begin", "commit", "abort"):
        return
    else:
        raise ValueError(f"unknown WAL record type {kind!r}")


def apply_transaction(engine: StorageEngine, records: list[dict],
                      commit: dict) -> None:
    for rec in sorted(records, key=lambda r: int(r.get("idx", 0))):
        _apply_record(engine, rec)
    volumes_after = commit.get("volumes_after")
    if volumes_after:
        for vid_s, segs in volumes_after.items():
            vid = int(vid_s)
            engine.volumes[vid] = [dict(s) for s in segs]
            engine._normalize(vid)


def group_transactions(records: list[dict], offset: int = 0) -> dict[int, dict]:
    groups: dict[int, dict[str, Any]] = {}
    for rec in records:
        if int(rec.get("pos", 0)) < int(offset):
            continue
        txn = int(rec.get("txn", -1))
        if txn < 0:
            continue
        group = groups.setdefault(txn, {"records": [], "commit": None,
                                        "aborted": False})
        kind = rec.get("type")
        if kind == "commit":
            group["commit"] = rec
        elif kind == "abort":
            group["aborted"] = True
        elif kind not in ("begin",):
            group["records"].append(rec)
    return groups


def state_fingerprint(engine: StorageEngine, applied_seq: int) -> str:
    payload = {
        "applied_seq": int(applied_seq),
        "volumes": {
            str(v): [list(t) for t in tuples]
            for v, tuples in sorted(canonical_map(engine.snapshot()).items())
        },
        "snapshots": {
            sid: {
                "created_seq": snap["created_seq"],
                "volumes": {
                    v: sorted(seg_tuple(s) for s in segs)
                    for v, segs in snap.get("volumes", {}).items()
                },
            }
            for sid, snap in sorted(engine.snapshots.items())
        },
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def recover(base_state: dict, wal_path: str) -> dict[str, Any]:
    """Recover an engine from ``base_state`` + the WAL tail.

    Truncates a torn tail, discards uncommitted / aborted transactions and
    returns the reconstructed engine together with a report.
    """
    offset = int(base_state.get("wal_offset", 0))
    scan = wal_scan(wal_path)
    if scan["torn"]:
        wal_truncate(wal_path, scan["valid_bytes"])

    engine = engine_from_state(base_state)
    applied_seq = int(base_state.get("applied_seq", 0))
    groups = group_transactions(scan["records"], offset)
    discarded: list[int] = []
    discarded_moves = 0
    replayed: list[int] = []
    replayed_seqs: list[int] = []
    for txn in sorted(groups):
        group = groups[txn]
        if group["commit"] is None or group["aborted"]:
            discarded.append(txn)
            discarded_moves += sum(1 for r in group["records"]
                                   if r.get("type") == "compact_move")
            continue
        apply_transaction(engine, group["records"], group["commit"])
        applied_seq = max(applied_seq, int(group["commit"].get("applied_seq", 0)))
        replayed.append(txn)
        for rec in group["records"]:
            if rec.get("type") == "change" and rec.get("seq") is not None:
                replayed_seqs.append(int(rec["seq"]))
        if group["commit"].get("applied_seq") is not None:
            replayed_seqs.append(int(group["commit"]["applied_seq"]))

    report = {
        "truncated_bytes": int(scan["truncated_bytes"]),
        "torn_tail": bool(scan["torn"]),
        "wal_size": int(scan["valid_bytes"]) if scan["torn"] else int(scan["size"]),
        "replayed_txns": replayed,
        "discarded_uncommitted_txns": discarded,
        "discarded_moves": discarded_moves,
        "retained_seq": applied_seq,
        "fingerprint": state_fingerprint(engine, applied_seq),
    }
    return {"engine": engine, "applied_seq": applied_seq,
            "wal_offset": int(scan["valid_bytes"]), "report": report}


# ---------------------------------------------------------------------------
# Built-in recovery samples (web console "恢复演练")
# ---------------------------------------------------------------------------

def _move_records(txn: int, moves: list[dict], start_idx: int = 0
                  ) -> list[dict]:
    return [{"type": "compact_move", "txn": txn, "idx": start_idx + i,
             **m} for i, m in enumerate(moves)]


def build_lab(data_dir: str) -> dict[str, Any]:
    """(Re)create the sample WAL and base state under ``<data_dir>/recovery-lab``."""
    lab = os.path.join(data_dir, "recovery-lab")
    shutil.rmtree(lab, ignore_errors=True)
    os.makedirs(lab, exist_ok=True)
    wal_path = os.path.join(lab, "wal.bin")
    state_path = os.path.join(lab, "base_state.json")

    base = build_baseline_state()
    base["applied_seq"] = int(base["history_max_seq"])
    base["wal_offset"] = 0
    engine = engine_from_state(base)

    def run(cmd: dict, seq: int) -> dict:
        out = engine.execute(cmd)
        if not out.get("ok"):
            raise RuntimeError(f"lab command rejected: {out}")
        return {"seq": seq, "params": cmd,
                "volume_id": cmd["volume_id"],
                "volume_after": out["segments_after"]}

    op1 = run({"kind": "alloc", "volume_id": 1,
               "logical_start": 1000, "length": 2}, 43)
    op2 = run({"kind": "alloc", "volume_id": 1,
               "logical_start": 1004, "length": 2}, 44)
    op3 = run({"kind": "free", "volume_id": 1,
               "logical_start": 1000, "length": 1}, 45)

    def change_rec(op: dict, txn: int, idx: int = 0) -> dict:
        return {"type": "change", "txn": txn, "idx": idx, "seq": op["seq"],
                "event": {
                    "seq": op["seq"], "volume_id": op["volume_id"],
                    "params": op["params"], "kind": op["params"]["kind"],
                    "volume_after": op["volume_after"],
                }}

    def commit_rec(txn: int, seq: int) -> dict:
        return {"type": "commit", "txn": txn, "applied_seq": int(seq)}

    # txn 1: committed allocation.
    txn1 = [{"type": "begin", "txn": 1, "idx": 0},
            change_rec(op1, 1, 0), commit_rec(1, op1["seq"])]

    # txn 2: an UNCOMMITTED multi-segment physical move (3 segments across two
    # volumes).  No commit frame -> recovery must discard all of it.
    txn2 = ([{"type": "begin", "txn": 2, "idx": 0}]
            + _move_records(2, [
                {"volume_id": 1, "ls": 32, "len": 8, "from_ps": 64, "to_ps": 200},
                {"volume_id": 1, "ls": 48, "len": 16, "from_ps": 80, "to_ps": 208},
                {"volume_id": 2, "ls": 0, "len": 32, "from_ps": 128, "to_ps": 216},
            ]))

    # txns 3 and 4: committed, but their frames are written PHYSICALLY out of
    # order (commit before data, later transaction before earlier one).
    txn3 = [{"type": "begin", "txn": 3, "idx": 0},
            change_rec(op2, 3, 0), commit_rec(3, op2["seq"])]
    txn4 = [{"type": "begin", "txn": 4, "idx": 0},
            change_rec(op3, 4, 0), commit_rec(4, op3["seq"])]
    out_of_order = [txn3[2], txn4[2], txn4[1], txn3[0], txn3[1], txn4[0]]

    # A torn tail: half of a fifth (never committed) frame.
    torn_frame = wal_encode({"type": "commit", "txn": 5, "applied_seq": 46})[:9]

    ordered = txn1 + txn2 + out_of_order
    blob = b"".join(wal_encode(r) for r in ordered) + torn_frame
    with open(wal_path, "wb") as fh:
        fh.write(blob)
        fh.flush()
        os.fsync(fh.fileno())
    with open(state_path, "w", encoding="utf-8") as fh:
        json.dump(base, fh, ensure_ascii=False)
        fh.flush()
        os.fsync(fh.fileno())

    return {
        "dir": lab,
        "wal_path": wal_path,
        "state_path": state_path,
        "base_state": base,
        "expected_retained_seq": op3["seq"],
        "uncommitted_txn": 2,
        "torn_frame_bytes": len(torn_frame),
        "expected_volumes": canonical_map(engine.snapshot()),
    }


def run_lab(data_dir: str) -> dict[str, Any]:
    """Run the sample recovery twice; the second run must be consistent."""
    sample = build_lab(data_dir)
    first = recover(sample["base_state"], sample["wal_path"])
    second = recover(sample["base_state"], sample["wal_path"])
    # A third run also proves the service survives repeated recovery.
    third = recover(sample["base_state"], sample["wal_path"])

    fp = first["report"]["fingerprint"]
    def retained(rep: dict) -> int:
        return int(rep.get("retained_seq", 0))

    consistent = (second["report"]["fingerprint"] == fp
                  and third["report"]["fingerprint"] == fp
                  and retained(second["report"]) == retained(first["report"])
                  and retained(third["report"]) == retained(first["report"])
                  and second["report"]["truncated_bytes"] == 0
                  and third["report"]["truncated_bytes"] == 0)
    expected_volumes = {
        str(v): [list(t) for t in tuples]
        for v, tuples in sample["expected_volumes"].items()
    }
    actual_volumes = {
        str(v): [list(t) for t in tuples]
        for v, tuples in canonical_map(first["engine"].snapshot()).items()
    }
    ok = bool(
        first["report"]["truncated_bytes"] == sample["torn_frame_bytes"]
        and sample["uncommitted_txn"] in first["report"]["discarded_uncommitted_txns"]
        and first["report"]["discarded_moves"] == 3
        and retained(first["report"]) == sample["expected_retained_seq"]
        and actual_volumes == expected_volumes
        and consistent
    )
    return {
        "ok": ok,
        "consistent_repeated_recovery": consistent,
        "sample": {
            "torn_frame_bytes": sample["torn_frame_bytes"],
            "uncommitted_moves": 3,
            "uncommitted_txn": sample["uncommitted_txn"],
            "expected_retained_seq": sample["expected_retained_seq"],
        },
        "first_recovery": first["report"],
        "second_recovery": second["report"],
        "third_recovery": third["report"],
        "state_volumes": actual_volumes,
    }
