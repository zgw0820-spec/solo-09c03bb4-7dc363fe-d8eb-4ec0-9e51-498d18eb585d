#!/usr/bin/env python3
"""Reconciliation CLI: compare a live database (or its persisted state file)
against the preset baseline replayed through the MQ queue with seq dedup.

Examples:
  # Against a running Compose stack (old DB on host port 8101):
  python3 -I tools/reconcile.py --mq-url http://127.0.0.1:9000 \
      --db-url http://127.0.0.1:8101

  # New primary (host port 8102):
  python3 -I tools/reconcile.py --db-url http://127.0.0.1:8102

  # Offline against a data directory (e.g. copied from a container volume):
  python3 -I tools/reconcile.py --offline-mq-data /tmp/gsb-e2e-xxx/mq \
      --offline-db-data /tmp/gsb-e2e-xxx/new
"""

from __future__ import annotations

import argparse
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from common.config import build_baseline_state  # noqa: E402
from common.engine import full_reconcile  # noqa: E402
from common.http_util import http_json  # noqa: E402


def load_live(mq_url: str, db_url: str):
    status, qobj = http_json("GET", mq_url.rstrip("/") + "/queue/all", timeout=10)
    if status != 200:
        raise SystemExit(f"cannot fetch queue from {mq_url}: {status} {qobj}")
    status, state = http_json("GET", db_url.rstrip("/") + "/state", timeout=10)
    if status != 200:
        raise SystemExit(f"cannot fetch state from {db_url}: {status} {state}")
    return qobj.get("messages", []), state


def load_offline(mq_data: str, db_data: str):
    events = []
    qpath = os.path.join(mq_data, "queue.jsonl")
    with open(qpath, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                events.append(json.loads(line))
    with open(os.path.join(db_data, "db_state.json"), "r", encoding="utf-8") as fh:
        state = json.load(fh)
    return events, state


def main() -> int:
    ap = argparse.ArgumentParser(description="Baseline+queue replay reconciliation")
    ap.add_argument("--mq-url", default=os.environ.get("MQ_URL", "http://127.0.0.1:9000"))
    ap.add_argument("--db-url", default=os.environ.get("DB_URL", "http://127.0.0.1:8101"))
    ap.add_argument("--offline-mq-data")
    ap.add_argument("--offline-db-data")
    args = ap.parse_args()

    if args.offline_mq_data and args.offline_db_data:
        events, state = load_offline(args.offline_mq_data, args.offline_db_data)
        source = f"offline:{args.offline_db_data}"
    else:
        events, state = load_live(args.mq_url, args.db_url)
        source = args.db_url

    baseline = build_baseline_state()
    recon = full_reconcile(baseline, events, state)
    summary = {
        "source": source,
        "queue_events": len(events),
        "replay_applied": recon["replay_applied_count"],
        "segments_equal": recon["segments_equal"],
        "segment_count_expected": recon["segment_count_expected"],
        "segment_count_actual": recon["segment_count_actual"],
        "used_blocks_expected": recon["used_blocks_expected"],
        "used_blocks_actual": recon["used_blocks_actual"],
        "used_blocks_diff": recon["used_blocks_diff"],
        "overlap_count": recon["overlap_count"],
        "command_replay_mismatches": len(recon["command_replay_mismatches"]),
        "diff": recon["diff"],
        "ok": recon["ok"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if recon["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
