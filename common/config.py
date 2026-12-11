"""Global configuration and the preset baseline data.

The whole platform is intentionally implemented with the Python standard
library only, so the same source tree runs both inside Docker Compose and
directly on a host for local end-to-end checks.
"""

from __future__ import annotations

import os
import tempfile

# ---------------------------------------------------------------------------
# Pool / volume preset (the "预置池容量与各卷映射及历史变更号" loaded into the
# old database at first boot and copied as the migration baseline into the new
# database).
# ---------------------------------------------------------------------------

POOL_CAPACITY = 256          # physical blocks in the pool
BLOCK_SIZE_BYTES = 4096      # one block = 4 KiB (for display only)
VOLUME_IDS = (1, 2, 3, 4)

# Historical change numbers already present in the old library.  Every runtime
# change must receive a number strictly greater than this high-water mark and
# the central sequencer starts at HISTORY_MAX_SEQ + 1.
HISTORY_MAX_SEQ = 42
SEQ_START = int(os.environ.get("MQ_SEQ_START", str(HISTORY_MAX_SEQ + 1)))

# Canonical merged segments of the preset baseline.
# Segment shape: {"ls": logical start block, "len": block count,
#                 "ps": physical start block}
PRESET_SEGMENTS: dict[int, list[dict[str, int]]] = {
    1: [
        {"ls": 0, "len": 16, "ps": 0},     # vol1: phys 0..15
        {"ls": 32, "len": 8, "ps": 64},    # vol1: phys 64..71
        {"ls": 48, "len": 16, "ps": 80},   # vol1: phys 80..95
    ],
    2: [
        {"ls": 0, "len": 32, "ps": 128},   # vol2: phys 128..159
        {"ls": 64, "len": 16, "ps": 192},  # vol2: phys 192..207
    ],
    3: [
        {"ls": 0, "len": 4, "ps": 224},    # vol3: phys 224..227
        {"ls": 16, "len": 4, "ps": 228},   # logical gap 4..15, phys adjacent
    ],
    4: [
        {"ls": 0, "len": 8, "ps": 240},    # vol4: phys 240..247
        {"ls": 12, "len": 4, "ps": 248},   # logical gap 8..11, phys adjacent
    ],
}

# Change numbers of the historical allocations that left the surviving preset
# mappings.  The remaining numbers up to HISTORY_MAX_SEQ belong to historical
# reclaims / merges already reflected in the baseline snapshot.
PRESET_HISTORY_CHANGES: list[dict] = [
    {"seq": 2, "kind": "alloc", "volume_id": 1, "logical_start": 0, "length": 16,
     "physical_start": 0, "note": "预置基线：卷1首段"},
    {"seq": 6, "kind": "alloc", "volume_id": 1, "logical_start": 32, "length": 8,
     "physical_start": 64, "note": "预置基线：卷1第二段"},
    {"seq": 11, "kind": "alloc", "volume_id": 1, "logical_start": 48, "length": 16,
     "physical_start": 80, "note": "预置基线：卷1第三段"},
    {"seq": 17, "kind": "alloc", "volume_id": 2, "logical_start": 0, "length": 32,
     "physical_start": 128, "note": "预置基线：卷2首段"},
    {"seq": 23, "kind": "alloc", "volume_id": 2, "logical_start": 64, "length": 16,
     "physical_start": 192, "note": "预置基线：卷2第二段"},
    {"seq": 28, "kind": "alloc", "volume_id": 3, "logical_start": 0, "length": 4,
     "physical_start": 224, "note": "预置基线：卷3首段"},
    {"seq": 34, "kind": "alloc", "volume_id": 3, "logical_start": 16, "length": 4,
     "physical_start": 228, "note": "预置基线：卷3第二段（逻辑不邻接）"},
    {"seq": 38, "kind": "alloc", "volume_id": 4, "logical_start": 0, "length": 8,
     "physical_start": 240, "note": "预置基线：卷4首段"},
    {"seq": 42, "kind": "alloc", "volume_id": 4, "logical_start": 12, "length": 4,
     "physical_start": 248, "note": "预置基线：卷4第二段，历史变更号高水位"},
]

VOLUME_COLORS = {
    1: "#3b82f6",
    2: "#10b981",
    3: "#f59e0b",
    4: "#ef4444",
}
FREE_COLOR = "#111827"


def build_baseline_state() -> dict:
    """Return the preset baseline snapshot (JSON-friendly, str volume keys)."""
    return {
        "capacity": POOL_CAPACITY,
        "block_size_bytes": BLOCK_SIZE_BYTES,
        "history_max_seq": HISTORY_MAX_SEQ,
        "preset": True,
        "volumes": {
            str(vid): [dict(seg) for seg in segs]
            for vid, segs in PRESET_SEGMENTS.items()
        },
        "history_changes": [dict(h) for h in PRESET_HISTORY_CHANGES],
    }


# ---------------------------------------------------------------------------
# Network defaults.  Inside Compose these are the container DNS names; local
# end-to-end tests override them with 127.0.0.1 port mappings.
# ---------------------------------------------------------------------------

MQ_URL = os.environ.get("MQ_URL", "http://mq:9000").rstrip("/")
OLDDB_URL = os.environ.get("OLDDB_URL", "http://olddb:8101").rstrip("/")
NEWDB_URL = os.environ.get("NEWDB_URL", "http://newdb:8102").rstrip("/")
CLIENT_URL = os.environ.get("CLIENT_URL", "http://client:8200").rstrip("/")
GW_URLS = [
    u.strip().rstrip("/")
    for u in os.environ.get("GW_URLS", "http://gw1:8080,http://gw2:8080").split(",")
    if u.strip()
]

HTTP_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT", "15"))


def resolve_data_dir(env_name: str, subdir: str) -> str:
    """Resolve a durable data directory.

    Explicit env var wins (Compose sets it under /data/...).  Otherwise try the
    conventional container path, then a local working-dir folder, then a temp
    dir, so a direct ``python -m`` run on a dev host also works.
    """
    explicit = os.environ.get(env_name)
    if explicit:
        return explicit
    candidates = [
        f"/data/{subdir}",
        os.path.join(os.getcwd(), ".runtime-data", subdir),
        os.path.join(tempfile.gettempdir(), "gsb-runtime", subdir),
    ]
    for cand in candidates:
        try:
            os.makedirs(cand, exist_ok=True)
            probe = os.path.join(cand, ".write-probe")
            with open(probe, "w", encoding="utf-8") as fh:
                fh.write("ok")
            os.remove(probe)
            return cand
        except OSError:
            continue
    return tempfile.mkdtemp(prefix=f"gsb-{subdir}-")
