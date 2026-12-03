"""Batch manifest: one JSON document per batch_id recording what was processed.

The manifest is the first idempotency layer: a batch whose content checksum
matches a SUCCEEDED run is skipped. The second layer is partition overwrite in
storage, so even a forced rerun replaces rather than appends.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

BATCH_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
DATA_SUFFIXES = {".tsv", ".txt", ".csv"}


class BatchConflictError(RuntimeError):
    """The batch_id was already processed successfully from different content."""


def validate_batch_id(batch_id: str) -> str:
    if not BATCH_ID_RE.match(batch_id):
        raise ValueError(f"batch_id {batch_id!r} must match {BATCH_ID_RE.pattern}")
    return batch_id


def infer_batch_id(path: str) -> str:
    """'data/batches/batch=2026-01-05' -> '2026-01-05'; 'x/2026-01-05.tsv' -> '2026-01-05'."""
    name = Path(path).name
    if name.startswith("batch="):
        name = name[len("batch="):]
    stem = Path(name)
    if stem.suffix.lower() in DATA_SUFFIXES:
        name = stem.stem
    return validate_batch_id(name)


def data_files(path: str) -> list[Path]:
    """Files that make up a batch. Hidden files and Spark markers (_SUCCESS, .crc) are ignored."""
    p = Path(path)
    if p.is_file():
        return [p]
    if not p.is_dir():
        raise FileNotFoundError(path)
    return sorted(
        f for f in p.rglob("*")
        if f.is_file() and not any(part.startswith((".", "_")) for part in f.relative_to(p).parts)
    )


def checksum(path: str) -> str:
    """SHA-256 over the batch content (plus relative file names for directories)."""
    base = Path(path)
    digest = hashlib.sha256()
    files = data_files(path)
    if not files:
        raise FileNotFoundError(f"no data files under {path}")
    for f in files:
        if base.is_dir():
            digest.update(str(f.relative_to(base)).encode() + b"\0")
        with f.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                digest.update(chunk)
    return digest.hexdigest()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Manifest:
    def __init__(self, root: str):
        self.root = Path(root)

    def _path(self, batch_id: str) -> Path:
        return self.root / f"{validate_batch_id(batch_id)}.json"

    def get(self, batch_id: str) -> dict | None:
        p = self._path(batch_id)
        return json.loads(p.read_text()) if p.exists() else None

    def put(self, record: dict) -> dict:
        self.root.mkdir(parents=True, exist_ok=True)
        target = self._path(record["batch_id"])
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(record, indent=2, sort_keys=True, default=str))
        os.replace(tmp, target)  # atomic on POSIX
        return record

    def all(self) -> list[dict]:
        if not self.root.exists():
            return []
        return [json.loads(p.read_text()) for p in sorted(self.root.glob("*.json"))]
