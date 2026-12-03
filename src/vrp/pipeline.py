"""Batch orchestration: manifest check -> bronze -> silver -> gold."""

from __future__ import annotations

import time
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from vrp import bronze, gold, silver
from vrp.config import Config
from vrp.logging_utils import JsonLogger
from vrp.manifest import (
    DATA_SUFFIXES,
    BatchConflictError,
    Manifest,
    checksum,
    infer_batch_id,
    utc_now,
    validate_batch_id,
)

SUCCEEDED, FAILED, STARTED, SKIPPED = "SUCCEEDED", "FAILED", "STARTED", "SKIPPED"


def run_batch(
    spark: SparkSession,
    cfg: Config,
    input_path: str,
    log: JsonLogger,
    batch_id: str | None = None,
    force: bool = False,
    build_gold: bool = True,
    as_of: date | None = None,
) -> dict:
    """Process one batch. Safe to call repeatedly with the same input.

    - Same batch_id, same content, already SUCCEEDED -> SKIPPED (unless force).
    - Same batch_id, different content, already SUCCEEDED -> BatchConflictError
      (unless force, which replaces the batch).
    - Previously FAILED or STARTED -> processed again.
    """
    batch_id = validate_batch_id(batch_id or infer_batch_id(input_path))
    digest = checksum(input_path)
    manifest = Manifest(cfg.manifest_path)
    previous = manifest.get(batch_id)

    if previous and previous["status"] == SUCCEEDED and not force:
        if previous["checksum"] == digest:
            log.event("batch_skipped", batch_id=batch_id, reason="already processed with same checksum")
            return {"batch_id": batch_id, "status": SKIPPED}
        raise BatchConflictError(
            f"batch {batch_id} was already processed from different content "
            f"({previous['checksum'][:12]} != {digest[:12]}). Use --force to replace it."
        )

    started = time.perf_counter()
    record = {
        "batch_id": batch_id,
        "input_path": str(input_path),
        "checksum": digest,
        "run_id": log.run_id,
        "status": STARTED,
        "started_at": utc_now(),
        "forced": force,
    }
    manifest.put(record)
    log.event("batch_start", batch_id=batch_id, input_path=str(input_path), checksum=digest[:12], forced=force)

    try:
        with log.stage("bronze", batch_id=batch_id) as st:
            bronze_df = bronze.ingest(spark, cfg, str(input_path), batch_id)
            st["rows_out"] = bronze_df.count()

        with log.stage("silver", batch_id=batch_id, rows_in=st["rows_out"]) as st:
            stats = silver.process(spark, cfg, bronze_df, batch_id, log=log, as_of=as_of)
            st.update({k: v for k, v in stats.items() if k != "reasons"})

        if build_gold:
            with log.stage("gold", batch_id=batch_id):
                gold.build(spark, cfg, log=log)
    except Exception as exc:
        record.update(status=FAILED, finished_at=utc_now(), error_type=type(exc).__name__, error=str(exc)[:1000])
        manifest.put(record)
        log.event(
            "batch_end", level="ERROR", batch_id=batch_id, status=FAILED,
            duration_ms=round((time.perf_counter() - started) * 1000),
            error_type=type(exc).__name__, error=str(exc)[:1000],
        )
        raise

    record.update(status=SUCCEEDED, finished_at=utc_now(), **stats)
    manifest.put(record)
    summary = {k: v for k, v in stats.items() if k != "reasons"}
    log.event(
        "batch_end", batch_id=batch_id, status=SUCCEEDED,
        duration_ms=round((time.perf_counter() - started) * 1000), **summary,
    )
    return {"batch_id": batch_id, "status": SUCCEEDED, **stats}


def list_batches(input_dir: str) -> list[Path]:
    """Batch inputs in name order: data files or directories, ignoring hidden/_ entries."""
    root = Path(input_dir)
    if not root.is_dir():
        raise FileNotFoundError(input_dir)
    return sorted(
        p for p in root.iterdir()
        if not p.name.startswith((".", "_"))
        and (p.is_dir() or p.suffix.lower() in DATA_SUFFIXES)
    )


def replay(
    spark: SparkSession,
    cfg: Config,
    input_dir: str,
    log: JsonLogger,
    force: bool = False,
    as_of: date | None = None,
) -> list[dict]:
    """Process every batch in a directory; already-processed batches are skipped.

    Gold is rebuilt once at the end. Stops at the first failing batch.
    """
    results = []
    for path in list_batches(input_dir):
        results.append(run_batch(spark, cfg, str(path), log, force=force, build_gold=False, as_of=as_of))

    gold_missing = not Path(cfg.gold_path).exists()
    if any(r["status"] == SUCCEEDED for r in results) or gold_missing:
        with log.stage("gold"):
            gold.build(spark, cfg, log=log)
    return results
