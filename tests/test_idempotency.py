"""Re-running batches must never double count."""

import os

import pytest
from helpers import raw_row, write_batch
from pyspark.sql import functions as F

from vrp.gold import current_events
from vrp.manifest import BatchConflictError, Manifest
from vrp.pipeline import run_batch
from vrp.silver import DataQualityError


def _gold_total(spark, cfg) -> int:
    df = spark.read.parquet(os.path.join(cfg.gold_path, "weekly_component"))
    return df.agg(F.sum("complaints")).first()[0]


def test_rerun_of_same_batch_is_skipped(spark, cfg, log, tmp_path):
    path = write_batch(tmp_path / "2025-01-13.tsv", [raw_row() for _ in range(5)])
    first = run_batch(spark, cfg, path, log)
    second = run_batch(spark, cfg, path, log)
    assert (first["status"], second["status"]) == ("SUCCEEDED", "SKIPPED")
    assert spark.read.parquet(cfg.events_path).count() == 5
    assert _gold_total(spark, cfg) == 5


def test_forced_rerun_replaces_instead_of_appending(spark, cfg, log, tmp_path):
    rows = [raw_row() for _ in range(5)] + [raw_row(odino="")]
    path = write_batch(tmp_path / "2025-01-13.tsv", rows)
    run_batch(spark, cfg, path, log)
    run_batch(spark, cfg, path, log, force=True)
    assert spark.read.parquet(cfg.bronze_path).count() == 6
    assert spark.read.parquet(cfg.events_path).count() == 5
    assert spark.read.parquet(cfg.quarantine_path).count() == 1
    assert _gold_total(spark, cfg) == 5


def test_changed_content_under_same_batch_id_is_a_conflict(spark, cfg, log, tmp_path):
    path = tmp_path / "2025-01-13.tsv"
    write_batch(path, [raw_row() for _ in range(5)] + [raw_row(odino="")])
    run_batch(spark, cfg, str(path), log)

    write_batch(path, [raw_row() for _ in range(3)])  # upstream re-sent a different file
    with pytest.raises(BatchConflictError):
        run_batch(spark, cfg, str(path), log)

    run_batch(spark, cfg, str(path), log, force=True)
    assert spark.read.parquet(cfg.events_path).count() == 3
    # The new version has no bad rows, so the old quarantine partition is gone too.
    assert not os.path.exists(os.path.join(cfg.quarantine_path, "batch_id=2025-01-13"))


def test_complaint_redelivered_in_later_batch_is_counted_once(spark, cfg, log, tmp_path):
    repeated = raw_row()
    a = write_batch(tmp_path / "2025-01-13.tsv", [repeated, raw_row()])
    b = write_batch(tmp_path / "2025-01-20.tsv", [dict(repeated), raw_row(ldate="20250121", datea="20250121")])
    run_batch(spark, cfg, a, log)
    run_batch(spark, cfg, b, log)
    assert spark.read.parquet(cfg.events_path).count() == 4   # silver keeps both deliveries
    assert current_events(spark, cfg).count() == 3            # analysis sees one
    assert _gold_total(spark, cfg) == 3


def test_failed_batch_is_retried_without_force(spark, cfg, log, tmp_path):
    path = tmp_path / "2025-01-13.tsv"
    write_batch(path, [raw_row() for _ in range(3)] + [raw_row(odino="") for _ in range(2)])
    with pytest.raises(DataQualityError):
        run_batch(spark, cfg, str(path), log)
    assert Manifest(cfg.manifest_path).get("2025-01-13")["status"] == "FAILED"

    write_batch(path, [raw_row() for _ in range(3)])  # fixed upstream
    assert run_batch(spark, cfg, str(path), log)["status"] == "SUCCEEDED"
    assert spark.read.parquet(cfg.events_path).count() == 3
