"""Full replay on the synthetic sample: the injected signal is found, reruns change nothing."""

import json
import os

import pytest
from helpers import reasons_of
from pyspark.sql import functions as F

from vrp import sample_data
from vrp.gold import current_events
from vrp.manifest import Manifest
from vrp.pipeline import replay, run_batch
from vrp.silver import DataQualityError


def _snapshot(spark, cfg, table):
    rows = spark.read.parquet(os.path.join(cfg.gold_path, table)).collect()
    return sorted(repr(r) for r in rows)


def test_sample_replay_finds_signal_and_rerun_is_a_noop(spark, cfg, log, tmp_path):
    sample_dir = tmp_path / "sample"
    sample_data.generate(str(sample_dir))

    results = replay(spark, cfg, str(sample_dir), log)
    assert [r["status"] for r in results] == ["SUCCEEDED"] * 4

    cohort = spark.read.parquet(os.path.join(cfg.gold_path, "weekly_cohort"))
    top = cohort.where("week_start = DATE'2026-01-12'").orderBy(F.desc("z_score")).first()
    assert (top["make"], top["model"], top["model_year"], top["component_group"]) == (
        "MERIDIAN", "VOLT", 2023, "ELECTRICAL SYSTEM",
    )
    assert top["is_anomaly"]

    expected = {
        "DUPLICATE_IN_BATCH", "MISSING_ODINO", "MISSING_COMPONENT", "INVALID_RECEIVED_DATE",
        "FUTURE_RECEIVED_DATE", "MISSING_PROD_TYPE", "NOT_VEHICLE_RECORD",
    }
    assert expected <= set(reasons_of(spark, cfg))

    events = current_events(spark, cfg)
    assert events.count() == events.select("event_key").distinct().count()
    assert spark.read.parquet(cfg.events_path).count() == events.count() + 1  # one redelivery

    before = {t: _snapshot(spark, cfg, t) for t in ("weekly_component", "weekly_cohort")}
    assert all(r["status"] == "SKIPPED" for r in replay(spark, cfg, str(sample_dir), log))
    assert all(r["status"] == "SUCCEEDED" for r in replay(spark, cfg, str(sample_dir), log, force=True))
    after = {t: _snapshot(spark, cfg, t) for t in ("weekly_component", "weekly_cohort")}
    assert before == after


def test_broken_batch_trips_quality_gate_and_is_traceable_in_logs(spark, cfg, log, tmp_path):
    path = sample_data.generate_broken(str(tmp_path / "broken"))
    with pytest.raises(DataQualityError):
        run_batch(spark, cfg, path, log)

    assert Manifest(cfg.manifest_path).get("2026-01-19")["status"] == "FAILED"
    assert not os.path.exists(os.path.join(cfg.events_path, "batch_id=2026-01-19"))

    records = [json.loads(line) for line in open(cfg.log_file)]
    failed = [r for r in records if r["event"] == "stage_end" and r["status"] == "FAILED"]
    assert failed and failed[0]["stage"] == "silver"
    assert failed[0]["error_type"] == "DataQualityError"
    assert {r["run_id"] for r in records} == {log.run_id}
    reasons = {r["reason"] for r in records if r["event"] == "quarantine_summary"}
    assert "INVALID_RECEIVED_DATE" in reasons
