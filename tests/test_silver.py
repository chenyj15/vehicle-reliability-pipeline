"""Cleaning rules: duplicates, missing fields, invalid times, scope, normalisation."""

import os
from dataclasses import replace
from datetime import date

import pytest
from helpers import raw_row, reasons_of, write_batch

from vrp import bronze, silver


@pytest.fixture
def lenient(cfg):
    """Rule tests use mostly-bad batches, so disable the batch-level quality gate."""
    return replace(cfg, max_error_rate=1.0)


def _process(spark, cfg, tmp_path, rows, batch_id="b1"):
    path = write_batch(tmp_path / f"{batch_id}.tsv", rows)
    bronze_df = bronze.ingest(spark, cfg, path, batch_id)
    stats = silver.process(spark, cfg, bronze_df, batch_id)
    events = spark.read.parquet(cfg.events_path).collect() if stats["rows_events"] else []
    return stats, events


def test_exact_duplicate_rows_are_counted_once(spark, lenient, tmp_path):
    row = raw_row()
    stats, events = _process(spark, lenient, tmp_path, [row, dict(row)])
    assert stats["rows_events"] == 1
    assert stats["rows_duplicate"] == 1
    assert reasons_of(spark, lenient) == ["DUPLICATE_IN_BATCH"]


def test_one_complaint_citing_two_components_gives_two_events(spark, lenient, tmp_path):
    a = raw_row(compdesc="ELECTRICAL SYSTEM:12V/24V/48V BATTERY")
    b = raw_row(odino=a["odino"], compdesc="ELECTRICAL SYSTEM:WIRING")
    stats, events = _process(spark, lenient, tmp_path, [a, b])
    assert stats["rows_events"] == 2
    assert {e["odino"] for e in events} == {a["odino"]}
    assert len({e["event_key"] for e in events}) == 2


def test_missing_keys_are_quarantined(spark, lenient, tmp_path):
    rows = [raw_row(odino=""), raw_row(compdesc="   "), raw_row()]
    stats, _ = _process(spark, lenient, tmp_path, rows)
    assert stats["rows_events"] == 1
    assert set(reasons_of(spark, lenient)) == {"MISSING_ODINO", "MISSING_COMPONENT"}


@pytest.mark.parametrize(
    "ldate, reason",
    [
        ("20251340", "INVALID_RECEIVED_DATE"),   # month 13
        ("2025-01-15", "INVALID_RECEIVED_DATE"), # wrong format
        ("", "INVALID_RECEIVED_DATE"),
        ("20990101", "FUTURE_RECEIVED_DATE"),
    ],
)
def test_unusable_received_date_is_quarantined(spark, lenient, tmp_path, ldate, reason):
    stats, _ = _process(spark, lenient, tmp_path, [raw_row(ldate=ldate), raw_row()])
    assert stats["rows_events"] == 1
    assert reason in reasons_of(spark, lenient)


@pytest.mark.parametrize(
    "faildate, flag",
    [
        ("20250230", "INVALID_FAIL_DATE"),       # Feb 30
        ("20250301", "FAIL_AFTER_RECEIVED"),     # received 2025-01-15
        ("19000101", "FAIL_DATE_TOO_OLD"),
    ],
)
def test_bad_failure_date_is_flagged_not_dropped(spark, lenient, tmp_path, faildate, flag):
    stats, events = _process(spark, lenient, tmp_path, [raw_row(faildate=faildate)])
    assert stats["rows_events"] == 1
    assert flag in events[0]["dq_flags"]
    assert events[0]["fail_date"] is None
    assert events[0]["received_date"] == date(2025, 1, 15)


def test_invalid_model_year_is_flagged_and_nulled(spark, lenient, tmp_path):
    _, events = _process(spark, lenient, tmp_path, [raw_row(yeartxt="9999")])
    assert events[0]["model_year"] is None
    assert "INVALID_MODEL_YEAR" in events[0]["dq_flags"]


def test_non_vehicle_rows_are_out_of_scope_not_errors(spark, cfg, tmp_path):
    rows = [raw_row(prod_type="T", compdesc="TIRES:TREAD/BELT")] + [raw_row() for _ in range(2)]
    stats, _ = _process(spark, cfg, tmp_path, rows)  # default gate: would fail if counted as errors
    assert stats["rows_out_of_scope"] == 1
    assert stats["error_rate"] == 0.0
    assert stats["rows_events"] == 2


def test_every_bronze_row_is_accounted_for(spark, lenient, tmp_path):
    dup = raw_row()
    rows = [dup, dict(dup), raw_row(odino=""), raw_row(ldate="bad"), raw_row(prod_type="E"), raw_row()]
    stats, _ = _process(spark, lenient, tmp_path, rows)
    assert stats["rows_in"] == 6
    assert stats["rows_in"] == stats["rows_events"] + stats["rows_quarantine"]


def test_normalisation(spark, lenient, tmp_path):
    row = raw_row(maketxt="  acme ", modeltxt="roadster  ", compdesc="power train : automatic transmission")
    _, events = _process(spark, lenient, tmp_path, [row])
    e = events[0]
    assert (e["make"], e["model"]) == ("ACME", "ROADSTER")
    assert e["component"] == "POWER TRAIN:AUTOMATIC TRANSMISSION"
    assert e["component_group"] == "POWER TRAIN"
    assert e["received_week"] == date(2025, 1, 13)  # Monday of the week of 2025-01-15
    assert e["plant_code"] == "A"                     # 11th VIN character
    assert e["report_lag_days"] == 5


def test_quality_gate_fails_batch_and_writes_no_events(spark, cfg, tmp_path):
    rows = [raw_row() for _ in range(3)] + [raw_row(odino="") for _ in range(2)]  # 40% errors
    path = write_batch(tmp_path / "b1.tsv", rows)
    bronze_df = bronze.ingest(spark, cfg, path, "b1")
    with pytest.raises(silver.DataQualityError, match="40.0%"):
        silver.process(spark, cfg, bronze_df, "b1")
    assert not os.path.exists(os.path.join(cfg.events_path, "batch_id=b1"))
    assert reasons_of(spark, cfg) == ["MISSING_ODINO", "MISSING_ODINO"]  # kept for investigation
