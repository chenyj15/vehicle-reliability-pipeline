"""Weekly metrics, rolling baseline and anomaly flag."""

import os
from dataclasses import replace

from helpers import raw_row, weekly_rows, write_batch

from vrp.pipeline import run_batch

STEERING = "STEERING:ELECTRIC POWER ASSIST SYSTEM"


def _weekly_component(spark, cfg, log, tmp_path, rows, group="ELECTRICAL SYSTEM", **overrides):
    cfg = replace(cfg, **overrides)
    run_batch(spark, cfg, write_batch(tmp_path / "b1.tsv", rows), log)
    df = spark.read.parquet(os.path.join(cfg.gold_path, "weekly_component"))
    return df.where(df.component_group == group).orderBy("week_start").collect()


def test_complaint_citing_two_components_in_same_group_counts_once(spark, cfg, log, tmp_path):
    a = raw_row(compdesc="ELECTRICAL SYSTEM:12V/24V/48V BATTERY")
    b = raw_row(odino=a["odino"], compdesc="ELECTRICAL SYSTEM:WIRING")
    rows = _weekly_component(spark, cfg, log, tmp_path, [a, b, raw_row()])
    assert rows[0]["complaints"] == 2
    assert rows[0]["share_of_week"] == 1.0


def test_spike_after_steady_baseline_is_flagged(spark, cfg, log, tmp_path):
    rows = _weekly_component(spark, cfg, log, tmp_path, weekly_rows([2] * 10 + [20]))
    assert [r["is_anomaly"] for r in rows] == [False] * 10 + [True]
    spike = rows[-1]
    assert spike["baseline_mean"] == 2.0
    assert spike["baseline_std"] == 0.0
    assert spike["z_score"] == round(18 / 2 ** 0.5, 2)  # std floored at sqrt(mean)


def test_weeks_without_complaints_count_as_zero_in_baseline(spark, cfg, log, tmp_path):
    rows = _weekly_component(spark, cfg, log, tmp_path, weekly_rows([4, 0] * 5 + [4]))
    last = rows[-1]
    # Trailing 8 weeks were 4,0,4,0,4,0,4,0 -> mean 2.0 (AVG over existing rows would say 4.0).
    assert last["baseline_mean"] == 2.0
    assert last["complaints_4w"] == 8


def test_small_counts_are_not_flagged(spark, cfg, log, tmp_path):
    background = weekly_rows([3] * 10, compdesc=STEERING)  # establishes 10 weeks of history
    signal = weekly_rows([0] * 9 + [4])
    rows = _weekly_component(spark, cfg, log, tmp_path, background + signal, min_complaints=5)
    assert rows[-1]["z_score"] == 4.0 and not rows[-1]["is_anomaly"]


def test_same_small_count_is_flagged_when_threshold_allows(spark, cfg, log, tmp_path):
    background = weekly_rows([3] * 10, compdesc=STEERING)
    signal = weekly_rows([0] * 9 + [4])
    rows = _weekly_component(spark, cfg, log, tmp_path, background + signal, min_complaints=3)
    assert rows[-1]["is_anomaly"]


def test_no_flag_without_full_history(spark, cfg, log, tmp_path):
    rows = _weekly_component(spark, cfg, log, tmp_path, weekly_rows([1, 1, 30]))
    assert not any(r["is_anomaly"] for r in rows)
