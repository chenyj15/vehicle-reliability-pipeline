"""Builders for raw NHTSA-format rows and batch files used across tests."""

from __future__ import annotations

from datetime import date, timedelta
from itertools import count
from pathlib import Path

from pyspark.sql import functions as F

from vrp.schema import RAW_COLUMNS

_odino = count(10_000_001)

DEFAULTS = {
    "cmplid": "1",
    "mfr_name": "ACME MOTORS",
    "maketxt": "ACME",
    "modeltxt": "ROADSTER",
    "yeartxt": "2022",
    "crash": "N",
    "faildate": "20250110",
    "fire": "N",
    "injured": "0",
    "deaths": "0",
    "compdesc": "ELECTRICAL SYSTEM:12V/24V/48V BATTERY",
    "state": "IL",
    "vin": "1AC12345XNA",
    "datea": "20250120",
    "ldate": "20250115",
    "miles": "12000",
    "cdescr": "TEST COMPLAINT",
    "prod_type": "V",
}


def raw_row(**overrides) -> dict:
    row = {**DEFAULTS, "odino": str(next(_odino))}
    row.update(overrides)
    return row


def write_batch(path: Path, rows: list[dict], n_columns: int = len(RAW_COLUMNS)) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    cols = RAW_COLUMNS[:n_columns]
    path.write_text("".join("\t".join(r.get(c, "") for c in cols) + "\n" for r in rows))
    return str(path)


def weekly_rows(week_counts: list[int], start: date = date(2025, 1, 6), **overrides) -> list[dict]:
    """week_counts[i] distinct complaints received in week i (Monday + 1 day)."""
    rows = []
    for i, n in enumerate(week_counts):
        received = start + timedelta(weeks=i, days=1)
        for _ in range(n):
            rows.append(raw_row(
                ldate=received.strftime("%Y%m%d"),
                datea=received.strftime("%Y%m%d"),
                faildate=(received - timedelta(days=5)).strftime("%Y%m%d"),
                **overrides,
            ))
    return rows


def read_table(spark, path: str):
    return spark.read.parquet(path)


def count_where(spark, path: str, condition) -> int:
    return spark.read.parquet(path).where(condition).count()


def reasons_of(spark, cfg) -> list[str]:
    q = spark.read.parquet(cfg.quarantine_path)
    return [r["reason"] for r in q.select(F.explode("reasons").alias("reason")).collect()]
