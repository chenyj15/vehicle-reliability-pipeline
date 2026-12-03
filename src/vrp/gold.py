"""Gold: analysis tables rebuilt from silver with Spark SQL.

Gold is a pure function of silver, so it is recomputed in full on every run and
is idempotent by construction. At ~2M rows this takes seconds; incremental
recompute of only the affected weeks is a later optimisation.
"""

from __future__ import annotations

import os
from importlib import resources

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from vrp.config import Config
from vrp.storage import path_exists

# table name -> grouping columns (the table's grain besides the week)
GOLD_TABLES: dict[str, list[str]] = {
    "weekly_component": ["component_group"],
    "weekly_cohort": ["make", "model", "model_year", "component_group"],
}


def current_events(spark: SparkSession, cfg: Config) -> DataFrame:
    """Silver de-duplicated across batches: one row per event_key.

    Silver is append-by-batch, so the same complaint can arrive in two batches
    (NHTSA re-delivers updated records). The newest date_added wins, then the
    later batch_id.
    """
    events = spark.read.parquet(cfg.events_path)
    w = Window.partitionBy("event_key").orderBy(
        F.col("date_added").desc_nulls_last(), F.col("batch_id").desc()
    )
    return events.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def render_sql(name: str, cfg: Config, dims: list[str]) -> str:
    template = resources.files("vrp").joinpath("sql", f"{name}.sql").read_text()
    return template.format(
        dims=", ".join(dims),
        baseline_weeks=cfg.baseline_weeks,
        z_threshold=cfg.z_threshold,
        min_complaints=cfg.min_complaints,
    )


def build(spark: SparkSession, cfg: Config, log=None, export_csv: bool = False) -> dict:
    if not path_exists(spark, cfg.events_path):
        if log:
            log.event("gold_skipped", reason="no silver events yet")
        return {}

    current_events(spark, cfg).createOrReplaceTempView("current_events")
    counts = {}
    for table, dims in GOLD_TABLES.items():
        df = spark.sql(render_sql("weekly_metrics", cfg, dims))
        out = os.path.join(cfg.gold_path, table)
        df.write.mode("overwrite").parquet(out)
        written = spark.read.parquet(out)
        counts[table] = {
            "rows": written.count(),
            "anomalies": written.where("is_anomaly").count(),
        }
        if export_csv:  # for Tableau, which cannot read Parquet directly
            (
                written.coalesce(1)
                .write.mode("overwrite")
                .option("header", True)
                .csv(os.path.join(cfg.exports_path, table))
            )
    if log:
        log.event("gold_summary", tables=counts)
    return counts
