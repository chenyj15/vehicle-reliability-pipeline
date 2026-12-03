"""SparkSession factory with the settings the pipeline depends on."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

PIPELINE_SETTINGS = {
    # Re-running a batch replaces only that batch's partition (idempotent writes).
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    # Keep batch_id partition values as strings; never infer dates or ints.
    "spark.sql.sources.partitionColumnTypeInference.enabled": "false",
    # Unparseable dates become null instead of raising; silver validates them.
    "spark.sql.legacy.timeParserPolicy": "CORRECTED",
    "spark.sql.session.timeZone": "UTC",
    "spark.ui.showConsoleProgress": "false",
}


def get_spark(
    app_name: str = "vrp",
    master: str | None = None,
    shuffle_partitions: int = 8,
) -> SparkSession:
    """Build (or reuse) a SparkSession.

    The master comes from the argument, then VRP_SPARK_MASTER, then whatever
    spark-submit provides (local[*] when run with plain `python`).
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = SparkSession.builder.appName(app_name)

    master = master or os.environ.get("VRP_SPARK_MASTER")
    if master:
        builder = builder.master(master)
    driver_memory = os.environ.get("VRP_DRIVER_MEMORY")
    if driver_memory:
        builder = builder.config("spark.driver.memory", driver_memory)

    for key, value in PIPELINE_SETTINGS.items():
        builder = builder.config(key, value)
    builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
