"""Idempotent Parquet writes keyed by batch_id partitions."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

PARTITION_COL = "batch_id"


def delete_partition(spark: SparkSession, path: str, batch_id: str) -> None:
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(f"{path}/{PARTITION_COL}={batch_id}")
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(hadoop_path):
        fs.delete(hadoop_path, True)


def replace_partition(spark: SparkSession, df: DataFrame, path: str, batch_id: str) -> None:
    """Replace exactly one batch partition and leave every other batch untouched.

    Uses dynamic partition overwrite. An empty result deletes the partition, so a
    rerun that now produces zero rows (e.g. no quarantined records) does not
    leave the previous run's rows behind.
    """
    if df.isEmpty():
        delete_partition(spark, path, batch_id)
        return
    df.write.mode("overwrite").partitionBy(PARTITION_COL).parquet(path)


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    return hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(hadoop_path)
