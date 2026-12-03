"""Bronze: land a raw batch unchanged (all strings) plus lineage columns."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vrp.config import Config
from vrp.schema import RAW_COLUMNS, RAW_SCHEMA
from vrp.storage import replace_partition


def read_raw(spark: SparkSession, path: str, encoding: str = "ISO-8859-1") -> DataFrame:
    """Read NHTSA tab-delimited complaint text with the explicit schema."""
    return (
        spark.read.schema(RAW_SCHEMA)
        .option("sep", "\t")
        .option("header", "false")
        .option("quote", "")         # the file is not quoted; free text contains stray quotes
        .option("mode", "PERMISSIVE")
        .option("encoding", encoding)
        .csv(path)
    )


def ingest(spark: SparkSession, cfg: Config, input_path: str, batch_id: str) -> DataFrame:
    """Write the batch to bronze (replacing any earlier copy) and return it."""
    row_hash = F.sha2(
        F.concat_ws("\u001f", *[F.coalesce(F.col(c), F.lit("")) for c in RAW_COLUMNS]), 256
    )
    df = (
        read_raw(spark, input_path, cfg.encoding)
        .withColumn("raw_row_hash", row_hash)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("batch_id", F.lit(batch_id))
    )
    replace_partition(spark, df, cfg.bronze_path, batch_id)
    return spark.read.parquet(cfg.bronze_path).where(F.col("batch_id") == batch_id)
