"""Silver: typed, validated, de-duplicated events plus a quarantine table.

Grain of fact_complaint_component: one row per (ODINO, cited component).
NHTSA writes one row per component a complaint cites, so ODINO alone is not
unique. event_key = sha256(odino || component).

Two kinds of rule:
- Hard errors: the row cannot be placed on the timeline or keyed. It goes to
  quarantine with reason codes and is never counted.
- Soft flags: the row is a valid complaint but a secondary field is bad. The
  field is nulled, the code is added to dq_flags and the event is kept.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from vrp.config import Config
from vrp.storage import delete_partition, replace_partition

OUT_OF_SCOPE = "NOT_VEHICLE_RECORD"      # tires, equipment, child seats: excluded, not an error
DUPLICATE = "DUPLICATE_IN_BATCH"

EVENT_COLUMNS = [
    "event_key", "odino", "cmplid", "component", "component_group",
    "manufacturer", "make", "model", "model_year", "vin11", "plant_code",
    "received_date", "received_week", "fail_date", "fail_week", "report_lag_days",
    "miles", "crash", "fire", "injured", "deaths", "state", "complaint_text",
    "dq_flags", "date_added", "ingest_ts", "source_file", "raw_row_hash", "batch_id",
]

QUARANTINE_COLUMNS = [
    "reasons", "odino", "cmplid", "component", "make", "model", "model_year_raw",
    "ldate_raw", "faildate_raw", "prod_type", "dq_flags",
    "ingest_ts", "source_file", "raw_row_hash", "batch_id",
]


class DataQualityError(RuntimeError):
    """The batch's hard-error rate is above the configured gate."""


# ---- column helpers ---------------------------------------------------------

def _clean(name: str) -> Column:
    """Strip all surrounding whitespace (including \\r) and turn '' into null."""
    value = F.regexp_replace(F.col(name), r"^\s+|\s+$", "")
    return F.when(value != "", value)


def _int(name: str) -> Column:
    value = _clean(name)
    return F.when(value.rlike(r"^[0-9]{1,9}$"), value.cast("int"))


def _date(name: str) -> Column:
    value = _clean(name)
    return F.when(
        value.rlike(r"^[0-9]{8}$"), F.try_to_timestamp(value, F.lit("yyyyMMdd")).cast("date")
    )


def _is(condition: Column) -> Column:
    """Null-safe boolean: null counts as False."""
    return F.coalesce(condition, F.lit(False))


def _codes(rules: list[tuple[Column, str]]) -> Column:
    """Array of reason codes for every rule whose condition is true."""
    tagged = F.array(*[F.when(_is(cond), F.lit(code)) for cond, code in rules])
    return F.filter(tagged, lambda c: c.isNotNull())


# ---- transformation -----------------------------------------------------------

def standardize(bronze: DataFrame, as_of: date | None = None) -> DataFrame:
    """Type, normalise and tag every bronze row. Adds hard_reasons and dq_flags."""
    as_of_col = F.lit(as_of) if as_of else F.current_date()

    df = bronze.select(
        _clean("odino").alias("odino"),
        _clean("cmplid").alias("cmplid"),
        F.upper(_clean("mfr_name")).alias("manufacturer"),
        F.upper(_clean("maketxt")).alias("make"),
        F.upper(_clean("modeltxt")).alias("model"),
        _clean("yeartxt").alias("model_year_raw"),
        F.regexp_replace(F.upper(_clean("compdesc")), r"\s*:\s*", ":").alias("component"),
        _clean("ldate").alias("ldate_raw"),
        _clean("faildate").alias("faildate_raw"),
        _clean("miles").alias("miles_raw"),
        _date("ldate").alias("received_date"),
        _date("faildate").alias("fail_date_parsed"),
        _date("datea").alias("date_added"),
        _int("miles").alias("miles_parsed"),
        F.coalesce(_int("injured"), F.lit(0)).alias("injured"),
        F.coalesce(_int("deaths"), F.lit(0)).alias("deaths"),
        _is(F.upper(_clean("crash")) == "Y").alias("crash"),
        _is(F.upper(_clean("fire")) == "Y").alias("fire"),
        F.upper(_clean("vin")).alias("vin11"),
        F.upper(_clean("state")).alias("state"),
        F.upper(_clean("prod_type")).alias("prod_type"),
        _clean("cdescr").alias("complaint_text"),
        "ingest_ts", "source_file", "raw_row_hash", "batch_id",
    )

    year = F.when(F.col("model_year_raw").rlike(r"^[0-9]{4}$"), F.col("model_year_raw").cast("int"))
    df = df.withColumn(
        "model_year",
        F.when(_is((year >= 1949) & (year <= F.year("received_date") + 2)), year),
    )

    fd, rd = F.col("fail_date_parsed"), F.col("received_date")
    fail_unparseable = F.col("faildate_raw").isNotNull() & fd.isNull()
    fail_after_received = _is(fd > rd)
    fail_too_old = _is(fd < F.lit(date(1950, 1, 1)))
    fail_before_my = _is(fd < F.make_date(F.col("model_year") - 1, F.lit(1), F.lit(1)))
    miles_bad = _is(
        (F.col("miles_raw").isNotNull() & F.col("miles_parsed").isNull())
        | (F.col("miles_parsed") > 1_000_000)
    )

    df = df.withColumn(
        "dq_flags",
        _codes([
            (fail_unparseable, "INVALID_FAIL_DATE"),
            (fail_after_received, "FAIL_AFTER_RECEIVED"),
            (fail_too_old, "FAIL_DATE_TOO_OLD"),
            (fail_before_my, "FAIL_BEFORE_MODEL_YEAR"),
            (F.col("model_year_raw").isNotNull() & F.col("model_year").isNull(), "INVALID_MODEL_YEAR"),
            (miles_bad, "INVALID_MILES"),
        ]),
    )

    fail_ok = fd.isNotNull() & ~fail_after_received & ~fail_too_old & ~fail_before_my
    df = (
        df.withColumn("fail_date", F.when(fail_ok, fd))
        .withColumn("miles", F.when(~miles_bad, F.col("miles_parsed")))
        .withColumn("component_group", F.split("component", ":").getItem(0))
        .withColumn("plant_code", F.when(F.length("vin11") == 11, F.substring("vin11", 11, 1)))
        .withColumn("received_week", F.to_date(F.date_trunc("week", "received_date")))
        .withColumn("fail_week", F.to_date(F.date_trunc("week", "fail_date")))
        .withColumn("report_lag_days", F.datediff("received_date", "fail_date"))
        .withColumn("event_key", F.sha2(F.concat_ws("||", "odino", "component"), 256))
    )

    return df.withColumn(
        "hard_reasons",
        _codes([
            (F.col("odino").isNull(), "MISSING_ODINO"),
            (F.col("component").isNull(), "MISSING_COMPONENT"),
            (F.col("received_date").isNull(), "INVALID_RECEIVED_DATE"),
            (F.col("received_date") > as_of_col, "FUTURE_RECEIVED_DATE"),
            (F.col("prod_type").isNull(), "MISSING_PROD_TYPE"),
            (F.col("prod_type") != "V", OUT_OF_SCOPE),
        ]),
    )


def split_events(std: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (events, quarantine). Duplicate event_keys within the batch go to quarantine."""
    invalid = std.where(F.size("hard_reasons") > 0)
    valid = std.where(F.size("hard_reasons") == 0)

    # Deterministic winner: newest date_added, then highest cmplid, then row hash.
    w = Window.partitionBy("event_key").orderBy(
        F.col("date_added").desc_nulls_last(),
        F.col("cmplid").desc_nulls_last(),
        F.col("raw_row_hash"),
    )
    ranked = valid.withColumn("_rn", F.row_number().over(w))
    events = ranked.where("_rn = 1").select(*EVENT_COLUMNS)
    duplicates = ranked.where("_rn > 1").drop("_rn").withColumn("hard_reasons", F.array(F.lit(DUPLICATE)))

    quarantine = (
        invalid.unionByName(duplicates)
        .withColumnRenamed("hard_reasons", "reasons")
        .select(*QUARANTINE_COLUMNS)
    )
    return events, quarantine


def process(
    spark: SparkSession,
    cfg: Config,
    bronze: DataFrame,
    batch_id: str,
    log=None,
    as_of: date | None = None,
) -> dict:
    """Validate one bronze batch, write quarantine and (if the gate passes) events."""
    std = standardize(bronze, as_of).cache()
    try:
        rows_in = std.count()
        error_rows = std.where(F.exists("hard_reasons", lambda r: r != OUT_OF_SCOPE)).count()
        error_rate = round(error_rows / rows_in, 4) if rows_in else 0.0

        events, quarantine = split_events(std)
        replace_partition(spark, quarantine, cfg.quarantine_path, batch_id)

        reason_counts = {
            r["reason"]: r["count"]
            for r in quarantine.select(F.explode("reasons").alias("reason")).groupBy("reason").count().collect()
        }
        if log:
            for reason, count in sorted(reason_counts.items()):
                log.event("quarantine_summary", batch_id=batch_id, reason=reason, count=count)

        if error_rate > cfg.max_error_rate:
            # A failed batch contributes nothing downstream.
            delete_partition(spark, cfg.events_path, batch_id)
            raise DataQualityError(
                f"batch {batch_id}: hard-error rate {error_rate:.1%} exceeds gate "
                f"{cfg.max_error_rate:.0%} ({error_rows}/{rows_in} rows). Reasons: {reason_counts}"
            )

        replace_partition(spark, events, cfg.events_path, batch_id)
        rows_events = spark.read.parquet(cfg.events_path).where(F.col("batch_id") == batch_id).count()
        rows_quarantine = quarantine.count()
        return {
            "rows_in": rows_in,
            "rows_events": rows_events,
            "rows_quarantine": rows_quarantine,
            "rows_duplicate": reason_counts.get(DUPLICATE, 0),
            "rows_out_of_scope": reason_counts.get(OUT_OF_SCOPE, 0),
            "error_rate": error_rate,
            "reasons": reason_counts,
        }
    finally:
        std.unpersist()
