"""Split a full NHTSA complaint file into one backfill batch plus weekly batches.

    python scripts/split_into_batches.py \
        --input data/raw/FLAT_CMPL.txt --out data/batches \
        --backfill-through 2025-12-28 --weeks 12

Rows received on or before --backfill-through (a Sunday) go to
batch=<date>-backfill; later rows go to one batch per received week,
batch=<monday>. Rows with an unparseable or future received date go to the
backfill batch, where the pipeline quarantines them. Output keeps the original tab-delimited
layout, so the pipeline reads a batch exactly like the raw download.

Replaying the batches in name order simulates the team receiving data weekly.
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta

from pyspark.sql import functions as F

from vrp.bronze import read_raw
from vrp.spark import get_spark


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True, help="FLAT_CMPL.txt (or a directory of them)")
    p.add_argument("--out", default="data/batches")
    p.add_argument("--backfill-through", required=True, type=date.fromisoformat, help="a Sunday, YYYY-MM-DD")
    p.add_argument("--weeks", type=int, help="only write this many weekly batches after the backfill")
    p.add_argument("--encoding", default="ISO-8859-1")
    args = p.parse_args()

    cutoff: date = args.backfill_through
    if cutoff.weekday() != 6:
        p.error("--backfill-through must be a Sunday so weekly batches start on Monday")

    spark = get_spark("vrp-split")
    raw = read_raw(spark, args.input, args.encoding)

    ldate = F.regexp_replace("ldate", r"\s", "")
    received = F.when(ldate.rlike("^[0-9]{8}$"), F.try_to_timestamp(ldate, F.lit("yyyyMMdd")).cast("date"))
    # Rows that cannot be placed on the weekly timeline (unparseable or future
    # received date) go to the backfill batch, where silver quarantines them.
    in_backfill = received.isNull() | (received <= F.lit(cutoff)) | (received > F.current_date())
    batch = F.when(in_backfill, F.lit(f"{cutoff.isoformat()}-backfill")).otherwise(
        F.date_format(F.date_trunc("week", received), "yyyy-MM-dd")
    )
    df = raw.withColumn("batch", batch)
    if args.weeks:
        last_day = cutoff + timedelta(weeks=args.weeks)
        df = df.where(in_backfill | (received <= F.lit(last_day)))

    (
        df.repartition("batch")
        .write.mode("overwrite")
        .partitionBy("batch")
        .option("sep", "\t")
        .option("quote", "")
        .option("escapeQuotes", False)
        .option("nullValue", "")
        .option("emptyValue", "")
        .option("encoding", args.encoding)
        .csv(args.out)
    )
    counts = df.groupBy("batch").count().orderBy("batch").collect()
    for row in counts:
        print(f"{row['batch']}\t{row['count']}")
    spark.stop()


if __name__ == "__main__":
    main()
