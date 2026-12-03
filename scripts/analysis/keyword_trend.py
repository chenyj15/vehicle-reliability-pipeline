"""Weekly complaint counts for a cohort, with keyword hits in the complaint text,
plus a breakdown of one focus week.

    python scripts/analysis/keyword_trend.py --out jeep_wrangler_2025_ota \
        --make JEEP --model WRANGLER --since 2025-09-01 --until 2025-11-30 \
        --pattern update=UPDATE --pattern mentions_4xe=4XE \
        --focus-week 2025-10-06 --focus-pattern update

Patterns are case-insensitive regular expressions matched against the complaint
text (counted once per complaint). --samples N prints N example texts to the
terminal only; texts are never written to docs/results.
"""

from __future__ import annotations

import argparse
import os
import shlex
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(__file__))
from _common import load_complaints, parse_date, to_markdown, write_result  # noqa: E402

COLUMNS = ["make", "model", "model_year", "received_week", "received_date", "fail_date",
           "report_lag_days", "vin11", "crash", "injured", "complaint_text"]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--make", action="append", required=True)
    p.add_argument("--model", action="append")
    p.add_argument("--since", required=True, type=parse_date)
    p.add_argument("--until", type=parse_date)
    p.add_argument("--min-model-year", type=int)
    p.add_argument("--freq", choices=["week", "month"], default="week")
    p.add_argument("--pattern", action="append", default=[], help="NAME=REGEX")
    p.add_argument("--focus-week", type=parse_date)
    p.add_argument("--focus-pattern", help="restrict the focus breakdown to complaints matching this pattern")
    p.add_argument("--samples", type=int, default=0)
    p.add_argument("--out", required=True)
    args = p.parse_args()

    filters = [("make", "in", [m.upper() for m in args.make]), ("received_week", ">=", args.since)]
    if args.until:
        filters.append(("received_week", "<=", args.until))
    if args.model:
        filters.append(("model", "in", [m.upper() for m in args.model]))
    if args.min_model_year:
        filters.append(("model_year", ">=", args.min_model_year))
    df = load_complaints(filters, COLUMNS)

    text = df["complaint_text"].fillna("")
    patterns = dict(item.split("=", 1) for item in args.pattern)
    for name, regex in patterns.items():
        df[name] = text.str.contains(regex, case=False, regex=True)

    if args.freq == "month":
        df["period"] = pd.to_datetime(df["received_date"]).dt.to_period("M").astype(str)
    else:
        df["period"] = df["received_week"]
    period_col = "received_month" if args.freq == "month" else "received_week"
    weekly = (df.groupby("period").agg(complaints=("odino", "count"), **{n: (n, "sum") for n in patterns})
              .rename_axis(period_col))
    for name in patterns:
        weekly[f"{name}_pct"] = (weekly[name] / weekly["complaints"] * 100).round(1)
    sections = [(f"Complaints per received {args.freq}", to_markdown(weekly, index=True))]

    f = df[df["received_week"] == args.focus_week] if args.focus_week else df
    label = f"week of {args.focus_week}" if args.focus_week else "whole range"
    if args.focus_pattern:
        f = f[f[args.focus_pattern]]
        label += f", complaints matching `{args.focus_pattern}`"

    if args.samples:  # manual precision check: random sample, fixed seed, terminal only
        sample = f.sample(n=min(args.samples, len(f)), random_state=1)
        print(f"--- {len(sample)} random sample texts of {len(f)} ({label}); terminal only ---")
        for _, r in sample.iterrows():
            print("-", r["received_date"], r["model"], r["model_year"], "|", (r["complaint_text"] or "")[:200])

    if args.focus_week:
        lag = f["report_lag_days"].describe(percentiles=[0.25, 0.5, 0.75])
        fail_month = pd.to_datetime(f["fail_date"]).dt.to_period("M").astype(str).value_counts().sort_index()
        body = (
            f"Complaints: **{len(f)}**; with crash: {int(f['crash'].sum())}; "
            f"with injury: {int((f['injured'] > 0).sum())}\n\n"
            + "By model:\n\n" + to_markdown(f["model"].value_counts().rename_axis("model").reset_index(name="complaints"))
            + "\nBy model year:\n\n" + to_markdown(
                f["model_year"].value_counts().sort_index().rename_axis("model_year").reset_index(name="complaints"))
            + "\nBy VIN pattern (first 8 characters, top 8):\n\n" + to_markdown(
                f["vin11"].str[:8].value_counts().head(8).rename_axis("vin_prefix").reset_index(name="complaints"))
            + "\nBy received date:\n\n" + to_markdown(
                f["received_date"].value_counts().sort_index().rename_axis("received_date").reset_index(name="complaints"))
            + "\nBy failure month (where a valid failure date exists):\n\n" + to_markdown(
                fail_month.rename_axis("fail_month").reset_index(name="complaints"))
            + "\nReport lag (days from failure to complaint):\n\n" + to_markdown(
                lag.round(1).rename_axis("stat").reset_index(name="days"))
        )
        sections.append((f"Focus: {label}", body))

    write_result(args.out, f"Keyword trend: {', '.join(args.make)} {', '.join(args.model or [])}".strip(),
                 "python " + " ".join(shlex.quote(a) for a in sys.argv), sections)


if __name__ == "__main__":
    main()
