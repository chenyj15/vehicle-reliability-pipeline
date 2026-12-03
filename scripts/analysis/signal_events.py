"""Group flagged gold cells into signal events.

One real-world problem usually shows up as several flagged cells, because owners
file the same issue under different component groups and model years. This
script collapses flags into:
  - model events:  (week, make, model)  -> model years and component groups involved
  - make events:   (week, make)         -> models involved (cross-model patterns)

    python scripts/analysis/signal_events.py --since 2026-09-07 --out signal_events_recent
"""

from __future__ import annotations

import argparse
import os
import shlex
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(__file__))
from _common import GOLD_PATH, to_markdown, write_result  # noqa: E402


def _years(s: pd.Series) -> str:
    return ",".join(str(int(y)) for y in sorted(s.dropna().unique()))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--since", required=True)
    p.add_argument("--until")
    p.add_argument("--make", action="append")
    p.add_argument("--model", action="append")
    p.add_argument("--min-model-year", type=int)
    p.add_argument("--top", type=int, default=20)
    p.add_argument("--list-cells", action="store_true", help="also list every flagged cell")
    p.add_argument("--out", default="signal_events")
    args = p.parse_args()

    g = pd.read_parquet(os.path.join(GOLD_PATH, "weekly_cohort"))
    g["week_start"] = pd.to_datetime(g["week_start"])
    window = g[g["week_start"] >= args.since]
    if args.until:
        window = window[window["week_start"] <= args.until]
    if args.make:
        window = window[window["make"].isin([m.upper() for m in args.make])]
    if args.model:
        window = window[window["model"].isin([m.upper() for m in args.model])]
    if args.min_model_year:
        window = window[window["model_year"] >= args.min_model_year]
    flags = window[window["is_anomaly"]]

    model_events = (
        flags.groupby(["week_start", "make", "model"])
        .agg(model_years=("model_year", _years),
             component_groups=("component_group", lambda s: "; ".join(sorted(s.unique()))),
             flagged_cells=("z_score", "size"),
             max_z=("z_score", "max"),
             largest_cell=("complaints", "max"))
        .reset_index().sort_values("max_z", ascending=False).head(args.top)
    )
    make_events = (
        flags.groupby(["week_start", "make"])
        .agg(models=("model", lambda s: ", ".join(sorted(s.unique()))),
             flagged_cells=("z_score", "size"), max_z=("z_score", "max"))
        .reset_index()
        .query("flagged_cells >= 3")
        .sort_values(["flagged_cells", "max_z"], ascending=False)
    )
    overview = pd.DataFrame([{
        "weeks": window["week_start"].nunique(),
        "cells_evaluated": len(window),
        "cells_flagged": len(flags),
        "model_events": flags.groupby(["week_start", "make", "model"]).ngroups,
    }])

    sections = [("Overview", to_markdown(overview)),
                (f"Top {args.top} model events (week x make x model)", to_markdown(model_events)),
                ("Cross-model events (same make and week, 3+ flagged cells)", to_markdown(make_events))]
    if args.list_cells:
        cells = flags.sort_values("week_start")[
            ["week_start", "make", "model", "model_year", "component_group", "complaints", "baseline_mean", "z_score"]]
        sections.append(("All flagged cells", to_markdown(cells)))

    write_result(
        args.out,
        f"Signal events, weeks from {args.since}" + (f" to {args.until}" if args.until else ""),
        "python " + " ".join(shlex.quote(a) for a in sys.argv),
        sections,
    )


if __name__ == "__main__":
    main()
