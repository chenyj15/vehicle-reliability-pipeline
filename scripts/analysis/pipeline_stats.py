"""Run statistics for the last replay: rows per batch, quarantine reasons, stage durations.

    python scripts/analysis/pipeline_stats.py
"""

from __future__ import annotations

import glob
import json
import os
import sys
from collections import Counter

import pandas as pd

sys.path.insert(0, os.path.dirname(__file__))
from _common import MANIFEST_PATH, to_markdown, write_result  # noqa: E402


def main() -> None:
    records = [json.load(open(p)) for p in sorted(glob.glob(os.path.join(MANIFEST_PATH, "*.json")))]
    if not records:
        sys.exit(f"no manifest records under {MANIFEST_PATH}; run the pipeline first")

    batches = pd.DataFrame(records)[
        ["batch_id", "status", "rows_in", "rows_events", "rows_quarantine", "error_rate"]
    ]
    totals = batches[["rows_in", "rows_events", "rows_quarantine"]].sum()
    reasons: Counter = Counter()
    for r in records:
        reasons.update(r.get("reasons") or {})
    reason_df = pd.DataFrame(sorted(reasons.items(), key=lambda kv: -kv[1]), columns=["reason", "rows"])
    reason_df["share_of_input"] = (reason_df["rows"] / totals["rows_in"] * 100).round(3).astype(str) + "%"

    summary = pd.DataFrame([{
        "batches": len(batches),
        "rows_in": int(totals["rows_in"]),
        "events": int(totals["rows_events"]),
        "quarantined": int(totals["rows_quarantine"]),
        "hard_error_rows": int(sum(v for k, v in reasons.items()
                                   if k not in ("NOT_VEHICLE_RECORD", "DUPLICATE_IN_BATCH"))),
    }])

    sections = [("Totals", to_markdown(summary)), ("Per batch", to_markdown(batches)),
                ("Quarantine reasons", to_markdown(reason_df))]

    log_file = os.environ.get("VRP_LOG_FILE", "logs/pipeline.jsonl")
    if os.path.exists(log_file):
        lines = [json.loads(line) for line in open(log_file)]
        replays = [line["run_id"] for line in lines if line["event"] == "run_start" and line.get("command") == "replay"]
        if replays:
            run = [line for line in lines if line["run_id"] == replays[-1]]
            stages = pd.DataFrame([line for line in run if line["event"] == "stage_end"])
            stages["seconds"] = (stages["duration_ms"] / 1000).round(1)
            by_stage = stages.groupby("stage", as_index=False)["seconds"].sum()
            wall = (pd.to_datetime(run[-1]["ts"]) - pd.to_datetime(run[0]["ts"])).total_seconds()
            slowest = stages.sort_values("seconds", ascending=False)[["stage", "batch_id", "seconds"]].head(5)
            sections.append(("Runtime of the last replay", (
                f"run_id `{replays[-1]}`, wall clock {wall / 60:.1f} min\n\n"
                + to_markdown(by_stage) + "\nSlowest stages:\n\n" + to_markdown(slowest)
            )))

    write_result("pipeline_stats", "Pipeline run statistics", "python scripts/analysis/pipeline_stats.py", sections)


if __name__ == "__main__":
    main()
