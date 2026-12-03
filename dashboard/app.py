"""Engineer-facing dashboard over the gold tables (Plotly Dash).

    pip install -e ".[dashboard]"
    python dashboard/app.py            # http://localhost:8050

Reads Parquet from $VRP_WAREHOUSE/gold (default ./warehouse/gold).
Counts are complaints received per week. There is no fleet-size denominator yet,
so compare trends within a model, not levels across models.
"""

from __future__ import annotations

import os

import pandas as pd
import plotly.express as px
from dash import Dash, Input, Output, dash_table, dcc, html

GOLD = os.path.join(os.environ.get("VRP_WAREHOUSE", "warehouse"), "gold")
RECENT_WEEKS = 8
FLAG_COLUMNS = [
    "week_start", "make", "model", "model_year", "component_group",
    "complaints", "baseline_mean", "z_score", "crash_complaints", "injury_complaints",
]


def load(gold_dir: str = GOLD) -> tuple[pd.DataFrame, pd.DataFrame]:
    comp = pd.read_parquet(os.path.join(gold_dir, "weekly_component"))
    cohort = pd.read_parquet(os.path.join(gold_dir, "weekly_cohort"))
    for df in (comp, cohort):
        df["week_start"] = pd.to_datetime(df["week_start"])
    cohort["model_year"] = cohort["model_year"].astype("Int64")  # keep 2023, not 2023.0
    return comp, cohort


def figures(cohort: pd.DataFrame, groups: list[str], makes: list[str] | None, models: list[str] | None):
    c = cohort[cohort["component_group"].isin(groups)]
    if makes:
        c = c[c["make"].isin(makes)]
    if models:
        c = c[c["model"].isin(models)]

    # A complaint belongs to exactly one vehicle cohort, so summing cohorts is safe.
    trend = c.groupby(["week_start", "component_group"], as_index=False)["complaints"].sum()
    trend_fig = px.line(
        trend, x="week_start", y="complaints", color="component_group", markers=True,
        title="Complaints received per week",
    )

    latest = cohort["week_start"].max()
    recent = c[c["week_start"] > latest - pd.Timedelta(weeks=4)]
    top = (
        recent.groupby("component_group", as_index=False)["complaints"].sum()
        .sort_values("complaints", ascending=True).tail(10)
    )
    top_fig = px.bar(top, x="complaints", y="component_group", orientation="h", title="Top components, last 4 weeks")

    flags = c[c["is_anomaly"] & (c["week_start"] > latest - pd.Timedelta(weeks=RECENT_WEEKS))]
    flags = flags.sort_values("z_score", ascending=False)[FLAG_COLUMNS].copy()
    flags["week_start"] = flags["week_start"].dt.strftime("%Y-%m-%d")
    return trend_fig, top_fig, flags.to_dict("records")


def make_app(gold_dir: str = GOLD) -> Dash:
    comp, cohort = load(gold_dir)
    latest = comp["week_start"].max()
    recent_rank = (
        comp[comp["week_start"] > latest - pd.Timedelta(weeks=4)]
        .groupby("component_group")["complaints"].sum().sort_values(ascending=False)
    )
    all_groups = sorted(comp["component_group"].unique())
    default_groups = list(recent_rank.index[:5])

    app = Dash(__name__, title="Vehicle complaint signals")
    app.layout = html.Div(
        style={"fontFamily": "system-ui, sans-serif", "maxWidth": "1200px", "margin": "0 auto"},
        children=[
            html.H2("Vehicle complaint signals"),
            html.P(
                "Source: NHTSA ODI complaints (or the synthetic sample). Counts by received week; "
                "no fleet-size denominator, so compare trends within a model, not levels across models."
            ),
            html.Div(style={"display": "flex", "gap": "12px"}, children=[
                dcc.Dropdown(all_groups, default_groups, multi=True, id="groups", style={"flex": 2}),
                dcc.Dropdown(sorted(cohort["make"].dropna().unique()), multi=True, id="makes",
                             placeholder="All makes", style={"flex": 1}),
                dcc.Dropdown(sorted(cohort["model"].dropna().unique()), multi=True, id="models",
                             placeholder="All models", style={"flex": 1}),
            ]),
            dcc.Graph(id="trend"),
            dcc.Graph(id="top"),
            html.H3(f"Flagged cohorts, last {RECENT_WEEKS} weeks"),
            dash_table.DataTable(
                id="flags", columns=[{"name": c, "id": c} for c in FLAG_COLUMNS],
                page_size=15, sort_action="native", filter_action="native",
            ),
        ],
    )

    @app.callback(
        Output("trend", "figure"), Output("top", "figure"), Output("flags", "data"),
        Input("groups", "value"), Input("makes", "value"), Input("models", "value"),
    )
    def _update(groups, makes, models):
        return figures(cohort, groups or all_groups, makes, models)

    return app


if __name__ == "__main__":
    make_app().run(host="0.0.0.0", port=int(os.environ.get("PORT", 8050)), debug=False)
