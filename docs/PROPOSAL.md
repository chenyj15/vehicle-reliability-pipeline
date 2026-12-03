# Vehicle Field Reliability Analytics Pipeline — Project Proposal

**Author:** Yunjia  
**Date:** December 2026  
**Status:** Phases 1–5 done: pipeline, CI, full NHTSA run ([FINDING.md](FINDING.md)), Splunk ([OBSERVABILITY.md](OBSERVABILITY.md)) and Kubernetes ([KUBERNETES.md](KUBERNETES.md)). Phase 6 (denominators, recall join) planned.

---

## 1. Summary

A vehicle reliability team receives field-issue records every week and needs to know
which problems are growing, which components and vehicle cohorts they concentrate
in, and which signals to investigate first.

This project builds a repeatable batch pipeline that turns raw complaint records into
(a) a clean, de-duplicated event table, (b) a quarantine table explaining every
rejected record and (c) weekly metrics with an anomaly flag that engineers can filter
in a dashboard. It runs on public NHTSA vehicle complaint data, is idempotent under
reruns, is tested in CI, ships as a Docker image, runs as a Kubernetes Job/CronJob
and reports its own health through structured logs in Splunk.

## 2. Goals and non-goals

**Goals**

1. Batch ETL in PySpark with an explicit schema, standardised dates and component
   categories, and explicit handling of duplicate, missing and invalid records.
2. A documented data model: a defined grain for every table, a fact table and weekly
   metric tables built with Spark SQL window functions.
3. Incremental processing: a new batch can be added at any time, and rerunning a
   batch never double counts.
4. A filterable dashboard for weekly trends, top components and flagged cohorts, plus
   a written finding from the real data.
5. Reproducibility: Docker image, `pytest` suite, GitHub Actions CI and a README that
   lets someone else get the same results.
6. Operations: structured logs in Splunk (volume, quarantine rate, duration, failure
   drill-down) and scheduled runs on local Kubernetes.

**Non-goals**

- Root-cause analysis or engineering judgement about real manufacturers. Signals are
  leads for an engineer, not conclusions.
- Streaming ingestion, multi-node Spark clusters or cloud deployment.
- Weibull life analysis (see §17: the data does not support it).

## 3. How the project maps to the target role

| Requirement | Where it is demonstrated | Evidence |
|---|---|---|
| Python | Package `src/vrp`, CLI, data generator, tests | 32 tests passing |
| SQL | `src/vrp/sql/weekly_metrics.sql`: CTEs, named windows, `RANGE` frames, scalar subquery | Window-logic unit tests |
| Spark | Explicit schema, partitioned Parquet, dynamic partition overwrite, window de-duplication, Spark SQL | Batch replay on 2M+ real rows (Phase 3) |
| Splunk | JSON logs → HEC, SPL searches, failure drill | `splunk/searches.md`, demo recording (Phase 4) |
| Kubernetes | Job + CronJob on kind, resource limits, `concurrencyPolicy: Forbid` | `k8s/`, demo (Phase 5) |
| Testing / CI | pytest + GitHub Actions, tests also run inside the Docker image | CI badge |

## 4. Data

### 4.1 Sources

| Source | Use | Notes |
|---|---|---|
| **NHTSA ODI complaints** (`FLAT_CMPL`, tab-delimited, ~2M rows) | Primary input | Free download. Layout in `CMPL.txt`. Also published in 5-year slices by received date, useful for development. |
| **Synthetic sample** (`vrp make-sample`) | Tests, CI, demos | Real column layout, fictional makes. Contains a known injected signal and known dirty rows, so detection and cleaning can be checked against ground truth. |
| **NHTSA recalls** | Validation (Phase 6) | Did a flagged cohort later get a recall, and how many weeks after the flag? |
| **NHTSA Early Warning Reporting**, light-vehicle production | Denominator (Phase 6) | The Electronic Reading Room lists production data. Fields and join keys (make/model/model year) still need to be confirmed. |

### 4.2 Source caveats that drive the design

| Caveat | Design consequence |
|---|---|
| One row per **component** a complaint cites; `ODINO` repeats | Fact grain is (ODINO × component). Metrics use `COUNT(DISTINCT odino)` so a complaint is counted once per group. |
| `CMPLID` is an internal sequence that can change between releases | Never used as a key. `event_key = sha256(odino ‖ component)`. |
| VIN is truncated to 11 characters | It identifies make/model/year/**plant**, not one vehicle. "Same vehicle repeated repair" cannot be measured. Plant code (VIN position 11) is used for cohort analysis instead. |
| Complaints arrive weeks or months after the failure | Primary trends use **received week**, which never changes after a batch lands. Failure-week views are marked as immature for recent weeks (Phase 3). |
| Self-reported; spikes can follow media coverage or recalls | Signals are leads. The write-up checks recalls and coverage before calling anything a defect trend. |
| Model year 9999 means unknown; other fields have sentinel values | Soft-flagged and nulled, not dropped. |
| Layout gained fields 50–51 on 2026-04-30 | The 51-column schema also reads 49-column files (missing trailing fields become null). Tested. |
| Includes tires, equipment and child seats (`PROD_TYPE ≠ V`) | Routed to quarantine as `NOT_VEHICLE_RECORD`, excluded from the error rate. |

## 5. Architecture

```
 NHTSA flat file ──► split_into_batches.py ──► data/batches/batch=<id>/   (backfill + one per received week)
                                                       │
                                            vrp replay / vrp run
                                                       │
            ┌──────────────── manifest check (checksum per batch_id) ────────────────┐
            ▼                                                                         │
 bronze/complaints          raw strings + raw_row_hash, source_file, ingest_ts,      │
   partition: batch_id      batch_id. Immutable copy of what was received.           │
            ▼                                                                         │
 silver/fact_complaint_component     typed, validated, de-duplicated events          │
 silver/quarantine                   rejected rows + reason codes                     │
   partition: batch_id               quality gate: fail batch if error rate > 20%    │
            ▼                                                                         │
 gold/weekly_component        week × component group                                 │
 gold/weekly_cohort           week × make × model × model year × component group     │
   full rebuild from silver   counts, share, 4-week sum, baseline, z-score, flag     │
            ▼                                                                         ▼
 dashboard (Plotly Dash) / CSV export (Tableau)              JSON logs → file + Splunk HEC
```

Everything is local Parquet under `warehouse/`. The batch manifest is one JSON file per
batch in `warehouse/_manifest/`.

## 6. Data model

| Table | Grain (one row is…) | Key | Partition | Refresh |
|---|---|---|---|---|
| `bronze/complaints` | one raw line as received | `raw_row_hash` within `batch_id` | `batch_id` | replace batch partition |
| `silver/fact_complaint_component` | one complaint × one cited component, per delivering batch | `event_key` (+ `batch_id`) | `batch_id` | replace batch partition |
| `silver/quarantine` | one rejected raw line | `raw_row_hash` within `batch_id` | `batch_id` | replace batch partition |
| `gold/weekly_component` | one component group × received week with ≥1 complaint | (`component_group`, `week_start`) | none | full rebuild |
| `gold/weekly_cohort` | one make × model × model year × component group × received week | (`make`, `model`, `model_year`, `component_group`, `week_start`) | none | full rebuild |

**Fact columns (selected):** `event_key, odino, component, component_group, make, model,
model_year, vin11, plant_code, received_date, received_week, fail_date, fail_week,
report_lag_days, miles, crash, fire, injured, deaths, dq_flags, batch_id`.

`component_group` is the text before the first `:` in NHTSA's component description
(e.g. `ELECTRICAL SYSTEM:12V/24V/48V BATTERY` → `ELECTRICAL SYSTEM`).

## 7. Data quality

| Type | Code | Rule | Action |
|---|---|---|---|
| Hard | `MISSING_ODINO` | no complaint id | quarantine |
| Hard | `MISSING_COMPONENT` | no component | quarantine |
| Hard | `INVALID_RECEIVED_DATE` | not a valid `YYYYMMDD` | quarantine |
| Hard | `FUTURE_RECEIVED_DATE` | after processing date | quarantine |
| Hard | `MISSING_PROD_TYPE` | product type empty | quarantine |
| Scope | `NOT_VEHICLE_RECORD` | tire / equipment / child seat | quarantine, not counted as an error |
| Dedup | `DUPLICATE_IN_BATCH` | same `event_key` twice in a batch; newest `date_added` wins | quarantine |
| Soft | `INVALID_FAIL_DATE`, `FAIL_AFTER_RECEIVED`, `FAIL_DATE_TOO_OLD`, `FAIL_BEFORE_MODEL_YEAR` | failure date unusable | keep event, null `fail_date`, add to `dq_flags` |
| Soft | `INVALID_MODEL_YEAR` | not 4 digits, 9999, or out of range | keep, null `model_year` |
| Soft | `INVALID_MILES` | non-numeric or > 1,000,000 | keep, null `miles` |

**Why hard vs soft:** a row without a received date cannot be placed on the timeline,
so it cannot be counted. A row with a bad failure date is still a valid complaint;
dropping it would undercount.

**Quality gate:** if more than 20% of a batch has hard errors (excluding out-of-scope
rows), the batch fails with `DataQualityError`. Quarantine is written so the problem can
be inspected; no events are written; the manifest records `FAILED`.

**Reconciliation invariant (tested):** `bronze rows = silver events + quarantine rows` for
every batch.

## 8. Batch processing and idempotency

**Batch definition.** A batch is one received week of complaints
(`batch=2026-01-05`), plus one initial backfill (`batch=2025-12-28-backfill`).
`split_into_batches.py` turns the full NHTSA file into these, so replaying them
simulates the team receiving data weekly.

**Three layers keep reruns from double counting:**

1. **Manifest:** a batch whose checksum matches a `SUCCEEDED` run is skipped. If the
   same `batch_id` arrives with different content, the run stops with
   `BatchConflictError` unless `--force` is given.
2. **Partition overwrite:** every silver/bronze write replaces exactly the
   `batch_id=<id>` partition (Spark dynamic partition overwrite). A forced rerun
   replaces, never appends. An empty result deletes the old partition.
3. **De-duplication on read:** a complaint re-delivered in a later batch exists in two
   silver partitions; gold reads a `current_events` view that keeps one row per
   `event_key` (newest `date_added`, then latest batch).

**Failure semantics.** A failed or interrupted batch has manifest status
`FAILED`/`STARTED` and is reprocessed on the next run without `--force`.
`replay` stops at the first failing batch, so the CronJob fails loudly.

**Order and boundary independence (verified).** Splitting the same rows into
different batch boundaries and replaying them produces identical gold tables
(`exceptAll` difference = 0 rows).

**Upgrade path.** Moving silver to Delta Lake would replace layers 2–3 with `MERGE`
on `event_key` and add time travel. Kept out of Phase 1 so the pipeline and CI have
no external JAR downloads.

## 9. Metrics and signal detection

**Time basis.** Weekly counts use the **received** week. A received week is complete
once its batch lands, so recent weeks are not artificially low. A failure-week view
(closer to engineering reality) will flag weeks younger than the 90th-percentile
report lag as immature (Phase 3).

**Metrics per cell:** complaints (distinct ODINO), crash / fire / injury complaints,
median report lag, 4-week rolling sum, share of all complaints that week.

**Baseline and flag.**

- Baseline = trailing 8 weeks (excluding the current week), computed with a
  `RANGE` window on an integer week index so weeks with no complaints count as zero.
- `effective_std = max(sample std, √mean, 1)`. The √mean term is the Poisson standard
  deviation; it stops very regular or tiny series from producing huge z-scores.
- Flag when `z ≥ 3`, `complaints ≥ 5` and the series has 8 weeks of history.

**Denominators.** With complaints only, the pipeline reports counts and shares. Once
production volumes are joined (Phase 6), it adds complaints per 100k vehicles produced
by model year. That is still a proxy: it ignores time in service and fleet attrition.

**Known limitation: false positives.** The cohort table has ~1,300 cells in the
sample, and a z ≥ 3 rule flags a few random cells besides the injected signal.
Planned mitigations to evaluate on real data: require two consecutive flagged weeks,
raise the minimum count, use an exact Poisson tail probability with a
Benjamini–Hochberg false-discovery correction, and rank by score instead of using a
hard cut-off.

## 10. Dashboard

Plotly Dash app (`dashboard/app.py`) reading gold Parquet:

- Filters: component group, make, model.
- Weekly trend by component group.
- Top components in the last 4 weeks.
- Table of flagged cohorts in the last 8 weeks, sortable by z-score.

`vrp gold --export-csv` writes CSV copies for Tableau, which cannot read Parquet
directly.

## 11. Observability (Splunk)

Every log line is one JSON object with `run_id`, `event` and event-specific fields:

| Event | Key fields |
|---|---|
| `run_start` / `run_end` | command, status, error_type |
| `batch_start` / `batch_end` / `batch_skipped` | batch_id, checksum, rows_in, rows_events, rows_quarantine, error_rate, duration_ms |
| `stage_start` / `stage_end` | stage (bronze/silver/gold), status, duration_ms, error_type, error |
| `quarantine_summary` | batch_id, reason, count |
| `gold_summary` | rows and anomalies per table |

Logs go to stdout, `logs/pipeline.jsonl` and, when configured, Splunk HEC.
`splunk/searches.md` has SPL for input volume per batch, quarantine rate over time
(`timechart`), reasons by batch, stage durations, failures and single-run drill-down.

**Failure drill.** A batch exported comma-delimited by mistake ships with the
sample. Every row fails four rules at once, the gate trips, and Splunk shows a
`DataQualityError` in stage `silver`. The reason pattern (all fields empty together)
points to a delimiter or layout change, not bad records.

## 12. Deployment

- **Docker:** multi-stage image (`python:3.11-slim` + OpenJDK 17). The `test` stage
  runs the full suite inside the container; the runtime stage runs as a non-root user
  and bakes in the sample data so it can demo itself.
- **Kubernetes (kind):** the repo's `data/` folder is mounted into the node. A
  **Job** replays `data/incoming` once. A **CronJob** runs weekly with
  `concurrencyPolicy: Forbid` (the manifest is not locked, so two runs must never
  overlap). New batches dropped into `data/incoming` are picked up; old ones are
  skipped by the manifest.
- Spark runs in local mode inside the pod (`local[2]`, 2 GB driver). Stretch:
  `spark-submit --master k8s://` with executor pods.

## 13. Testing

| Scenario | Test |
|---|---|
| Exact duplicate rows | `test_exact_duplicate_rows_are_counted_once` |
| One complaint, two components | `test_one_complaint_citing_two_components_gives_two_events` |
| Missing ODINO / component | `test_missing_keys_are_quarantined` |
| Invalid / future received date (4 cases) | `test_unusable_received_date_is_quarantined` |
| Bad failure date kept with flag (3 cases) | `test_bad_failure_date_is_flagged_not_dropped` |
| Non-vehicle rows not counted as errors | `test_non_vehicle_rows_are_out_of_scope_not_errors` |
| Every bronze row accounted for | `test_every_bronze_row_is_accounted_for` |
| Rerun same batch → skipped | `test_rerun_of_same_batch_is_skipped` |
| Forced rerun → replace, not append | `test_forced_rerun_replaces_instead_of_appending` |
| Same batch id, different content | `test_changed_content_under_same_batch_id_is_a_conflict` |
| Redelivered complaint counted once | `test_complaint_redelivered_in_later_batch_is_counted_once` |
| Failed batch retried without force | `test_failed_batch_is_retried_without_force` |
| Zero weeks count in baseline | `test_weeks_without_complaints_count_as_zero_in_baseline` |
| Spike flagged, steady weeks not | `test_spike_after_steady_baseline_is_flagged` |
| Minimum-count and history guards | `test_small_counts_are_not_flagged`, `test_no_flag_without_full_history` |
| End to end: signal found, rerun no-op | `test_sample_replay_finds_signal_and_rerun_is_a_noop` |
| Broken batch traceable in logs | `test_broken_batch_trips_quality_gate_and_is_traceable_in_logs` |

CI (GitHub Actions): pytest on the runner, then the suite inside the Docker image,
then a container smoke run on the sample (second run must skip all 4 batches; the broken
batch must exit with code 3).

## 14. Acceptance criteria

- [x] Clean events and quarantine are written separately; every rejected row has a reason.
- [x] Rerunning any batch leaves every table unchanged (tested).
- [x] The injected sample signal is the top-scored cohort in its week (tested).
- [x] `pytest` passes locally (32 tests, ~2 min).
- [x] CI is green on GitHub, including the tests and smoke run inside the Docker image.
- [x] The pipeline runs on the full NHTSA file: 2,271,937 rows, 13 batches, 10.3 min.
- [x] One real finding written up, with every number reproducible (`make analysis`, see [FINDING.md](FINDING.md)).
- [ ] A second person follows the README and gets identical gold tables.
- [x] Splunk failure drill recorded ([OBSERVABILITY.md](OBSERVABILITY.md)).
- [x] K8s Job and CronJob demonstrated ([KUBERNETES.md](KUBERNETES.md)).

## 15. Milestones

| Week | Deliverable | Status |
|---|---|---|
| 1 | Schema, bronze/silver, quarantine, quality gate | Done |
| 2 | Manifest + idempotent writes, pytest suite, Docker, CI workflow | Done (CI green) |
| 3 | Real NHTSA data: download, split, full replay, findings | Done; failure-week view moved to later |
| 4 | Splunk: HEC ingestion, saved searches, failure drill recording | Done |
| 5 | Kubernetes: Job and CronJob on kind; optional Spark-on-K8s | Done (Spark-on-K8s executors not yet) |
| 6 | Recall validation, production denominators, finding write-up, README polish | Planned |

## 16. Risks and mitigations

| Risk | Mitigation |
|---|---|
| NHTSA layout or file names change | Explicit schema with tests; layout check documented in the download script; quality gate catches shifted columns. |
| Full file is slow on a laptop | Start with one 5-year slice; tune `shuffle.partitions` and driver memory; record runtime. |
| Splunk image is amd64-only (Apple Silicon) | Runs under emulation; fallback is uploading `pipeline.jsonl` through the UI. |
| Too many false-positive flags | Persistence rule, higher minimum count, FDR control (§9). |
| Over-interpreting complaint spikes | Cross-check recalls and media coverage; state caveats in the write-up. |
| Local-file manifest not safe under concurrency | `concurrencyPolicy: Forbid`; move manifest into Delta or a database if needed. |

## 17. Out of scope, and why

- **Weibull life analysis** needs time from entry into service to first failure *and*
  units still working at the end of observation (right-censored). Complaint data has
  neither in-service dates nor non-failed units, so a fitted Weibull would be
  misleading. It becomes possible with warranty or telematics data.
- **Streaming**, **Airflow**, **cloud object storage**: valuable, but they add
  infrastructure without adding new evidence for this role.

## 18. Planned finding write-up (template)

Once the pipeline runs on real data, pick one flagged cohort and document:

1. **Signal:** cohort, component, first flagged week, size of the rise vs baseline.
2. **Concentration:** model years, plant codes (VIN position 11), states, mileage band.
3. **Severity:** crash, fire and injury share compared with the component's norm.
4. **Timing:** report-lag distribution (a burst of old failures suggests media-driven reporting).
5. **Cross-checks:** existing recalls or service bulletins, before or after the flag.
6. **What to inspect first:** the specific subcomponent and production window an
   engineer should pull parts and warranty records for, and why.
7. **Caveats:** self-reporting, no denominator (or a proxy), small counts.
