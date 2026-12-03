# Observability: Pipeline Logs in Splunk

Every pipeline step writes one JSON log line (see [PROPOSAL §11](PROPOSAL.md#11-observability-splunk)).
This page shows those logs in a local Splunk instance and walks through diagnosing
a failed batch from the logs alone.

## Setup

```bash
make splunk-up        # Splunk in Docker: UI http://localhost:8000/en-US/ (admin / ChangeMe-vrp-123)
export VRP_SPLUNK_HEC_URL=https://localhost:8088/services/collector/event
export VRP_SPLUNK_HEC_TOKEN=8f2c1d1e-5b7a-4c3e-9d2f-1a2b3c4d5e6f
export VRP_SPLUNK_HEC_INSECURE=1
export VRP_WAREHOUSE=out/splunk_demo VRP_LOG_FILE=logs/splunk_demo.jsonl
```

The pipeline posts each log record to Splunk's HTTP Event Collector
(`source=vrp`, `sourcetype=_json`), so every field is searchable with no parsing setup.

## Demo runs

| # | Command | Expected |
|---|---|---|
| 1 | `python -m vrp.cli replay --input-dir data/sample` | 4 batches processed |
| 2 | same command again | 4 × `batch_skipped`, nothing reprocessed |
| 3 | `python -m vrp.cli run --input data/sample_broken/2026-01-19.tsv` | fails the quality gate, exit code 3 |

Batch `2026-01-19` simulates an upstream export mistake: the file is
comma-delimited instead of tab-delimited.

## 1. Input volume per batch

```spl
source=vrp event=stage_end stage=bronze status=SUCCEEDED
| table _time run_id batch_id rows_out duration_ms | sort - _time
```

![Rows landed per batch](images/splunk_1_volume.png)

Each batch landed exactly once, even though the replay ran twice: run 2 skipped
all four batches. The broken batch also landed (47 rows), so the file was
delivered and readable. Whatever went wrong happened after landing.

## 2. Quarantine reasons by batch

```spl
source=vrp event=quarantine_summary | chart sum(count) over batch_id by reason
```

![Quarantine reasons by batch](images/splunk_2_reasons.png)

Normal batches quarantine 12 rows with a mix of reasons: 3 duplicates, 3 non-vehicle
rows, and 1–2 rows each of bad dates or missing fields. Batch `2026-01-19` is
different: **every one of its 47 rows fails the same four rules at once**, and
nothing else.

## 3. Failures

```spl
source=vrp status=FAILED (event=stage_end OR event=batch_end)
| table _time run_id batch_id stage error_type error
```

![Failed stages](images/splunk_3_failures.png)

One run failed: `20261203T174031Z-d34e4f`, batch `2026-01-19`, stage `silver`,
`DataQualityError`, hard-error rate 100% against a 20% gate.

## 4. Timeline of the failed run

```spl
source=vrp run_id="20261203T174031Z-d34e4f" | sort _time
| table _time event stage batch_id status rows_in rows_out error_type
```

![Failed run timeline](images/splunk_4_run.png)

Bronze succeeded (47 rows in 2.7 s). Silver logged four quarantine summaries and
failed 1.6 s later. The run ended without a gold stage, so no analysis table was
touched.

## Diagnosis: from alert to root cause

1. **What failed?** Search 3 gives the run, the batch and the stage: silver, data-quality gate.
2. **Was the data delivered?** Search 1 shows the batch landed 47 rows, so this is
   not a missing or empty file.
3. **What kind of bad data?** Search 2 shows a signature, not noise. Real-world dirty
   records fail one rule each and in mixed proportions. Here, ID, component, date and
   product type are empty on *every* row at once. Every field except the first is empty, which
   means the line was never split into columns: **the delimiter changed**.
4. **Confirm:** `head -1 data/sample_broken/2026-01-19.tsv` shows commas.
5. **Impact:** none downstream. The gate wrote no events for this batch, gold was not
   rebuilt, and the earlier batches are unaffected (search 1).
6. **Recovery:** re-export the file as TSV and rerun. The manifest marks the batch
   `FAILED`, so it is reprocessed without `--force`.

## Teardown

```bash
make splunk-down
```
