# Splunk searches for the pipeline

Every log line is JSON with `run_id`, `event`, and event-specific fields
(`batch_id`, `stage`, `status`, `duration_ms`, `rows_in`, `rows_out`,
`rows_events`, `rows_quarantine`, `error_rate`, `reason`, `count`,
`error_type`, `error`). HEC events arrive with `source=vrp sourcetype=_json`.

If you load `logs/pipeline.jsonl` through *Add Data → Upload* instead of HEC,
set the sourcetype to `_json` and replace `source=vrp` below with
`source=*pipeline.jsonl`.

## 1. Input volume per batch

```spl
source=vrp event=stage_end stage=bronze status=SUCCEEDED
| table _time run_id batch_id rows_out duration_ms
| sort - _time
```

## 2. Quarantine rate over time

```spl
source=vrp event=batch_end
| eval quarantine_rate = round(rows_quarantine / rows_in, 4)
| timechart span=1h max(quarantine_rate) AS quarantine_rate max(error_rate) AS hard_error_rate
```

## 3. Quarantine reasons by batch

```spl
source=vrp event=quarantine_summary
| chart sum(count) over batch_id by reason
```

## 4. Stage durations

```spl
source=vrp event=stage_end
| timechart span=1h avg(duration_ms) by stage
```

## 5. Failures

```spl
source=vrp status=FAILED (event=stage_end OR event=batch_end)
| table _time run_id batch_id stage error_type error
| sort - _time
```

## 6. Drill into one run

```spl
source=vrp run_id="<paste run_id>"
| sort _time
| table _time event stage batch_id status rows_in rows_out rows_quarantine error_rate duration_ms error
```

## Failure drill (for the demo / interview)

1. `make broken-demo` (or drop `data/sample_broken/2026-01-19.tsv` into the
   incoming folder and trigger the CronJob).
2. Search 5 shows a `DataQualityError` in stage `silver` for batch `2026-01-19`.
3. Search 3 shows that every row in that batch has `MISSING_ODINO`,
   `MISSING_COMPONENT`, `INVALID_RECEIVED_DATE` and `MISSING_PROD_TYPE` at the
   same time. Normal batches have a handful of mixed reasons.
4. Every field being empty at once is the signature of a delimiter or
   column-layout change, not bad records. Check the raw file: it is
   comma-delimited.
5. Fix upstream (or re-export as TSV) and rerun. The manifest marks the batch
   `FAILED`, so it is reprocessed without `--force`.
