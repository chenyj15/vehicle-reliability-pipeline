# Vehicle Field Reliability Analytics Pipeline

![ci](https://github.com/chenyj15/vehicle-reliability-pipeline/actions/workflows/ci.yml/badge.svg)

A repeatable PySpark batch pipeline that turns raw vehicle complaint records
(NHTSA ODI) into clean events, a quarantine table, and weekly metrics with an
anomaly flag, so a reliability team can see which problems are growing and where
they concentrate.

- **Spark ETL:** explicit schema, typed and validated events, reason-coded quarantine, batch quality gate
- **Idempotent:** batch manifest + partition overwrite + de-duplication on read, so reruns never double count
- **Spark SQL:** weekly metrics with `RANGE` window baselines and z-score flags
- **Ops:** JSON logs for Splunk, Docker image, Kubernetes Job/CronJob, GitHub Actions CI

Design details and rationale: **[docs/PROPOSAL.md](docs/PROPOSAL.md)**.

## Where things run

| Piece | Runs on | You need |
|---|---|---|
| Pipeline, tests, dashboard | your laptop | Python 3.10+, Java 17 |
| Docker image | your laptop | Docker Desktop |
| CI | GitHub Actions | nothing; runs on every push |
| Kubernetes | a local [kind](https://kind.sigs.k8s.io/) cluster inside Docker Desktop | `kind`, `kubectl` |
| Splunk | a local Docker container | ~4 GB free RAM |

On macOS: `brew install openjdk@17 kind kubectl` and
`export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"`.

## Quickstart (sample data, ~5 minutes)

```bash
git clone https://github.com/chenyj15/vehicle-reliability-pipeline.git
cd vehicle-reliability-pipeline
python -m venv .venv && source .venv/bin/activate
make install

make test           # 32 tests, ~2 min
make run-sample     # replays 4 sample batches into ./warehouse
make rerun-sample   # every batch is SKIPPED: nothing is counted twice
make broken-demo    # a comma-delimited batch trips the quality gate (exit code 3)
make status         # batch manifest
make dashboard      # http://localhost:8050
```

The sample is generated on first use (`make sample`, deterministic) as synthetic
data with fictional makes in the real NHTSA column layout. It contains
known dirty rows and one injected signal: MERIDIAN VOLT MY2023 battery complaints,
mostly from plant `C`, rising in the last two weeks. The pipeline should flag it.

## Real NHTSA data

```bash
make download FILE=COMPLAINTS_RECEIVED_2020-2024.zip   # or omit FILE for full history
# compare data/raw/CMPL.txt with src/vrp/schema.py, then:
make split RAW=data/raw/<extracted file>.txt CUTOFF=2025-12-28 WEEKS=12
python -m vrp.cli replay --input-dir data/batches
```

`split` writes one backfill batch (everything received up to `CUTOFF`, a Sunday)
and one batch per later received week. Replaying them simulates weekly deliveries.

## Docker

```bash
make docker-test         # runs the test suite inside the image
make docker-run-sample   # replays the baked-in sample; output in ./out
```

## Kubernetes (kind)

```bash
make kind-up     # cluster with ./data mounted at /vrp-data
make k8s-job     # load image, seed data/incoming, run once as a Job, show logs
make k8s-cron    # install the weekly CronJob and trigger one run now
# drop a new batch into data/incoming/ and trigger again: only the new batch is processed
make k8s-down
```

## Splunk

```bash
make splunk-up   # UI http://localhost:8000 (admin / ChangeMe-vrp-123), HEC :8088
export VRP_SPLUNK_HEC_URL=https://localhost:8088/services/collector/event
export VRP_SPLUNK_HEC_TOKEN=8f2c1d1e-5b7a-4c3e-9d2f-1a2b3c4d5e6f
export VRP_SPLUNK_HEC_INSECURE=1
make clean run-sample broken-demo
```

Searches and the failure drill: [splunk/searches.md](splunk/searches.md).

## Tables

| Table | One row is… |
|---|---|
| `warehouse/bronze/complaints` | a raw line as received, plus lineage |
| `warehouse/silver/fact_complaint_component` | one complaint × one cited component |
| `warehouse/silver/quarantine` | one rejected line, with reason codes |
| `warehouse/gold/weekly_component` | component group × received week |
| `warehouse/gold/weekly_cohort` | make × model × model year × component group × received week |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `VRP_WAREHOUSE` | `warehouse` | output root |
| `VRP_LOG_FILE` | `logs/pipeline.jsonl` | JSON log file (empty to disable) |
| `VRP_BASELINE_WEEKS` | `8` | trailing weeks in the baseline |
| `VRP_Z_THRESHOLD` | `3.0` | flag threshold |
| `VRP_MIN_COMPLAINTS` | `5` | never flag below this count |
| `VRP_MAX_ERROR_RATE` | `0.2` | batch quality gate |
| `VRP_SPARK_MASTER` | (spark default) | e.g. `local[4]` |
| `VRP_DRIVER_MEMORY` | (spark default) | e.g. `4g` for the full file |

## Layout

```
src/vrp/            pipeline package (schema, bronze, silver, gold, manifest, CLI)
src/vrp/sql/        Spark SQL for gold tables
tests/              pytest suite
scripts/            NHTSA download and batch splitting
data/               generated samples, raw downloads, batches (git-ignored)
dashboard/          Plotly Dash app
k8s/                kind config, Job, CronJob
splunk/             local Splunk compose file and SPL searches
docs/PROPOSAL.md    design document
```

## Roadmap

- [x] Bronze / silver / quarantine with explicit schema and quality gate
- [x] Idempotent batch processing (manifest, partition overwrite, dedup on read)
- [x] Gold weekly metrics with rolling baseline and anomaly flag
- [x] pytest suite, synthetic sample with known signal, dashboard v0
- [x] Dockerfile, CI workflow, K8s manifests, Splunk compose *(written; first run pending)*
- [ ] Full NHTSA replay with runtime and row counts recorded
- [ ] Failure-week view with an immature-week flag
- [ ] Splunk failure drill recorded
- [ ] Kubernetes Job + CronJob demo recorded
- [ ] Recall cross-check and production denominators
- [ ] Finding write-up
- [ ] Optional: Delta Lake `MERGE`, Spark on Kubernetes executors

## Data notes

Source: NHTSA Office of Defects Investigation complaints
([datasets](https://www.nhtsa.gov/nhtsa-datasets-and-apis),
[layout](https://static.nhtsa.gov/odi/ffdd/cmpl/CMPL.txt)). Complaints are
self-reported and are not a failure rate. VINs are truncated to 11 characters,
so individual vehicles cannot be tracked. See PROPOSAL §4.2.
