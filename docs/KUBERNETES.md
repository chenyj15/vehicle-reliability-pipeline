# Running the Pipeline on Kubernetes

The same Docker image that CI tests runs as a Kubernetes **Job** (one run) and a
**CronJob** (scheduled runs) on a local [kind](https://kind.sigs.k8s.io/) cluster.
Manifests: [`k8s/`](../k8s/).

## How it is wired

| Piece | Setting | Why |
|---|---|---|
| Image | `vrp:0.1.0`, loaded into kind, `imagePullPolicy: IfNotPresent` | No registry needed locally |
| Storage | repo `data/` → node `/vrp-data` (kind `extraMounts`) → pod `/data` (`hostPath`) | Batches in `/data/incoming`; warehouse, manifest and logs persist across pods |
| Init container | `busybox` makes the volume writable for uid 1000 | The pipeline runs as a non-root user |
| Spark | `local[2]`, 2 GB driver; pod requests 1 CPU / 2 Gi, limit 2 CPU / 3 Gi | Fits a laptop; the pod is the whole Spark app |
| Job | `backoffLimit: 1` | A data error is not fixed by retrying |
| CronJob | `0 6 * * 1` America/Chicago, `concurrencyPolicy: Forbid` | Weekly; never two runs on one warehouse (the manifest is not locked) |

Every run replays `/data/incoming`. The batch manifest skips batches already
processed, so a scheduled run only does work when a new batch has arrived.

## Demo (run on 2026-12-03)

```bash
make kind-up      # create the cluster
make k8s-job      # build + load image, seed data/incoming with the 4 sample batches, run the Job
```

### 1. One-off Job

```
$ kubectl get jobs,pods
NAME                   STATUS     COMPLETIONS   DURATION   AGE
job.batch/vrp-replay   Complete   1/1           31s        43s

NAME                   READY   STATUS      RESTARTS   AGE
pod/vrp-replay-2kb2h   0/1     Completed   0          43s
```

All 4 batches were processed in 31 s, including pod start and the Spark session.

### 2. CronJob on a schedule

For the demo the schedule was patched to every 2 minutes, then set back to weekly.

```bash
make k8s-cron     # apply the CronJob and trigger one manual run
kubectl patch cronjob vrp-weekly -p '{"spec":{"schedule":"*/2 * * * *"}}'
```

```
$ kubectl get cronjob,jobs
NAME                       SCHEDULE      TIMEZONE          SUSPEND   ACTIVE   LAST SCHEDULE   AGE
cronjob.batch/vrp-weekly   */2 * * * *   America/Chicago   False     0        76s             3m39s

NAME                              STATUS     COMPLETIONS   DURATION   AGE
job.batch/vrp-manual-1796320897   Complete   1/1           7s         3m39s
job.batch/vrp-replay              Complete   1/1           31s        4m42s
job.batch/vrp-weekly-29938682     Complete   1/1           12s        3m16s
job.batch/vrp-weekly-29938684     Complete   1/1           6s         76s

$ kubectl logs job/vrp-weekly-29938684 -c vrp | grep -c batch_skipped
4
```

The CronJob created `vrp-weekly-29938682` and `vrp-weekly-29938684` by itself, two
minutes apart. With no new data, each scheduled run skipped all 4 batches and
finished in 6–12 s, so nothing was counted twice.

```bash
kubectl patch cronjob vrp-weekly -p '{"spec":{"schedule":"0 6 * * 1"}}'
```

### 3. A bad batch fails the Job

```bash
cp data/sample_broken/2026-01-19.tsv data/incoming/
kubectl create job --from=cronjob/vrp-weekly vrp-broken-demo
```

```
$ kubectl get jobs
NAME                    STATUS     COMPLETIONS   DURATION   AGE
vrp-broken-demo         Failed     0/1           52s        52s
...

$ kubectl logs job/vrp-broken-demo -c vrp | tail -1        # JSON fields trimmed for width
Found 2 pods, using pod/vrp-broken-demo-qhh4w
{"level": "ERROR", "event": "run_end", "status": "FAILED", "error_type": "DataQualityError",
 "error": "batch 2026-01-19: hard-error rate 100.0% exceeds gate 20% (47/47 rows). ..."}
```

The pod exited with code 3. Kubernetes retried once (`backoffLimit: 1`, hence
"Found 2 pods") and then marked the Job **Failed**. The 4 good batches were still
skipped, not reprocessed. The manifest on the shared volume records the failure:

```json
{"batch_id": "2026-01-19", "status": "FAILED", "error_type": "DataQualityError",
 "input_path": "/data/incoming/2026-01-19.tsv", "run_id": "20261203T180628Z-db0f92"}
```

### All runs, from the shared log file

Every pod wrote to the same `/data/logs/pipeline.jsonl` on the volume:

| run_id | Triggered by | Result | Batches processed | Batches skipped |
|---|---|---|---|---|
| 20261203T180038Z-3e71d5 | Job `vrp-replay` | SUCCEEDED | 4 | 0 |
| 20261203T180138Z-a2e098 | manual run from the CronJob | SUCCEEDED | 0 | 4 |
| 20261203T180205Z-b33726 | schedule | SUCCEEDED | 0 | 4 |
| 20261203T180401Z-645c19 | schedule | SUCCEEDED | 0 | 4 |
| 20261203T180607Z-e64295 | `vrp-broken-demo`, attempt 1 | FAILED | 0 | 4 (+1 failed) |
| 20261203T180628Z-db0f92 | `vrp-broken-demo`, attempt 2 | FAILED | 0 | 4 (+1 failed) |

In production, these pod logs would ship to Splunk like the local runs in
[OBSERVABILITY.md](OBSERVABILITY.md), and a Failed Job would raise an alert.

## Teardown

```bash
rm data/incoming/2026-01-19.tsv
make k8s-down
```

## Next step (not done)

Run Spark itself on Kubernetes (`spark-submit --master k8s://...`) so the driver
starts separate executor pods, instead of local mode inside one pod.
