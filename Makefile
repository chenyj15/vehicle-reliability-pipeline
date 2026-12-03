PY      ?= python
IMAGE   ?= vrp:0.1.0
CLUSTER ?= vrp
RAW     ?= data/raw/FLAT_CMPL.txt
CUTOFF  ?= 2025-12-28
WEEKS   ?= 12

.PHONY: help install test sample run-sample rerun-sample broken-demo status export dashboard \
	    download split docker-build docker-test docker-run-sample \
	    kind-up k8s-load k8s-seed k8s-job k8s-cron k8s-down splunk-up splunk-down clean

help: ## list targets
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*## "}{printf "  %-18s %s\n", $$1, $$2}'

# ---- local -----------------------------------------------------------------
install: ## install the package with dev and dashboard extras
	$(PY) -m pip install -e ".[dev,dashboard]"

test: ## run the test suite
	$(PY) -m pytest

sample: ## (re)generate the synthetic sample batches (deterministic, seed 42)
	$(PY) -m vrp.cli make-sample --out data/sample --broken-out data/sample_broken

data/sample:
	$(PY) -m vrp.cli make-sample --out data/sample --broken-out data/sample_broken

run-sample: data/sample ## replay the sample batches into ./warehouse
	$(PY) -m vrp.cli replay --input-dir data/sample

rerun-sample: data/sample ## replay again: every batch is SKIPPED, nothing changes
	$(PY) -m vrp.cli replay --input-dir data/sample

broken-demo: data/sample ## process the broken batch: fails the quality gate (exit code 3)
	-$(PY) -m vrp.cli run --input data/sample_broken/2026-01-19.tsv

status: ## show the batch manifest
	$(PY) -m vrp.cli status

export: ## rebuild gold and write CSV copies (for Tableau)
	$(PY) -m vrp.cli gold --export-csv

analysis: ## regenerate docs/results (every number in docs/FINDING.md) from ./warehouse
	PY=$(PY) bash scripts/analysis/run_all.sh

dashboard: ## start the dashboard on http://localhost:8050
	$(PY) dashboard/app.py

# ---- real data ---------------------------------------------------------------
download: ## download NHTSA complaints into data/raw (FILE=... for a 5-year slice)
	bash scripts/download_nhtsa.sh $(FILE)

split: ## split RAW into a backfill batch + WEEKS weekly batches in data/batches
	$(PY) scripts/split_into_batches.py --input $(RAW) --out data/batches --backfill-through $(CUTOFF) --weeks $(WEEKS)

# ---- docker ------------------------------------------------------------------
docker-build: ## build the runtime image
	docker build -t $(IMAGE) .

docker-test: ## run the test suite inside the image
	docker build --target test -t vrp:test . && docker run --rm vrp:test

docker-run-sample: docker-build ## replay the baked-in sample inside the container
	mkdir -p out && docker run --rm -v "$(CURDIR)/out:/data" $(IMAGE) replay --input-dir /app/data/sample

# ---- kubernetes (kind) -------------------------------------------------------
kind-up: ## create a local kind cluster with ./data mounted at /vrp-data
	sed "s|REPO_DIR|$(CURDIR)|" k8s/kind-config.yaml > .kind-config.yaml
	kind create cluster --name $(CLUSTER) --config .kind-config.yaml

k8s-load: docker-build
	kind load docker-image $(IMAGE) --name $(CLUSTER)

k8s-seed: data/sample ## copy the sample batches into data/incoming (the folder pods read)
	mkdir -p data/incoming && cp data/sample/*.tsv data/incoming/

k8s-job: k8s-load k8s-seed ## run the pipeline once as a Kubernetes Job
	kubectl delete job vrp-replay --ignore-not-found
	kubectl apply -f k8s/job.yaml
	kubectl wait --for=condition=complete job/vrp-replay --timeout=600s || true
	kubectl logs job/vrp-replay -c vrp | tail -n 20

k8s-cron: k8s-load ## install the weekly CronJob and trigger one run now
	kubectl apply -f k8s/cronjob.yaml
	kubectl create job --from=cronjob/vrp-weekly vrp-manual-$$(date +%s)

k8s-down: ## delete the kind cluster
	kind delete cluster --name $(CLUSTER)

# ---- splunk ------------------------------------------------------------------
splunk-up: ## start local Splunk (UI :8000, HEC :8088)
	docker compose -f splunk/docker-compose.yml up -d

splunk-down:
	docker compose -f splunk/docker-compose.yml down

clean: ## delete local pipeline outputs
	rm -rf warehouse logs out
