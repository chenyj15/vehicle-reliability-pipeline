"""Command-line entry point.

    python -m vrp.cli run --input data/sample/2025-12-29.tsv
    python -m vrp.cli replay --input-dir data/sample
    python -m vrp.cli gold --export-csv
    python -m vrp.cli status
    python -m vrp.cli make-sample --out data/sample --broken-out data/sample_broken

Exit codes: 0 ok, 1 unexpected error, 2 batch conflict, 3 data-quality gate failed.
"""

from __future__ import annotations

import argparse
import json
import sys
import traceback

from vrp.config import Config
from vrp.logging_utils import JsonLogger
from vrp.manifest import BatchConflictError, Manifest
from vrp.silver import DataQualityError


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="vrp", description="Vehicle field-reliability pipeline")
    sub = p.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="process one batch (a file or a directory of part files)")
    run.add_argument("--input", required=True)
    run.add_argument("--batch-id", help="defaults to the file or directory name")
    run.add_argument("--force", action="store_true", help="reprocess even if already succeeded")
    run.add_argument("--skip-gold", action="store_true")

    rep = sub.add_parser("replay", help="process every batch in a directory, skipping finished ones")
    rep.add_argument("--input-dir", required=True)
    rep.add_argument("--force", action="store_true")

    g = sub.add_parser("gold", help="rebuild gold tables from silver")
    g.add_argument("--export-csv", action="store_true", help="also write CSV copies for Tableau")

    sub.add_parser("status", help="print the batch manifest")

    s = sub.add_parser("make-sample", help="write synthetic NHTSA-format batches")
    s.add_argument("--out", default="data/sample")
    s.add_argument("--broken-out", help="also write a broken batch to this directory")
    s.add_argument("--seed", type=int, default=42)
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    cfg = Config.from_env()

    if args.cmd == "make-sample":
        from vrp import sample_data

        written = sample_data.generate(args.out, seed=args.seed)
        if args.broken_out:
            written["broken"] = sample_data.generate_broken(args.broken_out)
        print(json.dumps(written, indent=2))
        return 0

    if args.cmd == "status":
        for rec in Manifest(cfg.manifest_path).all():
            print(json.dumps({k: rec.get(k) for k in (
                "batch_id", "status", "rows_in", "rows_events", "rows_quarantine", "error_rate", "finished_at", "error",
            )}))
        return 0

    from vrp import gold, pipeline
    from vrp.spark import get_spark

    log = JsonLogger(log_file=cfg.log_file)
    log.event("run_start", command=args.cmd, argv=sys.argv[1:], warehouse=cfg.warehouse)
    spark = get_spark(shuffle_partitions=cfg.shuffle_partitions)
    try:
        if args.cmd == "run":
            result = pipeline.run_batch(
                spark, cfg, args.input, log,
                batch_id=args.batch_id, force=args.force, build_gold=not args.skip_gold,
            )
            results = [result]
        elif args.cmd == "replay":
            results = pipeline.replay(spark, cfg, args.input_dir, log, force=args.force)
        else:
            results = [gold.build(spark, cfg, log=log, export_csv=args.export_csv)]
    except BatchConflictError as exc:
        log.event("run_end", level="ERROR", status="FAILED", error_type="BatchConflictError", error=str(exc))
        return 2
    except DataQualityError as exc:
        log.event("run_end", level="ERROR", status="FAILED", error_type="DataQualityError", error=str(exc))
        return 3
    except Exception as exc:
        traceback.print_exc()
        log.event("run_end", level="ERROR", status="FAILED", error_type=type(exc).__name__, error=str(exc)[:1000])
        return 1
    finally:
        spark.stop()

    log.event("run_end", status="SUCCEEDED", batches=[r.get("batch_id") for r in results if isinstance(r, dict)])
    return 0


if __name__ == "__main__":
    sys.exit(main())
