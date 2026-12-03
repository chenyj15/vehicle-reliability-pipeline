"""Runtime configuration. Every field can be overridden with a VRP_* environment variable."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace


@dataclass(frozen=True)
class Config:
    warehouse: str = "warehouse"
    log_file: str | None = "logs/pipeline.jsonl"
    encoding: str = "ISO-8859-1"

    # Signal detection (gold)
    baseline_weeks: int = 8      # trailing weeks used as the baseline
    z_threshold: float = 3.0     # flag when this many std devs above baseline
    min_complaints: int = 5      # never flag a cell with fewer complaints than this

    # Quality gate (silver): fail the batch when the share of rows with hard
    # errors (excluding out-of-scope non-vehicle rows) is above this.
    max_error_rate: float = 0.2

    shuffle_partitions: int = 8

    # ---- storage layout ---------------------------------------------------
    @property
    def bronze_path(self) -> str:
        return os.path.join(self.warehouse, "bronze", "complaints")

    @property
    def events_path(self) -> str:
        return os.path.join(self.warehouse, "silver", "fact_complaint_component")

    @property
    def quarantine_path(self) -> str:
        return os.path.join(self.warehouse, "silver", "quarantine")

    @property
    def gold_path(self) -> str:
        return os.path.join(self.warehouse, "gold")

    @property
    def exports_path(self) -> str:
        return os.path.join(self.warehouse, "exports")

    @property
    def manifest_path(self) -> str:
        return os.path.join(self.warehouse, "_manifest")

    @classmethod
    def from_env(cls, **overrides) -> "Config":
        env = os.environ.get
        log_file = env("VRP_LOG_FILE", cls.log_file)
        cfg = cls(
            warehouse=env("VRP_WAREHOUSE", cls.warehouse),
            log_file=log_file or None,
            encoding=env("VRP_ENCODING", cls.encoding),
            baseline_weeks=int(env("VRP_BASELINE_WEEKS", cls.baseline_weeks)),
            z_threshold=float(env("VRP_Z_THRESHOLD", cls.z_threshold)),
            min_complaints=int(env("VRP_MIN_COMPLAINTS", cls.min_complaints)),
            max_error_rate=float(env("VRP_MAX_ERROR_RATE", cls.max_error_rate)),
            shuffle_partitions=int(env("VRP_SHUFFLE_PARTITIONS", cls.shuffle_partitions)),
        )
        return replace(cfg, **overrides)
