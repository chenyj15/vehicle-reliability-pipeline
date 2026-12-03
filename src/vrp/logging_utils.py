"""Structured JSON logs.

Every record is one JSON object per line, written to stdout, to a local file
(which Splunk can monitor) and optionally straight to Splunk HEC when
VRP_SPLUNK_HEC_URL and VRP_SPLUNK_HEC_TOKEN are set.

Common fields: ts, level, app, run_id, event, plus event-specific fields such as
batch_id, stage, status, duration_ms, rows_in, rows_out, error_type, error.
"""

from __future__ import annotations

import json
import os
import ssl
import sys
import time
import urllib.request
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]


class _HecSender:
    """Minimal Splunk HTTP Event Collector client (stdlib only)."""

    def __init__(self, url: str, token: str, insecure: bool = False):
        self.url = url
        self.token = token
        # Local Splunk containers use a self-signed certificate.
        self.context = ssl._create_unverified_context() if insecure else None

    def send(self, record: dict) -> None:
        body = json.dumps(
            {"time": time.time(), "source": "vrp", "sourcetype": "_json", "event": record},
            default=str,
        ).encode()
        request = urllib.request.Request(
            self.url,
            data=body,
            headers={"Authorization": f"Splunk {self.token}", "Content-Type": "application/json"},
        )
        try:
            urllib.request.urlopen(request, timeout=3, context=self.context).read()
        except Exception as exc:  # logging must never break the pipeline
            sys.stderr.write(f"[vrp] Splunk HEC send failed: {exc}\n")


class JsonLogger:
    def __init__(self, run_id: str | None = None, log_file: str | None = None, stream=None):
        self.run_id = run_id or new_run_id()
        self.log_file = Path(log_file) if log_file else None
        if self.log_file:
            self.log_file.parent.mkdir(parents=True, exist_ok=True)
        self._stream = stream
        url, token = os.environ.get("VRP_SPLUNK_HEC_URL"), os.environ.get("VRP_SPLUNK_HEC_TOKEN")
        insecure = os.environ.get("VRP_SPLUNK_HEC_INSECURE") == "1"
        self.hec = _HecSender(url, token, insecure) if url and token else None

    def event(self, event: str, level: str = "INFO", **fields: Any) -> dict:
        record = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "level": level,
            "app": "vrp",
            "run_id": self.run_id,
            "event": event,
            **fields,
        }
        line = json.dumps(record, default=str)
        print(line, file=self._stream or sys.stdout, flush=True)
        if self.log_file:
            with self.log_file.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
        if self.hec:
            self.hec.send(record)
        return record

    @contextmanager
    def stage(self, stage: str, **fields: Any) -> Iterator[dict]:
        """Time a pipeline stage. Put counts into the yielded dict to log them."""
        ctx: dict = {}
        started = time.perf_counter()
        self.event("stage_start", stage=stage, **fields)
        try:
            yield ctx
        except Exception as exc:
            self.event(
                "stage_end",
                level="ERROR",
                **{
                    **fields,
                    **ctx,
                    "stage": stage,
                    "status": "FAILED",
                    "duration_ms": round((time.perf_counter() - started) * 1000),
                    "error_type": type(exc).__name__,
                    "error": str(exc)[:1000],
                },
            )
            raise
        self.event(
            "stage_end",
            **{
                **fields,
                **ctx,
                "stage": stage,
                "status": "SUCCEEDED",
                "duration_ms": round((time.perf_counter() - started) * 1000),
            },
        )
