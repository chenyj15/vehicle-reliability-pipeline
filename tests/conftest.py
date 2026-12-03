import os
import sys

# Spark needs a resolvable local address; containers and sandboxes sometimes lack one.
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

import pytest  # noqa: E402

from vrp.config import Config  # noqa: E402
from vrp.logging_utils import JsonLogger  # noqa: E402
from vrp.spark import get_spark  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = get_spark("vrp-tests", master="local[1]", shuffle_partitions=1)
    yield session
    session.stop()


@pytest.fixture
def cfg(tmp_path):
    return Config(
        warehouse=str(tmp_path / "warehouse"),
        log_file=str(tmp_path / "logs" / "pipeline.jsonl"),
        shuffle_partitions=1,
    )


@pytest.fixture
def log(cfg):
    return JsonLogger(log_file=cfg.log_file)
