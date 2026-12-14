"""Cấu hình chung cho pytest.

- Fixture ``spark``: một SparkSession chạy local mode, dùng chung cho cả phiên test.
- Tuỳ chọn ``--solutions``: chạy test với lời giải mẫu thay vì bài làm của bạn.
"""
import importlib
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


def pytest_addoption(parser):
    parser.addoption(
        "--solutions",
        action="store_true",
        default=False,
        help="Chạy test với lời giải mẫu (solutions/) thay vì bài làm (exercises/).",
    )


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("spark-lab-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def sc(spark):
    return spark.sparkContext


def load_target(config, kind, name):
    """Nạp module bài làm hoặc lời giải.

    kind = "module": exercises/<name>.py  hoặc solutions/<name>.py
    kind = "project": projects/<name>/pipeline.py hoặc projects/<name>/solution.py
    """
    use_solutions = config.getoption("--solutions")
    if kind == "module":
        package = "solutions" if use_solutions else "exercises"
        return importlib.import_module(f"{package}.{name}")
    module = "solution" if use_solutions else "pipeline"
    return importlib.import_module(f"projects.{name}.{module}")


@pytest.fixture
def load(request):
    def _load(kind, name):
        return load_target(request.config, kind, name)

    return _load
