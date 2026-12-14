import contextlib
import io

import pytest
from pyspark.sql import functions as F


@pytest.fixture
def m(load):
    return load("module", "m09_performance")


def plan_of(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain()
    return buf.getvalue()


def test_has_shuffle(spark, m):
    df = spark.range(100)
    assert m.has_shuffle(df.filter(F.col("id") > 5)) is False
    assert m.has_shuffle(df.groupBy((F.col("id") % 3).alias("k")).count()) is True
    assert m.has_shuffle(df.repartition(4)) is True


def test_reduce_partitions(spark, m):
    df = spark.range(0, 1000, numPartitions=8)
    out = m.reduce_partitions(df, 2)
    assert out.rdd.getNumPartitions() == 2
    assert out.count() == 1000
    assert "Exchange" not in plan_of(out)


def test_salted_count(spark, m):
    rows = [("hot",)] * 500 + [("a",)] * 3 + [("b",)] * 7
    df = spark.createDataFrame(rows, "k string")
    out = m.salted_count(df, "k", 8)
    assert out.columns == ["k", "count"]
    assert [tuple(r) for r in out.collect()] == [("a", 3), ("b", 7), ("hot", 500)]
    assert "salt" in plan_of(out)
