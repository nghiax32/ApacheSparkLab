import pytest


@pytest.fixture
def m(load):
    return load("module", "m02_architecture")


def test_num_partitions(spark, m):
    df = spark.range(100).repartition(5)
    assert m.num_partitions(df) == 5


def test_partition_sizes(sc, m):
    assert m.partition_sizes(sc, [1, 2, 3, 4, 5], 2) == [2, 3]
    assert m.partition_sizes(sc, list(range(12)), 3) == [4, 4, 4]
    assert sum(m.partition_sizes(sc, list(range(10)), 4)) == 10


def test_rows_per_partition(spark, m):
    df = spark.range(0, 30, numPartitions=3)
    assert m.rows_per_partition(df) == {0: 10, 1: 10, 2: 10}
