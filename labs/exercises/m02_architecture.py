"""Module 02 - Kiến trúc Spark: Driver, Executor, Partition, Task.

Chạy:   pytest tests/test_m02_architecture.py
"""
from pyspark.sql import functions as F  # noqa: F401


def num_partitions(df):
    """Bài 2.1: trả về số partition của DataFrame (int).

    Gợi ý: mỗi DataFrame đều có .rdd; RDD có getNumPartitions().
    """
    # TODO
    raise NotImplementedError


def partition_sizes(sc, data, n):
    """Bài 2.2: chia `data` thành `n` partition bằng sc.parallelize,
    trả về list số phần tử trong từng partition, theo thứ tự partition.

    Ví dụ: partition_sizes(sc, [1,2,3,4,5], 2) -> [2, 3]
    Gợi ý: rdd.glom() gom mỗi partition thành một list.
    """
    # TODO
    raise NotImplementedError


def rows_per_partition(df):
    """Bài 2.3: trả về dict {partition_id: số dòng} dùng F.spark_partition_id().

    Chỉ cần các partition có ít nhất 1 dòng.
    Gợi ý: df.groupBy(F.spark_partition_id().alias("pid")).count()
    """
    # TODO
    raise NotImplementedError
