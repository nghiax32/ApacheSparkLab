"""Module 02 - Kiến trúc Spark: lời giải mẫu."""
from pyspark.sql import functions as F


def num_partitions(df):
    """Bài 2.1: trả về số partition của DataFrame (int)."""
    return df.rdd.getNumPartitions()


def partition_sizes(sc, data, n):
    """Bài 2.2: chia `data` thành `n` partition bằng sc.parallelize,
    trả về list số phần tử trong từng partition, theo thứ tự partition.
    """
    return sc.parallelize(data, n).glom().map(len).collect()


def rows_per_partition(df):
    """Bài 2.3: trả về dict {partition_id: số dòng} dùng F.spark_partition_id().

    Chỉ cần các partition có ít nhất 1 dòng.
    """
    rows = df.groupBy(F.spark_partition_id().alias("pid")).count().collect()
    return {r["pid"]: r["count"] for r in rows}
