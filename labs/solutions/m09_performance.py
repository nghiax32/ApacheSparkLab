"""Module 09 - Tối ưu hiệu năng: lời giải mẫu."""
import contextlib
import io

from pyspark.sql import functions as F


def has_shuffle(df):
    """Bài 9.1: trả về True nếu physical plan của df có shuffle (toán tử Exchange).

    df.explain() in kế hoạch ra màn hình; hãy bắt phần in đó thành chuỗi.
    """
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain()
    return "Exchange" in buf.getvalue()


def reduce_partitions(df, n):
    """Bài 9.2: giảm số partition của df xuống n mà KHÔNG gây shuffle."""
    return df.coalesce(n)


def salted_count(df, key_col, buckets):
    """Bài 9.3: đếm số dòng theo key_col bằng kỹ thuật salting (chống lệch dữ liệu).

    Bước 1: thêm cột salt ngẫu nhiên trong [0, buckets), groupBy(key, salt) đếm.
    Bước 2: groupBy(key) cộng các số đếm lại.
    Trả về DataFrame có cột key_col, count, sắp xếp theo key_col.
    """
    partial = (
        df.withColumn("salt", F.floor(F.rand(seed=7) * buckets))
        .groupBy(key_col, "salt")
        .agg(F.count("*").alias("partial_count"))
    )
    return (
        partial.groupBy(key_col)
        .agg(F.sum("partial_count").cast("long").alias("count"))
        .orderBy(key_col)
    )
