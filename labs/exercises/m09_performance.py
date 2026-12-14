"""Module 09 - Tối ưu hiệu năng: explain, partition, data skew.

Chạy:   pytest tests/test_m09_performance.py
"""
import contextlib  # noqa: F401
import io  # noqa: F401

from pyspark.sql import functions as F  # noqa: F401


def has_shuffle(df):
    """Bài 9.1: trả về True nếu physical plan của df có shuffle (toán tử Exchange).

    df.explain() in kế hoạch ra màn hình; hãy bắt phần in đó thành chuỗi:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            df.explain()
    """
    # TODO
    raise NotImplementedError


def reduce_partitions(df, n):
    """Bài 9.2: giảm số partition của df xuống n mà KHÔNG gây shuffle.

    Gợi ý: repartition hay coalesce? Chỉ một trong hai tránh được shuffle.
    """
    # TODO
    raise NotImplementedError


def salted_count(df, key_col, buckets):
    """Bài 9.3: đếm số dòng theo key_col bằng kỹ thuật salting (chống lệch dữ liệu).

    Bước 1: thêm cột salt ngẫu nhiên trong [0, buckets), groupBy(key, salt) đếm.
    Bước 2: groupBy(key) cộng các số đếm lại.
    Trả về DataFrame có cột key_col, count (kiểu long), sắp xếp theo key_col.

    Gợi ý: F.floor(F.rand(seed=7) * buckets)
    """
    # TODO
    raise NotImplementedError
