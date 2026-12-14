"""Module 06 - Spark SQL và Window function.

Chạy:   pytest tests/test_m06_sql_window.py
"""
from pyspark.sql import Window  # noqa: F401
from pyspark.sql import functions as F  # noqa: F401


def sql_dept_totals(spark, df, min_total):
    """Bài 6.1: đăng ký df (nhân viên: name, dept, salary) thành temp view "employees",
    rồi dùng spark.sql để trả về các cột dept, total_salary
    chỉ gồm phòng có total_salary > min_total, sắp xếp total_salary giảm dần.

    Gợi ý: df.createOrReplaceTempView("employees"); GROUP BY ... HAVING ...
    """
    # TODO
    raise NotImplementedError


def rank_in_dept(df):
    """Bài 6.2: thêm cột `rank`: thứ hạng lương trong từng phòng (lương cao nhất = 1),
    người bằng lương có cùng hạng và hạng tiếp theo không bị nhảy cóc (dense_rank).

    Gợi ý: w = Window.partitionBy(...).orderBy(F.col("salary").desc())
    """
    # TODO
    raise NotImplementedError


def running_total(df):
    """Bài 6.3: df có cột store, day (int), amount.
    Thêm cột running_total = tổng amount cộng dồn theo từng store, theo thứ tự day.

    Gợi ý: F.sum("amount").over(w) với
    w = Window.partitionBy("store").orderBy("day").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    """
    # TODO
    raise NotImplementedError


def day_over_day(df):
    """Bài 6.4: df có cột store, day, amount.
    Thêm cột change = amount - amount của ngày trước đó (cùng store).
    Ngày đầu tiên của mỗi store có change = null.

    Gợi ý: F.lag("amount", 1).over(w)
    """
    # TODO
    raise NotImplementedError
