"""Module 06 - Spark SQL và Window function: lời giải mẫu."""
from pyspark.sql import Window
from pyspark.sql import functions as F


def sql_dept_totals(spark, df, min_total):
    """Bài 6.1: đăng ký df (nhân viên: name, dept, salary) thành temp view "employees",
    rồi dùng spark.sql để trả về các cột dept, total_salary
    chỉ gồm phòng có total_salary > min_total, sắp xếp total_salary giảm dần.
    """
    df.createOrReplaceTempView("employees")
    return spark.sql(
        f"""
        SELECT dept, SUM(salary) AS total_salary
        FROM employees
        GROUP BY dept
        HAVING SUM(salary) > {int(min_total)}
        ORDER BY total_salary DESC
        """
    )


def rank_in_dept(df):
    """Bài 6.2: thêm cột `rank`: thứ hạng lương trong từng phòng (lương cao nhất = 1),
    người bằng lương có cùng hạng và hạng tiếp theo không bị nhảy cóc (dense_rank).
    """
    w = Window.partitionBy("dept").orderBy(F.col("salary").desc())
    return df.withColumn("rank", F.dense_rank().over(w))


def running_total(df):
    """Bài 6.3: df có cột store, day (int), amount.
    Thêm cột running_total = tổng amount cộng dồn theo từng store, theo thứ tự day.
    """
    w = Window.partitionBy("store").orderBy("day").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return df.withColumn("running_total", F.sum("amount").over(w))


def day_over_day(df):
    """Bài 6.4: df có cột store, day, amount.
    Thêm cột change = amount - amount của ngày trước đó (cùng store).
    Ngày đầu tiên của mỗi store có change = null.
    """
    w = Window.partitionBy("store").orderBy("day")
    return df.withColumn("change", F.col("amount") - F.lag("amount", 1).over(w))
