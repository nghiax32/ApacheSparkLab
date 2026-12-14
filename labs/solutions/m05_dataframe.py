"""Module 05 - DataFrame API: lời giải mẫu.

Các hàm nhận DataFrame nhân viên với schema:
    name string, dept string, salary int, bonus int (có thể null), age int
"""
from pyspark.sql import functions as F


def high_earners(df, threshold):
    """Bài 5.1: chọn cột name, salary của người có salary > threshold,
    sắp xếp salary giảm dần. Trả về DataFrame.
    """
    return df.select("name", "salary").filter(F.col("salary") > threshold).orderBy(F.col("salary").desc())


def add_total_comp(df):
    """Bài 5.2: thêm 2 cột vào df:

    - total_comp = salary + bonus (bonus null coi như 0)
    - level = "senior" nếu salary >= 3000, "mid" nếu salary >= 1500, còn lại "junior"
    """
    return (
        df.withColumn("total_comp", F.col("salary") + F.coalesce(F.col("bonus"), F.lit(0)))
        .withColumn(
            "level",
            F.when(F.col("salary") >= 3000, "senior").when(F.col("salary") >= 1500, "mid").otherwise("junior"),
        )
    )


def dept_summary(df):
    """Bài 5.3: thống kê theo phòng ban, trả về DataFrame có các cột:

    dept, n (số nhân viên), avg_salary (làm tròn 2 chữ số), max_salary
    sắp xếp theo dept tăng dần.
    """
    return (
        df.groupBy("dept")
        .agg(
            F.count("*").alias("n"),
            F.round(F.avg("salary"), 2).alias("avg_salary"),
            F.max("salary").alias("max_salary"),
        )
        .orderBy("dept")
    )


def clean_names(df):
    """Bài 5.4: làm sạch cột name:

    - bỏ khoảng trắng đầu/cuối và viết hoa chữ cái đầu mỗi từ (F.trim, F.initcap)
    - loại các dòng có name null hoặc rỗng
    - loại trùng lặp theo name (giữ một dòng bất kỳ)
    Trả về DataFrame cùng các cột ban đầu.
    """
    cleaned = df.withColumn("name", F.initcap(F.trim(F.col("name"))))
    return cleaned.filter(F.col("name").isNotNull() & (F.col("name") != "")).dropDuplicates(["name"])
