"""Module 05 - DataFrame API.

Các hàm nhận DataFrame nhân viên với schema:
    name string, dept string, salary int, bonus int (có thể null), age int

Chạy:   pytest tests/test_m05_dataframe.py
"""
from pyspark.sql import functions as F  # noqa: F401


def high_earners(df, threshold):
    """Bài 5.1: chọn cột name, salary của người có salary > threshold,
    sắp xếp salary giảm dần. Trả về DataFrame.

    Gợi ý: select, filter (hoặc where), orderBy(F.col("salary").desc())
    """
    # TODO
    raise NotImplementedError


def add_total_comp(df):
    """Bài 5.2: thêm 2 cột vào df:

    - total_comp = salary + bonus (bonus null coi như 0)
    - level = "senior" nếu salary >= 3000, "mid" nếu salary >= 1500, còn lại "junior"

    Gợi ý: withColumn, F.coalesce(col, F.lit(0)), F.when(...).when(...).otherwise(...)
    """
    # TODO
    raise NotImplementedError


def dept_summary(df):
    """Bài 5.3: thống kê theo phòng ban, trả về DataFrame có các cột:

    dept, n (số nhân viên), avg_salary (làm tròn 2 chữ số), max_salary
    sắp xếp theo dept tăng dần.

    Gợi ý: groupBy("dept").agg(F.count("*").alias("n"), ...)
    """
    # TODO
    raise NotImplementedError


def clean_names(df):
    """Bài 5.4: làm sạch cột name:

    - bỏ khoảng trắng đầu/cuối và viết hoa chữ cái đầu mỗi từ (F.trim, F.initcap)
    - loại các dòng có name null hoặc rỗng
    - loại trùng lặp theo name (giữ một dòng bất kỳ)
    Trả về DataFrame cùng các cột ban đầu.
    """
    # TODO
    raise NotImplementedError
