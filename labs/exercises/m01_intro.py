"""Module 01 - Làm quen với Spark.

Hoàn thành các hàm bên dưới (thay `raise NotImplementedError` bằng code của bạn),
sau đó chạy:   pytest tests/test_m01_intro.py
"""
from pyspark.sql import functions as F  # noqa: F401
from pyspark.sql.types import IntegerType, StringType, StructField, StructType  # noqa: F401


def make_people_df(spark, rows):
    """Bài 1.1: tạo DataFrame từ danh sách tuple (name, age).

    Trả về DataFrame có đúng 2 cột: name (string) và age (int).
    Gợi ý: spark.createDataFrame(rows, schema) với schema là StructType
    hoặc chuỗi DDL "name string, age int".
    """
    # TODO
    raise NotImplementedError


def count_adults(df):
    """Bài 1.2: đếm số người có age >= 18. Trả về một số nguyên (int).

    Gợi ý: df.filter(...) rồi .count() (count là một action).
    """
    # TODO
    raise NotImplementedError


def word_count(spark, lines):
    """Bài 1.3: đếm số lần xuất hiện của mỗi từ.

    - lines: list các chuỗi.
    - Chuyển về chữ thường, tách từ theo khoảng trắng, bỏ chuỗi rỗng.
    - Trả về dict {từ: số lần}.

    Gợi ý: F.lower, F.split(col, r"\\s+"), F.explode, groupBy("word").count().
    """
    # TODO
    raise NotImplementedError
