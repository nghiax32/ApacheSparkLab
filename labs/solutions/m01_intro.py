"""Module 01 - Làm quen với Spark: lời giải mẫu."""
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


def make_people_df(spark, rows):
    """Bài 1.1: tạo DataFrame từ danh sách tuple (name, age).

    Trả về DataFrame có đúng 2 cột: name (string) và age (int).
    """
    schema = StructType([
        StructField("name", StringType()),
        StructField("age", IntegerType()),
    ])
    return spark.createDataFrame(rows, schema)


def count_adults(df):
    """Bài 1.2: đếm số người có age >= 18. Trả về một số nguyên (int)."""
    return df.filter(F.col("age") >= 18).count()


def word_count(spark, lines):
    """Bài 1.3: đếm số lần xuất hiện của mỗi từ.

    - lines: list các chuỗi.
    - Chuyển về chữ thường, tách từ theo khoảng trắng, bỏ chuỗi rỗng.
    - Trả về dict {từ: số lần}.
    """
    df = spark.createDataFrame([(line,) for line in lines], "line string")
    words = (
        df.select(F.explode(F.split(F.lower(F.col("line")), r"\s+")).alias("word"))
        .filter(F.col("word") != "")
    )
    return {r["word"]: r["count"] for r in words.groupBy("word").count().collect()}
