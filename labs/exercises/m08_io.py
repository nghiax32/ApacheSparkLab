"""Module 08 - Đọc/ghi dữ liệu: CSV, JSON, Parquet.

Chạy:   pytest tests/test_m08_io.py
"""
from pyspark.sql import functions as F  # noqa: F401
from pyspark.sql.types import DateType, DoubleType, IntegerType, StringType, StructField, StructType  # noqa: F401


def read_csv_with_schema(spark, path):
    """Bài 8.1: đọc file CSV có header với schema tường minh:

    id int, name string, price double, created_at date (dạng yyyy-MM-dd)
    Không dùng inferSchema.

    Gợi ý: spark.read.option("header", True).schema(schema).csv(path)
    """
    # TODO
    raise NotImplementedError


def read_json_with_corrupt(spark, path):
    """Bài 8.2: đọc file JSON lines (mỗi dòng một object {"id": .., "name": ..}),
    trong đó có thể có dòng hỏng.

    Trả về tuple (good_df, bad_count):
    - good_df: các dòng hợp lệ, chỉ gồm 2 cột id (int), name (string)
    - bad_count: số dòng hỏng (int)

    Gợi ý: schema có thêm cột "_corrupt_record string", option("mode", "PERMISSIVE").
    Spark không cho truy vấn chỉ cột _corrupt_record trực tiếp trên file -> hãy .cache() trước.
    """
    # TODO
    raise NotImplementedError


def write_partitioned(df, path):
    """Bài 8.3: ghi df ra Parquet tại `path`, phân vùng theo cột `year`,
    ghi đè nếu thư mục đã tồn tại.

    Gợi ý: df.write.mode(...).partitionBy(...).parquet(path)
    """
    # TODO
    raise NotImplementedError


def count_year(spark, path, year):
    """Bài 8.4: đọc dữ liệu Parquet đã phân vùng ở `path`, trả về số dòng của năm `year`.
    (Spark chỉ đọc thư mục year=<year> nhờ partition pruning.)
    """
    # TODO
    raise NotImplementedError
