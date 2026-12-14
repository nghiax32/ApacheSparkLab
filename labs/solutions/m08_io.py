"""Module 08 - Đọc/ghi dữ liệu: lời giải mẫu."""
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DoubleType, IntegerType, StringType, StructField, StructType


def read_csv_with_schema(spark, path):
    """Bài 8.1: đọc file CSV có header với schema tường minh:

    id int, name string, price double, created_at date (dạng yyyy-MM-dd)
    Không dùng inferSchema.
    """
    schema = StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("price", DoubleType()),
        StructField("created_at", DateType()),
    ])
    return spark.read.option("header", True).schema(schema).csv(path)


def read_json_with_corrupt(spark, path):
    """Bài 8.2: đọc file JSON lines (mỗi dòng một object {"id": .., "name": ..}),
    trong đó có thể có dòng hỏng.

    Trả về tuple (good_df, bad_count):
    - good_df: các dòng hợp lệ, chỉ gồm 2 cột id (int), name (string)
    - bad_count: số dòng hỏng (int)
    """
    schema = "id int, name string, _corrupt_record string"
    df = (
        spark.read.schema(schema)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(path)
        .cache()  # Spark không cho phép truy vấn chỉ cột corrupt trên file gốc
    )
    bad = df.filter(F.col("_corrupt_record").isNotNull()).count()
    good = df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
    return good, bad


def write_partitioned(df, path):
    """Bài 8.3: ghi df ra Parquet tại `path`, phân vùng theo cột `year`,
    ghi đè nếu thư mục đã tồn tại.
    """
    df.write.mode("overwrite").partitionBy("year").parquet(path)


def count_year(spark, path, year):
    """Bài 8.4: đọc dữ liệu Parquet đã phân vùng ở `path`, trả về số dòng của năm `year`.
    (Spark chỉ đọc thư mục year=<year> nhờ partition pruning.)
    """
    return spark.read.parquet(path).filter(F.col("year") == year).count()
