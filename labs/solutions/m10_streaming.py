"""Module 10 - Structured Streaming: lời giải mẫu.

Mỗi sự kiện là một dòng JSON: {"sensor_id": "s1", "temperature": 27.5, "event_time": "2026-12-10T08:00:00"}
"""
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType


def event_schema():
    """Bài 10.1: trả về StructType cho sự kiện: sensor_id string, temperature double, event_time timestamp."""
    return StructType([
        StructField("sensor_id", StringType()),
        StructField("temperature", DoubleType()),
        StructField("event_time", TimestampType()),
    ])


def alerts(spark, input_dir, threshold, query_name="alerts"):
    """Bài 10.2: stream đọc các file JSON trong input_dir, giữ sự kiện có temperature > threshold.

    Ghi vào memory sink tên `query_name` (outputMode append), chạy với trigger availableNow
    (xử lý hết dữ liệu hiện có rồi dừng), chờ query kết thúc,
    rồi trả về DataFrame spark.table(query_name).
    """
    stream = spark.readStream.schema(event_schema()).json(input_dir)
    query = (
        stream.filter(F.col("temperature") > threshold)
        .writeStream.format("memory")
        .queryName(query_name)
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return spark.table(query_name)


def windowed_avg(spark, input_dir, query_name="sensor_windows"):
    """Bài 10.3: nhiệt độ trung bình theo cửa sổ 10 phút (tumbling) cho từng sensor.

    Kết quả (memory sink `query_name`, outputMode complete, trigger availableNow) gồm các cột:
    window_start (timestamp), sensor_id, avg_temp (làm tròn 2 chữ số), n (số sự kiện)
    """
    stream = spark.readStream.schema(event_schema()).json(input_dir)
    agg = (
        stream.groupBy(F.window("event_time", "10 minutes"), "sensor_id")
        .agg(F.round(F.avg("temperature"), 2).alias("avg_temp"), F.count("*").alias("n"))
        .select(F.col("window.start").alias("window_start"), "sensor_id", "avg_temp", "n")
    )
    query = (
        agg.writeStream.format("memory")
        .queryName(query_name)
        .outputMode("complete")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return spark.table(query_name)
