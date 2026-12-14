"""Bài tập lớn 3 - Giám sát cảm biến thời gian thực (Structured Streaming): lời giải mẫu.

Mỗi sự kiện là một dòng JSON trong các file của thư mục đầu vào:
    {"sensor_id": "sensor-3", "temperature": 29.4, "event_time": "2026-12-10T08:02:15"}

Chạy thử chế độ "trực tiếp" (từ thư mục labs/), mở 2 terminal:
    python -m projects.p3_streaming.simulate          # terminal 1: thả dần file sự kiện vào output/p3_input
    python -m projects.p3_streaming.solution          # terminal 2: xem kết quả cập nhật theo từng micro-batch
"""
import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

EVENT_SCHEMA = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperature", DoubleType()),
    StructField("event_time", TimestampType()),
])

MIN_VALID_TEMP = -50.0
MAX_VALID_TEMP = 80.0


def read_events(spark, input_dir):
    """Bước 1: tạo streaming DataFrame đọc các file JSON trong input_dir với EVENT_SCHEMA.

    Mỗi micro-batch đọc tối đa 1 file (option maxFilesPerTrigger) để mô phỏng dữ liệu đến dần.
    """
    return spark.readStream.schema(EVENT_SCHEMA).option("maxFilesPerTrigger", 1).json(input_dir)


def clean_events(events):
    """Bước 2: loại sự kiện không hợp lệ.

    - sensor_id hoặc event_time null
    - temperature null hoặc nằm ngoài [MIN_VALID_TEMP, MAX_VALID_TEMP] (cảm biến lỗi trả về -999, 999)
    """
    return events.filter(
        F.col("sensor_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("temperature").between(MIN_VALID_TEMP, MAX_VALID_TEMP)
    )


def window_stats(events, window="10 minutes", watermark="15 minutes"):
    """Bước 3: thống kê theo cửa sổ thời gian sự kiện (event time) cho từng sensor.

    - Khai báo watermark trên event_time (dữ liệu trễ hơn `watermark` sẽ bị bỏ qua khi
      chạy ở chế độ append/update).
    - Cửa sổ tumbling độ dài `window`.
    Cột: window_start, window_end, sensor_id, avg_temp (round 2), max_temp, n
    """
    return (
        events.withWatermark("event_time", watermark)
        .groupBy(F.window("event_time", window), "sensor_id")
        .agg(F.round(F.avg("temperature"), 2).alias("avg_temp"), F.max("temperature").alias("max_temp"),
             F.count("*").alias("n"))
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "sensor_id", "avg_temp", "max_temp", "n")
    )


def anomalies(events, threshold):
    """Bước 4: phát hiện nhiệt độ bất thường (stateless, không cần aggregation).

    Giữ sự kiện có temperature > threshold, thêm cột level:
    "critical" nếu temperature > threshold + 5, ngược lại "warning".
    Cột: event_time, sensor_id, temperature, level
    """
    return (
        events.filter(F.col("temperature") > threshold)
        .withColumn("level", F.when(F.col("temperature") > threshold + 5, "critical").otherwise("warning"))
        .select("event_time", "sensor_id", "temperature", "level")
    )


def run_once(spark, input_dir, threshold, prefix="p3"):
    """Xử lý toàn bộ file hiện có trong input_dir rồi dừng (trigger availableNow).

    Kết quả ghi vào 2 memory sink: <prefix>_window_stats (complete) và <prefix>_anomalies (append).
    Trả về tuple DataFrame (window_stats, anomalies) đọc từ các bảng đó.
    """
    events = clean_events(read_events(spark, input_dir))
    q1 = (window_stats(events).writeStream.format("memory").queryName(f"{prefix}_window_stats")
          .outputMode("complete").trigger(availableNow=True).start())
    q2 = (anomalies(events, threshold).writeStream.format("memory").queryName(f"{prefix}_anomalies")
          .outputMode("append").trigger(availableNow=True).start())
    q1.awaitTermination()
    q2.awaitTermination()
    return spark.table(f"{prefix}_window_stats"), spark.table(f"{prefix}_anomalies")


def run_live(spark, input_dir, threshold, checkpoint_dir):
    """Chạy liên tục, in kết quả ra console sau mỗi micro-batch (dừng bằng Ctrl+C)."""
    events = clean_events(read_events(spark, input_dir))
    stats = (window_stats(events).writeStream.format("console").outputMode("update")
             .option("truncate", False).option("checkpointLocation", os.path.join(checkpoint_dir, "stats"))
             .trigger(processingTime="5 seconds").start())
    alerts = (anomalies(events, threshold).writeStream.format("console").outputMode("append")
              .option("checkpointLocation", os.path.join(checkpoint_dir, "alerts"))
              .trigger(processingTime="5 seconds").start())
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        stats.stop()
        alerts.stop()


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    labs = os.path.dirname(os.path.dirname(here))
    parser = argparse.ArgumentParser(description="Giám sát cảm biến bằng Structured Streaming")
    parser.add_argument("--input", default=os.path.join(labs, "output", "p3_input"))
    parser.add_argument("--checkpoint", default=os.path.join(labs, "output", "p3_checkpoint"))
    parser.add_argument("--threshold", type=float, default=32.0)
    parser.add_argument("--once", action="store_true", help="xử lý dữ liệu hiện có rồi dừng")
    args = parser.parse_args()
    os.makedirs(args.input, exist_ok=True)

    spark = (SparkSession.builder.master("local[*]").appName("p3-streaming")
             .config("spark.sql.shuffle.partitions", "4").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    if args.once:
        stats, alerts = run_once(spark, args.input, args.threshold)
        stats.orderBy("window_start", "sensor_id").show(50, truncate=False)
        alerts.orderBy("event_time").show(50, truncate=False)
    else:
        run_live(spark, args.input, args.threshold, args.checkpoint)
    spark.stop()


if __name__ == "__main__":
    main()
