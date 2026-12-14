"""Bài tập lớn 2 - Phân tích log truy cập web: lời giải mẫu.

Mỗi dòng log có dạng (Common Log Format):
    10.0.4.49 - - [01/Dec/2026:00:00:25 +0000] "GET /products HTTP/1.1" 200 23461

Chạy toàn bộ pipeline trên dữ liệu mẫu (từ thư mục labs/):
    python -m projects.p2_logs.solution
"""
import argparse
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

LOG_PATTERN = r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) [^"]*" (\d{3}) (\S+)$'


def parse_logs(raw):
    """Bước 1: tách các trường từ DataFrame dòng thô (một cột `value`, như spark.read.text).

    Trả về DataFrame gồm: ip, ts (timestamp), method, path, status (int), bytes (long, "-" -> 0).
    Dòng không khớp LOG_PATTERN bị loại bỏ.
    Gợi ý: F.regexp_extract(col, LOG_PATTERN, i); thời gian có dạng "dd/MMM/yyyy:HH:mm:ss Z".
    """
    def part(i):
        return F.regexp_extract("value", LOG_PATTERN, i)

    return (
        raw.filter(F.col("value").rlike(LOG_PATTERN))
        .select(
            part(1).alias("ip"),
            F.to_timestamp(part(2), "dd/MMM/yyyy:HH:mm:ss Z").alias("ts"),
            part(3).alias("method"),
            part(4).alias("path"),
            part(5).cast("int").alias("status"),
            F.when(part(6) == "-", F.lit(0)).otherwise(part(6)).cast("long").alias("bytes"),
        )
    )


def status_summary(logs):
    """Bước 2: số request và tỷ lệ phần trăm theo status.

    Cột: status, requests, pct (round 2). Sắp xếp theo status.
    """
    total = F.sum("requests").over(Window.partitionBy())
    return (
        logs.groupBy("status").agg(F.count("*").alias("requests"))
        .withColumn("pct", F.round(F.col("requests") / total * 100, 2))
        .orderBy("status")
    )


def top_endpoints(logs, n):
    """Bước 3: n đường dẫn (path) được truy cập nhiều nhất.

    Cột: path, hits. Sắp xếp hits giảm dần, hoà thì path tăng dần.
    """
    return logs.groupBy("path").agg(F.count("*").alias("hits")).orderBy(F.col("hits").desc(), "path").limit(n)


def errors_by_hour(logs):
    """Bước 4: thống kê lỗi server theo giờ.

    Cột: hour (timestamp làm tròn xuống đầu giờ), requests, errors (status >= 500),
    error_rate (errors / requests, round 4). Sắp xếp theo hour.
    Gợi ý: F.date_trunc("hour", "ts"); đếm có điều kiện = F.sum(F.when(cond, 1).otherwise(0)).
    """
    return (
        logs.groupBy(F.date_trunc("hour", "ts").alias("hour"))
        .agg(
            F.count("*").alias("requests"),
            F.sum(F.when(F.col("status") >= 500, 1).otherwise(0)).alias("errors"),
        )
        .withColumn("error_rate", F.round(F.col("errors") / F.col("requests"), 4))
        .orderBy("hour")
    )


def sessionize(logs, gap_minutes=30):
    """Bước 5: gán phiên truy cập (session) cho từng request.

    Với mỗi ip, sắp xếp theo ts. Request bắt đầu phiên mới nếu là request đầu tiên của ip
    hoặc cách request trước đó (cùng ip) HƠN gap_minutes phút.
    Thêm cột session_id = ip + "-" + số thứ tự phiên của ip đó (bắt đầu từ 1), ví dụ "10.0.0.1-2".
    Gợi ý: F.lag("ts") để lấy thời điểm trước đó; tổng cộng dồn của cờ "phiên mới" = số thứ tự phiên.
    """
    w = Window.partitionBy("ip").orderBy("ts")
    gap = F.col("ts").cast("long") - F.lag("ts").over(w).cast("long")
    new_session = F.when(gap.isNull() | (gap > gap_minutes * 60), 1).otherwise(0)
    cumulative = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return (
        logs.withColumn("new_session", new_session)
        .withColumn("session_no", F.sum("new_session").over(cumulative))
        .withColumn("session_id", F.concat_ws("-", "ip", F.col("session_no").cast("string")))
        .drop("new_session", "session_no")
    )


def session_stats(sessions):
    """Bước 6: thống kê mỗi phiên từ kết quả sessionize.

    Cột: session_id, ip, start, end, duration_sec (long), requests.
    Sắp xếp theo start, session_id.
    """
    return (
        sessions.groupBy("session_id", "ip")
        .agg(F.min("ts").alias("start"), F.max("ts").alias("end"), F.count("*").alias("requests"))
        .withColumn("duration_sec", F.col("end").cast("long") - F.col("start").cast("long"))
        .select("session_id", "ip", "start", "end", "duration_sec", "requests")
        .orderBy("start", "session_id")
    )


def run(spark, log_path, output_dir):
    """Chạy toàn bộ pipeline và ghi kết quả ra output_dir (Parquet)."""
    logs = parse_logs(spark.read.text(log_path)).cache()
    sessions = sessionize(logs)
    stats = session_stats(sessions)
    results = {
        "status_summary": status_summary(logs),
        "top_endpoints": top_endpoints(logs, 10),
        "errors_by_hour": errors_by_hour(logs),
        "session_stats": stats,
        "session_overview": stats.agg(
            F.count("*").alias("sessions"),
            F.round(F.avg("duration_sec"), 1).alias("avg_duration_sec"),
            F.round(F.avg("requests"), 2).alias("avg_requests"),
        ),
    }
    for name, df in results.items():
        df.write.mode("overwrite").parquet(os.path.join(output_dir, name))
    return results


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    labs = os.path.dirname(os.path.dirname(here))
    parser = argparse.ArgumentParser(description="Phân tích log truy cập web")
    parser.add_argument("--logs", default=os.path.join(labs, "data", "logs", "access.log"))
    parser.add_argument("--out", default=os.path.join(labs, "output", "p2_logs"))
    args = parser.parse_args()

    spark = (SparkSession.builder.master("local[*]").appName("p2-logs")
             .config("spark.sql.shuffle.partitions", "8").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    for name, df in run(spark, args.logs, args.out).items():
        print(f"\n=== {name} ===")
        df.show(10, truncate=False)
    print(f"Kết quả đã ghi vào: {args.out}")
    spark.stop()


if __name__ == "__main__":
    main()
