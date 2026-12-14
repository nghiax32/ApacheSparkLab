"""Bài tập lớn 1 - Pipeline phân tích doanh số (batch ETL): lời giải mẫu.

Chạy toàn bộ pipeline trên dữ liệu mẫu (từ thư mục labs/):
    python -m projects.p1_sales.solution
"""
import argparse
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

ORDERS_SCHEMA = "order_id int, customer_id int, product_id int, quantity int, discount double, order_ts timestamp"
CUSTOMERS_SCHEMA = "customer_id int, name string, city string, signup_date date"
PRODUCTS_SCHEMA = "product_id int, product_name string, category string, unit_price double"


def load_data(spark, data_dir):
    """Bước 1: đọc orders.csv, customers.csv, products.csv trong data_dir với schema tường minh.

    Trả về tuple (orders, customers, products).
    Gợi ý: dùng các hằng *_SCHEMA ở trên; cột order_ts có dạng "yyyy-MM-dd HH:mm:ss"
    (option "timestampFormat").
    """
    def read(name, schema):
        return (
            spark.read.option("header", True)
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .schema(schema)
            .csv(os.path.join(data_dir, name))
        )

    return read("orders.csv", ORDERS_SCHEMA), read("customers.csv", CUSTOMERS_SCHEMA), read("products.csv", PRODUCTS_SCHEMA)


def clean_orders(orders):
    """Bước 2: làm sạch đơn hàng.

    - loại đơn không có customer_id
    - loại đơn có quantity <= 0
    - loại đơn trùng order_id (giữ một)
    """
    return (
        orders.filter(F.col("customer_id").isNotNull() & (F.col("quantity") > 0))
        .dropDuplicates(["order_id"])
    )


def enrich(orders, customers, products):
    """Bước 3: ghép thông tin khách hàng và sản phẩm vào đơn hàng.

    Trả về DataFrame gồm các cột:
    order_id, order_ts, month (chuỗi "yyyy-MM"), customer_id, name, city,
    product_id, product_name, category, quantity, unit_price, discount,
    revenue = round(quantity * unit_price * (1 - discount), 2)
    Gợi ý: bảng products rất nhỏ -> F.broadcast; tháng: F.date_format("order_ts", "yyyy-MM").
    """
    return (
        orders.join(customers, "customer_id")
        .join(F.broadcast(products), "product_id")
        .withColumn("month", F.date_format("order_ts", "yyyy-MM"))
        .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount")), 2))
        .select(
            "order_id", "order_ts", "month", "customer_id", "name", "city",
            "product_id", "product_name", "category", "quantity", "unit_price", "discount", "revenue",
        )
    )


def monthly_category_revenue(enriched):
    """Bước 4: doanh thu theo tháng và danh mục.

    Cột: month, category, revenue (round 2), orders (số đơn khác nhau).
    Sắp xếp theo month, category.
    """
    return (
        enriched.groupBy("month", "category")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"), F.countDistinct("order_id").alias("orders"))
        .orderBy("month", "category")
    )


def revenue_growth(monthly):
    """Bước 5: tăng trưởng doanh thu so với tháng trước, theo từng danh mục.

    Đầu vào là kết quả của monthly_category_revenue.
    Cột: month, category, revenue, prev_revenue, growth_pct
    growth_pct = round((revenue - prev_revenue) / prev_revenue * 100, 2); tháng đầu tiên là null.
    Sắp xếp theo category, month.
    Gợi ý: F.lag("revenue").over(Window.partitionBy("category").orderBy("month"))
    """
    w = Window.partitionBy("category").orderBy("month")
    return (
        monthly.withColumn("prev_revenue", F.lag("revenue").over(w))
        .withColumn("growth_pct", F.round((F.col("revenue") - F.col("prev_revenue")) / F.col("prev_revenue") * 100, 2))
        .select("month", "category", "revenue", "prev_revenue", "growth_pct")
        .orderBy("category", "month")
    )


def top_customers_per_city(enriched, n):
    """Bước 6: n khách hàng chi tiêu nhiều nhất ở mỗi thành phố.

    Cột: city, customer_id, name, total_revenue (round 2), rank
    rank: 1, 2, 3... (row_number theo total_revenue giảm dần, hoà thì customer_id tăng dần).
    Sắp xếp theo city, rank.
    """
    totals = enriched.groupBy("city", "customer_id", "name").agg(F.round(F.sum("revenue"), 2).alias("total_revenue"))
    w = Window.partitionBy("city").orderBy(F.col("total_revenue").desc(), "customer_id")
    return totals.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= n).orderBy("city", "rank")


def category_share(enriched):
    """Bước 7: tỷ trọng doanh thu của từng danh mục trên tổng doanh thu.

    Cột: category, revenue (round 2), share_pct (round 2, tổng các dòng ~ 100).
    Sắp xếp revenue giảm dần.
    Gợi ý: tổng toàn bảng = F.sum("revenue").over(Window.partitionBy()) (window không chia nhóm).
    """
    by_cat = enriched.groupBy("category").agg(F.sum("revenue").alias("revenue"))
    total = F.sum("revenue").over(Window.partitionBy())
    return (
        by_cat.withColumn("share_pct", F.round(F.col("revenue") / total * 100, 2))
        .withColumn("revenue", F.round("revenue", 2))
        .orderBy(F.col("revenue").desc())
    )


def run(spark, data_dir, output_dir):
    """Chạy toàn bộ pipeline và ghi kết quả ra output_dir (Parquet)."""
    orders, customers, products = load_data(spark, data_dir)
    enriched = enrich(clean_orders(orders), customers, products).cache()
    monthly = monthly_category_revenue(enriched)
    results = {
        "monthly_category_revenue": monthly,
        "revenue_growth": revenue_growth(monthly),
        "top_customers_per_city": top_customers_per_city(enriched, 3),
        "category_share": category_share(enriched),
    }
    enriched.write.mode("overwrite").partitionBy("month").parquet(os.path.join(output_dir, "enriched_orders"))
    for name, df in results.items():
        df.write.mode("overwrite").parquet(os.path.join(output_dir, name))
    return results


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    labs = os.path.dirname(os.path.dirname(here))
    parser = argparse.ArgumentParser(description="Pipeline phân tích doanh số")
    parser.add_argument("--data", default=os.path.join(labs, "data", "sales"))
    parser.add_argument("--out", default=os.path.join(labs, "output", "p1_sales"))
    args = parser.parse_args()

    spark = SparkSession.builder.master("local[*]").appName("p1-sales").config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for name, df in run(spark, args.data, args.out).items():
        print(f"\n=== {name} ===")
        df.show(10, truncate=False)
    print(f"Kết quả đã ghi vào: {args.out}")
    spark.stop()


if __name__ == "__main__":
    main()
