"""Bài tập lớn 1 - Pipeline phân tích doanh số (batch ETL).

Hoàn thành các hàm có đánh dấu TODO theo thứ tự Bước 1 -> Bước 7.
Kiểm tra từng bước:   pytest projects/p1_sales
Chạy toàn bộ pipeline trên dữ liệu mẫu (từ thư mục labs/):
    python -m projects.p1_sales.pipeline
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
    # TODO
    raise NotImplementedError


def clean_orders(orders):
    """Bước 2: làm sạch đơn hàng.

    - loại đơn không có customer_id
    - loại đơn có quantity <= 0
    - loại đơn trùng order_id (giữ một)
    """
    # TODO
    raise NotImplementedError


def enrich(orders, customers, products):
    """Bước 3: ghép thông tin khách hàng và sản phẩm vào đơn hàng.

    Trả về DataFrame gồm các cột:
    order_id, order_ts, month (chuỗi "yyyy-MM"), customer_id, name, city,
    product_id, product_name, category, quantity, unit_price, discount,
    revenue = round(quantity * unit_price * (1 - discount), 2)
    Gợi ý: bảng products rất nhỏ -> F.broadcast; tháng: F.date_format("order_ts", "yyyy-MM").
    """
    # TODO
    raise NotImplementedError


def monthly_category_revenue(enriched):
    """Bước 4: doanh thu theo tháng và danh mục.

    Cột: month, category, revenue (round 2), orders (số đơn khác nhau).
    Sắp xếp theo month, category.
    """
    # TODO
    raise NotImplementedError


def revenue_growth(monthly):
    """Bước 5: tăng trưởng doanh thu so với tháng trước, theo từng danh mục.

    Đầu vào là kết quả của monthly_category_revenue.
    Cột: month, category, revenue, prev_revenue, growth_pct
    growth_pct = round((revenue - prev_revenue) / prev_revenue * 100, 2); tháng đầu tiên là null.
    Sắp xếp theo category, month.
    Gợi ý: F.lag("revenue").over(Window.partitionBy("category").orderBy("month"))
    """
    # TODO
    raise NotImplementedError


def top_customers_per_city(enriched, n):
    """Bước 6: n khách hàng chi tiêu nhiều nhất ở mỗi thành phố.

    Cột: city, customer_id, name, total_revenue (round 2), rank
    rank: 1, 2, 3... (row_number theo total_revenue giảm dần, hoà thì customer_id tăng dần).
    Sắp xếp theo city, rank.
    """
    # TODO
    raise NotImplementedError


def category_share(enriched):
    """Bước 7: tỷ trọng doanh thu của từng danh mục trên tổng doanh thu.

    Cột: category, revenue (round 2), share_pct (round 2, tổng các dòng ~ 100).
    Sắp xếp revenue giảm dần.
    Gợi ý: tổng toàn bảng = F.sum("revenue").over(Window.partitionBy()) (window không chia nhóm).
    """
    # TODO
    raise NotImplementedError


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
