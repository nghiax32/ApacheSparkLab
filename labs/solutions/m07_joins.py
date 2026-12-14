"""Module 07 - Join: lời giải mẫu.

customers: customer_id int, name string, city string
orders:    order_id int, customer_id int, amount double
"""
from pyspark.sql import functions as F


def orders_with_customer(orders, customers):
    """Bài 7.1: inner join, trả về các cột order_id, name, amount, sắp xếp theo order_id.
    Đơn hàng không tìm thấy khách hàng bị loại.
    """
    return orders.join(customers, "customer_id", "inner").select("order_id", "name", "amount").orderBy("order_id")


def customers_without_orders(customers, orders):
    """Bài 7.2: trả về các khách hàng (đủ cột của customers) chưa có đơn hàng nào."""
    return customers.join(orders, "customer_id", "left_anti")


def total_by_city(orders, customers):
    """Bài 7.3: tổng amount theo city cho MỌI city có khách hàng.
    City không có đơn nào có total = 0. Trả về cột city, total, sắp xếp total giảm dần rồi city tăng dần.
    """
    return (
        customers.join(orders, "customer_id", "left")
        .groupBy("city")
        .agg(F.coalesce(F.sum("amount"), F.lit(0.0)).alias("total"))
        .orderBy(F.col("total").desc(), "city")
    )


def broadcast_join(orders, customers):
    """Bài 7.4: inner join orders với customers, gợi ý Spark broadcast bảng customers
    (bảng nhỏ). Trả về DataFrame kết quả join (mọi cột).
    """
    return orders.join(F.broadcast(customers), "customer_id")
