"""Module 07 - Join.

customers: customer_id int, name string, city string
orders:    order_id int, customer_id int, amount double

Chạy:   pytest tests/test_m07_joins.py
"""
from pyspark.sql import functions as F  # noqa: F401


def orders_with_customer(orders, customers):
    """Bài 7.1: inner join, trả về các cột order_id, name, amount, sắp xếp theo order_id.
    Đơn hàng không tìm thấy khách hàng bị loại.

    Gợi ý: orders.join(customers, "customer_id", "inner")
    """
    # TODO
    raise NotImplementedError


def customers_without_orders(customers, orders):
    """Bài 7.2: trả về các khách hàng (đủ cột của customers) chưa có đơn hàng nào.

    Gợi ý: có một kiểu join làm đúng việc này: "left_anti".
    """
    # TODO
    raise NotImplementedError


def total_by_city(orders, customers):
    """Bài 7.3: tổng amount theo city cho MỌI city có khách hàng.
    City không có đơn nào có total = 0. Trả về cột city, total, sắp xếp total giảm dần rồi city tăng dần.

    Gợi ý: customers left join orders; sum của toàn null là null -> dùng F.coalesce.
    """
    # TODO
    raise NotImplementedError


def broadcast_join(orders, customers):
    """Bài 7.4: inner join orders với customers, gợi ý Spark broadcast bảng customers
    (bảng nhỏ). Trả về DataFrame kết quả join (mọi cột).

    Gợi ý: F.broadcast(df). Kiểm tra bằng .explain(): phải thấy BroadcastHashJoin.
    """
    # TODO
    raise NotImplementedError
