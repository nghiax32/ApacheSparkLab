import contextlib
import io

import pytest


@pytest.fixture
def m(load):
    return load("module", "m07_joins")


@pytest.fixture
def customers(spark):
    return spark.createDataFrame(
        [(1, "An", "Hà Nội"), (2, "Bình", "Huế"), (3, "Chi", "Hà Nội"), (4, "Dũng", "Cần Thơ")],
        "customer_id int, name string, city string",
    )


@pytest.fixture
def orders(spark):
    return spark.createDataFrame(
        [(101, 1, 50.0), (102, 3, 20.0), (103, 1, 30.0), (104, 9, 99.0), (105, 2, 40.0)],
        "order_id int, customer_id int, amount double",
    )


def plan_of(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain()
    return buf.getvalue()


def test_orders_with_customer(orders, customers, m):
    out = m.orders_with_customer(orders, customers)
    assert out.columns == ["order_id", "name", "amount"]
    assert [tuple(r) for r in out.collect()] == [(101, "An", 50.0), (102, "Chi", 20.0), (103, "An", 30.0), (105, "Bình", 40.0)]


def test_customers_without_orders(orders, customers, m):
    out = m.customers_without_orders(customers, orders)
    assert out.columns == ["customer_id", "name", "city"]
    assert [tuple(r) for r in out.collect()] == [(4, "Dũng", "Cần Thơ")]


def test_total_by_city(orders, customers, m):
    out = m.total_by_city(orders, customers)
    assert out.columns == ["city", "total"]
    assert [tuple(r) for r in out.collect()] == [("Hà Nội", 100.0), ("Huế", 40.0), ("Cần Thơ", 0.0)]


def test_broadcast_join(spark, orders, customers, m):
    old = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  # tắt broadcast tự động
    try:
        out = m.broadcast_join(orders, customers)
        assert out.count() == 4
        assert "BroadcastHashJoin" in plan_of(out)
    finally:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", old)
