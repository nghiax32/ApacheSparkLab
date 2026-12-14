import datetime

import pytest

T = datetime.datetime


@pytest.fixture
def p(load):
    return load("project", "p1_sales")


@pytest.fixture
def customers(spark):
    return spark.createDataFrame(
        [(1, "An", "Hà Nội", datetime.date(2024, 1, 1)), (2, "Bình", "Hà Nội", datetime.date(2024, 1, 1)),
         (3, "Chi", "Huế", datetime.date(2024, 1, 1))],
        "customer_id int, name string, city string, signup_date date",
    )


@pytest.fixture
def products(spark):
    return spark.createDataFrame(
        [(10, "Sách Spark", "Sách", 20.0), (20, "Tai nghe", "Điện tử", 100.0)],
        "product_id int, product_name string, category string, unit_price double",
    )


@pytest.fixture
def orders(spark):
    return spark.createDataFrame(
        [
            (1, 1, 10, 2, 0.0, T(2025, 1, 5, 10)),    # 40
            (2, 2, 20, 1, 0.1, T(2025, 1, 6, 11)),    # 90
            (3, 3, 10, 1, 0.0, T(2025, 2, 1, 9)),     # 20
            (4, 1, 20, 2, 0.0, T(2025, 2, 2, 9)),     # 200
            (5, 2, 10, 3, 0.5, T(2025, 2, 3, 9)),     # 30
            (5, 2, 10, 3, 0.5, T(2025, 2, 3, 9)),     # trùng
            (6, None, 10, 1, 0.0, T(2025, 2, 4, 9)),  # thiếu khách hàng
            (7, 3, 20, 0, 0.0, T(2025, 2, 5, 9)),     # quantity = 0
        ],
        "order_id int, customer_id int, product_id int, quantity int, discount double, order_ts timestamp",
    )


@pytest.fixture
def enriched(p, orders, customers, products):
    return p.enrich(p.clean_orders(orders), customers, products)


def test_load_data(spark, tmp_path, p):
    (tmp_path / "orders.csv").write_text(
        "order_id,customer_id,product_id,quantity,discount,order_ts\n1,,16,1,0.2,2025-10-16 05:12:00\n", encoding="utf-8")
    (tmp_path / "customers.csv").write_text("customer_id,name,city,signup_date\n1,An,Huế,2024-05-01\n", encoding="utf-8")
    (tmp_path / "products.csv").write_text("product_id,product_name,category,unit_price\n16,Quạt,Gia dụng,9.5\n", encoding="utf-8")
    o, c, pr = p.load_data(spark, str(tmp_path))
    assert o.dtypes == [("order_id", "int"), ("customer_id", "int"), ("product_id", "int"), ("quantity", "int"),
                        ("discount", "double"), ("order_ts", "timestamp")]
    row = o.first()
    assert row["customer_id"] is None and row["order_ts"] == T(2025, 10, 16, 5, 12)
    assert c.first()["signup_date"] == datetime.date(2024, 5, 1)
    assert pr.first()["unit_price"] == 9.5


def test_clean_orders(p, orders):
    assert sorted(r["order_id"] for r in p.clean_orders(orders).collect()) == [1, 2, 3, 4, 5]


def test_enrich(enriched):
    assert enriched.columns == ["order_id", "order_ts", "month", "customer_id", "name", "city", "product_id",
                                "product_name", "category", "quantity", "unit_price", "discount", "revenue"]
    got = {r["order_id"]: (r["month"], r["name"], r["category"], r["revenue"]) for r in enriched.collect()}
    assert got == {
        1: ("2025-01", "An", "Sách", 40.0),
        2: ("2025-01", "Bình", "Điện tử", 90.0),
        3: ("2025-02", "Chi", "Sách", 20.0),
        4: ("2025-02", "An", "Điện tử", 200.0),
        5: ("2025-02", "Bình", "Sách", 30.0),
    }


def test_monthly_and_growth(p, enriched):
    monthly = p.monthly_category_revenue(enriched)
    assert monthly.columns == ["month", "category", "revenue", "orders"]
    assert [tuple(r) for r in monthly.collect()] == [
        ("2025-01", "Sách", 40.0, 1), ("2025-01", "Điện tử", 90.0, 1),
        ("2025-02", "Sách", 50.0, 2), ("2025-02", "Điện tử", 200.0, 1),
    ]
    growth = p.revenue_growth(monthly)
    assert growth.columns == ["month", "category", "revenue", "prev_revenue", "growth_pct"]
    assert [tuple(r) for r in growth.collect()] == [
        ("2025-01", "Sách", 40.0, None, None), ("2025-02", "Sách", 50.0, 40.0, 25.0),
        ("2025-01", "Điện tử", 90.0, None, None), ("2025-02", "Điện tử", 200.0, 90.0, 122.22),
    ]


def test_top_customers_per_city(p, enriched):
    out = p.top_customers_per_city(enriched, 1)
    assert out.columns == ["city", "customer_id", "name", "total_revenue", "rank"]
    assert [tuple(r) for r in out.collect()] == [("Huế", 3, "Chi", 20.0, 1), ("Hà Nội", 1, "An", 240.0, 1)]
    assert p.top_customers_per_city(enriched, 5).count() == 3


def test_category_share(p, enriched):
    out = p.category_share(enriched)
    assert out.columns == ["category", "revenue", "share_pct"]
    assert [tuple(r) for r in out.collect()] == [("Điện tử", 290.0, 76.32), ("Sách", 90.0, 23.68)]
